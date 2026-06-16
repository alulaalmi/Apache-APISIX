-- Licensed to the Apache Software Foundation (ASF) under one or more
-- contributor license agreements.  See the NOTICE file distributed with
-- this work for additional information regarding copyright ownership.
-- The ASF licenses this file to You under the Apache License, Version 2.0
-- (the "License"); you may not use this file except in compliance with
-- the License.  You may obtain a copy of the License at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

-- Unit tests for apisix/discovery/kubernetes/endpointslice.lua
-- Run with: lua t/discovery/kubernetes/endpointslice_test.lua

local endpointslice = require("apisix.discovery.kubernetes.endpointslice")

local function assert_eq(a, b, msg)
    if a ~= b then
        error(string.format("FAIL [%s]: expected %s, got %s", msg, tostring(b), tostring(a)), 2)
    end
    print(string.format("PASS [%s]", msg))
end

local function make_slice(namespace, svc_name, slice_name, endpoints, ports)
    return {
        metadata = {
            namespace = namespace,
            name      = slice_name,
            labels    = {
                ["kubernetes.io/service-name"] = svc_name,
            },
        },
        endpoints = endpoints,
        ports     = ports,
    }
end

local function make_endpoint(addresses, ready, terminating)
    local cond = {}
    if ready ~= nil then cond.ready = ready end
    if terminating ~= nil then cond.terminating = terminating end
    return {
        addresses  = addresses,
        conditions = cond,
    }
end

-- -----------------------------------------------------------------------
-- Test 1: ADDED event populates upstream nodes
-- -----------------------------------------------------------------------
do
    endpointslice.reset()
    local captured_key, captured_nodes

    local slice = make_slice("default", "my-svc", "my-svc-abc",
        {
            make_endpoint({"10.0.0.1"}, true, false),
            make_endpoint({"10.0.0.2"}, true, false),
        },
        { { port = 80 } }
    )

    endpointslice.dispatch("ADDED", slice, 100, function(key, nodes)
        captured_key   = key
        captured_nodes = nodes
    end)

    assert_eq(captured_key, "default/my-svc", "ADDED: service key")
    assert_eq(#captured_nodes, 2, "ADDED: node count")
    assert_eq(captured_nodes[1].host, "10.0.0.1", "ADDED: node1 host")
    assert_eq(captured_nodes[1].port, 80, "ADDED: node1 port")
    assert_eq(captured_nodes[2].host, "10.0.0.2", "ADDED: node2 host")
end

-- -----------------------------------------------------------------------
-- Test 2: Not-ready endpoints are filtered out
-- -----------------------------------------------------------------------
do
    endpointslice.reset()
    local captured_nodes

    local slice = make_slice("default", "my-svc", "my-svc-abc",
        {
            make_endpoint({"10.0.0.1"}, true,  false),
            make_endpoint({"10.0.0.2"}, false, false),  -- not ready
            make_endpoint({"10.0.0.3"}, true,  true),   -- terminating
        },
        { { port = 8080 } }
    )

    endpointslice.dispatch("ADDED", slice, 100, function(_, nodes)
        captured_nodes = nodes
    end)

    assert_eq(#captured_nodes, 1, "FILTER: only ready non-terminating nodes")
    assert_eq(captured_nodes[1].host, "10.0.0.1", "FILTER: correct host")
end

-- -----------------------------------------------------------------------
-- Test 3: MODIFIED event reconciles stale nodes
-- -----------------------------------------------------------------------
do
    endpointslice.reset()
    local captured_nodes

    -- Initial ADDED with two endpoints
    local slice_v1 = make_slice("default", "my-svc", "my-svc-abc",
        {
            make_endpoint({"10.0.0.1"}, true, false),
            make_endpoint({"10.0.0.2"}, true, false),
        },
        { { port = 80 } }
    )
    endpointslice.dispatch("ADDED", slice_v1, 100, function(_, nodes)
        captured_nodes = nodes
    end)
    assert_eq(#captured_nodes, 2, "MODIFIED pre: 2 nodes")

    -- MODIFIED: one endpoint removed (no longer in endpoints list)
    local slice_v2 = make_slice("default", "my-svc", "my-svc-abc",
        {
            make_endpoint({"10.0.0.1"}, true, false),
            -- 10.0.0.2 is gone
        },
        { { port = 80 } }
    )
    endpointslice.dispatch("MODIFIED", slice_v2, 100, function(_, nodes)
        captured_nodes = nodes
    end)
    assert_eq(#captured_nodes, 1, "MODIFIED: stale node removed")
    assert_eq(captured_nodes[1].host, "10.0.0.1", "MODIFIED: remaining node correct")
end

-- -----------------------------------------------------------------------
-- Test 4: MODIFIED event — endpoint becomes not-ready (terminating)
-- -----------------------------------------------------------------------
do
    endpointslice.reset()
    local captured_nodes

    local slice_v1 = make_slice("default", "my-svc", "my-svc-abc",
        {
            make_endpoint({"10.0.0.1"}, true, false),
            make_endpoint({"10.0.0.2"}, true, false),
        },
        { { port = 80 } }
    )
    endpointslice.dispatch("ADDED", slice_v1, 100, function(_, nodes)
        captured_nodes = nodes
    end)
    assert_eq(#captured_nodes, 2, "TERMINATING pre: 2 nodes")

    -- MODIFIED: 10.0.0.2 is now terminating
    local slice_v2 = make_slice("default", "my-svc", "my-svc-abc",
        {
            make_endpoint({"10.0.0.1"}, true,  false),
            make_endpoint({"10.0.0.2"}, false, true),  -- terminating
        },
        { { port = 80 } }
    )
    endpointslice.dispatch("MODIFIED", slice_v2, 100, function(_, nodes)
        captured_nodes = nodes
    end)
    assert_eq(#captured_nodes, 1, "TERMINATING: filtered out")
    assert_eq(captured_nodes[1].host, "10.0.0.1", "TERMINATING: healthy node kept")
end

-- -----------------------------------------------------------------------
-- Test 5: DELETED event removes all nodes for that slice
-- -----------------------------------------------------------------------
do
    endpointslice.reset()
    local captured_nodes

    local slice = make_slice("default", "my-svc", "my-svc-abc",
        {
            make_endpoint({"10.0.0.1"}, true, false),
            make_endpoint({"10.0.0.2"}, true, false),
        },
        { { port = 80 } }
    )
    endpointslice.dispatch("ADDED", slice, 100, function(_, nodes)
        captured_nodes = nodes
    end)
    assert_eq(#captured_nodes, 2, "DELETED pre: 2 nodes")

    endpointslice.dispatch("DELETED", slice, 100, function(_, nodes)
        captured_nodes = nodes
    end)
    assert_eq(#captured_nodes, 0, "DELETED: all nodes removed")
end

-- -----------------------------------------------------------------------
-- Test 6: Multiple slices for the same service are merged
-- -----------------------------------------------------------------------
do
    endpointslice.reset()
    local captured_nodes

    local slice_a = make_slice("default", "my-svc", "my-svc-aaa",
        { make_endpoint({"10.0.0.1"}, true, false) },
        { { port = 80 } }
    )
    local slice_b = make_slice("default", "my-svc", "my-svc-bbb",
        { make_endpoint({"10.0.0.2"}, true, false) },
        { { port = 80 } }
    )

    endpointslice.dispatch("ADDED", slice_a, 100, function(_, nodes)
        captured_nodes = nodes
    end)
    assert_eq(#captured_nodes, 1, "MULTI: after first slice")

    endpointslice.dispatch("ADDED", slice_b, 100, function(_, nodes)
        captured_nodes = nodes
    end)
    assert_eq(#captured_nodes, 2, "MULTI: both slices merged")

    -- Delete slice_a: only slice_b's node should remain
    endpointslice.dispatch("DELETED", slice_a, 100, function(_, nodes)
        captured_nodes = nodes
    end)
    assert_eq(#captured_nodes, 1, "MULTI: after slice_a deleted")
    assert_eq(captured_nodes[1].host, "10.0.0.2", "MULTI: slice_b node remains")
end

-- -----------------------------------------------------------------------
-- Test 7: Multiple ports create correct node entries
-- -----------------------------------------------------------------------
do
    endpointslice.reset()
    local captured_nodes

    local slice = make_slice("default", "my-svc", "my-svc-abc",
        { make_endpoint({"10.0.0.1"}, true, false) },
        { { port = 80 }, { port = 443 } }
    )

    endpointslice.dispatch("ADDED", slice, 100, function(_, nodes)
        captured_nodes = nodes
    end)
    assert_eq(#captured_nodes, 2, "MULTIPORT: 2 nodes for 2 ports")
    -- ports may come in any order, just verify both present
    local ports_seen = {}
    for _, n in ipairs(captured_nodes) do
        ports_seen[n.port] = true
    end
    assert_eq(ports_seen[80],  true, "MULTIPORT: port 80 present")
    assert_eq(ports_seen[443], true, "MULTIPORT: port 443 present")
end

print("\nAll tests passed.")
