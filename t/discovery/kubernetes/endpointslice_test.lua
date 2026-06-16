-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements.  See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership.  The ASF licenses this file
-- to you under the Apache License, Version 2.0 (the
-- "License"); you may not use this file except in compliance
-- with the License.  You may obtain a copy of the License at
--
--   http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing,
-- software distributed under the License is distributed on an
-- "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
-- KIND, either express or implied.  See the License for the
-- specific language governing permissions and limitations
-- under the License.

-- Unit tests for the EndpointSlice discovery provider fix.
-- Run with: busted t/discovery/kubernetes/endpointslice_test.lua

local endpointslice = require("apisix.discovery.kubernetes.endpointslice")

describe("EndpointSlice discovery provider", function()

    -- Helper: build a minimal EndpointSlice object
    local function make_slice(namespace, name, service_name, endpoints, ports)
        return {
            metadata = {
                namespace = namespace,
                name = name,
                labels = {
                    ["kubernetes.io/service-name"] = service_name,
                },
            },
            endpoints = endpoints,
            ports = ports,
        }
    end

    -- Helper: record callback invocations
    local function make_recorder()
        local calls = {}
        local function cb(upstream_key, nodes)
            calls[upstream_key] = nodes
        end
        return calls, cb
    end

    before_each(function()
        endpointslice.reset()
    end)

    -- -----------------------------------------------------------------------
    -- Test: ADDED event with two ready endpoints
    -- -----------------------------------------------------------------------
    it("ADDED event registers ready endpoint nodes", function()
        local calls, cb = make_recorder()

        local slice = make_slice(
            "default", "my-svc-abc123", "my-svc",
            {
                { addresses = { "10.0.0.1" }, conditions = { ready = true } },
                { addresses = { "10.0.0.2" }, conditions = { ready = true } },
            },
            {
                { name = "http", port = 8080 },
            }
        )

        endpointslice.on_event("ADDED", slice, cb)

        local key = "default/my-svc:http"
        assert.is_not_nil(calls[key])
        assert.equals(2, #calls[key])

        -- Verify both IPs are present
        local hosts = {}
        for _, node in ipairs(calls[key]) do
            hosts[node.host] = node.port
        end
        assert.equals(8080, hosts["10.0.0.1"])
        assert.equals(8080, hosts["10.0.0.2"])
    end)

    -- -----------------------------------------------------------------------
    -- Test: ADDED event with one ready and one not-ready endpoint
    -- -----------------------------------------------------------------------
    it("ADDED event filters out not-ready endpoints", function()
        local calls, cb = make_recorder()

        local slice = make_slice(
            "default", "my-svc-abc123", "my-svc",
            {
                { addresses = { "10.0.0.1" }, conditions = { ready = true } },
                { addresses = { "10.0.0.2" }, conditions = { ready = false } },
            },
            {
                { name = "http", port = 8080 },
            }
        )

        endpointslice.on_event("ADDED", slice, cb)

        local key = "default/my-svc:http"
        assert.is_not_nil(calls[key])
        assert.equals(1, #calls[key])
        assert.equals("10.0.0.1", calls[key][1].host)
    end)

    -- -----------------------------------------------------------------------
    -- Test: MODIFIED event removes a previously-ready endpoint that is now not-ready
    -- -----------------------------------------------------------------------
    it("MODIFIED event removes endpoints that become not-ready", function()
        local calls, cb = make_recorder()

        -- Initial state: both ready
        local slice_v1 = make_slice(
            "default", "my-svc-abc123", "my-svc",
            {
                { addresses = { "10.0.0.1" }, conditions = { ready = true } },
                { addresses = { "10.0.0.2" }, conditions = { ready = true } },
            },
            { { name = "http", port = 8080 } }
        )
        endpointslice.on_event("ADDED", slice_v1, cb)

        local key = "default/my-svc:http"
        assert.equals(2, #calls[key])

        -- Modified: 10.0.0.2 becomes not-ready (e.g. pod is terminating)
        local slice_v2 = make_slice(
            "default", "my-svc-abc123", "my-svc",
            {
                { addresses = { "10.0.0.1" }, conditions = { ready = true } },
                { addresses = { "10.0.0.2" }, conditions = { ready = false } },
            },
            { { name = "http", port = 8080 } }
        )
        endpointslice.on_event("MODIFIED", slice_v2, cb)

        assert.equals(1, #calls[key])
        assert.equals("10.0.0.1", calls[key][1].host)
    end)

    -- -----------------------------------------------------------------------
    -- Test: DELETED event removes all nodes contributed by the slice
    -- -----------------------------------------------------------------------
    it("DELETED event removes all nodes from the deleted slice", function()
        local calls, cb = make_recorder()

        local slice = make_slice(
            "default", "my-svc-abc123", "my-svc",
            {
                { addresses = { "10.0.0.1" }, conditions = { ready = true } },
                { addresses = { "10.0.0.2" }, conditions = { ready = true } },
            },
            { { name = "http", port = 8080 } }
        )
        endpointslice.on_event("ADDED", slice, cb)

        local key = "default/my-svc:http"
        assert.equals(2, #calls[key])

        -- Delete the slice
        endpointslice.on_event("DELETED", slice, cb)

        assert.equals(0, #calls[key])
    end)

    -- -----------------------------------------------------------------------
    -- Test: Multiple slices for the same service — deleting one does not
    --       remove nodes from the surviving slice
    -- -----------------------------------------------------------------------
    it("DELETED event for one slice does not remove nodes from other slices", function()
        local calls, cb = make_recorder()

        local slice_a = make_slice(
            "default", "my-svc-aaa", "my-svc",
            { { addresses = { "10.0.0.1" }, conditions = { ready = true } } },
            { { name = "http", port = 8080 } }
        )
        local slice_b = make_slice(
            "default", "my-svc-bbb", "my-svc",
            { { addresses = { "10.0.0.2" }, conditions = { ready = true } } },
            { { name = "http", port = 8080 } }
        )

        endpointslice.on_event("ADDED", slice_a, cb)
        endpointslice.on_event("ADDED", slice_b, cb)

        local key = "default/my-svc:http"
        assert.equals(2, #calls[key])

        -- Delete only slice_a
        endpointslice.on_event("DELETED", slice_a, cb)

        assert.equals(1, #calls[key])
        assert.equals("10.0.0.2", calls[key][1].host)
    end)

    -- -----------------------------------------------------------------------
    -- Test: endpoint with nil conditions is treated as ready
    -- -----------------------------------------------------------------------
    it("endpoint with nil conditions is treated as ready", function()
        local calls, cb = make_recorder()

        local slice = make_slice(
            "default", "my-svc-abc123", "my-svc",
            {
                { addresses = { "10.0.0.1" } },  -- no conditions field
            },
            { { name = "http", port = 9090 } }
        )
        endpointslice.on_event("ADDED", slice, cb)

        local key = "default/my-svc:http"
        assert.equals(1, #calls[key])
        assert.equals("10.0.0.1", calls[key][1].host)
    end)

    -- -----------------------------------------------------------------------
    -- Test: endpoint with conditions.ready = nil is treated as ready
    -- -----------------------------------------------------------------------
    it("endpoint with conditions.ready=nil is treated as ready", function()
        local calls, cb = make_recorder()

        local slice = make_slice(
            "default", "my-svc-abc123", "my-svc",
            {
                { addresses = { "10.0.0.5" }, conditions = {} },  -- ready is nil
            },
            { { name = "grpc", port = 50051 } }
        )
        endpointslice.on_event("ADDED", slice, cb)

        local key = "default/my-svc:grpc"
        assert.equals(1, #calls[key])
        assert.equals("10.0.0.5", calls[key][1].host)
    end)

    -- -----------------------------------------------------------------------
    -- Test: unknown event type is handled gracefully (no error)
    -- -----------------------------------------------------------------------
    it("unknown event type does not crash", function()
        local calls, cb = make_recorder()
        local slice = make_slice(
            "default", "my-svc-abc123", "my-svc",
            { { addresses = { "10.0.0.1" }, conditions = { ready = true } } },
            { { name = "http", port = 8080 } }
        )
        -- Should not raise an error
        assert.has_no.errors(function()
            endpointslice.on_event("BOOKMARK", slice, cb)
        end)
    end)

    -- -----------------------------------------------------------------------
    -- Test: slice with no ports produces no nodes
    -- -----------------------------------------------------------------------
    it("slice with no ports produces no nodes", function()
        local calls, cb = make_recorder()
        local slice = {
            metadata = {
                namespace = "default",
                name = "my-svc-abc123",
                labels = { ["kubernetes.io/service-name"] = "my-svc" },
            },
            endpoints = {
                { addresses = { "10.0.0.1" }, conditions = { ready = true } },
            },
            -- no ports field
        }
        endpointslice.on_event("ADDED", slice, cb)
        -- No callback should have been called with any nodes
        assert.is_nil(calls["default/my-svc:http"])
    end)

    -- -----------------------------------------------------------------------
    -- Test: port with no name falls back to port number as key
    -- -----------------------------------------------------------------------
    it("port without name uses port number as key", function()
        local calls, cb = make_recorder()
        local slice = make_slice(
            "default", "my-svc-abc123", "my-svc",
            { { addresses = { "10.0.0.1" }, conditions = { ready = true } } },
            { { port = 9000 } }  -- no name
        )
        endpointslice.on_event("ADDED", slice, cb)

        local key = "default/my-svc:9000"
        assert.equals(1, #calls[key])
        assert.equals("10.0.0.1", calls[key][1].host)
    end)

end)
