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

-- Run with: busted t/discovery/kubernetes/endpointslice_test.lua

local endpointslice = require("apisix.discovery.kubernetes.endpointslice")

-- Minimal ngx stub for testing outside of OpenResty
if not ngx then
    _G.ngx = {
        log  = function(...) end,
        ERR  = 1,
        WARN = 2,
        INFO = 3,
    }
end

--- Helper: build a minimal EndpointSlice object
local function make_slice(opts)
    -- opts: uid, namespace, svc_name, ports, endpoints
    return {
        metadata = {
            uid       = opts.uid,
            namespace = opts.namespace,
            labels    = {
                ["kubernetes.io/service-name"] = opts.svc_name,
            },
        },
        ports     = opts.ports,
        endpoints = opts.endpoints,
    }
end

local function make_port(name, port)
    return { name = name, port = port }
end

local function make_endpoint(addresses, ready)
    return {
        addresses  = addresses,
        conditions = { ready = ready },
    }
end

describe("EndpointSlice discovery provider", function()

    before_each(function()
        endpointslice.reset()
    end)

    -- ------------------------------------------------------------------ --
    -- ADDED / MODIFIED — basic happy path                                 --
    -- ------------------------------------------------------------------ --

    it("adds ready endpoints on ADDED event", function()
        local slice = make_slice({
            uid       = "uid-1",
            namespace = "default",
            svc_name  = "my-svc",
            ports     = { make_port("http", 80) },
            endpoints = {
                make_endpoint({ "10.0.0.1" }, true),
                make_endpoint({ "10.0.0.2" }, true),
            },
        })

        endpointslice.on_added_or_modified(slice)

        local nodes = endpointslice.get_nodes("default/my-svc:http")
        assert.is_not_nil(nodes)
        assert.equals(2, #nodes)

        local hosts = {}
        for _, n in ipairs(nodes) do hosts[n.host] = n.port end
        assert.equals(80, hosts["10.0.0.1"])
        assert.equals(80, hosts["10.0.0.2"])
    end)

    -- ------------------------------------------------------------------ --
    -- Ready-condition filtering                                            --
    -- ------------------------------------------------------------------ --

    it("excludes endpoints with conditions.ready = false", function()
        local slice = make_slice({
            uid       = "uid-2",
            namespace = "default",
            svc_name  = "my-svc",
            ports     = { make_port("http", 80) },
            endpoints = {
                make_endpoint({ "10.0.0.1" }, true),
                make_endpoint({ "10.0.0.2" }, false),   -- NOT ready
            },
        })

        endpointslice.on_added_or_modified(slice)

        local nodes = endpointslice.get_nodes("default/my-svc:http")
        assert.is_not_nil(nodes)
        assert.equals(1, #nodes)
        assert.equals("10.0.0.1", nodes[1].host)
    end)

    it("excludes endpoints with absent conditions", function()
        local slice = make_slice({
            uid       = "uid-3",
            namespace = "default",
            svc_name  = "my-svc",
            ports     = { make_port("http", 80) },
            endpoints = {
                { addresses = { "10.0.0.3" } },   -- no conditions field
            },
        })

        endpointslice.on_added_or_modified(slice)

        local nodes = endpointslice.get_nodes("default/my-svc:http")
        assert.is_nil(nodes)
    end)

    -- ------------------------------------------------------------------ --
    -- MODIFIED — stale node removal                                       --
    -- ------------------------------------------------------------------ --

    it("removes stale nodes on MODIFIED event", function()
        -- Initial state: two ready endpoints
        local slice_v1 = make_slice({
            uid       = "uid-4",
            namespace = "default",
            svc_name  = "my-svc",
            ports     = { make_port("http", 80) },
            endpoints = {
                make_endpoint({ "10.0.0.1" }, true),
                make_endpoint({ "10.0.0.2" }, true),
            },
        })
        endpointslice.on_added_or_modified(slice_v1)

        -- MODIFIED: one endpoint removed (only 10.0.0.1 remains)
        local slice_v2 = make_slice({
            uid       = "uid-4",   -- same UID
            namespace = "default",
            svc_name  = "my-svc",
            ports     = { make_port("http", 80) },
            endpoints = {
                make_endpoint({ "10.0.0.1" }, true),
            },
        })
        endpointslice.on_added_or_modified(slice_v2)

        local nodes = endpointslice.get_nodes("default/my-svc:http")
        assert.is_not_nil(nodes)
        assert.equals(1, #nodes)
        assert.equals("10.0.0.1", nodes[1].host)
    end)

    it("removes all nodes when MODIFIED endpoint list becomes empty", function()
        local slice_v1 = make_slice({
            uid       = "uid-5",
            namespace = "default",
            svc_name  = "my-svc",
            ports     = { make_port("http", 80) },
            endpoints = {
                make_endpoint({ "10.0.0.1" }, true),
            },
        })
        endpointslice.on_added_or_modified(slice_v1)

        -- MODIFIED: all endpoints now not-ready
        local slice_v2 = make_slice({
            uid       = "uid-5",
            namespace = "default",
            svc_name  = "my-svc",
            ports     = { make_port("http", 80) },
            endpoints = {
                make_endpoint({ "10.0.0.1" }, false),
            },
        })
        endpointslice.on_added_or_modified(slice_v2)

        local nodes = endpointslice.get_nodes("default/my-svc:http")
        assert.is_nil(nodes)
    end)

    -- ------------------------------------------------------------------ --
    -- DELETED                                                              --
    -- ------------------------------------------------------------------ --

    it("removes nodes on DELETED event", function()
        local slice = make_slice({
            uid       = "uid-6",
            namespace = "default",
            svc_name  = "my-svc",
            ports     = { make_port("http", 80) },
            endpoints = {
                make_endpoint({ "10.0.0.1" }, true),
                make_endpoint({ "10.0.0.2" }, true),
            },
        })
        endpointslice.on_added_or_modified(slice)

        -- Verify they exist
        assert.is_not_nil(endpointslice.get_nodes("default/my-svc:http"))

        -- Delete the slice
        endpointslice.on_deleted(slice)

        local nodes = endpointslice.get_nodes("default/my-svc:http")
        assert.is_nil(nodes)
    end)

    -- ------------------------------------------------------------------ --
    -- Multiple slices for the same service                                 --
    -- ------------------------------------------------------------------ --

    it("handles multiple slices for the same service independently", function()
        local slice_a = make_slice({
            uid       = "uid-7a",
            namespace = "default",
            svc_name  = "my-svc",
            ports     = { make_port("http", 80) },
            endpoints = {
                make_endpoint({ "10.0.0.1" }, true),
            },
        })
        local slice_b = make_slice({
            uid       = "uid-7b",
            namespace = "default",
            svc_name  = "my-svc",
            ports     = { make_port("http", 80) },
            endpoints = {
                make_endpoint({ "10.0.0.2" }, true),
            },
        })

        endpointslice.on_added_or_modified(slice_a)
        endpointslice.on_added_or_modified(slice_b)

        local nodes = endpointslice.get_nodes("default/my-svc:http")
        assert.is_not_nil(nodes)
        assert.equals(2, #nodes)

        -- Delete only slice_a; slice_b's node must survive
        endpointslice.on_deleted(slice_a)

        nodes = endpointslice.get_nodes("default/my-svc:http")
        assert.is_not_nil(nodes)
        assert.equals(1, #nodes)
        assert.equals("10.0.0.2", nodes[1].host)
    end)

    -- ------------------------------------------------------------------ --
    -- Multiple ports                                                       --
    -- ------------------------------------------------------------------ --

    it("creates separate service keys for each named port", function()
        local slice = make_slice({
            uid       = "uid-8",
            namespace = "default",
            svc_name  = "my-svc",
            ports     = {
                make_port("http",  80),
                make_port("https", 443),
            },
            endpoints = {
                make_endpoint({ "10.0.0.1" }, true),
            },
        })
        endpointslice.on_added_or_modified(slice)

        local http_nodes  = endpointslice.get_nodes("default/my-svc:http")
        local https_nodes = endpointslice.get_nodes("default/my-svc:https")

        assert.is_not_nil(http_nodes)
        assert.is_not_nil(https_nodes)
        assert.equals(1, #http_nodes)
        assert.equals(1, #https_nodes)
        assert.equals(80,  http_nodes[1].port)
        assert.equals(443, https_nodes[1].port)
    end)

    -- ------------------------------------------------------------------ --
    -- Cross-namespace isolation                                            --
    -- ------------------------------------------------------------------ --

    it("isolates services in different namespaces", function()
        local slice_ns1 = make_slice({
            uid       = "uid-9a",
            namespace = "ns1",
            svc_name  = "my-svc",
            ports     = { make_port("http", 80) },
            endpoints = { make_endpoint({ "10.1.0.1" }, true) },
        })
        local slice_ns2 = make_slice({
            uid       = "uid-9b",
            namespace = "ns2",
            svc_name  = "my-svc",
            ports     = { make_port("http", 80) },
            endpoints = { make_endpoint({ "10.2.0.1" }, true) },
        })

        endpointslice.on_added_or_modified(slice_ns1)
        endpointslice.on_added_or_modified(slice_ns2)

        local n1 = endpointslice.get_nodes("ns1/my-svc:http")
        local n2 = endpointslice.get_nodes("ns2/my-svc:http")

        assert.equals(1, #n1)
        assert.equals("10.1.0.1", n1[1].host)
        assert.equals(1, #n2)
        assert.equals("10.2.0.1", n2[1].host)
    end)

    -- ------------------------------------------------------------------ --
    -- Edge cases                                                           --
    -- ------------------------------------------------------------------ --

    it("returns nil for an unknown service key", function()
        assert.is_nil(endpointslice.get_nodes("default/nonexistent:http"))
    end)

    it("ignores slices without kubernetes.io/service-name label", function()
        local slice = {
            metadata  = { uid = "uid-10", namespace = "default", labels = {} },
            ports     = { make_port("http", 80) },
            endpoints = { make_endpoint({ "10.0.0.1" }, true) },
        }
        -- must not error
        endpointslice.on_added_or_modified(slice)
        assert.is_nil(endpointslice.get_nodes("default/:http"))
    end)

    it("ignores slices without uid", function()
        local slice = {
            metadata  = {
                namespace = "default",
                labels    = { ["kubernetes.io/service-name"] = "my-svc" },
            },
            ports     = { make_port("http", 80) },
            endpoints = { make_endpoint({ "10.0.0.1" }, true) },
        }
        endpointslice.on_added_or_modified(slice)
        assert.is_nil(endpointslice.get_nodes("default/my-svc:http"))
    end)

end)
