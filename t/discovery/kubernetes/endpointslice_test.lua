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
-- Run with: busted t/discovery/kubernetes/endpointslice_test.lua

local busted = require("busted")
local describe = busted.describe
local it = busted.it
local assert = require("luassert")
local before_each = busted.before_each

-- ---------------------------------------------------------------------------
-- Minimal shims so the module can be loaded outside of an NGINX context
-- ---------------------------------------------------------------------------

-- Shared dict shim
local shared_store = {}
local shared_dict_shim = {
    get = function(self, key)
        return shared_store[key], nil
    end,
    set = function(self, key, val)
        shared_store[key] = val
        return true, nil
    end,
}

-- ngx shim
_G.ngx = {
    shared = { discovery = shared_dict_shim },
    log     = function() end,
    ERR     = "error",
    WARN    = "warn",
    INFO    = "info",
}

-- core shim
package.loaded["apisix.core"] = {
    log = {
        error = function(...) end,
        warn  = function(...) end,
        info  = function(...) end,
    },
}

-- cjson.safe shim (use real cjson if available, else a pure-Lua fallback)
local ok, cjson = pcall(require, "cjson.safe")
if not ok then
    -- minimal fallback – good enough for tests
    local json = require("json")  -- lua-json or similar
    package.loaded["cjson.safe"] = {
        encode = json.encode,
        decode = json.decode,
    }
end

-- Now load the module under test
local es = require("apisix.discovery.kubernetes.endpointslice")

-- ---------------------------------------------------------------------------
-- Helper: build a minimal EndpointSlice object
-- ---------------------------------------------------------------------------
local function make_slice(opts)
    opts = opts or {}
    return {
        metadata = {
            namespace = opts.namespace or "default",
            name      = opts.slice_name or "my-service-abc12",
            labels    = {
                ["kubernetes.io/service-name"] = opts.service_name or "my-service",
            },
        },
        endpoints = opts.endpoints or {},
        ports     = opts.ports or {
            { name = "http", port = 8080 },
        },
    }
end

local function ready_endpoint(ips)
    return {
        addresses  = ips,
        conditions = { ready = true },
    }
end

local function not_ready_endpoint(ips)
    return {
        addresses  = ips,
        conditions = { ready = false },
    }
end

local function terminating_endpoint(ips)
    return {
        addresses  = ips,
        conditions = { ready = true, terminating = true },
    }
end

-- ---------------------------------------------------------------------------
-- Tests
-- ---------------------------------------------------------------------------

describe("EndpointSlice discovery", function()

    before_each(function()
        -- Reset the in-memory store before every test
        shared_store = {}
    end)

    -- -----------------------------------------------------------------------
    describe("ADDED event", function()
        it("adds ready endpoints to the upstream list", function()
            local slice = make_slice({
                endpoints = {
                    ready_endpoint({ "10.0.0.1", "10.0.0.2" }),
                },
            })
            es.handle_event("ADDED", slice)

            local nodes = es.get_nodes("default", "my-service")
            assert.equals(2, #nodes)
            -- Nodes should include both IPs on port 8080
            local hosts = {}
            for _, n in ipairs(nodes) do
                hosts[n.host] = n.port
            end
            assert.equals(8080, hosts["10.0.0.1"])
            assert.equals(8080, hosts["10.0.0.2"])
        end)

        it("excludes not-ready endpoints", function()
            local slice = make_slice({
                endpoints = {
                    ready_endpoint({ "10.0.0.1" }),
                    not_ready_endpoint({ "10.0.0.99" }),
                },
            })
            es.handle_event("ADDED", slice)

            local nodes = es.get_nodes("default", "my-service")
            assert.equals(1, #nodes)
            assert.equals("10.0.0.1", nodes[1].host)
        end)

        it("excludes terminating endpoints", function()
            local slice = make_slice({
                endpoints = {
                    ready_endpoint({ "10.0.0.1" }),
                    terminating_endpoint({ "10.0.0.50" }),
                },
            })
            es.handle_event("ADDED", slice)

            local nodes = es.get_nodes("default", "my-service")
            assert.equals(1, #nodes)
            assert.equals("10.0.0.1", nodes[1].host)
        end)

        it("treats endpoints with no conditions as ready", function()
            local slice = make_slice({
                endpoints = {
                    { addresses = { "10.0.0.7" } },
                },
            })
            es.handle_event("ADDED", slice)

            local nodes = es.get_nodes("default", "my-service")
            assert.equals(1, #nodes)
            assert.equals("10.0.0.7", nodes[1].host)
        end)
    end)

    -- -----------------------------------------------------------------------
    describe("MODIFIED event", function()
        it("updates the upstream list when an endpoint becomes not-ready", function()
            -- Initial state: two ready pods
            local slice = make_slice({
                endpoints = {
                    ready_endpoint({ "10.0.0.1" }),
                    ready_endpoint({ "10.0.0.2" }),
                },
            })
            es.handle_event("ADDED", slice)
            assert.equals(2, #es.get_nodes("default", "my-service"))

            -- Pod 10.0.0.2 is now terminating
            local updated_slice = make_slice({
                endpoints = {
                    ready_endpoint({ "10.0.0.1" }),
                    not_ready_endpoint({ "10.0.0.2" }),
                },
            })
            es.handle_event("MODIFIED", updated_slice)

            local nodes = es.get_nodes("default", "my-service")
            assert.equals(1, #nodes)
            assert.equals("10.0.0.1", nodes[1].host)
        end)

        it("removes all nodes when all endpoints become not-ready", function()
            local slice = make_slice({
                endpoints = {
                    ready_endpoint({ "10.0.0.1" }),
                },
            })
            es.handle_event("ADDED", slice)

            local updated = make_slice({
                endpoints = {
                    not_ready_endpoint({ "10.0.0.1" }),
                },
            })
            es.handle_event("MODIFIED", updated)

            local nodes = es.get_nodes("default", "my-service")
            assert.equals(0, #nodes)
        end)

        it("handles endpoint address removal (pod deleted mid-slice)", function()
            local slice = make_slice({
                endpoints = {
                    ready_endpoint({ "10.0.0.1", "10.0.0.2", "10.0.0.3" }),
                },
            })
            es.handle_event("ADDED", slice)
            assert.equals(3, #es.get_nodes("default", "my-service"))

            -- 10.0.0.2 removed from the slice entirely
            local updated = make_slice({
                endpoints = {
                    ready_endpoint({ "10.0.0.1", "10.0.0.3" }),
                },
            })
            es.handle_event("MODIFIED", updated)

            local nodes = es.get_nodes("default", "my-service")
            assert.equals(2, #nodes)
            local hosts = {}
            for _, n in ipairs(nodes) do hosts[n.host] = true end
            assert.is_nil(hosts["10.0.0.2"])
        end)
    end)

    -- -----------------------------------------------------------------------
    describe("DELETED event", function()
        it("removes all nodes when the slice is deleted", function()
            local slice = make_slice({
                endpoints = {
                    ready_endpoint({ "10.0.0.1" }),
                    ready_endpoint({ "10.0.0.2" }),
                },
            })
            es.handle_event("ADDED", slice)
            assert.equals(2, #es.get_nodes("default", "my-service"))

            es.handle_event("DELETED", slice)

            local nodes = es.get_nodes("default", "my-service")
            assert.equals(0, #nodes)
        end)

        it("only removes nodes from the deleted slice when multiple slices exist", function()
            -- Slice A
            local slice_a = make_slice({
                slice_name = "my-service-aaa",
                endpoints  = { ready_endpoint({ "10.0.0.1" }) },
            })
            -- Slice B
            local slice_b = make_slice({
                slice_name = "my-service-bbb",
                endpoints  = { ready_endpoint({ "10.0.0.2" }) },
            })
            es.handle_event("ADDED", slice_a)
            es.handle_event("ADDED", slice_b)
            assert.equals(2, #es.get_nodes("default", "my-service"))

            -- Delete slice B
            es.handle_event("DELETED", slice_b)

            local nodes = es.get_nodes("default", "my-service")
            assert.equals(1, #nodes)
            assert.equals("10.0.0.1", nodes[1].host)
        end)

        it("is idempotent when deleting a non-existent slice", function()
            local slice = make_slice({
                endpoints = { ready_endpoint({ "10.0.0.1" }) },
            })
            es.handle_event("ADDED", slice)

            local ghost = make_slice({
                slice_name = "ghost-slice-xyz",
                endpoints  = {},
            })
            -- Should not error
            es.handle_event("DELETED", ghost)

            local nodes = es.get_nodes("default", "my-service")
            assert.equals(1, #nodes)
        end)
    end)

    -- -----------------------------------------------------------------------
    describe("edge cases", function()
        it("ignores slices without the service-name label", function()
            local slice = {
                metadata = {
                    namespace = "default",
                    name      = "orphan-slice",
                    labels    = {},
                },
                endpoints = { ready_endpoint({ "10.0.0.1" }) },
                ports     = { { name = "http", port = 8080 } },
            }
            es.handle_event("ADDED", slice)
            -- No upstream should be created
            local nodes = es.get_nodes("default", "orphan-slice")
            assert.equals(0, #nodes)
        end)

        it("handles nil slice gracefully", function()
            assert.has_no.errors(function()
                es.handle_event("ADDED", nil)
            end)
        end)

        it("handles empty endpoints list", function()
            local slice = make_slice({ endpoints = {} })
            es.handle_event("ADDED", slice)
            local nodes = es.get_nodes("default", "my-service")
            assert.equals(0, #nodes)
        end)

        it("deduplicates nodes appearing in multiple slices", function()
            -- Same IP appears in two slices (should only appear once in merged list)
            local slice_a = make_slice({
                slice_name = "svc-aaa",
                endpoints  = { ready_endpoint({ "10.0.0.1" }) },
            })
            local slice_b = make_slice({
                slice_name = "svc-bbb",
                endpoints  = { ready_endpoint({ "10.0.0.1" }) },
            })
            es.handle_event("ADDED", slice_a)
            es.handle_event("ADDED", slice_b)

            local nodes = es.get_nodes("default", "my-service")
            assert.equals(1, #nodes)
        end)

        it("handles unknown event types without error", function()
            assert.has_no.errors(function()
                local slice = make_slice({ endpoints = {} })
                es.handle_event("BOOKMARK", slice)
            end)
        end)
    end)

end)
