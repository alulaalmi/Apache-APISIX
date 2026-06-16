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

local ipairs = ipairs
local pairs = pairs
local tostring = tostring
local tonumber = tonumber
local type = type

local ngx = ngx
local log = ngx.log
local ERR = ngx.ERR
local WARN = ngx.WARN

local table = table
local tab_insert = table.insert
local tab_remove = table.remove

local cjson = require("cjson.safe")

local _M = {}

-- upstream_nodes is a nested table:
-- upstream_nodes[svc_key][slice_name] = { {host=..., port=..., weight=...}, ... }
local upstream_nodes = {}

-- Returns the service key from an EndpointSlice object.
-- The service name is stored in labels["kubernetes.io/service-name"].
local function get_service_key(slice)
    local meta = slice.metadata
    if not meta then
        return nil
    end
    local namespace = meta.namespace
    local labels = meta.labels
    if not labels then
        return nil
    end
    local svc_name = labels["kubernetes.io/service-name"]
    if not namespace or not svc_name then
        return nil
    end
    return namespace .. "/" .. svc_name
end

-- Flatten all slice node tables for a given service key into a single list.
local function flatten_nodes(svc_key)
    local slices = upstream_nodes[svc_key]
    if not slices then
        return {}
    end
    local result = {}
    for _, nodes in pairs(slices) do
        for _, node in ipairs(nodes) do
            tab_insert(result, node)
        end
    end
    return result
end

-- Build the node list from a single EndpointSlice object,
-- filtering out endpoints that are not ready.
local function build_nodes_from_slice(slice, default_weight)
    default_weight = default_weight or 100

    local ports = slice.ports
    local endpoints = slice.endpoints

    if not ports or not endpoints then
        return {}
    end

    local nodes = {}

    for _, endpoint in ipairs(endpoints) do
        -- Filter out endpoints that are not ready
        local conditions = endpoint.conditions
        if conditions then
            -- conditions.ready may be nil (treat as ready) or false (skip)
            if conditions.ready == false then
                goto continue
            end
            -- Also filter terminating endpoints
            if conditions.terminating == true then
                goto continue
            end
        end

        local addresses = endpoint.addresses
        if not addresses or #addresses == 0 then
            goto continue
        end

        for _, port_obj in ipairs(ports) do
            local port = port_obj.port
            if not port then
                goto next_port
            end
            port = tonumber(port)
            if not port then
                goto next_port
            end

            for _, address in ipairs(addresses) do
                tab_insert(nodes, {
                    host   = address,
                    port   = port,
                    weight = default_weight,
                })
            end

            ::next_port::
        end

        ::continue::
    end

    return nodes
end

-- Handle an ADDED event for an EndpointSlice.
function _M.on_added(slice, default_weight, update_upstream_fn)
    local svc_key = get_service_key(slice)
    if not svc_key then
        log(WARN, "EndpointSlice missing service label, skipping")
        return
    end

    local slice_name = slice.metadata and slice.metadata.name
    if not slice_name then
        log(WARN, "EndpointSlice missing metadata.name, skipping")
        return
    end

    if not upstream_nodes[svc_key] then
        upstream_nodes[svc_key] = {}
    end

    local nodes = build_nodes_from_slice(slice, default_weight)
    upstream_nodes[svc_key][slice_name] = nodes

    local all_nodes = flatten_nodes(svc_key)
    update_upstream_fn(svc_key, all_nodes)
end

-- Handle a MODIFIED event for an EndpointSlice.
-- This fully replaces the slice's node contribution and reconciles stale entries.
function _M.on_modified(slice, default_weight, update_upstream_fn)
    local svc_key = get_service_key(slice)
    if not svc_key then
        log(WARN, "EndpointSlice missing service label, skipping")
        return
    end

    local slice_name = slice.metadata and slice.metadata.name
    if not slice_name then
        log(WARN, "EndpointSlice missing metadata.name, skipping")
        return
    end

    if not upstream_nodes[svc_key] then
        upstream_nodes[svc_key] = {}
    end

    -- Fully replace nodes for this slice (removes stale endpoints automatically)
    local nodes = build_nodes_from_slice(slice, default_weight)
    upstream_nodes[svc_key][slice_name] = nodes

    -- Flatten all slices for this service and push updated list upstream
    local all_nodes = flatten_nodes(svc_key)
    update_upstream_fn(svc_key, all_nodes)
end

-- Handle a DELETED event for an EndpointSlice.
-- Removes all nodes contributed by this slice from the upstream.
function _M.on_deleted(slice, update_upstream_fn)
    local svc_key = get_service_key(slice)
    if not svc_key then
        log(WARN, "EndpointSlice missing service label, skipping")
        return
    end

    local slice_name = slice.metadata and slice.metadata.name
    if not slice_name then
        log(WARN, "EndpointSlice missing metadata.name, skipping")
        return
    end

    if upstream_nodes[svc_key] then
        -- Remove this slice's contribution entirely
        upstream_nodes[svc_key][slice_name] = nil

        -- If no slices remain for this service, clean up the table entry
        local has_slices = false
        for _ in pairs(upstream_nodes[svc_key]) do
            has_slices = true
            break
        end
        if not has_slices then
            upstream_nodes[svc_key] = nil
        end
    end

    local all_nodes = flatten_nodes(svc_key)
    update_upstream_fn(svc_key, all_nodes)
end

-- Dispatch a watch event received from the Kubernetes API server.
-- event_type is one of: "ADDED", "MODIFIED", "DELETED"
function _M.dispatch(event_type, slice, default_weight, update_upstream_fn)
    if event_type == "ADDED" then
        _M.on_added(slice, default_weight, update_upstream_fn)
    elseif event_type == "MODIFIED" then
        _M.on_modified(slice, default_weight, update_upstream_fn)
    elseif event_type == "DELETED" then
        _M.on_deleted(slice, update_upstream_fn)
    else
        log(WARN, "unknown EndpointSlice event type: ", tostring(event_type))
    end
end

-- Reset internal state (for testing or re-sync).
function _M.reset()
    upstream_nodes = {}
end

-- Get a snapshot of current upstream nodes for a service key (for testing/debugging).
function _M.get_nodes(svc_key)
    return flatten_nodes(svc_key)
end

return _M
