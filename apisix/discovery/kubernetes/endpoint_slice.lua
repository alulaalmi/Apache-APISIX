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
local type = type
local string = string
local tostring = tostring
local tonumber = tonumber
local setmetatable = setmetatable
local math = math

local ngx = ngx
local log = ngx.log
local ERR = ngx.ERR
local WARN = ngx.WARN
local INFO = ngx.INFO

local cjson = require("cjson.safe")

local _M = {}

-- upstream_hash: { [namespace/service_name] = { [ip:port] = node_weight } }
local upstream_hash = {}

-- Get the service name from an EndpointSlice object.
-- EndpointSlices have a label "kubernetes.io/service-name" pointing to the Service.
local function get_service_name(slice)
    if not slice then
        return nil
    end
    local metadata = slice.metadata
    if not metadata then
        return nil
    end
    local labels = metadata.labels
    if not labels then
        return nil
    end
    return labels["kubernetes.io/service-name"]
end

-- Build the upstream key used in upstream_hash.
local function build_upstream_key(namespace, service_name)
    return namespace .. "/" .. service_name
end

-- Check whether an endpoint is ready to receive traffic.
-- Per the EndpointSlice spec, conditions.ready should be true.
-- If conditions is absent we treat the endpoint as ready (backwards compat).
local function is_endpoint_ready(endpoint)
    if not endpoint then
        return false
    end
    local conditions = endpoint.conditions
    if not conditions then
        -- No conditions means we assume ready (older k8s versions)
        return true
    end
    -- conditions.ready may be nil (unset) or boolean
    local ready = conditions.ready
    if ready == nil then
        return true
    end
    return ready == true
end

-- Build the node table for a single endpoint + port combination.
-- Returns nil if the endpoint is not ready or has no usable address.
local function build_nodes_from_endpoint(endpoint, port_number, default_weight)
    if not is_endpoint_ready(endpoint) then
        return nil
    end

    local addresses = endpoint.addresses
    if not addresses or #addresses == 0 then
        return nil
    end

    local weight = default_weight or 100
    local nodes = {}

    for _, addr in ipairs(addresses) do
        if addr and addr ~= "" then
            local key = addr .. ":" .. tostring(port_number)
            nodes[key] = weight
        end
    end

    return nodes
end

-- Merge source node map into destination node map.
local function merge_nodes(dest, src)
    if not src then
        return
    end
    for k, v in pairs(src) do
        dest[k] = v
    end
end

-- Parse an EndpointSlice object and return a map of { [ip:port] = weight }
-- Only includes endpoints that are ready.
local function parse_endpoint_slice(slice, default_weight)
    local result = {}

    local endpoints = slice.endpoints
    if not endpoints then
        return result
    end

    local ports = slice.ports
    if not ports then
        return result
    end

    for _, endpoint in ipairs(endpoints) do
        -- Skip endpoints that are not ready
        if not is_endpoint_ready(endpoint) then
            log(INFO, "skipping non-ready endpoint: ",
                cjson.encode(endpoint.conditions or {}))
            -- continue
        else
            for _, port_obj in ipairs(ports) do
                local port_number = port_obj.port
                if port_number then
                    local nodes = build_nodes_from_endpoint(
                        endpoint, port_number, default_weight)
                    if nodes then
                        merge_nodes(result, nodes)
                    end
                end
            end
        end
    end

    return result
end

-- Handle an ADDED event for an EndpointSlice.
-- Merges newly discovered nodes into the upstream table.
local function handle_added(slice, default_weight)
    local metadata = slice.metadata
    if not metadata then
        log(ERR, "EndpointSlice ADDED event missing metadata")
        return
    end

    local namespace = metadata.namespace
    local service_name = get_service_name(slice)
    if not namespace or not service_name then
        log(WARN, "EndpointSlice ADDED: cannot determine namespace/service_name")
        return
    end

    local upstream_key = build_upstream_key(namespace, service_name)
    local slice_name = metadata.name or "unknown"

    local new_nodes = parse_endpoint_slice(slice, default_weight)

    if not upstream_hash[upstream_key] then
        upstream_hash[upstream_key] = {}
    end

    -- Store per-slice nodes so we can reconcile on MODIFIED/DELETED
    if not upstream_hash[upstream_key].__slices then
        upstream_hash[upstream_key].__slices = {}
    end

    upstream_hash[upstream_key].__slices[slice_name] = new_nodes

    -- Rebuild the full upstream node list from all slices
    _M.rebuild_upstream(upstream_key)

    log(INFO, "EndpointSlice ADDED: upstream_key=", upstream_key,
        " slice=", slice_name,
        " nodes=", cjson.encode(new_nodes))
end

-- Handle a MODIFIED event for an EndpointSlice.
-- Replaces the slice's contribution to the upstream, removing any stale nodes.
local function handle_modified(slice, default_weight)
    local metadata = slice.metadata
    if not metadata then
        log(ERR, "EndpointSlice MODIFIED event missing metadata")
        return
    end

    local namespace = metadata.namespace
    local service_name = get_service_name(slice)
    if not namespace or not service_name then
        log(WARN, "EndpointSlice MODIFIED: cannot determine namespace/service_name")
        return
    end

    local upstream_key = build_upstream_key(namespace, service_name)
    local slice_name = metadata.name or "unknown"

    -- Parse the updated slice — only ready endpoints are included
    local new_nodes = parse_endpoint_slice(slice, default_weight)

    if not upstream_hash[upstream_key] then
        upstream_hash[upstream_key] = {}
    end
    if not upstream_hash[upstream_key].__slices then
        upstream_hash[upstream_key].__slices = {}
    end

    -- Replace the old slice node set with the new one.
    -- This automatically drops any IPs that were in the old slice but are
    -- no longer present or no longer ready.
    upstream_hash[upstream_key].__slices[slice_name] = new_nodes

    -- Rebuild the full upstream node list from all slices
    _M.rebuild_upstream(upstream_key)

    log(INFO, "EndpointSlice MODIFIED: upstream_key=", upstream_key,
        " slice=", slice_name,
        " nodes=", cjson.encode(new_nodes))
end

-- Handle a DELETED event for an EndpointSlice.
-- Removes all nodes that were contributed by this slice.
local function handle_deleted(slice)
    local metadata = slice.metadata
    if not metadata then
        log(ERR, "EndpointSlice DELETED event missing metadata")
        return
    end

    local namespace = metadata.namespace
    local service_name = get_service_name(slice)
    if not namespace or not service_name then
        log(WARN, "EndpointSlice DELETED: cannot determine namespace/service_name")
        return
    end

    local upstream_key = build_upstream_key(namespace, service_name)
    local slice_name = metadata.name or "unknown"

    if upstream_hash[upstream_key] and
       upstream_hash[upstream_key].__slices then
        -- Remove this slice's contribution entirely
        upstream_hash[upstream_key].__slices[slice_name] = nil

        -- Rebuild the upstream from the remaining slices
        _M.rebuild_upstream(upstream_key)
    end

    log(INFO, "EndpointSlice DELETED: upstream_key=", upstream_key,
        " slice=", slice_name)
end

-- Rebuild the aggregated node list for an upstream from all its slices.
-- Called after every ADDED/MODIFIED/DELETED event.
function _M.rebuild_upstream(upstream_key)
    if not upstream_hash[upstream_key] then
        return
    end

    local slices = upstream_hash[upstream_key].__slices or {}
    local aggregated = {}
    local has_nodes = false

    for _, slice_nodes in pairs(slices) do
        for node_key, weight in pairs(slice_nodes) do
            aggregated[node_key] = weight
            has_nodes = true
        end
    end

    if not has_nodes then
        -- No live nodes at all — clear the upstream so APISIX returns 503
        -- rather than routing to a stale address.
        upstream_hash[upstream_key].__nodes = {}
    else
        upstream_hash[upstream_key].__nodes = aggregated
    end
end

-- Public API -----------------------------------------------------------------

-- Process a single watch event from the Kubernetes API server.
-- `event_type` is one of "ADDED", "MODIFIED", "DELETED".
-- `slice`      is the decoded EndpointSlice object.
-- `default_weight` is used when no per-endpoint weight hint is available.
function _M.process_event(event_type, slice, default_weight)
    if not event_type or not slice then
        log(ERR, "process_event: missing event_type or slice")
        return
    end

    default_weight = default_weight or 100

    if event_type == "ADDED" then
        handle_added(slice, default_weight)
    elseif event_type == "MODIFIED" then
        handle_modified(slice, default_weight)
    elseif event_type == "DELETED" then
        handle_deleted(slice)
    else
        log(WARN, "process_event: unknown event_type: ", event_type)
    end
end

-- Return the current list of upstream nodes for a given service.
-- Returns an array of { host, port, weight } tables, or an empty table.
function _M.get_nodes(namespace, service_name)
    local upstream_key = build_upstream_key(namespace, service_name)
    local entry = upstream_hash[upstream_key]
    if not entry then
        return {}
    end

    local nodes_map = entry.__nodes or {}
    local result = {}

    for node_key, weight in pairs(nodes_map) do
        -- node_key is "ip:port"
        local host, port = node_key:match("^(.+):(%d+)$")
        if host and port then
            result[#result + 1] = {
                host   = host,
                port   = tonumber(port),
                weight = weight,
            }
        end
    end

    return result
end

-- Reset internal state (used in tests).
function _M.reset()
    upstream_hash = {}
end

-- Expose the raw upstream_hash for testing/inspection.
function _M.get_upstream_hash()
    return upstream_hash
end

return _M
