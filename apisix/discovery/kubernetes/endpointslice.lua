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

local ngx = ngx
local ipairs = ipairs
local pairs = pairs
local tostring = tostring
local type = type
local math = math
local string = string
local table = table

local cjson = require("cjson.safe")
local core = require("apisix.core")

local endpoint_dict = ngx.shared["discovery"]

local _M = {}

-- Builds a unique key for an EndpointSlice resource
local function build_key(namespace, name)
    return namespace .. "/" .. name
end

-- Determines if an endpoint is ready for traffic
-- An endpoint is ready if:
--   1. conditions field is absent (treated as ready)
--   2. conditions.ready is nil (treated as ready)
--   3. conditions.ready is explicitly true
-- An endpoint is NOT ready if conditions.ready is explicitly false
--   OR if the endpoint is in terminating state (conditions.terminating == true)
local function is_endpoint_ready(endpoint)
    if not endpoint.conditions then
        return true
    end

    -- If terminating is explicitly true, the endpoint is not ready
    if endpoint.conditions.terminating == true then
        return false
    end

    -- If ready is explicitly false, the endpoint is not ready
    if endpoint.conditions.ready == false then
        return false
    end

    return true
end

-- Extracts ready addresses from an EndpointSlice object
-- Returns a table of { ip -> { port_name -> { host, port, weight } } }
local function extract_ready_nodes(slice)
    local nodes_by_address = {}

    if not slice or not slice.endpoints then
        return nodes_by_address
    end

    local ports = slice.ports or {}

    for _, endpoint in ipairs(slice.endpoints) do
        -- Skip endpoints that are not ready
        if not is_endpoint_ready(endpoint) then
            goto continue_endpoint
        end

        local addresses = endpoint.addresses
        if not addresses or #addresses == 0 then
            goto continue_endpoint
        end

        for _, address in ipairs(addresses) do
            if not nodes_by_address[address] then
                nodes_by_address[address] = {}
            end
            for _, port_info in ipairs(ports) do
                local port_name = port_info.name or tostring(port_info.port)
                local port_num = port_info.port
                if port_num and port_name then
                    nodes_by_address[address][port_name] = {
                        host   = address,
                        port   = port_num,
                        weight = 50,
                    }
                end
            end
        end

        ::continue_endpoint::
    end

    return nodes_by_address
end

-- Serializes nodes from an EndpointSlice into a flat list suitable
-- for storage in the shared dict as an upstream node list.
-- Returns a list of { host, port, weight } tables.
local function serialize_nodes(nodes_by_address)
    local result = {}
    for _, ports in pairs(nodes_by_address) do
        for _, node in pairs(ports) do
            table.insert(result, node)
        end
    end
    -- Sort for stable ordering (deterministic tests / diffs)
    table.sort(result, function(a, b)
        if a.host ~= b.host then
            return a.host < b.host
        end
        return a.port < b.port
    end)
    return result
end

-- Reads the current in-memory cache for a given service key
-- Returns the decoded table or an empty table on miss/error
local function read_service_cache(service_key)
    local raw, err = endpoint_dict:get(service_key)
    if err then
        core.log.error("failed to read discovery dict key=", service_key, " err=", err)
        return {}
    end
    if not raw then
        return {}
    end
    local obj, decode_err = cjson.decode(raw)
    if decode_err then
        core.log.error("failed to decode discovery dict key=", service_key,
                       " err=", decode_err)
        return {}
    end
    return obj or {}
end

-- Writes the current in-memory cache for a given service key
local function write_service_cache(service_key, data)
    local encoded, err = cjson.encode(data)
    if err then
        core.log.error("failed to encode discovery data for key=", service_key,
                       " err=", err)
        return
    end
    local ok, set_err = endpoint_dict:set(service_key, encoded)
    if not ok then
        core.log.error("failed to set discovery dict key=", service_key,
                       " err=", set_err)
    end
end

-- Deletes an EndpointSlice entry from the cache and reconciles
-- the owning service's upstream list.
--
-- The cache structure used here is:
--   "slices/<namespace>/<service_name>" -> JSON { [slice_name] -> [nodes] }
--
-- When a slice is added/modified we update that inner map.
-- When a slice is deleted we remove it from the inner map.
-- The merged node list across all slices for a service is stored under:
--   "<namespace>/<service_name>"
local function get_service_name_from_slice(slice)
    -- EndpointSlices carry a label kubernetes.io/service-name that identifies
    -- which Service they belong to.
    if slice.metadata
       and slice.metadata.labels
       and slice.metadata.labels["kubernetes.io/service-name"] then
        return slice.metadata.labels["kubernetes.io/service-name"]
    end
    return nil
end

-- Reconciles (merges) all known slices for a service into a single upstream
-- node list and writes it to the shared dict.
local function reconcile_service(namespace, service_name, slices_cache)
    local service_key = namespace .. "/" .. service_name
    local merged = {}
    local seen = {} -- dedup by host:port

    for _, nodes in pairs(slices_cache) do
        for _, node in ipairs(nodes) do
            local dedup_key = node.host .. ":" .. tostring(node.port)
            if not seen[dedup_key] then
                seen[dedup_key] = true
                table.insert(merged, node)
            end
        end
    end

    -- Sort for determinism
    table.sort(merged, function(a, b)
        if a.host ~= b.host then
            return a.host < b.host
        end
        return a.port < b.port
    end)

    core.log.info("reconcile service ", service_key,
                  " nodes=", #merged)
    write_service_cache(service_key, merged)
end

-- -------------------------------------------------------------------------
-- Public API consumed by the Kubernetes watch loop
-- -------------------------------------------------------------------------

-- Called when an ADDED or MODIFIED EndpointSlice event is received.
-- Updates the per-slice node list, filters out non-ready endpoints,
-- and reconciles the owning service's upstream node list.
function _M.on_slice_modified(slice)
    if not slice or not slice.metadata then
        core.log.warn("on_slice_modified: received nil or metadata-less slice")
        return
    end

    local namespace  = slice.metadata.namespace
    local slice_name = slice.metadata.name

    if not namespace or not slice_name then
        core.log.warn("on_slice_modified: missing namespace or name")
        return
    end

    local service_name = get_service_name_from_slice(slice)
    if not service_name then
        -- Not associated with a Service – nothing to do
        return
    end

    -- Build ready node list for this slice
    local nodes_by_address = extract_ready_nodes(slice)
    local nodes = serialize_nodes(nodes_by_address)

    -- Load the slice-level cache for this service
    local slices_key = "slices/" .. namespace .. "/" .. service_name
    local slices_cache = read_service_cache(slices_key)

    -- Update (or clear) this slice's contribution
    slices_cache[slice_name] = nodes

    -- Persist the updated slice cache
    write_service_cache(slices_key, slices_cache)

    -- Merge all slices → service upstream list
    reconcile_service(namespace, service_name, slices_cache)
end

-- Called when a DELETED EndpointSlice event is received.
-- Removes the slice's contribution and reconciles the owning service.
function _M.on_slice_deleted(slice)
    if not slice or not slice.metadata then
        core.log.warn("on_slice_deleted: received nil or metadata-less slice")
        return
    end

    local namespace  = slice.metadata.namespace
    local slice_name = slice.metadata.name

    if not namespace or not slice_name then
        core.log.warn("on_slice_deleted: missing namespace or name")
        return
    end

    local service_name = get_service_name_from_slice(slice)
    if not service_name then
        return
    end

    local slices_key = "slices/" .. namespace .. "/" .. service_name
    local slices_cache = read_service_cache(slices_key)

    if slices_cache[slice_name] then
        slices_cache[slice_name] = nil
        write_service_cache(slices_key, slices_cache)
        core.log.info("on_slice_deleted: removed slice ", slice_name,
                      " from service ", namespace, "/", service_name)
    end

    -- Reconcile remaining slices → service upstream list
    reconcile_service(namespace, service_name, slices_cache)
end

-- Dispatches an incoming Kubernetes watch event to the correct handler.
-- event_type is one of: "ADDED", "MODIFIED", "DELETED"
-- slice is the EndpointSlice object from the watch response.
function _M.handle_event(event_type, slice)
    if event_type == "ADDED" or event_type == "MODIFIED" then
        _M.on_slice_modified(slice)
    elseif event_type == "DELETED" then
        _M.on_slice_deleted(slice)
    else
        core.log.warn("handle_event: unknown event_type=", event_type)
    end
end

-- Returns the current upstream node list for a given service.
-- namespace: Kubernetes namespace string
-- service_name: Kubernetes Service name string
-- Returns a (possibly empty) list of { host, port, weight } tables.
function _M.get_nodes(namespace, service_name)
    local service_key = namespace .. "/" .. service_name
    return read_service_cache(service_key)
end

return _M
