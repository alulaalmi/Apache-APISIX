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

local ipairs   = ipairs
local pairs    = pairs
local type     = type
local tostring = tostring
local ngx_log  = ngx.log
local ngx_ERR  = ngx.ERR
local ngx_WARN = ngx.WARN
local ngx_INFO = ngx.INFO

local _M = {}

-- upstream_nodes is a two-level map:
--   upstream_nodes[service_key][endpoint_ip:port] = { host, port, weight }
-- where service_key is "namespace/service-name:port-name"
local upstream_nodes = {}

-- slice_to_keys maps each EndpointSlice UID to the set of service_keys it contributed nodes to
-- slice_to_keys[slice_uid][service_key] = true
local slice_to_keys = {}

local DEFAULT_WEIGHT = 100

--- Build the canonical service key used to look up upstream nodes.
-- @param namespace  string  Kubernetes namespace
-- @param svc_name   string  Value of the kubernetes.io/service-name label
-- @param port_name  string  Port name (or port number stringified when name is absent)
-- @return string
local function make_service_key(namespace, svc_name, port_name)
    return namespace .. "/" .. svc_name .. ":" .. port_name
end

--- Return true when an endpoint is considered ready to receive traffic.
-- An endpoint is ready when conditions.ready is explicitly true.
-- When the field is absent or false the endpoint is excluded.
local function endpoint_is_ready(endpoint)
    if type(endpoint.conditions) ~= "table" then
        return false
    end
    return endpoint.conditions.ready == true
end

--- Collect all healthy (address, port) pairs from an EndpointSlice object
-- and return them as a flat table indexed by "ip:port" with node value tables.
--
-- @param slice  table  Parsed EndpointSlice Kubernetes object
-- @return       table  { ["ip:port"] = { host=, port=, weight= }, ... }
local function collect_nodes_from_slice(slice)
    local nodes = {}

    local endpoints = slice.endpoints
    if type(endpoints) ~= "table" then
        return nodes
    end

    local ports = slice.ports
    if type(ports) ~= "table" then
        return nodes
    end

    for _, endpoint in ipairs(endpoints) do
        if endpoint_is_ready(endpoint) then
            local addresses = endpoint.addresses
            if type(addresses) == "table" then
                for _, addr in ipairs(addresses) do
                    for _, port_def in ipairs(ports) do
                        local port = port_def.port
                        if port then
                            local key = addr .. ":" .. tostring(port)
                            nodes[key] = {
                                host   = addr,
                                port   = port,
                                weight = DEFAULT_WEIGHT,
                            }
                        end
                    end
                end
            end
        end
    end

    return nodes
end

--- Extract the kubernetes.io/service-name label from an EndpointSlice.
local function get_service_name(slice)
    local metadata = slice.metadata
    if type(metadata) ~= "table" then
        return nil
    end
    local labels = metadata.labels
    if type(labels) ~= "table" then
        return nil
    end
    return labels["kubernetes.io/service-name"]
end

--- Return the slice UID, used as a stable identifier across MODIFIED events.
local function get_slice_uid(slice)
    local metadata = slice.metadata
    if type(metadata) ~= "table" then
        return nil
    end
    return metadata.uid
end

--- Return the namespace of the slice.
local function get_namespace(slice)
    local metadata = slice.metadata
    if type(metadata) ~= "table" then
        return nil
    end
    return metadata.namespace
end

--- Internal: remove all node contributions made by a specific slice UID.
local function remove_slice_nodes(slice_uid)
    local keys = slice_to_keys[slice_uid]
    if not keys then
        return
    end

    for service_key, _ in pairs(keys) do
        local svc_nodes = upstream_nodes[service_key]
        if svc_nodes then
            -- svc_nodes["__slices__"] is a sub-map: slice_uid -> { node_keys }
            local slices = svc_nodes["__slices__"]
            if slices and slices[slice_uid] then
                for node_key, _ in pairs(slices[slice_uid]) do
                    svc_nodes[node_key] = nil
                end
                slices[slice_uid] = nil
            end

            -- Clean up empty service entries
            local has_nodes = false
            for k, _ in pairs(svc_nodes) do
                if k ~= "__slices__" then
                    has_nodes = true
                    break
                end
            end
            if not has_nodes then
                upstream_nodes[service_key] = nil
            end
        end
    end

    slice_to_keys[slice_uid] = nil
end

--- Internal: insert or replace node contributions for a specific slice.
local function upsert_slice_nodes(slice_uid, service_key, nodes)
    -- Ensure the service entry exists
    if not upstream_nodes[service_key] then
        upstream_nodes[service_key] = { ["__slices__"] = {} }
    end

    local svc_nodes = upstream_nodes[service_key]
    if not svc_nodes["__slices__"] then
        svc_nodes["__slices__"] = {}
    end

    -- Remove old nodes that this slice previously contributed for this service_key
    local old_node_keys = svc_nodes["__slices__"][slice_uid]
    if old_node_keys then
        for node_key, _ in pairs(old_node_keys) do
            svc_nodes[node_key] = nil
        end
    end

    -- Insert new nodes
    local new_node_keys = {}
    for node_key, node in pairs(nodes) do
        svc_nodes[node_key] = node
        new_node_keys[node_key] = true
    end
    svc_nodes["__slices__"][slice_uid] = new_node_keys

    -- Track which service_key this slice contributed to
    if not slice_to_keys[slice_uid] then
        slice_to_keys[slice_uid] = {}
    end
    slice_to_keys[slice_uid][service_key] = true
end

--- Handle an ADDED or MODIFIED EndpointSlice event.
function _M.on_added_or_modified(slice)
    local slice_uid = get_slice_uid(slice)
    if not slice_uid then
        ngx_log(ngx_WARN, "EndpointSlice has no UID, skipping")
        return
    end

    local namespace = get_namespace(slice)
    if not namespace then
        ngx_log(ngx_WARN, "EndpointSlice has no namespace, skipping")
        return
    end

    local svc_name = get_service_name(slice)
    if not svc_name then
        ngx_log(ngx_WARN, "EndpointSlice missing kubernetes.io/service-name label, skipping")
        return
    end

    -- Determine the set of port names / numbers this slice exposes.
    local ports = slice.ports
    if type(ports) ~= "table" then
        ngx_log(ngx_WARN, "EndpointSlice ", slice_uid, " has no ports, removing stale nodes")
        remove_slice_nodes(slice_uid)
        return
    end

    -- First, remove all previous contributions of this slice so that nodes
    -- which disappeared in this MODIFIED event are cleaned up.
    remove_slice_nodes(slice_uid)

    -- Collect only the ready nodes from this slice.
    local nodes = collect_nodes_from_slice(slice)

    -- Group nodes by port name so each port maps to its own service key.
    -- APISIX treats each named port as a separate upstream.
    for _, port_def in ipairs(ports) do
        local port_name = port_def.name or tostring(port_def.port)
        local service_key = make_service_key(namespace, svc_name, port_name)

        -- Filter nodes relevant to this port
        local port_nodes = {}
        for node_key, node in pairs(nodes) do
            if tostring(node.port) == tostring(port_def.port) then
                port_nodes[node_key] = node
            end
        end

        upsert_slice_nodes(slice_uid, service_key, port_nodes)

        ngx_log(ngx_INFO, "EndpointSlice ", slice_uid, ": upserted ", #port_nodes,
                " ready nodes for ", service_key)
    end
end

--- Handle a DELETED EndpointSlice event.
function _M.on_deleted(slice)
    local slice_uid = get_slice_uid(slice)
    if not slice_uid then
        ngx_log(ngx_WARN, "DELETED EndpointSlice has no UID, skipping")
        return
    end

    ngx_log(ngx_INFO, "EndpointSlice ", slice_uid, ": removing all nodes on DELETE")
    remove_slice_nodes(slice_uid)
end

--- Return a flat list of upstream nodes for a given service key.
-- This is the function called by the APISIX discovery framework.
-- @param service_key  string  e.g. "default/my-svc:http"
-- @return table|nil  Array of { host=, port=, weight= }
function _M.get_nodes(service_key)
    local svc_nodes = upstream_nodes[service_key]
    if not svc_nodes then
        return nil
    end

    local result = {}
    local count  = 0
    for k, v in pairs(svc_nodes) do
        if k ~= "__slices__" then
            count = count + 1
            result[count] = v
        end
    end

    if count == 0 then
        return nil
    end
    return result
end

--- Reset all state — used by unit tests and reload logic.
function _M.reset()
    upstream_nodes = {}
    slice_to_keys  = {}
end

--- Expose raw state for testing purposes only.
function _M._upstream_nodes()
    return upstream_nodes
end

function _M._slice_to_keys()
    return slice_to_keys
end

return _M
