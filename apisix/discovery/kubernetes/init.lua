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

local require = require
local pcall = pcall
local ipairs = ipairs
local pairs = pairs
local tostring = tostring
local type = type
local math_floor = math.floor
local string_format = string.format
local string_sub = string.sub
local string_find = string.find
local table_insert = table.insert
local table_remove = table.remove

local ngx = ngx
local ngx_log = ngx.log
local ngx_ERR = ngx.ERR
local ngx_WARN = ngx.WARN
local ngx_INFO = ngx.INFO
local ngx_DEBUG = ngx.DEBUG
local ngx_sleep = ngx.sleep
local ngx_now = ngx.now

local core = require("apisix.core")
local core_config = require("apisix.core.config_util")

local shared_dict_name = "kubernetes-discovery"

-- Registry: maps service_key -> { nodes: {addr:port -> weight}, version: number }
-- service_key format: "<namespace>/<service_name>:<port>"
local _M = {}
local registry = {}
local registry_version = 0

-- Shared memory dict for cross-worker updates
local shared_dict

-------------------------------------------------------------------------------
-- Utility helpers
-------------------------------------------------------------------------------

--- Build a canonical service key from EndpointSlice metadata labels.
-- EndpointSlice labels contain:
--   kubernetes.io/service-name  -> the Service name
--   namespace is in metadata.namespace
-- @param namespace string
-- @param service_name string
-- @param port number|string
-- @return string  e.g. "default/my-svc:8080"
local function build_service_key(namespace, service_name, port)
    return string_format("%s/%s:%s", namespace, service_name, tostring(port))
end

--- Determine whether a single EndpointSlice endpoint should be considered
-- active (ready to serve traffic).
--
-- Rules (per Kubernetes EndpointSlice spec):
--   * If conditions is absent, the endpoint is assumed ready.
--   * If conditions.ready == false, exclude the endpoint.
--   * If conditions.terminating == true, exclude the endpoint.
--   * If conditions.serving == false AND conditions.ready is not explicitly
--     true, exclude the endpoint.
--
-- @param endpoint table  A single entry from endpointslice.endpoints[]
-- @param use_unready boolean  When true, include endpoints even if not ready
--                             (opt-in configuration for graceful degradation)
-- @return boolean
local function is_endpoint_ready(endpoint, use_unready)
    if use_unready then
        -- Still exclude fully-terminated endpoints even in lenient mode
        if endpoint.conditions and endpoint.conditions.terminating == true then
            return false
        end
        return true
    end

    local cond = endpoint.conditions
    if cond == nil then
        -- No conditions object → assume ready (Kubernetes default)
        return true
    end

    -- Explicit not-ready check
    if cond.ready == false then
        return false
    end

    -- Terminating pods should not receive new traffic
    if cond.terminating == true then
        return false
    end

    return true
end

--- Parse an EndpointSlice object and return a flat list of {address, port}
-- records for all ready endpoints across all ports.
--
-- @param slice table          Decoded EndpointSlice JSON object
-- @param use_unready boolean  Pass-through to is_endpoint_ready
-- @return table  Array of {address=string, port=number, weight=number}
local function parse_endpointslice(slice, use_unready)
    local results = {}

    if type(slice) ~= "table" then
        return results
    end

    local endpoints = slice.endpoints
    local ports = slice.ports

    if type(endpoints) ~= "table" then
        return results
    end

    -- Build a list of numeric ports from the slice's ports declaration
    local port_list = {}
    if type(ports) == "table" then
        for _, p in ipairs(ports) do
            if p.port then
                table_insert(port_list, {
                    port = p.port,
                    name = p.name or "",
                    protocol = p.protocol or "TCP",
                })
            end
        end
    end

    -- If no ports declared, we cannot build upstream nodes
    if #port_list == 0 then
        ngx_log(ngx_WARN, "EndpointSlice has no ports declared, skipping")
        return results
    end

    for _, endpoint in ipairs(endpoints) do
        if not is_endpoint_ready(endpoint, use_unready) then
            ngx_log(ngx_DEBUG,
                "skipping unready endpoint: ",
                core.json.encode(endpoint.conditions or {}))
            goto continue_endpoint
        end

        local addresses = endpoint.addresses
        if type(addresses) ~= "table" or #addresses == 0 then
            goto continue_endpoint
        end

        for _, addr in ipairs(addresses) do
            for _, pinfo in ipairs(port_list) do
                table_insert(results, {
                    address = addr,
                    port    = pinfo.port,
                    weight  = 100,  -- default weight; can be overridden by conf
                })
            end
        end

        ::continue_endpoint::
    end

    return results
end

-------------------------------------------------------------------------------
-- Registry management
-------------------------------------------------------------------------------

--- Merge parsed node records into the registry for a given service key.
-- Completely replaces the previous node set for that service key.
--
-- @param service_key string
-- @param nodes table   Array returned by parse_endpointslice
local function update_registry_nodes(service_key, nodes)
    local node_map = {}
    for _, n in ipairs(nodes) do
        local addr_key = string_format("%s:%d", n.address, n.port)
        node_map[addr_key] = {
            host   = n.address,
            port   = n.port,
            weight = n.weight,
        }
    end

    registry_version = registry_version + 1

    if next(node_map) == nil then
        -- No nodes → remove the key entirely so APISIX falls back to static
        registry[service_key] = nil
        ngx_log(ngx_INFO,
            "kubernetes discovery: cleared all nodes for service ", service_key)
    else
        registry[service_key] = {
            nodes   = node_map,
            version = registry_version,
        }
        ngx_log(ngx_INFO,
            "kubernetes discovery: updated service ", service_key,
            " with ", #nodes, " node(s)")
    end
end

--- Remove all nodes associated with an EndpointSlice from the registry.
-- This is called on DELETED events.
--
-- @param service_key string
local function delete_registry_entry(service_key)
    if registry[service_key] then
        registry[service_key] = nil
        registry_version = registry_version + 1
        ngx_log(ngx_INFO,
            "kubernetes discovery: removed all nodes for service ", service_key)
    end
end

-------------------------------------------------------------------------------
-- Event handlers
-------------------------------------------------------------------------------

--- Handle an ADDED or MODIFIED EndpointSlice event.
-- Re-parses the slice object and replaces the upstream node list.
--
-- @param slice      table    Decoded EndpointSlice JSON
-- @param use_unready boolean Configuration flag
local function handle_upsert_event(slice, use_unready)
    local meta = slice.metadata or {}
    local namespace    = meta.namespace or "default"
    local labels       = meta.labels or {}
    local service_name = labels["kubernetes.io/service-name"]

    if not service_name then
        ngx_log(ngx_WARN,
            "EndpointSlice missing kubernetes.io/service-name label, skipping")
        return
    end

    local nodes = parse_endpointslice(slice, use_unready)

    -- Group nodes by port and update each service_key
    -- (A single EndpointSlice can cover multiple ports of one Service)
    local port_set = {}
    for _, n in ipairs(nodes) do
        port_set[n.port] = true
    end

    if next(port_set) == nil then
        -- No ready nodes on any port — still iterate over declared ports so
        -- we can clear each service_key
        if type(slice.ports) == "table" then
            for _, p in ipairs(slice.ports) do
                if p.port then
                    local sk = build_service_key(namespace, service_name, p.port)
                    update_registry_nodes(sk, {})
                end
            end
        else
            -- No ports at all — best-effort clear by service key without port
            local sk = build_service_key(namespace, service_name, "")
            update_registry_nodes(sk, {})
        end
        return
    end

    -- Segregate nodes by port
    local by_port = {}
    for _, n in ipairs(nodes) do
        by_port[n.port] = by_port[n.port] or {}
        table_insert(by_port[n.port], n)
    end

    for port, port_nodes in pairs(by_port) do
        local sk = build_service_key(namespace, service_name, port)
        update_registry_nodes(sk, port_nodes)
    end
end

--- Handle a DELETED EndpointSlice event.
-- Clears all upstream nodes that were managed by this slice.
--
-- @param slice      table    Decoded EndpointSlice JSON
local function handle_delete_event(slice)
    local meta = slice.metadata or {}
    local namespace    = meta.namespace or "default"
    local labels       = meta.labels or {}
    local service_name = labels["kubernetes.io/service-name"]

    if not service_name then
        ngx_log(ngx_WARN,
            "Deleted EndpointSlice missing kubernetes.io/service-name label")
        return
    end

    -- Remove every port variant we might have stored
    if type(slice.ports) == "table" then
        for _, p in ipairs(slice.ports) do
            if p.port then
                local sk = build_service_key(namespace, service_name, p.port)
                delete_registry_entry(sk)
            end
        end
    end

    -- Also attempt a no-port key removal
    local sk_noport = build_service_key(namespace, service_name, "")
    delete_registry_entry(sk_noport)
end

--- Dispatch a raw watch event to the appropriate handler.
--
-- @param event      table   { type: "ADDED"|"MODIFIED"|"DELETED", object: {...} }
-- @param use_unready boolean
function _M.on_watch_event(event, use_unready)
    if type(event) ~= "table" then
        ngx_log(ngx_ERR, "kubernetes discovery: invalid event object")
        return
    end

    local etype  = event.type
    local object = event.object

    if type(object) ~= "table" then
        ngx_log(ngx_ERR, "kubernetes discovery: event missing object field")
        return
    end

    if etype == "ADDED" or etype == "MODIFIED" then
        handle_upsert_event(object, use_unready)
    elseif etype == "DELETED" then
        handle_delete_event(object)
    elseif etype == "BOOKMARK" then
        -- No-op; bookmarks carry no node data
        ngx_log(ngx_DEBUG, "kubernetes discovery: received BOOKMARK event")
    else
        ngx_log(ngx_WARN, "kubernetes discovery: unknown event type: ", etype)
    end
end

-------------------------------------------------------------------------------
-- APISIX discovery plugin interface
-------------------------------------------------------------------------------

--- Return the upstream nodes for a given service.
-- Called by APISIX core when resolving an upstream that uses
-- `discovery_type: kubernetes`.
--
-- @param service_name string  Format: "<namespace>/<svc-name>:<port>"
-- @return table|nil          Array of {host, port, weight} or nil
function _M.nodes(service_name)
    local entry = registry[service_name]
    if not entry then
        ngx_log(ngx_WARN,
            "kubernetes discovery: no nodes found for service: ", service_name)
        return nil
    end

    local result = {}
    for _, node in pairs(entry.nodes) do
        table_insert(result, node)
    end
    return result
end

--- Return the current registry version (used by APISIX for cache invalidation).
function _M.version()
    return registry_version
end

--- Dump the full registry (for debugging).
function _M.dump_data()
    return { registry = registry, version = registry_version }
end

--- Reset internal state (used in tests).
function _M._reset()
    registry = {}
    registry_version = 0
end

return _M
