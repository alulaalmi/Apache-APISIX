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

local ipairs = ipairs
local pairs = pairs
local tostring = tostring
local tonumber = tonumber
local string = string
local table = table
local math = math

local core = require("apisix.core")
local util = require("apisix.discovery.kubernetes.util")

local log = core.log

local _M = {}

-- Build a unique key for an EndpointSlice resource
local function build_slice_key(namespace, name)
    return namespace .. "/" .. name
end

-- Extract the service name from an EndpointSlice's labels
-- EndpointSlices created by Kubernetes have a label: kubernetes.io/service-name
local function get_service_name(slice)
    if not slice.metadata or not slice.metadata.labels then
        return nil
    end
    return slice.metadata.labels["kubernetes.io/service-name"]
end

-- Build a node entry from an endpoint address and port
local function build_node(address, port_obj)
    local port = port_obj.port
    if not port then
        return nil
    end
    return {
        host = address,
        port = tonumber(port),
        weight = 100,
    }
end

-- Determine if an endpoint is ready/healthy
-- An endpoint is considered ready when:
--   - conditions is nil (assume ready), OR
--   - conditions.ready is nil (assume ready), OR
--   - conditions.ready is explicitly true
local function is_endpoint_ready(endpoint)
    if not endpoint.conditions then
        return true
    end
    local ready = endpoint.conditions.ready
    if ready == nil then
        return true
    end
    return ready == true
end

-- Parse an EndpointSlice object and return a map of:
--   port_name -> list of {host, port, weight} nodes
-- Only includes endpoints where conditions.ready == true (or nil)
local function parse_slice_nodes(slice)
    local endpoints = slice.endpoints
    local ports = slice.ports

    if not endpoints or not ports then
        return {}
    end

    -- Collect ready addresses
    local ready_addresses = {}
    for _, endpoint in ipairs(endpoints) do
        if is_endpoint_ready(endpoint) and endpoint.addresses then
            for _, addr in ipairs(endpoint.addresses) do
                table.insert(ready_addresses, addr)
            end
        end
    end

    -- Build nodes per port
    local nodes_by_port = {}
    for _, port_obj in ipairs(ports) do
        local port_key = port_obj.name or tostring(port_obj.port)
        if not nodes_by_port[port_key] then
            nodes_by_port[port_key] = {}
        end
        for _, addr in ipairs(ready_addresses) do
            local node = build_node(addr, port_obj)
            if node then
                table.insert(nodes_by_port[port_key], node)
            end
        end
    end

    return nodes_by_port
end

-- The in-memory store of upstream nodes, keyed by:
--   upstream_nodes[namespace][service_name][port_name][slice_key] = list of nodes
-- This allows per-slice tracking so we can correctly remove stale nodes
-- when a slice is deleted or modified.
local upstream_nodes = {}

-- Merge all slice contributions for a given service+port into a flat node list
-- Deduplicates by host:port
local function merge_nodes(namespace, service_name, port_name)
    local merged = {}
    local seen = {}

    local ns_store = upstream_nodes[namespace]
    if not ns_store then
        return merged
    end
    local svc_store = ns_store[service_name]
    if not svc_store then
        return merged
    end
    local port_store = svc_store[port_name]
    if not port_store then
        return merged
    end

    for _, nodes in pairs(port_store) do
        for _, node in ipairs(nodes) do
            local key = node.host .. ":" .. tostring(node.port)
            if not seen[key] then
                seen[key] = true
                table.insert(merged, node)
            end
        end
    end

    return merged
end

-- Update the upstream_nodes store with nodes from a single EndpointSlice
-- Then call the callback to propagate changes
local function update_slice(namespace, service_name, slice_key, nodes_by_port, callback)
    if not upstream_nodes[namespace] then
        upstream_nodes[namespace] = {}
    end
    if not upstream_nodes[namespace][service_name] then
        upstream_nodes[namespace][service_name] = {}
    end

    local svc_store = upstream_nodes[namespace][service_name]

    -- Remove old port entries for this slice
    for port_name, port_store in pairs(svc_store) do
        port_store[slice_key] = nil
    end

    -- Add new entries
    for port_name, nodes in pairs(nodes_by_port) do
        if not svc_store[port_name] then
            svc_store[port_name] = {}
        end
        svc_store[port_name][slice_key] = nodes
    end

    -- Propagate merged nodes for each port
    for port_name, _ in pairs(svc_store) do
        local merged = merge_nodes(namespace, service_name, port_name)
        local upstream_key = util.build_upstream_key(namespace, service_name, port_name)
        if callback then
            callback(upstream_key, merged)
        end
    end
end

-- Remove all nodes contributed by a single EndpointSlice
-- Then call the callback to propagate the removal
local function remove_slice(namespace, service_name, slice_key, callback)
    local ns_store = upstream_nodes[namespace]
    if not ns_store then
        return
    end
    local svc_store = ns_store[service_name]
    if not svc_store then
        return
    end

    -- Remove this slice's contributions from all ports
    for port_name, port_store in pairs(svc_store) do
        port_store[slice_key] = nil
    end

    -- Propagate merged (now reduced) nodes for each port
    for port_name, _ in pairs(svc_store) do
        local merged = merge_nodes(namespace, service_name, port_name)
        local upstream_key = util.build_upstream_key(namespace, service_name, port_name)
        if callback then
            callback(upstream_key, merged)
        end
    end

    -- Clean up empty structures
    local all_empty = true
    for port_name, port_store in pairs(svc_store) do
        local port_empty = true
        for _, _ in pairs(port_store) do
            port_empty = false
            break
        end
        if not port_empty then
            all_empty = false
            break
        end
    end

    if all_empty then
        ns_store[service_name] = nil
    end

    local ns_empty = true
    for _, _ in pairs(ns_store) do
        ns_empty = false
        break
    end
    if ns_empty then
        upstream_nodes[namespace] = nil
    end
end

-- Handle an ADDED or MODIFIED EndpointSlice event
local function handle_added_or_modified(slice, callback)
    local namespace = slice.metadata and slice.metadata.namespace
    local name = slice.metadata and slice.metadata.name
    local service_name = get_service_name(slice)

    if not namespace or not name or not service_name then
        log.warn("endpointslice: skipping slice with missing metadata, ",
                 "namespace=", tostring(namespace),
                 " name=", tostring(name),
                 " service=", tostring(service_name))
        return
    end

    local slice_key = build_slice_key(namespace, name)
    local nodes_by_port = parse_slice_nodes(slice)

    log.info("endpointslice: updating slice=", slice_key,
             " service=", service_name,
             " ports=", #(function() local t={} for k in pairs(nodes_by_port) do t[#t+1]=k end return t end()))

    update_slice(namespace, service_name, slice_key, nodes_by_port, callback)
end

-- Handle a DELETED EndpointSlice event
local function handle_deleted(slice, callback)
    local namespace = slice.metadata and slice.metadata.namespace
    local name = slice.metadata and slice.metadata.name
    local service_name = get_service_name(slice)

    if not namespace or not name or not service_name then
        log.warn("endpointslice: skipping deleted slice with missing metadata, ",
                 "namespace=", tostring(namespace),
                 " name=", tostring(name),
                 " service=", tostring(service_name))
        return
    end

    local slice_key = build_slice_key(namespace, name)

    log.info("endpointslice: removing slice=", slice_key, " service=", service_name)

    remove_slice(namespace, service_name, slice_key, callback)
end

-- Main event dispatcher for EndpointSlice watch events
-- event_type: "ADDED", "MODIFIED", or "DELETED"
-- slice: the EndpointSlice object from the Kubernetes API
-- callback: function(upstream_key, nodes) called with updated node list
function _M.on_event(event_type, slice, callback)
    if event_type == "ADDED" or event_type == "MODIFIED" then
        handle_added_or_modified(slice, callback)
    elseif event_type == "DELETED" then
        handle_deleted(slice, callback)
    else
        log.warn("endpointslice: unknown event type: ", tostring(event_type))
    end
end

-- Reset internal state (used in tests)
function _M.reset()
    upstream_nodes = {}
end

-- Get current upstream nodes (used in tests)
function _M.get_upstream_nodes()
    return upstream_nodes
end

return _M
