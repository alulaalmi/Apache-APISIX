-- Licensed to the Apache Software Foundation (ASF) under one or more
-- contributor license agreements. See the NOTICE file distributed with
-- this work for additional information regarding copyright ownership.
-- The ASF licenses this file to You under the Apache License, Version 2.0
-- (the "License"); you may not use this file except in compliance with
-- the License. You may obtain a copy of the License at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

local _M = {}

local ngx = ngx
local ngx_log = ngx.log
local ngx_ERR = ngx.ERR
local ngx_WARN = ngx.WARN
local ngx_INFO = ngx.INFO
local ngx_DEBUG = ngx.DEBUG
local ngx_timer_at = ngx.timer.at
local ngx_worker_id = ngx.worker.id
local ngx_shared = ngx.shared

local string = string
local str_format = string.format
local str_sub = string.sub
local str_find = string.find

local table = table
local tab_insert = table.insert
local tab_remove = table.remove
local tab_concat = table.concat

local pairs = pairs
local ipairs = ipairs
local tostring = tostring
local tonumber = tonumber
local type = type
local pcall = pcall
local unpack = unpack or table.unpack

local cjson = require("cjson.safe")
local http = require("resty.http")

-- ---------------------------------------------------------------------------
-- Shared memory dict: "kubernetes-discovery" must be declared in nginx.conf
-- ---------------------------------------------------------------------------
local SHARED_DICT_NAME = "kubernetes-discovery"
local DEFAULT_PORT = 443
local WATCH_RECONNECT_DELAY = 5   -- seconds before reconnecting after error
local WATCH_TIMEOUT = 60          -- HTTP read timeout for watch connections (s)
local SYNC_INTERVAL = 30          -- periodic full-sync interval (s)

-- ---------------------------------------------------------------------------
-- Internal state (per-worker)
-- ---------------------------------------------------------------------------
-- upstream_nodes[namespace][service_name] = { {host=IP, port=P, weight=W}, ... }
local upstream_nodes = {}
-- track which EndpointSlices belong to which service for DELETED cleanup
-- slice_to_service[namespace][slice_name] = service_name
local slice_to_service = {}

-- ---------------------------------------------------------------------------
-- Utility helpers
-- ---------------------------------------------------------------------------

---Return the service name an EndpointSlice belongs to.
---Uses the standard Kubernetes label: kubernetes.io/service-name
---@param slice table  Parsed EndpointSlice object
---@return string|nil
local function get_service_name(slice)
    if not slice then return nil end
    local meta = slice.metadata
    if not meta then return nil end
    local labels = meta.labels
    if not labels then return nil end
    return labels["kubernetes.io/service-name"]
end

---Return namespace of a slice (defaults to "default").
---@param slice table
---@return string
local function get_namespace(slice)
    local meta = slice and slice.metadata
    if meta and meta.namespace then
        return meta.namespace
    end
    return "default"
end

---Determine whether an endpoint entry should be included in the upstream.
---An endpoint is included ONLY when conditions.ready is explicitly true.
---Terminating, not-ready, or endpoints with missing conditions are excluded.
---@param endpoint table  Single entry from EndpointSlice.endpoints array
---@param use_unready boolean  When true, include endpoints even if not ready
---                            (controlled by plugin config: include_unready)
---@return boolean
local function is_endpoint_ready(endpoint, use_unready)
    if use_unready then
        -- When the operator explicitly allows unready endpoints we still
        -- exclude terminating ones to avoid sending traffic to dying pods.
        local cond = endpoint.conditions
        if cond and cond.terminating == true then
            return false
        end
        return true
    end

    -- Default (strict) path: require conditions.ready == true
    local cond = endpoint.conditions
    if not cond then
        -- No conditions block → treat as not ready (conservative)
        return false
    end
    if cond.ready ~= true then
        return false
    end
    return true
end

---Build upstream node list from a single EndpointSlice object.
---@param slice table  Parsed EndpointSlice object
---@param port_name string|nil  If set, only include ports matching this name
---@param default_weight number
---@param use_unready boolean
---@return table  List of {host, port, weight}
local function slice_to_nodes(slice, port_name, default_weight, use_unready)
    local nodes = {}
    local endpoints = slice.endpoints
    if not endpoints or type(endpoints) ~= "table" then
        return nodes
    end

    -- Build a port map from the EndpointSlice.ports array
    -- ports[port_name] = port_number
    local port_map = {}
    local slice_ports = slice.ports
    if slice_ports and type(slice_ports) == "table" then
        for _, sp in ipairs(slice_ports) do
            local pname = sp.name or ""
            local pnum  = sp.port
            if pnum then
                port_map[pname] = tonumber(pnum)
            end
        end
    end

    -- Determine which port number to use
    local target_port
    if port_name then
        target_port = port_map[port_name]
    else
        -- Use the first available port
        for _, v in pairs(port_map) do
            target_port = v
            break
        end
    end

    if not target_port then
        ngx_log(ngx_DEBUG, "kubernetes discovery: no matching port found in EndpointSlice")
        return nodes
    end

    for _, ep in ipairs(endpoints) do
        if is_endpoint_ready(ep, use_unready) then
            local addrs = ep.addresses
            if addrs and type(addrs) == "table" then
                for _, addr in ipairs(addrs) do
                    if addr and addr ~= "" then
                        tab_insert(nodes, {
                            host   = addr,
                            port   = target_port,
                            weight = default_weight or 1,
                        })
                    end
                end
            end
        end
    end

    return nodes
end

-- ---------------------------------------------------------------------------
-- Shared dict helpers (cross-worker publication)
-- ---------------------------------------------------------------------------

local function dict_key(namespace, service)
    return namespace .. "/" .. service
end

---Persist current upstream_nodes to shared dict so all workers can read them.
local function flush_to_shared_dict(namespace, service)
    local shdict = ngx_shared[SHARED_DICT_NAME]
    if not shdict then
        ngx_log(ngx_WARN, "kubernetes discovery: shared dict '", SHARED_DICT_NAME,
                "' not found; skipping flush")
        return
    end

    local key = dict_key(namespace, service)
    local ns_map = upstream_nodes[namespace]
    if not ns_map then
        -- Service was deleted entirely — remove from shared dict
        local ok, err = shdict:delete(key)
        if not ok and err then
            ngx_log(ngx_ERR, "kubernetes discovery: shdict delete error: ", err)
        end
        return
    end

    local nodes = ns_map[service]
    if not nodes or #nodes == 0 then
        local ok, err = shdict:delete(key)
        if not ok and err then
            ngx_log(ngx_ERR, "kubernetes discovery: shdict delete error: ", err)
        end
        return
    end

    local data, err = cjson.encode(nodes)
    if not data then
        ngx_log(ngx_ERR, "kubernetes discovery: failed to encode nodes: ", err)
        return
    end

    local ok, set_err = shdict:set(key, data)
    if not ok then
        ngx_log(ngx_ERR, "kubernetes discovery: shdict set error: ", set_err)
    end
end

-- ---------------------------------------------------------------------------
-- Core reconciliation logic
-- ---------------------------------------------------------------------------

---Merge node list from one slice into the in-memory upstream_nodes table.
---We track per-slice nodes under a composite key so we can subtract them on
---DELETED/MODIFIED events before re-adding the updated set.
---
---slice_nodes_cache[namespace][slice_name] = { {host,port,weight}, ... }
local slice_nodes_cache = {}

local function ensure_ns(t, ns)
    if not t[ns] then
        t[ns] = {}
    end
    return t[ns]
end

---Recompute the merged upstream_nodes[namespace][service] by union of all
---slices that belong to that service.
local function recompute_service_nodes(namespace, service)
    local ns_cache = slice_nodes_cache[namespace]
    local merged = {}
    if ns_cache then
        for slice_name, nodes in pairs(ns_cache) do
            local svc = (slice_to_service[namespace] or {})[slice_name]
            if svc == service then
                for _, node in ipairs(nodes) do
                    tab_insert(merged, node)
                end
            end
        end
    end

    local ns_map = ensure_ns(upstream_nodes, namespace)
    if #merged == 0 then
        ns_map[service] = nil
        ngx_log(ngx_INFO, str_format(
            "kubernetes discovery: upstream %s/%s cleared (no ready endpoints)",
            namespace, service))
    else
        ns_map[service] = merged
        ngx_log(ngx_INFO, str_format(
            "kubernetes discovery: upstream %s/%s updated, %d node(s)",
            namespace, service, #merged))
    end

    flush_to_shared_dict(namespace, service)
end

---Handle an ADDED or MODIFIED EndpointSlice event.
---@param slice table  Parsed EndpointSlice object
---@param port_name string|nil
---@param default_weight number
---@param use_unready boolean
local function handle_upsert(slice, port_name, default_weight, use_unready)
    local namespace  = get_namespace(slice)
    local slice_name = (slice.metadata or {}).name
    local service    = get_service_name(slice)

    if not slice_name then
        ngx_log(ngx_WARN, "kubernetes discovery: EndpointSlice has no metadata.name; skipping")
        return
    end
    if not service then
        ngx_log(ngx_WARN, "kubernetes discovery: EndpointSlice '", slice_name,
                "' has no kubernetes.io/service-name label; skipping")
        return
    end

    -- Update the reverse map (slice → service) for later DELETED events
    local ns_s2s = ensure_ns(slice_to_service, namespace)
    ns_s2s[slice_name] = service

    -- Compute ready nodes from the updated slice
    local nodes = slice_to_nodes(slice, port_name, default_weight, use_unready)

    -- Store per-slice node list in cache
    local ns_cache = ensure_ns(slice_nodes_cache, namespace)
    ns_cache[slice_name] = nodes

    -- Merge all slices for this service
    recompute_service_nodes(namespace, service)
end

---Handle a DELETED EndpointSlice event.
---@param slice table  Parsed EndpointSlice object (may only have metadata)
local function handle_delete(slice)
    local namespace  = get_namespace(slice)
    local slice_name = (slice.metadata or {}).name

    if not slice_name then
        ngx_log(ngx_WARN, "kubernetes discovery: DELETED EndpointSlice has no name; skipping")
        return
    end

    -- Resolve service from the reverse map (labels may be absent in the event)
    local service = get_service_name(slice)
    if not service then
        local ns_s2s = slice_to_service[namespace]
        if ns_s2s then
            service = ns_s2s[slice_name]
        end
    end

    if not service then
        ngx_log(ngx_WARN, "kubernetes discovery: cannot determine service for deleted slice '",
                slice_name, "'; removing from all caches")
    end

    -- Remove from caches
    local ns_cache = slice_nodes_cache[namespace]
    if ns_cache then
        ns_cache[slice_name] = nil
    end
    local ns_s2s = slice_to_service[namespace]
    if ns_s2s then
        ns_s2s[slice_name] = nil
    end

    if service then
        recompute_service_nodes(namespace, service)
    end
end

---Dispatch a watch event object to the appropriate handler.
---@param event table  { type = "ADDED"|"MODIFIED"|"DELETED", object = EndpointSlice }
---@param config table  Plugin/module config
local function handle_event(event, config)
    if not event or not event.type or not event.object then
        ngx_log(ngx_DEBUG, "kubernetes discovery: skipping malformed event")
        return
    end

    local etype  = event.type
    local slice  = event.object

    -- Guard against bookmark events (used to refresh the resource version)
    if etype == "BOOKMARK" then
        return
    end

    local cfg = config or {}
    local port_name      = cfg.port_name
    local default_weight = cfg.default_weight or 1
    local use_unready    = cfg.include_unready == true

    if etype == "ADDED" or etype == "MODIFIED" then
        handle_upsert(slice, port_name, default_weight, use_unready)
    elseif etype == "DELETED" then
        handle_delete(slice)
    else
        ngx_log(ngx_WARN, "kubernetes discovery: unknown event type '", etype, "'")
    end
end

-- ---------------------------------------------------------------------------
-- Watch / Long-poll connection to Kubernetes API
-- ---------------------------------------------------------------------------

local function build_watch_url(config, resource_version)
    local host      = config.api_server or "https://kubernetes.default.svc"
    local namespace = config.namespace  -- nil = cluster-wide
    local base

    if namespace then
        base = str_format("%s/apis/discovery.k8s.io/v1/namespaces/%s/endpointslices",
                          host, namespace)
    else
        base = str_format("%s/apis/discovery.k8s.io/v1/endpointslices", host)
    end

    local params = "?watch=true&allowWatchBookmarks=true&timeoutSeconds=" .. WATCH_TIMEOUT
    if resource_version and resource_version ~= "" then
        params = params .. "&resourceVersion=" .. resource_version
    end
    return base .. params
end

local function build_auth_headers(config)
    local headers = { ["Content-Type"] = "application/json" }
    if config.token then
        headers["Authorization"] = "Bearer " .. config.token
    end
    return headers
end

---Parse a single newline-delimited JSON event line from the watch stream.
---@param line string
---@return table|nil event, string|nil error
local function parse_watch_line(line)
    if not line or line == "" then return nil, nil end
    local obj, err = cjson.decode(line)
    if not obj then
        return nil, "json decode error: " .. (err or "unknown")
    end
    return obj, nil
end

---Connect to the Kubernetes watch endpoint and process events in a loop.
---This is designed to run inside an ngx.timer callback.
---@param config table
---@param resource_version string  Starting resource version (pass "" for latest)
local function watch_endpointslices(premature, config, resource_version)
    if premature then return end

    -- Only run on worker 0 to avoid duplicate watch connections
    if ngx_worker_id() ~= 0 then return end

    local url = build_watch_url(config, resource_version)
    ngx_log(ngx_INFO, "kubernetes discovery: connecting to watch endpoint: ", url)

    local httpc = http.new()
    httpc:set_timeout(WATCH_TIMEOUT * 1000 + 5000)  -- slightly longer than server timeout

    -- Support in-cluster TLS (service account CA)
    local scheme, host_part, port_part, path
    do
        local m = string.match(url, "^(https?)://([^/:]+):?(%d*)(.*)$")
        if m then
            scheme    = string.match(url, "^(https?)://")
            host_part = string.match(url, "^https?://([^/:]+)")
            port_part = string.match(url, "^https?://[^/:]+:(%d+)")
            path      = string.match(url, "^https?://[^/]+(/.+)$")
        end
    end

    local ssl = (str_sub(url, 1, 5) == "https")
    local conn_host = host_part or "kubernetes.default.svc"
    local conn_port = tonumber(port_part) or (ssl and 443 or 80)
    local conn_path = path or "/"

    local ok, connect_err = httpc:connect(conn_host, conn_port)
    if not ok then
        ngx_log(ngx_ERR, "kubernetes discovery: connect failed: ", connect_err,
                " — retrying in ", WATCH_RECONNECT_DELAY, "s")
        ngx_timer_at(WATCH_RECONNECT_DELAY, watch_endpointslices, config, resource_version)
        return
    end

    if ssl then
        local ssl_ok, ssl_err = httpc:ssl_handshake(
            nil, conn_host, config.verify_ssl ~= false)
        if not ssl_ok then
            ngx_log(ngx_ERR, "kubernetes discovery: TLS handshake failed: ", ssl_err)
            httpc:close()
            ngx_timer_at(WATCH_RECONNECT_DELAY, watch_endpointslices, config, resource_version)
            return
        end
    end

    local res, req_err = httpc:request({
        method  = "GET",
        path    = conn_path,
        headers = build_auth_headers(config),
    })
    if not res then
        ngx_log(ngx_ERR, "kubernetes discovery: request failed: ", req_err)
        httpc:close()
        ngx_timer_at(WATCH_RECONNECT_DELAY, watch_endpointslices, config, resource_version)
        return
    end

    if res.status ~= 200 then
        local body = res:read_body()
        ngx_log(ngx_ERR, str_format(
            "kubernetes discovery: watch returned HTTP %d: %s",
            res.status, body or ""))
        httpc:close()
        ngx_timer_at(WATCH_RECONNECT_DELAY, watch_endpointslices, config, resource_version)
        return
    end

    -- Stream newline-delimited JSON from the watch endpoint
    local reader = res.body_reader
    local new_resource_version = resource_version

    while true do
        local chunk, read_err = reader(8192)
        if read_err then
            ngx_log(ngx_ERR, "kubernetes discovery: read error: ", read_err)
            break
        end
        if not chunk then
            -- Server closed the connection (timeout) — reconnect
            break
        end

        -- A single chunk may contain multiple newline-delimited JSON objects
        local pos = 1
        while true do
            local nl = str_find(chunk, "\n", pos, true)
            local line
            if nl then
                line = str_sub(chunk, pos, nl - 1)
                pos  = nl + 1
            else
                line = str_sub(chunk, pos)
                pos  = #chunk + 1
            end

            if line ~= "" then
                local event, parse_err = parse_watch_line(line)
                if parse_err then
                    ngx_log(ngx_WARN, "kubernetes discovery: ", parse_err, "; line=", line)
                else
                    -- Update resource version from bookmark/event metadata
                    local obj_meta = event and event.object and event.object.metadata
                    if obj_meta and obj_meta.resourceVersion then
                        new_resource_version = obj_meta.resourceVersion
                    end
                    local ok2, cb_err = pcall(handle_event, event, config)
                    if not ok2 then
                        ngx_log(ngx_ERR, "kubernetes discovery: handle_event error: ", cb_err)
                    end
                end
            end

            if pos > #chunk then break end
        end
    end

    httpc:close()

    -- Reconnect — carry forward the latest resource version so we don't
    -- re-replay all events from the beginning.
    ngx_log(ngx_INFO, "kubernetes discovery: watch disconnected, reconnecting...")
    ngx_timer_at(WATCH_RECONNECT_DELAY, watch_endpointslices, config, new_resource_version)
end

-- ---------------------------------------------------------------------------
-- Public API
-- ---------------------------------------------------------------------------

---Return the upstream nodes for a given service key.
---The key format follows APISIX convention: "namespace/service_name:port"
---or "service_name" (namespace defaults to "default").
---
---This function is called by APISIX for every upstream resolution.
---@param service_name string
---@return table|nil  List of {host, port, weight} or nil
function _M.nodes(service_name)
    -- Parse "namespace/svc:port" or "svc:port" or "namespace/svc" or "svc"
    local namespace = "default"
    local svc       = service_name

    local slash = str_find(service_name, "/", 1, true)
    if slash then
        namespace = str_sub(service_name, 1, slash - 1)
        svc       = str_sub(service_name, slash + 1)
    end

    -- Strip optional ":port" suffix (port filtering is done at discovery time)
    local colon = str_find(svc, ":", 1, true)
    if colon then
        svc = str_sub(svc, 1, colon - 1)
    end

    -- Fast path: check in-worker memory
    local ns_map = upstream_nodes[namespace]
    if ns_map and ns_map[svc] and #ns_map[svc] > 0 then
        return ns_map[svc]
    end

    -- Fallback: check shared dict (populated by worker 0)
    local shdict = ngx_shared[SHARED_DICT_NAME]
    if shdict then
        local key  = dict_key(namespace, svc)
        local data = shdict:get(key)
        if data then
            local nodes, err = cjson.decode(data)
            if nodes then
                -- Cache locally for subsequent calls
                ensure_ns(upstream_nodes, namespace)[svc] = nodes
                return nodes
            else
                ngx_log(ngx_ERR, "kubernetes discovery: failed to decode shdict data: ", err)
            end
        end
    end

    return nil
end

---Initialise the discovery provider.  Called once per worker by APISIX.
---Only worker 0 starts the watch loop; all workers read from shared dict.
---@param config table  Plugin configuration
function _M.init_worker(config)
    config = config or {}

    if ngx_worker_id() == 0 then
        -- Start the watch connection after a short delay so nginx is fully up
        ngx_timer_at(0, watch_endpointslices, config, "")
    end
end

---Inject upstream_nodes directly (used by tests).
---@param nodes table  Full upstream_nodes table
function _M._set_upstream_nodes(nodes)
    upstream_nodes = nodes
end

---Inject slice_nodes_cache directly (used by tests).
function _M._set_slice_nodes_cache(cache)
    slice_nodes_cache = cache
end

---Inject slice_to_service directly (used by tests).
function _M._set_slice_to_service(s2s)
    slice_to_service = s2s
end

---Expose internal state for tests.
function _M._get_upstream_nodes()
    return upstream_nodes
end

function _M._get_slice_nodes_cache()
    return slice_nodes_cache
end

function _M._get_slice_to_service()
    return slice_to_service
end

---Expose handle_event for unit testing.
function _M._handle_event(event, config)
    handle_event(event, config)
end

---Expose is_endpoint_ready for unit testing.
function _M._is_endpoint_ready(endpoint, use_unready)
    return is_endpoint_ready(endpoint, use_unready)
end

---Expose slice_to_nodes for unit testing.
function _M._slice_to_nodes(slice, port_name, default_weight, use_unready)
    return slice_to_nodes(slice, port_name, default_weight, use_unready)
end

return _M
