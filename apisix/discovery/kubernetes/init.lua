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
local tostring = tostring
local tonumber = tonumber
local string = string
local math = math
local ngx = ngx
local log = ngx.log
local ERR = ngx.ERR
local WARN = ngx.WARN
local INFO = ngx.INFO

local cjson = require("cjson.safe")
local http  = require("resty.http")

local endpoint_slice = require("apisix.discovery.kubernetes.endpoint_slice")

local _M = {
    version = 0.4,
}

local default_weight = 100
local discovery_config = {}

-- Build the Kubernetes API base URL from config.
local function api_server_url(config)
    local host = config.api_server or "https://kubernetes.default.svc"
    return host
end

-- Return the bearer token for in-cluster or explicit auth.
local function get_token(config)
    if config.token then
        return config.token
    end
    -- Try to read the in-cluster service account token
    local f = io.open("/var/run/secrets/kubernetes.io/serviceaccount/token", "r")
    if f then
        local token = f:read("*all")
        f:close()
        return token and token:gsub("%s+$", "") or nil
    end
    return nil
end

-- Perform a GET request against the Kubernetes API.
-- Returns body string on success, nil+err on failure.
local function k8s_get(config, path)
    local base   = api_server_url(config)
    local url    = base .. path
    local token  = get_token(config)

    local httpc = http.new()
    httpc:set_timeout(10000)

    local headers = {
        ["Accept"] = "application/json",
    }
    if token then
        headers["Authorization"] = "Bearer " .. token
    end

    local res, err = httpc:request_uri(url, {
        method  = "GET",
        headers = headers,
        ssl_verify = config.ssl_verify ~= false,
    })

    if not res then
        return nil, "http request failed: " .. (err or "unknown")
    end
    if res.status ~= 200 then
        return nil, "http status " .. res.status .. " for " .. url
    end

    return res.body
end

-- Stream-watch the EndpointSlice API and dispatch events.
local function watch_endpoint_slices(config, namespace)
    local base   = api_server_url(config)
    local token  = get_token(config)
    local dw     = default_weight

    local path
    if namespace and namespace ~= "" then
        path = "/apis/discovery.k8s.io/v1/namespaces/" ..
               namespace .. "/endpointslices?watch=true"
    else
        path = "/apis/discovery.k8s.io/v1/endpointslices?watch=true"
    end

    local url = base .. path

    local headers = {
        ["Accept"] = "application/json",
    }
    if token then
        headers["Authorization"] = "Bearer " .. token
    end

    local httpc = http.new()
    -- Long-poll; set a generous timeout
    httpc:set_timeout(60000)

    local res, err = httpc:request_uri(url, {
        method     = "GET",
        headers    = headers,
        ssl_verify = config.ssl_verify ~= false,
        stream     = true,
    })

    if not res then
        log(ERR, "watch_endpoint_slices: request failed: ", err)
        return
    end

    -- Read newline-delimited JSON events
    local reader = res.body_reader
    if not reader then
        log(ERR, "watch_endpoint_slices: no body_reader")
        return
    end

    while true do
        local chunk, read_err = reader()
        if read_err then
            log(ERR, "watch_endpoint_slices: read error: ", read_err)
            break
        end
        if not chunk then
            -- Stream ended
            break
        end

        -- Each chunk may contain one or more newline-separated JSON objects
        for line in chunk:gmatch("[^\n]+") do
            local event, decode_err = cjson.decode(line)
            if decode_err then
                log(WARN, "watch_endpoint_slices: JSON decode error: ",
                    decode_err, " line=", line)
            elseif event then
                local event_type = event.type
                local obj        = event.object

                if event_type and obj then
                    endpoint_slice.process_event(event_type, obj, dw)
                else
                    log(WARN, "watch_endpoint_slices: malformed event: ", line)
                end
            end
        end
    end
end

-- APISIX discovery interface -------------------------------------------------

-- Called by APISIX to initialise the discovery module.
function _M.init(config)
    discovery_config = config or {}
    default_weight   = discovery_config.default_weight or 100
    log(INFO, "kubernetes discovery: initialised, default_weight=", default_weight)
end

-- Called by APISIX in the background (e.g. via ngx.timer.at) to keep the
-- endpoint data fresh.
function _M.watch(premature, config, namespace)
    if premature then
        return
    end

    config    = config or discovery_config
    namespace = namespace or config.namespace or ""

    log(INFO, "kubernetes discovery: starting EndpointSlice watch, namespace=",
        (namespace == "" and "<all>" or namespace))

    -- Watch blocks until the stream ends, then we reschedule.
    watch_endpoint_slices(config, namespace)

    -- Reschedule watch after a short back-off
    local ok, err = ngx.timer.at(5, _M.watch, config, namespace)
    if not ok then
        log(ERR, "kubernetes discovery: failed to reschedule watch: ", err)
    end
end

-- Return upstream nodes for a service in the format APISIX expects.
-- `service_name` should be "namespace/service" or just "service" if a
-- default namespace is configured.
function _M.nodes(service_name)
    if not service_name then
        return {}
    end

    local namespace, svc = service_name:match("^([^/]+)/(.+)$")
    if not namespace then
        -- No namespace prefix — use configured default
        namespace = discovery_config.default_namespace or "default"
        svc       = service_name
    end

    local nodes = endpoint_slice.get_nodes(namespace, svc)

    if not nodes or #nodes == 0 then
        log(WARN, "kubernetes discovery: no ready nodes for ", service_name)
        return {}
    end

    return nodes
end

return _M
