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

-- This module is the APISIX discovery entry point for the Kubernetes backend.
-- It delegates EndpointSlice reconciliation to the endpointslice sub-module.

local endpointslice = require("apisix.discovery.kubernetes.endpointslice")
local ngx_log       = ngx.log
local ngx_ERR       = ngx.ERR
local ngx_INFO      = ngx.INFO

local _M = {
    version = 0.1,
}

--- Called by the APISIX watch loop with each raw event received from the
-- Kubernetes API server watch stream.
--
-- @param event  table  { type = "ADDED"|"MODIFIED"|"DELETED", object = <EndpointSlice> }
function _M.process_event(event)
    if type(event) ~= "table" then
        ngx_log(ngx_ERR, "kubernetes discovery: received non-table event")
        return
    end

    local event_type = event.type
    local slice      = event.object

    if event_type == "ADDED" or event_type == "MODIFIED" then
        endpointslice.on_added_or_modified(slice)

    elseif event_type == "DELETED" then
        endpointslice.on_deleted(slice)

    else
        ngx_log(ngx_INFO, "kubernetes discovery: ignoring unknown event type: ", tostring(event_type))
    end
end

--- Return the upstream nodes for a given service.
-- @param service_name  string  Format: "namespace/svc-name:port-name"
-- @return table|nil
function _M.nodes(service_name)
    return endpointslice.get_nodes(service_name)
end

return _M
