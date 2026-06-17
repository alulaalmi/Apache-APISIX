# Apache APISIX - Kubernetes EndpointSlice Discovery Provider

A Kubernetes service discovery provider for Apache APISIX using the EndpointSlice v1 API. Watches
EndpointSlice resources and maintains a real-time cache of ready upstream nodes, with proper
handling of ADDED/MODIFIED/DELETED events and filtering of non-ready/terminating endpoints.

## The Problem

When using the Kubernetes service discovery module, APISIX can continue routing traffic to deleted
or terminating Kubernetes endpoints after an EndpointSlice update. This causes intermittent
`502 Bad Gateway` or `504 Gateway Timeout` errors during application scale-downs, rolling updates,
or pod deletions.

## The Fix

This implementation addresses the root causes:

1. **Full cache replacement on MODIFIED events** - When an EndpointSlice changes, the entire entry
   is replaced in the cache (not merged/appended), ensuring removed endpoints are immediately evicted.
2. **Ready-only endpoint filtering** - Endpoints where `conditions.ready != true` are excluded.
3. **Terminating endpoint exclusion** - Endpoints where `conditions.terminating == true` are excluded.
4. **Proper DELETED handling** - When an EndpointSlice is deleted, all associated nodes are removed.
5. **Thread-safe operation** - Read-write mutex protects the cache, with an IP-level index for O(1) node lookups.

## Project Structure

```
├── main.go                         - Entry point with HTTP server
├── discovery/
│   └── kubernetes/
│       ├── types.go                - Type definitions
│       ├── client.go               - Kubernetes API client
│       ├── informer.go             - Watch/informer with event handling
│       ├── discovery.go            - Main discovery provider
│       ├── helpers.go              - Helper functions
│       └── discovery_test.go       - Unit tests
├── go.mod
└── README.md
```

## Usage

### Configuration

The provider runs as an HTTP server that APISIX can query for upstream nodes:

```yaml
# config.yaml (APISIX)
discovery:
  kubernetes:
    service:
      schema: https
      host: ${KUBERNETES_SERVICE_HOST}
      port: ${KUBERNETES_SERVICE_PORT}
```

### Running

```bash
go build -o apisix-k8s-discovery .
./apisix-k8s-discovery
```

Environment variables:
- `KUBERNETES_SERVICE_HOST` - API server host (default: `kubernetes.default.svc`)
- `KUBERNETES_SERVICE_PORT` - API server port (default: `443`)
- `WATCH_NAMESPACE` - Namespace to watch (default: `all`)
- `LISTEN_ADDR` - HTTP listen address (default: `:8080`)

### HTTP Endpoints

| Endpoint | Description |
|----------|-------------|
| `GET /health` | Health check |
| `GET /discover?service=namespace/name` | Discover upstream nodes for a service |
| `GET /services` | List all discovered services |
| `GET /v1/discovery/kubernetes/dump` | Full cache dump (APISIX-compatible) |

### APISIX Route Configuration

```json
{
  "uri": "/test",
  "upstream": {
    "type": "roundrobin",
    "discovery_type": "kubernetes",
    "service_name": "default/test-service"
  }
}
```

## Tests

```bash
go test -v ./discovery/kubernetes/...
```

The test suite covers:
- Ready/terminating endpoint filtering
- MODIFIED event full-replacement (scale-down)
- DELETED event cache cleanup
- ADDED event filtering
- Ready-to-not-ready transitions
- Node lookup for known/unknown services