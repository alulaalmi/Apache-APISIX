package kubernetes

// EndpointSlice represents a Kubernetes EndpointSlice resource.
// It contains a subset of endpoints keyed by address.
type EndpointSlice struct {
	// Metadata about the EndpointSlice
	Name      string `json:"name"`
	Namespace string `json:"namespace"`
	// Addresses is a map from IP address to endpoint details.
	// Using a map ensures deduplication by IP.
	Addresses map[string]*Endpoint `json:"addresses,omitempty"`
}

// Endpoint represents a single endpoint within an EndpointSlice.
type Endpoint struct {
	// Addresses is the list of IP addresses for this endpoint.
	// Typically contains a single IP (IPv4 or IPv6).
	Addresses []string `json:"addresses"`
	// Conditions describe the readiness status of the endpoint.
	Conditions EndpointConditions `json:"conditions"`
	// NodeName is the node hosting the endpoint pod (optional).
	NodeName string `json:"nodeName,omitempty"`
	// TargetRef references the owner object (Pod).
	TargetRef *ObjectReference `json:"targetRef,omitempty"`
}

// EndpointConditions represents the conditions of an endpoint.
type EndpointConditions struct {
	Ready       bool `json:"ready"`
	Serving     bool `json:"serving,omitempty"`
	Terminating bool `json:"terminating,omitempty"`
}

// ObjectReference contains enough information to locate the
// referenced object inside the same namespace.
type ObjectReference struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
}

// EventType represents the type of Kubernetes watch event.
type EventType string

const (
	EventAdded    EventType = "ADDED"
	EventModified EventType = "MODIFIED"
	EventDeleted  EventType = "DELETED"
	EventBookmark EventType = "BOOKMARK"
	EventError    EventType = "ERROR"
)

// WatchEvent is a single event from the Kubernetes API watch stream.
type WatchEvent struct {
	Type   EventType      `json:"type"`
	Object EndpointSlice  `json:"object,omitempty"`
}

// UpstreamNode represents a single node in the APISIX upstream.
type UpstreamNode struct {
	// Host is the IP address of the upstream node.
	Host string `json:"host"`
	// Port is the port of the upstream node.
	Port int32 `json:"port"`
	// Weight is the load-balancing weight.
	Weight int `json:"weight"`
	// Metadata carries optional Kubernetes metadata for observability.
	Metadata map[string]string `json:"metadata,omitempty"`
}

// DiscoveryProvider is implemented by the kubernetes discovery provider.
// See discovery.go for the concrete implementation.
type DiscoveryProvider interface {
	Run(stopCh <-chan struct{}) error
	Stop()
	Nodes(serviceName string) ([]UpstreamNode, bool)
	Services() []string
	SetServicePort(serviceName string, port int32)
}
