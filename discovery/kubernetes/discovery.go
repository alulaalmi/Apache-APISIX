package kubernetes

import (
	"context"
	"fmt"
	"sync"
)

// kubernetesDiscovery implements the Kubernetes service discovery
// provider for APISIX using EndpointSlice v1 APIs.
//
// It watches Kubernetes EndpointSlice resources and maintains a
// real-time cache of ready upstream nodes. The critical fix in
// this implementation is:
//
//  1. MODIFIED events: full cache replacement (not append) so that
//     removed endpoints are immediately evicted from the upstream
//     node list. This prevents stale IPs from persisting in APISIX.
//
//  2. Ready-only filtering: endpoints where conditions.ready == false
//     or conditions.terminating == true are excluded from the cache.
//     This prevents routing to pods that are shutting down.
//
//  3. DELETED handling: when an EndpointSlice is deleted, all its
//     associated nodes are removed from the upstream registry.
//
//  4. Thread-safe cache with an IP-level index for O(1) lookups.
type kubernetesDiscovery struct {
	informer *Informer
	client   *Client

	// servicePortMap maps "namespace/service-name" to a port number.
	// Configured via APISIX upstream config.
	servicePortMap map[string]int32
	mu             sync.RWMutex

	// nodesCache is a pre-built cache of upstream nodes, rebuilt
	// on every informer update.
	nodesCache map[string][]UpstreamNode

	// stopCh is used to signal the informer loop to stop.
	cancel context.CancelFunc
}

// NewDiscoveryProvider creates a new Kubernetes discovery provider.
func NewDiscoveryProvider(client *Client) *kubernetesDiscovery {
	dp := &kubernetesDiscovery{
		client:         client,
		servicePortMap: make(map[string]int32),
		nodesCache:     make(map[string][]UpstreamNode),
	}

	dp.informer = NewInformer(client, "all", func() {
		dp.rebuildNodesCache()
	})

	return dp
}

// SetServicePort configures the port for a given service name.
// The serviceName should be in the format "namespace/service-name".
func (dp *kubernetesDiscovery) SetServicePort(serviceName string, port int32) {
	dp.mu.Lock()
	defer dp.mu.Unlock()
	dp.servicePortMap[serviceName] = port
}

// Run starts the discovery provider. It blocks until an error occurs
// or the stopCh is closed.
func (dp *kubernetesDiscovery) Run(stopCh <-chan struct{}) error {
	ctx, cancel := context.WithCancel(context.Background())
	dp.cancel = cancel

	go func() {
		<-stopCh
		cancel()
	}()

	fmt.Println("kubernetes: starting Kubernetes EndpointSlice discovery provider")
	if err := dp.informer.Run(ctx); err != nil {
		return fmt.Errorf("kubernetes: informer stopped: %w", err)
	}
	return nil
}

// Stop gracefully shuts down the discovery provider.
func (dp *kubernetesDiscovery) Stop() {
	if dp.cancel != nil {
		dp.cancel()
	}
}

// Nodes returns the current set of upstream nodes for a given
// service name (format: "namespace/service-name").
func (dp *kubernetesDiscovery) Nodes(serviceName string) ([]UpstreamNode, bool) {
	dp.mu.RLock()
	defer dp.mu.RUnlock()

	nodes, ok := dp.nodesCache[serviceName]
	return nodes, ok
}

// Services returns the list of discovered service names.
func (dp *kubernetesDiscovery) Services() []string {
	dp.mu.RLock()
	defer dp.mu.RUnlock()

	svcs := make([]string, 0, len(dp.nodesCache))
	for k := range dp.nodesCache {
		svcs = append(svcs, k)
	}
	return svcs
}

// rebuildNodesCache is called whenever the informer detects a change.
// It rebuilds the entire node cache from the informer's state,
// applying the configured port mappings.
func (dp *kubernetesDiscovery) rebuildNodesCache() {
	dp.mu.Lock()
	defer dp.mu.Unlock()

	slices := dp.informer.GetAllSlices()

	newCache := make(map[string][]UpstreamNode, len(slices))
	for key, slice := range slices {
		port := dp.servicePortMap[key]
		if port == 0 {
			port = 80 // default
		}

		nodes := make([]UpstreamNode, 0, len(slice.Addresses))
		for addr, ep := range slice.Addresses {
			metadata := make(map[string]string)
			if ep.TargetRef != nil {
				metadata["pod"] = ep.TargetRef.Name
				metadata["kind"] = ep.TargetRef.Kind
			}
			if ep.NodeName != "" {
				metadata["node"] = ep.NodeName
			}

			nodes = append(nodes, UpstreamNode{
				Host:     addr,
				Port:     port,
				Weight:   1,
				Metadata: metadata,
			})
		}
		newCache[key] = nodes
	}

	dp.nodesCache = newCache
}
