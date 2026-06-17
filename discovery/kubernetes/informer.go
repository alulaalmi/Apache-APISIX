package kubernetes

import (
	"context"
	"fmt"
	"sync"
)

// Informer manages a local cache of EndpointSlice data and processes
// watch events from the Kubernetes API to keep the cache in sync.
//
// Key fix for stale upstream nodes:
//   - MODIFIED events trigger a full replace of the EndpointSlice entry,
//     not an append, so removed endpoints are properly evicted.
//   - DELETED events remove the entire EndpointSlice from the cache.
//   - Endpoints where conditions.ready != true are filtered out.
//   - Endpoints with conditions.terminating == true are excluded.
type Informer struct {
	client *Client

	// cache maps "namespace/name" -> EndpointSlice
	cache map[string]*EndpointSlice
	// nodeIndex maps IP -> "namespace/name" for O(1) lookups
	nodeIndex map[string]string
	mu        sync.RWMutex

	// onUpdate is called whenever the cache changes, so the
	// discovery provider can propagate updates to APISIX.
	onUpdate func()

	// namespace to watch; empty or "all" watches all namespaces
	namespace string
}

// NewInformer creates a new EndpointSlice informer.
func NewInformer(client *Client, namespace string, onUpdate func()) *Informer {
	return &Informer{
		client:    client,
		cache:     make(map[string]*EndpointSlice),
		nodeIndex: make(map[string]string),
		namespace: namespace,
		onUpdate:  onUpdate,
	}
}

// Run starts the informer. It first performs an initial list to
// populate the cache, then watches for changes. Blocks until
// the context is cancelled or a fatal error occurs.
func (inf *Informer) Run(ctx context.Context) error {
	// Step 1: Perform initial full list to seed the cache.
	initialSlices, err := inf.client.ListEndpointSlices(ctx, inf.namespace)
	if err != nil {
		return fmt.Errorf("kubernetes: initial list failed: %w", err)
	}

	inf.mu.Lock()
	for key, slice := range initialSlices {
		// FIX: Filter out non-ready endpoints during initial load.
		inf.cache[key] = inf.filterReadyEndpoints(slice)
		// Build node index.
		for addr := range inf.cache[key].Addresses {
			inf.nodeIndex[addr] = key
		}
	}
	inf.mu.Unlock()

	if inf.onUpdate != nil {
		inf.onUpdate()
	}

	// Step 2: Start watching for changes.
	events, err := inf.client.WatchEndpointSlices(ctx, inf.namespace)
	if err != nil {
		return fmt.Errorf("kubernetes: failed to start watch: %w", err)
	}

	for event := range events {
		if err := inf.processEvent(event); err != nil {
			fmt.Printf("kubernetes: error processing event: %v\n", err)
			continue
		}
		if inf.onUpdate != nil {
			inf.onUpdate()
		}
	}

	return ctx.Err()
}

// processEvent handles a single watch event and updates the cache.
func (inf *Informer) processEvent(event WatchEvent) error {
	inf.mu.Lock()
	defer inf.mu.Unlock()

	key := event.Object.Namespace + "/" + event.Object.Name

	switch event.Type {
	case EventAdded:
		// FIX: Only add ready endpoints.
		inf.cache[key] = inf.filterReadyEndpoints(&event.Object)
		for addr := range inf.cache[key].Addresses {
			inf.nodeIndex[addr] = key
		}

	case EventModified:
		// FIX: Full replace, not append. This is the critical fix for
		// stale upstream nodes — when an EndpointSlice is modified,
		// we replace the entire entry instead of merging, ensuring
		// removed endpoints disappear immediately.
		oldSlice := inf.cache[key]
		if oldSlice != nil {
			// Remove old addresses from the node index.
			for addr := range oldSlice.Addresses {
				delete(inf.nodeIndex, addr)
			}
		}

		// Replace with the new filtered data.
		inf.cache[key] = inf.filterReadyEndpoints(&event.Object)
		for addr := range inf.cache[key].Addresses {
			inf.nodeIndex[addr] = key
		}

	case EventDeleted:
		// FIX: Remove the entire EndpointSlice from cache on DELETE.
		oldSlice := inf.cache[key]
		if oldSlice != nil {
			for addr := range oldSlice.Addresses {
				delete(inf.nodeIndex, addr)
			}
		}
		delete(inf.cache, key)

	case EventError:
		return fmt.Errorf("kubernetes: received ERROR event for %s", key)

	default:
		// Unknown event type — ignore.
	}

	return nil
}

// filterReadyEndpoints removes endpoints that are not ready or are
// terminating. This is the core fix for stale upstream nodes.
//
// An endpoint is considered "ready" only when:
//   - conditions.ready == true
//   - conditions.terminating is NOT true (or is absent)
//
// Endpoints that are terminating with a grace period can still serve
// traffic briefly, but APISIX should not route new requests to them.
func (inf *Informer) filterReadyEndpoints(slice *EndpointSlice) *EndpointSlice {
	filtered := &EndpointSlice{
		Name:      slice.Name,
		Namespace: slice.Namespace,
		Addresses: make(map[string]*Endpoint),
	}

	for addr, ep := range slice.Addresses {
		// FIX: Skip endpoints that are not ready.
		if !ep.Conditions.Ready {
			continue
		}
		// FIX: Skip terminating endpoints.
		if ep.Conditions.Terminating {
			continue
		}
		filtered.Addresses[addr] = ep
	}

	return filtered
}

// GetNodes returns all upstream nodes for a given service key
// (formatted as "namespace/service-name").
func (inf *Informer) GetNodes(key string) []UpstreamNode {
	inf.mu.RLock()
	defer inf.mu.RUnlock()

	slice, ok := inf.cache[key]
	if !ok {
		return nil
	}

	nodes := make([]UpstreamNode, 0, len(slice.Addresses))
	for addr := range slice.Addresses {
		nodes = append(nodes, UpstreamNode{
			Host:   addr,
			Port:   80, // Default; APISIX config overrides per service.
			Weight: 1,
		})
	}
	return nodes
}

// GetAllSlices returns a copy of all cached EndpointSlices (for debugging).
func (inf *Informer) GetAllSlices() map[string]*EndpointSlice {
	inf.mu.RLock()
	defer inf.mu.RUnlock()

	result := make(map[string]*EndpointSlice, len(inf.cache))
	for k, v := range inf.cache {
		result[k] = v
	}
	return result
}
