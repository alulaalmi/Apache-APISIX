package kubernetes

import (
	"testing"
)

func TestFilterReadyEndpoints_RemovesNotReady(t *testing.T) {
	inf := &Informer{}

	slice := &EndpointSlice{
		Name:      "test-slice",
		Namespace: "default",
		Addresses: map[string]*Endpoint{
			"10.0.0.1": {
				Addresses: []string{"10.0.0.1"},
				Conditions: EndpointConditions{
					Ready: true,
				},
			},
			"10.0.0.2": {
				Addresses: []string{"10.0.0.2"},
				Conditions: EndpointConditions{
					Ready: false,
				},
			},
			"10.0.0.3": {
				Addresses: []string{"10.0.0.3"},
				Conditions: EndpointConditions{
					Ready:       true,
					Terminating: true,
				},
			},
		},
	}

	filtered := inf.filterReadyEndpoints(slice)

	// 10.0.0.1 is ready and not terminating => should be present
	if _, ok := filtered.Addresses["10.0.0.1"]; !ok {
		t.Errorf("expected 10.0.0.1 to be included (ready, not terminating)")
	}

	// 10.0.0.2 is not ready => should be filtered out
	if _, ok := filtered.Addresses["10.0.0.2"]; ok {
		t.Errorf("expected 10.0.0.2 to be filtered out (not ready)")
	}

	// 10.0.0.3 is terminating => should be filtered out
	if _, ok := filtered.Addresses["10.0.0.3"]; ok {
		t.Errorf("expected 10.0.0.3 to be filtered out (terminating)")
	}
}

func TestFilterReadyEndpoints_AllReady(t *testing.T) {
	inf := &Informer{}

	slice := &EndpointSlice{
		Name:      "test-slice",
		Namespace: "default",
		Addresses: map[string]*Endpoint{
			"10.0.0.1": {
				Addresses: []string{"10.0.0.1"},
				Conditions: EndpointConditions{
					Ready: true,
				},
			},
			"10.0.0.2": {
				Addresses: []string{"10.0.0.2"},
				Conditions: EndpointConditions{
					Ready: true,
				},
			},
		},
	}

	filtered := inf.filterReadyEndpoints(slice)

	if len(filtered.Addresses) != 2 {
		t.Errorf("expected 2 endpoints, got %d", len(filtered.Addresses))
	}
}

func TestFilterReadyEndpoints_NoneReady(t *testing.T) {
	inf := &Informer{}

	slice := &EndpointSlice{
		Name:      "test-slice",
		Namespace: "default",
		Addresses: map[string]*Endpoint{
			"10.0.0.1": {
				Addresses: []string{"10.0.0.1"},
				Conditions: EndpointConditions{
					Ready: false,
				},
			},
			"10.0.0.2": {
				Addresses: []string{"10.0.0.2"},
				Conditions: EndpointConditions{
					Ready: false,
				},
			},
		},
	}

	filtered := inf.filterReadyEndpoints(slice)

	if len(filtered.Addresses) != 0 {
		t.Errorf("expected 0 endpoints, got %d", len(filtered.Addresses))
	}
}

func TestProcessEvent_ModifiedReplacesFullSlice(t *testing.T) {
	inf := &Informer{
		cache:     make(map[string]*EndpointSlice),
		nodeIndex: make(map[string]string),
	}

	// Initial state: 3 endpoints
	inf.cache["default/test"] = &EndpointSlice{
		Name:      "test",
		Namespace: "default",
		Addresses: map[string]*Endpoint{
			"10.0.0.1": {Addresses: []string{"10.0.0.1"}, Conditions: EndpointConditions{Ready: true}},
			"10.0.0.2": {Addresses: []string{"10.0.0.2"}, Conditions: EndpointConditions{Ready: true}},
			"10.0.0.3": {Addresses: []string{"10.0.0.3"}, Conditions: EndpointConditions{Ready: true}},
		},
	}
	inf.nodeIndex["10.0.0.1"] = "default/test"
	inf.nodeIndex["10.0.0.2"] = "default/test"
	inf.nodeIndex["10.0.0.3"] = "default/test"

	// MODIFIED event: only 1 endpoint remains (scale-down from 3 to 1)
	event := WatchEvent{
		Type: EventModified,
		Object: EndpointSlice{
			Name:      "test",
			Namespace: "default",
			Addresses: map[string]*Endpoint{
				"10.0.0.1": {Addresses: []string{"10.0.0.1"}, Conditions: EndpointConditions{Ready: true}},
			},
		},
	}

	if err := inf.processEvent(event); err != nil {
		t.Fatalf("processEvent failed: %v", err)
	}

	// Should only have 1 endpoint now (full replacement, not append)
	slice := inf.cache["default/test"]
	if slice == nil {
		t.Fatal("expected cache entry to exist")
	}
	if len(slice.Addresses) != 1 {
		t.Errorf("expected 1 endpoint after MODIFIED (scale-down), got %d", len(slice.Addresses))
	}
	if _, ok := slice.Addresses["10.0.0.1"]; !ok {
		t.Errorf("expected 10.0.0.1 to remain")
	}
	// 10.0.0.2 and 10.0.0.3 should be gone from nodeIndex
	if _, ok := inf.nodeIndex["10.0.0.2"]; ok {
		t.Errorf("expected 10.0.0.2 to be removed from nodeIndex")
	}
	if _, ok := inf.nodeIndex["10.0.0.3"]; ok {
		t.Errorf("expected 10.0.0.3 to be removed from nodeIndex")
	}
}

func TestProcessEvent_DeletedRemovesSlice(t *testing.T) {
	inf := &Informer{
		cache:     make(map[string]*EndpointSlice),
		nodeIndex: make(map[string]string),
	}

	inf.cache["default/test"] = &EndpointSlice{
		Name:      "test",
		Namespace: "default",
		Addresses: map[string]*Endpoint{
			"10.0.0.1": {Addresses: []string{"10.0.0.1"}, Conditions: EndpointConditions{Ready: true}},
		},
	}
	inf.nodeIndex["10.0.0.1"] = "default/test"

	event := WatchEvent{
		Type: EventDeleted,
		Object: EndpointSlice{
			Name:      "test",
			Namespace: "default",
		},
	}

	if err := inf.processEvent(event); err != nil {
		t.Fatalf("processEvent failed: %v", err)
	}

	if _, ok := inf.cache["default/test"]; ok {
		t.Errorf("expected cache entry to be deleted")
	}
	if _, ok := inf.nodeIndex["10.0.0.1"]; ok {
		t.Errorf("expected nodeIndex entry to be deleted")
	}
}

func TestProcessEvent_AddedReadyFiltering(t *testing.T) {
	inf := &Informer{
		cache:     make(map[string]*EndpointSlice),
		nodeIndex: make(map[string]string),
	}

	event := WatchEvent{
		Type: EventAdded,
		Object: EndpointSlice{
			Name:      "new-slice",
			Namespace: "default",
			Addresses: map[string]*Endpoint{
				"10.0.0.1": {Addresses: []string{"10.0.0.1"}, Conditions: EndpointConditions{Ready: true}},
				"10.0.0.2": {Addresses: []string{"10.0.0.2"}, Conditions: EndpointConditions{Ready: false}},
				"10.0.0.3": {Addresses: []string{"10.0.0.3"}, Conditions: EndpointConditions{Ready: true, Terminating: true}},
			},
		},
	}

	if err := inf.processEvent(event); err != nil {
		t.Fatalf("processEvent failed: %v", err)
	}

	slice := inf.cache["default/new-slice"]
	if slice == nil {
		t.Fatal("expected cache entry to exist")
	}
	if len(slice.Addresses) != 1 {
		t.Errorf("expected 1 ready endpoint after ADDED filtering, got %d", len(slice.Addresses))
	}
}

func TestProcessEvent_ReadyToNotReadyTransition(t *testing.T) {
	inf := &Informer{
		cache:     make(map[string]*EndpointSlice),
		nodeIndex: make(map[string]string),
	}

	// Initially all 3 endpoints are ready.
	inf.cache["default/svc"] = &EndpointSlice{
		Name:      "svc",
		Namespace: "default",
		Addresses: map[string]*Endpoint{
			"10.0.0.1": {Addresses: []string{"10.0.0.1"}, Conditions: EndpointConditions{Ready: true}},
			"10.0.0.2": {Addresses: []string{"10.0.0.2"}, Conditions: EndpointConditions{Ready: true}},
			"10.0.0.3": {Addresses: []string{"10.0.0.3"}, Conditions: EndpointConditions{Ready: true}},
		},
	}
	inf.nodeIndex["10.0.0.1"] = "default/svc"
	inf.nodeIndex["10.0.0.2"] = "default/svc"
	inf.nodeIndex["10.0.0.3"] = "default/svc"

	// MODIFIED: 10.0.0.2 becomes not-ready (e.g., failing readiness probe),
	// 10.0.0.3 becomes terminating (e.g., pod eviction)
	event := WatchEvent{
		Type: EventModified,
		Object: EndpointSlice{
			Name:      "svc",
			Namespace: "default",
			Addresses: map[string]*Endpoint{
				"10.0.0.1": {Addresses: []string{"10.0.0.1"}, Conditions: EndpointConditions{Ready: true}},
				"10.0.0.2": {Addresses: []string{"10.0.0.2"}, Conditions: EndpointConditions{Ready: false}},
				"10.0.0.3": {Addresses: []string{"10.0.0.3"}, Conditions: EndpointConditions{Ready: true, Terminating: true}},
			},
		},
	}

	if err := inf.processEvent(event); err != nil {
		t.Fatalf("processEvent failed: %v", err)
	}

	slice := inf.cache["default/svc"]
	if slice == nil {
		t.Fatal("expected cache entry to exist")
	}

	// Only 10.0.0.1 should remain
	if len(slice.Addresses) != 1 {
		t.Errorf("expected 1 ready endpoint after ready->not-ready transition, got %d", len(slice.Addresses))
	}
	if _, ok := slice.Addresses["10.0.0.1"]; !ok {
		t.Errorf("expected 10.0.0.1 to remain (still ready)")
	}
	if _, ok := slice.Addresses["10.0.0.2"]; ok {
		t.Errorf("expected 10.0.0.2 to be removed (became not-ready)")
	}
	if _, ok := slice.Addresses["10.0.0.3"]; ok {
		t.Errorf("expected 10.0.0.3 to be removed (became terminating)")
	}
}

func TestGetNodes(t *testing.T) {
	inf := &Informer{
		cache:     make(map[string]*EndpointSlice),
		nodeIndex: make(map[string]string),
	}

	inf.cache["default/my-svc"] = &EndpointSlice{
		Name:      "my-svc",
		Namespace: "default",
		Addresses: map[string]*Endpoint{
			"10.0.0.1": {Addresses: []string{"10.0.0.1"}, Conditions: EndpointConditions{Ready: true}},
			"10.0.0.2": {Addresses: []string{"10.0.0.2"}, Conditions: EndpointConditions{Ready: true}},
		},
	}

	nodes := inf.GetNodes("default/my-svc")
	if len(nodes) != 2 {
		t.Errorf("expected 2 nodes, got %d", len(nodes))
	}

	// Non-existent key should return nil
	nodes = inf.GetNodes("default/nonexistent")
	if nodes != nil {
		t.Errorf("expected nil for non-existent key, got %v", nodes)
	}
}
