package discovery

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/apache/apisix-go-plugin-sdk/pkg/api"
	"github.com/apache/apisix-go-plugin-sdk/pkg/discovery/kubernetes"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// KubernetesDiscoveryProvider represents a Kubernetes discovery provider.
type KubernetesDiscoveryProvider struct {
	kubeConfig *rest.Config
	informer    informers.SharedInformerFactory
	endpointSlicesInformer informers.EndpointSliceInformer
	mu          sync.RWMutex
	upstreams   map[string]*api.Upstream
}

// NewKubernetesDiscoveryProvider creates a new Kubernetes discovery provider.
func NewKubernetesDiscoveryProvider(kubeConfig *rest.Config) (*KubernetesDiscoveryProvider, error) {
	informerFactory := informers.NewSharedInformerFactoryWithTweakListOptions(kubeConfig, 0)
	endpointSlicesInformer := informerFactory.Core().V1().EndpointSlices()

	return &KubernetesDiscoveryProvider{
		kubeConfig: kubeConfig,
		informer:    informerFactory,
		endpointSlicesInformer: endpointSlicesInformer,
		upstreams:   make(map[string]*api.Upstream),
	}, nil
}

// Start starts the Kubernetes discovery provider.
func (p *KubernetesDiscoveryProvider) Start(stopCh chan struct{}) error {
	p.informer.Start(stopCh)
	go p.runEndpointSlicesController(stopCh)
	return nil
}

func (p *KubernetesDiscoveryProvider) runEndpointSlicesController(stopCh chan struct{}) {
	_, err := p.endpointSlicesInformer.Informer().AddEventHandler(
		cache.ResourceEventHandlerFuncs{
			Add:    p.handleEndpointSliceAdd,
			Update: p.handleEndpointSliceUpdate,
			Delete: p.handleEndpointSliceDelete,
		},
	)
	if err != nil {
		log.Errorf("failed to add event handler for EndpointSlice: %v", err)
		return
	}

	p.endpointSlicesInformer.Informer().Run(stopCh)
}

func (p *KubernetesDiscoveryProvider) handleEndpointSliceAdd(obj interface{}) {
	endpointSlice, ok := obj.(*discoveryv1.EndpointSlice)
	if !ok {
		log.Warnf("unexpected object type: %T", obj)
		return
	}

	p.updateUpstreamNodes(endpointSlice)
}

func (p *KubernetesDiscoveryProvider) handleEndpointSliceUpdate(oldObj, newObj interface{}) {
	oldEndpointSlice, ok := oldObj.(*discoveryv1.EndpointSlice)
	if !ok {
		log.Warnf("unexpected object type: %T", oldObj)
		return
	}

	newEndpointSlice, ok := newObj.(*discoveryv1.EndpointSlice)
	if !ok {
		log.Warnf("unexpected object type: %T", newObj)
		return
	}

	if oldEndpointSlice.ResourceVersion == newEndpointSlice.ResourceVersion {
		return
	}

	p.updateUpstreamNodes(newEndpointSlice)
}

func (p *KubernetesDiscoveryProvider) handleEndpointSliceDelete(obj interface{}) {
	endpointSlice, ok := obj.(*discoveryv1.EndpointSlice)
	if !ok {
		log.Warnf("unexpected object type: %T", obj)
		return
	}

	p.deleteUpstreamNodes(endpointSlice)
}

func (p *KubernetesDiscoveryProvider) updateUpstreamNodes(endpointSlice *discoveryv1.EndpointSlice) {
	p.mu.Lock()
	defer p.mu.Unlock()

	upstreamName := endpointSlice.Namespace + "/" + endpointSlice.Name
	upstream, ok := p.upstreams[upstreamName]
	if !ok {
		upstream = &api.Upstream{
			Name:    upstreamName,
			Nodes:   make([]api.UpstreamNode, 0),
			Timeout: 30 * time.Second,
		}
		p.upstreams[upstreamName] = upstream
	}

	var nodes []api.UpstreamNode
	for _, endpoint := range endpointSlice.Endpoints {
		if endpoint.ObjectMeta.DeletionTimestamp != nil {
			continue
		}

		if !endpoint.Conditions.Ready {
			continue
		}

		node := api.UpstreamNode{
			Host:   endpoint.IP,
			Port:   endpoint.Port,
			Weight: 1,
		}
		nodes = append(nodes, node)
	}

	upstream.Nodes = nodes
	api.AddUpstream(upstream)
}

func (p *KubernetesDiscoveryProvider) deleteUpstreamNodes(endpointSlice *discoveryv1.EndpointSlice) {
	p.mu.Lock()
	defer p.mu.Unlock()

	upstreamName := endpointSlice.Namespace + "/" + endpointSlice.Name
	delete(p.upstreams, upstreamName)
	api.DeleteUpstream(upstreamName)
}

func (p *KubernetesDiscoveryProvider) GetAllUpstreams() ([]*api.Upstream, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	upstreams := make([]*api.Upstream, 0, len(p.upstreams))
	for _, upstream := range p.upstreams {
		upstreams = append(upstreams, upstream)
	}
	return upstreams, nil
}
