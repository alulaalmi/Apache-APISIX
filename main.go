package main

import (
	"context"
	"fmt"
	"log"

	"github.com/apache/apisix-go-plugin-sdk/pkg/api"
	"k8s.io/client-go/rest"
)

func main() {
	kubeConfig, err := rest.InClusterConfig()
	if err != nil {
		log.Fatalf("failed to create in-cluster config: %v", err)
	}

	provider, err := NewKubernetesDiscoveryProvider(kubeConfig)
	if err != nil {
		log.Fatalf("failed to create Kubernetes discovery provider: %v", err)
	}

	stopCh := make(chan struct{})
	go func() {
		if err := provider.Start(stopCh); err != nil {
			log.Fatalf("failed to start Kubernetes discovery provider: %v", err)
		}
	}()

	for {
		upstreams, err := provider.GetAllUpstreams()
		if err != nil {
			log.Printf("failed to get all upstreams: %v", err)
			continue
		}

		for _, upstream := range upstreams {
			fmt.Printf("Upstream: %+v\n", upstream)
		}

		time.Sleep(10 * time.Second)
	}
}
