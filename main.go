// Apache APISIX Kubernetes EndpointSlice Discovery Provider
//
// This program implements a Kubernetes service discovery provider for
// Apache APISIX using the EndpointSlice v1 API. It watches
// EndpointSlice resources and maintains a real-time cache of ready
// upstream nodes, with proper handling of ADDED/MODIFIED/DELETED
// events and filtering of non-ready/terminating endpoints.
//
// Key fixes for stale upstream nodes:
//   - Full cache replacement on MODIFIED events (not append)
//   - Ready-only endpoint filtering (conditions.ready == true)
//   - Terminating endpoint exclusion (conditions.terminating == false)
//   - Proper DELETED event handling cleans up all associated nodes
//   - Thread-safe operation with O(1) node lookups
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	k8s "github.com/sniegul-szam/Apache-APISIX/discovery/kubernetes"
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lshortfile)
	log.Println("APISIX Kubernetes EndpointSlice Discovery Provider starting...")

	// -------------------------------------------------------------------
	// Phase 1: Configure the Kubernetes API client.
	// -------------------------------------------------------------------
	kubeHost := getEnv("KUBERNETES_SERVICE_HOST", "kubernetes.default.svc")
	kubePort := getEnv("KUBERNETES_SERVICE_PORT", "443")
	listenAddr := getEnv("LISTEN_ADDR", ":8080")

	clientOpts := k8s.DefaultClientOptions()
	clientOpts.Host = kubeHost
	clientOpts.Port = kubePort

	log.Printf("Kubernetes API: %s:%s", kubeHost, kubePort)

	client, err := k8s.NewClient(clientOpts)
	if err != nil {
		log.Fatalf("Failed to create Kubernetes client: %v", err)
	}

	// -------------------------------------------------------------------
	// Phase 2: Create the discovery provider.
	// -------------------------------------------------------------------
	provider := k8s.NewDiscoveryProvider(client)

	// -------------------------------------------------------------------
	// Phase 3: Set up HTTP endpoints for APISIX integration and
	//          debugging.
	// -------------------------------------------------------------------
	mux := http.NewServeMux()

	// Health check endpoint.
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]string{
			"status": "ok",
			"time":   time.Now().UTC().Format(time.RFC3339),
		})
	})

	// Discovery endpoint: returns upstream nodes for a given service.
	// GET /discover?service=namespace/service-name
	mux.HandleFunc("/discover", func(w http.ResponseWriter, r *http.Request) {
		service := r.URL.Query().Get("service")
		if service == "" {
			http.Error(w, `{"error":"missing service parameter"}`, http.StatusBadRequest)
			return
		}

		nodes, ok := provider.Nodes(service)
		if !ok {
			http.Error(w, fmt.Sprintf(`{"error":"service %s not found"}`, service), http.StatusNotFound)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"service": service,
			"nodes":   nodes,
			"count":   len(nodes),
		})
	})

	// Show all discovered services.
	mux.HandleFunc("/services", func(w http.ResponseWriter, r *http.Request) {
		services := provider.Services()

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"services": services,
			"count":    len(services),
		})
	})

	// APISIX-compatible dump endpoint (mirrors the Lua format).
	mux.HandleFunc("/v1/discovery/kubernetes/dump", func(w http.ResponseWriter, r *http.Request) {
		services := provider.Services()
		dump := make(map[string]interface{})

		for _, svc := range services {
			nodes, ok := provider.Nodes(svc)
			if ok {
				dump[svc] = nodes
			}
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(dump)
	})

	// -------------------------------------------------------------------
	// Phase 4: Start the HTTP server and the discovery provider.
	// -------------------------------------------------------------------
	server := &http.Server{
		Addr:         listenAddr,
		Handler:      mux,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	errCh := make(chan error, 1)

	stopCh := make(chan struct{})
	defer close(stopCh)

	go func() {
		log.Println("Starting Kubernetes EndpointSlice watcher...")
		if err := provider.Run(stopCh); err != nil {
			errCh <- fmt.Errorf("discovery provider error: %w", err)
		}
	}()

	go func() {
		log.Printf("HTTP server listening on %s", listenAddr)
		log.Printf("  GET /health                          - Health check")
		log.Printf("  GET /discover?service=<ns/name>      - Discover upstream nodes")
		log.Printf("  GET /services                        - List all services")
		log.Printf("  GET /v1/discovery/kubernetes/dump    - Full dump (APISIX format)")

		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- fmt.Errorf("HTTP server error: %w", err)
		}
	}()

	// -------------------------------------------------------------------
	// Phase 5: Wait for shutdown signal or error.
	// -------------------------------------------------------------------
	select {
	case sig := <-sigCh:
		log.Printf("Received signal %v, shutting down...", sig)
	case err := <-errCh:
		log.Printf("Fatal error: %v, shutting down...", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	provider.Stop()

	if err := server.Shutdown(ctx); err != nil {
		log.Printf("HTTP server shutdown error: %v", err)
	}

	log.Println("Shutdown complete.")
}

func getEnv(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}
