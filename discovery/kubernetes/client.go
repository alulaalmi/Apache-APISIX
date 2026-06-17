package kubernetes

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"
)

// defaultKubernetesServiceHost is the in-cluster service host for the
// Kubernetes API server. When running outside the cluster, override via
// options or environment variables.
const defaultKubernetesServiceHost = "kubernetes.default.svc"

// Client is a lightweight HTTP client for the Kubernetes API server
// that fetches and watches EndpointSlice resources.
type Client struct {
	// baseURL is the scheme + host for the API server.
	baseURL string
	// token is the Bearer token for service-account authentication.
	token string
	// httpClient is the underlying HTTP client.
	httpClient *http.Client
}

// ClientOptions configures the Kubernetes API client.
type ClientOptions struct {
	// Host is the Kubernetes API server hostname.
	Host string
	// Port is the Kubernetes API server port.
	Port string
	// Token is the service account token. If empty, reads from
	// /var/run/secrets/kubernetes.io/serviceaccount/token.
	Token string
	// InsecureSkipVerify skips TLS certificate verification.
	InsecureSkipVerify bool
	// Timeout is the HTTP client timeout.
	Timeout time.Duration
}

// DefaultClientOptions returns sensible defaults for in-cluster operation.
func DefaultClientOptions() ClientOptions {
	return ClientOptions{
		Host:               defaultKubernetesServiceHost,
		Port:               "443",
		Timeout:            30 * time.Second,
		InsecureSkipVerify: false,
	}
}

// NewClient creates a new Kubernetes API client.
func NewClient(opts ClientOptions) (*Client, error) {
	if opts.Host == "" {
		opts.Host = defaultKubernetesServiceHost
	}
	if opts.Port == "" {
		opts.Port = "443"
	}
	if opts.Timeout == 0 {
		opts.Timeout = 30 * time.Second
	}

	scheme := "https"
	baseURL := fmt.Sprintf("%s://%s:%s", scheme, opts.Host, opts.Port)

	token := opts.Token
	if token == "" {
		// Attempt to read the in-cluster service account token.
		tokenBytes, err := readFileIfExists("/var/run/secrets/kubernetes.io/serviceaccount/token")
		if err != nil || len(tokenBytes) == 0 {
			return nil, fmt.Errorf("kubernetes: no token provided and in-cluster token not available: %w", err)
		}
		token = string(tokenBytes)
	}

	return &Client{
		baseURL: baseURL,
		token:   token,
		httpClient: &http.Client{
			Timeout: opts.Timeout,
			Transport: &http.Transport{
				TLSClientConfig: tlsConfigFromOptions(opts.InsecureSkipVerify),
			},
		},
	}, nil
}

// readFileIfExists reads a file and returns its contents.
// If the file does not exist, returns nil, nil.
func readFileIfExists(path string) ([]byte, error) {
	// We use os.ReadFile directly; if we need to mock in tests, we
	// will inject a file reader interface.
	data, err := osReadFile(path)
	if err != nil {
		return nil, err
	}
	return data, nil
}

// apiGet performs a GET request against the Kubernetes API and
// unmarshals the JSON response into the provided destination.
func (c *Client) apiGet(ctx context.Context, path string, dest interface{}) error {
	reqURL, err := url.JoinPath(c.baseURL, path)
	if err != nil {
		return fmt.Errorf("kubernetes: invalid URL path %s: %w", path, err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return fmt.Errorf("kubernetes: failed to create request: %w", err)
	}

	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("kubernetes: request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("kubernetes: API returned %d: %s", resp.StatusCode, string(body))
	}

	if err := json.NewDecoder(resp.Body).Decode(dest); err != nil {
		return fmt.Errorf("kubernetes: failed to decode response: %w", err)
	}

	return nil
}

// WatchEndpointSlices starts a long-lived watch connection to the
// Kubernetes EndpointSlice v1 API. Events are sent to the returned
// channel until the context is cancelled or an error occurs.
func (c *Client) WatchEndpointSlices(ctx context.Context, namespace string) (<-chan WatchEvent, error) {
	events := make(chan WatchEvent, 100)

	// Use resourceVersion=0 to get a full initial state, then stream changes.
	apiPath := fmt.Sprintf(
		"/apis/discovery.k8s.io/v1/endpointslices?watch=1&resourceVersion=0&allowWatchBookmarks=true",
	)
	if namespace != "" && namespace != "all" {
		apiPath = fmt.Sprintf(
			"/apis/discovery.k8s.io/v1/namespaces/%s/endpointslices?watch=1&resourceVersion=0&allowWatchBookmarks=true",
			namespace,
		)
	}

	reqURL, err := url.JoinPath(c.baseURL, apiPath)
	if err != nil {
		close(events)
		return nil, fmt.Errorf("kubernetes: invalid watch URL: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		close(events)
		return nil, fmt.Errorf("kubernetes: failed to create watch request: %w", err)
	}

	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		close(events)
		return nil, fmt.Errorf("kubernetes: watch request failed: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		close(events)
		return nil, fmt.Errorf("kubernetes: watch returned %d: %s", resp.StatusCode, string(body))
	}

	go func() {
		defer resp.Body.Close()
		defer close(events)

		decoder := json.NewDecoder(resp.Body)
		for {
			select {
			case <-ctx.Done():
				return
			default:
			}

			var watchEvent WatchEvent
			if err := decoder.Decode(&watchEvent); err != nil {
				if err == io.EOF || ctx.Err() != nil {
					return
				}
				// Log the error and continue.
				fmt.Printf("kubernetes: watch decode error: %v\n", err)
				continue
			}

			// Skip bookmark events.
			if watchEvent.Type == EventBookmark {
				continue
			}

			select {
			case events <- watchEvent:
			case <-ctx.Done():
				return
			}
		}
	}()

	return events, nil
}

// ListEndpointSlices fetches all EndpointSlices for the given namespace
// (or all namespaces) and returns them as a map keyed by
// "namespace/name".
func (c *Client) ListEndpointSlices(ctx context.Context, namespace string) (map[string]*EndpointSlice, error) {
	apiPath := "/apis/discovery.k8s.io/v1/endpointslices"
	if namespace != "" && namespace != "all" {
		apiPath = fmt.Sprintf("/apis/discovery.k8s.io/v1/namespaces/%s/endpointslices", namespace)
	}

	var list struct {
		Items []struct {
			Metadata struct {
				Name      string `json:"name"`
				Namespace string `json:"namespace"`
			} `json:"metadata"`
			Endpoints []struct {
				Addresses  []string            `json:"addresses"`
				Conditions EndpointConditions  `json:"conditions"`
				NodeName   string              `json:"nodeName,omitempty"`
				TargetRef  *ObjectReference    `json:"targetRef,omitempty"`
			} `json:"endpoints"`
		} `json:"items"`
	}

	if err := c.apiGet(ctx, apiPath, &list); err != nil {
		return nil, err
	}

	result := make(map[string]*EndpointSlice, len(list.Items))
	for _, item := range list.Items {
		key := item.Metadata.Namespace + "/" + item.Metadata.Name
		slice := &EndpointSlice{
			Name:      item.Metadata.Name,
			Namespace: item.Metadata.Namespace,
			Addresses: make(map[string]*Endpoint),
		}

		for _, ep := range item.Endpoints {
			for _, addr := range ep.Addresses {
				slice.Addresses[addr] = &Endpoint{
					Addresses:  ep.Addresses,
					Conditions: ep.Conditions,
					NodeName:   ep.NodeName,
					TargetRef:  ep.TargetRef,
				}
			}
		}

		result[key] = slice
	}

	return result, nil
}
