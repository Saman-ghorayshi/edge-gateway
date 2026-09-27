// Package ingress implements a minimal Kubernetes ingress controller
// built directly on the gateway's failover proxy.
//
// It deliberately does NOT use client-go: the controller needs exactly
// two resources (Ingresses and Endpoints) and two verbs (list, watch),
// which the raw REST API provides with a single HTTP client and no
// code generation. That keeps the binary tiny and the dependency tree
// boring — an intentional property for a component that runs on every
// cluster node's network path.
//
// Control loop: list both resources, open watches, and on every event
// rebuild the full route table (idempotent, cheap at ingress scale) and
// swap it into the proxy atomically. Endpoints carry only ready pod
// addresses; the first address of a service becomes the primary target
// and the second the failover target.
package ingress

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"
)

// WatchEvent is one item of a Kubernetes watch stream.
type WatchEvent struct {
	Type   string          `json:"type"` // ADDED | MODIFIED | DELETED | BOOKMARK | ERROR
	Object json.RawMessage `json:"object"`
}

// Client is a minimal Kubernetes REST client for list+watch.
type Client struct {
	base   string // e.g. https://kubernetes.default.svc
	token  string
	http   *http.Client
	logger *slog.Logger
}

// InClusterConfig builds a Client from the service account mounted into
// pods (token, CA, and the kubernetes.default.svc DNS name).
func InClusterConfig(logger *slog.Logger) (*Client, error) {
	const saDir = "/var/run/secrets/kubernetes.io/serviceaccount"
	token, err := os.ReadFile(saDir + "/token")
	if err != nil {
		return nil, fmt.Errorf("ingress: read service account token: %w", err)
	}
	caPEM, err := os.ReadFile(saDir + "/ca.crt")
	if err != nil {
		return nil, fmt.Errorf("ingress: read cluster CA: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, fmt.Errorf("ingress: no valid CA certificate in %s/ca.crt", saDir)
	}
	return &Client{
		base:   "https://kubernetes.default.svc",
		token:  strings.TrimSpace(string(token)),
		logger: logger,
		http: &http.Client{
			Timeout: 0, // watch streams live until the server closes them
			Transport: &http.Transport{
				TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12},
			},
		},
	}, nil
}

// NewClient builds a Client against an explicit API server, optionally
// with a bearer token and CA PEM (tests and out-of-cluster runs).
func NewClient(baseURL, token string, caPEM []byte, logger *slog.Logger) (*Client, error) {
	tr := &http.Transport{}
	if len(caPEM) > 0 {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return nil, fmt.Errorf("ingress: provided CA PEM contains no certificates")
		}
		tr.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	}
	if baseURL == "" {
		return nil, fmt.Errorf("ingress: empty API server URL")
	}
	return &Client{
		base:   strings.TrimRight(baseURL, "/"),
		token:  token,
		logger: logger,
		http:   &http.Client{Transport: tr},
	}, nil
}

// do executes one GET. The caller owns resp.Body and must close it:
// list callers read-then-close immediately, watch callers hold the
// stream open for the lifetime of the watch.
func (c *Client) do(ctx context.Context, path string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+path, nil)
	if err != nil {
		return nil, fmt.Errorf("ingress: build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("ingress: GET %s: %w", path, err)
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		resp.Body.Close()
		return nil, fmt.Errorf("ingress: GET %s: status %d: %s", path, resp.StatusCode, string(body))
	}
	return resp, nil
}

// listJSON fetches a resource collection and decodes its items.
func (c *Client) listJSON(ctx context.Context, path string, into any) error {
	resp, err := c.do(ctx, path)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if err := json.NewDecoder(resp.Body).Decode(into); err != nil {
		return fmt.Errorf("ingress: decode %s: %w", path, err)
	}
	return nil
}

// watchJSON streams watch events for a resource until the context is
// canceled or the server closes the stream. f must be fast and must not
// block; it receives raw event objects.
func (c *Client) watchJSON(ctx context.Context, path string, f func(WatchEvent)) error {
	resp, err := c.do(ctx, path+"?watch=true&allowWatchBookmarks=true")
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	dec := json.NewDecoder(bufio.NewReader(resp.Body))
	for {
		var ev WatchEvent
		if err := dec.Decode(&ev); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("ingress: watch %s: %w", path, err)
		}
		f(ev)
	}
}

// --- minimal resource models (only what the controller reads) -----------

type IngressList struct {
	Items []Ingress `json:"items"`
}

// Ingress is the subset of networking.k8s.io/v1 Ingress the controller reads.
type Ingress struct {
	Metadata ObjectMeta  `json:"metadata"`
	Spec     IngressSpec `json:"spec"`
}

type ObjectMeta struct {
	Name      string `json:"name"`
	Namespace string `json:"namespace"`
}

type IngressSpec struct {
	IngressClassName *string       `json:"ingressClassName"`
	Rules            []IngressRule `json:"rules"`
}

type IngressRule struct {
	Host string       `json:"host"`
	HTTP *IngressHTTP `json:"http,omitempty"`
}

type IngressHTTP struct {
	Paths []IngressPath `json:"paths"`
}

type IngressPath struct {
	Path     string         `json:"path"`
	PathType string         `json:"pathType"` // Prefix | Exact | ImplementationSpecific
	Backend  IngressBackend `json:"backend"`
}

type IngressBackend struct {
	Service *IngressServiceBackend `json:"service,omitempty"`
}

type IngressServiceBackend struct {
	Name string             `json:"name"`
	Port ServiceBackendPort `json:"port"`
}

type ServiceBackendPort struct {
	Number int    `json:"number"`
	Name   string `json:"name"`
}

type EndpointsList struct {
	Items []Endpoints `json:"items"`
}

// Endpoints is the subset of core/v1 Endpoints the controller reads.
// Addresses are ready pods only; notReadyAddresses are ignored.
type Endpoints struct {
	Metadata ObjectMeta       `json:"metadata"`
	Subsets  []EndpointSubset `json:"subsets"`
}

type EndpointSubset struct {
	Addresses []EndpointAddress `json:"addresses"`
	Ports     []EndpointPort    `json:"ports"`
}

type EndpointAddress struct {
	IP string `json:"ip"`
}

type EndpointPort struct {
	Port int `json:"port"`
}

// ListIngresses fetches all ingresses in the cluster.
func (c *Client) ListIngresses(ctx context.Context) ([]Ingress, error) {
	var l IngressList
	if err := c.listJSON(ctx, "/apis/networking.k8s.io/v1/ingresses", &l); err != nil {
		return nil, err
	}
	return l.Items, nil
}

// ListEndpoints fetches all Endpoints in the cluster.
func (c *Client) ListEndpoints(ctx context.Context) ([]Endpoints, error) {
	var l EndpointsList
	if err := c.listJSON(ctx, "/api/v1/endpoints", &l); err != nil {
		return nil, err
	}
	return l.Items, nil
}

// WatchIngresses streams ingress events until ctx is done.
func (c *Client) WatchIngresses(ctx context.Context, f func(WatchEvent)) error {
	return c.watchJSON(ctx, "/apis/networking.k8s.io/v1/ingresses", f)
}

// WatchEndpoints streams endpoints events until ctx is done.
func (c *Client) WatchEndpoints(ctx context.Context, f func(WatchEvent)) error {
	return c.watchJSON(ctx, "/api/v1/endpoints", f)
}

// watchTimeout guards the initial connection of a watch: establishing
// it must not hang forever on a sick API server.
const watchDialTimeout = 10 * time.Second
