package ingress

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/Saman-ghorayshi/edge-gateway/internal/middleware"
	"github.com/Saman-ghorayshi/edge-gateway/internal/proxy"
)

// staticHealth reports every target alive: Kubernetes endpoints only
// carry ready pod addresses, so liveness is the kubelet's job here. The
// proxy still fails over on transport errors per request.
type staticHealth struct{}

func (staticHealth) Alive(string) bool         { return true }
func (staticHealth) ReportResult(string, bool) {}

// Controller watches Ingresses and Endpoints and keeps a FailoverProxy
// route table in sync with the cluster.
type Controller struct {
	client *Client
	logger *slog.Logger
	fp     *proxy.FailoverProxy
	// class is the ingress class this controller serves. Ingresses with
	// a different (or foreign, e.g. "nginx") class are left alone; an
	// empty spec class (legacy ingresses) is honored.
	class string

	mu        sync.RWMutex
	ingresses map[string]Ingress   // key: namespace/name
	endpoints map[string]Endpoints // key: namespace/name (matches service)

	routeCount int
}

// NewProxy builds the controller's proxy with the static health sink:
// Kubernetes endpoints carry only ready pods, so liveness is the
// kubelet's job; per-request transport failures still fail over.
func NewProxy(cfg proxy.Config, logger *slog.Logger) (*proxy.FailoverProxy, error) {
	return proxy.New(cfg, staticHealth{}, nil, logger)
}

// SetIngressClass restricts the controller to ingresses of this class.
func (ctl *Controller) SetIngressClass(class string) { ctl.class = class }

// New builds a controller around a proxy. The proxy's routes are
// replaced on every cluster event.
func New(client *Client, fp *proxy.FailoverProxy, logger *slog.Logger) (*Controller, error) {
	if client == nil {
		return nil, fmt.Errorf("ingress: nil API client")
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Controller{
		client:    client,
		logger:    logger,
		fp:        fp,
		ingresses: make(map[string]Ingress),
		endpoints: make(map[string]Endpoints),
	}, nil
}

// Routes returns a copy of the current route table (for /readyz, tests).
func (ctl *Controller) Routes() []proxy.Route {
	ctl.mu.RLock()
	defer ctl.mu.RUnlock()
	routes := ctl.fp.Routes()
	return routes
}

// RouteCount returns how many routes are currently programmed.
func (ctl *Controller) RouteCount() int {
	ctl.mu.RLock()
	defer ctl.mu.RUnlock()
	return ctl.routeCount
}

// Run performs the initial sync and blocks driving both watches until
// ctx is done. Watches reconnect with backoff; a stale or missed event
// self-heals because every event triggers a full rebuild from state.
func (ctl *Controller) Run(ctx context.Context) error {
	if _, err := ctl.syncOnce(ctx); err != nil {
		return fmt.Errorf("ingress: initial sync: %w", err)
	}
	ctl.logger.Info("ingress: initial sync complete", "routes", ctl.RouteCount())

	watch := func(name string, watchFn func(context.Context, func(WatchEvent)) error,
		apply func(WatchEvent)) {
		go func() {
			backoff := time.Second
			for {
				wctx, cancel := context.WithCancel(ctx)
				err := watchFn(wctx, apply)
				cancel()
				select {
				case <-ctx.Done():
					return
				default:
				}
				if err != nil && ctx.Err() == nil {
					ctl.logger.Warn("ingress: watch disconnected, reconnecting",
						"resource", name, "error", err, "backoff", backoff.String())
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(backoff):
				}
				if backoff < 30*time.Second {
					backoff *= 2
				}
				// Re-sync on reconnect: events missed while disconnected
				// are recovered by the full rebuild.
				if _, serr := ctl.syncOnce(ctx); serr != nil {
					ctl.logger.Warn("ingress: resync failed", "error", serr)
					continue
				}
				backoff = time.Second
			}
		}()
	}

	watch("ingresses", ctl.client.WatchIngresses, func(ev WatchEvent) {
		var ing Ingress
		if err := json.Unmarshal(ev.Object, &ing); err != nil {
			ctl.logger.Warn("ingress: decode event", "error", err)
			return
		}
		key := ing.Metadata.Namespace + "/" + ing.Metadata.Name
		ctl.mu.Lock()
		if ev.Type == "DELETED" {
			delete(ctl.ingresses, key)
		} else {
			ctl.ingresses[key] = ing
		}
		ctl.mu.Unlock()
		ctl.rebuild()
	})

	watch("endpoints", ctl.client.WatchEndpoints, func(ev WatchEvent) {
		var ep Endpoints
		if err := json.Unmarshal(ev.Object, &ep); err != nil {
			ctl.logger.Warn("ingress: decode event", "error", err)
			return
		}
		key := ep.Metadata.Namespace + "/" + ep.Metadata.Name
		ctl.mu.Lock()
		if ev.Type == "DELETED" {
			delete(ctl.endpoints, key)
		} else {
			ctl.endpoints[key] = ep
		}
		ctl.mu.Unlock()
		ctl.rebuild()
	})

	<-ctx.Done()
	ctl.fp.Stop()
	return nil
}

// syncOnce lists both resources and rebuilds. Used at startup and on
// watch reconnect.
func (ctl *Controller) syncOnce(ctx context.Context) (int, error) {
	ings, err := ctl.client.ListIngresses(ctx)
	if err != nil {
		return 0, err
	}
	eps, err := ctl.client.ListEndpoints(ctx)
	if err != nil {
		return 0, err
	}
	ctl.mu.Lock()
	ctl.ingresses = make(map[string]Ingress, len(ings))
	for _, ing := range ings {
		ctl.ingresses[ing.Metadata.Namespace+"/"+ing.Metadata.Name] = ing
	}
	ctl.endpoints = make(map[string]Endpoints, len(eps))
	for _, ep := range eps {
		ctl.endpoints[ep.Metadata.Namespace+"/"+ep.Metadata.Name] = ep
	}
	ctl.mu.Unlock()
	ctl.rebuild()
	return ctl.RouteCount(), nil
}

// rebuild recomputes the route table from the current state and swaps
// it into the proxy. Idempotent: safe on every event.
func (ctl *Controller) rebuild() {
	ctl.mu.Lock()
	defer ctl.mu.Unlock()

	routes := make([]proxy.Route, 0, len(ctl.ingresses))
	for _, ing := range ctl.ingresses {
		// Only serve ingresses assigned to us (or legacy ones without a
		// class); foreign controllers keep their traffic.
		if ing.Spec.IngressClassName != nil && *ing.Spec.IngressClassName != ctl.class {
			continue
		}
		ns := ing.Metadata.Namespace
		for ri, rule := range ing.Spec.Rules {
			if rule.HTTP == nil {
				continue
			}
			for pi, p := range rule.HTTP.Paths {
				if p.Backend.Service == nil {
					continue
				}
				if p.PathType == "Exact" {
					continue // prefix routing only in the minimal controller
				}
				svcKey := ns + "/" + p.Backend.Service.Name
				ep := ctl.endpoints[svcKey]
				targets := readyTargets(ep)
				if len(targets) == 0 {
					continue // no live backends yet; next endpoints event retries
				}

				name := fmt.Sprintf("%s-%s-r%d-p%d", ns, ing.Metadata.Name, ri, pi)
				route := proxy.Route{
					Name:       name,
					PathPrefix: p.Path,
					PrimaryURL: "http://" + targets[0],
				}
				if len(targets) > 1 {
					route.BackupURL = "http://" + targets[1]
				}
				routes = append(routes, route)
			}
		}
	}

	ctl.fp.SetRoutes(routes)
	ctl.routeCount = len(routes)
}

// readyTargets flattens ready endpoints into "ip:port" targets. Each
// subset pairs its addresses with its own port (the Endpoints model);
// the first target becomes the route's primary, the second its backup.
func readyTargets(ep Endpoints) []string {
	var out []string
	for _, sub := range ep.Subsets {
		if len(sub.Addresses) == 0 || len(sub.Ports) == 0 {
			continue
		}
		port := sub.Ports[0].Port
		for _, a := range sub.Addresses {
			out = append(out, fmt.Sprintf("%s:%d", a.IP, port))
		}
	}
	return out
}

// Handler exposes the controller's serving surface: the proxy pipeline
// (in-cluster traffic: no tenant auth, no rate limiting by design) plus
// health endpoints.
func (ctl *Controller) Handler() http.Handler {
	r := chi.NewRouter()

	r.Get("/healthz", func(w http.ResponseWriter, req *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	r.Get("/readyz", func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w, `{"routes":%d}`, ctl.RouteCount())
	})

	gateway := middleware.Chain(
		ctl.fp,
		middleware.RequestID,
		middleware.Recovery(nil),
	)
	r.Handle("/*", gateway)
	return r
}
