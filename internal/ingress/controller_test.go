package ingress

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Saman-ghorayshi/edge-gateway/internal/proxy"
)

// fakeKube is a minimal Kubernetes API server: list + watch for
// ingresses and endpoints, backed by in-memory state that tests mutate.
type fakeKube struct {
	mu        sync.Mutex
	ingresses []Ingress
	endpoints []Endpoints
	version   int64 // bumped on every state change; watchers poll it
}

func newFakeKube() *fakeKube { return &fakeKube{} }

func (fk *fakeKube) notify() {
	fk.mu.Lock()
	fk.version++
	fk.mu.Unlock()
}

func (fk *fakeKube) currentVersion() int64 {
	fk.mu.Lock()
	defer fk.mu.Unlock()
	return fk.version
}

func (fk *fakeKube) handler() http.Handler {
	mux := http.NewServeMux()

	list := func(get func() any) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			_ = json.NewEncoder(w).Encode(get())
		}
	}
	watch := func(get func() any) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("watch") != "true" {
				http.Error(w, "use watch=true", http.StatusBadRequest)
				return
			}
			fl, _ := w.(http.Flusher)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			fl.Flush()

			// The fake streams an event whenever the version moves. A
			// 20ms poll is race-free and faithful enough for a fake:
			// real watch semantics only require eventual delivery.
			seen := fk.currentVersion()
			for {
				select {
				case <-r.Context().Done():
					return
				case <-time.After(20 * time.Millisecond):
				}
				v := fk.currentVersion()
				if v == seen {
					continue
				}
				seen = v
				raw, _ := json.Marshal(get())
				_ = json.NewEncoder(w).Encode(WatchEvent{Type: "MODIFIED", Object: raw})
				fl.Flush()
			}
		}
	}

	ingGet := func() any {
		fk.mu.Lock()
		defer fk.mu.Unlock()
		return IngressList{Items: fk.ingresses}
	}
	epGet := func() any {
		fk.mu.Lock()
		defer fk.mu.Unlock()
		return EndpointsList{Items: fk.endpoints}
	}
	ingObj := func() any {
		fk.mu.Lock()
		defer fk.mu.Unlock()
		if len(fk.ingresses) > 0 {
			return fk.ingresses[0]
		}
		return Ingress{}
	}
	epObj := func() any {
		fk.mu.Lock()
		defer fk.mu.Unlock()
		if len(fk.endpoints) > 0 {
			return fk.endpoints[0]
		}
		return Endpoints{}
	}

	mux.HandleFunc("/apis/networking.k8s.io/v1/ingresses", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("watch") == "true" {
			watch(ingObj).ServeHTTP(w, r)
			return
		}
		list(ingGet).ServeHTTP(w, r)
	})
	mux.HandleFunc("/api/v1/endpoints", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("watch") == "true" {
			watch(epObj).ServeHTTP(w, r)
			return
		}
		list(epGet).ServeHTTP(w, r)
	})

	return mux
}

func (fk *fakeKube) addIngress(name, namespace, path, svc string, port int) {
	fk.mu.Lock()
	defer fk.mu.Unlock()
	fk.ingresses = append(fk.ingresses, mkIngress(name, namespace,
		IngressPath{Path: path, PathType: "Prefix", Backend: mkBackend(svc, port)}))
	fk.version++
}

func (fk *fakeKube) setEndpoints(name, namespace string, ips []string, port int) {
	sub := EndpointSubset{Ports: []EndpointPort{{Port: port}}}
	for _, ip := range ips {
		sub.Addresses = append(sub.Addresses, EndpointAddress{IP: ip})
	}
	fk.mu.Lock()
	defer fk.mu.Unlock()
	fk.setSubsetsLocked(name, namespace, []EndpointSubset{sub})
}

// setSubsets installs one Endpoints object built from whole subsets:
// each subset pairs its addresses with its own port, mirroring the API.
func (fk *fakeKube) setSubsets(name, namespace string, subsets []EndpointSubset) {
	fk.mu.Lock()
	defer fk.mu.Unlock()
	fk.setSubsetsLocked(name, namespace, subsets)
}

// setSubsetsLocked is the mutation core; callers hold fk.mu (notify
// locks internally, so it is called outside the lock below).
func (fk *fakeKube) setSubsetsLocked(name, namespace string, subsets []EndpointSubset) {
	for i := range fk.endpoints {
		if fk.endpoints[i].Metadata.Name == name && fk.endpoints[i].Metadata.Namespace == namespace {
			fk.endpoints[i].Subsets = subsets
			fk.version++
			return
		}
	}
	fk.endpoints = append(fk.endpoints, Endpoints{
		Metadata: ObjectMeta{Name: name, Namespace: namespace},
		Subsets:  subsets,
	})
	fk.version++
}

// subset builds one EndpointSubset with one port.
func subset(ip string, port int) EndpointSubset {
	return EndpointSubset{
		Addresses: []EndpointAddress{{IP: ip}},
		Ports:     []EndpointPort{{Port: port}},
	}
}

func silent() *slog.Logger {
	return slog.New(slog.NewTextHandler(discard{}, &slog.HandlerOptions{Level: slog.LevelError}))
}

type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }

func TestIngressControllerBuildsRoutesAndProxies(t *testing.T) {
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Upstream-Name", "primary")
		_, _ = w.Write([]byte("ok"))
	}))
	defer primary.Close()
	backup := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Upstream-Name", "backup")
		_, _ = w.Write([]byte("ok"))
	}))
	defer backup.Close()

	fk := newFakeKube()
	api := httptest.NewServer(fk.handler())
	defer api.Close()

	client, err := NewClient(api.URL, "test-token", nil, silent())
	if err != nil {
		t.Fatalf("client: %v", err)
	}

	fp, err := proxy.New(proxy.Defaults(), staticHealth{}, nil, silent())
	if err != nil {
		t.Fatalf("proxy: %v", err)
	}
	ctl, err := New(client, fp, silent())
	if err != nil {
		t.Fatalf("controller: %v", err)
	}

	// Seed the cluster state, then start the controller: the initial
	// sync must turn one ingress + endpoints into one failover route.
	fk.addIngress("orders", "default", "/orders", "orders-svc", portOf(primary.URL))
	// Two subsets = two distinct pod ports: primary serves on its port,
	// the backup pod on its own.
	fk.setSubsets("orders-svc", "default", []EndpointSubset{
		subset("127.0.0.1", portOf(primary.URL)),
		subset("127.0.0.1", portOf(backup.URL)),
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = ctl.Run(ctx) }()

	waitFor(t, 3*time.Second, func() bool { return ctl.RouteCount() == 1 },
		"controller never programmed the route")

	routes := ctl.Routes()
	if routes[0].PrimaryURL != primary.URL {
		t.Errorf("primary = %q, want %q (first endpoint address)", routes[0].PrimaryURL, primary.URL)
	}
	if routes[0].BackupURL != backup.URL {
		t.Errorf("backup = %q, want %q (second endpoint address)", routes[0].BackupURL, backup.URL)
	}

	// Traffic through the controller handler reaches the primary.
	res := httptest.NewRecorder()
	ctl.Handler().ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/orders/123", nil))
	if res.Code != http.StatusOK {
		t.Fatalf("status = %d, body %s", res.Code, res.Body.String())
	}
	if res.Header().Get("X-Upstream-Name") != "primary" {
		t.Fatalf("served by %q", res.Header().Get("X-Upstream-Name"))
	}

	// Endpoint change (pod rescheduled onto a different port) must
	// reprogram the proxy: point both targets at the backup server.
	fk.setSubsets("orders-svc", "default", []EndpointSubset{
		subset("127.0.0.1", portOf(backup.URL)),
		subset("127.0.0.1", portOf(backup.URL)),
	})

	waitFor(t, 3*time.Second, func() bool {
		rs := ctl.Routes()
		return len(rs) == 1 && rs[0].PrimaryURL == backup.URL
	}, "endpoint update never reprogrammed the proxy")

	// The same request is now served by the new target set.
	res2 := httptest.NewRecorder()
	ctl.Handler().ServeHTTP(res2, httptest.NewRequest(http.MethodGet, "/orders/123", nil))
	if res2.Header().Get("X-Upstream-Name") != "backup" {
		t.Fatalf("after reschedule served by %q, want backup", res2.Header().Get("X-Upstream-Name"))
	}
}

// mkIngress builds a single-rule ingress from path specs.
func mkIngress(name, namespace string, paths ...IngressPath) Ingress {
	return Ingress{
		Metadata: ObjectMeta{Name: name, Namespace: namespace},
		Spec:     IngressSpec{Rules: []IngressRule{{HTTP: &IngressHTTP{Paths: paths}}}},
	}
}

func mkBackend(svc string, port int) IngressBackend {
	return IngressBackend{Service: &IngressServiceBackend{
		Name: svc, Port: ServiceBackendPort{Number: port},
	}}
}

func TestExactPathTypeSkipped(t *testing.T) {
	// The minimal controller routes Prefix only; Exact paths must be
	// ignored rather than mis-routed by prefix semantics.
	fk := newFakeKube()
	fk.ingresses = append(fk.ingresses, mkIngress("mixed", "default",
		IngressPath{Path: "/exact", PathType: "Exact", Backend: mkBackend("svc", 80)},
		IngressPath{Path: "/pre", PathType: "Prefix", Backend: mkBackend("svc", 80)},
	))
	fk.endpoints = append(fk.endpoints, Endpoints{
		Metadata: ObjectMeta{Name: "svc", Namespace: "default"},
		Subsets: []EndpointSubset{{
			Addresses: []EndpointAddress{{IP: "10.0.0.1"}},
			Ports:     []EndpointPort{{Port: 8080}},
		}},
	})

	fp, err := proxy.New(proxy.Defaults(), staticHealth{}, nil, silent())
	if err != nil {
		t.Fatalf("proxy: %v", err)
	}
	ctl, err := New(&Client{}, fp, silent())
	if err != nil {
		t.Fatalf("controller: %v", err)
	}
	ctl.mu.Lock()
	ctl.ingresses["default/mixed"] = fk.ingresses[0]
	ctl.endpoints["default/svc"] = fk.endpoints[0]
	ctl.mu.Unlock()
	ctl.rebuild()

	if ctl.RouteCount() != 1 {
		t.Fatalf("routes = %d, want 1 (Exact skipped)", ctl.RouteCount())
	}
	if got := ctl.Routes()[0].PathPrefix; got != "/pre" {
		t.Fatalf("routed prefix = %q, want /pre", got)
	}
}

func TestDeletedIngressRemovesRoute(t *testing.T) {
	// A DELETED event drops the object from controller state; the next
	// rebuild must remove its routes from the proxy table.
	fk := newFakeKube()
	fk.ingresses = append(fk.ingresses, mkIngress("a", "default",
		IngressPath{Path: "/a", PathType: "Prefix", Backend: mkBackend("svc", 80)}))
	fk.endpoints = append(fk.endpoints, Endpoints{
		Metadata: ObjectMeta{Name: "svc", Namespace: "default"},
		Subsets: []EndpointSubset{{
			Addresses: []EndpointAddress{{IP: "10.0.0.1"}},
			Ports:     []EndpointPort{{Port: 8080}},
		}},
	})

	fp, err := proxy.New(proxy.Defaults(), staticHealth{}, nil, silent())
	if err != nil {
		t.Fatalf("proxy: %v", err)
	}
	ctl, err := New(&Client{}, fp, silent())
	if err != nil {
		t.Fatalf("controller: %v", err)
	}
	ctl.mu.Lock()
	ctl.ingresses["default/a"] = fk.ingresses[0]
	ctl.endpoints["default/svc"] = fk.endpoints[0]
	ctl.mu.Unlock()
	ctl.rebuild()
	if ctl.RouteCount() != 1 {
		t.Fatalf("routes = %d, want 1", ctl.RouteCount())
	}

	// The ingress is deleted in the cluster.
	ctl.mu.Lock()
	delete(ctl.ingresses, "default/a")
	ctl.mu.Unlock()
	ctl.rebuild()

	if ctl.RouteCount() != 0 {
		t.Fatalf("routes after delete = %d, want 0", ctl.RouteCount())
	}
	if len(ctl.Routes()) != 0 {
		t.Fatalf("proxy table not cleared: %+v", ctl.Routes())
	}
}

func TestInClusterConfigFailsGracefullyOutsidePod(t *testing.T) {
	// On Windows dev boxes the service account path does not exist; the
	// constructor must return an error, not panic.
	if _, err := InClusterConfig(silent()); err == nil {
		t.Fatal("in-cluster config must fail outside a pod")
	}
}

// portOf extracts the numeric port from an httptest server URL.
func portOf(url string) int {
	u := strings.TrimPrefix(url, "http://")
	u = strings.TrimPrefix(u, "https://")
	_, portStr, _ := strings.Cut(u, ":")
	var port int
	fmt.Sscanf(portStr, "%d", &port)
	return port
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("condition not met within %v: %s", timeout, msg)
}


func TestForeignIngressClassSkipped(t *testing.T) {
	fk := newFakeKube()
	ours := mkIngress("ours", "default",
		IngressPath{Path: "/ours", PathType: "Prefix", Backend: mkBackend("svc", 80)})
	theirs := mkIngress("theirs", "default",
		IngressPath{Path: "/theirs", PathType: "Prefix", Backend: mkBackend("svc", 80)})
	theirs.Spec.IngressClassName = &[]string{"nginx"}[0]
	fk.ingresses = append(fk.ingresses, ours, theirs)
	fk.endpoints = append(fk.endpoints, Endpoints{
		Metadata: ObjectMeta{Name: "svc", Namespace: "default"},
		Subsets: []EndpointSubset{{
			Addresses: []EndpointAddress{{IP: "10.0.0.1"}},
			Ports:     []EndpointPort{{Port: 8080}},
		}},
	})

	fp, err := proxy.New(proxy.Defaults(), staticHealth{}, nil, silent())
	if err != nil {
		t.Fatalf("proxy: %v", err)
	}
	ctl, err := New(&Client{}, fp, silent())
	if err != nil {
		t.Fatalf("controller: %v", err)
	}
	ctl.SetIngressClass("edge-gateway")
	ctl.mu.Lock()
	ctl.ingresses["default/ours"] = ours
	ctl.ingresses["default/theirs"] = theirs
	ctl.endpoints["default/svc"] = fk.endpoints[0]
	ctl.mu.Unlock()
	ctl.rebuild()

	routes := ctl.Routes()
	if len(routes) != 1 || routes[0].PathPrefix != "/ours" {
		t.Fatalf("routes = %+v, want only the /ours ingress", routes)
	}
}
