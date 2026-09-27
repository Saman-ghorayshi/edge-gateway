package server

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	"github.com/Saman-ghorayshi/edge-gateway/internal/config"
	"github.com/Saman-ghorayshi/edge-gateway/internal/proxy"
	"github.com/Saman-ghorayshi/edge-gateway/internal/store"
)

// testConfig returns a wired-together config for integration tests.
func testConfig(listen string) *config.Config {
	return &config.Config{
		ListenAddr:            listen,
		RedisAddr:             "will-be-replaced",
		DemoAPIKey:            "gw_test_key",
		UpstreamPrimary:       "http://primary.invalid",
		UpstreamBackup:        "http://backup.invalid",
		RequestTimeout:        5 * time.Second,
		BodyRetryLimit:        1 << 20,
		HealthPath:            "/healthz",
		HealthInterval:        50 * time.Millisecond,
		HealthTimeout:         200 * time.Millisecond,
		HealthFails:           2,
		HealthPasses:          1,
		RateFailOpen:          true,
		ConfigRefresh:         time.Minute,
		MetricsBuffer:         1024,
		MetricsWorkers:        1,
		LogLevel:              "error",
		ShutdownTimeout:       2 * time.Second,
		DialTimeout:           time.Second,
		KeepAlive:             5 * time.Second,
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       30 * time.Second,
		TLSHandshakeTimeout:   2 * time.Second,
		ResponseHeaderTimeout: 5 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
}

func silentLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(&discard{}, &slog.HandlerOptions{Level: slog.LevelError}))
}

type discard struct{}

func (*discard) Write(p []byte) (int, error) { return len(p), nil }

// newTestServer boots a full Server against miniredis and httptest
// upstreams, returning the handler and cleanup.
func newTestServer(t *testing.T, primary, backup string, tenant store.Tenant) (*Server, http.Handler) {
	t.Helper()

	mr := miniredis.RunT(t)
	cfg := testConfig("127.0.0.1:0")
	cfg.RedisAddr = mr.Addr()
	cfg.UpstreamPrimary = primary
	cfg.UpstreamBackup = backup

	srv, err := New(cfg, silentLogger())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() {
		srv.checker.Stop()
		srv.sink.Stop()
		srv.fp.Stop()
		_ = srv.redis.Close()
	})

	// Replace the demo registry with one holding the test tenant and a
	// default route through the given upstreams.
	reg, err := store.NewRegistry(context.Background(), store.NewStaticSource(
		[]store.Tenant{tenant},
		[]store.Route{{
			Name: "default", PathPrefix: "/",
			PrimaryURL: primary, BackupURL: backup,
			Enabled: true,
		}},
	), time.Minute, nil)
	if err != nil {
		t.Fatalf("registry: %v", err)
	}
	srv.registry = reg
	srv.fp.SetRoutes(reg.Snapshot().Routes)

	return srv, srv.Handler()
}

func upstreamEcho(name string) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Upstream-Name", name)
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "hello from "+name)
	}))
}

func getWithKey(url, key string) *http.Response {
	req, _ := http.NewRequest(http.MethodGet, url, nil)
	req.Header.Set("X-API-Key", key)
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return nil
	}
	return resp
}

func TestHealthAndMetricsEndpoints(t *testing.T) {
	up := upstreamEcho("primary")
	defer up.Close()

	srv, h := newTestServer(t, up.URL, up.URL, store.Tenant{
		ID: "t1", APIKeyHash: store.HashAPIKey("gw_test_key"),
		RatePerSec: 100, Burst: 100, Enabled: true,
	})
	_ = srv

	res := httptest.NewRecorder()
	h.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if res.Code != http.StatusOK || res.Body.String() != "ok" {
		t.Fatalf("healthz: %d %q", res.Code, res.Body.String())
	}

	res = httptest.NewRecorder()
	h.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if res.Code != http.StatusOK {
		t.Fatalf("metrics: %d", res.Code)
	}
	if !strings.Contains(res.Body.String(), "edge_gateway_requests_total") {
		t.Error("metrics output missing request counter")
	}
}

func TestEndToEndRequestWithAuth(t *testing.T) {
	primary := upstreamEcho("primary")
	defer primary.Close()
	backup := upstreamEcho("backup")
	defer backup.Close()

	srv, h := newTestServer(t, primary.URL, backup.URL, store.Tenant{
		ID: "t1", APIKeyHash: store.HashAPIKey("gw_test_key"),
		RatePerSec: 100, Burst: 100, Enabled: true,
	})
	srv.checker.Start()
	defer srv.checker.Stop()

	// Unauthenticated request must be rejected with a 401 problem.
	res := httptest.NewRecorder()
	h.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/api/x", nil))
	if res.Code != http.StatusUnauthorized {
		t.Fatalf("no key: status = %d, want 401", res.Code)
	}
	if ct := res.Header().Get("Content-Type"); ct != "application/problem+json" {
		t.Errorf("content-type = %q", ct)
	}

	// Authenticated request flows through the whole pipeline.
	req := httptest.NewRequest(http.MethodGet, "/api/x", nil)
	req.Header.Set("X-API-Key", "gw_test_key")
	out := httptest.NewRecorder()
	h.ServeHTTP(out, req)

	if out.Code != http.StatusOK {
		t.Fatalf("with key: status = %d, body %s", out.Code, out.Body.String())
	}
	if out.Header().Get("X-Upstream-Name") != "primary" {
		t.Errorf("upstream header = %q", out.Header().Get("X-Upstream-Name"))
	}
	if out.Header().Get("X-Request-ID") == "" {
		t.Error("X-Request-ID must be echoed on gateway responses")
	}
	if out.Header().Get("X-RateLimit-Limit") != "100" {
		t.Errorf("X-RateLimit-Limit = %q", out.Header().Get("X-RateLimit-Limit"))
	}
}

func TestEndToEndRateLimited(t *testing.T) {
	up := upstreamEcho("primary")
	defer up.Close()

	// Burst of 1: the first request passes, the second is throttled.
	srv, h := newTestServer(t, up.URL, up.URL, store.Tenant{
		ID: "t1", APIKeyHash: store.HashAPIKey("gw_test_key"),
		RatePerSec: 0.001, Burst: 1, Enabled: true,
	})
	srv.checker.Start()
	defer srv.checker.Stop()

	do := func() int {
		req := httptest.NewRequest(http.MethodGet, "/x", nil)
		req.Header.Set("X-API-Key", "gw_test_key")
		out := httptest.NewRecorder()
		h.ServeHTTP(out, req)
		return out.Code
	}

	if code := do(); code != http.StatusOK {
		t.Fatalf("first request = %d, want 200", code)
	}
	code := do()
	if code != http.StatusTooManyRequests {
		t.Fatalf("second request = %d, want 429", code)
	}
}

func TestEndToEndFailoverOnDeadPrimary(t *testing.T) {
	backup := upstreamEcho("backup")
	defer backup.Close()

	// Fabricate a refused connection for the primary.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	deadPrimary := "http://" + l.Addr().String()
	_ = l.Close()

	srv, h := newTestServer(t, deadPrimary, backup.URL, store.Tenant{
		ID: "t1", APIKeyHash: store.HashAPIKey("gw_test_key"),
		RatePerSec: 100, Burst: 100, Enabled: true,
	})
	srv.checker.Start()
	defer srv.checker.Stop()

	req := httptest.NewRequest(http.MethodGet, "/x", nil)
	req.Header.Set("X-API-Key", "gw_test_key")
	out := httptest.NewRecorder()
	h.ServeHTTP(out, req)

	if out.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 via backup", out.Code)
	}
	if out.Header().Get("X-Upstream-Name") != "backup" {
		t.Fatalf("served by %q, want backup", out.Header().Get("X-Upstream-Name"))
	}
}

func TestEndToEndUpstreamTimeout504(t *testing.T) {
	release := make(chan struct{})
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
	}))
	defer slow.Close()
	defer close(release)

	cfg := testConfig("127.0.0.1:0")
	cfg.RedisAddr = miniredis.RunT(t).Addr()
	cfg.UpstreamPrimary = slow.URL
	cfg.UpstreamBackup = slow.URL
	cfg.RequestTimeout = 80 * time.Millisecond

	srv, err := New(cfg, silentLogger())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() {
		srv.checker.Stop()
		srv.sink.Stop()
		srv.fp.Stop()
		_ = srv.redis.Close()
	}()
	srv.checker.Start()

	reg, err := store.NewRegistry(context.Background(), store.NewStaticSource(
		[]store.Tenant{{ID: "t1", APIKeyHash: store.HashAPIKey("gw_test_key"), RatePerSec: 100, Burst: 100, Enabled: true}},
		[]store.Route{{Name: "default", PathPrefix: "/", PrimaryURL: slow.URL, Timeout: 80 * time.Millisecond, Enabled: true}},
	), time.Minute, nil)
	if err != nil {
		t.Fatalf("registry: %v", err)
	}
	srv.registry = reg
	srv.fp.SetRoutes(reg.Snapshot().Routes)

	req := httptest.NewRequest(http.MethodGet, "/x", nil)
	req.Header.Set("X-API-Key", "gw_test_key")
	out := httptest.NewRecorder()
	srv.Handler().ServeHTTP(out, req)

	if out.Code != http.StatusGatewayTimeout {
		t.Fatalf("status = %d, want 504; body %s", out.Code, out.Body.String())
	}

	var problem map[string]any
	if err := json.Unmarshal(out.Body.Bytes(), &problem); err != nil {
		t.Fatalf("body not JSON: %v", err)
	}
	if problem["title"] != "Gateway Timeout" {
		t.Errorf("title = %v", problem["title"])
	}
}


// TestApplySnapshotSwapsRoutesAndChecker verifies the live-config path:
// applying a snapshot reprograms the proxy and rebuilds the health
// checker only when the target set actually changed.
func TestApplySnapshotSwapsRoutesAndChecker(t *testing.T) {
	up1 := upstreamEcho("primary")
	defer up1.Close()
	up2 := upstreamEcho("secondary")
	defer up2.Close()

	srv, _ := newTestServer(t, up1.URL, up1.URL, store.Tenant{
		ID: "t1", APIKeyHash: store.HashAPIKey("gw_test_key"),
		RatePerSec: 100, Burst: 100, Enabled: true,
	})
	srv.checker.Start()
	defer srv.healthChecker().Stop()

	req := func() string {
		r := httptest.NewRequest(http.MethodGet, "/api/x", nil)
		r.Header.Set("X-API-Key", "gw_test_key")
		out := httptest.NewRecorder()
		srv.Handler().ServeHTTP(out, r)
		return out.Header().Get("X-Upstream-Name")
	}

	if got := req(); got != "primary" {
		t.Fatalf("before refresh served by %q", got)
	}

	// Same target set (primary AND backup, like the demo config): the
	// apply must be a no-op for the checker.
	before := srv.healthChecker()
	srv.applySnapshot(&store.Snapshot{
		TenantsByKeyHash:     map[string]*store.Tenant{},
		TenantsByFingerprint: map[string]*store.Tenant{},
		Routes: []proxy.Route{{
			Name: "default", PathPrefix: "/",
			PrimaryURL: up1.URL, BackupURL: up1.URL,
		}},
	})
	if srv.healthChecker() != before {
		t.Error("unchanged targets must not rebuild the checker")
	}

	// New upstream: proxy reprogrammed AND checker rebuilt.
	srv.applySnapshot(&store.Snapshot{
		TenantsByKeyHash:     map[string]*store.Tenant{},
		TenantsByFingerprint: map[string]*store.Tenant{},
		Routes:               []proxy.Route{{Name: "default", PathPrefix: "/", PrimaryURL: up2.URL}},
	})
	if srv.healthChecker() == before {
		t.Error("changed targets must rebuild the checker")
	}
	if got := req(); got != "secondary" {
		t.Fatalf("after refresh served by %q, want secondary", got)
	}

	// The access log attribution header must carry the route name.
	r := httptest.NewRequest(http.MethodGet, "/api/x", nil)
	r.Header.Set("X-API-Key", "gw_test_key")
	out := httptest.NewRecorder()
	srv.Handler().ServeHTTP(out, r)
	if out.Header().Get("X-GW-Route") != "default" {
		t.Errorf("X-GW-Route = %q, want default", out.Header().Get("X-GW-Route"))
	}
}
