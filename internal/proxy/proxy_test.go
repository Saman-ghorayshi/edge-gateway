package proxy

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// stubHealth is a deterministic HealthSink for unit tests.
type stubHealth struct {
	mu      sync.Mutex
	alive   map[string]bool
	reports []report
}

type report struct {
	name string
	ok   bool
}

func newStubHealth(alive map[string]bool) *stubHealth {
	return &stubHealth{alive: alive}
}

func (h *stubHealth) Alive(name string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.alive[name]
}

func (h *stubHealth) ReportResult(name string, ok bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.reports = append(h.reports, report{name, ok})
}

func (h *stubHealth) hasReport(name string, ok bool) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, r := range h.reports {
		if r.name == name && r.ok == ok {
			return true
		}
	}
	return false
}

type stubObserver struct {
	mu        sync.Mutex
	failovers int
	timeouts  int
	errors    int
}

func (o *stubObserver) ObserveFailover(string)        { o.mu.Lock(); o.failovers++; o.mu.Unlock() }
func (o *stubObserver) ObserveUpstreamTimeout(string) { o.mu.Lock(); o.timeouts++; o.mu.Unlock() }
func (o *stubObserver) ObserveUpstreamError(string)   { o.mu.Lock(); o.errors++; o.mu.Unlock() }
func (o *stubObserver) ObserveDuration(string, float64) {}

// failoverCount reads the counter under the lock for race-free asserts.
func (o *stubObserver) failoverCount() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.failovers
}

func mustProxy(t *testing.T, cfg Config, hs *stubHealth) (*FailoverProxy, *stubObserver) {
	t.Helper()
	obs := &stubObserver{}
	fp, err := New(cfg, hs, obs, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(fp.Stop)
	return fp, obs
}

// deadAddr returns a guaranteed-closed TCP address for dial failures.
func deadAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	return "http://" + addr
}

func TestFailoverToBackupOnConnectionRefused(t *testing.T) {
	backup := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Upstream-Name", "backup")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("from-backup"))
	}))
	defer backup.Close()

	hs := newStubHealth(map[string]bool{"orders-primary": true, "orders-backup": true})
	fp, obs := mustProxy(t, Defaults(), hs)
	fp.SetRoutes([]Route{{
		Name:       "orders",
		PathPrefix: "/orders",
		PrimaryURL: deadAddr(t),
		BackupURL:  backup.URL,
	}})

	res := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/orders/123", nil)
	req.Header.Set("X-Request-ID", "corr-42")
	fp.ServeHTTP(res, req)

	if res.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body: %s", res.Code, res.Body.String())
	}
	if res.Header().Get("X-Upstream-Name") != "backup" {
		t.Fatalf("expected backup to serve, got header %q", res.Header().Get("X-Upstream-Name"))
	}
	if res.Body.String() != "from-backup" {
		t.Fatalf("body = %q", res.Body.String())
	}
	if obs.failovers != 1 {
		t.Errorf("failover counter = %d, want 1", obs.failovers)
	}
	if !hs.hasReport("orders-primary", false) {
		t.Error("primary should have received a passive failure report")
	}
	if !hs.hasReport("orders-backup", true) {
		t.Error("backup should have received a passive success report")
	}
}

func TestPrimaryPreferredWhileHealthy(t *testing.T) {
	var hits sync.Map
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		if v, ok := hits.LoadOrStore(path, 1); ok {
			hits.Store(path, v.(int)+1)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	hs := newStubHealth(map[string]bool{"r-primary": true, "r-backup": true})
	fp, _ := mustProxy(t, Defaults(), hs)
	fp.SetRoutes([]Route{{
		Name: "r", PathPrefix: "/",
		PrimaryURL: srv.URL, BackupURL: srv.URL,
	}})

	res := httptest.NewRecorder()
	fp.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/anything", nil))
	if res.Code != http.StatusOK {
		t.Fatalf("status = %d", res.Code)
	}
	if n, _ := hits.Load("/anything"); n != 1 {
		t.Fatalf("primary hit count = %v, want 1 (no failover expected)", n)
	}
}

func TestTimeoutReturns504Problem(t *testing.T) {
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
		}
	}))
	defer slow.Close()

	cfg := Defaults()
	cfg.RequestTimeout = 100 * time.Millisecond
	hs := newStubHealth(map[string]bool{"slow-primary": true})
	fp, obs := mustProxy(t, cfg, hs)
	fp.SetRoutes([]Route{{Name: "slow", PathPrefix: "/slow", PrimaryURL: slow.URL}})

	res := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/slow/x", nil)
	start := time.Now()
	fp.ServeHTTP(res, req)
	elapsed := time.Since(start)

	if res.Code != http.StatusGatewayTimeout {
		t.Fatalf("status = %d, want 504; body %s", res.Code, res.Body.String())
	}
	if ct := res.Header().Get("Content-Type"); ct != "application/problem+json" {
		t.Errorf("content-type = %q, want application/problem+json", ct)
	}
	if !strings.Contains(res.Body.String(), `"status":504`) {
		t.Errorf("body missing status field: %s", res.Body.String())
	}
	if elapsed > time.Second {
		t.Errorf("timeout took %v; should honor the 100ms deadline", elapsed)
	}
	if obs.timeouts != 1 {
		t.Errorf("timeout counter = %d, want 1", obs.timeouts)
	}
	if !hs.hasReport("slow-primary", false) {
		t.Error("timeout must feed a passive failure into the health checker")
	}
}

func TestRouteTimeoutOverridesGlobal(t *testing.T) {
	release := make(chan struct{})
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
	}))
	defer slow.Close()
	defer close(release) // unblock the handler before server teardown

	cfg := Defaults()
	cfg.RequestTimeout = 5 * time.Second
	hs := newStubHealth(map[string]bool{"r-primary": true})
	fp, _ := mustProxy(t, cfg, hs)
	fp.SetRoutes([]Route{{
		Name: "r", PathPrefix: "/r", PrimaryURL: slow.URL,
		Timeout: 80 * time.Millisecond, // route-level override wins
	}})

	res := httptest.NewRecorder()
	start := time.Now()
	fp.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/r/x", nil))
	elapsed := time.Since(start)

	if res.Code != http.StatusGatewayTimeout {
		t.Fatalf("status = %d, want 504", res.Code)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("route timeout ignored: took %v", elapsed)
	}
}

func TestSmallBodyRetriedOnFailover(t *testing.T) {
	var mu sync.Mutex
	var backupBodies []string
	backup := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		backupBodies = append(backupBodies, string(b))
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer backup.Close()

	hs := newStubHealth(map[string]bool{"p-primary": true, "p-backup": true})
	fp, _ := mustProxy(t, Defaults(), hs)
	fp.SetRoutes([]Route{{
		Name: "p", PathPrefix: "/p",
		PrimaryURL: deadAddr(t), BackupURL: backup.URL,
	}})

	body := strings.Repeat("x", 4096)
	res := httptest.NewRecorder()
	fp.ServeHTTP(res, httptest.NewRequest(http.MethodPost, "/p/upload", strings.NewReader(body)))

	if res.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body: %s", res.Code, res.Body.String())
	}
	if len(backupBodies) != 1 || backupBodies[0] != body {
		t.Fatalf("backup received %d bodies (first %q); body must survive the rewind",
			len(backupBodies), backupBodies)
	}
}

func TestOversizeBodyAttemptsOnceAndFailsClosed(t *testing.T) {
	backup := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer backup.Close()

	cfg := Defaults()
	cfg.BodyRetryLimit = 1024
	hs := newStubHealth(map[string]bool{"big-primary": true, "big-backup": true})
	fp, _ := mustProxy(t, cfg, hs)
	fp.SetRoutes([]Route{{
		Name: "big", PathPrefix: "/big",
		PrimaryURL: deadAddr(t), BackupURL: backup.URL,
	}})

	// 4 KiB body against a 1 KiB retry limit: streams through, no retry.
	big := strings.Repeat("y", 4096)
	res := httptest.NewRecorder()
	fp.ServeHTTP(res, httptest.NewRequest(http.MethodPost, "/big/data", strings.NewReader(big)))

	if res.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502 (oversize bodies must not be retried)", res.Code)
	}
	if !strings.Contains(res.Body.String(), `"status":502`) {
		t.Errorf("body missing 502 problem fields: %s", res.Body.String())
	}
}

func TestOversizeBodyStreamsFullyToHealthyUpstream(t *testing.T) {
	var got int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n, _ := io.Copy(io.Discard, r.Body)
		got = int(n)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	cfg := Defaults()
	cfg.BodyRetryLimit = 1024
	hs := newStubHealth(map[string]bool{"s-primary": true})
	fp, _ := mustProxy(t, cfg, hs)
	fp.SetRoutes([]Route{{Name: "s", PathPrefix: "/s", PrimaryURL: srv.URL}})

	big := strings.Repeat("z", 64_000)
	res := httptest.NewRecorder()
	fp.ServeHTTP(res, httptest.NewRequest(http.MethodPost, "/s/data", strings.NewReader(big)))

	if res.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body %s", res.Code, res.Body.String())
	}
	if got != len(big) {
		t.Fatalf("upstream received %d bytes, want %d; streaming must preserve the full body", got, len(big))
	}
}

func TestAllTargetsDownStillAttempts(t *testing.T) {
	// Health state may be stale; availability wins over strictness.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	hs := newStubHealth(map[string]bool{"z-primary": false}) // marked down
	fp, _ := mustProxy(t, Defaults(), hs)
	fp.SetRoutes([]Route{{Name: "z", PathPrefix: "/z", PrimaryURL: srv.URL}})

	res := httptest.NewRecorder()
	fp.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/z", nil))

	if res.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; unhealthy-marked targets must still be attempted", res.Code)
	}
}

func TestNoRouteMatches404(t *testing.T) {
	hs := newStubHealth(map[string]bool{})
	fp, _ := mustProxy(t, Defaults(), hs)
	fp.SetRoutes([]Route{{Name: "x", PathPrefix: "/x", PrimaryURL: "http://127.0.0.1:1"}})

	res := httptest.NewRecorder()
	fp.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/unknown/path", nil))

	if res.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", res.Code)
	}
	if ct := res.Header().Get("Content-Type"); ct != "application/problem+json" {
		t.Errorf("content-type = %q", ct)
	}
}

func TestStripPrefix(t *testing.T) {
	var seenPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenPath = r.URL.Path
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	hs := newStubHealth(map[string]bool{"api-primary": true})
	fp, _ := mustProxy(t, Defaults(), hs)
	fp.SetRoutes([]Route{{
		Name: "api", PathPrefix: "/api", PrimaryURL: srv.URL,
		StripPrefix: true,
	}})

	res := httptest.NewRecorder()
	fp.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/api/users/7?full=1", nil))

	if res.Code != http.StatusOK {
		t.Fatalf("status = %d", res.Code)
	}
	if seenPath != "/users/7" {
		t.Fatalf("upstream saw path %q, want /users/7", seenPath)
	}
}

func TestPrefixBoundaryRespected(t *testing.T) {
	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	hs := newStubHealth(map[string]bool{"api-primary": true})
	fp, _ := mustProxy(t, Defaults(), hs)
	fp.SetRoutes([]Route{{Name: "api", PathPrefix: "/api", PrimaryURL: srv.URL}})

	res := httptest.NewRecorder()
	fp.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/apiv2/other", nil))
	if res.Code != http.StatusNotFound {
		t.Fatalf("/apiv2 matched /api route: status = %d, want 404", res.Code)
	}
}

func TestLongestPrefixWins(t *testing.T) {
	var mu sync.Mutex
	servedBy := ""
	specific := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		servedBy = "specific"
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer specific.Close()
	general := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		servedBy = "general"
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer general.Close()

	hs := newStubHealth(map[string]bool{"a-primary": true, "b-primary": true})
	fp, _ := mustProxy(t, Defaults(), hs)
	fp.SetRoutes([]Route{
		{Name: "a", PathPrefix: "/api/v1", PrimaryURL: specific.URL},
		{Name: "b", PathPrefix: "/api", PrimaryURL: general.URL},
	})

	res := httptest.NewRecorder()
	fp.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/api/v1/things", nil))
	if res.Code != http.StatusOK {
		t.Fatalf("status = %d", res.Code)
	}
	mu.Lock()
	defer mu.Unlock()
	if servedBy != "specific" {
		t.Fatalf("served by %q, want the longest-prefix route", servedBy)
	}
}

func TestStreamingResponsePassesThrough(t *testing.T) {
	const chunks = 8
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fl, _ := w.(http.Flusher)
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusOK)
		for i := 0; i < chunks; i++ {
			fmt.Fprintf(w, "chunk-%d\n", i)
			if fl != nil {
				fl.Flush()
			}
		}
	}))
	defer srv.Close()

	hs := newStubHealth(map[string]bool{"stream-primary": true})
	fp, _ := mustProxy(t, Defaults(), hs)
	fp.SetRoutes([]Route{{Name: "stream", PathPrefix: "/stream", PrimaryURL: srv.URL}})

	// Serve through a real HTTP server so the client sees the wire format.
	gw := httptest.NewServer(fp)
	defer gw.Close()

	resp, err := http.Get(gw.URL + "/stream/data")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	if resp.ContentLength != -1 {
		t.Errorf("ContentLength = %d, want -1 (chunked streaming)", resp.ContentLength)
	}

	scanner := bufio.NewScanner(resp.Body)
	lines := 0
	for scanner.Scan() {
		want := fmt.Sprintf("chunk-%d", lines)
		if scanner.Text() != want {
			t.Fatalf("line %d = %q, want %q", lines, scanner.Text(), want)
		}
		lines++
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if lines != chunks {
		t.Fatalf("received %d/%d chunks", lines, chunks)
	}
}

func TestXForwardedForSet(t *testing.T) {
	var xff string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		xff = r.Header.Get("X-Forwarded-For")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	hs := newStubHealth(map[string]bool{"f-primary": true})
	fp, _ := mustProxy(t, Defaults(), hs)
	fp.SetRoutes([]Route{{Name: "f", PathPrefix: "/f", PrimaryURL: srv.URL}})

	res := httptest.NewRecorder()
	fp.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/f/x", nil))
	if res.Code != http.StatusOK {
		t.Fatalf("status = %d", res.Code)
	}
	if xff == "" {
		t.Error("X-Forwarded-For must be set on the upstream request")
	}
}

func TestSetRoutesOrderingAndMatch(t *testing.T) {
	hs := newStubHealth(map[string]bool{})
	fp, _ := mustProxy(t, Defaults(), hs)
	fp.SetRoutes([]Route{
		{Name: "root", PathPrefix: "", PrimaryURL: "http://a"},
		{Name: "deep", PathPrefix: "/a/b/c", PrimaryURL: "http://c"},
		{Name: "mid", PathPrefix: "/a/b", PrimaryURL: "http://b"},
		{Name: "shallow", PathPrefix: "/a", PrimaryURL: "http://a2"},
	})

	routes := fp.Routes()
	if len(routes) != 4 {
		t.Fatalf("routes = %d, want 4", len(routes))
	}
	if routes[0].PathPrefix != "/a/b/c" || routes[3].PathPrefix != "/" {
		t.Fatalf("table not sorted by prefix length: %v",
			[]string{routes[0].PathPrefix, routes[1].PathPrefix, routes[2].PathPrefix, routes[3].PathPrefix})
	}

	rt, ok := fp.Resolve("/a/b/x")
	if !ok || rt.Name != "mid" {
		t.Fatalf("resolved %+v ok=%v, want mid", rt, ok)
	}
	rt, ok = fp.Resolve("/anything")
	if !ok || rt.Name != "root" {
		t.Fatalf("empty prefix must catch all: %+v ok=%v", rt, ok)
	}
}

func TestClassify(t *testing.T) {
	cases := []struct {
		err  error
		want failureClass
	}{
		{context.Canceled, failClientAbort},
		{fmt.Errorf("wrapped: %w", context.Canceled), failClientAbort},
		{context.DeadlineExceeded, failTimeout},
		{fmt.Errorf("wrap: %w", context.DeadlineExceeded), failTimeout},
		{&net.OpError{Op: "dial", Err: errors.New("refused")}, failTransport},
		{errors.New("boom"), failTransport},
	}
	for i, tc := range cases {
		if got := classify(tc.err); got != tc.want {
			t.Errorf("case %d: classify(%v) = %d, want %d", i, tc.err, got, tc.want)
		}
	}
}

func TestNewValidation(t *testing.T) {
	if _, err := New(Defaults(), nil, nil, nil); err == nil {
		t.Fatal("nil health sink must be rejected")
	}
	// Nil observer must be accepted (no-op).
	if _, err := New(Defaults(), newStubHealth(nil), nil, nil); err != nil {
		t.Fatalf("nil observer should default to no-op: %v", err)
	}
}
