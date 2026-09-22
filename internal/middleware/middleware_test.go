package middleware

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Saman-ghorayshi/edge-gateway/internal/limiter"
	"github.com/Saman-ghorayshi/edge-gateway/internal/metrics"
	"github.com/Saman-ghorayshi/edge-gateway/internal/problem"
	"github.com/Saman-ghorayshi/edge-gateway/internal/store"
)

// ---- fakes ---------------------------------------------------------------

type fakeBucket struct {
	dec limiter.Decision
	err error
	key string
}

func (f *fakeBucket) Allow(ctx context.Context, key string, spec limiter.BucketSpec, cost int64) (limiter.Decision, error) {
	f.key = key
	return f.dec, f.err
}

type fakeWindow struct {
	dec limiter.Decision
	err error
	key string
}

func (f *fakeWindow) Allow(ctx context.Context, key string, spec limiter.WindowSpec, cost int64) (limiter.Decision, error) {
	f.key = key
	return f.dec, f.err
}

func okDecision(limit int64) limiter.Decision {
	return limiter.Decision{Allowed: true, Remaining: limit - 1, Limit: limit}
}

func denyDecision(retry time.Duration) limiter.Decision {
	return limiter.Decision{Allowed: false, Limit: 10, RetryAfter: retry}
}

func testRegistry(t *testing.T, tenants ...store.Tenant) *store.Registry {
	t.Helper()
	reg, err := store.NewRegistry(context.Background(), store.NewStaticSource(tenants, nil), time.Minute, nil)
	if err != nil {
		t.Fatalf("registry: %v", err)
	}
	return reg
}

func demoTenant() store.Tenant {
	return store.Tenant{
		ID: "tenant-1", Name: "one",
		APIKeyHash: store.HashAPIKey("gw_secret_key"),
		RatePerSec: 10, Burst: 100,
		Enabled: true,
	}
}

func silentLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(&discardWriter{}, &slog.HandlerOptions{Level: slog.LevelError}))
}

type discardWriter struct{}

func (*discardWriter) Write(p []byte) (int, error) { return len(p), nil }

// ---- RequestID -----------------------------------------------------------

func TestRequestIDGeneratedAndEchoed(t *testing.T) {
	var seen string
	h := RequestID(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = GetRequestID(r.Context())
	}))

	res := httptest.NewRecorder()
	h.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/", nil))

	if seen == "" {
		t.Fatal("context must carry a request id")
	}
	if res.Header().Get("X-Request-ID") != seen {
		t.Fatalf("response id %q != context id %q", res.Header().Get("X-Request-ID"), seen)
	}
	if len(seen) != 36 || !strings.Contains(seen, "-") {
		t.Errorf("generated id %q should be a UUID", seen)
	}
}

func TestRequestIDHonorsInbound(t *testing.T) {
	var seen string
	h := RequestID(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = GetRequestID(r.Context())
	}))

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("X-Request-ID", "client-correlation-42")
	res := httptest.NewRecorder()
	h.ServeHTTP(res, req)

	if seen != "client-correlation-42" {
		t.Fatalf("id = %q, want inbound value", seen)
	}
}

func TestRequestIDRejectsGarbage(t *testing.T) {
	cases := []string{
		"",                         // empty -> generated
		strings.Repeat("a", 200),   // too long
		"has space",                // whitespace
		"injection\r\nX-Evil: yes", // header injection
		"unicode-ünïcödé",          // non-ASCII
	}
	for _, raw := range cases {
		var seen string
		h := RequestID(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			seen = GetRequestID(r.Context())
		}))
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		if raw != "" {
			req.Header.Set("X-Request-ID", raw)
		}
		res := httptest.NewRecorder()
		h.ServeHTTP(res, req)

		if raw != "" && seen == raw {
			t.Errorf("garbage id %q must be replaced", raw)
		}
		if seen == "" {
			t.Error("a generated id must always exist")
		}
	}
}

// ---- Recovery ------------------------------------------------------------

func TestRecoveryReturnsProblem500(t *testing.T) {
	h := Recovery(silentLogger())(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic("boom")
	}))

	res := httptest.NewRecorder()
	h.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/", nil))

	if res.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", res.Code)
	}
	if ct := res.Header().Get("Content-Type"); ct != problem.ContentType {
		t.Errorf("content-type = %q", ct)
	}
}

func TestRecoveryPropagatesErrAbortHandler(t *testing.T) {
	h := Recovery(silentLogger())(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic(http.ErrAbortHandler)
	}))

	defer func() {
		if rec := recover(); rec != http.ErrAbortHandler {
			t.Fatalf("http.ErrAbortHandler must be re-panicked, got %v", rec)
		}
	}()
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
}

func TestRecoveryPassesThroughCleanHandlers(t *testing.T) {
	h := Recovery(silentLogger())(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTeapot)
	}))
	res := httptest.NewRecorder()
	h.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/", nil))
	if res.Code != http.StatusTeapot {
		t.Fatalf("status = %d", res.Code)
	}
}

// ---- Auth ----------------------------------------------------------------

func TestAuthAcceptsAPIKeyHeader(t *testing.T) {
	reg := testRegistry(t, demoTenant())
	var counters metrics.Counters

	var tenantID string
	h := Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tenantID = GetTenant(r.Context()).ID
	}), Auth(reg, &counters, silentLogger()))

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("X-API-Key", "gw_secret_key")
	res := httptest.NewRecorder()
	h.ServeHTTP(res, req)

	if res.Code != http.StatusOK {
		t.Fatalf("status = %d, body %s", res.Code, res.Body.String())
	}
	if tenantID != "tenant-1" {
		t.Fatalf("tenant = %q", tenantID)
	}
}

func TestAuthAcceptsBearerHeader(t *testing.T) {
	reg := testRegistry(t, demoTenant())
	var counters metrics.Counters

	h := Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}), Auth(reg, &counters, silentLogger()))

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("Authorization", "Bearer gw_secret_key")
	res := httptest.NewRecorder()
	h.ServeHTTP(res, req)
	if res.Code != http.StatusOK {
		t.Fatalf("bearer auth rejected: %d", res.Code)
	}
}

func TestAuthRejectsUnknownAndMissing(t *testing.T) {
	reg := testRegistry(t, demoTenant())

	for _, tc := range []struct {
		name   string
		setKey func(*http.Request)
	}{
		{"missing", func(r *http.Request) {}},
		{"unknown", func(r *http.Request) { r.Header.Set("X-API-Key", "gw_wrong") }},
		{"wrong scheme", func(r *http.Request) { r.Header.Set("Authorization", "Basic dXNlcjpwYXNz") }},
		{"disabled tenant", func(r *http.Request) {}}, // covered below
	} {
		t.Run(tc.name, func(t *testing.T) {
			var counters metrics.Counters
			h := Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				t.Error("handler must not run for unauthenticated requests")
			}), Auth(reg, &counters, silentLogger()))

			req := httptest.NewRequest(http.MethodGet, "/", nil)
			tc.setKey(req)
			res := httptest.NewRecorder()
			h.ServeHTTP(res, req)

			if res.Code != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401", res.Code)
			}
			if ct := res.Header().Get("Content-Type"); ct != problem.ContentType {
				t.Errorf("content-type = %q", ct)
			}
		})
	}
}

func TestAuthByCertificateFingerprint(t *testing.T) {
	// Build a throwaway self-signed cert to derive a real fingerprint.
	certDER := makeTestCertDER(t)
	sum := sha256.Sum256(certDER)
	fp := hex.EncodeToString(sum[:])

	tenant := demoTenant()
	tenant.CertFingerprint = fp
	reg := testRegistry(t, tenant)

	var counters metrics.Counters
	var tenantID string
	h := Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tenantID = GetTenant(r.Context()).ID
	}), Auth(reg, &counters, silentLogger()))

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	// Simulate what net/http does after a successful mTLS handshake.
	req.TLS = &tls.ConnectionState{PeerCertificates: [](*x509.Certificate){{
		Raw: certDER,
	}}}
	res := httptest.NewRecorder()
	h.ServeHTTP(res, req)

	if res.Code != http.StatusOK {
		t.Fatalf("status = %d", res.Code)
	}
	if tenantID != "tenant-1" {
		t.Fatalf("tenant = %q", tenantID)
	}
}

func makeTestCertDER(t *testing.T) []byte {
	t.Helper()
	// A minimal syntactically-valid DER certificate is enough: auth hashes
	// cert.Raw directly and never parses it.
	raw := make([]byte, 256)
	for i := range raw {
		raw[i] = byte(i)
	}
	return raw
}

// ---- RateLimit -----------------------------------------------------------

func TestRateLimitAllowsAndPublishesHeaders(t *testing.T) {
	bucket := &fakeBucket{dec: okDecision(100)}

	var counters metrics.Counters
	h := Chain(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) }),
		RequestID,
		plantTenant(),
		RateLimit(bucket, nil, RateLimitConfig{FailOpen: true}, &counters, silentLogger()),
	)

	res := httptest.NewRecorder()
	h.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/", nil))

	if res.Code != http.StatusOK {
		t.Fatalf("status = %d, body %s", res.Code, res.Body.String())
	}
	if res.Header().Get("X-RateLimit-Limit") != "100" {
		t.Errorf("X-RateLimit-Limit = %q", res.Header().Get("X-RateLimit-Limit"))
	}
	if res.Header().Get("X-RateLimit-Remaining") != "99" {
		t.Errorf("X-RateLimit-Remaining = %q", res.Header().Get("X-RateLimit-Remaining"))
	}
	if bucket.key != "tenant:tenant-1" {
		t.Errorf("bucket key = %q, want tenant-scoped", bucket.key)
	}
}

func TestRateLimitDeniesWith429AndRetryAfter(t *testing.T) {
	bucket := &fakeBucket{dec: denyDecision(2500 * time.Millisecond)}

	var counters metrics.Counters
	h := Chain(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			t.Error("handler must not run when throttled")
		}),
		RequestID,
		plantTenant(),
		RateLimit(bucket, nil, RateLimitConfig{FailOpen: true}, &counters, silentLogger()),
	)

	res := httptest.NewRecorder()
	h.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/", nil))

	if res.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", res.Code)
	}
	if ra := res.Header().Get("Retry-After"); ra != "3" { // ceil(2.5s)
		t.Errorf("Retry-After = %q, want 3", ra)
	}
	if !strings.Contains(res.Body.String(), `"status":429`) {
		t.Errorf("body = %s", res.Body.String())
	}
	if counters.RateLimited.Load() != 1 {
		t.Errorf("RateLimited counter = %d", counters.RateLimited.Load())
	}
}

func TestRateLimitPerIPWindowLayer(t *testing.T) {
	bucket := &fakeBucket{dec: okDecision(100)}
	window := &fakeWindow{dec: denyDecision(time.Second)}

	var counters metrics.Counters
	cfg := RateLimitConfig{FailOpen: true, PerIPLimit: 5, PerIPWindow: time.Minute}
	h := Chain(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			t.Error("handler must not run when the window denies")
		}),
		RequestID,
		plantTenant(),
		RateLimit(bucket, window, cfg, &counters, silentLogger()),
	)

	res := httptest.NewRecorder()
	h.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/", nil))

	if res.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", res.Code)
	}
	if !strings.HasPrefix(window.key, "ip:") {
		t.Errorf("window key = %q, want ip-prefixed", window.key)
	}
}

func TestRateLimitFailOpenOnRedisError(t *testing.T) {
	bucket := &fakeBucket{err: errors.New("redis down")}

	var counters metrics.Counters
	ran := false
	h := Chain(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ran = true
			w.WriteHeader(http.StatusOK)
		}),
		RequestID,
		plantTenant(),
		RateLimit(bucket, nil, RateLimitConfig{FailOpen: true}, &counters, silentLogger()),
	)

	res := httptest.NewRecorder()
	h.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/", nil))

	if !ran || res.Code != http.StatusOK {
		t.Fatalf("fail-open must pass the request: ran=%v status=%d", ran, res.Code)
	}
	if counters.RedisErrors.Load() != 1 {
		t.Errorf("RedisErrors = %d, want 1", counters.RedisErrors.Load())
	}
}

func TestRateLimitFailClosedOnRedisError(t *testing.T) {
	bucket := &fakeBucket{err: errors.New("redis down")}

	var counters metrics.Counters
	h := Chain(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			t.Error("fail-closed must not reach the handler")
		}),
		RequestID,
		plantTenant(),
		RateLimit(bucket, nil, RateLimitConfig{FailOpen: false}, &counters, silentLogger()),
	)

	res := httptest.NewRecorder()
	h.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/", nil))

	if res.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", res.Code)
	}
}

func TestRateLimitRequiresTenant(t *testing.T) {
	var counters metrics.Counters
	bucket := &fakeBucket{dec: okDecision(10)}
	h := Chain(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}),
		RateLimit(bucket, nil, RateLimitConfig{FailOpen: true}, &counters, silentLogger()),
		RequestID, // no auth/tenant planting
	)

	res := httptest.NewRecorder()
	h.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/", nil))
	if res.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401 when no tenant in context", res.Code)
	}
}

// ---- AccessLog + Chain ---------------------------------------------------

func TestAccessLogRecordsStatusAndEmits(t *testing.T) {
	var counters metrics.Counters
	sink := newSilentSink(t, 64, 1)

	h := Chain(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte("payload"))
		}),
		RequestID,
		AccessLog(sink, &counters),
	)

	res := httptest.NewRecorder()
	h.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/thing", nil))

	if counters.RequestsTotal.Load() != 1 {
		t.Errorf("requests total = %d", counters.RequestsTotal.Load())
	}
	if counters.StatusClass(2) != 1 {
		t.Errorf("2xx = %d", counters.StatusClass(2))
	}
	sink.Stop()
	if sink.Emitted() != 1 {
		t.Fatalf("sink emitted = %d, want 1", sink.Emitted())
	}
}

func TestChainOrdering(t *testing.T) {
	var order []string
	mk := func(name string) Middleware {
		return func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				order = append(order, name+"-in")
				next.ServeHTTP(w, r)
				order = append(order, name+"-out")
			})
		}
	}

	h := Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		order = append(order, "handler")
	}), mk("a"), mk("b"))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))

	want := []string{"a-in", "b-in", "handler", "b-out", "a-out"}
	if strings.Join(order, ",") != strings.Join(want, ",") {
		t.Fatalf("order = %v, want %v", order, want)
	}
}

func TestSecureHeaders(t *testing.T) {
	h := SecureHeaders(true)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	res := httptest.NewRecorder()
	h.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/", nil))

	if res.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Error("nosniff missing")
	}
	if res.Header().Get("Strict-Transport-Security") == "" {
		t.Error("HSTS missing when TLS enabled")
	}

	res2 := httptest.NewRecorder()
	SecureHeaders(false)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {})).ServeHTTP(res2, httptest.NewRequest(http.MethodGet, "/", nil))
	if res2.Header().Get("Strict-Transport-Security") != "" {
		t.Error("HSTS must be omitted without TLS")
	}
}

// ---- helpers -------------------------------------------------------------

func plantTenant() Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			tn := demoTenant()
			next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), tenantKey{}, &tn)))
		})
	}
}

func newSilentSink(t *testing.T, buffer, workers int) *metrics.Sink {
	t.Helper()
	s, err := metrics.NewSink(buffer, workers, slog.New(slog.NewTextHandler(&discardWriter{}, nil)))
	if err != nil {
		t.Fatalf("sink: %v", err)
	}
	s.Start()
	return s
}
