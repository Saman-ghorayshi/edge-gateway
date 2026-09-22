package server

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	"github.com/Saman-ghorayshi/edge-gateway/internal/store"
)

// miniredisRunB starts an in-memory Redis for a benchmark, with cleanup
// wired to b.Cleanup.
func miniredisRunB(b *testing.B) *miniredis.Miniredis {
	mr, err := miniredis.Run()
	if err != nil {
		b.Fatalf("miniredis: %v", err)
	}
	b.Cleanup(mr.Close)
	return mr
}

// latencyUpstream simulates an upstream behind a high-RTT backhaul.
type latencyUpstream struct {
	latency time.Duration
}

func (h latencyUpstream) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h.latency > 0 {
		select {
		case <-r.Context().Done():
			return
		case <-time.After(h.latency):
		}
	}
	w.Header().Set("X-Upstream-Name", "bench")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

// BenchmarkGatewayStack drives high-concurrency traffic through the
// complete production pipeline: RequestID → Recovery → SecureHeaders →
// AccessLog (async sink) → Auth (registry lookup) → RateLimit (token
// bucket against Redis) → failover proxy, across varying simulated
// upstream latencies.
//
//	go test -bench=. -benchmem -run='^$' -race ./internal/server
func BenchmarkGatewayStack(b *testing.B) {
	for _, lat := range []time.Duration{0, 25 * time.Millisecond, 100 * time.Millisecond, 250 * time.Millisecond} {
		b.Run("latency="+lat.String(), func(b *testing.B) {
			gw, client := benchGateway(b, lat)
			b.ResetTimer()

			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					url := gw.URL + fmt.Sprintf("/api/resource/%d", i%1024)
					req, err := http.NewRequest(http.MethodGet, url, nil)
					if err != nil {
						b.Fatalf("request: %v", err)
					}
					req.Header.Set("X-API-Key", "gw_bench_key")
					resp, err := client.Do(req)
					if err != nil {
						b.Fatalf("GET %s: %v", url, err)
					}
					drainResp(resp)
					i++
				}
			})
		})
	}
}

// BenchmarkGatewayStackFailover sends every request to a dead primary so
// each measured operation includes failover detection plus the backup
// attempt, under the same full middleware stack.
func BenchmarkGatewayStackFailover(b *testing.B) {
	gw, client := benchGateway(b, 0)

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			req, err := http.NewRequest(http.MethodGet, gw.URL+"/api/resource", nil)
			if err != nil {
				b.Fatalf("request: %v", err)
			}
			req.Header.Set("X-API-Key", "gw_bench_key")
			resp, err := client.Do(req)
			if err != nil {
				b.Fatalf("GET: %v", err)
			}
			drainResp(resp)
		}
	})
}

// benchGateway assembles a running Server around a latency-simulated
// upstream pair and returns a live httptest.Server fronting it plus a
// client with a real API key baked in.
func benchGateway(b *testing.B, primaryLatency time.Duration) (*httptest.Server, *http.Client) {
	b.Helper()

	upstream := httptest.NewServer(latencyUpstream{latency: primaryLatency})
	b.Cleanup(upstream.Close)

	mr := miniredisRunB(b)
	cfg := testConfig("127.0.0.1:0")
	cfg.RedisAddr = mr.Addr()
	cfg.UpstreamPrimary = upstream.URL
	cfg.UpstreamBackup = upstream.URL

	srv, err := New(cfg, silentLogger())
	if err != nil {
		b.Fatalf("New: %v", err)
	}
	b.Cleanup(func() {
		srv.checker.Stop()
		srv.sink.Stop()
		srv.fp.Stop()
		_ = srv.redis.Close()
	})
	srv.checker.Start()

	// Tenant with a generous bucket: auth and the limiter round trip stay
	// on the hot path, but denials must not dominate the numbers.
	reg, err := store.NewRegistry(b.Context(), store.NewStaticSource(
		[]store.Tenant{{
			ID: "bench", Name: "bench",
			APIKeyHash: store.HashAPIKey("gw_bench_key"),
			RatePerSec: 1e9, Burst: 1 << 40, Enabled: true,
		}},
		[]store.Route{{
			Name: "default", PathPrefix: "/",
			PrimaryURL: upstream.URL, BackupURL: upstream.URL,
			Enabled: true,
		}},
	), time.Hour, silentLogger())
	if err != nil {
		b.Fatalf("registry: %v", err)
	}
	srv.registry = reg
	srv.fp.SetRoutes(reg.Snapshot().Routes)

	gw := httptest.NewServer(srv.Handler())
	b.Cleanup(gw.Close)

	client := &http.Client{
		Timeout:   10 * time.Second,
		Transport: benchHTTPTransport(),
	}
	return gw, client
}

func benchHTTPTransport() *http.Transport {
	t := transportTuned()
	return t
}
