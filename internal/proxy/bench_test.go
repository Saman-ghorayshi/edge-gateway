package proxy

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// latencyHandler simulates an upstream over a high-RTT backhaul by
// sleeping before answering. The sleep honors request cancellation so
// canceled requests do not hold goroutines.
type latencyHandler struct {
	latency time.Duration
}

func (h latencyHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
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

// newBenchGateway builds a FailoverProxy behind a real httptest.Server so
// every operation is a full HTTP round trip: client → gateway (middleware
// in production) → transport pool → upstream.
func newBenchGateway(b *testing.B, primaryLatency time.Duration, primaryDead bool) *httptest.Server {
	b.Helper()

	upstream := httptest.NewServer(latencyHandler{latency: primaryLatency})
	b.Cleanup(upstream.Close)

	primaryURL := upstream.URL
	if primaryDead {
		// Close a listener to fabricate a refused connection: exercises the
		// dial-failure path of the failover loop.
		l, err := newDeadListener()
		if err != nil {
			b.Fatalf("dead listener: %v", err)
		}
		primaryURL = "http://" + l.Addr().String()
		_ = l.Close()
	}

	hs := newStubHealth(map[string]bool{"bench-primary": true, "bench-backup": true})
	obs := &stubObserver{}
	fp, err := New(Defaults(), hs, obs, nil)
	if err != nil {
		b.Fatalf("proxy: %v", err)
	}
	fp.SetRoutes([]Route{{
		Name:       "bench",
		PathPrefix: "/",
		PrimaryURL: primaryURL,
		BackupURL:  upstream.URL,
	}})
	b.Cleanup(fp.Stop)

	gw := httptest.NewServer(fp)
	b.Cleanup(gw.Close)
	return gw
}

// BenchmarkProxy simulates high-concurrency traffic across varying
// simulated upstream latencies. Run with:
//
//	go test -bench=. -benchmem -run='^$' -race ./internal/proxy
//
// Expect ns/op ≈ latency when latency dominates; allocs/op is the
// gateway-side overhead worth watching (connection reuse keeps it flat
// across latencies).
func BenchmarkProxy(b *testing.B) {
	for _, lat := range []time.Duration{0, 25 * time.Millisecond, 100 * time.Millisecond, 250 * time.Millisecond} {
		b.Run("latency="+lat.String(), func(b *testing.B) {
			gw := newBenchGateway(b, lat, false)

			client := &http.Client{
				Timeout:   10 * time.Second,
				Transport: benchClientTransport(),
			}

			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					url := gw.URL + fmt.Sprintf("/api/resource/%d", i%1024)
					resp, err := client.Get(url)
					if err != nil {
						b.Fatalf("GET %s: %v", url, err)
					}
					drain(resp)
					i++
				}
			})
		})
	}
}

// BenchmarkProxyFailover drives every request through a dead primary so
// the measured cost includes the dial-failure detection plus the backup
// attempt — the worst case an intermittent backhaul inflicts on a client.
func BenchmarkProxyFailover(b *testing.B) {
	gw := newBenchGateway(b, 0, true)

	client := &http.Client{
		Timeout:   10 * time.Second,
		Transport: benchClientTransport(),
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			resp, err := client.Get(gw.URL + "/api/resource")
			if err != nil {
				b.Fatalf("GET: %v", err)
			}
			drain(resp)
		}
	})
}
