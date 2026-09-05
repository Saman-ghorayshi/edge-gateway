package transport

import (
	"crypto/tls"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func TestDefaultsApplied(t *testing.T) {
	tr := New(Config{})
	if tr.DialContext == nil {
		t.Fatal("DialContext must be set")
	}
	if tr.IdleConnTimeout != 90*time.Second {
		t.Errorf("IdleConnTimeout = %v, want 90s", tr.IdleConnTimeout)
	}
	if tr.MaxIdleConnsPerHost != 256 {
		t.Errorf("MaxIdleConnsPerHost = %d, want 256", tr.MaxIdleConnsPerHost)
	}
	if tr.TLSHandshakeTimeout != 10*time.Second {
		t.Errorf("TLSHandshakeTimeout = %v, want 10s", tr.TLSHandshakeTimeout)
	}
	if !tr.ForceAttemptHTTP2 {
		t.Error("ForceAttemptHTTP2 must be enabled")
	}
	if tr.Proxy != nil {
		t.Error("gateway must not inherit environment proxies")
	}
}

func TestOverridesRespected(t *testing.T) {
	tr := New(Config{
		TLSHandshakeTimeout:   3 * time.Second,
		ResponseHeaderTimeout: 7 * time.Second,
		MaxIdleConnsPerHost:   32,
	})
	if tr.TLSHandshakeTimeout != 3*time.Second {
		t.Errorf("TLSHandshakeTimeout = %v, want 3s", tr.TLSHandshakeTimeout)
	}
	if tr.ResponseHeaderTimeout != 7*time.Second {
		t.Errorf("ResponseHeaderTimeout = %v, want 7s", tr.ResponseHeaderTimeout)
	}
	if tr.MaxIdleConnsPerHost != 32 {
		t.Errorf("MaxIdleConnsPerHost = %d, want 32", tr.MaxIdleConnsPerHost)
	}
	// Unspecified knobs still get defaults.
	if tr.DialContext == nil {
		t.Fatal("DialContext missing")
	}
}

func TestTransportEndToEnd(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Upstream", "yes")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("hello from upstream"))
	}))
	defer srv.Close()

	client := &http.Client{Transport: New(Defaults())}
	resp, err := client.Get(srv.URL + "/anything")
	if err != nil {
		t.Fatalf("GET failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	if string(body) != "hello from upstream" {
		t.Fatalf("body = %q", body)
	}
}

func TestPoolReuseAndCapacityGuard(t *testing.T) {
	p := NewPool()

	buf := p.Get()
	if len(*buf) != BufSize {
		t.Fatalf("buffer size = %d, want %d", len(*buf), BufSize)
	}

	// Scribble into the buffer, return it, and get it back: the pool may
	// hand us the same buffer, but it must be at full capacity again.
	(*buf)[0] = 0xAA
	p.Put(buf)
	buf2 := p.Get()
	if cap(*buf2) != BufSize {
		t.Fatalf("pooled buffer capacity = %d, want %d", cap(*buf2), BufSize)
	}

	// Foreign buffers must be rejected, not pooled.
	small := make([]byte, 10)
	p.Put(&small)
	if cap(small) != 10 {
		t.Fatal("foreign buffer was mutated")
	}
}

func TestPoolConcurrent(t *testing.T) {
	p := NewPool()
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				buf := p.Get()
				(*buf)[0] = byte(j)
				p.Put(buf)
			}
		}()
	}
	wg.Wait()
}

func TestPingableClientDoesNotFollowRedirects(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/final" {
			w.WriteHeader(http.StatusOK)
			return
		}
		http.Redirect(w, r, "/final", http.StatusFound)
	}))
	defer srv.Close()

	client := PingableClient(Defaults(), 2*time.Second)
	resp, err := client.Get(srv.URL + "/redirect")
	if err != nil {
		t.Fatalf("probe failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusFound {
		t.Fatalf("status = %d, want 302 (redirects must not be followed)", resp.StatusCode)
	}
}

func TestTLSToUpstream(t *testing.T) {
	cfg := TLSToUpstream(nil, "upstream.internal", tls.VersionTLS13)
	if cfg.ServerName != "upstream.internal" {
		t.Errorf("ServerName = %q", cfg.ServerName)
	}
	if cfg.MinVersion != tls.VersionTLS13 {
		t.Errorf("MinVersion = %x, want TLS 1.3", cfg.MinVersion)
	}
	if cfg.InsecureSkipVerify {
		t.Error("verification must never be skipped")
	}
	if cfg.ClientSessionCache == nil {
		t.Error("session cache should be set to speed up resumption on high-RTT links")
	}

	// Zero minVersion falls back to TLS 1.2 (upstreams may be older).
	fallback := TLSToUpstream(nil, "", 0)
	if fallback.MinVersion != tls.VersionTLS12 {
		t.Errorf("fallback MinVersion = %x, want TLS 1.2", fallback.MinVersion)
	}
}

func TestResponseHeaderTimeoutSurfaces(t *testing.T) {
	// An upstream that accepts the request but never answers must surface
	// as a timeout error rather than hanging the client forever.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(10 * time.Second):
		}
	}))
	defer srv.Close()

	tr := New(Config{ResponseHeaderTimeout: 150 * time.Millisecond})
	client := &http.Client{Transport: tr}
	_, err := client.Get(srv.URL)
	if err == nil {
		t.Fatal("expected timeout error, got nil")
	}
}

func TestPoolBuffersAreDistinctUnderContention(t *testing.T) {
	p := NewPool()
	bufs := make([]*[]byte, 8)
	for i := range bufs {
		bufs[i] = p.Get()
		(*bufs[i])[0] = byte(i + 1) // 0 would be ambiguous with zero value
	}
	// All live buffers must be independent objects.
	for i := range bufs {
		for j := i + 1; j < len(bufs); j++ {
			if bufs[i] == bufs[j] {
				t.Fatal("pool handed out the same live buffer twice")
			}
		}
	}
	for _, b := range bufs {
		p.Put(b)
	}
}
