package metrics

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func newTestSink(t *testing.T, buffer, workers int) *Sink {
	t.Helper()
	logger := slog.New(slog.NewJSONHandler(&nullWriter{}, &slog.HandlerOptions{Level: slog.LevelError}))
	s, err := NewSink(buffer, workers, logger)
	if err != nil {
		t.Fatalf("NewSink: %v", err)
	}
	s.Start()
	t.Cleanup(s.Stop)
	return s
}

type nullWriter struct{}

func (*nullWriter) Write(p []byte) (int, error) { return len(p), nil }

func makeEntry(i int) Entry {
	return Entry{
		Time:     time.Now(),
		Method:   http.MethodGet,
		Path:     "/api/x",
		Status:   200,
		Bytes:    int64(i),
		Duration: 5 * time.Millisecond,
	}
}

func TestSinkAcceptsAndDrains(t *testing.T) {
	// Buffer sized to hold the entire burst: with no overflow, every Emit
	// must be accepted regardless of worker speed.
	s := newTestSink(t, 8192, 4)
	for i := 0; i < 5000; i++ {
		s.Emit(makeEntry(i))
	}
	if s.Emitted() != 5000 {
		t.Fatalf("emitted = %d, want 5000", s.Emitted())
	}
	if s.Dropped() != 0 {
		t.Fatalf("dropped = %d, want 0", s.Dropped())
	}
	s.Stop() // workers must drain the residue cleanly
}

func TestSinkDropsWhenFullAndNoWorkers(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(&nullWriter{}, nil))
	s, err := NewSink(4, 1, logger)
	if err != nil {
		t.Fatalf("NewSink: %v", err)
	}
	// Intentionally NOT started: nothing drains the channel.

	for i := 0; i < 100; i++ {
		s.Emit(makeEntry(i))
	}
	if got := s.Emitted(); got != 4 {
		t.Fatalf("emitted = %d, want 4 (buffer capacity)", got)
	}
	if got := s.Dropped(); got != 96 {
		t.Fatalf("dropped = %d, want 96", got)
	}
}

func TestStopDrainsResidue(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(&nullWriter{}, nil))
	s, err := NewSink(4096, 2, logger)
	if err != nil {
		t.Fatalf("NewSink: %v", err)
	}
	s.Start()
	for i := 0; i < 1000; i++ {
		s.Emit(makeEntry(i))
	}
	s.Stop() // must wait for workers to drain queued entries

	if got := s.Emitted(); got != 1000 {
		t.Fatalf("emitted = %d, want 1000", got)
	}
	if s.Dropped() != 0 {
		t.Fatalf("dropped = %d, want 0", s.Dropped())
	}

	// Emit after Stop counts as dropped instead of panicking.
	s.Emit(makeEntry(1))
	if s.Dropped() != 1 {
		t.Fatalf("post-stop emit should drop, dropped = %d", s.Dropped())
	}
}

func TestSinkValidation(t *testing.T) {
	if _, err := NewSink(0, 1, nil); err == nil {
		t.Error("buffer 0 must be rejected")
	}
	if _, err := NewSink(10, 0, nil); err == nil {
		t.Error("0 workers must be rejected")
	}
}

func TestStopIdempotentAndSafeWithoutStart(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(&nullWriter{}, nil))
	s, _ := NewSink(8, 2, logger)
	s.Stop() // never started: must be a no-op
	s.Stop()
}

func TestConcurrentEmitUnderRace(t *testing.T) {
	s := newTestSink(t, 8192, 8)
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				s.Emit(makeEntry(i))
			}
		}()
	}
	wg.Wait()
	if s.Emitted()+s.Dropped() != 16*500 {
		t.Fatalf("emitted+dropped = %d, want %d", s.Emitted()+s.Dropped(), 16*500)
	}
}

func TestCountersObserveStatusClasses(t *testing.T) {
	var c Counters
	c.ObserveStatus(200)
	c.ObserveStatus(204)
	c.ObserveStatus(302)
	c.ObserveStatus(404)
	c.ObserveStatus(502)
	c.ObserveStatus(504)
	// Out-of-range statuses are counted in the total but not in a class.
	c.ObserveStatus(99)
	c.ObserveStatus(600)

	if c.RequestsTotal.Load() != 8 {
		t.Fatalf("requests total = %d, want 8", c.RequestsTotal.Load())
	}
	if c.statusClasses[2].Load() != 2 {
		t.Errorf("2xx = %d, want 2", c.statusClasses[2].Load())
	}
	if c.statusClasses[3].Load() != 1 {
		t.Errorf("3xx = %d, want 1", c.statusClasses[3].Load())
	}
	if c.statusClasses[4].Load() != 1 {
		t.Errorf("4xx = %d, want 1", c.statusClasses[4].Load())
	}
	if c.statusClasses[5].Load() != 2 {
		t.Errorf("5xx = %d, want 2", c.statusClasses[5].Load())
	}
}

func TestCountersImplementsProxyObserver(t *testing.T) {
	var c Counters
	c.ObserveFailover("r")
	c.ObserveUpstreamTimeout("r")
	c.ObserveUpstreamError("r")
	c.ObserveRateLimitDeny()
	c.ObserveAuthFailure()
	c.ObserveRedisError()

	if c.Failovers.Load() != 1 || c.UpstreamTimeouts.Load() != 1 || c.UpstreamErrors.Load() != 1 {
		t.Fatal("observer counters not recorded")
	}
}

func TestPrometheusHandler(t *testing.T) {
	var c Counters
	c.ObserveStatus(200)
	c.ObserveFailover("r")
	c.RateLimited.Add(3)

	sink := newTestSink(t, 8, 2)
	sink.Emit(makeEntry(1))

	h := c.Handler(sink)
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	res := httptest.NewRecorder()
	h.ServeHTTP(res, req)

	body := res.Body.String()
	for _, want := range []string{
		"edge_gateway_requests_total 1",
		"edge_gateway_responses_2xx_total 1",
		"edge_gateway_failovers_total 1",
		"edge_gateway_rate_limited_total 3",
		"edge_gateway_events_emitted_total 1",
		"# TYPE edge_gateway_requests_total counter",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics output missing %q\n%s", want, body)
		}
	}
	if ct := res.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
		t.Errorf("content-type = %q", ct)
	}
}

func TestContextCancellationDuringEmit(t *testing.T) {
	// Workers must exit after Stop even when producers keep hammering.
	logger := slog.New(slog.NewJSONHandler(&nullWriter{}, nil))
	s, _ := NewSink(1024, 2, logger)
	s.Start()

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 2000; i++ {
			s.Emit(makeEntry(i))
			time.Sleep(time.Microsecond)
		}
	}()

	time.Sleep(50 * time.Millisecond)
	s.Stop()
	<-done // Stop returning while producers run must not deadlock or panic
}
