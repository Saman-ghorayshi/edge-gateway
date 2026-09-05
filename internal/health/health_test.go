package health

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// fastConfig shrinks every timer so state-machine tests finish quickly.
func fastConfig() Config {
	return Config{
		Interval:      10 * time.Millisecond,
		Timeout:       200 * time.Millisecond,
		Path:          "/healthz",
		FailThreshold: 3,
		PassThreshold: 2,
	}
}

func eventually(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("condition not met within %v: %s", timeout, msg)
}

func TestTargetFlapsDownAndRecovers(t *testing.T) {
	var healthy atomic.Bool
	healthy.Store(true)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if healthy.Load() {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	chk, err := New(fastConfig(), []TargetSpec{{Name: "primary", BaseURL: srv.URL}}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	chk.Start()
	defer chk.Stop()

	// Starts optimistically alive.
	if !chk.Alive("primary") {
		t.Fatal("target should start alive")
	}

	// Upstream starts failing: after FailThreshold probes it must go down.
	healthy.Store(false)
	eventually(t, 2*time.Second, func() bool { return !chk.Alive("primary") },
		"target should be marked down after repeated failures")

	// Recovers: after PassThreshold passes it must come back.
	healthy.Store(true)
	eventually(t, 2*time.Second, func() bool { return chk.Alive("primary") },
		"target should recover after consecutive passes")
}

func TestSingleFailureDoesNotEjectTarget(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	chk, err := New(fastConfig(), []TargetSpec{{Name: "a", BaseURL: srv.URL}}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	chk.Start()
	defer chk.Stop()

	// A single failure — passive or probe — must leave the target in
	// rotation; only the threshold ejects. Passive reports make this
	// deterministic (probe timing cannot race the assertion).
	chk.ReportResult("a", false)
	if !chk.Alive("a") {
		t.Fatal("a single failed observation must not eject a healthy target")
	}

	// Reaching the threshold does eject.
	chk.ReportResult("a", false)
	chk.ReportResult("a", false)
	if chk.Alive("a") {
		t.Fatal("reaching the failure threshold must eject the target")
	}
}

func TestDeadServerMarkedDown(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	url := srv.URL
	srv.Close() // nothing listens anymore

	chk, err := New(Config{
		Interval:      5 * time.Millisecond,
		Timeout:       100 * time.Millisecond,
		FailThreshold: 2,
		PassThreshold: 1,
	}, []TargetSpec{{Name: "gone", BaseURL: url}}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	chk.Start()
	defer chk.Stop()

	eventually(t, 2*time.Second, func() bool { return !chk.Alive("gone") },
		"connection-refused target must be marked down")
}

func TestPassiveReportsAffectState(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	chk, err := New(fastConfig(), []TargetSpec{{Name: "p", BaseURL: srv.URL}}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	chk.Start()
	defer chk.Stop()

	// Passive failures from the request path trip the breaker without
	// waiting for probes.
	chk.ReportResult("p", false)
	chk.ReportResult("p", false)
	chk.ReportResult("p", false)
	if chk.Alive("p") {
		t.Fatal("three passive failures must mark the target down")
	}

	// A passive success starts recovery; probes finish it.
	chk.ReportResult("p", true)
	chk.ReportResult("p", true)
	eventually(t, 1*time.Second, func() bool { return chk.Alive("p") },
		"target should recover via passive+active passes")
}

func TestUnknownTargetAndSnapshot(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	chk, err := New(fastConfig(), []TargetSpec{
		{Name: "a", BaseURL: srv.URL},
		{Name: "b", BaseURL: srv.URL},
	}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	chk.Start()
	defer chk.Stop()

	if chk.Alive("nonexistent") {
		t.Error("unknown targets must report not-alive")
	}
	if n := chk.AliveCount([]string{"a", "b", "nonexistent"}); n != 2 {
		t.Errorf("AliveCount = %d, want 2", n)
	}

	chk.ReportResult("missing", false) // must not panic
	if got := len(chk.Snapshot()); got != 2 {
		t.Errorf("Snapshot length = %d, want 2", got)
	}
}

func TestConstructionValidation(t *testing.T) {
	if _, err := New(fastConfig(), nil, nil); err == nil {
		t.Error("empty target list must be rejected")
	}
	if _, err := New(fastConfig(), []TargetSpec{{Name: "", BaseURL: "http://x"}}, nil); err == nil {
		t.Error("missing name must be rejected")
	}
	if _, err := New(fastConfig(), []TargetSpec{{Name: "x", BaseURL: ""}}, nil); err == nil {
		t.Error("missing base URL must be rejected")
	}
}

func TestStopIsIdempotent(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer srv.Close()

	chk, err := New(fastConfig(), []TargetSpec{{Name: "x", BaseURL: srv.URL}}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	chk.Start()
	chk.Stop()
	chk.Stop() // second call must be a no-op, not a panic

	// Restarting after a stop must also work.
	chk.Start()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = ctx
	chk.Stop()
}
