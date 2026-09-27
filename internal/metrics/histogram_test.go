package metrics

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHistogramBucketsCumulative(t *testing.T) {
	h := NewHistogram([]float64{0.1, 0.5, 1.0})

	// 0.05 -> le=0.1 ; 0.3 -> le=0.5 ; 0.7, 0.9 -> le=1.0 ; 5.0 -> +Inf
	h.Observe(0.05)
	h.Observe(0.3)
	h.Observe(0.7)
	h.Observe(0.9)
	h.Observe(5.0)

	if h.Count() != 5 {
		t.Fatalf("count = %d, want 5", h.Count())
	}
	if got := h.Sum(); got < 6.949 || got > 6.951 {
		t.Fatalf("sum = %v, want ~6.95", got)
	}

	var b strings.Builder
	h.writePrometheus(&b, "edge_gateway_request_duration_seconds", "demo")
	out := b.String()

	for _, want := range []string{
		`le="0.1"} 1`,
		`le="0.5"} 2`,
		`le="1"} 4`,
		`le="+Inf"} 5`,
		`_count{route="demo"} 5`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in:\n%s", want, out)
		}
	}
}

func TestHistogramQuantileInterpolation(t *testing.T) {
	h := NewHistogram([]float64{0.1, 0.5, 1.0})
	// All observations in the first bucket.
	h.Observe(0.02)
	h.Observe(0.04)
	h.Observe(0.06)
	h.Observe(0.08)

	if q := h.Quantile(0.5); q <= 0 || q > 0.1 {
		t.Fatalf("p50 = %v, want within (0, 0.1]", q)
	}
	if q := h.Quantile(0.99); q > 0.1 {
		t.Fatalf("p99 = %v, want <= 0.1 (all mass in first bucket)", q)
	}

	// Unknown route quantile is a false ok.
	empty := NewHistogramRegistry()
	if _, ok := empty.Quantile("missing", 0.99); ok {
		t.Error("quantile for unknown route must report not-found")
	}
}

func TestHistogramRegistryPrometheusOutput(t *testing.T) {
	reg := NewHistogramRegistry()
	reg.Observe("orders", 0.02)
	reg.Observe("orders", 0.4)
	reg.Observe("catalog", 1.2)
	reg.Observe("orders", 0.03)

	var b strings.Builder
	reg.WritePrometheus(&b, "edge_gateway_request_duration_seconds")
	out := b.String()

	// Deterministic, sorted route labels.
	if strings.Index(out, `route="catalog"`) > strings.Index(out, `route="orders"`) {
		t.Error("route labels must be emitted in sorted order")
	}
	for _, want := range []string{
		"# TYPE edge_gateway_request_duration_seconds histogram",
		`edge_gateway_request_duration_seconds_bucket{route="orders",le="0.05"} 2`,
		`edge_gateway_request_duration_seconds_count{route="orders"} 3`,
		`edge_gateway_request_duration_seconds_bucket{route="catalog",le="+Inf"} 1`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in:\n%s", want, out)
		}
	}
}

func TestCountersHandlerIncludesHistograms(t *testing.T) {
	c := &Counters{Histograms: NewHistogramRegistry()}
	c.ObserveStatus(200)
	c.Histograms.Observe("r1", 0.02)

	res := httptest.NewRecorder()
	c.Handler(nil).ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/metrics", nil))

	if !strings.Contains(res.Body.String(), "edge_gateway_request_duration_seconds_bucket") {
		t.Fatalf("metrics output missing histogram series:\n%s", res.Body.String())
	}
}

func TestConcurrentObserve(t *testing.T) {
	h := NewHistogram(nil)
	done := make(chan struct{})
	for g := 0; g < 8; g++ {
		go func() {
			defer func() { done <- struct{}{} }()
			for i := 0; i < 1000; i++ {
				h.Observe(0.001)
			}
		}()
	}
	for g := 0; g < 8; g++ {
		<-done
	}
	if h.Count() != 8000 {
		t.Fatalf("count = %d, want 8000", h.Count())
	}
}
