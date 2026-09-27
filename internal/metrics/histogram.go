package metrics

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

// DefaultBuckets are the observation upper bounds (seconds) used for
// request-duration histograms. The final +Inf bucket is implicit.
var DefaultBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// Histogram is a fixed-bucket Prometheus-style cumulative histogram,
// implemented on atomic counters so Observe is lock-free and safe under
// full request-load parallelism.
type Histogram struct {
	buckets []float64
	// counts[i] counts observations <= buckets[i]; the last element is
	// the +Inf bucket.
	counts []atomic.Int64
	// sumNanos and count keep exact totals (the _sum and _count series).
	sumNanos atomic.Int64
	count    atomic.Int64
}

// NewHistogram builds a histogram over the given upper bounds, which
// must be sorted ascending. Nil selects DefaultBuckets.
func NewHistogram(buckets []float64) *Histogram {
	if len(buckets) == 0 {
		buckets = DefaultBuckets
	}
	h := &Histogram{buckets: append([]float64(nil), buckets...)}
	h.counts = make([]atomic.Int64, len(h.buckets)+1) // +Inf bucket
	return h
}

// Observe records one duration in seconds.
func (h *Histogram) Observe(seconds float64) {
	idx := len(h.buckets) // +Inf by default
	for i, ub := range h.buckets {
		if seconds <= ub {
			idx = i
			break
		}
	}
	h.counts[idx].Add(1)
	h.count.Add(1)
	h.sumNanos.Add(int64(seconds * 1e9))
}

// Count returns the number of observations.
func (h *Histogram) Count() int64 { return h.count.Load() }

// Sum returns the observation total in seconds.
func (h *Histogram) Sum() float64 { return float64(h.sumNanos.Load()) / 1e9 }

// Quantile estimates the q-quantile by linear interpolation across
// cumulative buckets, the same approximation histogram_quantile uses
// server-side. Enough observations make this meaningful; a single
// observation returns its bucket bound.
func (h *Histogram) Quantile(q float64) float64 {
	if q <= 0 {
		return 0
	}
	total := h.count.Load()
	if total == 0 {
		return 0
	}
	rank := q * float64(total)

	var cumulative int64
	var lower float64 // upper bound of the previous bucket
	for i := range h.counts {
		cur := h.counts[i].Load()
		cumulative += cur
		ub := h.bucketBound(i)
		if float64(cumulative) >= rank {
			if i == 0 {
				// All mass at or below the first bound: interpolate in [0, ub].
				return ub * (rank / float64(cumulative))
			}
			prevCount := cumulative - cur
			frac := (rank - float64(prevCount)) / float64(cur)
			return lower + (ub-lower)*frac
		}
		lower = ub
	}
	return h.buckets[len(h.buckets)-1]
}

func (h *Histogram) bucketBound(i int) float64 {
	if i >= len(h.buckets) {
		return h.buckets[len(h.buckets)-1]
	}
	return h.buckets[i]
}

// writePrometheus emits this histogram with the given fully-qualified
// name and label value (labelName="route").
func (h *Histogram) writePrometheus(b *strings.Builder, name, route string) {
	fmt.Fprintf(b, "# HELP %s Request duration for one route.\n# TYPE %s histogram\n", name, name)

	var cumulative int64
	for i := range h.counts {
		cumulative += h.counts[i].Load()
		le := "+Inf"
		if i < len(h.buckets) {
			le = formatFloat(h.buckets[i])
		}
		fmt.Fprintf(b, "%s_bucket{route=%q,le=%q} %d\n", name, route, le, cumulative)
	}
	fmt.Fprintf(b, "%s_sum{route=%q} %s\n", name, route, formatFloat(h.Sum()))
	fmt.Fprintf(b, "%s_count{route=%q} %d\n", name, route, h.Count())
}

func formatFloat(f float64) string {
	s := fmt.Sprintf("%g", f)
	return s
}

// HistogramRegistry holds one duration histogram per route, created on
// first observation. Routes are few (dozens), so cardinality is bounded.
type HistogramRegistry struct {
	mu    sync.Mutex
	byKey map[string]*Histogram
}

// NewHistogramRegistry returns an empty registry using DefaultBuckets.
func NewHistogramRegistry() *HistogramRegistry {
	return &HistogramRegistry{byKey: make(map[string]*Histogram)}
}

// Observe records a duration for the named route.
func (r *HistogramRegistry) Observe(route string, seconds float64) {
	h := r.histogram(route)
	h.Observe(seconds)
}

// Quantile returns the q-quantile estimate for one route (0 if unknown).
func (r *HistogramRegistry) Quantile(route string, q float64) (float64, bool) {
	h := r.snapshot(route)
	if h == nil {
		return 0, false
	}
	return h.Quantile(q), true
}

func (r *HistogramRegistry) histogram(route string) *Histogram {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.byKey == nil {
		r.byKey = make(map[string]*Histogram)
	}
	h, ok := r.byKey[route]
	if !ok {
		h = NewHistogram(nil)
		r.byKey[route] = h
	}
	return h
}

func (r *HistogramRegistry) snapshot(route string) *Histogram {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.byKey[route]
}

// WritePrometheus renders every route histogram. Route label values are
// emitted in sorted order so the exposition is deterministic.
func (r *HistogramRegistry) WritePrometheus(b *strings.Builder, name string) {
	r.mu.Lock()
	routes := make([]string, 0, len(r.byKey))
	for route := range r.byKey {
		routes = append(routes, route)
	}
	sort.Strings(routes)
	for _, route := range routes {
		r.byKey[route].writePrometheus(b, name, route)
	}
	r.mu.Unlock()
}
