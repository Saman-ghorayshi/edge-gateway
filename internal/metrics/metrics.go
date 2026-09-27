// Package metrics implements the gateway's telemetry: an asynchronous,
// buffered access-log pipeline and a set of atomic counters exposed in
// Prometheus text format.
//
// The request path never blocks on telemetry: Emit does a non-blocking
// channel send and drops on overflow (counted, so the drop rate is
// visible). Worker goroutines drain the buffer and write structured log
// lines. This is the "worker pool + buffered channels" pattern: bounded
// memory, bounded latency impact, graceful degradation under overload.
package metrics

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Entry is one access-log record, produced by the accesslog middleware.
type Entry struct {
	Time      time.Time     `json:"time"`
	Method    string        `json:"method"`
	Path      string        `json:"path"`
	Status    int           `json:"status"`
	Bytes     int64         `json:"bytes"`
	Duration  time.Duration `json:"duration_ns"`
	RequestID string        `json:"request_id,omitempty"`
	Tenant    string        `json:"tenant,omitempty"`
	Route     string        `json:"route,omitempty"`
	Upstream  string        `json:"upstream,omitempty"`
	RemoteIP  string        `json:"remote_ip,omitempty"`
}

// Sink is the asynchronous access-log pipeline.
type Sink struct {
	ch      chan Entry
	logger  *slog.Logger
	workers int

	stopping atomic.Bool
	dropped  atomic.Int64
	emitted  atomic.Int64

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// NewSink builds a sink with the given channel buffer and worker count.
// A good buffer size is a few seconds of peak traffic; workers are cheap
// (they only format log lines).
func NewSink(buffer, workers int, logger *slog.Logger) (*Sink, error) {
	if buffer < 1 {
		return nil, fmt.Errorf("metrics: sink buffer must be >= 1, got %d", buffer)
	}
	if workers < 1 {
		return nil, fmt.Errorf("metrics: sink workers must be >= 1, got %d", workers)
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Sink{
		ch:      make(chan Entry, buffer),
		logger:  logger,
		workers: workers,
	}, nil
}

// Start launches the worker pool.
func (s *Sink) Start() {
	ctx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel
	for i := 0; i < s.workers; i++ {
		s.wg.Add(1)
		go s.worker(ctx)
	}
}

// Stop signals the workers and waits for them to drain what is already
// queued. Emit calls after Stop return immediately as drops.
func (s *Sink) Stop() {
	if s.cancel == nil {
		return
	}
	s.stopping.Store(true)
	s.cancel()
	s.wg.Wait()
}

// Emit hands one entry to the pipeline. Non-blocking: under overload the
// entry is dropped and the drop counter increments; a gateway that
// protects upstreams must never queue on its own logging.
func (s *Sink) Emit(e Entry) {
	if s.stopping.Load() {
		s.dropped.Add(1)
		return
	}
	select {
	case s.ch <- e:
		s.emitted.Add(1)
	default:
		s.dropped.Add(1)
	}
}

// Dropped reports how many entries were dropped since start.
func (s *Sink) Dropped() int64 { return s.dropped.Load() }

// Emitted reports how many entries were accepted since start.
func (s *Sink) Emitted() int64 { return s.emitted.Load() }

// worker drains the channel until the context is canceled, then flushes
// whatever is left before exiting.
func (s *Sink) worker(ctx context.Context) {
	defer s.wg.Done()
	for {
		select {
		case <-ctx.Done():
			// Drain the residue so a graceful shutdown loses as little as
			// possible, then exit.
			for {
				select {
				case e := <-s.ch:
					s.write(e)
				default:
					return
				}
			}
		case e := <-s.ch:
			s.write(e)
		}
	}
}

func (s *Sink) write(e Entry) {
	s.logger.LogAttrs(context.Background(), slog.LevelInfo, "request",
		slog.String("method", e.Method),
		slog.String("path", e.Path),
		slog.Int("status", e.Status),
		slog.Int64("bytes", e.Bytes),
		slog.Int64("duration_ms", e.Duration.Milliseconds()),
		slog.String("request_id", e.RequestID),
		slog.String("tenant", e.Tenant),
		slog.String("route", e.Route),
		slog.String("upstream", e.Upstream),
		slog.String("remote_ip", e.RemoteIP),
	)
}

// Counters holds the gateway's hot-path counters. Every field is atomic;
// methods are safe for concurrent use. Counters implements proxy.Observer
// so the failover proxy reports straight into it.
type Counters struct {
	RequestsTotal atomic.Int64
	// statusClasses indexes by HTTP class: [2] = 2xx … [5] = 5xx.
	statusClasses [6]atomic.Int64

	RateLimited      atomic.Int64
	AuthFailures     atomic.Int64
	Failovers        atomic.Int64
	UpstreamTimeouts atomic.Int64
	UpstreamErrors   atomic.Int64
	RedisErrors      atomic.Int64
	LimiterDeny      atomic.Int64

	// Histograms holds per-route request-duration histograms. Nil is
	// allowed (then no duration series are exported).
	Histograms *HistogramRegistry
}

// ObserveStatus records a finished response's class.
func (c *Counters) ObserveStatus(code int) {
	c.RequestsTotal.Add(1)
	class := code / 100
	if class >= 0 && class < len(c.statusClasses) {
		c.statusClasses[class].Add(1)
	}
}

// StatusClass returns the counter for one HTTP class (2 → 2xx, … 5 → 5xx).
func (c *Counters) StatusClass(class int) int64 {
	if class < 0 || class >= len(c.statusClasses) {
		return 0
	}
	return c.statusClasses[class].Load()
}

// ObserveFailover implements proxy.Observer.
func (c *Counters) ObserveFailover(string) { c.Failovers.Add(1) }

// ObserveUpstreamTimeout implements proxy.Observer.
func (c *Counters) ObserveUpstreamTimeout(string) { c.UpstreamTimeouts.Add(1) }

// ObserveUpstreamError implements proxy.Observer.
func (c *Counters) ObserveUpstreamError(string) { c.UpstreamErrors.Add(1) }

// ObserveDuration records a request duration into the route histogram.
func (c *Counters) ObserveDuration(route string, seconds float64) {
	if c.Histograms != nil {
		c.Histograms.Observe(route, seconds)
	}
}

// ObserveRateLimitDeny records a 429 (either algorithm).
func (c *Counters) ObserveRateLimitDeny() { c.LimiterDeny.Add(1) }

// ObserveAuthFailure records a rejected identity.
func (c *Counters) ObserveAuthFailure() { c.AuthFailures.Add(1) }

// ObserveRedisError records limiter/backend Redis failures.
func (c *Counters) ObserveRedisError() { c.RedisErrors.Add(1) }

// Handler serves the counters in Prometheus text format. It renders
// lazily from atomics, with no registry, no external client library. The
// sink may be nil, in which case event pipeline counters read zero.
func (c *Counters) Handler(sink *Sink) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var b strings.Builder

		var dropped, emitted int64
		if sink != nil {
			dropped, emitted = sink.Dropped(), sink.Emitted()
		}

		writeCounter := func(name, help string, v int64) {
			fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s counter\n%s %d\n", name, help, name, name, v)
		}

		writeCounter("edge_gateway_requests_total", "Total requests handled.", c.RequestsTotal.Load())
		for class := 2; class <= 5; class++ {
			writeCounter(fmt.Sprintf("edge_gateway_responses_%dxx_total", class),
				fmt.Sprintf("Responses with %dxx status.", class), c.statusClasses[class].Load())
		}
		writeCounter("edge_gateway_rate_limited_total", "Requests rejected by the rate limiter.", c.RateLimited.Load())
		writeCounter("edge_gateway_auth_failures_total", "Requests rejected by tenant auth.", c.AuthFailures.Load())
		writeCounter("edge_gateway_failovers_total", "Requests served by a backup upstream.", c.Failovers.Load())
		writeCounter("edge_gateway_upstream_timeouts_total", "Upstream requests that hit the deadline.", c.UpstreamTimeouts.Load())
		writeCounter("edge_gateway_upstream_errors_total", "Upstream transport errors.", c.UpstreamErrors.Load())
		writeCounter("edge_gateway_redis_errors_total", "Redis errors on the limiter path.", c.RedisErrors.Load())
		writeCounter("edge_gateway_events_dropped_total", "Access-log entries dropped on overflow.", dropped)
		writeCounter("edge_gateway_events_emitted_total", "Access-log entries accepted.", emitted)

		if c.Histograms != nil {
			c.Histograms.WritePrometheus(&b, "edge_gateway_request_duration_seconds")
		}

		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.Header().Set("Content-Length", strconv.Itoa(b.Len()))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(b.String()))
	})
}
