// Package proxy implements the failover reverse proxy: requests are
// matched against route table entries (longest path prefix wins) and
// forwarded to an ordered list of upstream targets, primary first,
// backup second, with health-aware ordering and safe retries.
//
// Failure semantics on a flaky backhaul:
//
//   - Transport errors (refused, reset, dial timeout) are retryable: the
//     request moves to the next target, provided the body was buffered
//     small enough to rewind. Live traffic failures feed the health
//     checker's breakers passively.
//   - Upstream timeouts (the per-request context deadline elapsed) are
//     terminal: the client has already waited the full budget, so we
//     return 504 immediately instead of doubling the wait on the backup.
//   - Bodies larger than the retry limit stream through untouched and are
//     attempted exactly once.
package proxy

import (
	"bufio"
	"bytes"
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Saman-ghorayshi/edge-gateway/internal/problem"
	"github.com/Saman-ghorayshi/edge-gateway/internal/transport"
)

// Route is one proxied entry of the route table.
type Route struct { // Name is a stable identifier for logs and metrics (e.g. "payments").
	Name string
	// PathPrefix is matched against the request path; the longest prefix
	// in the table wins.
	PathPrefix string
	// PrimaryURL is the preferred upstream, e.g. http://up-a:9000.
	PrimaryURL string
	// BackupURL is the failover upstream; empty disables failover.
	BackupURL string
	// Timeout overrides the gateway-wide request deadline for this route.
	Timeout time.Duration
	// StripPrefix removes PathPrefix from the forwarded path.
	StripPrefix bool
}

// TargetRef names one upstream endpoint of a route. Names follow the
// "<route>-primary" / "<route>-backup" convention and are shared with the
// health checker, which is keyed by the same names.
type TargetRef struct {
	Name string
	URL  string
}

// Targets returns the route's upstreams in preference order.
func (rt Route) Targets() []TargetRef {
	out := make([]TargetRef, 0, 2)
	if rt.PrimaryURL != "" {
		out = append(out, TargetRef{Name: rt.Name + "-primary", URL: rt.PrimaryURL})
	}
	if rt.BackupURL != "" {
		out = append(out, TargetRef{Name: rt.Name + "-backup", URL: rt.BackupURL})
	}
	return out
}

// Config holds the proxy-wide knobs.
type Config struct {
	// RequestTimeout is the default per-request upstream deadline.
	RequestTimeout time.Duration
	// BodyRetryLimit is the largest request body buffered for failover
	// retries. Larger bodies stream through and are attempted once.
	BodyRetryLimit int64
	// Transport tuning for upstream connections.
	Transport transport.Config
	// UpstreamCAs optionally pins the CA pool for https upstreams. When
	// nil, upstream TLS verification uses the system roots.
	UpstreamCAs *x509.CertPool
}

// Defaults returns production defaults.
func Defaults() Config {
	return Config{
		RequestTimeout: 30 * time.Second,
		BodyRetryLimit: 1 << 20, // 1 MiB
		Transport:      transport.Defaults(),
	}
}

func (c Config) withDefaults() Config {
	d := Defaults()
	if c.RequestTimeout <= 0 {
		c.RequestTimeout = d.RequestTimeout
	}
	if c.BodyRetryLimit <= 0 {
		c.BodyRetryLimit = d.BodyRetryLimit
	}
	return c
}

// HealthSink is the proxy's view of the health checker. Implemented by
// *health.Checker; kept as an interface so tests can stub it and to avoid
// an import cycle.
type HealthSink interface {
	// Alive reports whether the named target is in rotation.
	Alive(name string) bool
	// ReportResult feeds a passive observation from live traffic.
	ReportResult(name string, ok bool)
}

// Observer receives proxy events for the metrics pipeline. Nil observers
// are replaced with a no-op.
type Observer interface {
	ObserveFailover(route string)
	ObserveUpstreamTimeout(route string)
	ObserveUpstreamError(route string)
	// ObserveDuration records one proxied request's total duration for
	// the resolved route (seconds), feeding the latency histograms.
	ObserveDuration(route string, seconds float64)
}

type noopObserver struct{}

func (noopObserver) ObserveFailover(string)                  {}
func (noopObserver) ObserveUpstreamTimeout(string)           {}
func (noopObserver) ObserveUpstreamError(string)             {}
func (noopObserver) ObserveDuration(string, float64)         {}

// FailoverProxy is an http.Handler.
type FailoverProxy struct {
	cfg      Config
	health   HealthSink
	observer Observer
	logger   *slog.Logger
	bufPool  *transport.Pool

	mu      sync.RWMutex
	routes  []Route // sorted longest-prefix first
	targets map[string]*targetProxy

	stopOnce sync.Once
}

// targetProxy is a cached ReverseProxy bound to one upstream URL and one
// (prefix, strip) pair. Each instance owns its own http.Transport: a dead
// primary exhausting its connection pool must not affect the backup's.
type targetProxy struct {
	rp *httputil.ReverseProxy
	tr *http.Transport
}

// New creates a proxy. Routes are registered via SetRoutes; serving with
// no routes answers 404.
func New(cfg Config, hs HealthSink, obs Observer, logger *slog.Logger) (*FailoverProxy, error) {
	if hs == nil {
		return nil, fmt.Errorf("proxy: nil health sink")
	}
	if logger == nil {
		logger = slog.Default()
	}
	if obs == nil {
		obs = noopObserver{}
	}
	return &FailoverProxy{
		cfg:      cfg.withDefaults(),
		health:   hs,
		observer: obs,
		logger:   logger,
		bufPool:  transport.NewPool(),
		targets:  make(map[string]*targetProxy),
	}, nil
}

// SetRoutes atomically replaces the route table. Called by the registry
// on every config refresh.
func (fp *FailoverProxy) SetRoutes(routes []Route) {
	sorted := make([]Route, len(routes))
	copy(sorted, routes)
	// Longest prefix wins; ties broken lexicographically for determinism.
	for i := range sorted {
		if sorted[i].PathPrefix == "" {
			sorted[i].PathPrefix = "/"
		}
	}
	for i := 1; i < len(sorted); i++ {
		for j := i; j > 0 && len(sorted[j].PathPrefix) > len(sorted[j-1].PathPrefix); j-- {
			sorted[j], sorted[j-1] = sorted[j-1], sorted[j]
		}
	}

	fp.mu.Lock()
	fp.routes = sorted
	fp.mu.Unlock()
}

// Routes returns the current table (for /readyz diagnostics).
func (fp *FailoverProxy) Routes() []Route {
	fp.mu.RLock()
	defer fp.mu.RUnlock()
	out := make([]Route, len(fp.routes))
	copy(out, fp.routes)
	return out
}

// Resolve matches a request path to a route by longest prefix.
func (fp *FailoverProxy) Resolve(path string) (Route, bool) {
	fp.mu.RLock()
	defer fp.mu.RUnlock()
	for _, rt := range fp.routes {
		if matchPrefix(rt.PathPrefix, path) {
			return rt, true
		}
	}
	return Route{}, false
}

// matchPrefix is true when path starts with prefix. A prefix of "/" or
// "" matches everything.
func matchPrefix(prefix, path string) bool {
	if prefix == "/" || prefix == "" {
		return true
	}
	if !strings.HasPrefix(path, prefix) {
		return false
	}
	// "/api" must not match "/apiv2"; require the next char to be "/" or
	// the end of the path.
	rest := path[len(prefix):]
	return rest == "" || strings.HasPrefix(rest, "/")
}

// Stop releases idle upstream connections. Safe to call once.
func (fp *FailoverProxy) Stop() {
	fp.stopOnce.Do(func() {
		fp.mu.RLock()
		defer fp.mu.RUnlock()
		for _, tp := range fp.targets {
			tp.tr.CloseIdleConnections()
		}
	})
}

// orderTargets returns healthy targets first, unhealthy targets appended
// as a last resort: when everything is marked down we still try, because
// stale health state must not become a self-fulfilling outage.
func (fp *FailoverProxy) orderTargets(rt Route) []TargetRef {
	all := rt.Targets()
	up := make([]TargetRef, 0, len(all))
	down := make([]TargetRef, 0, len(all))
	for _, t := range all {
		if fp.health.Alive(t.Name) {
			up = append(up, t)
		} else {
			down = append(down, t)
		}
	}
	return append(up, down...)
}

// ServeHTTP resolves the route, prepares the body for possible failover,
// and attempts targets in health-aware order.
func (fp *FailoverProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	var route string
	defer func() {
		// The proxy records per-route latency itself: a child handler's
		// r.WithContext does not propagate back to this caller's context,
		// so downstream middleware cannot know the resolved route.
		if route != "" {
			fp.observer.ObserveDuration(route, time.Since(start).Seconds())
		}
	}()

	rt, ok := fp.Resolve(r.URL.Path)
	if !ok {
		problem.Write(w, r, problem.NotFound(r.URL.Path))
		return
	}
	route = rt.Name
	// Attribute the response (and the access-log entry) to the route;
	// set before any write so it lands in the client-visible headers.
	w.Header().Set("X-GW-Route", rt.Name)

	prep := fp.prepareBody(r)
	if prep.err != nil {
		fp.logger.Warn("proxy: request body unreadable",
			"route", rt.Name, "error", prep.err)
		problem.Write(w, r, problem.New(http.StatusBadRequest, "body-read-error",
			"Bad Request", "the request body could not be read before forwarding"))
		return
	}

	deadline := rt.Timeout
	if deadline <= 0 {
		deadline = fp.cfg.RequestTimeout
	}

	order := fp.orderTargets(rt)
	lastErr := error(nil)
	lastTarget := ""

attemptLoop:
	for attempt, tgt := range order {
		st := &attemptState{}
		aw := &attemptWriter{ResponseWriter: w, st: st}

		attemptCtx, cancel := context.WithTimeout(r.Context(), deadline)
		outReq := r.Clone(attemptCtx)
		prep.apply(outReq)

		tp, terr := fp.targetProxyFor(tgt.URL, rt.PathPrefix, rt.StripPrefix)
		if terr != nil {
			cancel()
			fp.logger.Error("proxy: bad upstream URL in route table",
				"route", rt.Name, "target", tgt.Name, "url", tgt.URL, "error", terr)
			lastErr, lastTarget = terr, tgt.Name
			continue
		}

		tp.rp.ServeHTTP(aw, outReq)
		cancel()

		err := st.failure()
		if err == nil {
			fp.health.ReportResult(tgt.Name, true)
			if attempt > 0 {
				fp.observer.ObserveFailover(rt.Name)
				fp.logger.Warn("proxy: request served by failover target",
					"route", rt.Name, "target", tgt.Name, "attempt", attempt)
			}
			return
		}

		// The response may have started before the failure surfaced
		// (mid-stream drop). Nothing can be written or retried then.
		if aw.started.Load() {
			fp.logger.Warn("proxy: upstream failed mid-response",
				"route", rt.Name, "target", tgt.Name, "error", err)
			return
		}

		switch classify(err) {
		case failClientAbort:
			// The client walked away; the health of the upstream tells us
			// nothing and any response would go nowhere.
			return

		case failTimeout:
			fp.health.ReportResult(tgt.Name, false)
			fp.observer.ObserveUpstreamTimeout(rt.Name)
			fp.logger.Warn("proxy: upstream timeout",
				"route", rt.Name, "target", tgt.Name,
				"deadline", deadline.String(), "error", err)
			problem.Write(w, r, problem.UpstreamTimeout(deadline.String()))
			return

		default: // failTransport
			fp.health.ReportResult(tgt.Name, false)
			fp.observer.ObserveUpstreamError(rt.Name)
			lastErr, lastTarget = err, tgt.Name
			fp.logger.Warn("proxy: upstream transport error",
				"route", rt.Name, "target", tgt.Name,
				"attempt", attempt, "error", err)

			// A body that cannot be rewound cannot be replayed against
			// another target: stop here and report the failure. (A plain
			// `break` would only leave the switch, hence the label.)
			if !prep.retryable {
				break attemptLoop
			}
			// Loop to the next target; prep.apply rewinds the buffered body.
		}
	}

	if lastErr == nil {
		// Unreachable in practice (every loop exit writes something), but
		// keep the response contract airtight.
		lastErr = errors.New("no upstream attempt succeeded")
		lastTarget = "none"
	}
	problem.Write(w, r, problem.BadGateway(
		fmt.Sprintf("upstream %q could not serve the request: %v", lastTarget, lastErr)))
}

// targetProxyFor builds (once) and returns the ReverseProxy for an
// upstream URL with a given prefix/strip configuration.
func (fp *FailoverProxy) targetProxyFor(rawURL, prefix string, strip bool) (*targetProxy, error) {
	key := rawURL + "|" + prefix + "|" + fmt.Sprintf("%t", strip)

	fp.mu.RLock()
	tp, hit := fp.targets[key]
	fp.mu.RUnlock()
	if hit {
		return tp, nil
	}

	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("parse upstream URL %q: %w", rawURL, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("upstream URL %q must be http or https", rawURL)
	}

	tr := transport.New(fp.cfg.Transport)
	if u.Scheme == "https" {
		tr.TLSClientConfig = transport.TLSToUpstream(fp.cfg.UpstreamCAs, "", 0)
	}

	tp = &targetProxy{rp: fp.newReverseProxy(u, prefix, strip), tr: tr}
	tp.rp.Transport = tr

	fp.mu.Lock()
	defer fp.mu.Unlock()
	if existing, hit := fp.targets[key]; hit {
		return existing, nil // lost a build race; keep one instance
	}
	fp.targets[key] = tp
	return tp, nil
}

// newReverseProxy wires the rewrite hook. hop-by-hop headers are removed
// by ReverseProxy itself; we handle prefix stripping, forwarding headers
// and request-id propagation.
func (fp *FailoverProxy) newReverseProxy(target *url.URL, prefix string, strip bool) *httputil.ReverseProxy {
	return &httputil.ReverseProxy{
		// Flush after every write: chunked and SSE responses stream to the
		// client immediately, so a slow uplink never accumulates a queue
		// inside the gateway (no bufferbloat).
		FlushInterval: -1,
		Rewrite: func(pr *httputil.ProxyRequest) {
			outPath := pr.In.URL.Path
			if strip {
				outPath = strings.TrimPrefix(outPath, prefix)
				if outPath == "" {
					outPath = "/"
				}
			}
			// SetURL joins the (possibly stripped) incoming path with the
			// target's base path and points the outbound Host at the target.
			pr.Out.URL.Path = outPath
			pr.SetURL(target)
			pr.SetXForwarded()

			// The gateway's tenant credentials must not leak upstream:
			// X-API-Key authenticates the client to the gateway, and the
			// gateway consumes Bearer tokens itself. Upstreams that need
			// their own credentials should use a service-to-service token.
			pr.Out.Header.Del("X-API-Key")
			pr.Out.Header.Del("Authorization")

			// Correlation id must survive the hop; upstreams log with it.
			if rid := pr.In.Header.Get("X-Request-ID"); rid != "" {
				pr.Out.Header.Set("X-Request-ID", rid)
			}
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			// Record the failure on this attempt's state instead of
			// writing here: the failover loop decides between retrying
			// the next target and writing a final problem response. The
			// state rides on the ResponseWriter we handed ServeHTTP.
			if aw, ok := w.(*attemptWriter); ok && aw.st != nil {
				aw.st.fail(err)
				return
			}
			// Defensive fallback: no attempt state (misuse); respond safely.
			problem.Write(w, r, problem.BadGateway(err.Error()))
		},
	}
}

// failureClass buckets upstream errors for retry decisions.
type failureClass int

const (
	failTransport failureClass = iota
	failTimeout
	failClientAbort
)

// classify inspects the error chain returned by the reverse proxy.
func classify(err error) failureClass {
	if errors.Is(err, context.Canceled) {
		return failClientAbort
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return failTimeout
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return failTimeout
	}
	return failTransport
}

// attemptState carries the transport error of one upstream attempt from
// the proxy's ErrorHandler back to the failover loop.
type attemptState struct {
	mu  sync.Mutex
	err error
}

func (a *attemptState) fail(err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.err == nil {
		a.err = err
	}
}

func (a *attemptState) failure() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.err
}

// attemptWriter tracks whether the response committed (headers sent), so
// a mid-stream failure is never mistaken for a retryable pre-response
// error. It also carries the attemptState: ReverseProxy's ErrorHandler
// hands back the ResponseWriter we gave it, which is the one handle that
// is guaranteed to reach our loop regardless of which request object the
// error is reported against.
type attemptWriter struct {
	http.ResponseWriter
	st      *attemptState
	started atomic.Bool
}

func (aw *attemptWriter) WriteHeader(code int) {
	aw.started.Store(true)
	aw.ResponseWriter.WriteHeader(code)
}

func (aw *attemptWriter) Write(b []byte) (int, error) {
	aw.started.Store(true)
	return aw.ResponseWriter.Write(b)
}

func (aw *attemptWriter) Flush() {
	if f, ok := aw.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (aw *attemptWriter) Hijack() (conn net.Conn, rw *bufio.ReadWriter, err error) {
	hj, ok := aw.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, errors.New("proxy: underlying response writer is not a Hijacker")
	}
	// An upgraded connection (WebSocket and friends) leaves the HTTP
	// world: the failover loop must treat it as committed from here on,
	// exactly like a response whose headers were already sent.
	aw.started.Store(true)
	return hj.Hijack()
}

// preparedBody is the outcome of body preparation for failover safety.
type preparedBody struct {
	err       error
	retryable bool
	data      []byte // valid when retryable

	// apply configures an outbound request for one attempt: fresh body
	// reader, rewound to the start on every call.
	apply func(req *http.Request)
}

// prepareBody buffers the request body up to cfg.BodyRetryLimit so a
// failed attempt can rewind and replay it against the backup. Larger
// bodies (or chunked monsters) pass through as non-retryable streams:
// a gateway must not spool unbounded client uploads into memory.
func (fp *FailoverProxy) prepareBody(r *http.Request) preparedBody {
	limit := fp.cfg.BodyRetryLimit

	// Fast path: known-oversize bodies are streamed without buffering.
	if r.Body == nil || r.Body == http.NoBody {
		return preparedBody{
			retryable: true,
			apply: func(req *http.Request) {
				req.Body = http.NoBody
				req.ContentLength = 0
			},
		}
	}
	if r.ContentLength > limit {
		return preparedBody{
			retryable: false,
			apply:     func(req *http.Request) { req.Body = r.Body },
		}
	}

	// Read up to limit+1 bytes into a reusable 32 KiB chunk. Buffer growth
	// is bounded by the retry limit, and the chunk returns to the pool.
	maxRead := limit + 1
	chunk := fp.bufPool.Get()
	defer fp.bufPool.Put(chunk)

	var buf bytes.Buffer
	for buf.Len() < int(maxRead) {
		n, rerr := r.Body.Read(*chunk)
		if n > 0 {
			buf.Write((*chunk)[:n])
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return preparedBody{err: fmt.Errorf("read request body: %w", rerr)}
		}
	}

	if int64(buf.Len()) > limit {
		// Over the limit: forward everything we buffered plus the rest of
		// the stream, exactly once.
		prefix := buf.Bytes()
		return preparedBody{
			retryable: false,
			apply: func(req *http.Request) {
				req.Body = io.NopCloser(io.MultiReader(bytes.NewReader(prefix), r.Body))
			},
		}
	}

	data := make([]byte, buf.Len())
	copy(data, buf.Bytes())
	return preparedBody{
		retryable: true,
		data:      data,
		apply: func(req *http.Request) {
			req.Body = io.NopCloser(bytes.NewReader(data))
			req.GetBody = func() (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(data)), nil
			}
			// After buffering, the length is known exactly, including the
			// chunked-upload case (-1) the client may have sent.
			req.ContentLength = int64(len(data))
		},
	}
}
