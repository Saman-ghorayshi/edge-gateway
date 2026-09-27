// Package health implements active health checking of upstream targets.
//
// Each target gets one goroutine that probes on an interval (with jitter
// so a fleet of gateways does not stampede the upstream in lockstep).
// State transitions use hysteresis on both sides: N consecutive failures
// to go down, M consecutive passes to come back, which prevents flapping
// on a lossy link where one dropped probe must not eject a healthy
// upstream from rotation.
//
// The proxy also feeds passive observations (transport errors on real
// requests) into the same counters via ReportResult, so a target that
// starts failing under live traffic degrades before the next probe lands.
package health

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Saman-ghorayshi/edge-gateway/internal/transport"
)

// Config controls probe cadence and hysteresis thresholds.
type Config struct {
	// Interval between probes. Jitter of up to +20% is added per probe.
	Interval time.Duration
	// Timeout bounds each probe request.
	Timeout time.Duration
	// Path is appended to each target's base URL.
	Path string
	// FailThreshold: consecutive failures before a target is marked down.
	FailThreshold int32
	// PassThreshold: consecutive passes before a target is marked up again.
	PassThreshold int32
}

// Defaults returns conservative production values.
func Defaults() Config {
	return Config{
		Interval:      5 * time.Second,
		Timeout:       3 * time.Second,
		Path:          "/healthz",
		FailThreshold: 3,
		PassThreshold: 2,
	}
}

func (c Config) withDefaults() Config {
	d := Defaults()
	if c.Interval <= 0 {
		c.Interval = d.Interval
	}
	if c.Timeout <= 0 {
		c.Timeout = d.Timeout
	}
	if c.Path == "" {
		c.Path = d.Path
	}
	if c.FailThreshold <= 0 {
		c.FailThreshold = d.FailThreshold
	}
	if c.PassThreshold <= 0 {
		c.PassThreshold = d.PassThreshold
	}
	return c
}

// TargetSpec names one upstream to probe.
type TargetSpec struct {
	// Name is a stable identifier used in logs, metrics and /readyz.
	Name string
	// BaseURL is the scheme+host the probe is sent to, e.g. http://up:80.
	BaseURL string
}

// Status is a point-in-time snapshot of one target, safe to hand to
// handlers and diagnostics.
type Status struct {
	Name        string    `json:"name"`
	BaseURL     string    `json:"base_url"`
	Alive       bool      `json:"alive"`
	ConsecFails int32     `json:"consecutive_failures"`
	LastProbe   time.Time `json:"last_probe"`
	LastError   string    `json:"last_error,omitempty"`
}

// Checker owns the probe loop for a fixed set of targets.
type Checker struct {
	cfg     Config
	client  *http.Client
	logger  *slog.Logger
	targets []*target

	wg     sync.WaitGroup
	cancel context.CancelFunc
}

type target struct {
	spec TargetSpec

	alive     atomic.Bool
	fails     atomic.Int32
	passes    atomic.Int32
	lastProbe atomic.Int64 // unix millis
	lastErr   atomic.Pointer[string]
}

// New builds a Checker for the given targets. Targets start optimistically
// alive: on boot the first probe decides, and until then traffic is
// attempted rather than refused. Callers who dislike that can wait for
// the first Snapshot before serving.
func New(cfg Config, specs []TargetSpec, logger *slog.Logger) (*Checker, error) {
	if len(specs) == 0 {
		return nil, fmt.Errorf("health: at least one target is required")
	}
	if logger == nil {
		logger = slog.Default()
	}
	c := cfg.withDefaults()

	chk := &Checker{
		cfg:    c,
		client: transport.PingableClient(transport.Defaults(), c.Timeout),
		logger: logger,
	}
	for _, spec := range specs {
		if spec.Name == "" || spec.BaseURL == "" {
			chk.client.CloseIdleConnections()
			return nil, fmt.Errorf("health: target name and base URL are required")
		}
		t := &target{spec: spec}
		t.alive.Store(true)
		chk.targets = append(chk.targets, t)
	}
	return chk, nil
}

// Start launches one probe goroutine per target. It returns immediately;
// Stop waits for the goroutines to exit.
func (c *Checker) Start() {
	ctx, cancel := context.WithCancel(context.Background())
	c.cancel = cancel
	for _, t := range c.targets {
		c.wg.Add(1)
		go c.loop(ctx, t)
	}
}

// Stop terminates the probe loops and waits for them.
func (c *Checker) Stop() {
	if c.cancel == nil {
		return
	}
	c.cancel()
	c.wg.Wait()
	c.client.CloseIdleConnections()
}

// SameTargets reports whether the given specs describe exactly the set
// of targets this checker already probes (names and URLs, unordered).
// Config refreshes use it to skip rebuilds that would change nothing.
func (c *Checker) SameTargets(specs []TargetSpec) bool {
	if len(specs) != len(c.targets) {
		return false
	}
	have := make(map[string]string, len(c.targets))
	for _, t := range c.targets {
		have[t.spec.Name] = t.spec.BaseURL
	}
	for _, spec := range specs {
		if url, ok := have[spec.Name]; !ok || url != spec.BaseURL {
			return false
		}
	}
	return true
}

// Alive reports whether the named target is currently in rotation.
// Unknown targets report false.
func (c *Checker) Alive(name string) bool {
	for _, t := range c.targets {
		if t.spec.Name == name {
			return t.alive.Load()
		}
	}
	return false
}

// AliveCount returns how many of the given target names are healthy.
func (c *Checker) AliveCount(names []string) int {
	n := 0
	for _, name := range names {
		if c.Alive(name) {
			n++
		}
	}
	return n
}

// ReportResult feeds a passive observation from the request path into the
// hysteresis counters: ok=false counts like a failed probe, ok=true like
// a passed one. This is how live-traffic failures trip the breaker
// between probes.
func (c *Checker) ReportResult(name string, ok bool) {
	t := c.byName(name)
	if t == nil {
		return
	}
	c.apply(t, ok)
}

// Snapshot returns the state of every target, ready for /readyz.
func (c *Checker) Snapshot() []Status {
	out := make([]Status, 0, len(c.targets))
	for _, t := range c.targets {
		s := Status{
			Name:        t.spec.Name,
			BaseURL:     t.spec.BaseURL,
			Alive:       t.alive.Load(),
			ConsecFails: t.fails.Load(),
		}
		if ms := t.lastProbe.Load(); ms != 0 {
			s.LastProbe = time.UnixMilli(ms)
		}
		if p := t.lastErr.Load(); p != nil {
			s.LastError = *p
		}
		out = append(out, s)
	}
	return out
}

func (c *Checker) byName(name string) *target {
	for _, t := range c.targets {
		if t.spec.Name == name {
			return t
		}
	}
	return nil
}

// loop probes one target until the context is canceled. The sleep is
// interval + jitter so independent gateways do not probe in lockstep and
// a brief upstream hiccup does not align every probe with the failure.
func (c *Checker) loop(ctx context.Context, t *target) {
	defer c.wg.Done()

	jitter := func() time.Duration {
		return time.Duration(rand.Int63n(int64(c.cfg.Interval) / 5))
	}

	timer := time.NewTimer(jitter())
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}

		ok := c.probe(t)
		c.apply(t, ok)

		timer.Reset(c.cfg.Interval + jitter())
	}
}

// probe executes one active check. Any 2xx counts as healthy.
func (c *Checker) probe(t *target) bool {
	url := t.spec.BaseURL + c.cfg.Path

	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		c.record(t, false, fmt.Sprintf("build probe: %v", err))
		return false
	}
	req.Header.Set("User-Agent", "edge-gateway-health/1.0")
	req.Header.Set("Connection", "close")

	resp, err := c.client.Do(req)
	if err != nil {
		c.record(t, false, err.Error())
		return false
	}
	defer func() {
		// Drain a little so the connection can be reused by the next probe.
		_, _ = io.CopyN(io.Discard, resp.Body, 4096)
		_ = resp.Body.Close()
	}()

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		c.record(t, false, fmt.Sprintf("probe status %d", resp.StatusCode))
		return false
	}
	c.record(t, true, "")
	return true
}

func (c *Checker) record(t *target, ok bool, errMsg string) {
	t.lastProbe.Store(time.Now().UnixMilli())
	if ok {
		t.lastErr.Store(nil)
	} else {
		msg := errMsg
		t.lastErr.Store(&msg)
	}
}

// apply moves the hysteresis state machine one step and logs transitions.
func (c *Checker) apply(t *target, ok bool) {
	was := t.alive.Load()

	if ok {
		t.fails.Store(0)
		if passes := t.passes.Add(1); passes >= c.cfg.PassThreshold && !was {
			t.alive.Store(true)
			c.logger.Info("health: target recovered",
				"target", t.spec.Name, "url", t.spec.BaseURL)
		}
		return
	}

	t.passes.Store(0)
	if fails := t.fails.Add(1); fails >= c.cfg.FailThreshold && was {
		t.alive.Store(false)
		c.logger.Warn("health: target marked down",
			"target", t.spec.Name, "url", t.spec.BaseURL,
			"consecutive_failures", fails)
	}
}
