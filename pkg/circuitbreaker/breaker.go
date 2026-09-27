// Package circuitbreaker implements the classic three-state circuit
// breaker pattern for Go: closed (traffic flows), open (traffic is
// refused while the downstream gets time to recover), and half-open
// (a single probe decides whether to restore traffic).
//
// A breaker protects callers from hammering a dependency that is already
// failing: after FailureThreshold consecutive failures the breaker opens
// and calls are rejected instantly for the cooldown period. After the
// cooldown one probe call is allowed through (half-open); if the probe
// succeeds the required number of times the breaker closes again, and a
// single failure reopens it.
//
// Typical use around a network call:
//
//	br := circuitbreaker.New(circuitbreaker.Defaults())
//	...
//	if !br.Allow() {
//	    return ErrDownstreamUnavailable
//	}
//	err := callDownstream()
//	if err != nil {
//	    br.RecordFailure()
//	    return err
//	}
//	br.RecordSuccess()
//	return nil
//
// All methods are safe for concurrent use.
package circuitbreaker

import (
	"fmt"
	"sync"
	"time"
)

// State is the current state of the breaker.
type State string

const (
	// Closed means traffic flows normally. Failures are counted.
	Closed State = "closed"
	// Open means the dependency is presumed down: Allow returns false
	// until the cooldown elapses.
	Open State = "open"
	// HalfOpen means the cooldown has elapsed and one probe call is
	// being allowed through to test the dependency.
	HalfOpen State = "half-open"
)

// Config carries the breaker's thresholds. Zero fields are replaced
// with Defaults.
type Config struct {
	// FailureThreshold: consecutive failures (while closed) needed to
	// trip the breaker open.
	FailureThreshold int
	// SuccessThreshold: consecutive successes (while half-open) needed
	// to close the breaker again.
	SuccessThreshold int
	// Cooldown: how long an open breaker refuses traffic before
	// allowing one probe through.
	Cooldown time.Duration
}

// Defaults returns conservative production values: trip after 5
// consecutive failures, recover after 2 clean probes, stay open for
// 30 seconds.
func Defaults() Config {
	return Config{
		FailureThreshold: 5,
		SuccessThreshold: 2,
		Cooldown:         30 * time.Second,
	}
}

func (c Config) withDefaults() Config {
	d := Defaults()
	if c.FailureThreshold <= 0 {
		c.FailureThreshold = d.FailureThreshold
	}
	if c.SuccessThreshold <= 0 {
		c.SuccessThreshold = d.SuccessThreshold
	}
	if c.Cooldown <= 0 {
		c.Cooldown = d.Cooldown
	}
	return c
}

// Breaker is a three-state circuit breaker. Create one per downstream
// dependency (per upstream host, per queue, per cache...) with New.
type Breaker struct {
	cfg Config

	mu               sync.Mutex
	state            State
	consecFailures   int
	consecSuccesses  int
	openedAt         time.Time
	probeInFlight    bool
	now              func() time.Time

	// trips counts how many times the breaker transitioned to open,
	// exposed for metrics.
	trips int
}

// New builds a breaker with the given config (zero fields defaulted).
func New(cfg Config) *Breaker {
	return &Breaker{
		cfg:   cfg.withDefaults(),
		state: Closed,
		now:   time.Now,
	}
}

// SetClock overrides the time source (tests only). Passing nil restores
// the wall clock.
func (b *Breaker) SetClock(now func() time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if now == nil {
		b.now = time.Now
		return
	}
	b.now = now
}

// Allow reports whether a call may proceed. When it returns true the
// caller MUST eventually call exactly one of RecordSuccess or
// RecordFailure; unrecorded probes stall half-open recovery (the
// inFlight guard refuses further probes until a result lands).
func (b *Breaker) Allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	switch b.state {
	case Closed:
		return true

	case Open:
		if b.now().Sub(b.openedAt) >= b.cfg.Cooldown {
			// Cooldown elapsed: become half-open and admit one probe.
			b.state = HalfOpen
			b.consecSuccesses = 0
			b.probeInFlight = true
			return true
		}
		return false

	case HalfOpen:
		// One probe at a time: everyone else is refused while the
		// probe result is pending.
		if !b.probeInFlight {
			b.probeInFlight = true
			return true
		}
		return false

	default:
		// Unreachable; treat as closed to fail open rather than wedge.
		return true
	}
}

// RecordSuccess records one successful call.
func (b *Breaker) RecordSuccess() {
	b.mu.Lock()
	defer b.mu.Unlock()

	switch b.state {
	case Closed:
		b.consecFailures = 0

	case HalfOpen:
		b.probeInFlight = false
		b.consecSuccesses++
		if b.consecSuccesses >= b.cfg.SuccessThreshold {
			b.state = Closed
			b.consecFailures = 0
			b.consecSuccesses = 0
		}
	}
}

// RecordFailure records one failed call.
func (b *Breaker) RecordFailure() {
	b.mu.Lock()
	defer b.mu.Unlock()

	switch b.state {
	case Closed:
		b.consecFailures++
		if b.consecFailures >= b.cfg.FailureThreshold {
			b.tripLocked()
		}

	case HalfOpen:
		// A failed probe is proof the dependency is still down: reopen
		// immediately and restart the cooldown.
		b.tripLocked()
	}
}

func (b *Breaker) tripLocked() {
	b.state = Open
	b.openedAt = b.now()
	b.consecFailures = 0
	b.consecSuccesses = 0
	b.probeInFlight = false
	b.trips++
}

// State returns the current state.
func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.transitionLocked()
}

// Trips reports how many times the breaker has opened, for metrics.
func (b *Breaker) Trips() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.trips
}

// Reset returns the breaker to closed with all counters cleared.
func (b *Breaker) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.state = Closed
	b.consecFailures = 0
	b.consecSuccesses = 0
	b.probeInFlight = false
}

// transitionLocked re-evaluates the state against the cooldown so State()
// reflects half-open transitions that elapsed without a call.
func (b *Breaker) transitionLocked() State {
	if b.state == Open && b.now().Sub(b.openedAt) >= b.cfg.Cooldown {
		b.state = HalfOpen
		b.consecSuccesses = 0
		b.probeInFlight = false
	}
	return b.state
}

// String renders the breaker state for logs.
func (s State) String() string { return string(s) }

// ErrOpen is returned by helpers that wrap Allow as an error check.
var ErrOpen = fmt.Errorf("circuitbreaker: circuit is open")
