package circuitbreaker

import (
	"sync"
	"testing"
	"time"
)

func newTestBreaker(failThreshold, successThreshold int, cooldown time.Duration) (*Breaker, *time.Time) {
	b := New(Config{
		FailureThreshold: failThreshold,
		SuccessThreshold: successThreshold,
		Cooldown:         cooldown,
	})
	t := time.Now()
	b.SetClock(func() time.Time { return t })
	return b, &t
}

func TestTripsOpenAfterConsecutiveFailures(t *testing.T) {
	b, _ := newTestBreaker(3, 2, time.Minute)

	for i := 0; i < 2; i++ {
		if !b.Allow() {
			t.Fatal("closed breaker must allow")
		}
		b.RecordFailure()
	}
	if b.State() != Closed {
		t.Fatalf("state = %v after %d failures, want closed", b.State(), 2)
	}

	b.Allow()
	b.RecordFailure() // third consecutive
	if b.State() != Open {
		t.Fatalf("state = %v, want open after threshold", b.State())
	}
	if b.Trips() != 1 {
		t.Fatalf("trips = %d, want 1", b.Trips())
	}
	if b.Allow() {
		t.Fatal("open breaker must refuse")
	}
}

func TestSuccessResetsFailureStreak(t *testing.T) {
	b, _ := newTestBreaker(3, 2, time.Minute)

	for i := 0; i < 2; i++ {
		b.Allow()
		b.RecordFailure()
	}
	b.Allow()
	b.RecordSuccess() // streak reset
	for i := 0; i < 2; i++ {
		b.Allow()
		b.RecordFailure()
	}
	if b.State() != Closed {
		t.Fatalf("state = %v, want closed (streak was reset)", b.State())
	}
}

func TestCooldownThenHalfOpenProbe(t *testing.T) {
	b, clock := newTestBreaker(1, 1, time.Second)

	b.Allow()
	b.RecordFailure() // trips open
	if b.Allow() {
		t.Fatal("open must refuse during cooldown")
	}

	// Advance the clock past the cooldown.
	*clock = clock.Add(2 * time.Second)

	if b.State() != HalfOpen {
		t.Fatalf("state = %v after cooldown, want half-open", b.State())
	}
	if !b.Allow() {
		t.Fatal("half-open must admit one probe")
	}
	if b.Allow() {
		t.Fatal("half-open must refuse a second concurrent call while the probe is pending")
	}

	b.RecordSuccess() // success threshold 1: closes
	if b.State() != Closed {
		t.Fatalf("state = %v after probe success, want closed", b.State())
	}
	if !b.Allow() {
		t.Fatal("closed again must allow")
	}
}

func TestFailedProbeReopens(t *testing.T) {
	b, clock := newTestBreaker(1, 2, time.Second)

	b.Allow()
	b.RecordFailure() // open
	*clock = clock.Add(2 * time.Second)

	if !b.Allow() {
		t.Fatal("probe should be admitted after cooldown")
	}
	b.RecordFailure() // probe failed: reopen

	if b.State() != Open {
		t.Fatalf("state = %v, want open after failed probe", b.State())
	}
	if b.Allow() {
		t.Fatal("reopened breaker must refuse (cooldown restarted)")
	}
	if b.Trips() != 2 {
		t.Fatalf("trips = %d, want 2", b.Trips())
	}
}

func TestPartialProbeSuccessesRequireThreshold(t *testing.T) {
	b, clock := newTestBreaker(1, 3, time.Second)

	b.Allow()
	b.RecordFailure() // open
	*clock = clock.Add(2 * time.Second)

	// Two good probes: still half-open (threshold 3).
	for i := 0; i < 2; i++ {
		if !b.Allow() {
			t.Fatalf("probe %d should be admitted sequentially", i+1)
		}
		b.RecordSuccess()
	}
	if b.State() != HalfOpen {
		t.Fatalf("state = %v after 2/3 successes, want half-open", b.State())
	}

	// Third success closes it.
	b.Allow()
	b.RecordSuccess()
	if b.State() != Closed {
		t.Fatalf("state = %v after 3/3 successes, want closed", b.State())
	}
}

func TestConcurrentUse(t *testing.T) {
	b, _ := newTestBreaker(10, 5, time.Millisecond)

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				if b.Allow() {
					if i%3 == 0 {
						b.RecordFailure()
					} else {
						b.RecordSuccess()
					}
				}
			}
		}()
	}
	wg.Wait()

	// Whatever the interleaving, the breaker must end in a legal state.
	switch b.State() {
	case Closed, Open, HalfOpen:
	default:
		t.Fatalf("illegal final state %v", b.State())
	}
}

func TestConfigDefaults(t *testing.T) {
	b := New(Config{})
	if b.cfg.FailureThreshold != 5 || b.cfg.SuccessThreshold != 2 || b.cfg.Cooldown != 30*time.Second {
		t.Fatalf("defaults not applied: %+v", b.cfg)
	}
	b.Reset()
	if b.State() != Closed || b.Trips() != 0 {
		t.Fatal("Reset must return to a pristine closed state")
	}
}
