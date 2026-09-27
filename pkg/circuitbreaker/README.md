# circuitbreaker

A small, dependency-free, race-detector-clean implementation of the
three-state circuit breaker pattern for Go. Extracted from
[edge-gateway](https://github.com/Saman-ghorayshi/edge-gateway), where
the same idea (in probe form) guards upstream failover.

```bash
go get github.com/Saman-ghorayshi/edge-gateway/pkg/circuitbreaker
```

## The state machine

```
            failures >= threshold
   ┌────────────────────────────────────┐
   │                                    ▼
CLOSED ◄──── N successes ──── HALF-OPEN ──── probe fails ────► OPEN
   ▲                        │  ▲                              │
   └────────────────────────┘  └──── cooldown elapsed ──────────┘
        (probe succeeds)            (one probe admitted)
```

- **Closed** — traffic flows. Consecutive failures are counted.
- **Open** — `Allow()` refuses instantly, giving a struggling dependency
  time to recover. No retries, no queue, no pile-up.
- **Half-open** — after the cooldown, exactly **one** probe call is
  admitted; every other caller is still refused until the probe lands.
  `SuccessThreshold` consecutive clean probes close the breaker; a
  single failed probe reopens it and restarts the cooldown.

## Usage

```go
br := circuitbreaker.New(circuitbreaker.Config{
    FailureThreshold: 5,
    SuccessThreshold: 2,
    Cooldown:         30 * time.Second,
})

if !br.Allow() {
    return ErrDownstreamUnavailable // fail fast; do not queue
}
err := callDownstream(ctx)
if err != nil {
    br.RecordFailure()
    return err
}
br.RecordSuccess()
return nil
```

Contract: a `true` from `Allow()` must be followed by exactly one
`RecordSuccess`/`RecordFailure`. Unrecorded probes hold the half-open
gate (by design: a lost probe is indistinguishable from a hanging one).

## Design notes

- **Zero dependencies.** One mutex, a handful of ints, injectable clock.
- **Race-detector clean** under full concurrency (see the test suite).
- **Injectable clock** (`SetClock`) for deterministic tests; production
  code never touches it.
- **Trips counter** exposed for metrics/exporters.

## Why not just retry?

Retries answer "is the dependency back yet?" by hitting it, which is
exactly what you must not do while it is drowning. The breaker answers
that question with a wall clock and one probe.
