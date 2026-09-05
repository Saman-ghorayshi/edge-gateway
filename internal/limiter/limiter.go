// Package limiter implements distributed rate limiting on top of Redis.
//
// Every algorithm here is a single Lua script: the check-and-decrement is
// atomic on the Redis server, which is the only way to stay correct when
// several gateway instances race on the same counter over a high-latency
// link. Optimistic compare-and-swap loops fall apart as RTT grows; a
// script does not.
//
// Two algorithms ship:
//
//   - TokenBucket: classic refill bucket. Good for steady per-tenant
//     throughput limits ("50 req/s sustained, 200 burst"). Capacity,
//     refill rate and key TTL are per-call parameters, because every
//     tenant carries its own limits from the configuration store.
//   - SlidingWindow: exact sliding window over a sorted set. Good for
//     hard ceilings ("no more than 100 events in any 1 minute").
//
// Both read the Redis server clock when the caller passes now<=0, giving
// a fleet of gateways one shared time source immune to host clock skew.
package limiter

import (
	_ "embed"
	"fmt"
	"strconv"
	"time"
)

//go:embed scripts/tokenbucket.lua
var tokenBucketScript string

//go:embed scripts/slidingwindow.lua
var slidingWindowScript string

// Decision is the outcome of one limiter check. It carries everything
// needed to set standard rate-limit response headers.
type Decision struct {
	// Allowed is true when the caller may proceed.
	Allowed bool
	// Remaining is how many units the caller may still spend in the
	// current period (tokens left in the bucket / events left in window).
	Remaining int64
	// Limit is the configured ceiling (bucket capacity / window limit).
	Limit int64
	// RetryAfter is how long until a retry could succeed. Zero when allowed.
	RetryAfter time.Duration
	// ResetAfter is how long until the budget is fully restored.
	ResetAfter time.Duration
}

// BucketSpec parameterizes one token-bucket check: capacity tokens up
// front, refilled continuously at RatePerSec, keys expiring after TTL.
// TTL <= 0 means "derive a sane expiry" (twice the full refill time,
// floored at one minute) so idle buckets are garbage-collected.
type BucketSpec struct {
	Capacity   int64
	RatePerSec float64
	TTL        time.Duration
}

// DefaultTTL returns the effective key expiry for a spec.
func (s BucketSpec) DefaultTTL() time.Duration {
	if s.TTL > 0 {
		return s.TTL
	}
	if s.RatePerSec <= 0 {
		return time.Minute
	}
	refill := time.Duration(float64(s.Capacity) / s.RatePerSec * float64(time.Second))
	ttl := 2 * refill
	if ttl < time.Minute {
		ttl = time.Minute
	}
	return ttl
}

// WindowSpec parameterizes one sliding-window check.
type WindowSpec struct {
	Limit  int64
	Window time.Duration
}

// redisInt converts one element of a Lua reply (int64 or bulk string,
// depending on server version and client decoding) to int64.
func redisInt(v any) (int64, error) {
	switch n := v.(type) {
	case int64:
		return n, nil
	case int:
		return int64(n), nil
	case string:
		return strconv.ParseInt(n, 10, 64)
	default:
		return 0, fmt.Errorf("limiter: unexpected redis reply type %T (%v)", v, v)
	}
}

// parseReply decodes the {allowed, ...} table returned by the scripts.
func parseReply(reply any, wantLen int) ([]int64, error) {
	vals, ok := reply.([]any)
	if !ok {
		return nil, fmt.Errorf("limiter: expected reply table, got %T", reply)
	}
	if len(vals) != wantLen {
		return nil, fmt.Errorf("limiter: expected %d reply fields, got %d", wantLen, len(vals))
	}
	out := make([]int64, wantLen)
	for i, v := range vals {
		n, err := redisInt(v)
		if err != nil {
			return nil, fmt.Errorf("limiter: field %d: %w", i, err)
		}
		out[i] = n
	}
	return out, nil
}

// nowMilli is the injectable clock. The zero implementation returns 0,
// which instructs the Lua scripts to read the Redis server clock; tests
// inject a deterministic fake clock.
type nowMilli func() int64

func serverClock() int64 { return 0 }
