package limiter

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// TokenBucketLimiter is a distributed refill-bucket limiter. It is the
// workhorse for per-tenant throughput: capacity tokens up front (burst),
// refilled continuously at ratePerSec tokens per second.
type TokenBucketLimiter struct {
	client    redis.UniversalClient
	script    *redis.Script
	keyPrefix string
	capacity  int64
	ratePerSec float64
	ttl       time.Duration
	now       nowMilli
}

// NewTokenBucket validates configuration and returns a ready limiter.
// ttl garbage-collects idle buckets; a good default is
// 2*capacity/rate + 60s (time to fully refill, plus slack).
func NewTokenBucket(client redis.UniversalClient, keyPrefix string, capacity int64, ratePerSec float64, ttl time.Duration) (*TokenBucketLimiter, error) {
	if err := validateCommon(client, keyPrefix); err != nil {
		return nil, err
	}
	if capacity < 1 {
		return nil, fmt.Errorf("limiter: token bucket capacity must be >= 1, got %d", capacity)
	}
	if ratePerSec <= 0 {
		return nil, fmt.Errorf("limiter: token bucket rate must be > 0, got %v", ratePerSec)
	}
	if ttl <= 0 {
		return nil, fmt.Errorf("limiter: token bucket ttl must be > 0, got %v", ttl)
	}
	return &TokenBucketLimiter{
		client:     client,
		script:     redis.NewScript(tokenBucketScript),
		keyPrefix:  keyPrefix,
		capacity:   capacity,
		ratePerSec: ratePerSec,
		ttl:        ttl,
		now:        serverClock,
	}, nil
}

// SetClock overrides the time source. Used by tests; production code
// leaves it alone so the Redis server clock is authoritative.
func (l *TokenBucketLimiter) SetClock(now func() int64) {
	if now == nil {
		l.now = serverClock
		return
	}
	l.now = now
}

// Allow spends cost tokens from the bucket named by key.
func (l *TokenBucketLimiter) Allow(ctx context.Context, key string, cost int64) (Decision, error) {
	if cost < 1 {
		cost = 1
	}

	// A spend larger than the bucket can never succeed; skip the round
	// trip entirely. Over a lossy backhaul that round trip is pure waste.
	if cost > l.capacity {
		return Decision{
			Allowed:    false,
			Remaining:  l.capacity,
			Limit:      l.capacity,
			RetryAfter: l.ttl,
			ResetAfter: l.ttl,
		}, nil
	}

	nowMs := l.now()
	rateStr := strconv.FormatFloat(l.ratePerSec, 'f', -1, 64)
	ttlMs := l.ttl.Milliseconds()

	reply, err := l.script.Run(ctx, l.client, []string{l.keyPrefix + key},
		nowMs, l.capacity, rateStr, cost, ttlMs).Result()
	if err != nil {
		return Decision{}, fmt.Errorf("limiter: token bucket script: %w", err)
	}

	fields, err := parseReply(reply, 4)
	if err != nil {
		return Decision{}, fmt.Errorf("limiter: token bucket reply: %w", err)
	}

	d := Decision{
		Allowed:    fields[0] == 1,
		Remaining:  fields[1],
		Limit:      l.capacity,
		RetryAfter: time.Duration(fields[2]) * time.Millisecond,
		ResetAfter: time.Duration(fields[3]) * time.Millisecond,
	}
	return d, nil
}
