package limiter

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// TokenBucket is a distributed refill-bucket limiter. One instance serves
// all tenants: capacity, refill rate and TTL travel with each call as a
// BucketSpec, because the configuration store assigns every tenant its
// own limits.
type TokenBucket struct {
	client    redis.UniversalClient
	script    *redis.Script
	keyPrefix string
	now       nowMilli
}

// NewTokenBucket validates arguments and returns a ready limiter.
func NewTokenBucket(client redis.UniversalClient, keyPrefix string) (*TokenBucket, error) {
	if client == nil {
		return nil, fmt.Errorf("limiter: nil redis client")
	}
	if keyPrefix == "" {
		return nil, fmt.Errorf("limiter: empty key prefix")
	}
	return &TokenBucket{
		client:    client,
		script:    redis.NewScript(tokenBucketScript),
		keyPrefix: keyPrefix,
		now:       serverClock,
	}, nil
}

// SetClock overrides the time source. Used by tests; production code
// leaves it alone so the Redis server clock is authoritative.
func (l *TokenBucket) SetClock(now func() int64) {
	if now == nil {
		l.now = serverClock
		return
	}
	l.now = now
}

// Allow spends cost tokens from the bucket named by key, parameterized
// by spec. A non-nil error means Redis could not be consulted.
func (l *TokenBucket) Allow(ctx context.Context, key string, spec BucketSpec, cost int64) (Decision, error) {
	if spec.Capacity < 1 {
		return Decision{}, fmt.Errorf("limiter: bucket capacity must be >= 1, got %d", spec.Capacity)
	}
	if spec.RatePerSec <= 0 {
		return Decision{}, fmt.Errorf("limiter: bucket rate must be > 0, got %v", spec.RatePerSec)
	}
	if cost < 1 {
		cost = 1
	}

	// A spend larger than the bucket can never succeed; skip the round
	// trip entirely. Over a lossy backhaul that round trip is pure waste.
	if cost > spec.Capacity {
		return Decision{
			Allowed:    false,
			Remaining:  spec.Capacity,
			Limit:      spec.Capacity,
			RetryAfter: spec.DefaultTTL(),
			ResetAfter: spec.DefaultTTL(),
		}, nil
	}

	nowMs := l.now()
	rateStr := strconv.FormatFloat(spec.RatePerSec, 'f', -1, 64)
	ttlMs := spec.DefaultTTL().Milliseconds()

	reply, err := l.script.Run(ctx, l.client, []string{l.keyPrefix + key},
		nowMs, spec.Capacity, rateStr, cost, ttlMs).Result()
	if err != nil {
		return Decision{}, fmt.Errorf("limiter: token bucket script: %w", err)
	}

	fields, err := parseReply(reply, 4)
	if err != nil {
		return Decision{}, fmt.Errorf("limiter: token bucket reply: %w", err)
	}

	return Decision{
		Allowed:    fields[0] == 1,
		Remaining:  fields[1],
		Limit:      spec.Capacity,
		RetryAfter: time.Duration(fields[2]) * time.Millisecond,
		ResetAfter: time.Duration(fields[3]) * time.Millisecond,
	}, nil
}
