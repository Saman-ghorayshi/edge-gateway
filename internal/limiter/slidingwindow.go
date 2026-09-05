package limiter

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// SlidingWindowLimiter is a distributed exact sliding window built on a
// Redis sorted set. It enforces hard ceilings ("N events in any window")
// and is typically paired with the token bucket: the bucket shapes
// sustained throughput, the window caps bursts that survive shaping.
type SlidingWindowLimiter struct {
	client    redis.UniversalClient
	script    *redis.Script
	keyPrefix string
	limit     int64
	window    time.Duration
	now       nowMilli
}

// NewSlidingWindow validates configuration and returns a ready limiter.
func NewSlidingWindow(client redis.UniversalClient, keyPrefix string, limit int64, window time.Duration) (*SlidingWindowLimiter, error) {
	if err := validateCommon(client, keyPrefix); err != nil {
		return nil, err
	}
	if limit < 1 {
		return nil, fmt.Errorf("limiter: sliding window limit must be >= 1, got %d", limit)
	}
	if window <= 0 {
		return nil, fmt.Errorf("limiter: sliding window must be > 0, got %v", window)
	}
	return &SlidingWindowLimiter{
		client:    client,
		script:    redis.NewScript(slidingWindowScript),
		keyPrefix: keyPrefix,
		limit:     limit,
		window:    window,
		now:       serverClock,
	}, nil
}

// SetClock overrides the time source (tests only).
func (l *SlidingWindowLimiter) SetClock(now func() int64) {
	if now == nil {
		l.now = serverClock
		return
	}
	l.now = now
}

// Allow spends cost events in the window named by key.
func (l *SlidingWindowLimiter) Allow(ctx context.Context, key string, cost int64) (Decision, error) {
	if cost < 1 {
		cost = 1
	}

	if cost > l.limit {
		return Decision{
			Allowed:    false,
			Remaining:  0,
			Limit:      l.limit,
			RetryAfter: l.window,
			ResetAfter: l.window,
		}, nil
	}

	// Every admitted event needs a distinct member; a UUID per call keeps
	// concurrent writers from colliding on the same sorted-set entry.
	member := uuid.NewString()

	reply, err := l.script.Run(ctx, l.client, []string{l.keyPrefix + key},
		l.now(), l.window.Milliseconds(), l.limit, cost, member).Result()
	if err != nil {
		return Decision{}, fmt.Errorf("limiter: sliding window script: %w", err)
	}

	fields, err := parseReply(reply, 3)
	if err != nil {
		return Decision{}, fmt.Errorf("limiter: sliding window reply: %w", err)
	}

	d := Decision{
		Allowed:    fields[0] == 1,
		Remaining:  fields[1],
		Limit:      l.limit,
		RetryAfter: time.Duration(fields[2]) * time.Millisecond,
		ResetAfter: l.window,
	}
	return d, nil
}
