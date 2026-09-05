package limiter

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// SlidingWindow is a distributed exact sliding window built on a Redis
// sorted set. It enforces hard ceilings ("N events in any window") and
// pairs with the token bucket: the bucket shapes sustained throughput,
// the window caps bursts that survive shaping.
type SlidingWindow struct {
	client    redis.UniversalClient
	script    *redis.Script
	keyPrefix string
	now       nowMilli
}

// NewSlidingWindow validates arguments and returns a ready limiter.
func NewSlidingWindow(client redis.UniversalClient, keyPrefix string) (*SlidingWindow, error) {
	if client == nil {
		return nil, fmt.Errorf("limiter: nil redis client")
	}
	if keyPrefix == "" {
		return nil, fmt.Errorf("limiter: empty key prefix")
	}
	return &SlidingWindow{
		client:    client,
		script:    redis.NewScript(slidingWindowScript),
		keyPrefix: keyPrefix,
		now:       serverClock,
	}, nil
}

// SetClock overrides the time source (tests only).
func (l *SlidingWindow) SetClock(now func() int64) {
	if now == nil {
		l.now = serverClock
		return
	}
	l.now = now
}

// Allow spends cost events in the window named by key, parameterized by
// spec. A non-nil error means Redis could not be consulted.
func (l *SlidingWindow) Allow(ctx context.Context, key string, spec WindowSpec, cost int64) (Decision, error) {
	if spec.Limit < 1 {
		return Decision{}, fmt.Errorf("limiter: window limit must be >= 1, got %d", spec.Limit)
	}
	if spec.Window <= 0 {
		return Decision{}, fmt.Errorf("limiter: window must be > 0, got %v", spec.Window)
	}
	if cost < 1 {
		cost = 1
	}

	if cost > spec.Limit {
		return Decision{
			Allowed:    false,
			Remaining:  0,
			Limit:      spec.Limit,
			RetryAfter: spec.Window,
			ResetAfter: spec.Window,
		}, nil
	}

	// Every admitted event needs a distinct member; a UUID per call keeps
	// concurrent writers from colliding on the same sorted-set entry.
	member := uuid.NewString()

	reply, err := l.script.Run(ctx, l.client, []string{l.keyPrefix + key},
		l.now(), spec.Window.Milliseconds(), spec.Limit, cost, member).Result()
	if err != nil {
		return Decision{}, fmt.Errorf("limiter: sliding window script: %w", err)
	}

	fields, err := parseReply(reply, 3)
	if err != nil {
		return Decision{}, fmt.Errorf("limiter: sliding window reply: %w", err)
	}

	return Decision{
		Allowed:    fields[0] == 1,
		Remaining:  fields[1],
		Limit:      spec.Limit,
		RetryAfter: time.Duration(fields[2]) * time.Millisecond,
		ResetAfter: spec.Window,
	}, nil
}
