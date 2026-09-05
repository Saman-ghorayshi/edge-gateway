package limiter

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

// newTestRedis starts an in-memory Redis. miniredis implements the Lua
// environment (gopher-lua), so the real production scripts run unchanged.
func newTestRedis(t *testing.T) (*miniredis.Miniredis, redis.UniversalClient) {
	t.Helper()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return mr, client
}

func TestTokenBucketDrainsAndRefills(t *testing.T) {
	mr, client := newTestRedis(t)

	l, err := NewTokenBucket(client, "test:tb:")
	require.NoError(t, err)

	// Deterministic clock starting at a fixed epoch.
	base := time.Date(2026, 9, 5, 12, 0, 0, 0, time.UTC)
	current := base
	l.SetClock(func() int64 { return current.UnixMilli() })
	mr.SetTime(base)

	ctx := context.Background()
	spec := BucketSpec{Capacity: 5, RatePerSec: 1.0}

	// Drain the full bucket: 5 requests allowed, each leaving one fewer token.
	for i := int64(0); i < 5; i++ {
		d, err := l.Allow(ctx, "tenant-a", spec, 1)
		require.NoError(t, err)
		require.True(t, d.Allowed, "request %d should be allowed", i+1)
		require.Equal(t, 4-i, d.Remaining)
		require.Equal(t, int64(5), d.Limit)
	}

	// Bucket empty: next request is denied with a sane retry hint.
	d, err := l.Allow(ctx, "tenant-a", spec, 1)
	require.NoError(t, err)
	require.False(t, d.Allowed)
	require.Equal(t, int64(0), d.Remaining)
	require.Greater(t, d.RetryAfter, time.Duration(0))
	require.LessOrEqual(t, d.RetryAfter, time.Second)

	// After exactly one second the bucket refilled one token.
	current = base.Add(time.Second)
	mr.SetTime(current)
	d, err = l.Allow(ctx, "tenant-a", spec, 1)
	require.NoError(t, err)
	require.True(t, d.Allowed, "one token should have refilled after 1s")
	require.Equal(t, int64(0), d.Remaining)
}

func TestTokenBucketPartialRefill(t *testing.T) {
	mr, client := newTestRedis(t)
	l, err := NewTokenBucket(client, "test:tb:")
	require.NoError(t, err)

	base := time.Date(2026, 9, 5, 12, 0, 0, 0, time.UTC)
	current := base
	l.SetClock(func() int64 { return current.UnixMilli() })
	mr.SetTime(base)
	ctx := context.Background()
	spec := BucketSpec{Capacity: 10, RatePerSec: 2.0} // 2 tokens/sec

	// Drain everything.
	for i := 0; i < 10; i++ {
		d, err := l.Allow(ctx, "t", spec, 1)
		require.NoError(t, err)
		require.True(t, d.Allowed)
	}

	// 1500ms of refill at 2/s = 3 tokens: costs 1, 1, 1 succeed, 4th denied.
	current = base.Add(1500 * time.Millisecond)
	mr.SetTime(current)
	for i := 0; i < 3; i++ {
		d, err := l.Allow(ctx, "t", spec, 1)
		require.NoError(t, err, "token %d of the partial refill should be spendable", i+1)
		require.True(t, d.Allowed)
	}
	d, err := l.Allow(ctx, "t", spec, 1)
	require.NoError(t, err)
	require.False(t, d.Allowed)
}

func TestTokenBucketPerCallSpecs(t *testing.T) {
	_, client := newTestRedis(t)
	l, err := NewTokenBucket(client, "test:tb:")
	require.NoError(t, err)
	l.SetClock(func() int64 { return time.Now().UnixMilli() })
	ctx := context.Background()

	// The same limiter instance serves two tenants with different limits:
	// the spec travels with the call.
	free := BucketSpec{Capacity: 2, RatePerSec: 1.0}
	paid := BucketSpec{Capacity: 50, RatePerSec: 25.0}

	d1, err := l.Allow(ctx, "tenant-free", free, 1)
	require.NoError(t, err)
	require.Equal(t, int64(2), d1.Limit)

	d2, err := l.Allow(ctx, "tenant-paid", paid, 1)
	require.NoError(t, err)
	require.Equal(t, int64(50), d2.Limit)
	require.Equal(t, int64(49), d2.Remaining)
}

func TestTokenBucketBurstCostAndImpossibleSpend(t *testing.T) {
	_, client := newTestRedis(t)
	l, err := NewTokenBucket(client, "test:tb:")
	require.NoError(t, err)

	base := time.Now().UTC()
	current := base
	l.SetClock(func() int64 { return current.UnixMilli() })
	ctx := context.Background()
	spec := BucketSpec{Capacity: 10, RatePerSec: 1.0}

	// One request costing 5 consumes 5 tokens in a single atomic shot.
	d, err := l.Allow(ctx, "bulk", spec, 5)
	require.NoError(t, err)
	require.True(t, d.Allowed)
	require.Equal(t, int64(5), d.Remaining)

	// A cost larger than the capacity is refused without a round trip.
	d, err = l.Allow(ctx, "bulk", spec, 11)
	require.NoError(t, err)
	require.False(t, d.Allowed)
	require.Equal(t, spec.DefaultTTL(), d.RetryAfter)

	// cost < 1 is normalized to 1.
	d, err = l.Allow(ctx, "bulk", spec, 0)
	require.NoError(t, err)
	require.True(t, d.Allowed)
	require.Equal(t, int64(4), d.Remaining)
}

func TestTokenBucketIdleKeyExpires(t *testing.T) {
	mr, client := newTestRedis(t)
	l, err := NewTokenBucket(client, "test:tb:")
	require.NoError(t, err)

	base := time.Now().UTC()
	current := base
	l.SetClock(func() int64 { return current.UnixMilli() })
	mr.SetTime(base)
	ctx := context.Background()
	spec := BucketSpec{Capacity: 5, RatePerSec: 1.0, TTL: 2 * time.Second}

	_, err = l.Allow(ctx, "short-lived", spec, 1)
	require.NoError(t, err)
	require.True(t, mr.Exists("test:tb:short-lived"), "bucket should exist right after use")

	// Fast-forward past the TTL: the bucket hash must be gone.
	current = base.Add(3 * time.Second)
	mr.SetTime(current)
	mr.FastForward(3 * time.Second)
	require.False(t, mr.Exists("test:tb:short-lived"), "idle bucket should have expired")
}

func TestTokenBucketDerivedTTL(t *testing.T) {
	// TTL<=0 derives an expiry: twice the refill time, floored at 1 minute.
	s := BucketSpec{Capacity: 10, RatePerSec: 1.0}
	require.Equal(t, time.Minute, s.DefaultTTL()) // 2*10s=20s -> floor 60s binds

	s = BucketSpec{Capacity: 120, RatePerSec: 1.0}
	require.Equal(t, 4*time.Minute, s.DefaultTTL()) // 2*120s=240s exceeds the floor

	s = BucketSpec{Capacity: 10, RatePerSec: 1.0, TTL: 5 * time.Second}
	require.Equal(t, 5*time.Second, s.DefaultTTL()) // explicit TTL always wins
}

func TestTokenBucketIndependentKeys(t *testing.T) {
	_, client := newTestRedis(t)
	l, err := NewTokenBucket(client, "test:tb:")
	require.NoError(t, err)

	current := time.Now().UTC()
	l.SetClock(func() int64 { return current.UnixMilli() })
	ctx := context.Background()
	spec := BucketSpec{Capacity: 1, RatePerSec: 0.001}

	d1, err := l.Allow(ctx, "tenant-1", spec, 1)
	require.NoError(t, err)
	d2, err := l.Allow(ctx, "tenant-2", spec, 1)
	require.NoError(t, err)
	require.True(t, d1.Allowed)
	require.True(t, d2.Allowed, "separate tenants must not share buckets")

	d1, err = l.Allow(ctx, "tenant-1", spec, 1)
	require.NoError(t, err)
	require.False(t, d1.Allowed)
}

func TestSlidingWindowCountsAndSlides(t *testing.T) {
	mr, client := newTestRedis(t)
	l, err := NewSlidingWindow(client, "test:sw:")
	require.NoError(t, err)

	base := time.Date(2026, 9, 5, 12, 0, 0, 0, time.UTC)
	current := base
	l.SetClock(func() int64 { return current.UnixMilli() })
	mr.SetTime(base)
	ctx := context.Background()
	spec := WindowSpec{Limit: 3, Window: time.Second}

	// Three admissions fill the window.
	for i := 0; i < 3; i++ {
		d, err := l.Allow(ctx, "ip-1", spec, 1)
		require.NoError(t, err)
		require.True(t, d.Allowed, "event %d should fit", i+1)
		require.Equal(t, int64(2-i), d.Remaining)
	}

	// Fourth is rejected before the oldest slides out.
	d, err := l.Allow(ctx, "ip-1", spec, 1)
	require.NoError(t, err)
	require.False(t, d.Allowed)
	require.Greater(t, d.RetryAfter, time.Duration(0))

	// Just past the window edge the entries have slid out entirely.
	current = base.Add(1001 * time.Millisecond)
	mr.SetTime(current)
	d, err = l.Allow(ctx, "ip-1", spec, 1)
	require.NoError(t, err)
	require.True(t, d.Allowed, "window should have slid fully open again")
}

func TestSlidingWindowCost(t *testing.T) {
	mr, client := newTestRedis(t)
	l, err := NewSlidingWindow(client, "test:sw:")
	require.NoError(t, err)

	base := time.Now().UTC()
	current := base
	l.SetClock(func() int64 { return current.UnixMilli() })
	mr.SetTime(base)
	ctx := context.Background()
	spec := WindowSpec{Limit: 10, Window: time.Minute}

	// A single request costing 4 leaves 6.
	d, err := l.Allow(ctx, "route-x", spec, 4)
	require.NoError(t, err)
	require.True(t, d.Allowed)
	require.Equal(t, int64(6), d.Remaining)

	// Another costing 7 does not fit (6 left), rejected without recording.
	d, err = l.Allow(ctx, "route-x", spec, 7)
	require.NoError(t, err)
	require.False(t, d.Allowed)

	// Because the rejected call recorded nothing, a cost-6 spend still fits.
	d, err = l.Allow(ctx, "route-x", spec, 6)
	require.NoError(t, err)
	require.True(t, d.Allowed)
	require.Equal(t, int64(0), d.Remaining)
}

func TestSlidingWindowImpossibleCost(t *testing.T) {
	_, client := newTestRedis(t)
	l, err := NewSlidingWindow(client, "test:sw:")
	require.NoError(t, err)
	l.SetClock(func() int64 { return time.Now().UnixMilli() })

	d, err := l.Allow(context.Background(), "k", WindowSpec{Limit: 5, Window: time.Minute}, 6)
	require.NoError(t, err)
	require.False(t, d.Allowed)
	require.Equal(t, time.Minute, d.RetryAfter)
}

func TestLimiterAgainstDownRedis(t *testing.T) {
	// A client pointed at a dead address must surface an error, not a
	// zero-value decision — the middleware's fail-open/closed logic
	// depends on being able to tell the difference.
	client := redis.NewClient(&redis.Options{
		Addr:        "127.0.0.1:1", // nothing listens here
		DialTimeout: 200 * time.Millisecond,
		ReadTimeout: 200 * time.Millisecond,
		MaxRetries:  -1, // fail fast; reconnect policy is the caller's job
	})
	t.Cleanup(func() { _ = client.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	tb, err := NewTokenBucket(client, "test:tb:")
	require.NoError(t, err)
	_, err = tb.Allow(ctx, "k", BucketSpec{Capacity: 10, RatePerSec: 1}, 1)
	require.Error(t, err)

	sw, err := NewSlidingWindow(client, "test:sw:")
	require.NoError(t, err)
	_, err = sw.Allow(ctx, "k", WindowSpec{Limit: 10, Window: time.Minute}, 1)
	require.Error(t, err)
}

func TestConstructorValidation(t *testing.T) {
	_, client := newTestRedis(t)

	_, err := NewTokenBucket(nil, "p:")
	require.Error(t, err)
	_, err = NewTokenBucket(client, "")
	require.Error(t, err)
	tb, err := NewTokenBucket(client, "p:")
	require.NoError(t, err)

	_, err = NewSlidingWindow(nil, "p:")
	require.Error(t, err)
	_, err = NewSlidingWindow(client, "")
	require.Error(t, err)
	sw, err := NewSlidingWindow(client, "p:")
	require.NoError(t, err)

	// Spec validation happens per call.
	ctx := context.Background()
	_, err = tb.Allow(ctx, "k", BucketSpec{Capacity: 0, RatePerSec: 1}, 1)
	require.Error(t, err)
	_, err = tb.Allow(ctx, "k", BucketSpec{Capacity: 1, RatePerSec: 0}, 1)
	require.Error(t, err)
	_, err = sw.Allow(ctx, "k", WindowSpec{Limit: 0, Window: time.Second}, 1)
	require.Error(t, err)
	_, err = sw.Allow(ctx, "k", WindowSpec{Limit: 1, Window: 0}, 1)
	require.Error(t, err)
}

func TestParseReplyRejectsGarbage(t *testing.T) {
	_, err := parseReply("not-a-table", 4)
	require.Error(t, err)

	_, err = parseReply([]any{int64(1), int64(2)}, 4)
	require.Error(t, err)
	require.True(t, strings.Contains(err.Error(), "expected 4 reply fields"))

	_, err = parseReply([]any{int64(1), 3.14}, 2)
	require.Error(t, err)
	require.True(t, errors.Is(err, err) && strings.Contains(err.Error(), "unexpected redis reply type"))
}
