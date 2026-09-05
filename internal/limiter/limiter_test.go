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

	l, err := NewTokenBucket(client, "test:tb:", 5, 1.0, 10*time.Second)
	require.NoError(t, err)

	// Deterministic clock starting at a fixed epoch.
	base := time.Date(2026, 9, 5, 12, 0, 0, 0, time.UTC)
	current := base
	l.SetClock(func() int64 { return current.UnixMilli() })
	mr.SetTime(base)

	ctx := context.Background()

	// Drain the full bucket: 5 requests allowed, each leaving one fewer token.
	for i := int64(0); i < 5; i++ {
		d, err := l.Allow(ctx, "tenant-a", 1)
		require.NoError(t, err)
		require.True(t, d.Allowed, "request %d should be allowed", i+1)
		require.Equal(t, 4-i, d.Remaining)
		require.Equal(t, int64(5), d.Limit)
	}

	// Bucket empty: next request is denied with a sane retry hint.
	d, err := l.Allow(ctx, "tenant-a", 1)
	require.NoError(t, err)
	require.False(t, d.Allowed)
	require.Equal(t, int64(0), d.Remaining)
	require.Greater(t, d.RetryAfter, time.Duration(0))
	require.LessOrEqual(t, d.RetryAfter, time.Second)

	// After exactly one second the bucket refilled one token.
	current = base.Add(time.Second)
	mr.SetTime(current)
	d, err = l.Allow(ctx, "tenant-a", 1)
	require.NoError(t, err)
	require.True(t, d.Allowed, "one token should have refilled after 1s")
	require.Equal(t, int64(0), d.Remaining)
}

func TestTokenBucketPartialRefill(t *testing.T) {
	mr, client := newTestRedis(t)
	l, err := NewTokenBucket(client, "test:tb:", 10, 2.0, 30*time.Second) // 2 tokens/sec
	require.NoError(t, err)

	base := time.Date(2026, 9, 5, 12, 0, 0, 0, time.UTC)
	current := base
	l.SetClock(func() int64 { return current.UnixMilli() })
	mr.SetTime(base)
	ctx := context.Background()

	// Drain everything.
	for i := 0; i < 10; i++ {
		d, err := l.Allow(ctx, "t", 1)
		require.NoError(t, err)
		require.True(t, d.Allowed)
	}

	// 1500ms of refill at 2/s = 3 tokens: costs 1, 1, 1 succeed, 4th denied.
	current = base.Add(1500 * time.Millisecond)
	mr.SetTime(current)
	for i := 0; i < 3; i++ {
		d, err := l.Allow(ctx, "t", 1)
		require.NoError(t, err, "token %d of the partial refill should be spendable", i+1)
		require.True(t, d.Allowed)
	}
	d, err := l.Allow(ctx, "t", 1)
	require.NoError(t, err)
	require.False(t, d.Allowed)
}

func TestTokenBucketBurstCostAndImpossibleSpend(t *testing.T) {
	mr, client := newTestRedis(t)
	l, err := NewTokenBucket(client, "test:tb:", 10, 1.0, 30*time.Second)
	require.NoError(t, err)

	base := time.Now().UTC()
	current := base
	l.SetClock(func() int64 { return current.UnixMilli() })
	mr.SetTime(base)
	ctx := context.Background()

	// One request costing 5 consumes 5 tokens in a single atomic shot.
	d, err := l.Allow(ctx, "bulk", 5)
	require.NoError(t, err)
	require.True(t, d.Allowed)
	require.Equal(t, int64(5), d.Remaining)

	// A cost larger than the capacity is refused locally and remotely.
	d, err = l.Allow(ctx, "bulk", 11)
	require.NoError(t, err)
	require.False(t, d.Allowed)
	require.Equal(t, l.ttl, d.RetryAfter)

	// cost < 1 is normalized to 1.
	d, err = l.Allow(ctx, "bulk", 0)
	require.NoError(t, err)
	require.True(t, d.Allowed)
	require.Equal(t, int64(4), d.Remaining)
}

func TestTokenBucketIdleKeyExpires(t *testing.T) {
	mr, client := newTestRedis(t)
	l, err := NewTokenBucket(client, "test:tb:", 5, 1.0, 2*time.Second)
	require.NoError(t, err)

	base := time.Now().UTC()
	current := base
	l.SetClock(func() int64 { return current.UnixMilli() })
	mr.SetTime(base)
	ctx := context.Background()

	_, err = l.Allow(ctx, "short-lived", 1)
	require.NoError(t, err)

	// Fast-forward past the TTL: the bucket hash must be gone. FastForward
	// alone is enough — miniredis expiry runs on its own clock, which the
	// jump advances past the 2s PEXPIRE set during Allow.
	current = base.Add(3 * time.Second)
	mr.SetTime(current)
	mr.FastForward(3 * time.Second)
	require.False(t, mr.Exists("test:tb:short-lived"), "idle bucket should have expired")
}

func TestTokenBucketIndependentKeys(t *testing.T) {
	_, client := newTestRedis(t)
	l, err := NewTokenBucket(client, "test:tb:", 1, 0.001, 60*time.Second)
	require.NoError(t, err)

	current := time.Now().UTC()
	l.SetClock(func() int64 { return current.UnixMilli() })
	ctx := context.Background()

	d1, err := l.Allow(ctx, "tenant-1", 1)
	require.NoError(t, err)
	d2, err := l.Allow(ctx, "tenant-2", 1)
	require.NoError(t, err)
	require.True(t, d1.Allowed)
	require.True(t, d2.Allowed, "separate tenants must not share buckets")

	d1, err = l.Allow(ctx, "tenant-1", 1)
	require.NoError(t, err)
	require.False(t, d1.Allowed)
}

func TestSlidingWindowCountsAndSlides(t *testing.T) {
	mr, client := newTestRedis(t)
	l, err := NewSlidingWindow(client, "test:sw:", 3, time.Second)
	require.NoError(t, err)

	base := time.Date(2026, 9, 5, 12, 0, 0, 0, time.UTC)
	current := base
	l.SetClock(func() int64 { return current.UnixMilli() })
	mr.SetTime(base)
	ctx := context.Background()

	// Three admissions fill the window.
	for i := 0; i < 3; i++ {
		d, err := l.Allow(ctx, "ip-1", 1)
		require.NoError(t, err)
		require.True(t, d.Allowed, "event %d should fit", i+1)
		require.Equal(t, int64(2-i), d.Remaining)
	}

	// Fourth is rejected before the oldest slides out.
	d, err := l.Allow(ctx, "ip-1", 1)
	require.NoError(t, err)
	require.False(t, d.Allowed)
	require.Greater(t, d.RetryAfter, time.Duration(0))

	// Just past the window edge the entries have slid out entirely.
	current = base.Add(1001 * time.Millisecond)
	mr.SetTime(current)
	d, err = l.Allow(ctx, "ip-1", 1)
	require.NoError(t, err)
	require.True(t, d.Allowed, "window should have slid fully open again")
}

func TestSlidingWindowCost(t *testing.T) {
	mr, client := newTestRedis(t)
	l, err := NewSlidingWindow(client, "test:sw:", 10, time.Minute)
	require.NoError(t, err)

	base := time.Now().UTC()
	current := base
	l.SetClock(func() int64 { return current.UnixMilli() })
	mr.SetTime(base)
	ctx := context.Background()

	// A single request costing 4 leaves 6.
	d, err := l.Allow(ctx, "route-x", 4)
	require.NoError(t, err)
	require.True(t, d.Allowed)
	require.Equal(t, int64(6), d.Remaining)

	// Another costing 7 does not fit (6 left), rejected without recording.
	d, err = l.Allow(ctx, "route-x", 7)
	require.NoError(t, err)
	require.False(t, d.Allowed)

	// Because the rejected call recorded nothing, a cost-6 spend still fits.
	d, err = l.Allow(ctx, "route-x", 6)
	require.NoError(t, err)
	require.True(t, d.Allowed)
	require.Equal(t, int64(0), d.Remaining)
}

func TestSlidingWindowImpossibleCost(t *testing.T) {
	_, client := newTestRedis(t)
	l, err := NewSlidingWindow(client, "test:sw:", 5, time.Minute)
	require.NoError(t, err)
	l.SetClock(func() int64 { return time.Now().UnixMilli() })

	d, err := l.Allow(context.Background(), "k", 6)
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

	tb, err := NewTokenBucket(client, "test:tb:", 10, 1.0, time.Minute)
	require.NoError(t, err)
	_, err = tb.Allow(ctx, "k", 1)
	require.Error(t, err)

	sw, err := NewSlidingWindow(client, "test:sw:", 10, time.Minute)
	require.NoError(t, err)
	_, err = sw.Allow(ctx, "k", 1)
	require.Error(t, err)
}

func TestConstructorValidation(t *testing.T) {
	_, client := newTestRedis(t)
	ctx := context.Background()

	_, err := NewTokenBucket(nil, "p:", 10, 1, time.Minute)
	require.Error(t, err)

	_, err = NewTokenBucket(client, "", 10, 1, time.Minute)
	require.Error(t, err)

	_, err = NewTokenBucket(client, "p:", 0, 1, time.Minute)
	require.Error(t, err)

	_, err = NewTokenBucket(client, "p:", 10, 0, time.Minute)
	require.Error(t, err)

	_, err = NewTokenBucket(client, "p:", 10, 1, 0)
	require.Error(t, err)

	_, err = NewSlidingWindow(client, "p:", 0, time.Minute)
	require.Error(t, err)

	_, err = NewSlidingWindow(client, "p:", 10, 0)
	require.Error(t, err)

	// And the happy paths must construct cleanly.
	_, err = NewTokenBucket(client, "p:", 10, 1.5, time.Minute)
	require.NoError(t, err)
	_, err = NewSlidingWindow(client, "p:", 10, time.Minute)
	require.NoError(t, err)
	_ = ctx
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
