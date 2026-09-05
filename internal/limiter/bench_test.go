package limiter

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// miniredisRunB starts an in-memory Redis for a benchmark, with cleanup
// wired to b.Cleanup. (miniredis.RunT only accepts *testing.T.)
func miniredisRunB(b *testing.B) *miniredis.Miniredis {
	mr, err := miniredis.Run()
	if err != nil {
		b.Fatalf("miniredis: %v", err)
	}
	b.Cleanup(mr.Close)
	return mr
}

// BenchmarkTokenBucket measures limiter throughput against an in-memory
// Redis under full parallelism. It exercises the complete round trip:
// script dispatch, EVALSHA, atomic check-and-spend, reply parsing.
//
// Run with: go test -bench=. -benchmem -run='^$' -race ./internal/limiter
func BenchmarkTokenBucket(b *testing.B) {
	mr := miniredisRunB(b)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	b.Cleanup(func() { _ = client.Close() })

	l, err := NewTokenBucket(client, "bench:tb:")
	if err != nil {
		b.Fatalf("limiter setup: %v", err)
	}

	// Generous spec: the limiter must never become the bottleneck in a
	// throughput benchmark; a denial path would dominate the numbers.
	spec := BucketSpec{Capacity: 1 << 40, RatePerSec: 1e12}

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := fmt.Sprintf("tenant-%d", i%64)
			if _, err := l.Allow(ctx, key, spec, 1); err != nil {
				b.Fatalf("Allow: %v", err)
			}
			i++
		}
	})
}

// BenchmarkTokenBucketCostMulti reports the cost of multi-token spends,
// which take the same script round trip but do more work server-side.
func BenchmarkTokenBucketCostMulti(b *testing.B) {
	mr := miniredisRunB(b)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	b.Cleanup(func() { _ = client.Close() })

	l, err := NewTokenBucket(client, "bench:tb:")
	if err != nil {
		b.Fatalf("limiter setup: %v", err)
	}
	spec := BucketSpec{Capacity: 1 << 40, RatePerSec: 1e12}

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := fmt.Sprintf("tenant-%d", i%64)
			if _, err := l.Allow(ctx, key, spec, 5); err != nil {
				b.Fatalf("Allow: %v", err)
			}
			i++
		}
	})
}

// BenchmarkSlidingWindow measures the ZSET variant under the same load.
func BenchmarkSlidingWindow(b *testing.B) {
	mr := miniredisRunB(b)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	b.Cleanup(func() { _ = client.Close() })

	l, err := NewSlidingWindow(client, "bench:sw:")
	if err != nil {
		b.Fatalf("limiter setup: %v", err)
	}
	spec := WindowSpec{Limit: 1 << 40, Window: time.Hour}

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := fmt.Sprintf("ip-%d", i%64)
			if _, err := l.Allow(ctx, key, spec, 1); err != nil {
				b.Fatalf("Allow: %v", err)
			}
			i++
		}
	})
}
