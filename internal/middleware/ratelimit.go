package middleware

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/Saman-ghorayshi/edge-gateway/internal/limiter"
	"github.com/Saman-ghorayshi/edge-gateway/internal/metrics"
	"github.com/Saman-ghorayshi/edge-gateway/internal/problem"
)

// The middleware consumes the two limiter algorithms through minimal
// consumer-side interfaces (implemented by *limiter.TokenBucket and
// *limiter.SlidingWindow; fakes in tests).
type TokenBucketLimiter interface {
	Allow(ctx context.Context, key string, spec limiter.BucketSpec, cost int64) (limiter.Decision, error)
}

type SlidingWindowLimiter interface {
	Allow(ctx context.Context, key string, spec limiter.WindowSpec, cost int64) (limiter.Decision, error)
}

// RateLimitConfig controls the layered limiter.
type RateLimitConfig struct {
	// FailOpen lets traffic through when Redis cannot be consulted. On an
	// intermittent backhaul Redis may be down while upstreams are fine:
	// fail-open preserves availability, fail-closed preserves the limits.
	// Default true.
	FailOpen bool
	// PerIPWindow limits bursts per client IP independently of the tenant
	// bucket, so one noisy host cannot drain its whole tenant's bucket.
	// Zero disables the window layer.
	PerIPLimit  int64
	PerIPWindow time.Duration
	// RedisBudget caps a single limiter round trip; Redis latency beyond
	// this is treated as unavailable rather than stalling the request.
	RedisBudget time.Duration
}

// RateLimit enforces the tenant's token bucket (throughput + burst) and
// optionally a per-IP sliding window (burst cap). It sets the standard
// X-RateLimit-* headers on every pass-through response and returns an
// RFC 7807 429 with Retry-After when throttled.
func RateLimit(bucket TokenBucketLimiter, window SlidingWindowLimiter, cfg RateLimitConfig, counters *metrics.Counters, logger *slog.Logger) Middleware {
	if logger == nil {
		logger = slog.Default()
	}
	if cfg.RedisBudget <= 0 {
		cfg.RedisBudget = 250 * time.Millisecond
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			tenant := GetTenant(r.Context())
			if tenant == nil {
				// Auth must run upstream of the limiter; refuse defensively.
				problem.Write(w, r, problem.Unauthorized("authentication is required before rate limiting"))
				return
			}

			// Layer 1: per-tenant token bucket.
			spec := limiter.BucketSpec{
				Capacity:   tenant.Burst,
				RatePerSec: tenant.RatePerSec,
			}
			ctx, cancel := context.WithTimeout(r.Context(), cfg.RedisBudget)
			dec, err := bucket.Allow(ctx, "tenant:"+tenant.ID, spec, 1)
			cancel()
			if err != nil {
				counters.ObserveRedisError()
				if !cfg.FailOpen {
					problem.Write(w, r, problem.LimiterUnavailable(
						"the rate limiter backend is unavailable"))
					return
				}
				logger.Warn("ratelimit: redis unavailable, failing open",
					"tenant", tenant.ID, "error", err)
				next.ServeHTTP(w, r)
				return
			}
			setRateHeaders(w, dec)

			if !dec.Allowed {
				counters.ObserveRateLimitDeny()
				counters.RateLimited.Add(1)
				retrySec := int((dec.RetryAfter + time.Second - 1) / time.Second) // ceil, min 1
				problem.Write(w, r, problem.RateLimited(retrySec))
				return
			}

			// Layer 2: per-IP sliding window (optional).
			if window != nil && cfg.PerIPLimit > 0 && cfg.PerIPWindow > 0 {
				wspec := limiter.WindowSpec{Limit: cfg.PerIPLimit, Window: cfg.PerIPWindow}
				ctx, cancel := context.WithTimeout(r.Context(), cfg.RedisBudget)
				wd, werr := window.Allow(ctx, "ip:"+clientIP(r), wspec, 1)
				cancel()
				if werr != nil {
					counters.ObserveRedisError()
					if !cfg.FailOpen {
						problem.Write(w, r, problem.LimiterUnavailable(
							"the rate limiter backend is unavailable"))
						return
					}
					logger.Warn("ratelimit: redis unavailable on window layer, failing open",
						"ip", clientIP(r), "error", werr)
					next.ServeHTTP(w, r)
					return
				}
				if !wd.Allowed {
					counters.ObserveRateLimitDeny()
					counters.RateLimited.Add(1)
					retrySec := int((wd.RetryAfter + time.Second - 1) / time.Second)
					problem.Write(w, r, problem.RateLimited(retrySec))
					return
				}
			}

			next.ServeHTTP(w, r)
		})
	}
}

// setRateHeaders publishes the remaining budget for client back-off logic.
func setRateHeaders(w http.ResponseWriter, d limiter.Decision) {
	h := w.Header()
	h.Set("X-RateLimit-Limit", strconv.FormatInt(d.Limit, 10))
	h.Set("X-RateLimit-Remaining", strconv.FormatInt(d.Remaining, 10))
	h.Set("X-RateLimit-Reset", strconv.FormatInt(ceilSeconds(d.ResetAfter), 10))
}

func ceilSeconds(d time.Duration) int64 {
	if d <= 0 {
		return 0
	}
	s := int64(d / time.Second)
	if d%time.Second != 0 {
		s++
	}
	return s
}

// clientIP extracts the remote address without trusting proxy headers:
// the gateway is the edge; RemoteAddr is authoritative here.
func clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}
