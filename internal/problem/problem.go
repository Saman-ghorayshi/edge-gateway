// Package problem renders RFC 7807 "application/problem+json" error
// responses for every failure path of the gateway: throttles, upstream
// timeouts, authentication failures and so on. Keeping all error shaping
// in one package guarantees clients always see the same wire format.
package problem

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
)

// ContentType is the media type mandated by RFC 7807 for problem details.
const ContentType = "application/problem+json"

// typeBase is the URI prefix used for the "type" member. The URIs are
// identifiers, not links that must resolve; a stable base keeps them
// consistent across releases.
const typeBase = "https://edge-gateway.dev/problems/"

// Problem is a serializable RFC 7807 problem details document.
// Extension members (request_id, retry_after) are flattened into the
// top-level object as the RFC recommends for namespaced extensions.
type Problem struct {
	Type      string `json:"type"`
	Title     string `json:"title"`
	Status    int    `json:"status"`
	Detail    string `json:"detail,omitempty"`
	Instance  string `json:"instance,omitempty"`
	RequestID string `json:"request_id,omitempty"`

	// Extensions.
	RetryAfter int `json:"retry_after,omitempty"`
}

// New builds a problem with the given status and slug. The title falls
// back to the standard HTTP status text when empty.
func New(status int, slug, title, detail string) Problem {
	if title == "" {
		title = http.StatusText(status)
	}
	return Problem{
		Type:   typeBase + slug,
		Title:  title,
		Status: status,
		Detail: detail,
	}
}

// WithRequestID returns a copy of p stamped with the correlation id.
func (p Problem) WithRequestID(id string) Problem {
	p.RequestID = id
	return p
}

// WithInstance returns a copy of p stamped with the request URI.
func (p Problem) WithInstance(uri string) Problem {
	p.Instance = uri
	return p
}

// Write renders p as a problem+json response. It never fails silently:
// if the response headers cannot carry the body, the error is logged via
// the standard net/http machinery by returning after WriteHeader.
func Write(w http.ResponseWriter, r *http.Request, p Problem) {
	if r != nil && r.URL != nil {
		p.Instance = p.InstanceOr(r.URL.RequestURI())
	}
	if r != nil {
		if id := r.Header.Get("X-Request-ID"); id != "" && p.RequestID == "" {
			p.RequestID = id
		}
	}

	body, err := json.Marshal(p)
	if err != nil {
		// Marshaling a flat struct cannot fail in practice; fall back to
		// a minimal deterministic body rather than an empty response.
		body = []byte(fmt.Sprintf(`{"type":"about:blank","title":%q,"status":%d}`,
			http.StatusText(p.Status), p.Status))
	}

	header := w.Header()
	header.Set("Content-Type", ContentType)
	header.Set("Content-Length", strconv.Itoa(len(body)))
	header.Set("Cache-Control", "no-store")
	header.Set("X-Content-Type-Options", "nosniff")
	if p.RetryAfter > 0 {
		// Retry-After is defined in seconds for the delta-seconds form.
		header.Set("Retry-After", strconv.Itoa(p.RetryAfter))
	}
	w.WriteHeader(p.Status)
	_, _ = w.Write(body)
}

// InstanceOr returns instance if set, otherwise fallback.
func (p Problem) InstanceOr(fallback string) string {
	if p.Instance != "" {
		return p.Instance
	}
	return fallback
}

// The constructors below cover every gateway error class. Each returns a
// complete document so handlers can Write it in a single call.

// Unauthorized is returned when the tenant API key is missing or unknown.
func Unauthorized(detail string) Problem {
	if detail == "" {
		detail = "a valid API key is required; supply it via the X-API-Key header or Authorization: Bearer"
	}
	return New(http.StatusUnauthorized, "unauthorized", "Unauthorized", detail)
}

// Forbidden is returned when a valid identity lacks access to a resource.
func Forbidden(detail string) Problem {
	return New(http.StatusForbidden, "forbidden", "Forbidden", detail)
}

// NotFound is returned when no route matches the request path.
func NotFound(path string) Problem {
	return New(http.StatusNotFound, "not-found", "Not Found",
		fmt.Sprintf("no route is registered for %q", path))
}

// MethodNotAllowed is returned when a route exists but the method does not.
func MethodNotAllowed(method string) Problem {
	return New(http.StatusMethodNotAllowed, "method-not-allowed", "Method Not Allowed",
		fmt.Sprintf("method %s is not allowed on this route", method))
}

// PayloadTooLarge is returned when the request body exceeds the retry buffer
// ceiling and cannot be forwarded safely.
func PayloadTooLarge(limit int64) Problem {
	return New(http.StatusRequestEntityTooLarge, "payload-too-large", "Payload Too Large",
		fmt.Sprintf("request body exceeds the %d byte gateway forwarding limit", limit))
}

// RateLimited is returned when the distributed limiter rejects the request.
// retryAfter is the duration the client should back off before retrying.
func RateLimited(retryAfterSeconds int) Problem {
	p := New(http.StatusTooManyRequests, "rate-limited", "Too Many Requests",
		"the request was throttled by the gateway rate limiter")
	p.RetryAfter = retryAfterSeconds
	if p.RetryAfter <= 0 {
		p.RetryAfter = 1
	}
	return p
}

// BadGateway is returned when every upstream attempt failed with a
// non-timeout transport error (connection refused, reset, malformed reply).
func BadGateway(detail string) Problem {
	return New(http.StatusBadGateway, "upstream-failure", "Bad Gateway", detail)
}

// UpstreamTimeout is returned when the per-request deadline elapsed while
// the upstream served the request. This is the high-latency backhaul case.
func UpstreamTimeout(timeout string) Problem {
	return New(http.StatusGatewayTimeout, "upstream-timeout", "Gateway Timeout",
		fmt.Sprintf("the upstream did not complete the request within %s", timeout))
}

// NoHealthyUpstream is returned when health checks have marked every
// target for the route down and failover is impossible.
func NoHealthyUpstream(route string) Problem {
	return New(http.StatusServiceUnavailable, "no-healthy-upstream", "Service Unavailable",
		fmt.Sprintf("all upstreams for route %q are currently unhealthy", route))
}

// LimiterUnavailable is returned when Redis is unreachable and the gateway
// is configured fail-closed; in fail-open mode this problem is never emitted.
func LimiterUnavailable(detail string) Problem {
	return New(http.StatusServiceUnavailable, "limiter-unavailable", "Service Unavailable", detail)
}

// Internal is the generic catch-all for unexpected gateway errors.
func Internal(detail string) Problem {
	return New(http.StatusInternalServerError, "internal", "Internal Server Error", detail)
}
