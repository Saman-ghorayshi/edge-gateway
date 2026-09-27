package middleware

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"strings"

	"github.com/google/uuid"
)

// RequestIDHeader is the correlation header honored end to end: inbound
// from the client, echoed on the response, and propagated to upstreams.
const RequestIDHeader = "X-Request-ID"

// maxInboundRequestID bounds how much client-supplied correlation data
// the gateway will accept and reflect.
const maxInboundRequestID = 128

type requestIDKey struct{}

// RequestID assigns every request a correlation id: the inbound
// X-Request-ID is honored when present and sane, otherwise a
// crypto-random UUID is generated. The id is stored in the request
// context (for logs, limiter keys and the proxy), echoed on the response
// header, and later propagated upstream by the proxy's Rewrite hook.
func RequestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := sanitizeRequestID(r.Header.Get(RequestIDHeader))
		if id == "" {
			id = uuid.NewString()
		}

		w.Header().Set(RequestIDHeader, id)
		// Stamp the inbound request too, so downstream components that
		// forward request headers (the failover proxy) always propagate
		// the id upstream, even when the client did not send one.
		r.Header.Set(RequestIDHeader, id)
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), requestIDKey{}, id)))
	})
}

// GetRequestID returns the correlation id stamped by RequestID.
func GetRequestID(ctx context.Context) string {
	id, _ := ctx.Value(requestIDKey{}).(string)
	return id
}

// sanitizeRequestID accepts printable ASCII ids without whitespace or
// control characters, up to maxInboundRequestID bytes. Anything else is
// discarded; a reflected header must never become an injection vector.
func sanitizeRequestID(raw string) string {
	if raw == "" || len(raw) > maxInboundRequestID {
		return ""
	}
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if c <= 0x20 || c >= 0x7F {
			return ""
		}
	}
	return raw
}

// randomToken is a small helper for callers that need raw entropy
// (kept package-level so tests can exercise it).
func randomToken(nBytes int) (string, error) {
	buf := make([]byte, nBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return strings.ToUpper(hex.EncodeToString(buf)), nil
}
