package middleware

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"net/http"
	"strings"

	"github.com/Saman-ghorayshi/edge-gateway/internal/metrics"
	"github.com/Saman-ghorayshi/edge-gateway/internal/problem"
	"github.com/Saman-ghorayshi/edge-gateway/internal/store"
)

type tenantKey struct{}

// ConfigSource is what auth reads tenant data from. *store.Registry
// implements it. The snapshot IS the cache: Postgres is refreshed into
// memory on a timer, so the request path performs zero database calls;
// a 10k req/s gateway produces ~0 Postgres qps.
type ConfigSource interface {
	Snapshot() *store.Snapshot
}

// GetTenant returns the authenticated tenant, if the auth middleware ran.
func GetTenant(ctx context.Context) *store.Tenant {
	t, _ := ctx.Value(tenantKey{}).(*store.Tenant)
	return t
}

// Auth authenticates the request as one tenant.
//
// Two identity mechanisms, checked in order:
//
//  1. API key: "X-API-Key: <raw>" or "Authorization: Bearer <raw>". Only
//     the SHA-256 digest is compared against the snapshot; raw keys are
//     never stored, logged, or compared in variable-time.
//  2. mTLS: when the connection presented a client certificate, the
//     SHA-256 of its DER matches a tenant's CertFingerprint. This binds
//     "who is using the gateway" to a cryptographic credential.
//
// Anything else is a 401 problem+json response.
func Auth(src ConfigSource, counters *metrics.Counters, logger *slog.Logger) Middleware {
	if logger == nil {
		logger = slog.Default()
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			snap := src.Snapshot()

			tenant := lookupByKey(snap, r)
			if tenant == nil {
				tenant = lookupByFingerprint(snap, r)
			}

			if tenant == nil || !tenant.Enabled {
				counters.ObserveAuthFailure()
				problem.Write(w, r, problem.Unauthorized(""))
				return
			}

			// Correlate downstream logs and upstream calls with the tenant.
			w.Header().Set("X-Tenant-ID", tenant.ID)
			next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), tenantKey{}, tenant)))
		})
	}
}

// lookupByKey resolves the API key from either accepted header.
func lookupByKey(snap *store.Snapshot, r *http.Request) *store.Tenant {
	raw := strings.TrimSpace(r.Header.Get("X-API-Key"))
	if raw == "" {
		auth := strings.TrimSpace(r.Header.Get("Authorization"))
		if len(auth) > 7 && strings.EqualFold(auth[:7], "Bearer ") {
			raw = strings.TrimSpace(auth[7:])
		}
	}
	if raw == "" {
		return nil
	}
	// Log only a prefix, never the full credential.
	if tenant := snap.TenantsByKeyHash[store.HashAPIKey(raw)]; tenant != nil {
		return tenant
	}
	return nil
}

// lookupByFingerprint resolves the client certificate presented on the
// TLS connection, when the server requested one.
func lookupByFingerprint(snap *store.Snapshot, r *http.Request) *store.Tenant {
	if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
		return nil
	}
	cert := r.TLS.PeerCertificates[0]
	sum := sha256.Sum256(cert.Raw)
	fp := hex.EncodeToString(sum[:])
	return snap.TenantsByFingerprint[fp]
}
