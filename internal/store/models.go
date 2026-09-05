// Package store owns configuration state: tenants, routes and the
// in-memory registry that the hot path reads. Postgres is the source of
// truth; the registry holds an atomic snapshot refreshed on a timer so
// request handling never touches the database.
package store

import (
	"context"
	"time"
)

// Tenant is an authenticated API consumer. Raw API keys are never stored
// or logged: only the SHA-256 hex digest of the key is persisted, so a
// database leak does not leak credentials.
type Tenant struct {
	ID string `json:"id"`
	// Name is a human label for logs and dashboards.
	Name string `json:"name"`
	// APIKeyHash is the lowercase hex SHA-256 of the raw API key.
	APIKeyHash string `json:"api_key_hash"`
	// RatePerSec is the sustained token-refill rate for this tenant.
	RatePerSec float64 `json:"rate_per_sec"`
	// Burst is the token bucket capacity (maximum instantaneous burst).
	Burst int64 `json:"burst"`
	// Enabled=false rejects the tenant outright (soft disable).
	Enabled bool `json:"enabled"`
	// CertFingerprint, when set, is the lowercase hex SHA-256 of the
	// tenant's client-certificate DER, enabling mTLS-bound identity.
	CertFingerprint string `json:"cert_fingerprint"`
}

// Route is one proxied path prefix and its failover pair.
type Route struct {
	Name        string        `json:"name"`
	PathPrefix  string        `json:"path_prefix"`
	PrimaryURL  string        `json:"primary_url"`
	BackupURL   string        `json:"backup_url"`
	Timeout     time.Duration `json:"timeout"`
	StripPrefix bool          `json:"strip_prefix"`
	Enabled     bool          `json:"enabled"`
}

// Source is the configuration read contract. Postgres implements it;
// StaticSource implements it for deployments that run without a database
// (or while Postgres is down at boot).
type Source interface {
	Tenants(ctx context.Context) ([]Tenant, error)
	Routes(ctx context.Context) ([]Route, error)
}
