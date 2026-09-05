package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"time"
)

// HashAPIKey derives the stored form of a raw API key. The raw key is the
// only secret; everything persisted and compared is this digest.
func HashAPIKey(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

// StaticSource serves configuration from memory. It covers two cases:
// booting without a database (edge boxes that must come up degraded) and
// tests. Both tenants and routes are provided at construction.
type StaticSource struct {
	tenants []Tenant
	routes  []Route
}

// NewStaticSource copies the inputs so later mutations by callers cannot
// corrupt the registry's view.
func NewStaticSource(tenants []Tenant, routes []Route) *StaticSource {
	t := make([]Tenant, len(tenants))
	copy(t, tenants)
	r := make([]Route, len(routes))
	copy(r, routes)
	return &StaticSource{tenants: t, routes: r}
}

// Tenants returns the configured tenants.
func (s *StaticSource) Tenants(ctx context.Context) ([]Tenant, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("store: tenants: %w", err)
	}
	out := make([]Tenant, len(s.tenants))
	copy(out, s.tenants)
	return out, nil
}

// Routes returns the configured routes.
func (s *StaticSource) Routes(ctx context.Context) ([]Route, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("store: routes: %w", err)
	}
	out := make([]Route, len(s.routes))
	copy(out, s.routes)
	return out, nil
}

// DefaultDemoConfig builds a sensible standalone demo: one tenant with a
// fixed demo key and one route pair. Used when Postgres is unreachable
// and the operator asked for the gateway to boot anyway.
func DefaultDemoConfig(demoKey, primaryURL, backupURL string, timeout time.Duration) ([]Tenant, []Route) {
	tenants := []Tenant{{
		ID:         "tenant-demo",
		Name:       "demo",
		APIKeyHash: HashAPIKey(demoKey),
		RatePerSec: 100,
		Burst:      200,
		Enabled:    true,
	}}
	routes := []Route{{
		Name:        "default",
		PathPrefix:  "/",
		PrimaryURL:  primaryURL,
		BackupURL:   backupURL,
		Timeout:     timeout,
		StripPrefix: false,
		Enabled:     true,
	}}
	return tenants, routes
}
