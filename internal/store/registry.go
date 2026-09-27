package store

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Saman-ghorayshi/edge-gateway/internal/proxy"
)

// Snapshot is an immutable view of configuration. Readers grab the
// current pointer and use it lock-free for the lifetime of a request.
type Snapshot struct {
	// TenantsByKeyHash maps HashAPIKey(raw) → tenant.
	TenantsByKeyHash map[string]*Tenant
	// TenantsByFingerprint maps a client-cert SHA-256 → tenant.
	TenantsByFingerprint map[string]*Tenant
	// Routes is the enabled route table for the proxy.
	Routes []proxy.Route
}

// EmptySnapshot is the cold state before the first load succeeds.
func EmptySnapshot() *Snapshot {
	return &Snapshot{
		TenantsByKeyHash:     map[string]*Tenant{},
		TenantsByFingerprint: map[string]*Tenant{},
		Routes:               []proxy.Route{},
	}
}

// Registry owns the current Snapshot and refreshes it from a Source on a
// timer. A failed refresh keeps the previous snapshot: on an intermittent
// backhaul, stale-but-working configuration beats a gateway that cannot
// resolve routes because Postgres blipped.
type Registry struct {
	src      Source
	interval time.Duration
	logger   *slog.Logger

	snap atomic.Pointer[Snapshot]

	mu       sync.Mutex
	loading  bool
	onChange func(*Snapshot)
}

// OnChange registers a callback invoked after every successful load
// (including the initial one) with the fresh snapshot. Callbacks run on
// the refresh goroutine and must be fast: a slow callback delays later
// refreshes. Re-registering replaces the previous callback.
func (r *Registry) OnChange(fn func(*Snapshot)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.onChange = fn
}

// NewRegistry performs the initial load synchronously: callers get a hard
// error at boot if no configuration is available at all.
func NewRegistry(ctx context.Context, src Source, refreshEvery time.Duration, logger *slog.Logger) (*Registry, error) {
	if src == nil {
		return nil, fmt.Errorf("store: nil config source")
	}
	if logger == nil {
		logger = slog.Default()
	}
	if refreshEvery <= 0 {
		refreshEvery = 30 * time.Second
	}

	r := &Registry{
		src:      src,
		interval: refreshEvery,
		logger:   logger,
	}
	r.snap.Store(EmptySnapshot())
	if _, err := r.load(ctx); err != nil {
		return nil, err
	}
	return r, nil
}

// Snapshot returns the current configuration. It is never nil.
func (r *Registry) Snapshot() *Snapshot {
	return r.snap.Load()
}

// load fetches tenants and routes and stores a fresh snapshot. Returns
// the snapshot counts for logging.
func (r *Registry) load(ctx context.Context) (int, error) {
	// Singleflight: a slow Postgres call must not stack up refreshers.
	r.mu.Lock()
	if r.loading {
		r.mu.Unlock()
		return 0, nil
	}
	r.loading = true
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		r.loading = false
		r.mu.Unlock()
	}()

	tenants, err := r.src.Tenants(ctx)
	if err != nil {
		return 0, fmt.Errorf("store: load tenants: %w", err)
	}
	routes, err := r.src.Routes(ctx)
	if err != nil {
		return 0, fmt.Errorf("store: load routes: %w", err)
	}

	snap := EmptySnapshot()
	for i := range tenants {
		t := tenants[i] // copy: rows are reused storage
		if !t.Enabled {
			continue
		}
		if t.APIKeyHash != "" {
			snap.TenantsByKeyHash[t.APIKeyHash] = &t
		}
		if t.CertFingerprint != "" {
			snap.TenantsByFingerprint[t.CertFingerprint] = &t
		}
	}
	for _, rt := range routes {
		if !rt.Enabled {
			continue
		}
		snap.Routes = append(snap.Routes, proxy.Route{
			Name:        rt.Name,
			PathPrefix:  rt.PathPrefix,
			PrimaryURL:  rt.PrimaryURL,
			BackupURL:   rt.BackupURL,
			Timeout:     rt.Timeout,
			StripPrefix: rt.StripPrefix,
		})
	}

	r.snap.Store(snap)

	r.mu.Lock()
	cb := r.onChange
	r.mu.Unlock()
	if cb != nil {
		cb(snap)
	}
	return len(tenants), nil
}

// StartRefresh runs the periodic refresh until ctx is canceled.
func (r *Registry) StartRefresh(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(r.interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			refreshCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			n, err := r.load(refreshCtx)
			cancel()
			switch {
			case err != nil:
				r.logger.Warn("store: config refresh failed, keeping previous snapshot", "error", err)
			case n > 0:
				r.logger.Info("store: configuration refreshed", "tenants", n)
			}
		}
	}()
}
