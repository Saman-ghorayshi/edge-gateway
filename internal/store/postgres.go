package store

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Postgres is a Source backed by pgx. Queries are deliberately simple and
// unpaginated: the config tables are small (hundreds of rows at most) and
// reread in full on every refresh.
type Postgres struct {
	pool *pgxpool.Pool
}

// ConnectPostgres opens a pool with production-sane pool sizing and
// retries until the database answers or attempts run out. Every failure
// is logged with its wait so the boot log shows the backhaul story.
func ConnectPostgres(ctx context.Context, dsn string, attempts int, logger *slog.Logger) (*Postgres, error) {
	if dsn == "" {
		return nil, fmt.Errorf("store: empty postgres DSN")
	}
	if logger == nil {
		logger = slog.Default()
	}

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("store: parse DSN: %w", err)
	}
	cfg.MinConns = 1
	cfg.MaxConns = 8
	cfg.MaxConnLifetime = 30 * time.Minute
	cfg.MaxConnIdleTime = 5 * time.Minute

	backoff := 500 * time.Millisecond
	var lastErr error
	for attempt := 1; attempt <= attempts; attempt++ {
		if attempt > 1 {
			logger.Warn("store: postgres not ready, retrying",
				"attempt", attempt, "next_backoff", backoff.String(), "error", lastErr)
			select {
			case <-ctx.Done():
				return nil, fmt.Errorf("store: postgres connect canceled: %w", ctx.Err())
			case <-time.After(backoff):
			}
			backoff *= 2
			if backoff > 10*time.Second {
				backoff = 10 * time.Second
			}
		}

		pool, perr := pgxpool.NewWithConfig(ctx, cfg)
		if perr != nil {
			lastErr = perr
			continue
		}
		pingCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		perr = pool.Ping(pingCtx)
		cancel()
		if perr != nil {
			pool.Close()
			lastErr = perr
			continue
		}
		return &Postgres{pool: pool}, nil
	}
	return nil, fmt.Errorf("store: postgres unreachable after %d attempts: %w", attempts, lastErr)
}

// Close releases the pool.
func (p *Postgres) Close() {
	if p != nil && p.pool != nil {
		p.pool.Close()
	}
}

// Ping verifies the database is still reachable (used by /readyz).
func (p *Postgres) Ping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := p.pool.Ping(ctx); err != nil {
		return fmt.Errorf("store: ping: %w", err)
	}
	return nil
}

// Tenants loads the full tenant table.
func (p *Postgres) Tenants(ctx context.Context) ([]Tenant, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	rows, err := p.pool.Query(ctx, `
		SELECT id, name, api_key_hash, rate_per_sec, burst, enabled, cert_fingerprint
		FROM tenants`)
	if err != nil {
		return nil, fmt.Errorf("store: query tenants: %w", err)
	}
	defer rows.Close()

	var out []Tenant
	for rows.Next() {
		var t Tenant
		var fp *string
		var rate *float64
		var burst *int64
		if err := rows.Scan(&t.ID, &t.Name, &t.APIKeyHash, &rate, &burst, &t.Enabled, &fp); err != nil {
			return nil, fmt.Errorf("store: scan tenant: %w", err)
		}
		if fp != nil {
			t.CertFingerprint = *fp
		}
		if rate != nil {
			t.RatePerSec = *rate
		}
		if burst != nil {
			t.Burst = *burst
		}
		out = append(out, t)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: iterate tenants: %w", err)
	}
	return out, nil
}

// Routes loads the full route table.
func (p *Postgres) Routes(ctx context.Context) ([]Route, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	rows, err := p.pool.Query(ctx, `
		SELECT name, path_prefix, primary_url, backup_url, timeout_ms, strip_prefix, enabled
		FROM routes`)
	if err != nil {
		return nil, fmt.Errorf("store: query routes: %w", err)
	}
	defer rows.Close()

	var out []Route
	for rows.Next() {
		var r Route
		var timeoutMs *int
		var backup *string
		if err := rows.Scan(&r.Name, &r.PathPrefix, &r.PrimaryURL, &backup, &timeoutMs, &r.StripPrefix, &r.Enabled); err != nil {
			return nil, fmt.Errorf("store: scan route: %w", err)
		}
		if backup != nil {
			r.BackupURL = *backup
		}
		if timeoutMs != nil && *timeoutMs > 0 {
			r.Timeout = time.Duration(*timeoutMs) * time.Millisecond
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: iterate routes: %w", err)
	}
	return out, nil
}
