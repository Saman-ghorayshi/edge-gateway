-- Demo configuration for the edge-gateway. Loaded once by the official
-- postgres image on first boot (mounted into /docker-entrypoint-initdb.d).

CREATE TABLE IF NOT EXISTS tenants (
    id              TEXT PRIMARY KEY,
    name            TEXT NOT NULL,
    api_key_hash    TEXT NOT NULL UNIQUE,
    rate_per_sec    DOUBLE PRECISION NOT NULL DEFAULT 10,
    burst           BIGINT NOT NULL DEFAULT 20,
    enabled         BOOLEAN NOT NULL DEFAULT TRUE,
    cert_fingerprint TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS routes (
    name            TEXT PRIMARY KEY,
    path_prefix     TEXT NOT NULL,
    primary_url     TEXT NOT NULL,
    backup_url      TEXT,
    timeout_ms      INTEGER,
    strip_prefix    BOOLEAN NOT NULL DEFAULT FALSE,
    enabled         BOOLEAN NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Demo tenant. The raw demo key is: gw_demo_key_change_me
-- (SHA-256 stored below; the README shows how to rotate it).
INSERT INTO tenants (id, name, api_key_hash, rate_per_sec, burst, enabled)
VALUES
    ('tenant-demo', 'demo',
     'd3f42aeed46ea7651dd17e8d646310f540ff84e56ecb8ccc24f7ee392f252f67', 100, 200, TRUE)
ON CONFLICT (id) DO NOTHING;

-- Demo routes: primary WAN with a backup WAN for the same service.
INSERT INTO routes (name, path_prefix, primary_url, backup_url, timeout_ms, strip_prefix, enabled)
VALUES
    ('orders', '/orders', 'http://upstream-primary:9001', 'http://upstream-backup:9002', 15000, TRUE, TRUE),
    ('catalog', '/catalog', 'http://upstream-primary:9001', 'http://upstream-backup:9002', 10000, TRUE, TRUE)
ON CONFLICT (name) DO NOTHING;
