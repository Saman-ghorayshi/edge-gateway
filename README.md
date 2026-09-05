# edge-gateway

A production-grade API gateway and distributed reverse proxy built for
edge deployments on **high-latency, variable-bandwidth, intermittently
available backhaul links** (satellite, 4G/LTE, long-haul WAN).

Go 1.22+ · stdlib `net/http` + chi · Redis (go-redis) · PostgreSQL (pgx).

---

## Architecture

```
                        ┌────────────────────────────────────────────────────┐
 client ── TLS 1.3 ──►  │  RequestID → Recovery → SecureHeaders → AccessLog  │
                        │      → Auth → RateLimit → FailoverProxy            │
                        └───────────────┬───────────────────────┬────────────┘
                                        │                       │
                     ┌──────────────────┘                       │
                     ▼                                          ▼
        ┌─────────────────────────┐                ┌────────────────────────┐
        │ primary WAN (health ✓)  │                │ Redis  (token bucket + │
        └───────────┬─────────────┘                │ sliding window, Lua)   │
                    │ transport error → retry      └────────────────────────┘
                    ▼
        ┌─────────────────────────┐                ┌────────────────────────┐
        │ backup WAN              │                │ Postgres (tenant/route │
        └─────────────────────────┘                │ config, 30s refresh)   │
                                                   └────────────────────────┘
```

### Resilient transport (`internal/transport`)
- TCP keep-alives every 15s — pooled connections survive NAT idle drops and
  dead links are detected by probe failure, not by a stuck request.
- Large per-host idle pools (256 conns) — a fresh TCP+TLS handshake on a
  250 ms RTT link costs ~1 s, so re-use is everything.
- Explicit `TLSHandshakeTimeout` / `ResponseHeaderTimeout` so a wedged link
  surfaces as a 504 instead of a hung goroutine.
- `sync.Pool` of 32 KiB copy buffers shared by the retry-buffering path.
- `FlushInterval: -1` on the reverse proxy: chunked/SSE bodies are flushed
  after every write — no bufferbloat on asymmetric uplinks.

### Failover proxy (`internal/proxy`)
- Ordered targets per route (primary → backup), each with **its own
  `http.Transport`** — a dead primary cannot poison the backup's pool.
- Health-aware ordering (healthy first; if *all* are marked down, traffic
  is still attempted — stale health must not become a self-fulfilling
  outage).
- Retries only when safe: bodies ≤ `GW_BODY_RETRY_LIMIT` (1 MiB default)
  are buffered and rewound; larger bodies stream through and are attempted
  once.
- Error classes: transport errors retry the next target; **deadlines return
  504 immediately** (the client has already paid the full wait); mid-stream
  failures are detected via a started-flag writer and are never retried.
- RFC 7807 `application/problem+json` for every gateway-generated error
  (401/404/413/429/502/503/504).

### Health checking (`internal/health`)
- Active probes per target with jitter; hysteresis on both sides
  (3 consecutive fails to eject, 2 consecutive passes to recover) so one
  lost probe on a lossy link never ejects a healthy upstream.
- The proxy feeds **passive** observations (live-traffic failures) into the
  same breakers, so a target degrades between probes.

### Distributed rate limiting (`internal/limiter`)
- **Token bucket** (per-tenant throughput + burst) and **sliding window**
  (per-IP hard ceiling), each a single atomic Lua script — no
  compare-and-swap loops, so correctness does not degrade with RTT.
- The clock is read **inside Redis** (`redis.call('TIME')`): every gateway
  instance shares one time source, immune to host skew.
- Redis-down is configurable: fail-open (default, availability) or
  fail-closed (enforcement); limiter calls are budgeted at 250 ms.
- `X-RateLimit-Limit/Remaining/Reset` + `Retry-After` on 429.

### Identity & encryption
- **TLS 1.3 only** (`MinVersion: tls.VersionTLS13`): ECDHE gives every
  session perfect forward secrecy; AES-GCM / ChaCha20-Poly1305 bulk
  ciphers. This is the standard, audited stack used by banks and
  governments — practically uncrackable, with zero custom crypto.
- **mTLS** (`GW_MTLS=optional|require`): the client certificate's
  SHA-256 fingerprint binds the connection to a tenant (`tenants.cert_fingerprint`),
  so *who is using the gateway* is proven cryptographically, not asserted.
- API keys are stored **only as SHA-256 hashes**; Postgres never sees a raw
  credential, and the request path performs zero database calls (the
  registry snapshot is the cache, refreshed every 30 s).
- The gateway terminates TLS by design (a proxy must read traffic to route
  it) — the wire is opaque to any middleman; the gateway is the trust
  boundary. Upstream connections can use TLS with a private CA pool
  (`GW_UPSTREAM_CA_FILE`); certificate verification is always on.

### Telemetry (`internal/metrics`)
- Access logging through a **buffered channel + worker pool**: the request
  path does a non-blocking send and never waits on logging; overflow drops
  are counted and exposed in `/metrics`.
- Prometheus-format counters: requests by status class, failovers,
  upstream timeouts/errors, Redis errors, auth failures, dropped events.

---

## Layout

```
cmd/gateway          entrypoint: wiring, TLS, graceful shutdown
cmd/mockupstream     controllable fake backend (latency, fail-rate, streaming)
internal/config      12-factor env config + validation
internal/problem     RFC 7807 problem+json writers
internal/transport   tuned http.Transport + buffer pool
internal/limiter     Redis Lua token bucket + sliding window
internal/health      active health checker with hysteresis
internal/proxy       failover reverse proxy + retry semantics
internal/middleware  requestid, auth, ratelimit, accesslog, recovery, secure headers
internal/store       pgx repository, static source, snapshot registry
internal/metrics     async buffered pipeline + atomic counters
internal/server      assembly: pipeline, /healthz /readyz /metrics, listeners
deploy/              docker-compose demo, postgres seed, redis conf, PKI script
```

## Running the demo

Requires Docker. On Windows, run from Git Bash.

```bash
# 1. Demo PKI (TLS server cert + client cert for mTLS)
bash deploy/certs/gen-certs.sh

# 2. Stack: gateway, redis, postgres (seeded), two mock upstreams
docker compose -f deploy/docker-compose.yml up --build -d

# 3. Talk to it (demo key, seeded in Postgres)
curl -s -H "X-API-Key: gw_demo_key_change_me" http://localhost:8080/orders/echo
# → {"upstream":"primary", ...}

# 4. Failover demo: kill the primary; traffic moves to the backup
docker stop edge-upstream-primary
curl -s -H "X-API-Key: gw_demo_key_change_me" http://localhost:8080/orders/echo
# → {"upstream":"backup", ...}

# 5. TLS 1.3 listener on :8443 (mTLS optional)
curl -s --ssl-no-revoke --cacert deploy/certs/ca.crt \
     -H "X-API-Key: gw_demo_key_change_me" https://localhost:8443/catalog/echo

# 6. Telemetry
curl -s http://localhost:8080/readyz   # dependency verdicts
curl -s http://localhost:8080/metrics  # prometheus counters
```

Notes:
- If your network routes Docker builds through a local proxy (e.g.
  `127.0.0.1:10809`), clear it for the build:
  `docker compose build --build-arg HTTP_PROXY= --build-arg HTTPS_PROXY= …`.
- `--ssl-no-revoke` is only needed because the demo CA publishes no CRL
  (Windows schannel checks revocation by default).
- To bind mTLS identity: put the printed client-cert fingerprint into
  `tenants.cert_fingerprint` and send the client cert with
  `curl --cert deploy/certs/client.crt --key deploy/certs/client.key`.

## Benchmarks

Two layers, both run under the race detector:

```bash
# full pipeline: auth → token bucket (Redis) → failover proxy
# simulated upstream latencies: 0 / 25 / 100 / 250 ms
make bench
# or directly (portable 64-bit gcc for CGO on Windows — see Makefile):
go test -bench=. -benchmem -run='^$' -race ./internal/proxy ./internal/limiter ./internal/server
```

Measured on the reference machine (12 threads), full pipeline:
~0.43 ms/op at 0 ms upstream latency (dominated by the in-process
miniredis Lua VM used for hermetic runs; real Redis is lighter), scaling
with RTT as `latency/GOMAXPROCS + overhead` — e.g. 24 ms/op at 250 ms —
with a flat ~125 allocs/op, confirming connection re-use.

## Configuration

All settings are environment variables (defaults in parentheses):

| Variable | Meaning |
|---|---|
| `GW_LISTEN_ADDR` (:8080) | HTTP listener |
| `GW_TLS_LISTEN_ADDR` / `GW_TLS_CERT` / `GW_TLS_KEY` | TLS listener (all three or none) |
| `GW_MTLS` (none) | `none` / `optional` / `require` client certs |
| `GW_CLIENT_CA_FILE` | CA pool for client certs |
| `GW_UPSTREAM_CA_FILE` | CA pool for https upstreams |
| `REDIS_ADDR` / `REDIS_PASSWORD` / `REDIS_DB` | limiter backend |
| `POSTGRES_DSN` | tenant/route config; empty = static demo mode |
| `GW_DEMO_API_KEY` | fallback tenant key when Postgres is absent |
| `GW_UPSTREAM_PRIMARY` / `GW_UPSTREAM_BACKUP` | static-mode route targets |
| `GW_REQUEST_TIMEOUT` (30s) | default per-request upstream deadline |
| `GW_BODY_RETRY_LIMIT` (1MiB) | max body buffered for failover retries |
| `GW_HEALTH_PATH/INTERVAL/TIMEOUT/FAILS/PASSES` | active health checking |
| `GW_RATE_FAIL_OPEN` (true) | limiter behavior when Redis is down |
| `GW_PER_IP_LIMIT` / `GW_PER_IP_WINDOW` | optional per-IP sliding window |
| `GW_CONFIG_REFRESH` (30s) | Postgres poll interval |
| `GW_METRICS_BUFFER` / `GW_METRICS_WORKERS` | async log pipeline sizing |
| `GW_LOG_LEVEL` (info) | debug / info / warn / error |
| `GW_SHUTDOWN_TIMEOUT` (30s) | drain window on SIGTERM |
| `GW_DIAL_TIMEOUT`, `GW_KEEPALIVE`, `GW_MAX_IDLE_CONNS(_PER_HOST)`, `GW_IDLE_CONN_TIMEOUT`, `GW_TLS_HANDSHAKE_TIMEOUT`, `GW_RESPONSE_HEADER_TIMEOUT`, `GW_EXPECT_CONTINUE_TIMEOUT` | outbound transport tuning |

## Tests

```bash
go test ./...        # unit + integration (miniredis, httptest)
make race            # everything under -race
```

Coverage highlights: token-bucket refill math with injected clocks,
sliding-window edge behavior, failover (refused/timeout/mid-stream),
oversize-body streaming, health hysteresis, auth (header + mTLS
fingerprint), limiter fail-open/closed, registry refresh under source
failure, full-stack end-to-end through the assembled server.
