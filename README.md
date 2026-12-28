<div align="center">

<img src=".github/assets/logo.svg" width="110" alt="edge-gateway logo"/>

# edge-gateway

**An API gateway and distributed reverse proxy built for bad networks:
satellite, LTE, long-haul WAN. High-latency, variable-bandwidth,
intermittent backhaul is the design target, not an afterthought.**

[![CI](https://github.com/Saman-ghorayshi/edge-gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/Saman-ghorayshi/edge-gateway/actions/workflows/ci.yml)
[![Go](https://img.shields.io/badge/Go-1.22%2B-00ADD8?logo=go&logoColor=white)](https://go.dev)
[![Redis](https://img.shields.io/badge/Redis-Lua%20limiters-DC382D?logo=redis&logoColor=white)](https://redis.io)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-pgx%20config-336791?logo=postgresql&logoColor=white)](https://www.postgresql.org)
[![Tests](https://img.shields.io/badge/tests-race%20clean-2ea043)](#testing)
[![License: MIT](https://img.shields.io/badge/license-MIT-d29922)](LICENSE)
[![Docs](https://img.shields.io/badge/docs-GitHub%20Pages-5b8def)](https://saman-ghorayshi.github.io/edge-gateway/)

[Live demo site](https://saman-ghorayshi.github.io/edge-gateway/) ·
[Quick start](#-quick-start) ·
[Architecture](#-architecture) ·
[Deploy](#-deployment) ·
[Benchmarks](#-benchmarks)

<br>
<img src="docs/assets/preview.png" alt="edge-gateway live WAN simulator preview" width="860"/>

</div>

---

## 🛰️ Why

Most gateways are built for datacenters with sub-millisecond links. On a
satellite or LTE backhaul, a fresh TCP+TLS handshake costs ~1 second, NAT
drops idle connections in minutes, and one lost health probe is noise.
**edge-gateway** is designed around those realities:

- aggressive TCP keep-alives and large idle pools, so re-use is the default
- deadlines on every hop, so a wedged link surfaces as a clean **504**, never a hung goroutine
- health-check **hysteresis**, so one lost probe never ejects a healthy upstream
- atomic **Lua rate limiting** executed inside Redis, so correctness is independent of RTT
- primary→backup **failover** with isolated connection pools per target

<div align="center">
  <img src=".github/assets/architecture.svg" alt="Animated architecture diagram: client → gateway pipeline → primary/backup WAN with Redis and PostgreSQL" width="860"/>
</div>

## ✨ Features

| | |
|---|---|
| 🔀 **Failover proxy** | Ordered primary/backup targets, each with its own `http.Transport`, so a dead primary can't poison the backup's pool. Retries only rewound-able bodies; timeouts return 504 immediately; mid-stream failures are detected and never retried. |
| 🎫 **Distributed rate limiting** | Token bucket (per-tenant throughput/burst) + sliding window (per-IP ceiling), each a single atomic Lua script. Clock read **inside Redis**: one shared time source, immune to host skew. Fail-open or fail-closed when Redis is down. |
| 🔐 **Identity & encryption** | TLS 1.3 only (ECDHE forward secrecy), optional/required **mTLS** binding client-cert fingerprints to tenants, API keys stored only as SHA-256 digests. |
| 🗄️ **Hot configuration** | Tenants & routes from PostgreSQL with an atomic in-memory snapshot refreshed every 30s; the request path makes zero DB calls. Falls back to static config if Postgres is unreachable. |
| 🌊 **True streaming** | `FlushInterval: -1` flushes after every write, so chunked/SSE bodies cross the gateway without bufferbloat on asymmetric uplinks. |
| 📈 **Telemetry that never blocks** | Async buffered-channel access logging with worker pools; overflow drops are counted. Prometheus-format `/metrics` with **per-route latency histograms** (p50/p95/p99 via `histogram_quantile`), `/healthz`, `/readyz`. |
| 🔌 **WebSocket passthrough** | Upgrade requests travel into raw bidirectional relay; if the primary refuses before the handshake, the upgrade fails over to the backup like any retryable request. |
| 🧾 **RFC 7807 errors** | Every gateway-generated failure is `application/problem+json` with `type/title/status/detail/instance/request_id`. |
| 🧪 **Verified** | Race-detector-clean across all packages, latency-matrix benchmarks, and a CI job that boots the full Docker Compose stack and proves failover. |

## 🚀 Quick start

> Requires Docker. On Windows, run from Git Bash.

```bash
# 1. Clone and generate the demo PKI (TLS server cert + client cert)
git clone https://github.com/Saman-ghorayshi/edge-gateway && cd edge-gateway
bash deploy/certs/gen-certs.sh

# 2. Boot the whole stack: gateway, Redis, Postgres (seeded), two mock upstreams
docker compose -f deploy/docker-compose.yml up --build -d

# 3. Send a request (served by the primary)
curl -s -H "X-API-Key: gw_demo_key_change_me" http://localhost:8080/orders/echo
# → {"upstream":"primary", ...}

# 4. Kill the primary. Traffic transparently moves to the backup.
docker stop edge-upstream-primary
curl -s -H "X-API-Key: gw_demo_key_change_me" http://localhost:8080/orders/echo
# → {"upstream":"backup", ...}

# 5. TLS 1.3 listener on :8443 (mTLS optional in the demo)
curl -s --ssl-no-revoke --cacert deploy/certs/ca.crt \
     -H "X-API-Key: gw_demo_key_change_me" https://localhost:8443/catalog/echo
```

Telemetry: `curl http://localhost:8080/readyz` (dependency verdicts) ·
`curl http://localhost:8080/metrics` (Prometheus counters, per-route histograms) ·
Grafana at `http://localhost:3000` (provisioned dashboard, anonymous viewer).

## 🏗️ Architecture

The request pipeline is strictly ordered; that order is a correctness property:

```
RequestID → Recovery → SecureHeaders → AccessLog(async) → Auth → RateLimit → FailoverProxy
```

- **Auth must precede RateLimit**: the bucket key is the tenant ID.
- **AccessLog wraps everything**: it records the final status of every response, including problem+json errors.
- **The proxy owns deadlines**: per-request `context.WithTimeout` with route-level overrides; classification decides retry vs terminal (see [internal/proxy](internal/proxy)).

<details>
<summary><b>Failure semantics of the failover loop</b></summary>

| Situation | Behavior |
|---|---|
| Transport error (refused/reset) on primary | Passive breaker report → retry **backup** if the body was buffered (≤ `GW_BODY_RETRY_LIMIT`, default 1 MB) and rewindable |
| Deadline expired | **504 immediately**. The client already paid the full budget; doubling it on the backup is worse |
| All targets marked unhealthy | Still attempted, healthy-first; stale health must not become a self-fulfilling outage |
| Failure after response headers sent | Nothing to do; detected via a started-flag writer, never retried |
| Oversize / streaming body | Forwarded once, untouched; a gateway must not spool unbounded uploads |

</details>

<details>
<summary><b>The atomic token-bucket Lua script</b> (per-tenant, one round trip)</summary>

```lua
-- Clock read inside Redis: one shared time source for every gateway instance.
local t = redis.call('TIME'); local now = t[1]*1000 + math.floor(t[2]/1000)
local st = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tok = tonumber(st[1]) or capacity
local ts  = tonumber(st[2]) or now
tok = math.min(capacity, tok + math.max(0, now - ts) * rate / 1000.0)
-- spend, write back, PEXPIRE, return {allowed, remaining, retry_after, reset_after}
```

Full scripts: [internal/limiter/scripts/](internal/limiter/scripts/),
embedded with `go:embed`, dispatched via `EVALSHA` with automatic `EVAL` fallback.

</details>

## 🚢 Deployment

<details open>
<summary><b>Docker Compose (full demo stack)</b></summary>

```bash
bash deploy/certs/gen-certs.sh
cd deploy && docker compose up --build -d
```

Services: `gateway` (:8080 HTTP, :8443 TLS/mTLS), `redis` (AOF, `noeviction`;
limiter counters must never be evicted), `postgres` (seeded demo tenant +
routes), `upstream-primary` (40 ms latency), `upstream-backup` (120 ms).
All with healthchecks and ordered startup.

</details>

<details>
<summary><b>Single container (GHCR) with external dependencies</b></summary>

```bash
docker run -d -p 8080:8080 \
  -e REDIS_ADDR=redis.internal:6379 \
  -e POSTGRES_DSN=postgres://gateway:***@pg.internal:5432/gateway \
  -e GW_UPSTREAM_PRIMARY=http://app-a:9000 \
  -e GW_UPSTREAM_BACKUP=http://app-b:9000 \
  ghcr.io/saman-ghorayshi/edge-gateway:latest
```

Images are published automatically on `v*` tags by GitHub Actions.

</details>

<details>
<summary><b>From source</b></summary>

```bash
go build -o gateway ./cmd/gateway
GW_LISTEN_ADDR=:8080 \
REDIS_ADDR=127.0.0.1:6379 \
POSTGRES_DSN=postgres://gateway:***@pg:5432/gateway \
./gateway
```

Without `POSTGRES_DSN`, the gateway boots in static mode: one demo tenant
(`GW_DEMO_API_KEY`) and one route (`GW_UPSTREAM_PRIMARY` / `GW_UPSTREAM_BACKUP`).

</details>

<details>
<summary><b>Enable the docs site (GitHub Pages)</b></summary>

1. Push this repo to GitHub; the **Pages** workflow deploys [docs/](docs/index.html) automatically on every push to `main`.
2. One-time setting: **Settings → Pages → Source: GitHub Actions**.
3. Your site lands at `https://<username>.github.io/edge-gateway/`.

</details>

## 📊 Benchmarks

Full pipeline (auth → Redis token bucket → failover proxy), 12 parallel workers,
simulated upstream latency. Rerun yourself: `make bench`.

| Upstream latency | ns/op | allocs/op | Reading |
|---|---|---|---|
| 0 ms | ~412 µs | ~1,190 | baseline (hermetic miniredis Lua dominates) |
| 25 ms | ~2.4 ms | ~1,210 | RTT ÷ GOMAXPROCS + overhead |
| 100 ms | ~9.0 ms | ~1,250 | pooling keeps allocations flat |
| 250 ms | ~24 ms | ~1,330 | satellite-class link, still streaming |
| failover path | ~0.7 ms | ~1,190 | dead primary detected, backup served |

Shape matters more than numbers: ns/op scales as *latency/parallelism + overhead*
and allocations stay flat across the matrix. That's connection pooling doing its job.

## ⚙️ Configuration

All settings are environment variables (12-factor). Highlights:

<details>
<summary><b>Full reference</b></summary>

| Variable | Default | Meaning |
|---|---|---|
| `GW_LISTEN_ADDR` | `:8080` | HTTP listener |
| `GW_TLS_LISTEN_ADDR` / `GW_TLS_CERT` / `GW_TLS_KEY` | n/a | TLS listener (all three or none) |
| `GW_MTLS` | `none` | `none` / `optional` / `require` client certs |
| `GW_CLIENT_CA_FILE` / `GW_UPSTREAM_CA_FILE` | n/a | private CA pools for mTLS / upstream TLS |
| `REDIS_ADDR` / `REDIS_PASSWORD` / `REDIS_DB` | `127.0.0.1:6379` | limiter backend |
| `POSTGRES_DSN` | n/a | config source; empty = static demo mode |
| `GW_DEMO_API_KEY` | `gw_demo_key_change_me` | fallback tenant key (static mode) |
| `GW_UPSTREAM_PRIMARY` / `GW_UPSTREAM_BACKUP` | n/a | static-mode route targets |
| `GW_REQUEST_TIMEOUT` | `30s` | default per-request upstream deadline |
| `GW_BODY_RETRY_LIMIT` | `1MiB` | max body buffered for failover retries |
| `GW_HEALTH_PATH` / `_INTERVAL` / `_TIMEOUT` / `_FAILS` / `_PASSES` | `/healthz` · 5s · 3s · 3 · 2 | active health checking |
| `GW_RATE_FAIL_OPEN` | `true` | limiter behavior when Redis is unreachable |
| `GW_PER_IP_LIMIT` / `GW_PER_IP_WINDOW` | off | optional per-IP sliding window |
| `GW_CONFIG_REFRESH` | `30s` | Postgres poll interval |
| `GW_METRICS_BUFFER` / `GW_METRICS_WORKERS` | `8192` · `2` | async log pipeline |
| `GW_LOG_LEVEL` | `info` | `debug` / `info` / `warn` / `error` |
| `GW_SHUTDOWN_TIMEOUT` | `30s` | drain window on SIGTERM |
| `GW_DIAL_TIMEOUT`, `GW_KEEPALIVE`, `GW_MAX_IDLE_CONNS(_PER_HOST)`, `GW_IDLE_CONN_TIMEOUT`, `GW_TLS_HANDSHAKE_TIMEOUT`, `GW_RESPONSE_HEADER_TIMEOUT`, `GW_EXPECT_CONTINUE_TIMEOUT` | 5s · 15s · 512 · 256 · 90s · 10s · 60s · 1s | outbound transport tuning |

</details>

## 📦 Reproducible builds

Dependencies are **vendored** (`vendor/`), so `docker compose build`
works with no network access at all: broken DNS filters and dead
corporate proxies cannot break a release build.

## 🧪 Testing

```bash
go test ./...        # unit + integration (miniredis, httptest)
make race            # everything under -race
make bench           # latency-matrix benchmarks under -race
```

CI runs on every push/PR: vet, build, race tests, a benchmark smoke, and a job
that boots the **full Docker Compose stack**, waits for readiness, proves an
authenticated request is proxied and an unauthenticated one gets a 401.

## 🧩 Beyond the gateway

- **[`pkg/circuitbreaker`](pkg/circuitbreaker/)** — the breaker pattern extracted as a standalone, dependency-free Go library: closed/open/half-open with cooldown, one-probe half-open gating, injectable clock, race-detector clean. [`go get` it](pkg/circuitbreaker/) and use it around any network call.
- **Kubernetes ingress controller** — [`cmd/ingress-controller`](cmd/ingress-controller) watches Ingress + Endpoints over the **raw API (no client-go)** and programs the failover proxy: every Prefix path becomes a route, ready pods become primary/backup targets. Manifests in [`deploy/kubernetes/`](deploy/kubernetes/).
- **Observability stack** — the compose demo now ships Prometheus + Grafana with a provisioned dashboard: RPS by status class, per-route p50/p95/p99, failover/timeout/error rates, throttling, log-pipeline health. Open `http://localhost:3000` after `docker compose up`.
- **Multi-region recipe** — [`deploy/multiregion/`](deploy/multiregion/README.md) boots a region as gateway+Redis only (static config, no Postgres at the edge) with a DNS-failover checklist and the curl commands to measure both regions.

## 🗺️ Roadmap

- [ ] Postgres `LISTEN/NOTIFY` hot reload (polling stays as fallback)
- [ ] Redis Sentinel / Cluster for limiter HA
- [ ] OpenTelemetry spans around the proxy attempt loop
- [ ] gRPC (h2c) upstream proxying
- [ ] Latency histograms (p50/p99 per route) in `/metrics`
- [ ] JWT identity provider beside API keys

## 📄 License

[MIT](LICENSE) · © 2026 Saman

<div align="center">
  <sub>Built for the places where the network is the adversary.</sub>
</div>
