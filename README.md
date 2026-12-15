# Distributed Rate Limiter

A Redis-backed rate limit service in Go. Every decision is one Redis Function call that takes time from Redis `TIME`, so clients and replicas stay in sync. It speaks Connect and Envoy's rate-limit API (version 3), and ships with a full local stack: Redis Cluster, Envoy, OpenTelemetry, and k6 load tests.

## Architecture

```mermaid
flowchart LR
  client[Client] --> envoy[Envoy]
  envoy -->|"ext_authz RLS v3"| rls[RateLimitService]
  envoy --> app[SampleApp]
  client -->|"Connect / gRPC / JSON"| rls
  rls --> res[Deny cache · circuit breaker · fallback]
  res --> redis[(Redis Cluster)]
  rls --> otel[OTel Collector]
  otel --> prom[Prometheus]
  otel --> tempo[Tempo]
  prom --> grafana[Grafana]
  tempo --> grafana
```

## Rate limiting under load

During the k6 burst around 18:30, Grafana showed a peak of about **1,430 requests/s**. The per-user rule denied roughly 1,050 requests/s at that point.

The four cards show the subsequent steady test on the right. Grafana reported **500.0 requests/s**, matching the k6 target exactly, with **0.0% denied** and **511.59 µs** p99 decision latency.

![Guide to the steady test readings with the Redis circuit breaker closed](docs/grafana-burst-guide.svg)

![Grafana showing a burst around 18:30 followed by steady traffic at 500 requests/s](docs/grafana-burst.png)

Both charts are stacked. The top line shows total throughput. In the left chart, the green band shows denied requests. The gap between the green and yellow lines shows allowed requests, about 380/s at the peak. The right chart breaks down the same traffic by decision source.

## Algorithms

| Algorithm | Storage | Burst | Accuracy | Best for |
|---|---|---|---|---|
| `fixed_window` | counter + TTL | boundary spike | approximate | high-throughput quotas |
| `token_bucket` | tokens + timestamp | yes (`burst`) | exact | APIs that allow short bursts |
| `gcra` | theoretical arrival time | yes (`burst`) | exact, smooth | fair pacing without bursty edges |
| `sliding_window_counter` | current + previous window | soft | approximate | cheap sliding estimate |
| `sliding_window_log` | sorted set of timestamps | none | exact | strict limits (login, OTP) |

Denied requests consume nothing. Keys are hash-tagged (`rl:{domain:rule:…}`) so every algorithm stays on one cluster slot.

## Quickstart

**Requirements:** Go 1.27+, Docker, [Task](https://taskfile.dev/).

```bash
task up-all
```

That starts a 6-node Redis Cluster, two service replicas, Envoy + a sample app, and the observability stack.

| What | URL / command |
|---|---|
| Envoy (rate-limited app) | http://localhost:10000 |
| Grafana (anonymous Admin) | http://localhost:3000/d/ratelimiter |
| Prometheus | http://localhost:9090 |
| Direct Check API | http://localhost:8080 |
| Hit a limit through Envoy | `for i in $(seq 7); do curl -s -o /dev/null -w "%{http_code} " -X POST localhost:10000/login; done` |
| One Connect check | `task check -- user_id=42` |
| Load tests | `task loadtest` or `task loadtest -- hot-key` |
| Tear down | `task down` |

Expected Envoy result for `/login` (5/min): `200 200 200 200 200 429 429`.

### Local development (no full stack)

```bash
task up          # single Redis on :6379
task run         # service on :8080
task check -- user_id=42
task test        # race detector; needs Docker for Redis tests
```

Telemetry is off unless `OTEL_EXPORTER_OTLP_ENDPOINT` is set (`task run-otel` after `task up-observability`).

## Configuration

Rules live in [`config/rules.yaml`](config/rules.yaml) and reload on change:

```yaml
domain: api
rules:
  - name: per-user
    descriptors: { user_id: "*" }
    algorithm: gcra
    rate: 100
    period: 1m
    burst: 20
    # on_failure: local | open | closed   # default: local
```

Matching: a rule applies when every descriptor key is present; `*` is a wildcard. More exact values win, then more keys. `on_failure` chooses the behaviour when Redis is down: allow (`open`), deny (`closed`), or an in-process token bucket (`local`).

## APIs

**Connect** — Connect, gRPC, and JSON on one port:

```bash
curl -s -X POST localhost:8080/ratelimiter.v1.RateLimitService/Check \
  -H 'Content-Type: application/json' \
  -d '{"entries":{"user_id":"42"}}'
```

Responses include `X-RateLimit-*`, `Retry-After`, and the IETF draft `RateLimit` / `RateLimit-Policy` headers.

**Envoy RLS v3** — `envoy.service.ratelimit.v3.RateLimitService/ShouldRateLimit`. Compose wires descriptors from `x-user-id`, `remote_address`, and `/login`.

## Project layout

```
cmd/ratelimiter/     service binary (+ healthcheck for distroless)
pkg/limiter/         algorithms, rueidis client, embedded Redis Functions
internal/config/     YAML rules + hot reload
internal/resilience/ deny cache, circuit breaker, local fallback
internal/server/     Connect + Envoy handlers, metrics
internal/telemetry/  OTel setup (autoexport)
deploy/              compose, Envoy, Redis Cluster, Grafana, …
loadtest/            k6 scenarios: steady, burst, hot-key
proto/               Check RPC (buf)
```

## Stack

| Piece | Choice |
|---|---|
| Language | Go 1.27, `log/slog` JSON |
| Redis | 8.x Functions (`FCALL`), rueidis, Cluster |
| API | Connect + Envoy RLS v3 |
| Resilience | gobreaker, deny cache, per-rule failure mode |
| Observability | OTel → Collector → Prometheus + Tempo → Grafana |
| Proxy | Envoy 1.40 |
| Load tests | k6 2.4 |
| Image | multi-stage → distroless static, non-root (~47 MB) |
| CI | lint, proto drift, race tests, multi-arch build, e2e |

## Useful tasks

| Task | Purpose |
|---|---|
| `task up-all` | Full Docker stack |
| `task loadtest` | k6 steady + burst + hot-key |
| `task ci` | Local CI checks (lint, tidy, proto, tests, image) |
| `task generate` | `buf lint` + `buf generate` |
| `task up-cluster` / `task run-cluster` | Host process against the single-container cluster on `7100–7105` |
