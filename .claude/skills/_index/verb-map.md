# HeliosProxy verb map

Every administrative operation, sorted by what an operator actually
types or thinks. Each row points to the skill that owns the recipe.

If your verb isn't here, start with [`heliosproxy-overview`](../heliosproxy-overview/SKILL.md).

## Lifecycle & Configuration

| Verb / phrase | Skill |
|---|---|
| install, build, `cargo install`, system requirements | `heliosproxy-install` |
| start, run, daemon, `--config`, systemd, foreground | `heliosproxy-start` |
| configure, `proxy.toml`, `[auth]`, `[cache]`, `[rate_limit]`, `[circuit_breaker]`, `[analytics]`, `[schema_routing]`, `[graphql_gateway]`, `[mcp]`, `[runtime]`, `[observability]`, `[oads]` | `heliosproxy-config` |
| validate config offline, pre-flight, `heliosdb-proxy check` | `heliosproxy-config` |
| reload config live (`SIGHUP`) | `heliosproxy-config` |
| `thread_per_core`, worker threads, CPU pinning, `--runtime-mode` | `heliosproxy-start` |
| stop, shutdown, drain, SIGTERM, SIGUSR2 handoff | `heliosproxy-shutdown` |

## Connectivity, Routing & Inspection

| Verb / phrase | Skill |
|---|---|
| `psql` round-trip, `SELECT 1` | `heliosproxy-connect` |
| RLS pooling, `SET app.tenant_id`, `SET ROLE`, `multiplex_session_settings`, `guc_digest` | `heliosproxy-rls-pooling` |
| shard Postgres/Nano, `16384` slots, `SHARD REFERENCE`, `EXPLAIN SHARD`, `two_phase_commit_mode`, `heliosdb-proxy shard` | `heliosproxy-sharding` |
| MCP gateway, `[mcp]`, `[[agent_contracts]]`, `branch_create`, `memory_put`, HTTP `/sql` | `heliosproxy-mcp` |
| route hint, `/*helios:route=primary*/`, `route=vector`, causal LSN (`X-Helios-Commit-LSN`) | `heliosproxy-connect` |
| explain route, `EXPLAIN (HELIOS)`, `/api/route/explain`, `explain_route` | `heliosproxy-connect` |
| topology, current primary, `/topology`, `/nodes`, `/config`, `/api/schema_routing` | `heliosproxy-topology` |
| enable / disable a node | `heliosproxy-topology` |
| health, `/health`, `/health/ready`, `/health/live`, `/version`, `/capabilities` | `heliosproxy-health` |
| metrics, Prometheus, `/metrics`, `/metrics/prometheus`, `/api/stats`, `/sessions`, `/pools` | `heliosproxy-health` |
| rate limit, circuit breaker, slow queries, N+1 patterns, query intents | `heliosproxy-health` |
| tracing, OpenTelemetry, OTLP, `traceparent`, `otlp_endpoint` | `heliosproxy-health` |

## Failure handling & Switchover

| Verb / phrase | Skill |
|---|---|
| chaos, force unhealthy, fault injection, `/api/chaos` | `heliosproxy-chaos` |
| restore, reset chaos | `heliosproxy-chaos` |
| switchover, hold gate, `/api/switchover`, failover, `[auto_promote]` | `heliosproxy-switchover` |
| read failover log, observe failover, `/api/promotion` | `heliosproxy-switchover` |

## Time-travel & shadow

| Verb / phrase | Skill |
|---|---|
| replay journal, `/api/replay`, time-travel | `heliosproxy-time-travel` |
| replay window onto staging | `heliosproxy-time-travel` |
| shadow, dual-execute, `/api/shadow`, diff results | `heliosproxy-shadow-execute` |
| validate PG upgrade with shadow | `heliosproxy-shadow-execute` |

## Anomaly detection

| Verb / phrase | Skill |
|---|---|
| anomalies, `/anomalies`, SQL injection detection | `heliosproxy-anomaly` |
| auth burst, rate spike, novel query | `heliosproxy-anomaly` |

## Plugins (WASM)

| Verb / phrase | Skill |
|---|---|
| keygen, pack, sign, inspect, verify (`helios-plugin` CLI) | `heliosproxy-plugin-pack` |
| load plugin, drop into `plugins/`, hot-reload, `/plugins/reload` | `heliosproxy-plugin-load` |
| trust root, Ed25519 keys, signature verify | `heliosproxy-plugin-pack` |
| KV, `/admin/kv/<plugin>/<key>`, configure plugin runtime | `heliosproxy-plugin-kv` |
| which plugin does X, plugin catalog | `heliosproxy-plugin-catalog` |
| cost-governor, ai-classifier, token-budget, llm-guardrail, pgvector-router, column-mask, audit-chain, residency-router | `heliosproxy-plugin-catalog` |

## Edge proxy

| Verb / phrase | Skill |
|---|---|
| edge, geo cache, register edge, subscribe SSE, invalidate, `/api/edge` | `heliosproxy-edge` |

## Demos & dev loop

| Verb / phrase | Skill |
|---|---|
| run a demo, bring up demo, `demo.sh up` | `heliosproxy-demo-up` |
| tear down demo, `demo.sh down`, port conflict, volume cleanup | `heliosproxy-demo-down` |

## Release & IaC

| Verb / phrase | Skill |
|---|---|
| release, cut version, `cargo publish`, tag-driven | `heliosproxy-release` |
| Kubernetes, operator, CRD, `HeliosProxy` resource | `heliosproxy-iac` |
| Terraform, Pulumi | `heliosproxy-iac` |

## Direct REST endpoint → skill

| Endpoint | Skill |
|---|---|
| `GET /health`, `/healthz`, `/health/ready`, `/readyz`, `/health/live`, `/livez` | `heliosproxy-health` |
| `GET /version`, `/capabilities`, `/sessions`, `/pools`, `/api/stats` | `heliosproxy-health` |
| `GET /runtime`, `/api/runtime` | `heliosproxy-health` |
| `GET /metrics`, `/metrics/prometheus` (`?format=json`) | `heliosproxy-health` |
| `GET /api/rate_limit`, `GET/POST /api/circuit`, `GET /api/analytics` (+`/slow`, `/patterns`, `/intents`) | `heliosproxy-health` |
| `GET /api/cache/heatmap`, `GET /api/mcp/cache`, `POST /api/mcp/cache/clear` | `heliosproxy-health` |
| `GET /topology`, `/nodes`, `/nodes/{addr}`, `/config` | `heliosproxy-topology` |
| `POST /nodes/{addr}/{enable,disable}` | `heliosproxy-topology` |
| `GET /api/schema_routing` (+`/tables`, `POST /analyze`, `POST /refresh`) | `heliosproxy-topology` |
| `GET /api/sharding/{status,skew,advisor}`, `POST /api/sharding/{map,what_if}` | `heliosproxy-sharding` |
| `GET /api/fleet/status`, `POST /api/fleet/{promote_claim,invalidate,session_handoff}`, `POST /api/admin/{drain,undrain,reload}` | `heliosproxy-switchover` |
| `POST /api/upgrade/start`, `GET /api/upgrade`, `/api/upgrade/{id}`, `POST /api/upgrade/{id}/{tick,cancel}` | `heliosproxy-switchover` |
| `GET /api/chaos`, `POST /api/chaos` | `heliosproxy-chaos` |
| `GET /api/switchover`, `POST /api/switchover`, `GET /api/promotion` | `heliosproxy-switchover` |
| `POST /api/replay` | `heliosproxy-time-travel` |
| `POST /api/shadow` | `heliosproxy-shadow-execute` |
| `GET /anomalies` | `heliosproxy-anomaly` |
| `GET /plugins`, `/plugins/files`, `POST /plugins/reload` | `heliosproxy-plugin-load` |
| `PUT/GET/DELETE /admin/kv/<plugin>/<key>` | `heliosproxy-plugin-kv` |
| `GET /api/edge`, `/api/edge/subscribe`, `POST /api/edge/{register,invalidate}` | `heliosproxy-edge` |
| `POST /api/sql`, `POST /api/route/explain` | `heliosproxy-connect` |
