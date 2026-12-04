# HeliosProxy feature matrix

Which Cargo feature flags must be enabled for each skill's recipes and
daemon subsystems to work.

## Default build (`cargo install heliosdb-proxy --locked`)

Default enables `pool-modes`. Transaction Replay (`tr_enabled`), the
Switchover Hold Gate (`/api/switchover`), `INSERT` Batching (`[batch]`),
Time-Travel Replay (`/api/replay`), Shadow Execution (`/api/shadow`),
`EXPLAIN (HELIOS)` (`/api/route/explain`), SCRAM-SHA-256 proxy auth
(`[auth] mode = "scram"`), HTTP SQL Gateway (`[http_gateway]`), MCP
Agent Gateway (`[mcp]`, including `explain_route`, agent memory, and
branch sandbox tools), `heliosdb-proxy check`, and Prometheus metrics
(`/metrics/prometheus`) all ship in the default build:

| Skill | Why |
|---|---|
| `heliosproxy-overview` | Navigation and capability index |
| `heliosproxy-install` | Installation and build flags |
| `heliosproxy-start` | Daemon lifecycle |
| `heliosproxy-config` | `proxy.toml` authoring + `heliosdb-proxy check` |
| `heliosproxy-shutdown` | Graceful SIGTERM / SIGUSR2 drain |
| `heliosproxy-connect` | PG wire, `EXPLAIN (HELIOS)`, `/api/sql`, `/api/route/explain` |
| `heliosproxy-topology` | `/topology`, `/nodes`, `/config`, `/api/schema_routing` |
| `heliosproxy-health` | `/health*`, `/metrics`, `/metrics/prometheus`, `/api/stats`, `/capabilities` |
| `heliosproxy-chaos` | `/api/chaos` fault injection |
| `heliosproxy-switchover` | `[switchover]` hold gate + `/api/switchover` |
| `heliosproxy-time-travel` | `/api/replay` journal replay |
| `heliosproxy-shadow-execute` | `/api/shadow` dual execution |
| `heliosproxy-demo-up` / `heliosproxy-demo-down` | Docker Compose demo suite |
| `heliosproxy-release` | Tag-driven release workflow |

## Optional Cargo feature flags

| Feature flag | Unlocks daemon subsystems & skills |
|---|---|
| `pool-modes` (default) | Session / Transaction / Statement pooling, `/pools`, GUC/RLS multiplexing |
| `postgres-topology` | `[topology] provider = "postgres" \| "patroni"` and `[auto_promote]` (`heliosproxy-switchover`) |
| `query-cache` | `[cache]` L1/L2/L3, catalog dependency resolution, single-flight, extended-protocol L1, `[mcp] tool_cache_enabled`, `/api/cache/heatmap`, `/api/mcp/cache` |
| `routing-hints` | `[routing_hints]` (`/*helios:route=primary\|standby\|vector,...*/`) |
| `lag-routing` | `[lag_routing]` replica lag ceiling + causal LSN read-your-writes |
| `rate-limiting` | `[rate_limit]` (`key_by`, `[rate_limit.costs]`, `on_limit`, `[rate_limit.priority]`) and `GET /api/rate_limit` |
| `circuit-breaker` | `[circuit_breaker]` (sliding window, `adaptive_*`, `trip_on_sqlstates`) and `GET/POST /api/circuit` |
| `query-analytics` | `[analytics]` (`/api/analytics`, `/slow`, `/patterns`, `/intents`) |
| `multi-tenancy` | `[multi_tenancy]` row/schema/database/branch isolation, per-tenant pools & budgets |
| `auth-proxy` | `[auth] mode = "jwt" \| "oauth" \| "api_key" \| "cert"`, `[[auth.role_map]]`, `tenant_binding`, gateway `use_proxy_auth` |
| `ldap-auth` | `[auth] mode = "ldap"` (search-then-bind; implies `auth-proxy`) |
| `query-rewriting` | `[query_rewrite]` SQL regex rules |
| `wasm-plugins` | `heliosproxy-plugin-{pack,load,kv,catalog}` (`[plugins]`, `/plugins*`, `/admin/kv/*`) |
| `graphql-gateway` | `[graphql_gateway]` catalog introspection, `$variables`, mutations, shared cache |
| `schema-routing` | `[schema_routing]` background catalog discovery, node `tags`, `route=vector`, `/api/schema_routing*` |
| `anomaly-detection` | `heliosproxy-anomaly` (`[anomaly]`, `GET /anomalies`) |
| `edge-proxy` | `heliosproxy-edge` (`[edge]`, `/api/edge*`) |

Note: `ha-tr` and `observability` are retained as compatibility no-ops
for downstream Cargo manifests (Transaction Replay and `/metrics/prometheus`
are always compiled in). `distribcache` (`[cache] peer_mesh_enabled = true`)
and `heliosdb-topology` (`[topology] provider = "heliosdb"`) are wired into
the daemon alongside the core `[sharding]` and `[fleet]` subsystems.

## All daemon features at once

```bash
cargo install heliosdb-proxy --locked --features all-features,postgres-topology
```

`all-features` enables: `pool-modes`, `ha-tr`, `query-cache`,
`routing-hints`, `lag-routing`, `rate-limiting`, `circuit-breaker`,
`query-analytics`, `multi-tenancy`, `auth-proxy`, `ldap-auth`,
`query-rewriting`, `wasm-plugins`, `graphql-gateway`, `schema-routing`,
`distribcache`, `anomaly-detection`, `edge-proxy`. Add
`postgres-topology` for PostgreSQL / Patroni primary tracking and
`[auto_promote]` (the release binaries and container images include both).

## How to check at runtime or offline

```bash
# Live capability manifest (compiled / enabled / wired per subsystem)
curl -s http://127.0.0.1:9090/capabilities | jq .

# Daemon version
curl -s http://127.0.0.1:9090/version | jq .
# {"version": "3.2.0", "build_time": "3.2.0"}

# Offline pre-flight check before starting or sending SIGHUP
heliosdb-proxy check -c proxy.toml --strict
```

A 503 from a feature-gated endpoint (`/anomalies`, `/api/edge*`,
`/plugins`, `/api/rate_limit`, `/api/circuit`, `/api/analytics`,
`/api/schema_routing`) means the feature is either not compiled in or
disabled in `proxy.toml` — inspect `GET /capabilities`.

## IaC skills

`heliosproxy-iac` covers the Kubernetes operator, Terraform provider,
and Pulumi provider (available on request) plus standard Kubernetes
deployments. Ensure the deployed container image includes every Cargo
feature enabled in `proxy.toml`.
