# HeliosProxy Feature Flags

HeliosProxy uses Cargo feature flags to control which modules are compiled into the binary. This allows operators to build a proxy tailored to their exact requirements, from a lightweight connection pooler to a full-featured intelligent proxy.

The authoritative list is the `[features]` table in `Cargo.toml`. This document tracks it flag-for-flag.

---

## Feature Flag Reference

### Default Features

| Feature | Default | Description |
|---------|---------|-------------|
| `pool-modes` | **Yes** | Session, Transaction, and Statement connection pooling. |

`pool-modes` is the only default feature (`default = ["pool-modes"]`). To build without it, pass `--no-default-features`.

### Core Proxy Features

All of the following are **off by default**. Enable them individually or via the `all-features` bundle.

| Feature | Pulls extra deps | Description |
|---------|------------------|-------------|
| `pool-modes` | None | Connection pooling modes (Session/Transaction/Statement). Enabled by default. |
| `ha-tr` | None | **Deprecated no-op.** Transaction Replay (in-session recovery, journal, `/api/replay`, `/api/shadow`) ships in the default build and is toggled by `tr_enabled` in `proxy.toml`. The feature name is kept so downstream mappings keep resolving. |
| `query-cache` | `lru`, `zstd`, `lz4_flex` | L1 hot / L2 warm / L3 semantic query result caching. Implies `pool-modes`. `zstd` and `lz4_flex` back the opt-in L2 payload compression (`[cache] l2_compression`). |
| `routing-hints` | None | SQL comment-based query routing hints. |
| `lag-routing` | None | Replica lag-aware routing with read-your-writes consistency. |
| `rate-limiting` | None | Token bucket, opt-in sliding window, and per-bucket concurrency limiting. |
| `circuit-breaker` | None | Circuit breaker per backend node, with half-open recovery probes. |
| `query-analytics` | None | Query fingerprinting and statistics (`/analytics`, `/api/analytics`), redacted slow-query log (`/api/analytics/slow`), N+1/burst detection (`/api/analytics/patterns`), and intent classification (`/api/analytics/intents`). |
| `multi-tenancy` | None | Tenant identification, row/schema/database/branch isolation (`[[multi_tenancy.tenant_settings]]`), per-tenant backend pools, and per-tenant client, active-query, replay, and journal budgets. |
| `auth-proxy` | None | Client identity termination (`[auth] mode = "jwt" \| "oauth" \| "api_key" \| "cert"` mTLS), `[[auth.role_map]]`, `tenant_binding = "from_claim"`, and unified gateway auth (`use_proxy_auth = true`). (`"passthrough"` and `"scram"` ship in core.) |
| `ldap-auth` | `ldap3` | LDAP search + bind auth (`[auth] mode = "ldap"`). Implies `auth-proxy`. Off by default even within `auth-proxy` because it pulls the `ldap3` client and its rustls stack. |
| `query-rewriting` | None | Rule-based SQL query transformation. |
| `wasm-plugins` | `wasmtime` | Sandboxed WASM plugin runtime with hot-reload and Ed25519 signature verification. |
| `graphql-gateway` | None | GraphQL-to-SQL gateway with live PostgreSQL catalog introspection (`introspect`, `__schema`), `$variables`, fragments, opt-in mutations (`read_only = false`), and shared query cache. |
| `schema-routing` | None | Schema, OLAP (`olap_min_rows`), `pgvector` operator (`<->`, `<#>`, `<=>`, `<+>`), and regex rule routing backed by catalog discovery and `/api/schema_routing*`. |
| `distribcache` | `zstd`, `lz4_flex` | Opt-in peer L2 cache synchronization and invalidation mesh (`[cache] peer_mesh_enabled = true`, `peer_mesh_listen`, `peer_mesh_peers`). |
| `anomaly-detection` | None | In-process anomaly heuristics: rate spikes, credential stuffing, SQL-injection patterns, novel query shapes. |
| `edge-proxy` | `lru` | Edge / geo proxy mode: cache-first handling, last-write-wins TTL coherence, pull-on-miss + invalidation push. Implies `pool-modes`. |
| `oads` | None | Opt-in hooks for the Open Agent-Data Standards (`OADS v0.1`): HTTP custom routes and built-in engines (`SpecTX`, `TrustTags`, `GhostBranch`, `SemCacheWire`, `ContractSQL`, `DataLease`, `CausalTrace`, `BudgetSQL`, `ShadowCut`, plus catalog/conformance helpers) across wire, HTTP, MCP, and HA. Off by default, and off in a build that has it until `[oads] enabled = true`. The keys `emit_headers`, `strict_headers` and `enabled_standards` are accepted but have no effect yet; changing one logs a warning. |

### Topology Providers

| Feature | Default | Description |
|---------|---------|-------------|
| `postgres-topology` | No | PostgreSQL primary discovery via `pg_is_in_recovery()` polling. Used throughout `src/primary_tracker.rs`. |
| `heliosdb-topology` | No *(in `all-features`)* | Native HeliosDB HTTP endpoint topology polling (`[topology] provider = "heliosdb"`, `/ready` with `/health` fallback) plus workspace `TopologyManager` push bridge. |

Topology providers are independent of each other. Choose one based on your backend. If neither is enabled, the daemon uses static topology: the configured `role = "primary"` node that passes its health check (or `auto_promote` / `role = "multi_writer"` when configured). The prebuilt release binaries and the container images are built with `all-features,postgres-topology,oads,observability` (since `3.5.0`), so they include the `postgres`, `patroni`, and `heliosdb` topology providers.

### Always-Compiled Core Subsystems

Several major subsystems ship unconditionally in the core binary. They are switched on in `proxy.toml`, not by Cargo flags:

- **Pooling & Verified Transaction Replay (`tr_mode`):** always compiled (`ha-tr` is a deprecated no-op).
- **SCRAM-SHA-256 client auth (`[auth] mode = "scram"`) & `[[hba]]` rules:** always compiled (`src/auth_scram.rs`).
- **1-Hop Sharding (`[sharding]`, `heliosdb-proxy shard`):** `hdb_slot_v1`, `pg_hash`, list, range, schema, tenant routing, `-M prepared` fan-out, and per-shard standby offload.
- **Multi-Proxy Fleet & Switchover (`[fleet]`, `[switchover]`, `heliosdb-proxy cluster`):** HMAC-SHA256 peer coordination, an optional majority vote before `[auto_promote]` promotes a standby, and switchover hold gates. The vote does not yet remember for whom a proxy has voted, so two proxies can both win in one outage: keep an external HA manager for fencing.
- **HTTP SQL (`/sql`) & Governed MCP (`[http_gateway]`, `[mcp]`, `[branch]`):** `@neondatabase/serverless`-compatible `POST /sql`, 13-tool MCP server, and PG/Nano branch sandboxes (`[mcp] tool_cache_enabled` uses `query-cache`).
- **Upgrade Orchestrator (`/api/upgrade*`):** admin-driven 6-step logical/standby cutover controller (`src/upgrade_orchestrator/`; polls `pg_subscription.subenabled` and validates table row-count samples while the operator drives traffic — not a single-click turnkey upgrader).
- **Runtime with one worker thread per CPU (`[runtime] mode = "thread_per_core"`, default since `3.6.0`):** enabled by default with `pin_cores = false` and `driver = "auto"` (`pin_cores = true` is recommended on dedicated Linux PostgreSQL hosts; `mode = "work_stealing"` remains available as an opt-out). Read at startup only. `GET /runtime` shows the workers, their CPUs and their connections. See [Runtime](configuration.md#runtime-runtime).
- **Cursors and temporary tables across a failover (`[tr] restore_cursors`, `restore_temp_tables`):** both off by default. For a `WITH HOLD` cursor, transaction replay runs the cursor's query again and skips the rows already fetched, so the query needs a stable result order. A temporary table is created again only if it never received rows.
- **Session list for fleet peers (`[fleet] session_migrate_enabled`, experimental):** off by default. When a proxy is drained with `SIGUSR2`, it sends the identity of each session (user, database and node) to its `[fleet] peers`, which keep it for `session_migrate_token_ttl_secs`. Nothing is restored to a client that reconnects: no settings, no prepared statements, no transaction.
- **Library modules the daemon does not use:** `failover_controller` and the `CursorRestore` type of `cursor_restore`, for embedded use, and `pipeline`, which is `#[deprecated]` and will be removed in `4.0` (the extended-protocol `Flush`/`Sync` relay handles PG-wire pipelining).

`[ha]` is rejected at startup in favor of `[topology]` + opt-in `[auto_promote]`.

### Observability

| Feature | Default | Description |
|---------|---------|-------------|
| `observability` | No | Request tracing for the HTTP `/sql`, GraphQL and MCP gateways: one OpenTelemetry span per request, exported as OTLP over HTTP with JSON, with W3C `traceparent`. PostgreSQL-wire statements are not traced. Adds no dependency. See [below](#observability----request-tracing-for-the-gateways). |

> **Note:** the Prometheus metrics do not depend on this feature, except those about the export
> itself. The Admin HTTP API always serves `GET /metrics` and `GET /metrics/prometheus`
> (`src/admin.rs`), including the latency histograms for failover and the replay queue and, with
> `[cache]` enabled, for cache single-flight waits.

### Bundle Features

| Feature | Description |
|---------|-------------|
| `all-features` | Every proxy feature module plus `heliosdb-topology`. Does **not** include `postgres-topology`, `oads`, or `observability` — add them explicitly for PostgreSQL/Patroni polling, OADS hooks, and OTLP tracing. |
| `msrv-features` | MSRV CI verification bundle (`Rust 1.86`). Same as `all-features` **minus `wasm-plugins` and `ldap-auth`** (both pull heavy optional deps -- `wasmtime` and `ldap3` -- that slow the MSRV compile). |

`all-features` expands to: `pool-modes`, `ha-tr`, `heliosdb-topology`, `query-cache`, `routing-hints`, `lag-routing`, `rate-limiting`, `circuit-breaker`, `query-analytics`, `multi-tenancy`, `auth-proxy`, `ldap-auth`, `query-rewriting`, `wasm-plugins`, `graphql-gateway`, `schema-routing`, `distribcache`, `anomaly-detection`, `edge-proxy`.

`msrv-features` expands to the same set **without** `wasm-plugins` and `ldap-auth`.

---

## Feature Details

### `pool-modes` -- Connection Pooling Modes

**Modules:** `src/pool/`

Enables three connection pooling modes that control when backend connections are returned to the pool.

| Mode | Return Trigger | Use Case |
|------|---------------|----------|
| Session | Client disconnect | Legacy applications, prepared statements, long sessions |
| Transaction | COMMIT / ROLLBACK | Web applications, microservices, APIs |
| Statement | Each individual statement | Read-heavy workloads, connection-constrained environments |

Includes prepared statement tracking, connection reset sequences, lease management, and pool hardening. Statement mode returns the connection after every statement, so no transaction block may stay open across statements: a lone `BEGIN` / `START TRANSACTION` is refused with `0A000`, and a request that leaves a block open ends its session (FATAL `0A000`), as in PgBouncer's statement mode. See `[pool_mode]` in [configuration.md](configuration.md#pool-mode-pool_mode).

### `ha-tr` -- deprecated no-op (Transaction Replay is in the default build)

**Modules (always compiled since the post-1.7.0 change):** `src/transaction_journal.rs`,
`src/failover_replay.rs`, `src/replay/`, `src/session_migrate.rs`, `src/cursor_restore.rs`,
`src/upgrade_orchestrator/`, `src/shadow_execute/`.

Transaction Replay is **on by default**; the `ha-tr` cargo feature gates nothing. The
runtime switch is `tr_enabled` in `proxy.toml` (`--tr=false` on the CLI). Setting it to
`false` stops write journaling, forces the effective `tr_mode` to `none`, and makes
`POST /api/replay` return `503`. `POST /api/shadow` stays available: it is an explicit
validation tool, not part of failover recovery.

In-session recovery is the same path the client always took: the proxy records the
statements, session state and response digests of an open transaction, and on a backend
fault re-homes the session to a new primary, restores its `SET` state and replays the
transaction under one `write_timeout_secs` deadline, verifying each replayed response
against what the client already saw. See [transaction-replay.md](transaction-replay.md).

The operator tooling built on the same journal:

1. A post-response journal of write SQL, bounded in memory. It survives a restart only with
   `[journal] dir`. When the queue to that directory is full, records are dropped, counted and
   logged.
2. The operator-driven `POST /api/replay` endpoint — replay a time window of that journal
   against a target backend, for failover validation, staging hydration or forensics.
3. `POST /api/shadow` — dual-execute a query against two backends and diff the results.
4. The `PrimaryTracker` and `SwitchoverBuffer` components, which the daemon itself uses, and
   `FailoverController`, which is there for embedded use only.

Protocol-level prepared statements are re-prepared on the replacement backend. A session
holding SQL `PREPARE`d statements, `WITH HOLD` cursors, temporary tables, `LISTEN`
registrations or session-level advisory locks is ended with `08006` at a failover instead
of continuing without them. `[tr] restore_cursors` and `[tr] restore_temp_tables` (off by
default) change that for simple cursors and for temporary tables that never received rows.
The `session_migrate` module is **not** on the recovery path.

Recovery is transparent where it can be. Where it cannot be — an unknown `COMMIT` outcome,
a response already partly delivered, a snapshot-pinned transaction — the client gets a
clear SQLSTATE (`08007`, `40001`, `08006`) instead of a silently wrong result.

### `query-cache` -- Query Caching

**Modules:** `src/cache/`

Three-tier query result cache:

- **L1 (Hot):** In-process hash map with LRU eviction. Microsecond access.
- **L2 (Warm):** Larger shared cache with normalized query fingerprinting. Sub-millisecond access.
- **L3 (Semantic):** opt-in, through `[cache] semantic_enabled` and a per-statement `/*helios:cache=semantic*/` hint. It accepts only single-table SELECTs of one small grammar (an allow-list; anything else uses L1/L2) and, by default (`semantic_match = "verbatim"`), serves only the same statement text, hint comments included, which is sound on every backend. With `semantic_match = "canonical"` (PostgreSQL semantics only; it turns itself off once a backend reports a HeliosDB `server_version`) it serves canonical-form matches (hint comments, keyword case, the table alias and which alias a qualifier uses do not matter; whether a column is qualified does, since `t.f` may call a function `f(t)`, and so does the case of every name, which HeliosDB-Lite does not fold and HeliosDB-Nano reports as written in output labels; any other comment makes a statement ineligible; literals, operators, the relation, ordering as written and limits must be identical), plus optional column substitution by name similarity when `semantic_similarity_threshold` is below its 1.0 default (only column names are embedded, in the background). Neither mode needs an embedding service at threshold 1.0. No tier caches a read naming a system catalog (`pg_*`, `information_schema`, or any Unicode-escaped `U&"…"` identifier) or one whose comment holds `AS OF` / `VERSIONS BETWEEN`; on HeliosDB-Nano, list its live `helios_*` / `heliosdb_*` system views in `exclude_tables`. See `docs/configuration.md`, "Semantic tier (L3)".

Supports TTL-based expiration (per table with `[[cache.tables]] ttl_secs`), commit-aware table-generation invalidation on writes, table exclusions that also bind `[edge]` (`exclude_tables`), and cache control via SQL-comment hints (`cache=skip`, `cache_ttl`, `cache=semantic`). Tier sizes are `[cache] l1_max_entries`, `l1_max_bytes` and `l2_max_bytes`; `l2_compression = "lz4" | "zstd"` (off by default) stores L2 payloads compressed. The feature pulls `zstd` and `lz4_flex` for that codec (they used to be unconditional dependencies; a build without `query-cache` and `distribcache` no longer compiles them).

### `routing-hints` -- Query Routing Hints

**Modules:** `src/routing/`

Enables SQL comment-based routing directives (`/*helios:key=value,...*/`, parsed by `src/routing/hint_parser.rs`):

```sql
SELECT /*helios:route=primary*/ balance FROM accounts WHERE id = 1;
SELECT /*helios:route=standby*/ * FROM analytics_data;
```

The hint parser extracts directives from SQL comments and overrides the default routing decision made by the load balancer. Requires `[routing_hints] enabled = true` in `proxy.toml`.

**Limit with prepared statements:** a hint in a prepared statement counts in the request that parses the statement. When the statement is bound again later without a new `Parse`, the proxy does not look at the hint, except for the first statement of a request while reads are offloaded to standbys. Where every execution must follow the hint, send the statement with the simple protocol or parse it each time.

### `lag-routing` -- Lag-Aware Routing

**Modules:** `src/lag/`

Monitors replication lag on all standby and replica nodes. Reads are routed only to nodes within the configured lag threshold.

Includes a read-your-writes (RYW) consistency module that tracks the last write LSN per session and ensures subsequent reads from that session go to a node that has replicated past that LSN.

### `rate-limiting` -- Rate Limiting

**Modules:** `src/rate_limit/`

What the daemon enforces under `[rate_limit] enabled = true`, per bucket (`key_by` =
`user`, `client_ip`, `database`, `tenant`, or `global`):

- **Token bucket:** `default_qps` sustained with a `default_burst` depth, plus per-bucket
  `[[rate_limit.overrides]]`.
- **Sliding window (opt-in):** at most `window_max_requests` requests within any
  `window_secs`.
- **Concurrency cap:** at most `max_concurrent` requests in flight (`53400` above it; `COMMIT`/`ROLLBACK` always pass).
- **SQL cost estimation & session priorities (`3.2.0+`):** single-pass cost weights under `[rate_limit.costs]`, `[rate_limit.priority]` weights (including `priority_by_user` and `SET helios.priority`), `on_limit = "reject" | "queue" | "throttle"`, `GET /api/rate_limit`, and `SIGHUP` live reload.

### `circuit-breaker` -- Circuit Breaker

**Modules:** `src/circuit_breaker/`

Per-node circuit breaker with three states and admin control (`GET/POST /api/circuit`):

| State | Behavior |
|-------|----------|
| Closed | Normal operation. Backend faults are counted in `failure_window_secs` (default `30` s). |
| Open | Entered after `failure_threshold` faults (or configured `trip_on_sqlstates`, or adaptive `mean + adaptive_sigma * stddev` when `adaptive_enabled = true`). Requests to the node fast-fail (`08006`, HTTP 503 on gateways) and reads prefer other nodes. |
| Half-Open | After `open_secs`, probe requests are admitted (up to `half_open_max_probes`). `success_threshold` successes close the circuit; a failed probe opens it again. |

Each backend node has an independent breaker with optional `[[circuit_breaker.nodes]]` per-node thresholds and manual `open` / `close` / `reset` Admin API actions.

### `query-analytics` -- Query Analytics

**Modules:** `src/analytics/`

Real-time query analysis wired into the daemon and Admin API (`GET /analytics`, `/api/analytics`, `/api/analytics/slow`, `/api/analytics/patterns`, `/api/analytics/intents`):

- **Fingerprinting & stats:** Normalizes queries cleanly, tracks calls, min/avg/p99 latency, rows, and errors (`?order_by=calls|total_time|avg_time|errors|p99|rows`).
- **Slow-query ring buffer:** `[analytics.slow_query]` captures slow statements (redacted by default unless `expose_query_text = true`) at `/api/analytics/slow`.
- **Pattern & intent detection:** `[analytics.patterns]` surfaces N+1 query loops, traffic bursts, and read/write/DDL intent distributions at `/api/analytics/patterns` and `/api/analytics/intents`.

### `multi-tenancy` -- Multi-Tenancy

**Modules:** `src/multi_tenancy/`

Three-axis tenant-aware proxy operation:

- **Identification:** Reads the tenant from startup parameters (`identify_by`: `database`, `user`, `application_name`, or custom key) or from verified `[auth]` claims (`tenant_binding = "from_claim"`); `<db>@<branch>` resolves to `<db>`.
- **Isolation (`[[multi_tenancy.tenant_settings]]`):** Supports proxy-injected row filters on `tenant_tables`, dedicated per-tenant `schema` / `database` / `branch` routing (`isolation`), and optional dedicated per-tenant backend pool caps (`pool_max_connections`, `pool_max_idle`).
- **Budgets:** Per-tenant client caps, active-query caps (PG wire and HTTP/GraphQL/MCP gateways), replay-byte and recovery-journal budgets; `SIGHUP` resizes numeric limits cleanly.

*(For cryptographic/engine-level multi-tenant security boundaries, pair proxy isolation with PostgreSQL Row-Level Security policies via `[pool_mode] multiplex_session_settings = true` or per-tenant databases/branches.)*

### `auth-proxy` -- Authentication Proxy

**Modules:** `src/auth/`

Client-facing identity termination in the daemon under `[auth]`:

- **Core auth (always compiled):** `mode = "passthrough"` (backend checks credentials) and `mode = "scram"` (against `auth_file`), plus `[[hba]]` rules.
- **Zero-trust identity modes (`auth-proxy` feature):** `mode = "jwt"` (JWKS RS256/ES256/HS256), `"oauth"` (RFC 7662 introspection), `"api_key"`, and `"cert"` (client TLS mTLS CN/SAN via pure-Rust `x509_leaf`), with ordered `[[auth.role_map]]`, `tenant_claim` / `tenant_binding = "off" | "verify" | "from_claim"`, SHA-256 positive credential caching, outbound TLS (`[tls] backend_tls_mode`), and unified gateway auth (`use_proxy_auth = true`).
- Directory-backed `mode = "ldap"` is gated by `ldap-auth` below.

### `ldap-auth` -- LDAP Authentication

**Implies:** `auth-proxy` · **Pulls:** `ldap3`

Search + bind directory authentication wired in the daemon under `[auth] mode = "ldap"` with `[auth.ldap]`. Kept as a distinct feature flag because it pulls `ldap3` and its TLS stack; excluded from `msrv-features`.

### `query-rewriting` -- Query Rewriting

**Modules:** `src/rewriter/`

Rule-based SQL transformation engine. Rules are evaluated in order and can:

- Add schema prefixes to unqualified table names.
- Replace deprecated syntax with modern equivalents.
- Inject query hints for routing or caching.
- Redirect queries to different tables or schemas.

### `wasm-plugins` -- WASM Plugin System

**Modules:** `src/plugins/` · **Pulls:** `wasmtime`

Sandboxed WebAssembly plugin runtime:

- **Hooks the proxy calls:** `pre_query` (block, rewrite or answer from a plugin cache),
  `rewrite` (change the statement, after `pre_query`), `route` (node, branch or block) and
  `post_query`, on simple queries and on every `Parse` (and later `Bind`) of the extended
  protocol, and `authenticate` at login. A plugin declaring any other hook, or missing a
  declared export, is refused at load.
- **PostgreSQL-wire sessions only:** requests to the HTTP `/sql`, GraphQL and MCP gateways
  reach the plugins only when the gateway's `backend_host` and `backend_port` are the
  proxy's own `listen_address`. Otherwise startup logs a warning.
- **Distribution:** bare `.wasm` modules (with `.sig`, `.yaml` / `.json` sidecars) or
  signed `.tar.gz` artefacts built with the `helios-plugin` CLI (`keygen`, `pack`,
  `sign`, `inspect`, `verify`, `install`, `list`, `new`); `[plugins] trust_root` and
  `require_signed_manifest` decide what loads.
- **Hot reload:** the plugin directory is reconciled at startup, on SIGHUP, on
  `POST /plugins/reload` and, with `hot_reload = true`, every `hot_reload_interval_ms`;
  a new version replaces the running one only once it has loaded.
- **Sandbox:** each call runs in an isolated store with `memory_limit_mb`, `timeout_ms`
  and optional fuel metering.
- **Host functions:** per-plugin KV (`kv_get` / `kv_set` / `kv_delete`) and
  `sha256_hex`.

The proxy and Wasmtime runtime build for the host target (for example,
`x86_64-unknown-linux-gnu`). Installing `wasm32-unknown-unknown` is unnecessary
when building or running the proxy, including `--features all-features`. That
Rust target is needed only when compiling Rust plugin source into a `.wasm`
artifact; loading a prebuilt plugin does not require it.

To verify actual native-host execution without a Rust WASM toolchain or external
plugin artifacts, run:

```bash
cargo test --features wasm-plugins plugins::runtime::tests::
```

These tests compile inline WAT fixtures and execute hooks through Wasmtime,
including response payloads, host KV imports and execution timeouts. The separate
`wasm_plugin_e2e` integration suite loads Rust-built artifacts from the sibling
plugin workspace and skips those cases when artifacts are absent. A diagnostic
string found by `strings` is not evidence of which runtime path was executed.

Excluded from `msrv-features` because `wasmtime` significantly slows the MSRV compile.

### `graphql-gateway` -- GraphQL Gateway

**Modules:** `src/graphql/` (`src/graphql_gateway.rs`)

GraphQL endpoint (separate HTTP listener, e.g. `:9091`) converting GraphQL queries and mutations into SQL over exposed tables and live PostgreSQL catalog introspection (`[graphql_gateway] introspect = true`, supporting `__schema` / `__type`, PK/FK relations, `$variables`, fragments, aliases, opt-in parameterized `INSERT`/`UPDATE`/`DELETE` mutations with `read_only = false`, and shared `[cache]` result caching when `cache_enabled = true`).

### `schema-routing` -- Schema-Aware Routing

**Modules:** `src/schema_routing/`

Catalog-aware workload routing wired into the daemon:

- Background PostgreSQL catalog discovery (`[schema_routing] discover = true`, `olap_min_rows`) plus `[[schema_routing.tables]]`, `[[schema_routing.rules]]`, and `[[nodes]] tags = ["analytics", "vector"]`.
- Routes analytical reads to `[schema_routing] analytics_node` and `pgvector` distance queries (`<->`, `<#>`, `<=>`, `<+>`, `/*helios:route=vector*/`) to vector-capable nodes (`route_vector = true`), inspected via `/api/schema_routing*`.

### `distribcache` -- Distributed Peer Cache Mesh

**Modules:** `src/distribcache/` (`[cache] peer_mesh_*`)

Opt-in TCP peer cache synchronization and invalidation mesh wired directly into the daemon's `[query-cache]` pipeline (`src/capabilities.rs`): set `[cache] peer_mesh_enabled = true`, `peer_mesh_listen`, `peer_mesh_peers`, and `peer_mesh_replication_factor` to replicate and invalidate L2 entries across a proxy fleet alongside `/api/cache*`. (Programmatic Rust callers can also access `src/distribcache/` directly as a library API; for cross-region SSE cache-first mode over WAN links, pair with `[edge]` / `edge-proxy`.)

### `anomaly-detection` -- Anomaly Detection

**Modules:** `src/anomaly/`

Configure the detector through `[anomaly]` in `proxy.toml`: rate and authentication
windows, alert thresholds, event-buffer size, novel-query reporting, and the
fingerprint cap. An absent section uses the documented defaults.

In-process, sliding-window heuristics with no external data store:

- **Rate spikes:** z-score-based traffic-spike detection.
- **Credential stuffing:** auth-burst / failed-login clustering.
- **SQL injection:** pattern heuristics over incoming SQL.
- **Novel query shapes:** flags query fingerprints not seen before.

Results are surfaced at the Admin API `/anomalies` endpoint. The `stacked_queries`
heuristic exempts complete ordinary DML batches enclosed by `BEGIN` (or
`START TRANSACTION`) and `COMMIT`/`ROLLBACK`. Other injection patterns still run;
DDL/COPY batches, dollar-quoted strings, and ambiguous or incomplete transaction
boundaries retain the stacked-query heuristic. This detector reports suspicious patterns, not a SQL
security guarantee.

### `edge-proxy` -- Edge / Geo Proxy

**Pulls:** `lru`

Cache-first edge/geo mode: home-authoritative clock, last-write-wins TTL coherence, pull-on-miss with server-pushed (SSE) invalidation over a PG-wire data plane. Edges register with, subscribe to, and receive invalidation from the home proxy via the Admin API `/api/edge` routes (`/register`, `/subscribe`, `/invalidate`) and the `[edge]` `proxy.toml` section.

### `observability` -- Request Tracing for the Gateways

**Modules:** `src/observability/`

Exports one span for each request to the HTTP `/sql`, GraphQL and MCP gateways, as OTLP over HTTP with JSON:

```toml
[observability]
enabled = true
otlp_endpoint = "http://127.0.0.1:4318/v1/traces"
```

- **Endpoint:** the full URL of the collector, including `/v1/traces`. Without it nothing is exported, and startup logs a warning.
- **Scope:** gateway requests only. Statements that arrive over the PostgreSQL protocol are not traced, and no trace context is passed on to a backend.
- **Trace context:** a W3C `traceparent` header on the request, or on `/sql` a `traceparent` in an SQL comment, makes the span a child of the caller's span, and the response carries a `traceparent` with the ids of the new span. `propagate_traceparent = false` switches both off.
- **Sampling:** `sample_ratio` (default `1.0`) applies to requests without a trace context. For the others, the caller's sampled flag decides.
- **Restart:** a change to the section takes effect after a restart, not on `SIGHUP`.

[configuration.md](configuration.md) lists every key.

---

## Recommended Combinations

### Lightweight Connection Pooler

Minimal overhead. Suitable for replacing PgBouncer.

```bash
cargo build --release --features "pool-modes"
```

Included: connection pooling (Session/Transaction/Statement), load balancing, health checking, basic failover.

### High-Availability Proxy

Connection pooling with full failover protection and topology discovery.

```bash
cargo build --release --features "pool-modes,ha-tr,postgres-topology"
```

Included: all of the above plus the Transaction Replay journal and operator replay tooling, and automatic primary discovery via PostgreSQL polling. (In-session replay itself is core.)

### Intelligent Query Proxy

Adds query-level intelligence to the HA proxy.

```bash
cargo build --release --features "pool-modes,ha-tr,postgres-topology,query-cache,routing-hints,lag-routing,query-analytics"
```

Included: all of the above plus query caching, routing hints, lag-aware routing, and query analytics.

### Enterprise Proxy

Full security and multi-tenancy stack.

```bash
cargo build --release --features "pool-modes,ha-tr,postgres-topology,query-cache,routing-hints,lag-routing,query-analytics,rate-limiting,circuit-breaker,multi-tenancy,auth-proxy,ldap-auth,query-rewriting,anomaly-detection"
```

### Full-Featured Proxy

Every proxy module enabled, with the same features as the prebuilt release binaries and container images. `all-features` includes `heliosdb-topology` only, so `postgres-topology` is added for PostgreSQL and Patroni.

```bash
cargo build --release --features "all-features,postgres-topology,oads,observability"
```

Leave out `oads` or `observability` if you do not need them. In a build that has them, both stay off until they are configured.

For the HeliosDB-Lite workspace build, swap the topology provider:

```bash
cargo build --release --features "all-features,heliosdb-topology"
```

### MSRV Verification

Matches the CI MSRV gate (Rust 1.86). Same as `all-features` minus `wasm-plugins` and `ldap-auth`.

```bash
cargo check --locked --features msrv-features
```

---

## See Also

- [Architecture](architecture.md) -- Module map and data-flow pipeline
- [Configuration Reference](configuration.md) -- Every configuration key documented
- [Deployment Guides](deployment/) -- Standalone, Docker, and Kubernetes deployment
