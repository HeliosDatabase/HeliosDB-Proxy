# HeliosProxy Architecture

This document describes the internal architecture of HeliosProxy (`v3.5.0`), including its core and feature-gated subsystems, data-flow pipeline, and topology provider abstraction.

---

## System Overview

HeliosProxy is a PostgreSQL wire-protocol proxy that sits between client applications and a cluster of PostgreSQL-compatible backends. It intercepts, inspects, routes, caches, and transforms queries without requiring changes to client code or database schemas.

```
                                   HeliosProxy
                      +-----------------------------------------+
                      |                                         |
  Client Connections  |  Protocol   Pipeline   Load Balancer    |  Backend Connections
  ───────────────────>|  Decoder ──> Engine ──> & Router ───────|──────────────────>
  (PostgreSQL wire)   |     |          |            |           |  (Primary, Standby,
                      |     v          v            v           |   Replica nodes)
                      |  Auth     Query Cache   Failover       |
                      |  Proxy    (L1/L2/L3)    & Replay       |
                      |     |          |            |           |
                      |     v          v            v           |
                      |  Rate      Analytics    Switchover     |
                      |  Limiter   & Slow Log   Buffer         |
                      |                                         |
                      |  Admin API (REST) ── Port 9090          |
                      +-----------------------------------------+
```

---

## Module Map

HeliosProxy organizes its subsystems across unconditionally compiled core capabilities (gated cleanly via `proxy.toml`) and optional Cargo feature modules (`Cargo.toml`).

### Core Modules (Always Available)

These modules form the standalone proxy foundation. They are compiled unconditionally and handle connection management, routing, health checking, sharding, fleet coordination, gateways, and failover.

| Module | Source | Responsibility |
|--------|--------|----------------|
| `server` | `src/server/` | TCP listener, client session management, PostgreSQL startup handshake (`mod.rs` lifecycle/state; `client.rs`, `auth.rs`, `relay.rs`, `backend_conn.rs`, `routing.rs`, `tr.rs`, `journal_hooks.rs`, …) |
| `protocol` | `src/protocol.rs` | PostgreSQL wire-protocol codec (`v3.0` and PG 18 `v3.2` frontend/backend framing) |
| `runtime` | `src/runtime.rs`, `src/server/worker_local.rs` | Opt-in `[runtime] mode = "thread_per_core"`: one worker thread with its own event loop per CPU, pinned on Linux; a new connection goes to the worker with the fewest connections. Without it the daemon runs on Tokio's work-stealing runtime |
| `config` | `src/config.rs` | TOML configuration loading, validation (`check_cli.rs`), and environment variable overrides |
| `admin` | `src/admin.rs` | REST API server on the admin port, Prometheus metrics, replay/shadow/sharding/upgrade APIs |
| `connection_pool` | `src/connection_pool.rs` | Basic connection pool with min/max sizing, idle timeout, and health-on-acquire |
| `load_balancer` | `src/load_balancer.rs` | Read/write splitting, routing strategies, weighted node selection |
| `health_checker` | `src/health_checker.rs` | Periodic backend health probes (`SELECT 1` / `heliosdb_require_ready()`) with configurable thresholds |
| `failover_controller` | `src/failover_controller.rs` | Library promotion controller with candidate ranking and sync-standby preference; not driven by the standalone daemon |
| `switchover_buffer` | `src/switchover_buffer.rs` | Request-boundary hold gate during planned switchovers (`[switchover]`), drains to new primary |
| `primary_tracker` | `src/primary_tracker.rs` | Pluggable topology discovery, primary change events |
| `sharding` | `src/sharding/`, `src/shard_cli.rs` | 1-hop `16,384`-slot sharding (`hdb_slot_v1`/`pg_hash`/range/list/schema/tenant), `-M prepared` fan-out, `COPY` split, 2PC / `auto_1pc_nano`, standby offload |
| `fleet` | `src/fleet.rs`, `src/cluster_cli.rs` | Multi-proxy HMAC-SHA256 peer coordination, optional majority vote before `[auto_promote]` promotes, cache invalidation fan-out |
| `http_gateway` & `mcp` & `branch` | `src/http_gateway.rs`, `src/mcp.rs`, `src/branch.rs`, `src/agent_contract.rs` | `@neondatabase/serverless`-compatible `POST /sql`, 13-tool contract-governed MCP gateway, and PG/Nano branch sandboxes |
| `upgrade_orchestrator` | `src/upgrade_orchestrator/` | Admin-driven 6-step logical/standby cutover controller (`/api/upgrade*`; polls `pg_subscription.subenabled`, validates row-count samples, operator/runner drives workload; per-row checksums are a follow-on) |
| `pipeline` | `src/pipeline.rs` | Deprecated library module that the daemon does not use, to be removed in `4.0` (live Extended batches stream in `server/relay.rs`) |
| `batch` | `src/batch.rs` | Opt-in autocommit `INSERT` coalescing into multi-row batches (`[batch]`) |

### Connection Pooling Modes (`pool-modes`)

| Module | Source | Responsibility |
|--------|--------|----------------|
| `pool::mode` | `src/pool/mode.rs` | Session, Transaction, and Statement pooling mode logic |
| `pool::manager` | `src/pool/manager.rs` | Pool lifecycle management, lease acquisition, connection return |
| `pool::lease` | `src/pool/lease.rs` | Connection lease tracking with automatic release |
| `pool::prepared` | `src/pool/prepared.rs` | Prepared statement tracking across pooled connections |
| `pool::reset` | `src/pool/reset.rs` | Connection reset sequences (DISCARD ALL, SET defaults) |
| `pool::hardening` | `src/pool/hardening.rs` | Connection validation and hardening before reuse |
| `pool::session` | `src/pool/session.rs` | Session-mode pool backend |
| `pool::transaction` | `src/pool/transaction.rs` | Transaction-mode pool backend |
| `pool::statement` | `src/pool/statement.rs` | Statement-mode pool backend |

### Transaction Replay

The recovery path a live client takes and the journal/operator tooling both ship in the
**default build**. `tr_enabled = false` disables journaling, in-session recovery and the
`/api/replay` endpoint at runtime.

| Module | Feature Flag | Source | Responsibility |
|--------|-------------|--------|----------------|
| In-session recovery | *(core)* | `src/server/tr.rs` | Records statements, session state and a bounded response digest inside a transaction; on a backend fault classifies delivery, re-homes the session, restores `SET` state and replays under one deadline |
| Replay SQL lexer | *(core)* | `src/replay_sql.rs` | Bounded statement scan: commit boundaries, transaction ends, function calls — decides what may be re-executed |
| `transaction_journal` | *(default)* | `src/transaction_journal.rs` | Post-response journal of write SQL, for operator replay |
| `failover_replay` | *(default)* | `src/failover_replay.rs` | Replay coordinator for embedded/programmatic use |
| `session_migrate` | *(default)* | `src/session_migrate.rs` | Session state capture/restore library. **Not on the recovery path** — the core path does its own `SET` tracking. The daemon uses it only for the experimental `[fleet] session_migrate_enabled`: it holds the list of sessions that a peer sends when it is drained with `SIGUSR2` |
| `cursor_restore` | *(default)* | `src/cursor_restore.rs` | The `restore_statements` helper, which `src/server/tr.rs` uses for the opt-in `[tr] restore_cursors`; the `CursorRestore` manager type is library-only |

### Query Intelligence

| Module | Feature Flag | Source | Responsibility |
|--------|-------------|--------|----------------|
| Query Cache | `query-cache` | `src/cache/`, `src/server/cache_scope.rs` | Three-tier result cache (L1 hot, L2 warm, L3 semantic) for simple and extended-protocol reads, keyed by startup parameters and the backend's proven settings |
| Query Routing | `routing-hints` | `src/routing/` | SQL comment-based routing hints, automatic read/write classification |
| Lag-Aware Routing | `lag-routing` | `src/lag/` | Replication lag monitoring, read-your-writes consistency |
| Query Rewriter | `query-rewriting` | `src/rewriter/` | Rule-based SQL transformation engine |
| Query Analytics | `query-analytics` | `src/analytics/` | Query fingerprinting and statistics (`/analytics`, `/api/analytics`), redacted slow-query log (`/slow`), N+1/burst alerts (`/patterns`), and intent classification (`/intents`) |
| Schema Routing | `schema-routing` | `src/schema_routing/` | Catalog discovery, OLAP (`olap_min_rows`), `pgvector` distance operators (`<->`, `<#>`, `<=>`, `<+>`), regex rule routing, and `/api/schema_routing*` |

### Security and Access Control

| Module | Feature Flag | Source | Responsibility |
|--------|-------------|--------|----------------|
| Auth Proxy | `auth-proxy` / `ldap-auth` | `src/auth/`, `src/auth_scram.rs`, `src/x509_leaf.rs` | Core: `passthrough`, `scram`, `[[hba]]`. `auth-proxy`: `jwt`, `oauth`, `api_key`, `cert` (mTLS), `[[auth.role_map]]`, `tenant_binding = "from_claim"`. `ldap-auth`: `ldap` directory auth |
| Rate Limiter | `rate-limiting` | `src/rate_limit/` | Token bucket, opt-in sliding window, concurrency cap, `tenant` buckets, SQL cost estimation (`[rate_limit.costs]`), session priorities, `/api/rate_limit` |
| Circuit Breaker | `circuit-breaker` | `src/circuit_breaker/` | Per-node circuit breaker with half-open recovery, `trip_on_sqlstates`, adaptive `mean + sigma * stddev` thresholds, `/api/circuit` |

### Multi-Tenancy and Extensibility

| Module | Feature Flag | Source | Responsibility |
|--------|-------------|--------|----------------|
| Multi-Tenancy | `multi-tenancy` | `src/multi_tenancy/`, `src/tenant_slots.rs` | Tenant identification, row filters, dedicated per-tenant `schema`/`database`/`branch` isolation (`[[multi_tenancy.tenant_settings]]`), per-tenant backend pools, and budgets |
| WASM Plugins | `wasm-plugins` | `src/plugins/`, `src/plugin_artefact.rs`, `src/bin/helios-plugin.rs` | Sandboxed WASM runtime, Ed25519-signed artefacts, hot reload, `helios-plugin` CLI |
| GraphQL Gateway | `graphql-gateway` | `src/graphql/`, `src/graphql_gateway.rs` | GraphQL-to-SQL with live catalog introspection (`__schema`), `$variables`, fragments, opt-in mutations, and shared `[cache]` integration |
| Request Tracing | `observability` | `src/observability/` | One OTLP/HTTP span per request to the HTTP `/sql`, GraphQL and MCP gateways, with W3C `traceparent` (`[observability]`). PostgreSQL-wire statements are not traced |

### Distributed Caching

| Module | Feature Flag | Source | Responsibility |
|--------|-------------|--------|----------------|
| DistribCache | `distribcache` | `src/distribcache/` | Opt-in L2 peer cache sync/invalidation mesh (`[cache] peer_mesh_enabled = true`) plus programmatic multi-tier AI/query cache API |

---

## Data-Flow Pipeline

The order below is the daemon's path for a simple `Query` (`src/server/client.rs`,
`src/server/relay.rs`). An extended-protocol cycle (`Parse`/`Bind`/`Execute`/`Sync`) runs
the same statement stages for every `Parse` of the cycle (and the plugin hooks again at a
later `Bind` of a prepared statement) before anything of it is recorded or forwarded
(`src/server/ext_hooks.rs`). Each stage runs only when its feature is compiled in and its
section is enabled.

```
Client connection (TCP / TLS, PostgreSQL wire protocol)
        |
        v
  Startup: [limits] admission, [[hba]] rules, [auth] passthrough / scram / jwt / oauth / api_key / ldap / cert,
           Authenticate plugin hook, [multi_tenancy] tenant identification and
           client cap; waits up to startup_node_wait_ms for an eligible node
        |
        v  (per request)
  [anomaly-detection]   record the statement as the client sent it
  [wasm-plugins]        pre_query hook, then rewrite hook: block (42000), rewrite,
                        or a cached answer
  [multi-tenancy]       take the tenant's active-query permit (waits / 53300)
  [rate-limiting]       token bucket, optional window, in-flight cap (53400)
  [wasm-plugins]        route hook: node, branch or block
  [routing-hints]       /*helios:...*/ hints (route, node, branch, cache)
  [branch]              move the session to a branch database (route_enabled)
  [lag-routing]         read-your-writes stamp on writes
  [query-rewriting]     [query_rewrite] rules
  [multi-tenancy]       row-level tenant filter, or refusal (42501)
  [schema-routing]      analytical reads -> analytics_node
  load balancer         writes -> primary; reads -> standbys (lag-aware)
  [circuit-breaker]     fast-fail an open circuit; half-open probes
  pool                  backend connection (session / transaction / statement mode)
  [query-cache], [edge] settings proof on that connection, then L1 -> L2 -> L3;
                        a hit is answered without running the read
        |
        v  (miss / not cacheable)
  Backend node: the response is relayed to the client as it arrives, while
  Transaction Replay records statements and response digests (core)
        |
        v
  cache store (on a proven miss), [query-analytics] statistics,
  [circuit-breaker] outcome, [wasm-plugins] post_query hook,
  write invalidation of cached reads (table generations)
```

The HTTP SQL, MCP and GraphQL gateways run their requests through the same admission,
tenant, rate-limit, circuit and cache-invalidation policy (`src/gateway_policy.rs`) on
backend connections of their own. Plugins do not see these requests, unless the gateway's
backend is the proxy's own listener.

### Shutdown and signals

SIGHUP reloads the configuration and rescans the plugin directory. SIGTERM and SIGINT
start a drain: the PG-wire and gateway listeners close, `/health/ready` answers 503, each
session ends with FATAL `57P01` once nothing of it is in flight, accepted gateway
requests are answered, the recovery journal is flushed and the process exits 0, at the
latest after `shutdown_drain_timeout_secs`. SIGUSR2 runs the same drain for a binary
upgrade: a new process already listens on the same addresses (`SO_REUSEPORT`) and takes
the new connections. Client connections are not handed over; clients reconnect.

---

## Topology Provider Abstraction

The `PrimaryTracker` is the central component for primary node discovery. It is decoupled from any specific database backend through the `TopologyProvider` trait.

### TopologyProvider Trait

```rust
pub trait TopologyProvider: Send + Sync + 'static {
    /// Subscribe to topology change events.
    fn subscribe(&self) -> broadcast::Receiver<TopologyEvent>;

    /// Get the current primary node, if one exists.
    fn get_primary(&self) -> Option<TopologyNodeInfo>;

    /// Look up a node by its UUID.
    fn get_node(&self, id: Uuid) -> Option<TopologyNodeInfo>;
}
```

### Topology Events

```rust
pub enum TopologyEvent {
    PrimaryChanged { old_primary: Option<Uuid>, new_primary: Uuid },
    NodeLeft { node_id: Uuid },
    HealthChanged { node_id: Uuid, is_healthy: bool },
}
```

### Provider Implementations

| Provider | Feature Flag | Discovery Method | Failover Detection |
|----------|-------------|------------------|--------------------|
| PostgreSQL | `postgres-topology` | Polls `pg_is_in_recovery()` on each node | Detects role change across polling intervals |
| HeliosDB | `heliosdb-topology` | Polls native HeliosDB `/ready` (with `/health` fallback) + optional workspace `TopologyManager` push bridge | Role/readiness tracking across HeliosDB nodes |
| Manual / Standalone | *(none)* | Static `[[nodes]]` roles or in-process `PrimaryTracker` / `[auto_promote]` | Embedding application or `[auto_promote]` (with `[fleet]`, after a majority vote) |

### PrimaryTracker Operating Modes

1. **Provider-backed** -- Created with `PrimaryTracker::with_provider()`. Subscribes to `TopologyEvent` broadcasts and runs a periodic consistency check. Fully automatic.

2. **Standalone** -- Created with `PrimaryTracker::new_standalone()`. An embedding application manages the primary through the Rust methods `set_primary()`, `confirm_primary()`, and `clear_primary()`. The daemon has no generic Admin API endpoint for these calls. For an externally managed database cluster, configure a supported [topology provider](topology-providers.md) to discover its primary; the database manager owns fencing and promotion.

### Primary Lifecycle

```
  set_primary(id, address)       confirm_primary()        clear_primary()
  ───────────────────────> PENDING ─────────────────> CONFIRMED ──────────> NONE
                             |                                     ^
                             |          (node lost / unhealthy)    |
                             +─────────────────────────────────────+
```

Events are broadcast to all subscribers on each transition.

---

## Failover Sequence

### What a live session does (core path)

This is what a connected client experiences when its backend dies. It runs in every
build; `tr_enabled = false` disables it (`tr_mode` is forced to `none`).

```
1. Backend fault detected mid-statement
      |
2. Classify how far the statement got:
   a. Not delivered            -> safe to recover
   b. Outcome unknown          -> an autocommit write or a COMMIT is NEVER re-executed;
                                  client gets 08007
   c. Response partly visible  -> not re-executed; client gets 08007, or the session is
                                  closed if it has seen the statement's completion
      |
3. One deadline starts (write_timeout_secs) and covers steps 4-7
      |
4. Wait for a healthy primary
      |
5. Connect and authenticate the replacement backend
      |
6. Restore tracked session state (SET/RESET, savepoint-scoped, cap-checked)
      |
7. Replay the recorded transaction, verifying each statement's response digest
   against what the client already saw -- divergence => ROLLBACK + 40001
      |
8. Re-execute the interrupted statement and resume streaming to the client
```

Recovery is declined, conservatively, for a `SERIALIZABLE`/`REPEATABLE READ`
transaction, a response too large to have been digested, a read calling anything
outside the side-effect-free set, or a session whose tracked `SET` count exceeded its
cap. See [transaction-replay.md](transaction-replay.md#in-session-replay-the-core-path).

### Controller sequence (embedded / library use)

`FailoverController` is a library component for embedded use; the standalone daemon does
not run this sequence. (It uses `PrimaryTracker` and `SwitchoverBuffer` on their own, for
`[topology]` and `[switchover]`.) Together the three orchestrate:

```
1. Health checker detects primary failure (failure_threshold consecutive failures)
      |
2. Failover controller enters FailoverState::Detecting
      |
3. Switchover buffer activates -- incoming writes are buffered
      |
4. Failover controller ranks candidates by:
   a. Sync standby preference (is_sync = true ranked first)
   b. Replication lag (lowest lag_bytes preferred)
   c. Configured priority
      |
5. Best candidate selected, primary tracker updated
      |
6. [TR] Transaction journal identifies in-flight transactions
      |
7. [TR] Failover replay re-executes journaled statements on new primary
      |
8. [library only] Session migrate would restore SET parameters and prepared
   statements. The core path restores SET state and re-prepares protocol-level
   prepared statements itself
      |
9. [library only] Cursor restore would reposition open cursors. The core path does
   that for simple WITH HOLD cursors with [tr] restore_cursors (off by default)
      |
10. Primary tracker confirmed, switchover buffer drains to new primary
      |
11. Normal operation resumes
```

---

## Connection Pool Architecture

The connection pool operates in three modes, each with different connection return semantics:

```
                    +-----------+
                    |  Client   |
                    | Session   |
                    +-----+-----+
                          |
                   acquire_connection()
                          |
                    +-----v-----+
                    |   Pool    |
                    |  Manager  |
                    +-----+-----+
                          |
              +-----------+-----------+
              |           |           |
        +-----v---+ +----v----+ +----v----+
        | Session | | Txn     | | Stmt    |
        | Mode    | | Mode    | | Mode    |
        +---------+ +---------+ +---------+
        Return on    Return on   Return on
        disconnect   COMMIT/     each
                     ROLLBACK    statement
```

Each mode passes the connection through a reset sequence (`DISCARD ALL` by default) before returning it to the pool. Prepared statement tracking (`track` or `named` mode) preserves statement definitions across connection reuse.

---

## Admin API Architecture

The admin server runs on a separate TCP listener (default port 9090) and exposes a REST API for monitoring, management, and SQL routing.

```
  Admin Port (9090)
        |
  +-----v-----------+
  |  HTTP Parser     |
  |  (built-in)      |
  +-----+-----------+
        |
  +-----v-----------+
  |  Request Router  |
  |  (method + path) |
  +-----+-----------+
        |
        +-- GET  /health         --> Liveness check
        +-- GET  /health/ready   --> Readiness (at least one healthy node)
        +-- GET  /health/live    --> Simple alive check
        +-- GET  /nodes          --> All node health status
        +-- GET  /nodes/{addr}   --> Single node health
        +-- POST /nodes/{addr}/enable  --> Enable node
        +-- POST /nodes/{addr}/disable --> Disable node
        +-- GET  /config         --> Current configuration snapshot
        +-- GET  /metrics        --> JSON metrics
        +-- GET  /metrics/prometheus --> Prometheus text format
        +-- GET  /sessions       --> Active session count
        +-- GET  /pools          --> Pool statistics
        +-- GET  /version        --> Proxy version
        +-- GET  /runtime        --> Runtime mode, workers and their connections
        +-- GET  /api/stats      --> Versioned stats document (schema_version 1)
        +-- POST /api/sql        --> SQL execution with TWR routing
        +-- ...                  --> plugins, cache, edge, chaos, replay, shadow,
                                     branch, migration: see admin-api.md
```

---

## See Also

- [Configuration Reference](configuration.md)
- [Intelligent Sharding](sharding.md)
- [Fleet Coordination & HA](fleet-and-ha.md)
- [Feature Flags](feature-flags.md)
- [Admin API Reference](admin-api.md)
- [Topology Providers](topology-providers.md)
