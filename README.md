# HeliosProxy

[![CI](https://github.com/HeliosDatabase/HeliosDB-Proxy/actions/workflows/ci.yml/badge.svg)](https://github.com/HeliosDatabase/HeliosDB-Proxy/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/heliosdb-proxy.svg)](https://crates.io/crates/heliosdb-proxy)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![GitHub stars](https://img.shields.io/github/stars/HeliosDatabase/HeliosDB-Proxy?style=social)](https://github.com/HeliosDatabase/HeliosDB-Proxy)

**One Rust binary in front of PostgreSQL: connection pooling (a PgBouncer-style pooler), read/write splitting and health checks (the routing half of what you use HAProxy for), and client sessions that survive a primary change through Transaction Replay.**

HeliosProxy replaces HAProxy + PgBouncer in front of a Patroni-managed or RDS/Aurora cluster. It follows the primary that your HA manager promotes and keeps client sessions alive through supported failover behavior. It does **not** replace Patroni: it does not promote or fence databases by default (see [Status & guarantees](#status--guarantees)).

It works at the PostgreSQL wire protocol level, so it fronts PostgreSQL, HeliosDB, CockroachDB, YugabyteDB, and other PG-wire databases without application changes.

**[Quick start](#quick-start-60-seconds) · [Failover](#what-happens-on-failover) · [Comparison](#how-it-compares) · [Status & guarantees](#status--guarantees) · [Configuration](docs/configuration.md) · [All modules](#feature-modules)**

---

## The four core jobs

| Job | What you get | Where to read more |
|-----|--------------|--------------------|
| **Pool connections** | Session, transaction, and statement pooling with prepared-statement handling (`[pool_mode]`) | [docs/configuration.md](docs/configuration.md) |
| **Route queries** | Read/write split, least-connections / latency / round-robin balancing, optional lag-aware reads with read-your-writes | [docs/configuration.md](docs/configuration.md) |
| **Track the primary** | Health checks plus a topology provider (`postgres` via `pg_is_in_recovery()`, or `patroni` REST) that follows the writable primary your HA manager chose | [docs/topology-providers.md](docs/topology-providers.md) |
| **Keep sessions alive** | Transaction Replay (`tr_mode`): re-home the session, restore `SET` state, re-run interrupted reads, or (opt-in) replay an uncommitted transaction with result verification | [docs/transaction-replay.md](docs/transaction-replay.md) |

Everything else (query cache, auth proxy, rate limiting, WASM plugins, GraphQL/HTTP/MCP gateways, edge mode) is optional and feature-gated; see [Feature Modules](#feature-modules).

```
┌──────────────┐     ┌─────────────────────────────────────────────────┐     ┌──────────────┐
│              │     │                  HeliosProxy                    │     │   Primary    │
│  Application ├────►│                                                 ├────►│   (R/W)      │
│              │     │  ┌───────────┐ ┌──────────┐ ┌───────────────┐  │     └──────────────┘
│  (psql, any  │     │  │Connection │ │  Query   │ │   Primary     │  │     ┌──────────────┐
│   PG driver) │     │  │  Pooling  │ │ Routing  │ │ tracking + TR │  ├────►│  Standby     │
│              │     │  └───────────┘ └──────────┘ └───────────────┘  │     │  (Sync)      │
└──────────────┘     │  ┌───────────┐ ┌──────────┐ ┌───────────────┐  │     └──────────────┘
                     │  │  Caching  │ │   Auth   │ │  Rate Limit   │  │     ┌──────────────┐
                     │  │  (L1/L2)  │ │  Proxy   │ │  & Circuit    │  ├────►│  Standby     │
                     │  └───────────┘ └──────────┘ └───────────────┘  │     │  (Async)     │
                     └─────────────────────────────────────────────────┘     └──────────────┘
```

---

## Quick start (60 seconds)

You need Docker and `psql`, plus Rust for `cargo install` (or download a prebuilt binary from the [GitHub Releases](https://github.com/HeliosDatabase/HeliosDB-Proxy/releases) page instead).

```bash
# 1. A throwaway PostgreSQL to point at
docker run -d --name hp-demo-pg -e POSTGRES_PASSWORD=secret -p 5433:5432 postgres:18

# 2. Install and start the proxy (listens on :6432, admin API on 127.0.0.1:9090)
cargo install heliosdb-proxy --locked
heliosdb-proxy --primary 127.0.0.1:5433 --listen 127.0.0.1:6432

# 3. In another terminal, connect through the proxy like any PostgreSQL server
PGPASSWORD=secret psql -h 127.0.0.1 -p 6432 -U postgres -c "select now()"
curl -s http://127.0.0.1:9090/nodes     # backend health as the proxy sees it

# Clean up
docker rm -f hp-demo-pg
```

Add standbys with repeated `--standby host:port`, or use a config file (smallest valid file: [config/proxy.minimal.toml](config/proxy.minimal.toml); fuller examples under [Quick Start: config file](#connect-to-a-postgresql-cluster) below). A plain `cargo install` builds the default feature set (pooling and Transaction Replay); the `postgres` / `patroni` topology providers need `--features postgres-topology` (the prebuilt release binaries and the Docker image are built with `all-features,postgres-topology` and include them), and cache, auth, and plugins have their own flags (see [Feature Flags](#feature-flags)).

If HeliosProxy saves you a PgBouncer plus an HAProxy, a ⭐ helps others find it.

---

## What happens on failover

HeliosProxy never decides *which* database becomes primary. The sequence is:

1. Your HA manager (Patroni, pg_auto_failover, Stolon, RDS/Aurora, or an operator) promotes a standby and fences the old primary.
2. The topology provider (`provider = "postgres"` or `"patroni"`) observes the new writable primary and routes writes to it. Until a writable primary appears, writes wait up to `write_timeout_secs`.
3. With Transaction Replay on, each client session reconnects to the new primary and restores its `SET` state. Depending on `tr_mode`, an interrupted read is re-run or an uncommitted transaction is replayed and verified. A `COMMIT` whose outcome is unknown is never retried (SQLSTATE `08007`), and a replay whose results diverge from what the client saw is rolled back (`40001`).

Runnable and verified: [examples/patroni-failover](examples/patroni-failover/README.md) runs etcd, two Patroni members and the proxy in disposable containers. In the recorded run (2026-10-12, PostgreSQL 18.4), one client session with an open transaction survived both a planned Patroni switchover and a stopped leader container: the transaction was replayed on the new leader and committed, leaving each row exactly once, and a new session opened after the promotion reached the new leader ([evidence](examples/patroni-failover/evidence-2026-10-12-after-fix.log)). Patroni did the promotion; the proxy followed it.

Other material, which does not configure a promotion authority and is not a recording of end-to-end promotion: [examples/failover-demo](examples/failover-demo/README.md) (outage detection and recovery of the original primary with TR configured), [demos/chaos-failover](demos/chaos-failover/README.md) (random node kills under load), and [docs/topology-providers.md](docs/topology-providers.md) (Patroni setup and a loopback test that a leader change moves writes).

---

## How it compares

| | HeliosProxy | PgBouncer | HAProxy |
|---|---|---|---|
| Language | Rust | C | C |
| Pooling modes | session, transaction, statement | session, transaction, statement [1] | none: TCP/L4 proxy [5] |
| Prepared statements in transaction pooling | yes, on by default (`prepared_statement_mode = "track"`: named protocol-level statements and SQL `PREPARE`, re-prepared on whichever connection runs them; `[limits] max_prepared_statements`, default 200) | yes, on by default since 1.24 (`max_prepared_statements`, default 200) [2][3] | n/a |
| Read/write split | yes (query classification, hints) | no: a `host` list is round-robined and "all hosts must be available at all times" [2] | separate ports/backends chosen by health checks, for example Patroni's `/primary` and `/replica` REST endpoints [4][5] |
| Session survives a primary change | yes, via Transaction Replay (needs an externally promoted primary) | no: connections to the old server end and clients reconnect | no: a TCP proxy cannot re-home an established session |
| Follows the promoted primary | yes (`postgres` / `patroni` providers) | no: re-point config or DNS [2] | via health checks: `pgsql-check` only tests that a server answers [5]; Patroni's REST check tests the role [4] |
| Query result cache | yes, opt-in | no | no (HTTP cache only) |
| Extensibility | WASM plugins (`wasm-plugins` feature) | none documented | Lua scripting [5] |
| Promotes / fences databases | no by default (external HA manager) | no | no |
| Maturity and ecosystem | young | very mature | very mature |

Competitor cells were checked against the vendors' documentation on 2026-10-12. Cells without a numbered source (language, what happens to sessions on failover) follow from the architecture rather than a quotation. PgCat, Supavisor, and Odyssey are not in this table because their cells have not been verified.

Sources: [1] [PgBouncer features](https://www.pgbouncer.org/features.html) · [2] [PgBouncer configuration](https://www.pgbouncer.org/config.html) (`pool_mode`, `max_prepared_statements`, `host`, `load_balance_hosts`) · [3] [PgBouncer 1.24.0 release notes](https://www.pgbouncer.org/2025/01/pgbouncer-1.24.0) · [4] [Patroni REST API](https://patroni.readthedocs.io/en/latest/rest_api.html) · [5] [HAProxy 3.0 configuration manual](https://docs.haproxy.org/3.0/configuration.html) (`option pgsql-check`, `mode tcp`, Lua).

---

## Status & guarantees

**Verification status:** the [September 2026 audit](docs/internal/audit-2026-09/README.md)
found reproducible Transaction Replay safety defects; all of them are fixed as of
1.7.0, verified against live PostgreSQL, and replay now checks its own work — a
replayed statement whose results diverge from what the client already saw is rolled
back rather than continued. 1.9.0 added the recovery-grade transaction journal; 2.0.0
makes query-cache invalidation commit-aware on both wire protocols and every tier and
adds Patroni as a write authority with conflicting primaries failing closed. 2.1.0
offloads reads to standbys, tracks session settings across both wire protocols so
offloaded reads and failover re-homes carry them (or refuse with `08006`), and bounds the
Patroni authority lease by Patroni's own. 2.2.0 caps tenants' concurrent requests and
replay bytes, adds an opt-in semantic cache tier, table exclusions and per-table TTLs, and
keys the caches so that statements returning different rows never share an entry. 3.0.0
runs plugin hooks, rewrite rules and the tenant filter on the extended protocol, drains on
SIGTERM and SIGINT, loads signed plugin artefacts with hot reload, routes sessions to branch
databases, and caches extended-protocol reads ([3.0.0 release notes](docs/releases/3.0.0.md)).
3.1.0 wires all `[pool]` / `[pool_mode]` bounds and adds schema, database and branch tenant
isolation with per-tenant pools ([3.1.0 release notes](docs/releases/3.1.0.md)). 3.2.0 adds
catalog-backed cache dependency resolution (views, RLS policies, partitions), single-flight
miss coalescing, the `[switchover]` hold gate and opt-in `[batch]` `INSERT` coalescing,
zero-trust `[auth]` modes (`jwt`, `oauth`, `api_key`, `ldap`, `cert`) with outbound backend
TLS, tenant/cost/priority rate limiting, adaptive circuit breakers, slow-query/N+1/intent
analytics endpoints, catalog-driven schema and vector routing, GraphQL introspection and
mutations, causal LSN read-your-writes, transaction-mode session-GUC multiplexing,
`EXPLAIN (HELIOS)`, and `heliosdb-proxy check` ([3.2.0 release notes](docs/releases/3.2.0.md)).
3.3.0 adds opt-in intelligent sharding (`[sharding]`, `heliosdb-proxy shard`), multi-proxy
`[fleet]` coordination (`heliosdb-proxy cluster`), causal `ResumeToken` routing,
16-way striped `EdgeCache` / adaptive L2 compression / TinyLFU admission, `[cache]` peer
mesh sync, logical upgrade cutover fixes, and extended failover state restoration
([3.3.0 release notes](docs/releases/3.3.0.md)).

The query cache stays opt-in and conservative: entries are keyed by every startup parameter
and by the backend's effective settings (`SHOW ALL`, proved per connection for
`[cache] proof_ttl_ms`), a session that writes or runs `SET`, `SET ROLE` or another
statement that may change its execution context stops using the cache, and without
`[cache] trust_backend_read_effects = true` only literal scalar `SELECT`s are cached. With
`trust_backend_read_effects = true`, `[cache] dependency_resolution` defaults to `"catalog"`,
walking `pg_rewrite`, `pg_depend`, `pg_policy` and `pg_inherits` so base-table writes
invalidate cached view, RLS and partition reads (backends that cannot run the catalog query
bypass caching by default; function bodies and triggers still require `cache_tables` or
`invalidation_source = "logical"`). See [docs/configuration.md](docs/configuration.md#query-cache-cache).

Plainly:

- **Database promotion and fencing require an external HA manager.** The daemon tracks the primary; `[ha] auto_failover` is rejected at startup. The opt-in `[auto_promote]` section (off by default) can promote a standby from a single proxy, but it is not a quorum: it does not stop a second proxy or operator from also promoting, so it is no substitute for Patroni ([docs/configuration.md](docs/configuration.md)).
- **Transaction Replay is bounded.** Unknown `COMMIT` outcomes, snapshot-pinned (`SERIALIZABLE` / `REPEATABLE READ`) transactions, and diverging replays are never silently continued. Cursors, temp tables, `PREPARE`d statements, `LISTEN` and advisory locks are not migrated: a session holding them is ended with `08006` at a failover rather than continued without them. Details: [docs/transaction-replay.md](docs/transaction-replay.md).
- **No zero-RPO claim.** A healthy tracked primary says nothing about asynchronous replica lag; use synchronous replication if you need that.
- **Some modules are library-only** (specifically Failover Controller primitives, Session Migration, Cursor Restore, `distribcache`, `src/pipeline.rs`, `heliosdb-topology`, and `src/upgrade_orchestrator/`); the module tables below mark every one of them explicitly.

---

## Key Capabilities

### Protocol-Level Compatibility

The feature modules operate at the PostgreSQL wire protocol level. They inspect, route, cache, and transform queries without requiring changes to your application or database. Any client library that connects to PostgreSQL connects to HeliosProxy.

### Supported Backends

What each release is verified against via automated integration suites:
- **PR CI (`.github/workflows/ci.yml`)** runs `cargo test --test integration --features "all-features,postgres-topology" -- --include-ignored` against live primary + standby instances of PostgreSQL 18 (blocking) and `HeliosDB-Nano 4.42.1` (non-blocking) on every pull request.
- **Multi-engine live matrix (`tests/integration/engine_compat_matrix.py`)** verifies every capability row end-to-end against live containerized instances of all 13 targets (`PostgreSQL 14`, `15`, `16`, `17`, `18`, `HeliosDB-Nano 4.42.1`, `HeliosDB-Lite 2.0`, 3-node `CockroachDB v24.3.2`, `YugabyteDB 2024.2.1.0`, `Citus 13.0.1`, `PgBouncer` transaction pooler, `CrateDB 6.5.2`, and `QuestDB 8.2.1`).

| Capability | **PostgreSQL 14–18** | **HeliosDB-Nano 4.42.1** | **HeliosDB-Lite 2.0** | **CockroachDB v24.3 / YugabyteDB 2024.2 / Citus 13.0** | **PgBouncer (tx pooler)** | **CrateDB 6.5 / QuestDB 8.2** |
|---|---|---|---|---|---|---|
| Verification | PR CI (PG 18, blocking, primary + standby); live matrix (PG 14–18) | PR CI (primary + standby); live matrix (TLS + SNI) | Live matrix (primary + standby) | Live matrix (3-node CRDB `multi_writer`, YB `multi_writer`, Citus `coordinator`) | Live matrix (transaction pooler + PG 18) | Live matrix (primary + standby) |
| Authentication, simple and extended protocol, pooling | Tested | Tested | Tested | Tested | Tested | Tested |
| Read/write split and routing | Tested | Tested | Tested | Tested (`multi_writer` / `coordinator`) | Tested (single-endpoint pooler + `options` isolation) | Tested |
| Routing hints (`/*helios:route=...*/`) and `EXPLAIN (HELIOS)` | Tested | Tested (Nano 4.42.0+) | Tested | Tested | Tested | Tested |
| Lag-aware routing | Tested | Tested | Tested | Tested (LSN probes suppressed cleanly) | Tested | Tested (`00000`/`XX000` probe survival) |
| Query cache with commit-aware invalidation | Tested | Tested (Nano 4.42.1+) | Tested (native fail-closed bypass: `SHOW ALL` lacks PG GUCs) | Tested (YB/Citus `pg_depend` view invalidation; CRDB view bypass by default) | Tested | Tested (native fail-closed bypass: `SHOW ALL` lacks PG GUCs) |
| Transaction journal | Tested | Tested | Tested | Tested | Tested | Tested (autocommit writes; engines have no `BEGIN`) |
| Committed-history replay (`/api/replay`) | Tested | Tested (scalar and `bytea`; Nano does not describe array parameters) | Tested | Tested | Tested | Tested (including CrateDB `COMMIT <n>` tags) |
| Session restore on another connection | Tested | Not available (engine lacks SQL `PREPARE`/`EXECUTE` and `RESET ALL`) | Not available (engine lacks SQL `PREPARE`/`EXECUTE`, `set_config`, and `RESET ALL`) | Tested (backend `set_config` / `PREPARE` / `RESET ALL` primitives) | Tested (backend `set_config` / `PREPARE` / `RESET ALL` primitives) | Not available (engine lacks SQL `PREPARE`/`EXECUTE`, `set_config`, and `RESET ALL`) |
| Admin UI, REST, HTTP `/sql`, GraphQL, and MCP | Tested | Tested (Admin, HTTP `/sql`, MCP; GraphQL requires `pg_catalog`) | Tested (Admin, HTTP `/sql`, MCP; GraphQL requires `pg_catalog`) | Tested | Tested | Tested (Admin, HTTP `/sql`, MCP; GraphQL requires `pg_catalog`) |

- **PostgreSQL** 14–18 (including PostgreSQL 18 Protocol v3.2 negotiation with variable 4–256-byte `CancelKeyData`, automatic v3.0 fallback on `0A000`, `GSSENCRequest` decline, `uuidv7()` / `uuidv4()` cache-volatility detection, and case-insensitive `options` canonicalization), plus managed PostgreSQL services (AWS RDS/Aurora, Aurora Limitless with `role = "router"` and `pg_last_xact_replay_timestamp()` standby lag fallback, and Cloud SQL).
- **HeliosDB (Nano 4.42+, Lite 2.0, Full)** serves PG-wire queries natively; `hdb_*` `ParameterStatus` frames (`hdb_shard_id`, `hdb_shard_epoch`, `hdb_node_id`, …) are captured into `GET /topology` `shardNodes` and stripped from PostgreSQL client connections by default (`[pool] forward_hdb_params = false`), while `HD001`–`HD003` shard-routing notices increment observability counters without tripping node circuit breakers. `HeliosDB-Lite 2.0` is supported via `DISCARD ALL` (`XX000`) → `RESET ALL; DEALLOCATE ALL` reset fallback and automatic `ROLLBACK` cleanup before closing connections abandoned mid-transaction.
- **CockroachDB, YugabyteDB (YSQL), and Citus / Cosmos DB for PostgreSQL** support multi-writer routing (`[topology] multi_writer = true`, `[load_balancer] write_strategy`, and `role = "multi_writer" | "coordinator"`); generalized 2–8 column `SHOW ALL` scoping (`crdb_version`), CockroachDB startup `SERIALIZABLE` / `SET CLUSTER` / `USE <db>` handling, `AS OF SYSTEM TIME` / `unique_rowid()` volatility guards, `yb_*` / `citus_*` / `crdb_internal` catalog exclusions, suppressed unsupported LSN probes, and resilient catalog discovery (`generate_subscripts`, `u64` OIDs, stats-free fallbacks).
- **Neon and upstream poolers (`PgBouncer`, `Supavisor`)** support explicit per-node TLS SNI (`[[nodes]] tls_sni` with `[tls] backend_tls_mode`), case-insensitive `options` canonicalization and pool identity keys, and automatic `DISCARD ALL` → `RESET ALL; DEALLOCATE ALL` reset fallback when upstream engines reject `DISCARD ALL` with `0A000`, `42601`, or `XX000`.
- **CrateDB, QuestDB, and other partial-SQL PostgreSQL-wire engines** are supported via generalized `2..=8` column `(variable, value)` / `(name, setting)` `SHOW ALL` scoping (tolerating trailing non-text metadata columns), fail-closed native query-cache bypass, `00000`/`XX000` unsupported-SQLSTATE probe survival, `COMMIT <n>` replay completion-tag handling, and partial-catalog survival during background metadata discovery.

---

## Feature Modules

The four core jobs above are the product; everything below is optional. HeliosProxy features are grouped into a connection-routing tier and a programmable platform tier. Each module is independently enabled via Cargo feature flags, so deployments can range from a lightweight connection pooler to a full programmable data-plane.

## Connection-Routing Tier

### Connection Management

| Module | Feature Flag | Description |
|--------|-------------|-------------|
| **Connection Pooling** | `pool-modes` | Session, Transaction, and Statement pooling with automatic lease management, per-node and per-tenant caps (`[pool] max_connections`, `min_connections`, `[pool_mode] min_idle`), prepared statement forwarding (`prepared_statement_mode = "track"`), configurable reset sequences (`skip_clean_reset`), and session-GUC multiplexing (`multiplex_session_settings = true`: tracks session-level `SET`/`RESET` including custom RLS GUCs across pooled checkouts, matching 256-bit SHA-256 digests with 0 extra RTTs on hit). Statement mode refuses a lone `BEGIN` (`0A000`) and ends a session that leaves a transaction block open, as PgBouncer's statement mode does |
| **Load Balancer** | *(core)* | Round-robin, weighted-round-robin, least-connections, power-of-two, random, and latency-based routing (`latency_threshold_ms`) with automatic read/write splitting across primary and standby nodes |
| **Health Checker** | *(core)* | Continuous node health and WAL-position (`primary_lsn` / `replay_lsn`) monitoring with configurable check intervals, failure thresholds, and custom health-check queries |
| **Pipeline** | *(core)* | Extended-protocol messages are relayed per cycle: everything a client sends up to its `Sync`, `Flush`-chained pipelines included, goes to the backend as one write. Several `Sync`-terminated cycles in flight on one backend connection at once are not overlapped. `src/pipeline.rs` is a library batching module the relay does not use |
| **Batch Operations** | *(config-gated, `[batch]`)* | Opt-in tenant-safe autocommit `INSERT ... VALUES` coalescing (`[batch] enabled = true`, `tables = [...]`) that groups concurrent single-row inserts (without `RETURNING`) sharing `(node, database, user, tenant, settings_digest)` into multi-row batches bounded by `max_rows`, `max_wait_ms`, and `max_bytes` |

### High Availability

| Module | Feature Flag | Description |
|--------|-------------|-------------|
| **Failover Controller** | *(library API)* | Candidate ranking and promotion primitives (`src/failover_controller.rs`) for external orchestration; the daemon tracks an externally promoted primary (or runs the separate opt-in single-proxy `[auto_promote]` loop) |
| **Transaction Replay (TR)** | *(default build)* | `tr_mode` keeps client sessions alive across a backend failure: `session` re-homes the connection to the new primary and restores `SET` state, `select` transparently re-runs interrupted reads, and opt-in `transaction` replays the uncommitted transaction on the new primary and continues. A `COMMIT` with unknown outcome is never retried (client gets SQLSTATE 08007), a replay whose results diverge from what the client already saw is rolled back (40001), and a transaction pinned to a `SERIALIZABLE`/`REPEATABLE READ` snapshot is never replayed. Failing over onto password-protected backends requires the proxy to hold backend role credentials (`[auth] auth_file`). `tr_enabled = false` turns TR off (journaling, in-session recovery, `/api/replay`) |
| **Session Migration** | *(default build; library)* | Captures a session's parameters, prepared statements and empty temporary tables and restores them on a connection the caller supplies (refusing to drop temp-table rows); advisory locks are not restored — library API, not wired into the daemon recovery path |
| **Cursor Restore** | *(default build; library)* | Tracks open cursors and their positions, and recreates one at its saved row on a connection the caller supplies (`DECLARE` + `MOVE`) — library API, not wired into the daemon recovery path |
| **Switchover Hold Gate** | *(core, `[switchover]`)* | Request-boundary hold gate (`[switchover]`, `GET/POST /api/switchover`) that briefly holds new writes (and optionally reads via `hold_reads`) during planned switchovers, `/api/migration/cutover`, `[auto_promote]`, or leader loss (`auto_hold_on_leader_loss`), releasing waiters with anti-stampede jitter (`release_jitter_ms`) or failing closed (`53400` at `max_held_requests`, `08006` at `max_hold_ms`) while open transactions continue uninterrupted |
| **Graceful shutdown** | *(core)* | SIGTERM / SIGINT close the listeners, flip `/health/ready` to 503 and end each session with FATAL `57P01` once nothing of it is in flight, bounded by `shutdown_drain_timeout_secs` (default 60); SIGUSR2 runs the same drain for a zero-downtime binary handoff |
| **Primary Tracker** | *(core)* | Pluggable topology discovery — tracks the current primary via PostgreSQL `pg_is_in_recovery()` polling, Patroni REST API (`postgres-topology`), or HeliosDB push/poll events (`[topology] provider = "heliosdb"`, feature `heliosdb-topology`), with upgrade orchestration via `/api/upgrade` and promotion introspection at `/api/promotion/*` |
| **Intelligent Sharding** | *(core, `[sharding]`)* | Keyed query routing (`hdb_slot_v1`, `pg_hash`, list, range, schema, tenant), Extended `Parse`/`Bind` extraction, colocation & keyless-write enforcement, `EXPLAIN SHARD`, `HD001`–`HD003` retry, parallel scatter-gather merge, multi-row/COPY splits, durable `fsync` 2PC recovery, S4 slot-range handover holds, `/api/sharding/*` skew advisor, and `heliosdb-proxy shard` CLI (`init`/`discover`/`wizard`/`explain`/`what-if`/`apply`/`handover`) |
| **Fleet Coordination & CLI** | *(core, `[fleet]`)* | Multi-proxy HMAC-authenticated peer mesh (`/api/fleet/*`), quorum promotion fencing (`[auto_promote]`), cluster cache invalidation fan-out, `/api/admin/{drain,undrain,reload}`, signed `helios.resume_token` causal tokens, and `heliosdb-proxy cluster` CLI |
| **Transaction Journal** | *(default build)* | Write-ahead journal for in-flight and committed transactions (`[journal]`) with statement-level granularity, bound parameter capture, optional durable CRC-checked segments, and configurable retention |

### Query Intelligence

| Module | Feature Flag | Description |
|--------|-------------|-------------|
| **Query Cache** | `query-cache` | Result cache (per-connection L1 hot on both simple and extended protocols / shared L2 warm with optional lz4/zstd compression / opt-in L3 semantic via `[cache] semantic_enabled` + `/*helios:cache=semantic*/`) with TTL expiration (including per-table `[[cache.tables]]`), commit-aware invalidation (`proxy` or `logical` via `pgoutput`), catalog-backed view/RLS/partition dependency resolution (`dependency_resolution = "catalog"`), opt-in single-flight miss coalescing (`single_flight`), buffered per-connection `SHOW ALL` settings proofs (`proof_ttl_ms`), opt-in refresh-ahead, opt-in peer L2 mesh (`peer_mesh_enabled` via `distribcache`), and a per-table heatmap (`/api/cache/heatmap`). Caching reads other than literal scalars requires `[cache] trust_backend_read_effects = true` |
| **Query Routing & Explain** | `routing-hints` | Hint-based routing via SQL comments (`/*helios:route=primary\|standby\|vector*/`, `node=`, `min_lsn=`, `consistency=`), automatic read/write classification, in-proxy `EXPLAIN (HELIOS [, FORMAT TEXT\|JSON]) <sql>`, and `POST /api/route/explain` |
| **Branch Routing** | *(config-gated, `[branch] route_enabled`)* | A `/*helios:branch=<name>*/` hint or a route plugin's `branch` answer moves the session to a branch database (PostgreSQL database, or `<db>@<branch>` on HeliosDB-Nano) at a request boundary |
| **Lag-Aware Routing** | `lag-routing` | Routes reads to replicas within `max_lag_bytes`, with timer-based (`ryw_window_ms`) and causal LSN read-your-writes (`causal_lsn = true`, `SET helios.min_lsn`, `/*helios:min_lsn=...*/`, and HMAC-authenticated `X-Helios-Commit-LSN` / `X-Helios-Min-LSN` gateway headers) |
| **Query Rewriter** | `query-rewriting` | Rule-based SQL transformation engine (`[query_rewrite]`) — table replacement, `WHERE` predicate injection, and `LIMIT` enforcement on both wire protocols and the gateways |
| **Query Analytics** | `query-analytics` | Real-time query fingerprinting and sortable statistics (`GET /analytics`, `/api/analytics?order_by=...`), slow-query ring buffer and optional log sink (`/api/analytics/slow`, `[analytics.slow_query]`), N+1 and burst pattern detection (`/api/analytics/patterns`, `[analytics.patterns]`), verb/intent breakdown (`/api/analytics/intents`), and `[analytics.sampling]` |
| **Schema & Vector Routing** | `schema-routing` | Routes analytical (OLAP) and vector similarity (`<->`, `<#>`, `<=>`, `<+>`) reads using background catalog discovery (`[schema_routing] discover`), node tags (`[[nodes]] tags = ["analytics", "vector"]`), `[schema_routing] analytics_node`, `[[schema_routing.tables]]`, and `[[schema_routing.rules]]`, with runtime inspection at `/api/schema_routing` (`/tables`, `/analyze`, `/refresh`) |

### Security & Access Control

| Module | Feature Flag | Description |
|--------|-------------|-------------|
| **Auth Proxy** | `auth-proxy` (`ldap-auth` for LDAP) | Authenticates clients via `passthrough`, `scram` (`auth_file`, core), `jwt` (`[auth.jwt]` JWKS/static keys), `oauth` (`[auth.oauth]` RFC 7662 introspection), `api_key` (`[auth.api_keys]` SHA-256 keys), `ldap` (`[auth.ldap]` search-then-bind), or `cert` (`[auth.cert]` mTLS leaf identity), with ordered `[[auth.role_map]]`, `tenant_claim` / `tenant_binding` (`off \| verify \| from_claim`), verified-credential SHA-256 caching, outbound backend TLS (`[tls] backend_tls_mode`), gateway `use_proxy_auth = true`, and the Authenticate plugin hook |
| **Rate Limiter** | `rate-limiting` | Token bucket per `user`, `client_ip`, `database`, `tenant` (`unknown_tenant_key`), or `global`, optional sliding window, per-bucket `max_concurrent` (`53400`), single-pass SQL cost estimation (`cost_estimation`, `[rate_limit.costs]`, `cost_hints = "raise_only"`), session priority cost multipliers (`[rate_limit.priority]`, `priority_by_user`, `SET helios.priority`), `on_limit = "reject" \| "queue" \| "throttle"`, `[[rate_limit.overrides]]`, and `GET /api/rate_limit` |
| **Circuit Breaker** | `circuit-breaker` | Per-node sliding-window failure detection (`failure_window_secs`), half-open recovery probes (`open_secs`, `half_open_max_probes`), configurable `trip_on_sqlstates`, rolling adaptive threshold (`adaptive_enabled`, `adaptive_sigma`), per-node `[[circuit_breaker.nodes]]`, and `GET/POST /api/circuit` (`open \| close \| reset`) |

### Multi-Tenancy & Extensibility

| Module | Feature Flag | Description |
|--------|-------------|-------------|
| **Multi-Tenancy** | `multi-tenancy` | Tenants identified from the startup packet (`identify_by`) or verified auth claims (`[auth] tenant_binding = "from_claim"`) and pinned for the session: row isolation (injected filters), or a schema, database or branch of their own (startup parameters rewritten); per-tenant client caps, active-query, replay and journal budgets, and pool caps (`pool_max_connections`, `pool_max_idle`) |
| **WASM Plugins** | `wasm-plugins` | Sandboxed WebAssembly plugin runtime: pre-query, route, post-query and authenticate hooks on both wire protocols, hot reload of the plugin directory (`hot_reload`, SIGHUP, `POST /plugins/reload`), signed `.tar.gz` artefacts, and per-call memory, time and fuel limits |
| **GraphQL Gateway** | `graphql-gateway` | GraphQL-to-SQL over `[[graphql_gateway.tables]]` with live PostgreSQL catalog introspection (`introspect`, `__schema` / `__type`, typed scalars, PK/FK nested relations), `$variables`, fragments, aliases, opt-in parameterized `INSERT`/`UPDATE`/`DELETE` mutations (`read_only = false`), shared `[cache]` integration (`cache_enabled`), and `use_proxy_auth` |
| **HTTP SQL Gateway** | *(config-gated, `[http_gateway]`)* | Neon-serverless-driver-compatible `POST /sql` with parameterized queries, shared `[cache]` integration (`cache_enabled`, `X-Helios-Cache`), causal LSN headers (`X-Helios-Commit-LSN` / `X-Helios-Min-LSN`), and `use_proxy_auth` |
| **MCP Agent Gateway** | *(config-gated, `[mcp]`)* | JSON-RPC 2.0 over HTTP for AI agents — `query`, `list_tables`, `explain`, `explain_route`, per-agent principals (`[[mcp.principals]]`, `[mcp] auth_token`, or `use_proxy_auth`), opt-in per-principal tool-result cache (`tool_cache_*`, `/api/mcp/cache`), opt-in PostgreSQL-backed agent memory tools (`memory_put`/`get`/`list`/`search`/`delete`), and governed branch sandbox tools (`branch_create`/`list`/`switch`/`drop` via `branch_tools_enabled` + `[[agent_contracts]] allow_branch_tools`) |

## Platform Tier

The platform tier builds on the connection-routing core with a hardened WASM plugin host, an operations and observability surface, first-party plugins, and infrastructure-as-code companion projects.

### Detection & Edge

| Module | Feature Flag | Description |
|--------|-------------|-------------|
| **Anomaly Detection** | `anomaly-detection` | In-process sliding-window detector: rate spikes (z-score vs. rolling EWMA), credential-stuffing bursts, six classes of SQL-injection patterns, and novel query shapes. Events stream over `GET /anomalies` — no external SIEM required |
| **Edge Mode** | `edge-proxy` | Cache-first geo/edge proxy. Each edge terminates reads against a local LRU+TTL+version cache; the home proxy broadcasts table-scoped invalidations on writes. Last-write-wins, no consensus |

#### Edge mode in action

A two-region edge cache in front of a **HeliosDB-Nano** origin: reads are answered locally at the edge, and a write through the home is pushed to every edge over SSE so the caches stay last-write-wins coherent — no TTL guesswork, no polling. The same proxy fronts any PostgreSQL-compatible database. **[▶ Watch on asciinema](https://asciinema.org/a/mmCddtdB0FSkTIIM)**

<p align="center">
  <a href="https://asciinema.org/a/mmCddtdB0FSkTIIM"><img src="docs/edge-proxy-demo.gif" alt="HeliosDB edge-proxy — coherent multi-region cache demo" width="820"></a>
</p>

### Programmable WASM Data-Plane

| Module | Feature Flag | Description |
|--------|-------------|-------------|
| **Plugin Host KV** | `wasm-plugins` | `env.kv_get` / `kv_set` / `kv_delete` host imports with per-plugin namespaced state that persists across hook invocations |
| **Plugin Host Crypto** | `wasm-plugins` | `env.sha256_hex` host import backed by the audited `sha2` crate — plugins compute real SHA-256 without embedding the algorithm |
| **Plugin Signatures** | `wasm-plugins` | Optional Ed25519 trust root: every loaded plugin requires a verifying signature (`.sig` sidecar or the artefact's `plugin.sig`); an artefact's `manifest.sig` binds its name, version and hooks (`require_signed_manifest`). Keys interoperate with `openssl` |
| **OCI Plugin Artefacts** | `wasm-plugins` | `.tar.gz` distribution format (`manifest.json` + `plugin.wasm` + optional `plugin.sig` / `manifest.sig`), loaded from `plugin_dir`; the loader validates the wasm SHA-256 against the manifest and refuses unknown entries, oversized content and plugins that could never run |
| **Plugin Route-Block** | `wasm-plugins` | `RouteResult::Block { reason }` ABI variant — a plugin can hard-reject a query, synthesising a PostgreSQL `ErrorResponse` + `ReadyForQuery` |
| **Plugin Trust Root Config** | `wasm-plugins` | `[plugins].trust_root` in `proxy.toml` (a directory of `*.pub` keys, one key file, or a hex key) attaches the signature verifier; when unset, signatures are not checked and startup warns |

### Admin Surface

| Module | Feature Flag | Description |
|--------|-------------|-------------|
| **Admin Web UI** | *(core)* | Single embedded HTML dashboard at `/` and `/ui`. Ten auto-refreshing panels: Nodes, Topology, Plugins, Anomalies, Edge Mode, Chaos Mode, Shadow Execution, Time-Travel Replay, SQL Console, and Traffic |
| **Admin REST** | *(core)* | Endpoints surfacing platform capabilities: `/topology`, `/api/switchover`, `/api/rate_limit`, `/api/circuit`, `/api/analytics/{slow,patterns,intents}`, `/api/schema_routing*`, `/api/route/explain`, `/plugins` (+`/plugins/files`, `POST /plugins/reload`), `/admin/kv/*` (plugin runtime KV), `/anomalies`, `/api/edge*`, `/api/chaos`, `/api/shadow`, `/api/replay`, raw Prometheus `/metrics/prometheus` (`?format=json`), and `/api/stats` (one versioned document for pollers). Operator and UI consume the same JSON |

### First-Party Plugins

Eight signed WASM plugins (shipped in the companion `HDB-HeliosDB-Proxy-Plugins` repo, loaded via `wasm-plugins`):

| Module | Description |
|--------|-------------|
| **cost-governor** | Per-tenant query cost budgets (minute / hour / day windows), tracked in the plugin KV namespace |
| **ai-classifier** | Detects LLM-generated SQL via `application_name` keywords and generated-by markers; extracts `agent_id` + `model_id` for downstream plugins |
| **token-budget** | Per-`(agent, model)` cost gating for AI traffic with sliding-window budgets |
| **llm-guardrail** | Refuses dangerous AI SQL: `DROP`/`TRUNCATE`, `DELETE`/`UPDATE` without `WHERE`, `SELECT` without `LIMIT` on large tables, missing tenant filter |
| **pgvector-router** | Routes pgvector top-K queries (`<->`, `<#>`, `<=>`) to a topology-tagged vector replica |
| **column-mask** | Per-role column masking via SQL rewriting (`SELECT ssn` → `SELECT mask_ssn(ssn) AS ssn`) |
| **audit-chain** | Hash-chained tamper-evident audit log using the `env.sha256_hex` host import |
| **residency-router** | Per-user data-residency routing by `helios.region`; blocks cross-region access with a proper PG error |

### Companion Projects

| Module | Description |
|--------|-------------|
| **`helios-plugin` CLI** | Ships with this crate (`cargo install heliosdb-proxy` installs it): `keygen`, `pack`, `sign`, `inspect`, `verify`, `install`, `list`, `new` — Ed25519 keys, signed `.tar.gz` artefacts in the proxy loader's trust-root format, and a plugin scaffold that builds and loads |
| **Kubernetes Operator** | CRDs for `HeliosProxy`, `PoolProfile`, `RoutingRule`, `AuditPolicy`, `TenantQuota`; reconciler renders ConfigMap + Deployment + Service and polls `/topology` for status. Available on request from [sales@heliosdb.com](mailto:sales@heliosdb.com); to deploy on Kubernetes without it, see the [Kubernetes deployment guide](https://heliosdb.com/docs/proxy/deployment/kubernetes/) |
| **Terraform Provider** | Five resources mirroring the operator CRDs (`heliosproxy_instance`, `_pool_profile`, `_routing_rule`, `_audit_policy`, `_tenant_quota`) |
| **Pulumi Provider** | Wraps the Terraform provider via `pulumi-terraform-bridge` — same five resources in TypeScript / Python / Go / .NET |

---

## Ecosystem

HeliosDB is maintained under the **HeliosDatabase** organization. The database
editions, SDKs, proxy data-plane, and MCP knowledge tooling are designed to work
together across the same family.

- **[HeliosDatabase/HeliosDB-SDKs](https://github.com/HeliosDatabase/HeliosDB-SDKs)** — Official client SDKs (Python, TypeScript, Rust, Go) + integrations (VS Code, n8n, Zapier, Make, Retool, AutoGen) + cross-platform CLI. Apache 2.0.
- **[HeliosDatabase/Any2HeliosDB](https://github.com/HeliosDatabase/Any2HeliosDB)** — Apache-2.0 `a2h` migration toolkit for moving Oracle, MySQL, PostgreSQL, and SQL Server into HeliosDB Nano/Lite/Full or stock PostgreSQL, with wizard setup, resumable loads, validation, CDC, and MCP support.
- **[HeliosDatabase/HeliosDB-Nano](https://github.com/HeliosDatabase/HeliosDB-Nano)** — Single-binary embedded database with PostgreSQL/MySQL wire compatibility, HNSW vector search, branching, time-travel, and MCP endpoint support. Apache 2.0.
- **[HeliosDB Lite](https://www.heliosdb.com/lite.html)** — Production self-hosted database with HeliosProxy + HeliosCore baked in. SSPL-1.0; source is not publicly released.
- **[HeliosDB Full](https://www.heliosdb.com/full.html)** — Distributed enterprise database with 14 native wire protocols. SSPL-1.0; source is not publicly released.
- **[HeliosDatabase/HeliosDB-Proxy](https://github.com/HeliosDatabase/HeliosDB-Proxy)** — Programmable Postgres data-plane (PgBouncer-style pooling + read/write routing + Transaction Replay + WASM plugins). Apache 2.0.
- **[HeliosDatabase/HeliosDB-Proxy-Plugins](https://github.com/HeliosDatabase/HeliosDB-Proxy-Plugins)** — Plugin interfaces and examples for extending HeliosProxy. Apache 2.0. The Kubernetes Operator, Terraform provider, and Pulumi provider are not publicly released; they are available on request from [sales@heliosdb.com](mailto:sales@heliosdb.com). For Kubernetes, see the public [Kubernetes deployment guide](https://heliosdb.com/docs/proxy/deployment/kubernetes/).

**[HeliosDatabase/HeliosDB-CodeKB-MCP](https://github.com/HeliosDatabase/HeliosDB-CodeKB-MCP)** provides an MCP server that turns HeliosDB codebases and docs into queryable technical knowledge for Claude Code, Codex, and other MCP clients.

---

## Quick Start

### Connect to a PostgreSQL Cluster

```bash
# Validate proxy.toml offline before starting (exit 0 = valid, 1 = warnings under --strict, 2 = invalid)
heliosdb-proxy check --config proxy.toml --strict

# Start the proxy
heliosdb-proxy --config proxy.toml
```

```toml
# Top-level keys — there is no [proxy] table (ProxyConfig reads these at the
# document root; a wrapping section would be silently ignored).
#
# Values support environment-variable substitution: `${NAME}` expands to the
# env var (error if unset) and `${NAME:-default}` falls back to a literal
# default when unset — e.g. listen_address = "0.0.0.0:${PORT:-6432}".
listen_address = "0.0.0.0:6432"
# Admin API is loopback-only by default. To expose it off-loopback, set an
# admin_token (recommended) or admin_allow_insecure = true.
admin_address = "127.0.0.1:9090"

# Pooling mode lives in [pool_mode] (mode = session | transaction | statement),
# NOT [pool]. [pool] holds the per-node caps and connection timeouts.
[pool_mode]
mode = "transaction"
idle_timeout_secs = 300   # close a parked backend connection idle this long

[pool]
max_connections = 100     # backend connections per node, in use and parked (0 = unlimited)

[load_balancer]
# Field is read_strategy: round_robin | weighted_round_robin |
# least_connections | latency_based | random.
read_strategy = "least_connections"
read_write_split = true

[health]
check_interval_secs = 5
check_query = "SELECT 1"
failure_threshold = 3

[[nodes]]
host = "pg-primary.internal"
port = 5432
role = "primary"

# Node fields: host, port, http_port, role, weight, enabled, name,
# max_connections, synchronous, tags (e.g. ["analytics", "vector"]).
[[nodes]]
host = "pg-standby-1.internal"
port = 5432
role = "standby"

[[nodes]]
host = "pg-standby-2.internal"
port = 5432
role = "standby"
```

### Connect Your Application

```bash
# HeliosProxy is transparent — use any PostgreSQL client
psql -h localhost -p 6432 -U myapp -d mydb

# Or set DATABASE_URL
export DATABASE_URL="postgres://myapp:password@localhost:6432/mydb"
```

---

## Feature Flags

| Feature | Default | Description |
|---------|---------|-------------|
| `pool-modes` | Yes | Session, Transaction, and Statement connection pooling (`[pool]`, `[pool_mode]`, `multiplex_session_settings`) |
| `ha-tr` | n/a | **Deprecated no-op.** Transaction Replay ships in the default build and is toggled by `tr_enabled` in `proxy.toml` — see the Transaction Replay row above |
| `query-cache` | No | L1/L2/L3 multi-tier query result caching, catalog dependency resolution (`dependency_resolution = "catalog"`), `single_flight`, and `logical` invalidation |
| `routing-hints` | No | SQL comment-based query routing hints (`/*helios:route=primary\|standby\|vector*/`, `min_lsn=`, `consistency=`) |
| `lag-routing` | No | Replica lag-aware routing (`max_lag_bytes`) with timer and causal-LSN read-your-writes (`causal_lsn`) |
| `rate-limiting` | No | Token bucket (`user`/`client_ip`/`database`/`tenant`/`global`), SQL cost estimation, priority multipliers, `reject`/`queue`/`throttle`, and concurrency limiting |
| `circuit-breaker` | No | Per-node sliding-window and rolling adaptive circuit breaker (`trip_on_sqlstates`, `GET/POST /api/circuit`) |
| `query-analytics` | No | Query fingerprinting, slow-query log, N+1/burst pattern detection, and intent breakdown (`/api/analytics*`) |
| `multi-tenancy` | No | Tenant identification, row/schema/database/branch isolation, and per-tenant client/query/replay/journal/pool caps |
| `auth-proxy` | No | Zero-trust client authentication (`jwt`, `oauth`, `api_key`, `cert`), role mapping (`[[auth.role_map]]`), `tenant_binding`, gateway `use_proxy_auth`, and the Authenticate plugin hook (`scram` and `passthrough` are in core) |
| `query-rewriting` | No | Rule-based SQL query transformation (`[query_rewrite]`) |
| `wasm-plugins` | No | Sandboxed WASM plugin runtime with signed artefacts and hot reload |
| `graphql-gateway` | No | GraphQL-to-SQL gateway with live catalog introspection (`introspect`), `$variables`, fragments, opt-in mutations (`read_only = false`), and `[cache]` integration |
| `schema-routing` | No | Catalog-driven OLAP and vector similarity routing (`[schema_routing]`, `[[nodes]] tags`, `/api/schema_routing*`) |
| `distribcache` | No | Experimental in-tree library module (`src/distribcache`) for distributed cache tiers. Compiling it in only makes the module available to library consumers — it is **not** wired into the proxy request path and has no `proxy.toml` section |
| `anomaly-detection` | No | In-process anomaly detection (rate spikes, credential stuffing, SQLi heuristics, novel queries) |
| `edge-proxy` | No | Cache-first edge / geo proxy mode with last-write-wins TTL coherence |
| `postgres-topology` | No | PostgreSQL primary discovery via `pg_is_in_recovery()` or Patroni REST API (`[topology]`) |
| `heliosdb-topology` | No | HeliosDB native topology adapter (library API, usable inside the HeliosDB-Lite workspace; not selectable by the standalone daemon) |
| `observability` | No | Reserved no-op. It does not pull any dependency or wire any metrics/tracing; `/metrics` and `/metrics/prometheus` are always available regardless of this flag |
| `ldap-auth` | No | LDAP directory authentication (`[auth] mode = "ldap"`, `[auth.ldap]`, search + bind via `ldap3`; implies `auth-proxy`) |
| `all-features` | No | Enables all proxy features (choose a topology provider separately) |
| `msrv-features` | No | MSRV verification bundle — `all-features` minus `wasm-plugins` and `ldap-auth` so the Rust 1.86 `cargo check` step compiles in reasonable time |

### Build Examples

```bash
# Default — connection pooling only
cargo build --release

# Production — all features with PostgreSQL topology
cargo build --release --features "all-features,postgres-topology"

# Lightweight — pooling only (Transaction Replay is always in the default build)
cargo build --release --features "pool-modes"

# With HeliosDB integration
cargo build --release --features "all-features,heliosdb-topology"
```

---

## Topology Providers

HeliosProxy supports pluggable topology discovery for automatic primary tracking.
By default the daemon does not promote databases or fence failed primaries. A database HA
manager must do that first (or opt in to the single-proxy `[auto_promote]` described in
[docs/configuration.md](docs/configuration.md)); `[topology] provider = "postgres"` or `"patroni"` then tracks the
writable primary (requires `postgres-topology`); reads then go to the other healthy nodes,
whatever their configured role. Static topology uses configured roles.
`[ha] auto_failover` is unsupported and rejected at startup. See
[deployment and promotion setup](docs/topology-providers.md).

For a minimal configuration, copy [config/proxy.minimal.toml](config/proxy.minimal.toml).
Omitted settings use documented defaults; each backend still requires `host` and `role`.
CLI-only deployments can set `--admin-token <TOKEN>` for remote admin access.

### PostgreSQL (`postgres-topology`)

Polls `pg_is_in_recovery()` on each configured node to detect the current primary. Compatible with any PostgreSQL HA solution:

- **Native streaming replication** — standard PostgreSQL primary/standby
- **Patroni** — automatic failover with etcd/ZooKeeper
- **pg_auto_failover** — Citus-managed automatic failover
- **Stolon** — cloud-native PostgreSQL HA
- **AWS RDS / Aurora** — managed PostgreSQL

### HeliosDB (`heliosdb-topology`)

Configure `[topology] provider = "heliosdb"` (compiled with `--features heliosdb-topology`) to discover primary and shard topology directly from HeliosDB-Nano / Full nodes (`hdb_*` / primary probes), alongside the push-event adapter for embedded deployments. See [docs/topology-providers.md](docs/topology-providers.md).

### Manual / library API

Library users can update `PrimaryTracker` programmatically. The daemon admin API
has no generic promote/set-primary endpoint. With static topology, update the
configured node roles after database promotion and restart; for automatic tracking
use a supported authoritative topology provider.

---

## Admin API

```bash
# Cluster health
curl http://localhost:9090/health

# Kubernetes-style probe aliases (token-exempt, always routed):
#   /healthz -> liveness, /livez -> liveness, /readyz -> readiness (200/503)
curl http://localhost:9090/healthz
curl http://localhost:9090/readyz

# Node status and replication lag
curl http://localhost:9090/nodes

# Connection pool metrics (per node: active, idle, waiting, opened, closed)
curl http://localhost:9090/pools
curl http://localhost:9090/metrics

# Force a node unhealthy to exercise failover (chaos/fault injection).
# Actions: force_unhealthy | restore | reset; the node field is target_node.
curl -X POST http://localhost:9090/api/chaos -d '{"action":"force_unhealthy","target_node":"pg-primary.internal:5432"}'

# Take a node out of rotation for maintenance
curl -X POST http://localhost:9090/nodes/pg-standby-async.internal:5432/disable
```

> Failover is automatic: a backend that fails a query is demoted within ~1
> query and the next query reroutes. There is no `/failover` endpoint. Graceful
> whole-proxy drain is triggered by a signal, not an HTTP call: `SIGTERM` / `SIGINT`
> to shut down, `SIGUSR2` for a binary handoff.

### Platform endpoints

```bash
# Cluster topology for external controllers (currentPrimary, healthy/unhealthy nodes)
curl http://localhost:9090/topology

# Loaded WASM plugins with invocation + error counts; each plugin file's state; rescan now
curl http://localhost:9090/plugins
curl http://localhost:9090/plugins/files
curl -X POST http://localhost:9090/plugins/reload

# One versioned stats document (schema_version 1) and raw Prometheus exposition
curl http://localhost:9090/api/stats
curl http://localhost:9090/metrics/prometheus

# Planned switchover hold gate and non-executing route explain
curl -X POST http://localhost:9090/api/switchover -d '{"action":"hold"}'
curl -X POST http://localhost:9090/api/switchover -d '{"action":"release"}'
curl -X POST http://localhost:9090/api/route/explain -d '{"sql":"SELECT * FROM embeddings ORDER BY vec <=> $1 LIMIT 10"}'

# Recent anomaly events (rate spikes, credential bursts, SQLi patterns, novel queries)
curl http://localhost:9090/anomalies?limit=50

# Chaos engineering — fault injection to validate the failover path
curl -X POST http://localhost:9090/api/chaos -d '{"action":"force_unhealthy","target_node":"pg-primary.internal:5432"}'

# Shadow execution — run a query against source + shadow backends and diff results.
# Body requires sql plus source_host/source_port and shadow_host/shadow_port.
curl -X POST http://localhost:9090/api/shadow \
  -d '{"sql":"SELECT count(*) FROM orders","source_host":"pg-primary.internal","source_port":5432,"shadow_host":"pg-new.internal","shadow_port":5432}'

# Time-travel replay — replay a journal window against a target backend.
# Requires an RFC-3339 window (from/to) and the target host+port; credentials
# are optional (falls back to the startup template when omitted).
curl -X POST http://localhost:9090/api/replay \
  -d '{"from":"2026-07-09T00:00:00Z","to":"2026-07-09T01:00:00Z","target_host":"staging.internal","target_port":5432}'

# Edge mode — cache stats, edge registration, invalidation broadcast
curl http://localhost:9090/api/edge

# Edge invalidation stream — edges subscribe here for a live SSE push of
# table-scoped invalidations from the home proxy
curl -N "http://localhost:9090/api/edge/subscribe?edge_id=e1&region=us-east"
```

The embedded admin Web UI exposes all of the above at `/` and `/ui`.

---

## Deployment

### Standalone Binary

```bash
cargo install heliosdb-proxy --locked
heliosdb-proxy --config /etc/heliosproxy/proxy.toml
```

Prebuilt binaries for Linux and macOS (x86_64, aarch64; built with
`all-features,postgres-topology`) are attached to each
[GitHub release](https://github.com/HeliosDatabase/HeliosDB-Proxy/releases). On SIGTERM
the proxy drains for up to `shutdown_drain_timeout_secs` (60 s by default): give your
service manager at least that long before it kills the process.

### Docker

```dockerfile
FROM rust:1.86 AS builder
WORKDIR /app
COPY . .
RUN cargo build --release --features "all-features,postgres-topology"

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=builder /app/target/release/heliosdb-proxy /usr/local/bin/
ENTRYPOINT ["heliosdb-proxy"]
```

```bash
docker run -v /etc/heliosproxy:/config heliosdb-proxy --config /config/proxy.toml

# or the published image (all-features,postgres-topology); allow the drain on stop
docker run --stop-timeout 70 -v /etc/heliosproxy:/config \
  ghcr.io/heliosdatabase/hdb-heliosdb-proxy:3.3.0 --config /config/proxy.toml
```

### Kubernetes Sidecar

Deploy as a sidecar container for minimal latency between your application and the proxy:

```yaml
containers:
  - name: app
    image: myapp:latest
    env:
      - name: DATABASE_URL
        value: "postgres://user:pass@localhost:6432/mydb"
  - name: heliosproxy
    image: ghcr.io/heliosdatabase/hdb-heliosdb-proxy:3.3.0
    args: ["--config", "/config/proxy.toml"]
    ports:
      - containerPort: 6432
      - containerPort: 9090
```

---

## Benchmarks

A proxy sits in the data path, so on a raw single-query throughput contest a
direct connection wins — that is expected. HeliosProxy's value is what a direct
connection cannot do: multiplex many client connections onto a small, bounded
backend pool, serve repeated reads from cache, and fail over transparently.

Measured on this project's evidence host (PG 18.4, `pgbench -S`, see
[`docs/perf-2026-07/README.md`](docs/perf-2026-07/README.md) for full tables and
conditions):

| What the proxy buys you | Result |
|---|---|
| Backend-connection fan-in | 32 bursty clients served by ~35 backend connections (session/transaction pooling) |
| Transaction-pooling throughput after conditional reset (G2c) | +48% at 16 clients, +31% at 64 clients vs always-reset |
| Idle-relay Flush latency (G3b) | 202 ms → 0.8 ms |
| Cached read | served by the proxy without running the read on the backend; the backend settings proof costs one `SHOW ALL` per connection per `proof_ttl_ms` (see [docs/configuration.md](docs/configuration.md#query-cache-cache)) |
| Failover | automatic — a failing backend is demoted within ~1 query and the next query reroutes |

Raw scalability (direct vs proxy tps at 1/4/16/64 clients) is tabulated in the
perf report; the proxy trades some peak tps for connection efficiency and the
features above. Reproduce with `scripts/regress/bench-scalability.sh`.

---

## License

Apache-2.0 (Apache License, Version 2.0).
