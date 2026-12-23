# HeliosProxy Frequently Asked Questions (`v3.4.0`)

Direct, technical answers grounded in the `heliosdb-proxy` `v3.4.0` codebase, HA chaos lab runs, and `2026-12` benchmark archives.

---

## 1. What is HeliosProxy (`heliosdb-proxy`)?

HeliosProxy is a single Apache-2.0 Rust binary implementing the PostgreSQL wire protocol (`v3.0` and PostgreSQL 18 `v3.2`) that replaces separate connection poolers, Layer-4 read/write routers, and sidecar gateways. It unifies session/transaction/statement pooling, `0-RTT` Row-Level Security (`SET ROLE` / `app.tenant_id`) multiplexing, failover-safe Transaction Replay, exact WAL LSN causal read-your-writes, coordinator-free 1-hop `16,384`-slot sharding, `pg_depend`-verified caching, zero-trust auth, WASM plugins, and HTTP `/sql`, GraphQL, and MCP gateways without application changes.

- See [README](../README.md), [`llms.txt`](../llms.txt), and [Configuration Reference](configuration.md).

## 2. How does HeliosProxy compare to PgBouncer, HAProxy, and Pgpool-II?

PgBouncer is a minimal single-primary C pooler, HAProxy is a SQL-blind Layer-4 TCP forwarder, and Pgpool-II runs pre-forked processes per connection with memory caching. HeliosProxy runs an async Tokio pipeline that keeps connections and eligible open transactions alive across primary failovers (`tr_mode`), multiplexes `SET ROLE` / RLS GUCs at zero extra round trips, offloads causal WAL-LSN reads on a single port, and optionally shards tables across vanilla PostgreSQL or HeliosDB-Nano without C extensions.

- See the [Master Comparison Matrix](comparisons.md) and focused 1-v-1 guides under [`docs/comparisons/`](comparisons/README.md).

## 3. How does failover-safe Transaction Replay (`tr_mode`) work, and can it duplicate a committed write?

Transaction Replay records open-transaction session `SET` changes, statements, and bounded response digests so interrupted sessions re-home onto the promoted primary (`[topology] provider = "postgres" | "patroni" | "heliosdb"`), restore session state, and re-execute safely under one deadline. It never retries an ambiguous `COMMIT` whose acknowledgement was lost (`SQLSTATE 08007`), rolls back with `40001` if any replayed response row digest diverges, never replays `SERIALIZABLE` or `REPEATABLE READ` blocks, and fails closed (`08006`) for cursors, temp tables, `LISTEN`, or advisory locks.

- Verified in [HA lab results](ha-lab-results.md): `promote-under-load` (`2,452 / 2,454` committed) and `stop-old-primary` split-brain drills (`2,367 / 2,371` committed) recorded **`0` lost, `0` phantom, and `0` unknown** transactions (`0` writes acknowledged on returned unfenced old primaries).
- See [Transaction Replay](transaction-replay.md) and [Failover Transaction Replay Recipe](recipes/failover-transaction-replay.md).

## 4. Can HeliosProxy pool PostgreSQL Row-Level Security (`SET ROLE` / `SET app.tenant_id`) in transaction mode without session pinning?

Yes: setting `[pool_mode] multiplex_session_settings = true` hashes each client's active session `SET`, `RESET`, `SET ROLE`, and custom RLS GUCs (such as `app.tenant_id`) into a 256-bit SHA-256 `guc_digest`. Waiting transactions match directly to idle backend sockets carrying the exact `guc_digest` — eliminating `DISCARD ALL` reset round trips (`0-RTT` on hit) without permanently pinning sessions like PgBouncer or AWS RDS Proxy.

- Pair with `prepared_statement_mode = "track"` and optional `skip_clean_reset = true`; see [RLS Transaction Pooling Recipe](recipes/rls-transaction-pooling.md) and [`examples/builders/nextjs-jwt-rls-pooling/`](../examples/builders/nextjs-jwt-rls-pooling/README.md).

## 5. How does exact WAL LSN causal read-your-writes (`causal_lsn`) avoid stale replica reads?

Instead of relying on wall-clock lag timers, `[lag_routing] causal_lsn = true` tracks the primary's WAL commit LSN alongside each standby's `replay_lsn` and routes subsequent session reads to standbys only when `replay_lsn >= min_lsn`. Across stateless HTTP `/sql`, GraphQL, MCP, and multi-proxy `[fleet]` deployments, HeliosProxy emits HMAC-SHA256 `X-Helios-Commit-LSN` tokens and honors `X-Helios-Min-LSN` / `SET helios.min_lsn` causality watermarks.

- **Important invariant:** credentialed health probes (`[health] user = "postgres"`) are required so WAL LSN sampling runs; otherwise `heliosdb-proxy check --strict` flags the missing user. See [Causal Read Replicas Recipe](recipes/causal-read-replicas.md).

## 6. Can HeliosProxy horizontally shard vanilla PostgreSQL `14–18` or Amazon RDS without Citus?

Yes: enabling `[sharding]` runs coordinator-free 1-hop routing across `16,384` slots (`hdb_slot_v1`, `pg_hash`, `list`, `range`, `schema`, and `tenant`) in the wire proxy with zero C extensions required on PostgreSQL `14–18`, Amazon RDS/Aurora, Cloud SQL, or HeliosDB-Nano `v5.x`. It supports parallel Extended Protocol (`-M prepared`) `SHARD REFERENCE` fan-out, streaming `COPY FROM STDIN` splits, columnless `INSERT`/`COPY` schema resolution, `KeyFamily::Auto`, `SET helios.tenant` read+write pinning, durable CRC32+`fsync` SQL 2PC or `auto_1pc_nano`, and per-shard physical standby read offload.

- On 3 HeliosDB-Nano `v5.0.0` primaries in [2026-12 benchmarks](benchmarks/top-arena-durability-parity-2026-12.md), HeliosProxy reached **`9,240.15 TPS`** on 1-hop `-M prepared` OLTP (`c=64`), **`3,919.78 TPS`** on multi-shard `tpcb-like -M prepared`, and **`100.0%` (`35,295 / 35,295`)** physical standby read offload with `0` failed transactions.
- See [Sharding Guide](sharding.md) and [Shard Postgres Without Citus Recipe](recipes/shard-postgres-without-citus.md).

## 7. What verified production-hardening, failover, and benchmark proof exists for `v3.4.0`?

Every `HeliosProxy v3.4.0` release enforces crate-wide `#![forbid(unsafe_code)]` and passes `3,537` automated Rust tests (`3,419` unit tests in `src/`, `107` integration, config, hygiene, DST, fuzz, E2E, and WASM runtime tests in `tests/`, plus `11` binary tests) alongside `124 / 124` live container checks across `13` PostgreSQL-wire engines and `11 / 11` live `oads-tck` checks (`--features oads`). In addition, the PostgreSQL 18.4 HA chaos suite and the `27`-run `2026-12` durability-parity arena both completed with **`0` failed, lost, or phantom transactions**.

- Key Criterion hot-path medians ([`benches/BASELINE.md`](../benches/BASELINE.md) & `3.2.0`): `293.4 ns` extended cache namespace planning, `904.6–1,026.9 ns` extended L2/L1 hits, `327.1 ns` uncompressed 64 KiB L2 hit, `136.7 ns` transaction journal append, and `~395 ns` `McpToolCache` hit.
- Machine-readable JSON dataset: [`docs/benchmarks/summary.json`](benchmarks/summary.json).

## 8. Why are TLS, authentication, query caching, and agent contracts opt-in by default?

HeliosProxy follows a zero-hardcoded-secret opt-in security design: no default passwords, JWT secrets, API keys, or TLS private keys ship in binaries or config defaults. Every production deployment explicitly configures `[tls]`, `[auth]` (`scram`, `jwt`, `oauth`, `api_key`, `ldap`, `cert`), `admin_token`, and `[[agent_contracts]]`, and non-loopback Admin, HTTP `/sql`, GraphQL, and MCP listeners **fail closed at startup** unless authenticated.

- Query caching (`[cache]`) is likewise opt-in and fail-closed on non-scalar results unless `[cache] trust_backend_read_effects = true` is explicitly set.
- Validate any config offline before deployment with `heliosdb-proxy check --strict -c proxy.toml` (exits `0` clean, `1` on strict warnings/errors).

## 9. How does the query cache avoid serving stale views or leaking RLS/tenant data?

Every cached read key includes normalized SQL, startup parameters, tenant/user context, and a streaming `SHOW ALL` connection-settings proof (`search_path`, `timezone`, etc.) so differing session GUCs cannot collide. When `dependency_resolution = "catalog"`, HeliosProxy inspects `pg_rewrite`, `pg_depend`, `pg_policy`, and `pg_inherits` across a 64-stripe dependency map to invalidate affected views, RLS-protected tables, and partitions on writes — plus supports `pgoutput` logical WAL CDC (`invalidation_source = "logical"`) and SSE edge coherence (`[edge]`).

- System catalogs (`pg_*`, `information_schema`, `crdb_internal`, `yb_*`, `helios_*`, `heliosdb_*`) and temporal queries (`AS OF` / `VERSIONS BETWEEN`) are never cached.

## 10. How does the sandboxed WASM plugin runtime work, and do I need a WASM toolchain?

You do **not** need `wasm32-unknown-unknown` installed to build or run HeliosProxy (`--features all-features` runs Wasmtime natively on host `x86_64`/`aarch64`). Operators load prebuilt `.wasm` modules or signed `.tar.gz` bundles (created with the included `helios-plugin` CLI) implementing `authenticate`, `pre_query`, `route`, or `post_query` hooks inside per-call Wasmtime sandboxes bounded by `memory_limit_mb`, `timeout_ms`, optional fuel metering, and Ed25519 signature verification (`trust_root`).

- See [Feature Flags — WASM Plugins](feature-flags.md#wasm-plugins----wasm-plugin-system) and [`examples/starters/wasm-plugin-starter/`](../examples/starters/wasm-plugin-starter/README.md).

## 11. How do AI agents and serverless apps connect through HeliosProxy?

AI builders and edge runtimes connect with zero separate sidecars using built-in `[http_gateway]` (`@neondatabase/serverless`-compatible `POST /sql` with HMAC causal LSN headers), `[graphql_gateway]` (`__schema` catalog introspection + parameterized mutations), or `[mcp]` (`POST /` JSON-RPC 2.0 exposing **13 contract-governed tools**). Every MCP tool call is checked by `[[agent_contracts]]` (`read_only`, `allowed_verbs`, `allowed_tables`, `require_limit`, `max_rows`) and can spin up isolated PostgreSQL (`CREATE DATABASE ... TEMPLATE`) or HeliosDB-Nano (`CREATE DATABASE BRANCH`) sandboxes via `branch_*`.

- See [`server.json`](../server.json), [`smithery.yaml`](../smithery.yaml), [Governed Postgres MCP Recipe](recipes/governed-postgres-mcp.md), and [`examples/starters/ai-agent-governance/`](../examples/starters/ai-agent-governance/README.md).

## 12. Which PostgreSQL versions and wire-compatible databases are live-tested?

HeliosProxy's automated CI and live container compatibility harness (`tests/integration/engine_compat_matrix.py`, `124/124` passing checks) verifies **13 PostgreSQL-wire engines**: PostgreSQL `14`, `15`, `16`, `17`, and `18` (wire `v3.0` + `v3.2`), `HeliosDB-Nano 4.42+ / v5.0`, `HeliosDB-Lite 2.0`, 3-node `CockroachDB v24.3.2`, `YugabyteDB 2024.2.1.0`, `Citus 13.0.1`, `PgBouncer` transaction pooler, `CrateDB 6.5.2`, and `QuestDB 8.2.1`, as well as Amazon RDS/Aurora and Patroni REST topologies.

- See [Supported Backends & Compatibility Matrix](compatibility.md).

## 13. How do I install, validate, and upgrade HeliosProxy with zero dropped connections?

Install prebuilt SHA-256-verified tarballs from [GitHub Releases](https://github.com/HeliosDatabase/HeliosDB-Proxy/releases) (`linux/macos` `x86_64`/`aarch64`), run `ghcr.io/heliosdatabase/hdb-heliosdb-proxy:3.4.0`, or run `cargo install heliosdb-proxy --locked` (`--features "all-features,postgres-topology"` for the full gateway/sharding/plugin stack). Before reloading or deploying, validate configs offline with `heliosdb-proxy check --strict -c proxy.toml`, apply live config reloads via `SIGHUP` (including zero-downtime TLS certificate rotation), and perform zero-drop binary upgrades via `SIGUSR2` (`SO_REUSEPORT` listener handoff with graceful session drain).

- See [Standalone Deployment](deployment/standalone.md), [Docker](deployment/docker.md), and [Kubernetes](deployment/kubernetes.md).

## 14. When should I NOT choose HeliosProxy?

Choose a simpler or more specialized alternative when your architecture falls outside HeliosProxy's scope:

- **Ultra-minimal (`<2 MB` RAM) single-primary pooling only:** Choose **PgBouncer** if you have zero read/write split, no `SET ROLE` RLS multiplexing, and no need for failover replay or gateways ([comparison](comparisons/heliosproxy-vs-pgbouncer.md)).
- **Leader election, Raft/etcd consensus & STONITH fencing:** HeliosProxy tracks promotions (`postgres`, `patroni`, `heliosdb`) and does **not** run consensus storage or shoot-the-other-node-in-the-head fencing — pair it *with* **Patroni**, CloudNativePG, or AWS RDS rather than replacing them.
- **Arbitrary cross-shard distributed `JOIN`s & distributed PL/pgSQL:** Choose **Citus** when your queries cannot align on a colocation shard key or reference tables and require an in-engine distributed PostgreSQL query planner ([comparison](comparisons.md#heliosproxy-vs-citus)).
- **Non-PostgreSQL protocols (MySQL / Redis / gRPC):** Choose **ProxySQL** for MySQL/MariaDB fleets ([comparison](comparisons/heliosproxy-vs-proxysql.md)) or **HAProxy** for protocol-agnostic Layer-4/HTTP load balancing.
