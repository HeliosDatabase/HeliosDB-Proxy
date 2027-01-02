# HeliosProxy Frequently Asked Questions (`v4.2.0`)

Direct, technical answers grounded in the `heliosdb-proxy` `v4.2.0` codebase, HA chaos lab runs, and `2026-12` / `2027-01` benchmark archives. Every measurement names the version it was made with.

---

## 1. What is HeliosProxy (`heliosdb-proxy`)?

HeliosProxy is a single Apache-2.0 Rust binary implementing the PostgreSQL wire protocol (`v3.0` and PostgreSQL 18 `v3.2`) that replaces separate connection poolers, Layer-4 read/write routers, and sidecar gateways. It unifies session/transaction/statement pooling, Row-Level Security (`SET ROLE` / `app.tenant_id`) multiplexing, failover-safe Transaction Replay, exact WAL LSN causal read-your-writes, coordinator-free 1-hop `16,384`-slot sharding, `pg_depend`-verified caching, zero-trust auth, WASM plugins, and HTTP `/sql`, GraphQL, and MCP gateways without application changes.

- See [README](../README.md), [`llms.txt`](../llms.txt), and [Configuration Reference](configuration.md).

## 2. How does HeliosProxy compare to PgBouncer, HAProxy, and Pgpool-II?

PgBouncer is a minimal single-primary C pooler, HAProxy is a SQL-blind Layer-4 TCP forwarder, and Pgpool-II runs pre-forked processes per connection with memory caching. HeliosProxy runs an async Tokio pipeline that keeps connections and eligible open transactions alive across primary failovers (`tr_mode`), multiplexes `SET ROLE` / RLS GUCs at zero extra round trips, offloads causal WAL-LSN reads on a single port, and optionally shards tables across vanilla PostgreSQL or HeliosDB-Nano without C extensions.

- See the [Master Comparison Matrix](comparisons.md) and focused 1-v-1 guides under [`docs/comparisons/`](comparisons/README.md).

## 3. How does failover-safe Transaction Replay (`tr_mode`) work, and can it duplicate a committed write?

Transaction Replay records open-transaction session `SET` changes, statements, and bounded response digests so interrupted sessions re-home onto the promoted primary (`[topology] provider = "postgres" | "patroni" | "heliosdb"`), restore session state, and re-execute safely under one deadline. It never retries an ambiguous `COMMIT` whose acknowledgement was lost (`SQLSTATE 08007`), rolls back with `40001` if any replayed response row digest diverges, never replays `SERIALIZABLE` or `REPEATABLE READ` blocks, and by default fails closed (`08006`) for cursors, temp tables, `LISTEN`, or advisory locks.

- Measured in the [HA lab](ha-lab-results.md) on 13 October 2026 with a pre-release build of `2.1.0`: `promote-under-load` (`2,452 / 2,454` committed) and `stop-old-primary` split-brain drills (`2,367 / 2,371` committed) recorded **`0` lost, `0` phantom, and `0` unknown** transactions (`0` writes acknowledged on returned unfenced old primaries).
- See [Transaction Replay](transaction-replay.md) and [Failover Transaction Replay Recipe](recipes/failover-transaction-replay.md).

## 4. Can HeliosProxy pool PostgreSQL Row-Level Security (`SET ROLE` / `SET app.tenant_id`) in transaction mode without session pinning?

Yes: setting `[pool_mode] multiplex_session_settings = true` hashes each client's active session `SET`, `RESET`, `SET ROLE`, and custom RLS GUCs (such as `app.tenant_id`) into a 256-bit SHA-256 `guc_digest`. A transaction takes an idle backend connection with the same `guc_digest` if there is one; otherwise the proxy sends the settings to another connection first. Sessions are not pinned. A matching connection needs no extra round trip, but only connections that served simple-protocol statements keep their settings: after a prepared statement a connection is reset with `DISCARD ALL` and gets the settings again.

- Pair with `prepared_statement_mode = "track"` and optional `skip_clean_reset = true`; see [RLS Transaction Pooling Recipe](recipes/rls-transaction-pooling.md) and [`examples/builders/nextjs-jwt-rls-pooling/`](../examples/builders/nextjs-jwt-rls-pooling/README.md).

## 5. How does exact WAL LSN causal read-your-writes (`causal_lsn`) avoid stale replica reads?

Instead of relying on wall-clock lag timers, `[lag_routing] causal_lsn = true` tracks the primary's WAL commit LSN alongside each standby's `replay_lsn` and routes subsequent session reads to standbys only when `replay_lsn >= min_lsn`. Across stateless HTTP `/sql`, GraphQL, MCP, and multi-proxy `[fleet]` deployments, HeliosProxy emits HMAC-SHA256 `X-Helios-Commit-LSN` tokens and honors `X-Helios-Min-LSN` / `SET helios.min_lsn` causality watermarks.

- **Important invariant:** credentialed health probes (`[health] user = "postgres"`) are required so WAL LSN sampling runs; otherwise `heliosdb-proxy check --strict` flags the missing user. See [Causal Read Replicas Recipe](recipes/causal-read-replicas.md).

## 6. Can HeliosProxy horizontally shard vanilla PostgreSQL `14–18` or Amazon RDS without Citus?

Yes: enabling `[sharding]` runs coordinator-free 1-hop routing across `16,384` slots (`hdb_slot_v1`, `pg_hash`, `list`, `range`, `schema`, and `tenant`) in the wire proxy with zero C extensions required on PostgreSQL `14–18`, Amazon RDS/Aurora, Cloud SQL, or HeliosDB-Nano `v5.x`. It supports parallel Extended Protocol (`-M prepared`) `SHARD REFERENCE` fan-out, `COPY FROM STDIN` splits, columnless `INSERT`/`COPY` schema resolution, `KeyFamily::Auto`, `SET helios.tenant` read+write pinning, durable CRC32+`fsync` SQL 2PC or `auto_1pc_nano`, and per-shard physical standby read offload. The proxy routes a statement by its text and does not evaluate conditions: read the [limits](sharding.md#limits) first.

- On 3 HeliosDB-Nano `v5.0.0` primaries in [2026-12 benchmarks](benchmarks/top-arena-durability-parity-2026-12.md), HeliosProxy `3.3.1` reached **`9,240.15 TPS`** on 1-hop `-M prepared` OLTP (`c=64`), **`3,919.78 TPS`** on multi-shard `tpcb-like -M prepared`, and **`100.0%` (`35,295 / 35,295`)** physical standby read offload with `0` failed transactions.
- See [Sharding Guide](sharding.md) and [Shard Postgres Without Citus Recipe](recipes/shard-postgres-without-citus.md).

## 7. Which tests, failover runs, and benchmarks exist for `v4.2.0`?

`v4.2.0` adds fail-closed per-tenant (`[[multi_tenancy.tenant_settings]]`) and per-route (`[[pool_mode.overrides]]`) `reset_on_owner_change` / `skip_clean_reset` overrides with physically disjoint `\0rp=1..3` pool buckets (live-verified on both PostgreSQL `18.4` and HeliosDB-Nano `5.6.1`), scheduled & release live PG/Nano CI (`.github/workflows/live-sharding-ha.yml`), and the containerized 6-driver & ORM proof harness (`scripts/regress/drivers-orm-matrix.sh`: `psycopg 3`, `asyncpg`, `pgx/v5`, `pgjdbc`, Prisma, Drizzle; [`docs/drivers-and-orms.md`](drivers-and-orms.md), [`docs/releases/4.2.0.md`](releases/4.2.0.md)). Prior `v4.1.0` builds on `v4.0.0` with a dedicated `"hdb-2pc-journal"` writer thread (configurable group commit, piggybacked end-record flushes, writer-serialized atomic runtime compaction, and fail-closed Row 9 batch `Uncertain`/`08007` semantics; live 2-shard durable 2PC `8.26×` at `c=32`), idle allocation trims (`OnceLock` `oads_session`, boxed `ClientSpan`, gated `Bind` hooks), verified single-use `guc_statements` + `min_lsn` restore on `[fleet] session_migrate_enabled` reconnects, opt-in `[observability] trace_pg_wire = false`, native Prometheus pool counters (`heliosdb_proxy_pool_{parked,resets_skipped}_total`), and 4 validated subsystem profiles under `config/profiles/` ([`docs/releases/4.1.0.md`](releases/4.1.0.md)). Prior `v4.0.0` enforces crate-wide `#![forbid(unsafe_code)]`, removes deprecated `pipeline`/`load_balancer` modules and the no-op `ha-tr` feature, promotes `[sharding] hash_mode = "strict_v2"` with startup column-type resolution for `family = "auto"` hash shard keys, adds opt-in `[commit_outcome]` tokens (`10,000` real-TCP cuts, `0` `08007`), hardens 2PC journal compaction/fsync error handling, and closes opaque SQL UDF leaks in opt-in `skip_clean_reset = true` (`1.4.0–3.6.1`) and `reset_on_owner_change = true` (`3.6.0–3.6.1`; both remain `false` by default). Fast shared connections are benchmarked on the same `4.0.0` binary across PostgreSQL `18.4` and HeliosDB-Nano `5.6.1` (minimum safe Nano version; `50/50` `row14_live_isolation`, `63/63` single + HA; [`proxy-4.0.0-reset-on-owner-change.md`](benchmarks/proxy-4.0.0-reset-on-owner-change.md)). Prior `v3.6.1` verified `[sharding]` GA (`29/29` remaining `known.rs` cases closed or refused `0A000`, `90/90` live 4-PG `18.4` `sharding_battery`, `100/100` Nano `5.5.0` `kill -9` handover soak, `4/4` real-driver suites, live `kind` Operator drill), **`19,200 B`** idle session footprint (`--release`), and `32/32` user-path perf cells (`0` regressions `> 3.0%`). Prior `v3.6.0` baseline tests passed `4,021` Rust tests on default `thread_per_core`, `40/40` paired user-path cells, and the 128-cell Row 16 `thread_per_core` matrix (`PROMOTE_DEFAULT`, `0/128` regressions; [`proxy-3.6.0-userpath-and-tpc-2026-12.md`](benchmarks/proxy-3.6.0-userpath-and-tpc-2026-12.md)). Earlier versions (not repeated for `v4.2.0`):

- `124 / 124` live container checks across `13` PostgreSQL-wire engines, recorded for `3.3.2`.
- `11 / 11` live `oads-tck 0.2.0` checks (`--features oads`), recorded for `3.5.0`.
- The `27` runs of the `2026-12` durability-parity arena with `3.3.1`: `0` failed transactions.
- The PostgreSQL 18.4 HA chaos lab in October 2026, with builds before `2.2.0`: `0` lost and `0` phantom transactions.
- Key Criterion hot-path medians ([`benches/BASELINE.md`](../benches/BASELINE.md) & `3.2.0`): `293.4 ns` extended cache namespace planning, `904.6–1,026.9 ns` extended L2/L1 hits, `327.1 ns` uncompressed 64 KiB L2 hit, `136.7 ns` transaction journal append, and `~395 ns` `McpToolCache` hit.
- Machine-readable JSON datasets: [`docs/benchmarks/summary.json`](benchmarks/summary.json) (`3.3.x` + `3.6.0` summary) and [`docs/benchmarks/proxy-3.6.0-userpath-and-tpc-2026-12.json`](benchmarks/proxy-3.6.0-userpath-and-tpc-2026-12.json).

## 8. Why are TLS, authentication, query caching, and agent contracts opt-in by default?

HeliosProxy follows a zero-hardcoded-secret opt-in security design: no default passwords, JWT secrets, API keys, or TLS private keys ship in binaries or config defaults. Every production deployment explicitly configures `[tls]`, `[auth]` (`scram`, `jwt`, `oauth`, `api_key`, `ldap`, `cert`), `admin_token`, and `[[agent_contracts]]`, and non-loopback Admin, HTTP `/sql`, GraphQL, and MCP listeners **fail closed at startup** unless authenticated.

- Query caching (`[cache]`) is likewise opt-in and fail-closed on non-scalar results unless `[cache] trust_backend_read_effects = true` is explicitly set.
- Validate any config offline before deployment with `heliosdb-proxy check --strict -c proxy.toml` (exits `0` when the file is valid, `1` when it is not, `2` when no file is given; `--strict` turns unknown keys and features missing from the build into errors).

## 9. How does the query cache avoid serving stale views or leaking RLS/tenant data?

Every cached read key includes normalized SQL, startup parameters, tenant/user context, and a streaming `SHOW ALL` connection-settings proof (`search_path`, `timezone`, etc.) so differing session GUCs cannot collide. When `dependency_resolution = "catalog"`, HeliosProxy inspects `pg_rewrite`, `pg_depend`, `pg_policy`, and `pg_inherits` across a 64-stripe dependency map to invalidate affected views, RLS-protected tables, and partitions on writes — plus supports `pgoutput` logical WAL CDC (`invalidation_source = "logical"`) and SSE edge coherence (`[edge]`).

- System catalogs (`pg_*`, `information_schema`, `crdb_internal`, `yb_*`, `helios_*`, `heliosdb_*`) and temporal queries (`AS OF` / `VERSIONS BETWEEN`) are never cached.

## 10. How does the sandboxed WASM plugin runtime work, and do I need a WASM toolchain?

You do **not** need `wasm32-unknown-unknown` installed to build or run HeliosProxy (`--features all-features` runs Wasmtime natively on host `x86_64`/`aarch64`). Operators load prebuilt `.wasm` modules or signed `.tar.gz` bundles (created with the included `helios-plugin` CLI) implementing `authenticate`, `pre_query`, `rewrite`, `route`, or `post_query` hooks inside per-call Wasmtime sandboxes bounded by `memory_limit_mb`, `timeout_ms`, optional fuel metering, and Ed25519 signature verification (`trust_root`).

- Plugins run for PostgreSQL-wire sessions. Requests to the HTTP `/sql`, GraphQL, and MCP gateways reach them only when the gateway's `backend_host` and `backend_port` point at the proxy's own `listen_address`.
- See [Feature Flags — WASM Plugins](feature-flags.md#wasm-plugins----wasm-plugin-system) and [`examples/starters/wasm-plugin-starter/`](../examples/starters/wasm-plugin-starter/README.md).

## 11. How do AI agents and serverless apps connect through HeliosProxy?

AI builders and edge runtimes connect with zero separate sidecars using built-in `[http_gateway]` (`@neondatabase/serverless`-compatible `POST /sql` with HMAC causal LSN headers), `[graphql_gateway]` (`__schema` catalog introspection + parameterized mutations), or `[mcp]` (`POST /` JSON-RPC 2.0 exposing **13 contract-governed tools**). Every MCP tool call is checked by `[[agent_contracts]]` (`read_only`, `allowed_verbs`, `allowed_tables`, `require_limit`, `max_rows`) and can spin up isolated PostgreSQL (`CREATE DATABASE ... TEMPLATE`) or HeliosDB-Nano (`CREATE DATABASE BRANCH`) sandboxes via `branch_*`.

- See [`server.json`](../server.json), [`smithery.yaml`](../smithery.yaml), [Governed Postgres MCP Recipe](recipes/governed-postgres-mcp.md), and [`examples/starters/ai-agent-governance/`](../examples/starters/ai-agent-governance/README.md).

## 12. Which PostgreSQL versions and wire-compatible databases are live-tested?

HeliosProxy's live container compatibility harness (`tests/integration/engine_compat_matrix.py`; `124/124` checks passed in the run recorded for `3.3.2`) covers **13 PostgreSQL-wire engines**: PostgreSQL `14`, `15`, `16`, `17`, and `18` (wire `v3.0` + `v3.2`), `HeliosDB-Nano 4.42+ / v5.0`, `HeliosDB-Lite 2.0`, 3-node `CockroachDB v24.3.2`, `YugabyteDB 2024.2.1.0`, `Citus 13.0.1`, `PgBouncer` transaction pooler, `CrateDB 6.5.2`, and `QuestDB 8.2.1`. CI runs the integration tests against PostgreSQL 18 and HeliosDB-Nano. Failover with Patroni has its own [runnable example](../examples/patroni-failover/README.md); Amazon RDS/Aurora is supported but not part of the matrix.

- See [Supported Backends & Compatibility Matrix](compatibility.md).

## 13. How do I install, validate, and upgrade HeliosProxy without refused connections?

Install prebuilt SHA-256-verified tarballs from [GitHub Releases](https://github.com/HeliosDatabase/HeliosDB-Proxy/releases) (`linux/macos` `x86_64`/`aarch64`) or via `scripts/install.sh`, `npx @heliosdb/proxy` (npm `@heliosdb/proxy`), or Homebrew (`brew tap heliosdatabase/tap && brew install heliosdb-proxy`), run multi-arch `ghcr.io/heliosdatabase/hdb-heliosdb-proxy:4.2.0` (`linux/amd64`, `linux/arm64`), or run `cargo install heliosdb-proxy --locked` (`--features "all-features,postgres-topology,oads,observability"` for the full gateway/sharding/plugin/OADS/observability stack). Before reloading or deploying, validate configs offline with `heliosdb-proxy check --strict -c proxy.toml`, and apply live config reloads via `SIGHUP` (including new TLS certificate files).

To upgrade, start the new process on the same addresses, then send `SIGUSR2` to the old one. Both can listen at the same time (`SO_REUSEPORT`), so the address stays open and new connections go to the new process. A connection attempt at the moment the old process closes its listener can be reset; retry it, or set `net.ipv4.tcp_migrate_req=1` (Linux 5.14 or later). The old process finishes what is in flight, within `shutdown_drain_timeout_secs` (default `60`), and ends each session with FATAL `57P01`. Client connections are closed, so clients have to reconnect.

- See [Standalone Deployment](deployment/standalone.md), [Docker](deployment/docker.md), and [Kubernetes](deployment/kubernetes.md).

## 14. When should I NOT choose HeliosProxy?

Choose a simpler or more specialized alternative when your architecture falls outside HeliosProxy's scope:

- **Ultra-minimal (`<2 MB` RAM) single-primary pooling only:** Choose **PgBouncer** if you have zero read/write split, no `SET ROLE` RLS multiplexing, and no need for failover replay or gateways ([comparison](comparisons/heliosproxy-vs-pgbouncer.md)).
- **Leader election, Raft/etcd consensus & STONITH fencing:** HeliosProxy tracks promotions (`postgres`, `patroni`, `heliosdb`) and does **not** run consensus storage or shoot-the-other-node-in-the-head fencing — pair it *with* **Patroni**, CloudNativePG, or AWS RDS rather than replacing them.
- **Arbitrary cross-shard distributed `JOIN`s & distributed PL/pgSQL:** Choose **Citus** when your queries cannot align on a colocation shard key or reference tables and require an in-engine distributed PostgreSQL query planner ([comparison](comparisons.md#heliosproxy-vs-citus)).
- **Non-PostgreSQL protocols (MySQL / Redis / gRPC):** Choose **ProxySQL** for MySQL/MariaDB fleets ([comparison](comparisons/heliosproxy-vs-proxysql.md)) or **HAProxy** for protocol-agnostic Layer-4/HTTP load balancing.
