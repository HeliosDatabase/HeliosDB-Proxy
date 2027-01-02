# HeliosProxy

[![CI](https://github.com/HeliosDatabase/HeliosDB-Proxy/actions/workflows/ci.yml/badge.svg)](https://github.com/HeliosDatabase/HeliosDB-Proxy/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/heliosdb-proxy.svg)](https://crates.io/crates/heliosdb-proxy)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![GitHub stars](https://img.shields.io/github/stars/HeliosDatabase/HeliosDB-Proxy?style=social)](https://github.com/HeliosDatabase/HeliosDB-Proxy)

<!-- mcp-name: io.github.HeliosDatabase/heliosdb-proxy -->

**Verified Transaction Replay for high availability: open transactions survive primary failover and switchover transparently (Oracle Application Continuity-style, for PostgreSQL and HeliosDB), free under Apache 2.0, in a Layer 7 PostgreSQL wire-aware, single lightweight Rust binary.** — plus PgBouncer-class connection pooling, HAProxy-class routing, and coordinator-free horizontal sharding.

- **Replace PgBouncer + HAProxy** — session/transaction/statement pooling with prepared statements, automatic read/write splitting, causal lag-aware reads, and Transaction Replay across primary failovers.
- **Scale horizontally in 1 hop** — hash/range/tenant sharding (`hdb_slot_v1` & `pg_hash`) with native Extended Protocol (`-M prepared`) fan-out, `COPY` splits, and per-shard physical standby read offload — no coordinator bottleneck. Read its [limits](docs/sharding.md#limits) first.
- **Operate live, not blind** — built-in `heliosdb-proxy top` TUI + hot control plane, strict offline `check` validator, and optional commit-aware query cache, zero-trust auth, WASM plugins, and HTTP/GraphQL/MCP gateways.

HeliosProxy works at the PostgreSQL wire protocol level (`v3.0` / PG 18 `v3.2`), so it fronts PostgreSQL 14–18, HeliosDB-Nano v5.0, Citus, CockroachDB, YugabyteDB, and RDS/Aurora without application changes. It pairs with your HA manager (Patroni, RDS, etc.) and does **not** promote or fence databases by default.

**[Why HeliosProxy](#why-heliosproxy) · [Quick start](#quick-start-60-seconds) · [Capabilities](#flagship-capabilities) · [Comparisons](docs/comparisons/README.md) · [FAQ](docs/FAQ.md) · [Starters](examples/starters/README.md) · [Recipes](docs/recipes/README.md) · [Benchmarks](#proof--benchmarks) · [Guarantees](#honest-guarantees--boundaries) · [Docs](#documentation) · [`llms.txt`](llms.txt)**

---

## Why HeliosProxy

1. **Transaction Replay for High Availability → no lost transactions or retry storms during failover.** Open transactions and sessions survive primary failovers and switchovers transparently (an open-source, proxy-layer analogy to Oracle Application Continuity for PostgreSQL and HeliosDB, no driver change). Full transaction replay requires `tr_mode = "transaction"` (the default `tr_mode` is `"session"`, and the example config ships `tr_enabled = false`); it fails closed on ambiguity (`SQLSTATE 08007`), digest divergence (`40001`), and unreplayable state (`08006`; `SERIALIZABLE`/`REPEATABLE READ` and `COPY` are not replayed). Measured in the [HA chaos lab](docs/ha-lab-results.md) on 13 October 2026 with a pre-release build of `2.1.0`: **`2,452/2,454`** and **`2,367/2,371`** transfers committed with **`0` lost, `0` phantom, and `0` unknown**. Pairs with an external HA manager and does **not** promote or fence databases by default ([Transaction Replay](docs/transaction-replay.md) · [`config/proxy.ha-continuity.toml`](config/proxy.ha-continuity.toml)).

2. **Layer 7 vs Layer 4 → SQL, transaction, and session awareness a TCP load balancer cannot provide.**

| Layer | Sees on the wire | Enables |
|---|---|---|
| **Layer 4 TCP (e.g., HAProxy TCP mode)** | Raw TCP sockets, IPs & ports only | Connection forwarding; severs open transactions on failover, blind to SQL and tenant state |
| **Layer 7 HeliosProxy (PG wire-aware)** | SQL statements, transactions, `SET` / RLS GUCs & WAL LSNs | Verified Transaction Replay, on-the-wire SQL-injection/anomaly inspection, causal WAL-LSN read routing & RLS multiplexing |

3. **On-the-wire anomaly & SQL-injection detection → early security visibility at the database edge.** Built-in in-process anomaly detector (Cargo feature `anomaly-detection`, included in `all-features`) runs pattern-based heuristics to **detect and report** SQL-injection patterns, credential-stuffing bursts, rate spikes, and novel queries — defense in depth **alongside a WAF, not a blocking firewall or substitute for a WAF**. Events appear at Admin API `GET /anomalies` and in the embedded Admin Web UI **`Anomalies` panel** (auto-refresh every `5 s`). See [Admin API](docs/admin-api.md) and [Feature Flags](docs/feature-flags.md).

4. **`heliosdb-proxy top` live terminal TUI → SQL Spotlight-style real-time visibility from the terminal without deploying external APM.** Inspect proxy and database vitals across six views (`Topology`, `Cluster/Shards`, `Sessions&Locks`, `SlowSQL`, `Cache`, `Pools&HA`), scrub backward through the **15-minute DVR ring buffer**, and apply live hot tuning (`/api/admin/tune`, 32-step undo ring). See [Fleet & HA](docs/fleet-and-ha.md).

5. **Enterprise proxy features free under Apache 2.0, drop-in, 7 tools in 1 → zero license fees and `< 60 s` rollback.** Verified Transaction Replay, `guc_digest` RLS multiplexing, exact WAL-LSN causal reads, 1-hop sharding, Ed25519-signed OCI WASM plugins, zero-trust auth, GraphQL + governed MCP, and staged **PG 12 EOL** major-version upgrades (live shadow comparator + time-travel traffic replay) — standalone proxy with zero app rewrites in front of RDS, Aurora, Cloud SQL, or self-hosted PostgreSQL.

6. **Measured performance & `SIGUSR2` upgrades → no refused connections, nothing in flight is cut.** With `3.2.0`: **`2–3.5×` faster than PgBouncer** on PG 18.4 extended reads (`55,157–95,793` vs. `25,852–27,838 TPS` at `16–64c`) with **sub-millisecond average proxy overhead (`+0.10 to +0.83 ms` at `16–64c`)**, and **`102,431.6` read / `19,949.5` committed-write TPS** (`r3 prepared`, single-node PG 18.4 `synchronous_commit = off`). With `3.3.1` and HeliosDB-Nano `5.0.0`: `9,240.15 TPS` co-located 1-hop OLTP, `3,919.78 TPS` multi-shard, `100.0%` standby read offload (`1,960.59 TPS` in `top-arena`), and `1.31×–1.90×` vs PG 18.4 HA / Citus 13 under strict fsync parity (`571.44` vs. `357.15` / `361.56 TPS` at `c=64`). For an upgrade, start the new process on the same addresses and send `SIGUSR2` to the old one: it finishes what is in flight, for `shutdown_drain_timeout_secs` at most (default `60`), and closes its client connections, and the clients reconnect to the new process. All in a single lightweight Rust binary with an offline `heliosdb-proxy check --strict` and an Ed25519-signed WASM sandbox — see [Proof & Benchmarks](#proof--benchmarks), [bench-competitors.sh](https://github.com/HeliosDatabase/HeliosDB-Proxy/blob/main/scripts/regress/bench-competitors.sh), [demos/top-arena](https://github.com/HeliosDatabase/HeliosDB-Proxy/tree/main/demos/top-arena), [repo benchmarks](https://github.com/HeliosDatabase/HeliosDB-Proxy/tree/main/docs/benchmarks), and [heliosdb.com/benchmarks.html](https://www.heliosdb.com/benchmarks.html).

---

## Flagship Capabilities

```
┌──────────────┐     ┌───────────────────────────────────────────────┐     ┌──────────────────┐
│              │     │                HeliosProxy 4.2.0              │     │ Primary / Shards │
│  Application ├────►│  Pooling · R/W Split · 1-Hop Sharding · TR    ├────►│ (PG / HeliosDB)  │
│  (any PG     │     │  ───────────────────────────────────────────  │     └──────────────────┘
│   driver)    │     │  Optional: Cache · Auth · WASM · HTTP/GQL/MCP │     ┌──────────────────┐
└──────────────┘     │  Control:  heliosdb-proxy top · Admin API     ├────►│ Standbys (RO)    │
                     └───────────────────────────────────────────────┘     └──────────────────┘
```

| Pillar | What you get | Reference |
|---|---|---|
| **Pooling & Transaction Replay** | Session/transaction/statement pooling, tracked prepared statements, session-GUC multiplexing, and bounded Transaction Replay (`tr_mode`) that keeps sessions alive across primary failover | [docs/transaction-replay.md](docs/transaction-replay.md) |
| **Read/Write Split & Lag Routing** | Automatic R/W classification, latency/least-connections balancing, routing hints (`/*helios:route=...*/`), `EXPLAIN (HELIOS)`, and causal LSN read-your-writes | [docs/configuration.md](docs/configuration.md) |
| **1-Hop Sharding & Standby Offload** | `hdb_slot_v1` / `pg_hash` / list / range / tenant routing, deadlock-free `-M prepared` `SHARD REFERENCE` fan-out, `COPY` splits, `auto_1pc_nano` / 2PC, and per-shard standby read offload | [docs/sharding.md](docs/sharding.md) |
| **Live Control Plane & Fleet** | `heliosdb-proxy top` TUI + live hot tuning, `heliosdb-proxy check --strict`, switchover hold gates, `heliosdb-proxy shard` / `cluster` CLIs, and multi-proxy `[fleet]` coordination | [docs/fleet-and-ha.md](docs/fleet-and-ha.md) |
| **Programmable Platform (Opt-In)** | Commit-aware L1/L2/L3 cache (catalog view/RLS invalidation), zero-trust auth (`jwt`/`oauth`/`ldap`/`cert`), rate limiting, signed WASM plugins, edge mode, and HTTP `/sql`, GraphQL & MCP gateways | [docs/feature-flags.md](docs/feature-flags.md) |
| **Runtime & Gateway Tracing** | `[runtime] mode = "thread_per_core"` is the default since `3.6.0` (`pin_cores = false`, `driver = "auto"`; set `pin_cores = true` on dedicated Linux PostgreSQL hosts, or opt out with `mode = "work_stealing"`). Opt-in `[observability]` emits one OTLP span per request to the HTTP `/sql`, GraphQL & MCP gateways; set `trace_pg_wire = true` to also emit PG-wire `pg.query` / `pg.scatter` spans (default `false`) | [docs/configuration.md](docs/configuration.md) |
| **Open Agent-Data Standards (`oads`, Opt-In)** | Default-off hooks for the `OADS-001`–`020` specifications (HTTP custom routes, built-in engines, PG wire/MCP/HA hooks) backing the 9 standalone drop-in proxies (`spectx`, `trusttags`, `agent-data-tools`). Measured with `3.4.0`, prepared statements, `oads` on but idle: `-0.59%` TPS / `+0.53%` p99 | [docs/feature-flags.md](docs/feature-flags.md) |

---

## Quick Start (60 seconds)

```bash
# 1. Start a throwaway PostgreSQL 18 backend
docker run -d --name hp-demo-pg -e POSTGRES_PASSWORD=secret -p 5433:5432 postgres:18

# 2. Install and run HeliosProxy (PG wire :6432, Admin API :9090)
cargo install heliosdb-proxy --locked
heliosdb-proxy --primary 127.0.0.1:5433 --listen 127.0.0.1:6432

# 3. Connect with any PostgreSQL client and inspect live vitals
PGPASSWORD=secret psql -h 127.0.0.1 -p 6432 -U postgres -c "SELECT now()"
heliosdb-proxy top --admin http://127.0.0.1:9090 --once --ascii

# Clean up
docker rm -f hp-demo-pg
```

- **Prebuilt binaries, installer, npm & multi-arch Docker (`all-features,postgres-topology,oads,observability`):** grab Linux/macOS binaries from [GitHub Releases](https://github.com/HeliosDatabase/HeliosDB-Proxy/releases) (or run `scripts/install.sh` / `npx @heliosdb/proxy`), install via Homebrew (`brew tap heliosdatabase/tap && brew install heliosdb-proxy`), or run multi-arch `ghcr.io/heliosdatabase/hdb-heliosdb-proxy:4.2.0` (`linux/amd64`, `linux/arm64`).
- **Config-file setup:** start from [config/proxy.ha-continuity.toml](config/proxy.ha-continuity.toml) (`tr_enabled = true`, `tr_mode = "transaction"`) for HA continuity, or [config/proxy.minimal.toml](config/proxy.minimal.toml) for a bare pooler — validate offline with `heliosdb-proxy check --strict -c config/proxy.ha-continuity.toml`.
- **Live 3-cluster arena:** compare HeliosDB-Nano v5.0, PostgreSQL 18.4 HA, and Citus 13 side-by-side in `heliosdb-proxy top` with `./demos/top-arena/demo.sh up` ([demos/top-arena](demos/top-arena/README.md)).

If HeliosProxy saves you a PgBouncer plus an HAProxy, a ⭐ helps others find it.

---

## How It Compares

| | **HeliosProxy** | **PgBouncer** | **HAProxy** |
|---|---|---|---|
| Language | Rust | C | C |
| Pooling + prepared statements | Session, transaction, statement; tracked prepared stmts on by default | Session, transaction, statement; `max_prepared_statements` on since 1.24 [1][2][3] | None (L4 TCP proxy) [5] |
| Read/write split & sharding | Yes (SQL classification, lag-aware RYW, 1-hop sharding) | No (`host` list round-robin only) [2] | Separate ports via health checks (e.g. Patroni REST) [4][5] |
| Session survives primary failover | Yes, via Transaction Replay (with external HA manager) | No (clients reconnect) | No (TCP connections drop) |
| Follows promoted primary | Yes (`postgres`, `patroni`, `heliosdb` providers) | No (re-point config/DNS) [2] | Via external health checks [4][5] |
| Query cache & extensibility | Opt-in commit-aware cache; sandboxed WASM plugins | None | HTTP cache only; Lua [5] |
| Promotes / fences databases | No by default (pairs with Patroni / HA manager) | No | No |
| Maturity & ecosystem | `v4.2.0` · `#![forbid(unsafe_code)]` · `[sharding]` GA (`strict_v2` default + `auto` family startup resolution + 2PC group commit; `90/90` 4-PG, `100/100` Nano soak, `6/6` drivers/ORMs) · `13`-engine live matrix, recorded for `3.3.2` (newer ecosystem) | Very mature (decades) | Very mature (decades) |

*Competitor cells checked against official docs on 2026-10-12: [1] [PgBouncer features](https://www.pgbouncer.org/features.html) · [2] [PgBouncer config](https://www.pgbouncer.org/config.html) · [3] [PgBouncer 1.24](https://www.pgbouncer.org/2025/01/pgbouncer-1.24.0) · [4] [Patroni REST API](https://patroni.readthedocs.io/en/latest/rest_api.html) · [5] [HAProxy 3.0 manual](https://docs.haproxy.org/3.0/configuration.html).*

---

## Proof & Benchmarks

- **`4.2.0` Per-Tenant & Per-Route Reset Overrides, Live Sharding/HA CI & 6-Driver/ORM Proof Matrix:** Adds fail-closed per-tenant (`[[multi_tenancy.tenant_settings]]`) and per-route (`[[pool_mode.overrides]]`) `reset_on_owner_change` / `skip_clean_reset` overrides with physically disjoint `\0rp=1..3` pool buckets so one HeliosProxy instance safely serves strict multi-tenant traffic alongside accelerated trusted apps; ships scheduled & release live PG `18.4` + HeliosDB-Nano `5.6.1` CI (`.github/workflows/live-sharding-ha.yml`); and adds the containerized 6-driver & ORM verification harness (`scripts/regress/drivers-orm-matrix.sh`: `psycopg 3`, `asyncpg`, `pgx/v5`, `pgjdbc`, Prisma, Drizzle) with [docs/drivers-and-orms.md](docs/drivers-and-orms.md). See [docs/releases/4.2.0.md](docs/releases/4.2.0.md).
- **`4.1.0` 2PC Group Commit, Idle Allocation Trims, `session_migrate` Restore, `trace_pg_wire` & Starter Profiles:** Coalesces concurrent cross-shard 2PC journal flushes (`Preparing`/`Committing`) on a dedicated `"hdb-2pc-journal"` writer thread with piggybacked `Completed`/`RolledBack` end records, writer-serialized atomic runtime compaction, and fail-closed Row 9 batch `Uncertain`/`08007` semantics; trims idle/inactive allocations (`OnceLock` `oads_session`, boxed `ClientSpan`, gated `Bind` hooks); restores verified single-use `guc_statements` and `min_lsn` across `[fleet] session_migrate_enabled` reconnects using `helios.resume_token`; adds opt-in `[observability] trace_pg_wire = false`, native Prometheus pool counters (`heliosdb_proxy_pool_{parked,resets_skipped}_total`), and 4 validated subsystem profiles under `config/profiles/`. See [docs/releases/4.1.0.md](docs/releases/4.1.0.md).
- **`4.0.0` Breaking Cleanup, Commit-Outcome Tokens, `strict_v2` & Hardened Fast Shared Connections:** Removes deprecated `pipeline`/`load_balancer` modules and `ha-tr` no-op feature, privatizes 19 internal modules, promotes `[sharding] hash_mode = "strict_v2"` with startup column-type resolution for `family = "auto"` hash shard keys, adds opt-in `[commit_outcome]` tokens (`10,000` real-TCP cuts, `0` `08007`), hardens 2PC journal compaction/fsync error handling, and closes opaque SQL UDF leaks in opt-in `skip_clean_reset = true` (`1.4.0–3.6.1`) and `reset_on_owner_change = true` (`3.6.0–3.6.1`; both remain `false` by default). Verified against public HeliosDB-Nano `5.6.1` (`DISCARD ALL`/`TEMP`/`TEMPORARY` -> `42P01`, `50/50` `row14_live_isolation`, `63/63` single + HA); see [4.0.0 fast-settings benchmark](docs/benchmarks/proxy-4.0.0-reset-on-owner-change.md) and [Fast Shared Connections](docs/recipes/fast-shared-connections.md). The crate enforces `#![forbid(unsafe_code)]`.
- **`3.6.1` Wave 3 Hardening & `[sharding]` GA:** Promoted `[sharding]` to **GA** (`29/29` remaining `known.rs` cases closed or explicitly refused `0A000`, `0` silent misroutes; **`90/90`** live 4-PG `18.4` `sharding_battery`, `0` differ across `2,020` statements, **`30/30`** 2PC crashes clean; **`100/100`** live 2-shard HeliosDB-Nano `5.5.0` `kill -9` handover soak, **`0` lost / `0` duplicates**; **`4/4`** containerized real-driver suites: `psycopg 3` + `asyncpg`, `pgx/v5`, `@neondatabase/serverless`, `pgjdbc 42.7.5`; Row 29 live `kind` drill `PASS`). Cut `--release` idle session footprint to **`19,200 B`** (`18.75 KiB <= 20,480 B`, down from `28.6 KiB`) and passed **`32/32`** user-path perf cells (`0` regressions `> 3.0%`).
- **Tests of `3.6.0`:** `4,021` Rust tests passed on default `thread_per_core` (`3,792` in `src/`, `21` in binaries, `207` in `tests/`, `1` doc test). `3.6.1` offline suite count is recorded in [docs/releases/3.6.1.md](docs/releases/3.6.1.md).
- **`3.6.0` Paired User-Path & 128-Cell `thread_per_core` Matrix ([proxy-3.6.0-userpath-and-tpc-2026-12.md](docs/benchmarks/proxy-3.6.0-userpath-and-tpc-2026-12.md) · [JSON](docs/benchmarks/proxy-3.6.0-userpath-and-tpc-2026-12.json)):** `40/40` paired user-path cells passed with **`0` regressions** (`v3.4.0` PG simple `+1.82%` TPS / `-1.60%` p99; `v3.5.1` PG simple `+3.43%` / `-2.83%`, PG prepared **`+16.27%`** / `-11.38%`, Nano simple `+2.92%` / `-4.56%`, Nano prepared **`+17.36%`** / `-15.36%`; `c=64` RSS `130.1 → 93.0 MB`). The 128-cell Row 16 matrix (`workers=4`, PG `18.4` & Nano `5.5.0`, `c=16..128`) passed **`PROMOTE_DEFAULT`** with **`0/128` regressions**: `pin_cores = true` **`+36.25%`** mean TPS (PG **`+39.59%`**, Nano `+32.91%`, worst `+24.35%`) and `pin_cores = false` **`+35.18%`** mean TPS (PG `+33.59%`, Nano **`+36.77%`**, worst `+22.91%`), reaching **`+36.7%..+94.4%`** stacked over `3.5.1` on PG `prepared` and **`+38.6%..+88.9%`** on Nano `prepared`.
- **Runs with earlier versions, not repeated for `3.6.0`:** `124/124` live container matrix checks across `13` PG-wire engines, recorded for `3.3.2` ([docs/compatibility.md](docs/compatibility.md)), `11/11` live `oads-tck 0.2.0` checks (`--features oads`, `3.5.0`), and the PostgreSQL `18.4` HA/chaos lab on 13 October 2026 with a pre-release build of `2.1.0` ([docs/ha-lab-results.md](docs/ha-lab-results.md): `2,452 / 2,454` transfers committed under `SIGKILL` primary promotion and `2,367 / 2,371` under unfenced old-primary return — **`0` lost, `0` phantom, `0` unknown**, `0` split-brain writes acknowledged).
- **Live Patroni Failover Replay:** [examples/patroni-failover](examples/patroni-failover/README.md) verifies an open transaction surviving both a planned Patroni switchover and a killed leader container on PostgreSQL 18.4, committing each row once ([log](examples/patroni-failover/evidence-2026-10-12-after-fix.log)).
- **Sharded `3.3.1` + HeliosDB-Nano `v5.0.0` Drills (`0` failed txns):**
  - **9,240.15 TPS** co-located 1-hop `-M prepared` OLTP (`c=64`, `1M` accounts seeded via Proxy `COPY FROM STDIN`).
  - **3,919.78 TPS** multi-shard `pgbench -b tpcb-like -M prepared` (`c=64`, canonical `SHARD REFERENCE` fan-out, `auto_1pc_nano`).
  - **100.0% standby read offload** (`35,295 / 35,295` autocommit point + scatter reads across 3 per-shard standbys verified via `heliosdb_require_ready()`), plus **6,070.35 TPS (`0` failed)** during a live mid-traffic standby kill.
- **PgBouncer Read Comparison & Sub-ms Proxy Overhead (HeliosProxy `3.2.0`, 3 Dec 2026, dedicated AMD EPYC 7371 server, 32 threads, 125 GiB RAM):** **`2–3.5×` faster than PgBouncer** on PostgreSQL 18.4 `pgbench -S` extended reads (`16–64c`) with **sub-millisecond proxy overhead (`+0.10 to +0.83 ms` avg at `16–64c`)**. At `c=64` extended: Direct PG 18.4 **`192,108 TPS` (`0.333 ms`)** · HeliosProxy session **`95,793 TPS` (`0.668 ms`, `+0.335 ms`)** · HeliosProxy tx **`55,157 TPS` (`1.160 ms`, `+0.827 ms`)** · PgBouncer **`25,852–27,838 TPS` (`16–64c`)**. On pure single-row point reads, the proxy is the bottleneck vs. direct PG (`28.7%–56.0%` of direct PG 18.4 TPS) — no blanket "zero proxy overhead" claim. Reproducible script: [scripts/regress/bench-competitors.sh](https://github.com/HeliosDatabase/HeliosDB-Proxy/blob/main/scripts/regress/bench-competitors.sh).
- **Single-Node `3.2.0` Regression Baseline (2 Dec 2026, `synchronous_commit = off`, single PG 18.4 primary — NOT standby read offload):** Preferred passing **`r3` `prepared`** run hit **`102,431.6` read TPS** (`p99 1.1 ms`) and **`19,949.5` committed-write TPS** (`p99 4.6 ms`). Historical `r1`: `cache-prepared` recorded `98,268.43` read TPS / `19,151.4` write TPS (failed gate on 1 cell: `session/16` write p99 `+3.6%`); separate `r1` `prepared` recorded `19,712.19` committed-write TPS (passed). Actual standby read offload in `top-arena` (HeliosProxy `3.3.1`) is **`1,960.59 TPS`** (`100.0%` autocommit offload; [summary.json](docs/benchmarks/summary.json)). Full summary: [docs/benchmarks/proxy-3.2.0-baseline-2026-12.md](docs/benchmarks/proxy-3.2.0-baseline-2026-12.md) · [All repo benchmarks](https://github.com/HeliosDatabase/HeliosDB-Proxy/tree/main/docs/benchmarks) · [Website benchmarks](https://www.heliosdb.com/benchmarks.html).
- **Durability-Parity Arena (`2026-12`, `9` suites, `27` runs, `0` failed txns):** Under strict `fsync` parity (Option A, `c=8..64`), `HeliosProxy 3.3.1` + `HeliosDB-Nano v5.0.0` leads PostgreSQL 18.4 HA and Citus 13 by **`1.31×–1.90×`** (`c=64` simultaneous: **`571.44`** vs. **`357.15`** / **`361.56 TPS`**). Full methodology, JSON summary (`3.3.x` results), and demo setup live in [docs/benchmarks/](docs/benchmarks/README.md), [docs/benchmarks/summary.json](docs/benchmarks/summary.json), [top-arena-durability-parity-2026-12.md](docs/benchmarks/top-arena-durability-parity-2026-12.md), and [demos/top-arena](https://github.com/HeliosDatabase/HeliosDB-Proxy/tree/main/demos/top-arena).

> On durable OLTP writes, PostgreSQL fsync hits its ceiling long before the proxy pool saturates — pair HeliosProxy with [HeliosDB-Nano](https://github.com/HeliosDatabase/HeliosDB-Nano) for up to 8.25× the durable pgbench TPC-B throughput of PostgreSQL 18.4 (c=128, Commit-Sync ON). (`top-arena`, 6 Dec 2026, 8c, pool cap 64: `100.1 ms` on PG 18.4 HA vs. `1.4–2.5 ms` on 3-shard Nano; `100.0%` pool reuse, `0` slot/admission waits across `86.5M+` reuses.)

---

## Honest Guarantees & Boundaries

- **External HA manager required for promotion & fencing.** The daemon tracks the promoted primary; `[ha] auto_failover` is rejected at startup. Opt-in `[auto_promote]` is meant for a single proxy. With `[fleet]` it first asks its peers for a majority vote, but the vote does not rule out that two proxies both win in one outage, so it is no substitute for fencing by Patroni or another HA manager.
- **Zero-hardcoded-secret opt-in security design.** Client/backend TLS (`[tls]`), identity auth (`[auth]`, `admin_token`), gateway contracts (`[[agent_contracts]]`), and `[cache]` are explicitly operator-configured with zero built-in secrets; non-loopback admin and gateway listeners fail closed at startup unless authenticated (`heliosdb-proxy check --strict`).
- **Transaction Replay is bounded and self-checking.** Unknown `COMMIT` outcomes are never retried (`08007`), diverging replays roll back (`40001`), and by default sessions holding cursors, temp tables, `LISTEN`, or advisory locks fail closed (`08006`) rather than continuing unsafely. `[tr] restore_cursors` and `[tr] restore_temp_tables` (both off by default) cover simple `WITH HOLD` cursors and temp tables that never received rows.
- **No zero-RPO claim on async replicas.** Use synchronous replication if your workload requires zero RPO.
- **Query cache is opt-in and fail-closed.** Keys include startup params and `SHOW ALL` settings proofs; non-scalar caching requires `trust_backend_read_effects = true`.
- **Build features and what the daemon uses.** Each of the `28` build-time capabilities is reachable from the daemon when it is compiled in; `GET /capabilities` shows which ones are compiled and enabled. Request tracing (`observability`) covers the HTTP `/sql`, GraphQL & MCP gateways by default; set `[observability] trace_pg_wire = true` to also emit PG-wire `pg.query` / `pg.scatter` spans (default `false`). `[fleet] session_migrate_enabled` is experimental: at a `SIGUSR2` drain it shares tracked session state with peers, and a reconnecting client presenting a matching `helios.resume_token` (`session_id`, user, database) restores `guc_statements` and `min_lsn` once (`session_migrate_temp_tables` remains reserved). `failover_controller` is a library module the daemon does not use. See [docs/feature-flags.md](docs/feature-flags.md).

---

## Supported Backends & Ecosystem

Tested against **13 PG-wire targets** (last recorded for `3.3.2`: PostgreSQL 14–18, HeliosDB-Nano 4.42+ / v5.0, HeliosDB-Lite 2.0, CockroachDB, YugabyteDB, Citus, PgBouncer, CrateDB, QuestDB) — see the full matrix in [docs/compatibility.md](docs/compatibility.md).

Part of the **HeliosDatabase** family: [HeliosDB-Nano](https://github.com/HeliosDatabase/HeliosDB-Nano) (Apache-2.0 embedded/sharded DB) · [HeliosDB-SDKs](https://github.com/HeliosDatabase/HeliosDB-SDKs) · [Any2HeliosDB](https://github.com/HeliosDatabase/Any2HeliosDB) · [HeliosDB-Proxy-Plugins](https://github.com/HeliosDatabase/HeliosDB-Proxy-Plugins) · [HeliosDB-CodeKB-MCP](https://github.com/HeliosDatabase/HeliosDB-CodeKB-MCP) · [HeliosDB Lite](https://www.heliosdb.com/lite.html) & [Full](https://www.heliosdb.com/full.html).

---

## Documentation

| Topic | Document |
|---|---|
| Comparisons (PgBouncer, PgDoorman, Pgpool-II, PgCat / PgDog AGPL, ProxySQL, Odyssey, Citus) | [docs/comparisons.md](docs/comparisons.md) · [Focused guides](docs/comparisons/README.md) |
| Frequently Asked Questions (14 AEO answers + honest boundaries) | [docs/FAQ.md](docs/FAQ.md) |
| Zero-friction Docker starters (R/W HA, 16K sharding, WASM, MCP) | [examples/starters/README.md](examples/starters/README.md) · [Builder apps](examples/builders/README.md) |
| Task recipes (Failover Replay, RLS, Fast Shared Connections, Causal Replicas, 1-Hop Sharding, MCP) | [docs/recipes/README.md](docs/recipes/README.md) · [Fast Shared Connections](docs/recipes/fast-shared-connections.md) |
| Complete configuration reference (`proxy.toml`) | [docs/configuration.md](docs/configuration.md) |
| Intelligent sharding (`hdb_slot_v1`, `pg_hash`, 2PC, `shard` CLI) | [docs/sharding.md](docs/sharding.md) |
| Live TUI (`top`), hot tuning, fleet coordination & `cluster` CLI | [docs/fleet-and-ha.md](docs/fleet-and-ha.md) |
| Topology providers (`postgres`, `patroni`, `heliosdb`) | [docs/topology-providers.md](docs/topology-providers.md) |
| Transaction Replay safety & HA chaos lab results | [docs/transaction-replay.md](docs/transaction-replay.md) · [HA lab](docs/ha-lab-results.md) |
| Admin REST API, `/api/stats`, Prometheus & Web UI | [docs/admin-api.md](docs/admin-api.md) |
| Cargo feature flags & subsystem wiring (`src/capabilities.rs`) | [docs/feature-flags.md](docs/feature-flags.md) |
| 13-engine compatibility & 6-driver/ORM onboarding | [docs/compatibility.md](docs/compatibility.md) · [docs/drivers-and-orms.md](docs/drivers-and-orms.md) |
| `4.2.0`, `4.1.0` & `4.0.0` release notes & upgrade guide | [docs/releases/4.2.0.md](docs/releases/4.2.0.md) · [v4.2.0 JSON-LD](docs/release-notes/v4.2.0.jsonld) · [docs/releases/4.1.0.md](docs/releases/4.1.0.md) · [docs/releases/4.0.0.md](docs/releases/4.0.0.md) · [upgrading-to-4.0.md](docs/upgrading-to-4.0.md) |
| Machine-readable benchmark summary (`3.3.x`, `3.6.0`, `3.6.1` & `4.0.0` PG + Nano `5.6.1`) | [summary.json](docs/benchmarks/summary.json) · [3.6.0 matrix JSON](docs/benchmarks/proxy-3.6.0-userpath-and-tpc-2026-12.json) · [4.0.0 fast-settings](docs/benchmarks/proxy-4.0.0-reset-on-owner-change.md) |
| LLM & MCP agent machine specs | [`llms.txt`](llms.txt) · [`docs/llms.txt`](docs/llms.txt) · [`context7.json`](context7.json) · [`server.json`](server.json) · [`smithery.yaml`](smithery.yaml) |

---

## License

Apache-2.0 ([LICENSE](LICENSE)). Community contributions are welcome — open an [issue](https://github.com/HeliosDatabase/HeliosDB-Proxy/issues) or submit a pull request following [CONTRIBUTING.md](CONTRIBUTING.md).

---

<a id="for-ai-agents--automation"></a>
<details>
<summary><strong>For AI Agents &amp; Automation (Machine Index)</strong></summary>

```yaml
project: heliosdb-proxy
version: 4.2.0
msrv: "1.86"
license: Apache-2.0
image: ghcr.io/heliosdatabase/hdb-heliosdb-proxy:4.2.0
default_ports:
  pg_wire: 6432
  admin_http: 9090 # loopback-only unless admin_token or admin_allow_insecure is set
```

### Canonical Commands

```bash
# Build full production binary (matches release artifacts & Docker image)
cargo build --release --features "all-features,postgres-topology,oads,observability"

# Validate config offline (exit 0 = valid, 1 = not valid, 2 = no file given)
heliosdb-proxy check --strict -c proxy.toml

# Machine-readable live telemetry snapshot
heliosdb-proxy top --endpoints http://127.0.0.1:9090 --once --json

# Sharding, fleet, and 25 embedded operator skill bundle CLIs
heliosdb-proxy shard --help
heliosdb-proxy cluster --help
heliosdb-proxy install skills
```

### Authoritative File Index

- `llms.txt` & `docs/llms.txt` — compact LLM/crawler capability specs and validated `proxy.toml` recipes
- `context7.json` / `server.json` / `smithery.yaml` / `glama.json` — Context7 & MCP Registry manifests
- `docs/FAQ.md` — 14 citation-ready technical Q&As and explicit non-use-case boundaries
- `docs/release-notes/v4.2.0.jsonld`, `docs/release-notes/v4.1.0.jsonld`, `docs/release-notes/v4.0.0.jsonld` & `docs/benchmarks/proxy-4.0.0-reset-on-owner-change.json` — Schema.org `@graph` metadata and `4.0.0` fast-settings benchmark JSON (PG `18.4` + Nano `5.6.1`)
- `docs/drivers-and-orms.md` & `scripts/regress/drivers-orm-matrix.sh` — verified 6-driver & ORM onboarding guide (`psycopg 3`, `asyncpg`, `pgx/v5`, `pgjdbc`, Prisma, Drizzle)
- `config/profiles/{dedicated-pg,colocated-nano,sharded,direct-sessions}.toml` — validated subsystem starter profiles
- `config/proxy.minimal.toml` / `config/proxy.full.toml` — minimal and full config schemas
- `docs/comparisons.md` & `docs/comparisons/` — competitor matrices and focused 1-v-1 guides
- `examples/starters/` & `examples/builders/` — validated Docker Compose starters and TypeScript/JWT/MCP stacks
- `docs/recipes/` — task-ready production configuration guides
- `docs/configuration.md` — every `proxy.toml` key and default
- `docs/sharding.md` — shard keys, `SHARD REFERENCE`, `two_phase_commit_mode`, standby offload
- `docs/admin-api.md` — all HTTP admin, per-tenant controls (`/api/tenants/*`), metrics, chaos, shadow, replay, upgrade, and sharding endpoints
- `scripts/release/emit-manifests.sh` & `heliosdb-proxy manifest --out <dir>` — byte-deterministic JSON/Markdown release manifest generator (all `ProxyConfig` keys/types/defaults, compiled features, and embedded skill count for `check --strict` validation)
- `docs/fleet-and-ha.md` — `heliosdb-proxy top`, `/api/admin/tune`, `[fleet]`, `[switchover]`
- `docs/releases/4.2.0.md`, `docs/releases/4.1.0.md`, `docs/releases/4.0.0.md`, `docs/upgrading-to-4.0.md` & `CHANGELOG.md` — exact `4.2.0` / `4.1.0` / `4.0.0` release deltas and `3.x → 4.0` upgrade guide
- `docs/benchmarks/proxy-3.6.0-userpath-and-tpc-2026-12.md` & `docs/benchmarks/proxy-3.6.0-userpath-and-tpc-2026-12.json` — `3.6.0` user-path gates and 128-cell `thread_per_core` matrix
- `docs/benchmarks/top-arena-durability-parity-2026-12.json` — full 27-run parity + drill dataset
- `AGENTS.md` — repository build, test, clippy, and style rules

### Non-Negotiable `4.2.0` Config Invariants

- Top-level keys (`listen_address`, `admin_address`) live at the TOML root — there is **no** `[proxy]` table.
- Pooling mode lives under `[pool_mode] mode = "session" | "transaction" | "statement"`, not `[pool]`.
- `[ha] auto_failover` is unsupported and rejected at startup; use `[topology] provider = "postgres" | "patroni" | "heliosdb"` with an external HA manager.
- `[sharding] two_phase_commit_mode = "auto"` (default when `two_phase_commit = true`) negotiates `auto_1pc_nano` on HeliosDB-Nano and SQL 2PC on PostgreSQL (`"on"` fails fast with `0A000` on Nano).
- `[health] check_query = "auto"` runs `SELECT heliosdb_require_ready()` on HeliosDB backends and `SELECT 1` on PostgreSQL backends.
- `[cache]` is opt-in and fail-closed; non-scalar query caching requires `[cache] trust_backend_read_effects = true`.

</details>
