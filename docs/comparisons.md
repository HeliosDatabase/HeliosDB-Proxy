# Comparing HeliosProxy (`v3.5.0`) Against PostgreSQL Proxies, Poolers & Sharders

> **TL;DR Verdict:** **HeliosProxy** (`Apache-2.0`, single Rust binary) combines **PgBouncer-class connection pooling**, **RLS GUC multiplexing**, **row-verified failover Transaction Replay (`tr_mode`)**, **exact WAL LSN causal read-your-writes**, **coordinator-free 1-hop `16,384`-slot sharding** (on vanilla PostgreSQL `14–18` or HeliosDB-Nano), **catalog-verified L1/L2/L3 & edge caching**, and **zero-trust OIDC/JWT + HTTP `/sql` + GraphQL + governed MCP gateways** — fronting `13` PostgreSQL-wire engines without application changes. Choose **PgBouncer** for an ultra-minimal (`<2 MB` RAM) C transaction pooler only, **Patroni** (alongside HeliosProxy) for leader election and STONITH fencing, or **Citus** when you specifically need a deep Postgres C-extension coordinator for distributed SQL across arbitrary joins.

---

## Side-by-Side Capability Matrix

| Capability | HeliosProxy `3.5.0` | PgBouncer | HAProxy + Patroni | PgCat / PgDog | AWS RDS Proxy | Supavisor | Citus | Pgpool-II |
|---|---|---|---|---|---|---|---|---|
| **Language & License** | Rust · Apache-2.0 | C · ISC | C + Python · GPL/MIT | Rust · MIT / AGPL-3 | Proprietary Managed | Elixir · Apache-2.0 | C Extension · AGPL/Ent | C · BSD-like |
| **Session / Transaction / Statement Pooling** | Yes (all 3 + tracked prepared) | Yes (`max_prepared_statements`) | No (L4 TCP forward) | Yes | Yes (managed) | Yes (Elixir pools) | Coordinator connections | Yes (process-per-conn) |
| **Multiplex `SET ROLE` / RLS GUCs in Txn Mode** | **Yes** (SHA-256 `guc_digest`) | Pins / `DISCARD ALL` | No | Partial / resets | Pins session | Tenant pools | Partial | Process reset |
| **Open Transactions Survive Primary Failover** | **Yes** (`tr_mode`, `08007`/`40001` verified) | **No** (drops txns) | **No** (TCP drops) | **No** (drops txns) | **No** (aborts open txns) | **No** | Coordinator retry limits | **No** (drops txns) |
| **Read/Write Split & Freshness Method** | **Exact WAL LSN** (`causal_lsn` + HMAC headers) | No (round-robin host list) | Separate read/write ports | Timer-based window | Writer endpoint only | Basic | Coordinator routing | Primary/standby weight + lag check |
| **Extension-Free 1-Hop Horizontal Sharding** | **Yes** (`16,384` slots, `hdb_slot_v1` / `pg_hash`, `-M prepared`, `COPY` split, 2PC / `auto_1pc_nano`) | No | No | Basic / lacks startup `pg_prepared_xacts` 2PC recovery | No | No | Requires C extension + coordinator hop | No |
| **Catalog-Verified Query Cache** | **Yes** (`SHOW ALL` + `pg_depend`/`pg_policy`, L1/L2/L3 + WAL CDC + SSE edge) | No | HTTP only | Regex cache only | No | No | No | Memory cache (limited RLS/view tracking) |
| **OIDC/JWT/OAuth/LDAP/mTLS Auth Broker** | **Yes** (`tenant_binding = "from_claim"`) | SCRAM / HBA only | mTLS TCP | Basic | AWS IAM only | JWT API / SCRAM | PG auth | PG HBA / SCRAM |
| **Serverless HTTP `/sql`, GraphQL & Governed MCP** | **Yes** (Neon-style `/sql`, `__schema` GraphQL, 13-tool MCP + branch sandboxes) | No | No | No | No | External PostgREST / Supabase | No | No |
| **Live TUI + Upgrade Without Refused Connections** | **Yes** (`heliosdb-proxy top`, `/api/admin/tune`; the new process listens on the same address with `SO_REUSEPORT`, `SIGUSR2` drains the old one, clients reconnect) | No TUI; online restart (`-R`) or rolling restart (`so_reuseport`) | Reload / socket handoff | Reload | Managed console | Dashboard / API | Reload | Reload / restart |

*Measurements on this page were made with earlier versions: the PgBouncer comparison and the single-node numbers with `3.2.0`, the sharding and `fsync`-parity numbers with `3.3.1` and HeliosDB-Nano `5.0.0` (December 2026), and the HA laboratory runs in October 2026 with builds before `2.2.0`.*

---

## Detailed Comparisons

### HeliosProxy vs. PgBouncer

- **Where HeliosProxy wins:**
  - **`SET ROLE` & RLS pooling without pinning:** Hashes session `SET` state into a 256-bit `guc_digest` (`[pool_mode] multiplex_session_settings = true`) and prefers an idle connection with the same settings. Simple-protocol statements then need no extra round trip; after a prepared statement the connection is reset and gets the settings again.
  - **Failover survivability & read/write splitting:** Keeps client connections and eligible transactions alive across Patroni/RDS failovers (`tr_mode`) while splitting reads with exact WAL LSN causality instead of requiring separate HAProxy instances.
  - **1-hop sharding, caching, auth & APIs:** Adds horizontal sharding, `pg_depend`-verified L1/L2 caching, JWT/OIDC auth, and HTTP `/sql` + GraphQL + MCP gateways without adding extra containers.
- **Choose PgBouncer instead when:** You need the smallest possible C transaction pooler (`< 2 MB` RAM on constrained VMs) in front of a single primary with zero read/write split, no `SET ROLE` multiplexing, and decades of ubiquitous distro packaging.

### HeliosProxy vs. HAProxy + Patroni

- **Clarifying the roles:** **Patroni** handles consensus leader election, promotion, and STONITH fencing (`etcd`/`Consul`). **HeliosProxy** replaces **HAProxy** (plus **PgBouncer**) in front of Patroni (`[topology] provider = "patroni"`). HeliosProxy intentionally does *not* replace Patroni's consensus quorum by default.
- **Where HeliosProxy wins over HAProxy:**
  - **Sessions kept across a switchover or failover:** HAProxy is a Layer-4 TCP proxy — every open connection resets during a Patroni switchover. HeliosProxy holds incoming writes cleanly (`[switchover]`) and re-homes/replays sessions onto the promoted leader (`tr_mode`).
  - **Single-port L7 SQL + LSN intelligence:** No separate `:5000` primary and `:5001` replica ports; SQL classification, `EXPLAIN (HELIOS)`, `causal_lsn` replica selection, and `pgvector` schema routing happen automatically on one port.
- **Choose HAProxy instead when:** You need generic Layer-4/HTTP TCP load balancing for non-PostgreSQL protocols (Redis, SMTP, arbitrary gRPC) on the same router.

### HeliosProxy vs. AWS RDS Proxy

- **Where HeliosProxy wins:**
  - **Open-source Apache-2.0 & cloud-portable:** Runs identically on AWS EC2/EKS, GCP, Azure, bare metal, Patroni, or locally — zero vendor lock-in and zero per-vCPU RDS Proxy hourly billing.
  - **Failover Transaction Replay:** AWS RDS Proxy masks DNS propagation delay during Aurora/RDS failovers, **but still aborts in-flight transactions**; HeliosProxy replays eligible interrupted reads/transactions (`08007`/`40001` checked).
  - **Does not pin on `SET` / RLS & adds causal read offload:** RDS Proxy pins backend connections as soon as session `SET` statements execute and does not offload causal read-your-writes to read replicas (`causal_lsn`) or support 1-hop sharding.
- **Choose AWS RDS Proxy instead when:** You run purely on AWS RDS/Aurora, want zero infrastructure to operate yourself, and only need basic IAM-integrated connection pooling.

### HeliosProxy vs. PgDoorman

- **Where HeliosProxy wins:**
  - **Failover Replay Invariants (`08007`/`40001`/`08006`):** PgDoorman (`ozontech/pg_doorman`, MIT) reroutes new traffic on Patroni failover but drops active transactions; HeliosProxy verifies replay response digests (`40001`) and fails closed on ambiguous `COMMIT`s (`08007`) and interrupted extended cycles (`08006`).
  - **RLS GUC Multiplexing, Sharding & Option A `fsync` Parity:** Adds `guc_digest` multiplexing, exact WAL `causal_lsn`, 1-hop `16,384`-slot sharding (`1.31×–1.90×` vs. PG 18.4 HA & Citus 13 under Option A `fsync` parity), `pg_depend` caching, signed WASM plugins, and HTTP `/sql` + GraphQL + MCP gateways.
- **Choose PgDoorman instead when:** You want a multi-threaded MIT Rust pooler specializing in anonymous prepared-statement plan sharing (`DOORMAN_<N>`) and global per-DB pool caps without sharding, failover replay, or gateways.

### HeliosProxy vs. PgCat / PgDog

- **Where HeliosProxy wins:**
  - **Row-verified Transaction Replay:** Re-checks response frame digests on replay (`SQLSTATE 40001`) and enforces fail-closed `08007` semantics on ambiguous `COMMIT`s.
  - **1-hop sharding & Nano parity:** Includes 2PC recovery from a CRC32+`fsync` log, Extended Protocol (`-M prepared`) parallel `SHARD REFERENCE` fan-out, automatic columnless `INSERT`/`COPY` `LIMIT 0` / DDL schema resolution, `SET helios.tenant` read+write pinning, `KeyFamily::Auto`, per-shard standby read offload, and live shard handovers that hold only writes to the slots that move. Read the [limits](sharding.md#limits).
  - **Exact WAL LSN causality & `pg_depend` caching:** Avoids timer-only stale replica reads and regex-cache stale views/RLS leaks (`SHOW ALL` + `pg_depend` / `pg_policy` invalidation), plus adds OIDC/JWT/LDAP/mTLS auth, HTTP `/sql`, GraphQL, governed MCP, `SIGUSR2` upgrades without refused connections, and `heliosdb-proxy top` hot tuning.
- **Choose PgCat / PgDog instead when:** You already operate them smoothly and only require simple pooling or basic query routing without 2PC recovery, RLS digest multiplexing, or AI/gateway layers.

### HeliosProxy vs. Supavisor

- **Where HeliosProxy wins:**
  - **In-session failover replay & 1-hop sharding:** Keeps sessions/transactions alive across promotions and shards tables across standard Postgres or HeliosDB-Nano nodes.
  - **GUC digest multiplexing + `pg_depend` cache + `causal_lsn`:** Designed for single-host latency (`102k` read TPS on PG 18.4 with `3.2.0`) without Erlang/Elixir VM tuning or a separate metadata DB just to run a local proxy.
- **Choose Supavisor instead when:** You specifically want a multi-node Elixir cluster tailored to Supabase's hosted control plane ecosystem.

### HeliosProxy vs. Citus

- **Where HeliosProxy wins:**
  - **Zero C extensions — works on RDS, Aurora, Cloud SQL, vanilla PG `14–18`, and HeliosDB-Nano:** Managed clouds often restrict Citus extension versions or block it on standard RDS/Aurora. HeliosProxy shards at the wire level with `0` extensions installed on backends.
  - **No 2-hop coordinator bottleneck:** Client traffic routes straight from HeliosProxy in 1 hop to owning shards (with `3.3.1`: `9,240.15 TPS` co-located `-M prepared` on 3 Nano shards and, in the separate `fsync`-parity arena, `1.31×–1.85×` the TPS of Citus 13).
- **Choose Citus instead when:** Your workload relies heavily on complex cross-shard distributed `JOIN`s, distributed subqueries, or distributed PL/pgSQL executed inside the PostgreSQL planner itself rather than colocated shard keys and `SHARD REFERENCE` tables.

### HeliosProxy vs. Pgpool-II / ReadySet

- **Where HeliosProxy wins:**
  - **Async Tokio Rust concurrency (no pre-forked process bloat):** Serves all client connections from one process (about `17 MiB` RSS with 48 clients in the [HA laboratory](ha-lab-results.md)) vs. Pgpool-II's process-per-connection model.
  - **Fail-closed `SHOW ALL` + `pg_depend` + WAL CDC caching & `SIGUSR2` upgrades:** Prevents stale reads across views/RLS policies. During an upgrade no connection is refused and nothing in flight is cut within `shutdown_drain_timeout_secs`; clients then reconnect to the new process.
- **Choose Pgpool-II / ReadySet instead when:** You rely on Pgpool-II's online-recovery shell hooks or ReadySet's standalone incremental SQL view-materialization engine outside standard pooling/failover.

---

## Next Steps

- [Focused 1-v-1 Comparison Guides](comparisons/README.md) — Deep dives vs. **PgBouncer**, **PgDoorman**, **Pgpool-II**, **PgCat / PgDog** (AGPL), **ProxySQL**, and **Odyssey**
- [Technical FAQ](FAQ.md) — 14 citation-ready Q&As + explicit *"When NOT to choose HeliosProxy"*
- [Quick Start (`60 seconds`)](../README.md#quick-start-60-seconds)
- [Task Recipes](recipes/README.md) — ready-to-copy configs for every scenario above
- [13-Engine Compatibility Matrix](compatibility.md)
- [2026-12 Durability-Parity Benchmarks](benchmarks/README.md) · [`summary.json`](benchmarks/summary.json) (`3.3.x` results)
