# Focused HeliosProxy Competitor Comparisons (`v3.3.2`)

Use this index alongside the [Master Capability Matrix](../comparisons.md) and [Technical FAQ](../FAQ.md).

| Guide | Who Should Read It | Core Decision Axis |
|---|---|---|
| **[HeliosProxy vs. PgBouncer](heliosproxy-vs-pgbouncer.md)** | Teams running PgBouncer (+ HAProxy) | `0-RTT` `SET ROLE` / RLS multiplexing, failover Transaction Replay (`tr_mode`), single-port R/W split, 1-hop sharding vs. `<2 MB` minimal C pooler |
| **[HeliosProxy vs. Pgpool-II](heliosproxy-vs-pgpool-ii.md)** | Teams running Pgpool-II or evaluating PG proxies | Async Tokio Rust concurrency (`~17 MiB` RSS under 48-client HA load) & `pg_depend`-verified cache vs. Pgpool-II process-per-connection architecture |
| **[HeliosProxy vs. PgDoorman](heliosproxy-vs-pgdoorman.md)** | Teams evaluating Ozon's multi-threaded Rust pooler | Failover Transaction Replay (`08007`/`40001`/`08006` invariants), `0-RTT` RLS `guc_digest` multiplexing, Option A `fsync` 1-hop sharding, `causal_lsn`, gateways vs. anonymous-plan `DOORMAN_<N>` pooling |
| **[HeliosProxy vs. PgCat / PgDog](heliosproxy-vs-pgcat-pgdog.md)** | Teams comparing Rust PostgreSQL poolers/sharders | Row-verified `08007`/`40001` Transaction Replay, exact WAL `causal_lsn`, durable CRC32+`fsync` 2PC (`pg_prepared_xacts`), `-M prepared` `SHARD REFERENCE`, `SET helios.tenant`, gateways, Apache-2.0 license |
| **[HeliosProxy vs. ProxySQL](heliosproxy-vs-proxysql.md)** | Architects comparing database proxies across engines | Protocol clarity: ProxySQL is built for **MySQL/MariaDB**; HeliosProxy is **PostgreSQL wire-native** across 13 PG-wire targets |
| **[HeliosProxy vs. Odyssey](heliosproxy-vs-odyssey.md)** | High-concurrency PG shops comparing Yandex Odyssey | Multi-threaded C connection pooler vs. programmable Rust data plane with RLS digest multiplexing, Transaction Replay, sharding, cache, WASM, and MCP |

## Additional Comparisons in the Master Guide

See [docs/comparisons.md](../comparisons.md) for side-by-side comparisons against:
- **HAProxy + Patroni** (why HeliosProxy replaces HAProxy while pairing *with* Patroni)
- **AWS RDS Proxy** (open-source cloud portability, no `SET` pinning, failover replay instead of aborted txns)
- **Supavisor** (single-binary latency & `pg_depend` cache without Elixir VM overhead)
- **Citus** (extension-free 1-hop sharding on vanilla PG/RDS vs. Citus distributed planner)
