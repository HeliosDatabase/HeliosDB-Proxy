# HeliosProxy vs. PgBouncer (`v3.5.0`)

> **Verdict:** **PgBouncer** (`C`, `ISC`) is the battle-tested standard when you only need a `<2 MB` single-primary connection pooler with ubiquitous OS packaging. **HeliosProxy** (`Rust`, `Apache-2.0`) replaces both **PgBouncer and HAProxy** in a single binary when you need **`SET ROLE` / RLS multiplexing**, **failover-safe Transaction Replay**, **exact WAL LSN read/write splitting**, **1-hop sharding**, **query caching**, or **zero-trust auth + HTTP/GraphQL/MCP gateways**.

---

## Side-by-Side Comparison

| Capability | **HeliosProxy (`3.5.0`)** | **PgBouncer (`1.24+`)** |
|---|---|---|
| **Runtime & Concurrency Model** | Single async Tokio Rust binary, multi-core | Single-threaded event-loop C daemon (`<2 MB` RAM baseline) |
| **Pooling Modes & Prepared Stmts** | Session, Transaction, Statement; `prepared_statement_mode = "track"` on by default | Session, Transaction, Statement; `max_prepared_statements` on by default since `1.24` |
| **Multiplex `SET ROLE` / RLS (`app.tenant_id`) in Transaction Mode** | **Yes:** hashes GUCs into a 256-bit `guc_digest` and prefers an idle connection with the same ones (no extra round trip for simple-protocol statements) | **No:** requires `server_reset_query = DISCARD ALL` overhead or pins/breaks multi-tenant pooled reuse |
| **Read/Write Split & Replica Causality** | **Yes:** automatic SQL classification + exact `replay_lsn >= min_lsn` (`causal_lsn`) | **No:** static round-robin host list; typically paired with HAProxy/Keepalived |
| **Open Transactions Survive Primary Failover** | **Yes (`tr_mode`):** tracks promoted primary (`postgres`/`patroni`) and replays eligible open txns (`08007`/`40001` verified) | **No:** active transactions abort and client connections drop |
| **Horizontal Sharding (1-Hop)** | **Yes (`16,384` slots, `-M prepared`, `COPY` split, 2PC/`auto_1pc_nano`)** | **No** |
| **Query Cache & Invalidation** | **Yes (`SHOW ALL` + `pg_depend`/`pg_policy` L1/L2/L3 + WAL CDC)** | **No** |
| **Zero-Trust Auth & Gateways** | JWT/OIDC/OAuth/LDAP/mTLS + SCRAM; HTTP `/sql`, GraphQL, 13-tool MCP | SCRAM/MD5/cert/HBA only |
| **Upgrades Without Refused Connections** | **Yes:** the new process listens on the same address (`SO_REUSEPORT`) and `SIGUSR2` drains the old one; nothing in flight is cut within `shutdown_drain_timeout_secs`, clients reconnect | Pause/Resume + `-R` online restart, or a rolling restart with `so_reuseport` |

---

## When HeliosProxy Wins Clearly Over PgBouncer

1. **Multi-tenant SaaS & Row-Level Security (`SET app.tenant_id` / `SET ROLE`):** Every PgBouncer deployment running transaction pooling with session-level RLS GUCs faces an ugly trade-off between `DISCARD ALL` round-trip latency and leaking GUCs across tenants. HeliosProxy (`[pool_mode] multiplex_session_settings = true`) tracks the settings of each session and gives a transaction a connection that has them. Simple-protocol transactions of one tenant reuse a connection without a reset; after a prepared statement the connection is reset and gets the settings again.
2. **Primary Failover Without Application Drops:** In PgBouncer, killing or failing over a primary forces every client to reconnect and retry at the application layer. In HeliosProxy's PostgreSQL 18.4 HA chaos lab ([`docs/ha-lab-results.md`](../ha-lab-results.md); 13 October 2026, pre-release build of `2.1.0`), `promote-under-load` (`2,452/2,454` committed) and `stop-old-primary` (`2,367/2,371` committed) kept client sessions intact with **`0` lost, `0` phantom, and `0` unknown** transactions.
3. **Eliminating PgBouncer + HAProxy + Redis Sidecars:** Read/write split, exact WAL LSN read-your-writes, `pg_depend`-verified L1/L2 result caching, and `/metrics/prometheus` ship inside one validated config (`heliosdb-proxy check --strict`).

## When to Choose PgBouncer Instead

- Your cluster is a single primary PostgreSQL instance with no read replicas, no RLS session GUC multiplexing, and no need for failover Transaction Replay.
- Memory is severely constrained (e.g. `<16 MB` container footprint) or policy requires an `apt`/`dnf`-packaged C daemon that has been deployed largely unchanged for 15+ years.
- Note: HeliosProxy is also live-tested **in front of** PgBouncer itself (see [`docs/compatibility.md`](../compatibility.md)).

## Related Guides

- [RLS Transaction Pooling Recipe](../recipes/rls-transaction-pooling.md) · [Failover Transaction Replay Recipe](../recipes/failover-transaction-replay.md)
- [Master Comparison Matrix](../comparisons.md) · [Technical FAQ](../FAQ.md)
