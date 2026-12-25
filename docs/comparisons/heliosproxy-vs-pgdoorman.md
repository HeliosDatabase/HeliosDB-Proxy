# HeliosProxy vs. PgDoorman (`v3.5.0`)

> **Verdict:** **PgDoorman** (`ozontech/pg_doorman`, Rust, `MIT`) is a high-throughput multi-threaded PostgreSQL connection pooler focused on shared multi-core pooling, anonymous prepared-statement plan caching (`DOORMAN_<N>`), global database connection caps, Patroni fallback, and `SIGUSR2` binary handoff. **HeliosProxy** (`Rust`, **`Apache-2.0`**) differentiates on **row-digest-verified failover Transaction Replay (`08007`/`40001`/`08006` fail-closed invariants)**, **SHA-256 `guc_digest` RLS/session multiplexing**, **exact WAL LSN `causal_lsn` read/write splitting**, **coordinator-free 1-hop sharding with Option A `fsync` parity & durable CRC32+`fsync` 2PC**, **`pg_depend`/`pg_policy`-verified query caching**, **signed WASM plugins**, and **HTTP `/sql`, GraphQL, and governed MCP gateways**.

---

## Side-by-Side Comparison

| Capability | **HeliosProxy (`3.5.0`)** | **PgDoorman (`ozontech/pg_doorman`)** |
|---|---|---|
| **Language & License** | Rust · **Apache-2.0** | Rust · **MIT** |
| **Multi-Threaded Pooling & Prepared Stmts** | Session, Transaction, Statement; `prepared_statement_mode = "track"` on by default | Multi-threaded shared pool; anonymous `Parse` remapped to named `DOORMAN_<N>` |
| **Transaction-Mode `SET ROLE` / RLS GUCs** | **256-bit SHA-256 `guc_digest`** socket matching | Per-session state resets / client pinning |
| **Failover Transaction Replay & Invariants** | **Yes (`tr_mode`):** response-digest parity (`40001`), fail-closed unknown `COMMIT` (`08007`), lost extended-cycle `08006` contract, `[switchover]` hold gate | **No:** Patroni REST rerouting for new queries; drops active in-flight transactions |
| **Read/Write Split & Freshness Method** | **Exact primary WAL LSN vs. `replay_lsn`** (`causal_lsn` + HMAC headers) | Primary/replica routing without exact WAL LSN read-your-writes tokens |
| **1-Hop Sharding & Option A `fsync` Parity** | **Yes (`16,384` slots):** `-M prepared` fan-out, `COPY` split, durable CRC32+`fsync` 2PC (`pg_prepared_xacts` recovery) / `auto_1pc_nano`, `1.31×–1.90×` vs. PG 18.4 HA & Citus 13 under Option A `fsync` parity (measured with `3.3.1`) | **No** (single-cluster pooling/routing) |
| **Query Cache & Security/AI Gateways** | `SHOW ALL` + `pg_depend`/`pg_policy` L1/L2/L3 + edge SSE; JWT/OIDC/LDAP/mTLS; WASM; HTTP `/sql`, GraphQL, 13-tool MCP | Prometheus HDR histograms, diagnostic UI, no query cache or AI/SQL gateways |
| **Binary Upgrades** | The new process listens on the same address (`SO_REUSEPORT`) and `SIGUSR2` drains the old one: no refused connections, nothing in flight is cut within `shutdown_drain_timeout_secs`, clients reconnect; `SIGHUP` live TLS reload | `SIGUSR2` binary upgrade (+ `tls-migration` feature) |

---

## Where Engineering Depth Differs

1. **Failover Correctness (`08007` / `40001` / `08006`):** Under a primary crash or `SIGKILL` promotion, PgDoorman routes subsequent connections via Patroni, leaving in-flight transactions aborted. HeliosProxy replays eligible transactions against the promoted leader while enforcing strict invariants: response-digest mismatch aborts with `40001`, an unknown-outcome `COMMIT` fails closed with `08007` (never silently re-committed), and an interrupted extended-protocol cycle fails explicitly with `08006`.
2. **Multi-Tenant `SET ROLE` / RLS Multiplexing & Sharding:** HeliosProxy multiplexes distinct `SET` / `SET ROLE` / `SET app.tenant_id` combinations via `guc_digest` and delivers 1-hop `16,384`-slot sharding (`9,240.15 TPS` `-M prepared` on 3 Nano shards with `3.3.1`; Option A `fsync` parity was measured in separate runs).

## When to Choose PgDoorman Instead

- You run a single PostgreSQL/Patroni cluster, rely heavily on anonymous prepared-statement plan reuse (`DOORMAN_<N>`) across worker threads, and want a fast MIT-licensed Rust pooler without failover Transaction Replay, RLS GUC multiplexing, sharding, or HTTP/MCP gateways.

## Related Guides

- [HeliosProxy vs. PgCat & PgDog](heliosproxy-vs-pgcat-pgdog.md) · [HeliosProxy vs. PgBouncer](heliosproxy-vs-pgbouncer.md) · [HeliosProxy vs. Odyssey](heliosproxy-vs-odyssey.md)
- [Master Comparison Matrix](../comparisons.md) · [Transaction Replay Invariants](../transaction-replay.md)
