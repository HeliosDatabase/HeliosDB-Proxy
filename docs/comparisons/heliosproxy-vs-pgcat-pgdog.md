# HeliosProxy vs. PgCat & PgDog (`v3.5.0`)

> **Verdict:** **PgCat** (`Rust`, `MIT`) and **PgDog** (`Rust`, `AGPL-3.0 / Enterprise`) are modern Rust PostgreSQL poolers with sharding support. **HeliosProxy** (`Rust`, **`Apache-2.0`**) differentiates on **permissive Apache-2.0 licensing across every feature**, **row-digest-verified failover Transaction Replay (`08007`/`40001`)**, **RLS GUC digest multiplexing**, **exact WAL LSN causal read-your-writes**, **crash-recoverable CRC32+`fsync` SQL 2PC (`pg_prepared_xacts`) + Extended Protocol `SHARD REFERENCE` fan-out**, **catalog `pg_depend`/`pg_policy`-verified caching**, **WASM plugins**, and **built-in HTTP `/sql`, GraphQL, and 13-tool governed MCP gateways**.

---

## Side-by-Side Comparison

| Capability | **HeliosProxy (`3.5.0`)** | **PgCat / PgDog** |
|---|---|---|
| **License (Full Stack Included)** | **Apache-2.0** (sharding, replay, auth, gateways, WASM all permissive OSS) | PgCat: MIT (no native PG 2PC/replay/RLSguc); PgDog: AGPL-3.0 / commercial Enterprise features |
| **Transaction-Mode `SET ROLE` / RLS GUCs** | **256-bit SHA-256 `guc_digest` socket matching** | Session pinning or connection resets |
| **Failover Transaction Replay** | **Yes (`tr_mode`):** response-digest verification (`40001`), fail-closed unknown `COMMIT` (`08007`), Patroni/PG/Nano tracking, `[switchover]` hold gate | Drops active transactions on primary failure |
| **Read/Write Split Causality** | **Exact primary WAL LSN vs. `replay_lsn`** + HMAC `X-Helios-Commit-LSN` tokens | Timer-based primary-sticky window / basic lag limits |
| **1-Hop Sharding & Correctness** | `16,384` slots (`hdb_slot_v1`, `pg_hash`, list, range, schema, tenant), `-M prepared` `SHARD REFERENCE` fan-out, `COPY` splits, durable `fsync` 2PC + `pg_prepared_xacts` startup recovery, `SET helios.tenant` pinning, per-shard standby offload | Query routing / sharding without full crash-recovered `pg_prepared_xacts` 2PC or `auto_1pc_nano` negotiation |
| **Query Caching** | **Catalog-verified (`SHOW ALL` + `pg_depend`/`pg_policy`, L1/L2/L3 + WAL CDC + SSE `[edge]`)** | Regex/query-level or absent |
| **Zero-Trust Auth & Security** | JWT/OIDC/OAuth/LDAP/mTLS (`tenant_binding = "from_claim"`), SQL-cost `[rate_limit]`, Ed25519-signed WASM plugins | Basic PG auth / SCRAM |
| **AI & App Gateways** | `@neondatabase/serverless` HTTP `/sql`, `__schema` GraphQL, **13-tool governed MCP + branch sandboxes** | None built in |
| **Upgrades & Offline Audit** | `SIGUSR2` drain with `SO_REUSEPORT` (no refused connections, clients reconnect), `SIGHUP` TLS reload, `heliosdb-proxy check --strict`, `top` live TUI | Config reload (`SIGHUP`) |

---

## Where Engineering Depth Differs

1. **Cross-Shard Commit Recovery (`PREPARE TRANSACTION`) & `SET helios.tenant`:** Enabling distributed sharding at the proxy layer requires deterministic failure handling when a coordinator or client disconnects mid-2PC. HeliosProxy journals 2PC state with CRC32 + `fsync` (`two_phase_journal_dir`) and reconciles `pg_prepared_xacts` at startup on PostgreSQL — while negotiating `auto_1pc_nano` (`two_phase_commit_mode = "auto"`) on HeliosDB-Nano shards (`3,919.78 TPS` on `-M prepared` `tpcb-like` at `c=64` with `3.3.1`, `0` failed txns).
2. **Exact WAL LSN vs. Timer Windows:** A fixed time window (e.g., "send reads to primary for 2 seconds after write") over-loads the primary during quiet periods and still serves stale reads if a replica lags past 2 seconds under burst replication load. HeliosProxy compares exact LSN positions directly (`[lag_routing] causal_lsn = true`).
3. **Permissive Apache-2.0 Adoption:** Enterprises embedding, redistributing, or extending the proxy inside commercial SaaS control planes can adopt every `v3.5.0` subsystem under Apache-2.0 without AGPL-3.0 copyleft obligations.

## When to Choose PgCat or PgDog Instead

- You already run PgCat or PgDog in production with simple pooling/routing requirements and do not need verified Transaction Replay, `SET ROLE` GUC digest multiplexing, crash-recovered 2PC, `pg_depend` caching, WASM hooks, or HTTP/MCP gateways.

## Related Guides

- [Intelligent Sharding Guide](../sharding.md) · [Causal Read Replicas Recipe](../recipes/causal-read-replicas.md)
- [Master Comparison Matrix](../comparisons.md) · [Technical FAQ](../FAQ.md)
