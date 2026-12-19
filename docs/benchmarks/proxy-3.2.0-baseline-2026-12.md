# HeliosProxy 3.2.0 Baseline & PgBouncer Comparison (December 2026)

This report summarizes the **HeliosProxy `3.2.0` single-node regression baseline** (2 December 2026), the **PgBouncer read/latency comparison** (3 December 2026), and the **durable fsync-bound OLTP pool note** from the `top-arena` durability-parity runs (6–8 December 2026). All measurements were recorded on a **dedicated AMD EPYC 7371 server, 32 threads, 125 GiB RAM**.

> **Scope note:** The `3.2.0` baseline numbers below hit a **single-node PostgreSQL 18.4 primary** with `synchronous_commit = off`. They are **read/write TPS** throughput numbers, **not** standby read offload. For actual standby read offload measured with `top-arena`, see [`top-arena-durability-parity-2026-12.md`](top-arena-durability-parity-2026-12.md) (**`1,960.59 TPS`** with **`100.0%`** autocommit reads offloaded).

---

## 1. HeliosProxy `3.2.0` Single-Node Baseline (2 Dec 2026)

- **Hardware:** Dedicated AMD EPYC 7371 server, 32 threads, 125 GiB RAM
- **Backend:** Single-node PostgreSQL 18.4, `synchronous_commit = off`
- **Proxy config:** `tr_mode = "session"`, session pooling, 64 clients, prepared protocol (`-M prepared`)

| Run | Profile | Read TPS (`pgbench -S`, cache ON) | Committed-Write TPS (`pgbench -b simple-update`, cache OFF) | Latency / Gate Status |
| :--- | :--- | ---: | ---: | :--- |
| **`r1`** | `cache-prepared` | **`98,268.43 TPS`** | **`19,712.19 TPS`** | Failed regression gate on one cell (`session/16` write p99 `+3.6%`) |
| **`r3`** | `prepared` (final passing run) | **`102,431.6 TPS`** | **`19,949.5 TPS`** | **Passed** (`read p99 1.1 ms`, `write p99 4.6 ms`) |

### Clarifications
- **Unit is `TPS` (transactions per second)** — not `QPS`.
- **Single-node, not standby read offload:** both `r1` and `r3` routed directly against one PostgreSQL 18.4 primary node with `synchronous_commit = off`. Actual physical standby read offload is tracked separately in [`top-arena-durability-parity-2026-12.md`](top-arena-durability-parity-2026-12.md) (`1,960.59 TPS` with `100.0%` autocommit reads offloaded).

---

## 2. PgBouncer Read Comparison & Proxy Latency (3 Dec 2026)

- **Hardware:** Dedicated AMD EPYC 7371 server, 32 threads, 125 GiB RAM
- **Backend:** PostgreSQL 18.4 (`16–64` clients, `pgbench -S` reads)

| Comparison | HeliosProxy | Reference | Notes |
| :--- | :--- | :--- | :--- |
| **PostgreSQL 18.4 reads (`16–64c`)** | **`55k–96k TPS`** | PgBouncer **`25.9k–27.8k TPS`** | **`2–3.5×` faster than PgBouncer** |
| **Average proxy latency overhead (`16–64c`)** | **`+0.10 to +0.83 ms` avg** | Direct PostgreSQL 18.4 | Sub-millisecond average overhead |
| **Pure high-QPS point reads vs. direct PG (`16–64c`)** | `28.7%–56.0%` of direct PG 18.4 TPS | Direct `192,108 TPS` (`c=64` extended) | Session `95,793 TPS` / transaction `55,157 TPS` |

We intentionally do **not** claim "zero proxy overhead": on pure in-memory point reads (`pgbench -S`), a Layer 7 wire-aware proxy adds `+0.10 to +0.83 ms` average latency and achieves `28.7%–56.0%` of direct PostgreSQL 18.4 TPS while still running **`2–3.5×` faster than PgBouncer**.

---

## 3. Durable OLTP Writes (`top-arena`, 6–8 Dec 2026)

- **Setup:** 8 clients, pool cap 64, strict `fsync` parity (`Option A`).
- **Observed bottleneck:** PostgreSQL backend SQL and `fsync` latency dominates (`pg-primary 100.1 ms` vs. HeliosDB-Nano `1.4–2.5 ms`).
- **Pool behavior:** `100.0%` pool reuse with `0` slot waits across `86.5M+` connection reuses.

On durable OLTP writes, PostgreSQL `fsync` hits its ceiling long before the proxy pool saturates — pair HeliosProxy with **HeliosDB-Nano** for up to **`8.25×`** the durable `pgbench` TPC-B throughput of PostgreSQL 18.4 (`c=128`, Commit-Sync ON).

---

## Related Artifacts

- [`docs/benchmarks/README.md`](README.md) — `top-arena` durability-parity runner and reproduction scripts
- [`docs/benchmarks/top-arena-durability-parity-2026-12.md`](top-arena-durability-parity-2026-12.md) — 9-suite durability parity report
- [`docs/repo-stats.json`](../repo-stats.json) — repo-maintained metadata manifest (operator skills count and verified engines)
- [Website Benchmarks](https://www.heliosdb.com/benchmarks.html) — cross-product benchmark overview
