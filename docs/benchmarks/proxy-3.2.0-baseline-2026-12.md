# HeliosProxy 3.2.0 Baseline & PgBouncer Comparison (December 2026)

This report summarizes the **HeliosProxy `3.2.0` single-node regression baseline** (2 December 2026), the **PgBouncer read/latency comparison** (`COMPETITOR-BENCH-H01` / `PX-H01`, 3 December 2026), and the **durable fsync-bound OLTP pool note** from the `top-arena` durability-parity runs (6–8 December 2026). All measurements were recorded on a **dedicated AMD EPYC 7371 server, 32 threads, 125 GiB RAM**.

> **Scope note:** The `3.2.0` baseline numbers below hit a **single-node PostgreSQL 18.4 primary** with `synchronous_commit = off` (CPU-bound `PGOPTIONS` mode per `scripts/regress/bench-usertp.sh`). They are **read/write TPS** throughput numbers, **not** standby read offload. For actual standby read offload measured with `top-arena`, see [`summary.json`](summary.json) and [`top-arena-durability-parity-2026-12.md`](top-arena-durability-parity-2026-12.md) (**`1,960.59 TPS`** with **`100.0%`** autocommit reads offloaded).

---

## 1. HeliosProxy `3.2.0` Single-Node Baseline (2 Dec 2026)

- **Hardware:** Dedicated AMD EPYC 7371 server, 32 threads, 125 GiB RAM
- **Backend:** Single-node PostgreSQL 18.4, `synchronous_commit = off`
- **Proxy config:** `tr_mode = "session"`, session pooling, 64 clients, prepared protocol (`-M prepared`)

| Run | Profile | Read TPS (`pgbench -S`) | Committed-Write TPS (`pgbench -b simple-update`) | Latency / Gate Status |
| :--- | :--- | ---: | ---: | :--- |
| **`r3`** *(preferred)* | `prepared` (final passing run) | **`102,431.6 TPS`** | **`19,949.5 TPS`** | **Passed** (`read p99 1.1 ms`, `write p99 4.6 ms`) |
| `r1` *(historical)* | `cache-prepared` | `98,268.43 TPS` | `19,151.4 TPS` | Failed regression gate on 1 cell (`session/16` write p99 `+3.6%`) |
| `r1` *(historical)* | `prepared` (separate run) | — | `19,712.19 TPS` | **Passed** |

### Clarifications
- **Unit is `TPS` (transactions per second)** — not `QPS`.
- **Single-node, not standby read offload:** both `r1` and `r3` routed directly against one PostgreSQL 18.4 primary node with `synchronous_commit = off` (note: raw `r3` run logs are not committed in-repo; confirm if `r3` differed from `scripts/regress/bench-usertp.sh` CPU-bound `synchronous_commit = off` mode). Actual physical standby read offload is tracked separately in [`summary.json`](summary.json) and [`top-arena-durability-parity-2026-12.md`](top-arena-durability-parity-2026-12.md) (`1,960.59 TPS` with `100.0%` autocommit reads offloaded).

---

## 2. PgBouncer Read Comparison & Proxy Latency (`COMPETITOR-BENCH-H01` / `PX-H01`, 3 Dec 2026)

- **Hardware:** Dedicated AMD EPYC 7371 server, 32 threads, 125 GiB RAM
- **Backend:** PostgreSQL 18.4 (`16–64` clients, `pgbench -S` extended reads)
- **Reproducible script:** [`scripts/regress/bench-competitors.sh`](../../scripts/regress/bench-competitors.sh) ([GitHub](https://github.com/HeliosDatabase/HeliosDB-Proxy/blob/main/scripts/regress/bench-competitors.sh))

| Arm (`c=64` extended, except PgBouncer range) | Throughput | Avg Latency | Delta vs. Direct PG 18.4 |
| :--- | ---: | ---: | :--- |
| **Direct PostgreSQL 18.4** | **`192,108 TPS`** | `0.333 ms` | Baseline |
| **HeliosProxy (`session` pool)** | **`95,793 TPS`** | `0.668 ms` | **`+0.335 ms`** (`49.9%` of direct PG) |
| **HeliosProxy (`transaction` pool)** | **`55,157 TPS`** | `1.160 ms` | **`+0.827 ms`** (`28.7%` of direct PG) |
| **PgBouncer (`16–64c` range)** | `25,852–27,838 TPS` | — | HeliosProxy is **`2–3.5×` faster than PgBouncer** |

Across `16–64` clients, HeliosProxy adds **sub-millisecond average proxy overhead (`+0.10 to +0.83 ms` avg)**. We intentionally do **not** claim "zero proxy overhead": on pure single-row point reads (`pgbench -S`), the proxy is the bottleneck vs. direct PostgreSQL (`28.7%–56.0%` of direct PG 18.4 TPS) while running **`2–3.5×` faster than PgBouncer**.

---

## 3. Durable OLTP Writes & Durability Parity (`top-arena`, 6–8 Dec 2026)

- **Durability-parity arena (`c=64` simultaneous, strict `fsync` parity Option A):** **`1.31×–1.90×`** vs. PostgreSQL 18.4 HA and Citus 13 (**`571.44`** vs. **`357.15`** / **`361.56 TPS`**). See [`top-arena-durability-parity-2026-12.md`](top-arena-durability-parity-2026-12.md).
- **Pool behavior (`8c`, pool cap `64`, strict `fsync` parity):** Backend SQL and `fsync` latency dominates (**`100.1 ms`** on PG 18.4 HA vs. **`1.4–2.5 ms`** on 3-shard HeliosDB-Nano), with **`100.0%` pool reuse** and **`0` slot/admission waits across `86.5M+` reuses**.
- **Demo setup:** [`demos/top-arena/README.md`](../../demos/top-arena/README.md) ([GitHub](https://github.com/HeliosDatabase/HeliosDB-Proxy/tree/main/demos/top-arena))

On durable OLTP writes, PostgreSQL fsync hits its ceiling long before the proxy pool saturates — pair HeliosProxy with HeliosDB-Nano for up to 8.25× the durable pgbench TPC-B throughput of PostgreSQL 18.4 (c=128, Commit-Sync ON).

---

## Related Artifacts

- [`docs/benchmarks/README.md`](README.md) — `top-arena` durability-parity runner and reproduction scripts
- [`docs/benchmarks/summary.json`](summary.json) — machine-readable benchmark summary (incl. `1,960.59 TPS` standby read offload at `100.0%`)
- [`docs/benchmarks/top-arena-durability-parity-2026-12.md`](top-arena-durability-parity-2026-12.md) — 9-suite durability parity report
- [`scripts/regress/bench-competitors.sh`](../../scripts/regress/bench-competitors.sh) — reproducible PgBouncer vs. HeliosProxy vs. direct PG 18.4 script
- [`demos/top-arena/README.md`](../../demos/top-arena/README.md) — 3-cluster `top-arena` setup
- [`docs/repo-stats.json`](../repo-stats.json) — repo-maintained metadata manifest (operator skills count and verified engines)
- [All Repo Benchmarks](https://github.com/HeliosDatabase/HeliosDB-Proxy/tree/main/docs/benchmarks) · [Website Benchmarks](https://www.heliosdb.com/benchmarks.html)
