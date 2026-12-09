# HeliosDB-Nano v5.0.0 vs PostgreSQL 18.4 HA & Citus 13: Durability-Parity Benchmark (`2026-12`)

> **Summary**: Measured on the identical 3-cluster `demos/top-arena` setup (`HeliosProxy` `3.3.1` + official `pgbench 18.4`) across **Stock Defaults**, **Option A (Strict Sync `fsync` Parity, including `c=64`)**, and **Option B (Async / Group-Commit Parity)**, in both **simultaneous** and **isolated single-cluster** modes, with **`0` failed transactions across all 27 runs (`9` suites)**. With `v5.0.0`'s `nano-lgwr` preallocated `O_DIRECT | O_DSYNC` redo ring and `HeliosProxy v3.3.1`'s pooled `ScatterRead`, **HeliosDB-Nano v5.0.0 leads every Option A power-loss durable cell by `1.58x–1.90x` in simultaneous runs and beats both Citus 13 (`1.31x`) and PG 18.4 HA (`1.82x`) in isolated single-cluster runs**, while beating both Citus (`1.99x`) and PG HA (`1.12x`) at Option B `c=8`. Separate live sharded drills on 3 Nano `v5.0.0` primaries (`+3` physical standbys) confirm `3,919.78 TPS` on `-M prepared` `tpcb-like` at `c=64`, `9,240.15 TPS` on co-located 1-hop OLTP, and `100.0%` autocommit standby read offload (`0`-error failover).

---

## 1. Environment & Provenance

- **Date**: `2026-12-08` (compared against pre-`nano-lgwr` baseline measured `2026-12-07`)
- **Host Hardware**: Linux `x86_64`, 16 logical CPUs, local NVMe storage; container runs bounded sequentially inside `systemd-run --user --scope -p MemoryMax=24G -p MemorySwapMax=0`
- **Software Versions**:
  - **HeliosDB-Nano**: `5.0.0` (release tag `v5.0.0`, commit `63ecfa85`, binary SHA-256 `0c76262b500a3d9e900c22f1c06d6d9c20ea89ed16c8cd18e693317da54fc03a`, verified inside `arena-nano-shard-0`)
  - **Pre-`nano-lgwr` Baseline Binary (`2026-12-07`)**: SHA-256 `202a4811b8c77e5f27482e7ac5fe362b10e5485c556f636be155b931095ffd22`
  - **HeliosProxy**: `3.3.1` (`feat/top-live-control-plane`), `Pool:transaction` (`max_pool_size = 64`, `max_connections = 128`), `[cache] enabled = true`
  - **PostgreSQL HA**: `postgres:18.4` (1 primary `pg-primary` + 2 streaming standbys `pg-replica-1`, `pg-replica-2`)
  - **Citus**: `citusdata/citus:13.0.1` (`PostgreSQL 17.2` engine; 1 coordinator `citus-coord` + 2 workers `citus-worker-1`, `citus-worker-2`)
  - **Client Driver**: `pgbench` `18.4` (`-j 4 -n -M simple -f /arena/workload.sql`)

### Cluster Topology & Proxy Routing Differences

| Cluster | Nodes Behind Proxy | Shard / Replica Layout | Proxy Read-Write Split | Proxy Config |
| :--- | :--- | :--- | :--- | :--- |
| **HeliosDB-Nano v5.0.0** | `nano-shard-0`, `nano-shard-1`, `nano-shard-2` | 3 primary shards (`0..5461`, `5462..10922`, `10923..16383`, `hdb_slot_v1`); `0` standbys; `currencies` reference table | `read_write_split = false`, `read_strategy = "round_robin"` | [nano-proxy.toml](../../demos/top-arena/configs/nano-proxy.toml) |
| **PostgreSQL 18.4 HA** | `pg-primary`, `pg-replica-1`, `pg-replica-2` | 1 read-write primary + 2 async streaming standbys (`synchronous_standby_names = ''`) | `read_write_split = true`, `standby_reads = "async"`, `least_connections` | [pg-proxy.toml](../../demos/top-arena/configs/pg-proxy.toml) |
| **Citus 13.0.1** | `citus-coord` exposed to proxy (`citus-worker-1..2` behind coordinator) | Colocated hash distribution on `tenant_id`; `currencies` reference table | `read_write_split = false`, `round_robin` | [citus-proxy.toml](../../demos/top-arena/configs/citus-proxy.toml) |

### Seeded Schema & Workload ([`workload.sql`](../../demos/top-arena/sql/workload.sql))

- **Dataset**: `24` tenants (`tenant_id` `1..24`), `10` accounts per tenant (`240` rows total in `accounts`), `6` rows in `currencies`, reset cleanly to `0` rows in `ledger_entries` before every run.
- **Per-Transaction Mix**:
  1. `SELECT rate_usd FROM currencies WHERE code = 'USD';`
  2. `SELECT balance, currency FROM accounts WHERE tenant_id = :tid AND account_id = :aid;`
  3. `SELECT balance FROM accounts WHERE tenant_id = :tid AND account_id = 1;`
  4. `UPDATE accounts SET balance = balance + :delta, updated_at = updated_at + 1 WHERE tenant_id = :tid AND account_id = :aid;`
  5. `INSERT INTO ledger_entries (tenant_id, entry_id, account_id, amount_cents, kind) VALUES (:tid, :eid, :aid, :delta, 'xfer');`
  6. With `5%` probability (`random(1, 20) = 1`): `SELECT COUNT(*), COALESCE(SUM(balance), 0) FROM accounts;`

---

## 2. Verified Live Durability Parameters

| Suite | Nano (`heliosdb.toml` & Log Verification) | PG 18.4 HA & Citus 13 (`SHOW ...`) | Guarantee Class |
| :--- | :--- | :--- | :--- |
| **Stock Defaults** | No `[storage]` override (`wal_sync_mode = "sync"`, `durable_commit = false`, `time_travel_enabled = true`) | `fsync = on`, `synchronous_commit = on`, `synchronous_standby_names = ''` | **Mismatched**: Nano process-crash-safe vs PG/Citus disk WAL `fsync` |
| **Option A (`--option-a`)** | `[storage] wal_sync_mode = "sync"`, **`durable_commit = true`**, `time_travel_enabled = false`; **`nano-lgwr` thread** + `16 MiB` `redo_0..2.seg` active | `fsync = on`, **`synchronous_commit = on`**, `synchronous_standby_names = ''` | **Strict Power-Loss Parity** (`fsync` / `O_DSYNC` barrier on every `COMMIT`) |
| **Option B (`--option-b`)** | `profile = "fast"` (`wal_sync_mode = "group_commit"`, **`durable_commit = false`**, `time_travel_enabled = false`) | `fsync = on`, **`synchronous_commit = off`** | **Async / Deferred-Flush Parity** (process-crash-safe commits) |

---

## 3. Benchmark Results (`0` Failed Transactions Across All 27 Arena Runs)

### Table 1 — Simultaneous 3-Cluster Arena (`20s` per run, all 3 clusters sharing host CPU & NVMe I/O)

| Suite & Concurrency | Cluster | Txns | `pgbench` TPS | Avg Client Lat (ms) | Proxy QPS | Node RTT (ms) | Proxy Read Offload | DB `commit_tps` | `top` SQL Avg / p99 | Gini |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- | :---: |
| **Stock Defaults (`c=8`)** | **Nano (`default`)** | **102,353** | **5,118.12** | **1.563** | **21,637.5/s** | 1.41 | 0.0/s | 52,255.1/s | 0.2 ms / 0.5 ms | 0.31 |
| | PG 18.4 HA (`sync=on`) | 960 | 47.71 | 167.694 | 313.8/s | 4.54 | 185.2/s | 543.9/s | 27.0 ms / 101.4 ms | — |
| | Citus 13 (`sync=on`) | 971 | 48.25 | 165.790 | 291.7/s | 6.57 | 0.0/s | 707.4/s | 27.1 ms / — | — |
| **Option A: Sync Parity (`c=8`)** | **Nano (`parity` / `lgwr`)** | **1,823** | **90.76** | **88.148** | **394.7/s** | 1.51 | 0.0/s | 878.0/s | 18.2 ms / — | 0.35 |
| | PG 18.4 HA (`sync=on`) | 960 | 47.65 | 167.906 | 267.7/s | 4.32 | 158.6/s | 550.9/s | 30.7 ms / 101.7 ms | — |
| | Citus 13 (`sync=on`) | 986 | 49.02 | 163.209 | 250.0/s | 6.09 | 0.0/s | 1,211.5/s | 28.1 ms / — | — |
| **Option A: Sync Parity (`c=24`)** | **Nano (`parity` / `lgwr`)** | **5,255** | **261.38** | **91.819** | **811.0/s** | 1.19 | 0.0/s | 1,951.0/s | 25.0 ms / — | 0.31 |
| | PG 18.4 HA (`sync=on`) | 2,871 | 142.52 | 168.396 | 605.7/s | 4.30 | 361.4/s | 1,300.1/s | 43.0 ms / — | — |
| | Citus 13 (`sync=on`) | 2,957 | 147.12 | 163.131 | 677.7/s | 6.58 | 0.0/s | 1,928.7/s | 38.4 ms / — | — |
| **Option A: Sync Parity (`c=64`)** | **Nano (`parity` / `lgwr`)** | **11,418** | **571.44** | **111.998** | **2,968.0/s** | 1.37 | 0.0/s | 6,094.2/s | 20.9 ms / — | 0.30 |
| | PG 18.4 HA (`sync=on`) | 7,142 | 357.15 | 179.197 | 1,680.9/s | 4.64 | 999.8/s | 2,632.2/s | 39.6 ms / — | — |
| | Citus 13 (`sync=on`) | 7,221 | 361.56 | 177.009 | 1,675.7/s | 7.29 | 0.0/s | 5,360.8/s | 39.6 ms / — | — |
| **Option B: Async Parity (`c=8`)** | **Nano (`fast`)** | **61,341** | **3,067.10** | **2.608** | **15,381.3/s** | 1.67 | 0.0/s | 31,524.2/s | 0.3 ms / 1.0 ms | 0.31 |
| | PG 18.4 HA (`sync=off`) | 54,739 | 2,738.39 | 2.921 | 14,633.6/s | 5.44 | 8,692.6/s | 33,256.8/s | 0.3 ms / — | — |
| | Citus 13 (`sync=off`) | 30,748 | 1,538.08 | 5.201 | 7,910.0/s | 8.62 | 0.0/s | 26,707.1/s | 0.8 ms / 5.2 ms | — |
| **Option B: Async Parity (`c=24`)** | Nano (`fast`) | 69,361 | 3,469.98 | 6.916 | 16,391.9/s | 2.64 | 0.0/s | 34,134.0/s | 0.7 ms / 5.0 ms | 0.31 |
| | **PG 18.4 HA (`sync=off`)** | **69,819** | **3,499.46** | **6.858** | 14,161.5/s | 7.56 | 8,420.6/s | 31,669.3/s | 0.7 ms / — | — |
| | Citus 13 (`sync=off`) | 42,119 | 2,110.93 | 11.369 | 11,189.4/s | 10.52 | 0.0/s | 32,104.2/s | 1.6 ms / 5.4 ms | — |

### Table 2 — Isolated Single-Cluster Runs (`15s` per cluster, `c=8`, zero cross-cluster I/O contention)

| Suite (`c=8` Isolated) | Cluster | Txns | `pgbench` TPS | Avg Client Lat (ms) | Proxy QPS | Node RTT (ms) | Proxy Read Offload | DB `commit_tps` |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Stock Defaults** | **Nano (`default`)** | **78,771** | **5,252.09** | **1.523** | **27,589.6/s** | 1.35 | 0.0/s | 51,923.6/s |
| | PG 18.4 HA (`sync=on`) | 1,143 | 76.11 | 105.116 | 413.2/s | 4.59 | 246.9/s | 901.5/s |
| | Citus 13 (`sync=on`) | 1,936 | 128.72 | 62.148 | 805.3/s | 6.48 | 0.0/s | 3,311.7/s |
| **Option A: Sync Parity** | **Nano (`parity` / `lgwr`)** | **2,452** | **162.94** | **49.099** | 787.6/s | 1.20 | 0.0/s | 1,872.9/s |
| | PG 18.4 HA (`sync=on`) | 1,346 | 89.32 | 89.569 | 483.1/s | 4.36 | 288.3/s | 976.0/s |
| | Citus 13 (`sync=on`) | 1,875 | 124.74 | 64.134 | **903.1/s** | 6.24 | 0.0/s | 3,696.6/s |
| **Option B: Async Parity** | Nano (`fast`) | 75,851 | 5,056.24 | 1.582 | **27,896.3/s** | 1.31 | 0.0/s | 52,822.4/s |
| | **PG 18.4 HA (`sync=off`)** | **76,901** | **5,129.58** | **1.560** | 27,584.3/s | 4.83 | 16,356.4/s | 75,488.9/s |
| | Citus 13 (`sync=off`) | 41,331 | 2,757.02 | 2.902 | 13,983.2/s | 6.42 | 0.0/s | 71,620.6/s |

### Table 3 — Nano Engine + Proxy `3.3.1` Progression (`2026-12-07` Pre-`lgwr` `202a4811` vs `2026-12-08` v5.0.0 `0c76262b` + `Proxy 3.3.1`)

| Benchmark Cell | Pre-`lgwr` TPS | v5.0.0 + `3.3.1` TPS | TPS Speedup | Pre-`lgwr` Avg Lat | v5.0.0 + `3.3.1` Avg Lat | vs PG / Citus |
| :--- | ---: | ---: | :---: | ---: | ---: | :--- |
| Stock Simultaneous `c=8` | 2,175.60 | **5,118.12** | **2.35x** (+135.3%) | 3.677 ms | **1.563 ms** | **107.3x** PG / **106.1x** Citus |
| Stock Isolated `c=8` | *(not run)* | **5,252.09** | — | *(not run)* | **1.523 ms** | **69.0x** PG / **40.8x** Citus |
| Option A Simultaneous `c=8` | 35.50 | **90.76** | **2.56x** (+155.7%) | 225.321 ms | **88.148 ms** | **1.90x** PG / **1.85x** Citus |
| Option A Simultaneous `c=24` | 92.84 | **261.38** | **2.82x** (+181.5%) | 258.517 ms | **91.819 ms** | **1.83x** PG / **1.78x** Citus |
| Option A Simultaneous `c=64` | *(not run)* | **571.44** | — | *(not run)* | **111.998 ms** | **1.60x** PG / **1.58x** Citus |
| Option A Isolated `c=8` | 61.76 | **162.94** | **2.64x** (+163.8%) | 129.530 ms | **49.099 ms** | **1.82x** PG / **1.31x** Citus |
| Option B Simultaneous `c=8` | 1,384.43 | **3,067.10** | **2.22x** (+121.5%) | 5.779 ms | **2.608 ms** | **1.12x** PG / **1.99x** Citus |
| Option B Simultaneous `c=24` | 1,722.76 | **3,469.98** | **2.01x** (+101.4%) | 13.931 ms | **6.916 ms** | **1.64x** Citus (`99.2%` PG) |
| Option B Isolated `c=8` | 1,923.15 | **5,056.24** | **2.63x** (+162.9%) | 4.160 ms | **1.582 ms** | **1.83x** Citus (`98.6%` PG) |

---

## 4. `HeliosProxy v3.3.1` + Nano `v5.0.0` Sharded OLTP & Standby Read-Offload Drills

Beyond the single-tenant `top-arena` matrix above, two standalone `HeliosProxy v3.3.1` + `HeliosDB-Nano v5.0.0` drills validate multi-shard prepared-protocol OLTP and per-shard physical standby read offload (`0` failed transactions):

### Drill 7.1 — Sharded `pgbench` (`s=10`, `1,000,000` Accounts Seeded via Proxy `COPY FROM STDIN`)

- **Topology**: 3 Nano `v5.0.0` primaries (`0..5461`, `5462..10922`, `10923..16383`) reporting `"backend_engine": "heliosdb-nano"` and `"two_phase_commit_mode": "auto_1pc_nano"`.
- **Standard Multi-Shard `pgbench -n -s 10 -b tpcb-like` (`15s` per run, cross-shard `SHARD REFERENCE` fan-out via canonical `addrs[0]`-first ordering)**:
  - `-M prepared`: `c=1` `465.96 TPS` (`6,989` txns, `2.146 ms`), `c=8` `2,229.38 TPS` (`33,446` txns, `3.588 ms`), `c=32` `3,439.95 TPS` (`51,617` txns, `9.302 ms`), **`c=64` `3,919.78 TPS`** (`58,836` txns, `16.327 ms`).
  - `-M simple`: `c=8` `1,784.88 TPS` (`26,777` txns, `4.482 ms`), `c=32` `2,997.49 TPS` (`44,994` txns, `10.676 ms`).
- **Co-Located 1-Hop `SingleShard` OLTP (`-M prepared -T 15`)**:
  - `c=32`: **`8,831.70 TPS`** (`132,479` txns, `3.623 ms`, `0` failed)
  - `c=64`: **`9,240.15 TPS`** (`138,616` txns, `6.926 ms`, `0` failed)

### Drill 7.2 — Per-Shard Physical Standby Read Offload & Failover (`3` Primaries + `3` Standbys)

- **Readiness Gate (`"auto"` / Nano `heliosdb_require_ready()`)**: All 3 standbys verified healthy via `SELECT pg_is_in_recovery(), heliosdb_require_ready()` -> `t|t`, `lag_bytes = 0` (`replay_lsn`: `0/60FF`, `0/64DD`, `0/52FB`).
- **Mixed `-M prepared` (`6s`, `c=8`)**: `1,960.59 TPS` (`11,765` txns, `4.080 ms`, `0` failed); `47,094` total queries with **`35,295` reads offloaded (`0` mirror failures, `100.0%` of autocommit point + scatter reads)** across `11,767` fanout operations.
- **Mid-Traffic `shard-0` Standby Loss (`5s`, `c=4`, `-M simple`)**: **`6,070.35 TPS`** (`30,344` txns, `0.659 ms`, **`0` failed**), `55,556` reads offloaded prior to kill, and immediate health transition of `shard-0-ro` to `healthy=False` (`Connection refused`) with transparent primary fallback.

---

## 5. Technical Takeaways

1. **Option A (`nano-lgwr`) turnaround across all concurrency levels (`c=8..64`)**: Before `nano-lgwr`, Option A suffered from double logical WAL writes on sharded commits, unrecycled RocksDB `.log` extension metadata flushes, and a fixed accumulation sleep. Moving durable commits onto preallocated `16 MiB` `O_DIRECT | O_DSYNC` redo segments (`redo_0..2.seg`) lifted Nano by **`2.56x–2.82x`** and put it **1st in every Option A cell** (`1.58x–1.90x` at `c=8..64` simultaneous, `1.82x` PG / `1.31x` Citus isolated).
2. **Option B (`profile = "fast"`) + `Proxy 3.3.1` pooled `ScatterRead`**: Removing the unintended `set_sync(true)` + `500µs` sleep in `WriteAheadLog::group_commit_loop` and pooling scatter-gather connections (`exec_pooled_scatter`) lifted Nano Option B by **`2.01x–2.63x`** vs pre-`lgwr`, beating both Citus (`1.99x`) and PG HA (`1.12x`) at `c=8` simultaneous and reaching `98.6%–99.2%` of single-primary PG HA at `c=24` and isolated (`1.64x–1.83x` Citus). In `Stock Isolated`, pooling `ScatterRead` lifted TPS from `4,857.07` (`v3.3.0-dev`) to `5,252.09 TPS` (`+8.1%`).
3. **Why `Proxy Read Offload` in `top-arena` is non-zero only on PG HA (while Drill 7.2 proves Nano standby offload)**: `offload_read_qps` tracks reads routed away from `role = "primary"` nodes onto `role = "standby"` nodes. In `top-arena`, only PG HA configures standbys (`2` streaming replicas + `read_write_split = true`), whereas Nano configures `0` standbys (`read_write_split = false`) and Citus exposes only `citus-coord`. When standbys are added per Nano shard (`Drill 7.2`), `HeliosProxy v3.3.1` offloads `100%` of autocommit point and scatter reads (`heliosdb_require_ready()`).
4. **Live Engine Vitals & `auto_1pc_nano`**: In v5.0.0 + `HeliosProxy v3.3.1`, Nano shards surface `DB commit_tps` (`878.0/s–52,822.4/s`) into `heliosdb-proxy top`, report `auto_1pc_nano` (`0` failed txns under concurrent `tpcb-like`), and scale to `9,240.15 TPS` on 1-hop co-located OLTP.

---

## 6. How to Reproduce

See [`README.md`](README.md) and [`scripts/`](scripts/) for complete setup and runner instructions:

```bash
./docs/benchmarks/scripts/reproduce-durability-parity.sh --hard-reset
```
