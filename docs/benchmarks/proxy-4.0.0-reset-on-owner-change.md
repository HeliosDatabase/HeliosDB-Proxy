# HeliosProxy `4.0.0` Benchmark: `reset_on_owner_change` & `skip_clean_reset`

- **Date:** `2026-12-31`
- **Binary:** HeliosProxy `4.0.0` (headline confirmed on commit `4dcfc84` / `adb98bf`, `all-features`, `rustc 1.95.0`; `4dcfc84..adb98bf` only adds `#[cfg(feature = "pool-modes")]` on `Word::qualified`, zero codegen change when `pool-modes` is enabled; full `c = 16, 128`, `workers = 4`, and durable arms measured on `d7af954` before allowing unqualified `current_setting()` for GUC multiplexing) — **same binary** across all four modes; only `[pool_mode] skip_clean_reset` and `[pool_mode] reset_on_owner_change` differ. If `src/` changes again before release, at least the headline cases must be re-measured.
- **Machine-readable dataset:** [`proxy-4.0.0-reset-on-owner-change.json`](proxy-4.0.0-reset-on-owner-change.json)
- **Operational guide:** [`docs/recipes/fast-shared-connections.md`](../recipes/fast-shared-connections.md)
- **Status:** PostgreSQL `18.4` complete (`452` cells, `0` failed transactions, including `16/16` `v3.6.1 → 4.0.0` release regression check). **HeliosDB-Nano `5.6.1` pending final release** (do not quote Nano numbers for PostgreSQL).

---

## 1. Headline Summary (`c = 64`, `transaction` pooling, `workers = 0`, `fsync = off`)

PostgreSQL ran without safe disk writes (`fsync = off`, `synchronous_commit = off`) in the headline table; on spinning hard disks with safe writes enabled (`fsync = on`, `synchronous_commit = on`), write gains disappear while read gains remain (`+24%..+58%`).

| Database | Workload | `default` (`false`/`false`) TPS (p99) | `skip_clean_reset = true` TPS (`%`, factor, p99) | `reset_on_owner_change = true` TPS (`%`, factor, p99) | `both = true` TPS (`%`, factor, p99) |
|---|---|---:|---:|---:|---:|
| **PostgreSQL `18.4`** | **Prepared read** *(headline)* | `91,091` (`1.54 ms`) | `90,394` (`-0.8%`, `0.99×`, `1.54 ms`) | **`149,957` (`+64.6%`, `1.65×`, `0.71 ms`)** | `149,657` (`+64.3%`, `1.64×`, `0.74 ms`) |
| **PostgreSQL `18.4`** | Prepared write | `11,131` (`25.89 ms`) | `10,979` (`-1.4%`, `0.99×`, `26.42 ms`) | `13,525` (`+21.5%`, `1.22×`, `23.36 ms`) | **`13,603` (`+22.2%`, `1.22×`, `22.63 ms`)** |
| **PostgreSQL `18.4`** | Simple read | `94,437` (`1.51 ms`) | **`121,386` (`+28.5%`, `1.29×`, `1.15 ms`)** | `119,881` (`+26.9%`, `1.27×`, `1.15 ms`) | `118,840` (`+25.8%`, `1.26×`, `1.18 ms`) |
| **PostgreSQL `18.4`** | Simple write | `11,585` (`24.55 ms`) | **`12,071` (`+4.2%`, `1.04×`, `23.73 ms`)** | `11,911` (`+2.8%`, `1.03×`, `24.21 ms`) | `11,645` (`+0.5%`, `1.01×`, `24.89 ms`) |
| **HeliosDB-Nano `5.6.1`** | All workloads | *Pending `5.6.1` release* | *Pending `5.6.1` release* | *Pending `5.6.1` release* | *Pending `5.6.1` release* |

- **PostgreSQL `18.4` headline case:** `transaction` pooling, `prepared` reads, `c = 64`, `workers = 0` (`default` → `reset_on_owner_change = true`: **`+64.6%` / `1.65×` TPS**, p99 **`1.54 → 0.71 ms`**).
- **Smallest vs largest gain across `core_w0` (`c = 16..128`):**
  - `skip_clean_reset = true`: `-2.9%` (`prepared multi_stmt_tx`, `0%` skipped) to **`+35.8%` (`1.36×`, `c = 128 simple read`)**.
  - `reset_on_owner_change = true`: `+1.7%` (`c = 16 simple write`) to **`+64.6%` (`1.65×`, `c = 64 prepared read`)**.
  - `both = true`: `-1.0%` (`c = 16 simple write`) to **`+64.3%` (`1.64×`, `c = 64 prepared read`)**.

---

## 2. Full PostgreSQL `18.4` Tables (Mean of 3 Alternating 10 s Passes, `0` Failed Txns)

### 2.1 Core Matrix (`workers = 0`, `fsync = off`, `synchronous_commit = off`)

| Clients | Protocol | Workload | `default` TPS (p99) | `skip_clean_reset` TPS (`%`, p99) | `reset_on_owner_change` TPS (`%`, p99) | `both` TPS (`%`, p99) |
|---:|---|---|---:|---:|---:|---:|
| 16 | `prepared` | `read` | `56,617` (`0.44 ms`) | `55,166` (`-2.6%`, `0.45 ms`) | `87,110` (`+53.9%`, `0.28 ms`) | **`88,213` (`+55.8%`, `0.27 ms`)** |
| 16 | `prepared` | `write` | `9,186` (`2.94 ms`) | `9,235` (`+0.5%`, `2.91 ms`) | `11,911` (`+29.7%`, `2.37 ms`) | **`12,055` (`+31.2%`, `2.36 ms`)** |
| 16 | `prepared` | `multi_stmt_tx` | `14,571` (`1.48 ms`) | `14,152` (`-2.9%`, `1.54 ms`) | `18,989` (`+30.3%`, `1.18 ms`) | **`19,072` (`+30.9%`, `1.16 ms`)** |
| 16 | `simple` | `read` | `59,122` (`0.41 ms`) | **`73,580` (`+24.5%`, `0.31 ms`)** | `70,584` (`+19.4%`, `0.34 ms`) | `71,962` (`+21.7%`, `0.32 ms`) |
| 16 | `simple` | `write` | `9,961` (`2.69 ms`) | **`10,321` (`+3.6%`, `2.65 ms`)** | `10,126` (`+1.7%`, `2.70 ms`) | `9,858` (`-1.0%`, `2.83 ms`) |
| 16 | `simple` | `multi_stmt_tx` | `15,559` (`1.41 ms`) | `16,236` (`+4.4%`, `1.36 ms`) | `16,423` (`+5.6%`, `1.31 ms`) | **`16,476` (`+5.9%`, `1.30 ms`)** |
| 64 | `prepared` | `read` | `91,091` (`1.54 ms`) | `90,394` (`-0.8%`, `1.54 ms`) | **`149,957` (`+64.6%`, `0.71 ms`)** | `149,657` (`+64.3%`, `0.74 ms`) |
| 64 | `prepared` | `write` | `11,131` (`25.89 ms`) | `10,979` (`-1.4%`, `26.42 ms`) | `13,525` (`+21.5%`, `23.36 ms`) | **`13,603` (`+22.2%`, `22.63 ms`)** |
| 64 | `prepared` | `multi_stmt_tx` | `23,723` (`4.46 ms`) | `23,407` (`-1.3%`, `4.49 ms`) | `30,672` (`+29.3%`, `3.22 ms`) | **`30,917` (`+30.3%`, `3.23 ms`)** |
| 64 | `simple` | `read` | `94,437` (`1.51 ms`) | **`121,386` (`+28.5%`, `1.15 ms`)** | `119,881` (`+26.9%`, `1.15 ms`) | `118,840` (`+25.8%`, `1.18 ms`) |
| 64 | `simple` | `write` | `11,585` (`24.55 ms`) | **`12,071` (`+4.2%`, `23.73 ms`)** | `11,911` (`+2.8%`, `24.21 ms`) | `11,645` (`+0.5%`, `24.89 ms`) |
| 64 | `simple` | `multi_stmt_tx` | `24,693` (`4.42 ms`) | **`27,018` (`+9.4%`, `3.97 ms`)** | `26,694` (`+8.1%`, `4.02 ms`) | `26,680` (`+8.0%`, `4.05 ms`) |
| 128 | `prepared` | `read` | `94,813` (`4.16 ms`) | `92,996` (`-1.9%`, `4.32 ms`) | `146,977` (`+55.0%`, `2.65 ms`) | **`148,489` (`+56.6%`, `2.48 ms`)** |
| 128 | `prepared` | `write` | `10,415` (`72.63 ms`) | `10,291` (`-1.2%`, `74.76 ms`) | **`12,702` (`+22.0%`, `63.71 ms`)** | `12,647` (`+21.4%`, `64.15 ms`) |
| 128 | `prepared` | `multi_stmt_tx` | `24,072` (`11.65 ms`) | `23,498` (`-2.4%`, `11.69 ms`) | `31,533` (`+31.0%`, `6.11 ms`) | **`31,639` (`+31.4%`, `5.98 ms`)** |
| 128 | `simple` | `read` | `99,348` (`4.19 ms`) | **`134,899` (`+35.8%`, `2.67 ms`)** | `127,354` (`+28.2%`, `3.09 ms`) | `128,139` (`+29.0%`, `2.96 ms`) |
| 128 | `simple` | `write` | `10,975` (`72.19 ms`) | **`11,332` (`+3.3%`, `69.09 ms`)** | `11,177` (`+1.8%`, `71.53 ms`) | `11,061` (`+0.8%`, `72.45 ms`) |
| 128 | `simple` | `multi_stmt_tx` | `26,521` (`10.24 ms`) | `27,562` (`+3.9%`, `10.02 ms`) | **`28,317` (`+6.8%`, `9.15 ms`)** | `27,906` (`+5.2%`, `9.47 ms`) |

*`multi_stmt_tx` executes `BEGIN; SELECT abalance ...; UPDATE pgbench_accounts ...; INSERT INTO pgbench_history ...; COMMIT;`. Full per-pass min/max spreads are in [`proxy-4.0.0-reset-on-owner-change.json`](proxy-4.0.0-reset-on-owner-change.json).*

### 2.2 `workers = 4` Comparison Arm (`c = 64`, `fsync = off`)

| Protocol | Workload | `default` TPS (p99) | `skip_clean_reset` TPS (`%`, p99) | `reset_on_owner_change` TPS (`%`, p99) | `both` TPS (`%`, p99) |
|---|---|---:|---:|---:|---:|
| `prepared` | `read` | `50,301` (`1.58 ms`) | `48,882` (`-2.8%`, `1.63 ms`) | `66,326` (`+31.9%`, `1.21 ms`) | **`67,538` (`+34.3%`, `1.18 ms`)** |
| `prepared` | `write` | `8,532` (`32.14 ms`) | `8,279` (`-3.0%`, `33.09 ms`) | `9,218` (`+8.0%`, `31.66 ms`) | **`9,259` (`+8.5%`, `30.06 ms`)** |
| `simple` | `read` | `49,918` (`1.57 ms`) | **`67,961` (`+36.1%`, `1.19 ms`)** | `62,809` (`+25.8%`, `1.27 ms`) | `63,088` (`+26.4%`, `1.26 ms`) |
| `simple` | `write` | `8,714` (`31.22 ms`) | **`8,847` (`+1.5%`, `30.97 ms`)** | `8,791` (`+0.9%`, `31.41 ms`) | `8,786` (`+0.8%`, `31.54 ms`) |

### 2.3 Durable Commits Arm (`workers = 0`, `c = 64`, `fsync = on`, `synchronous_commit = on`)

| Protocol | Workload | `default` TPS (min–max, p99) | `skip_clean_reset` TPS (min–max, Δ, p99) | `reset_on_owner_change` TPS (min–max, Δ, p99) | `both` TPS (min–max, Δ, p99) |
|---|---|---:|---:|---:|---:|
| `prepared` | `read` | `91,087` (`89,886–92,324`, `1.57 ms`) | `89,744` (`87,295–91,284`, `-1.5%`, `1.59 ms`) | `142,746` (`142,255–143,247`, `+56.7%`, `0.74 ms`) | **`143,718` (`141,978–145,895`, `+57.8%`, `0.72 ms`)** |
| `prepared` | `write` | `408` (`371–442`, `899.8 ms`) | `374` (`363–386`, no measurable difference, `910.6 ms`) | `422` (`383–469`, no measurable difference, `862.0 ms`) | `361` (`314–399`, no measurable difference, `939.0 ms`) |
| `prepared` | `multi_stmt_tx` | `2,764` (`2,213–3,284`, `63.5 ms`) | `2,454` (`1,786–2,827`, no measurable difference, `94.1 ms`) | `2,956` (`2,618–3,194`, no measurable difference, `58.7 ms`) | `2,676` (`2,521–2,842`, no measurable difference, `68.3 ms`) |
| `simple` | `read` | `97,444` (`97,295–97,621`, `1.52 ms`) | **`124,504` (`122,087–126,471`, `+27.8%`, `1.05 ms`)** | `120,642` (`118,324–121,853`, `+23.8%`, `1.07 ms`) | `121,428` (`120,148–122,765`, `+24.6%`, `1.07 ms`) |
| `simple` | `write` | `432` (`399–486`, `869.4 ms`) | `394` (`357–427`, no measurable difference, `940.0 ms`) | `416` (`390–443`, no measurable difference, `895.8 ms`) | `405` (`353–506`, no measurable difference, `892.5 ms`) |

*With `fsync = on`, spinning-disk write flushes dominate durable writes (`314–506 TPS` across passes) and their pass-to-pass spread overlaps completely across modes (`no measurable difference`). **Reads keep the full `+24%..+58%` gain** with tight, non-overlapping pass ranges.*

---

## 3. Method

- **Hardware class:** 16-core / 32-thread server (4 NUMA nodes, 24 CPUs exposed without `TOKIO_WORKER_THREADS`), spinning-disk RAID storage, loopback Docker networking.
- **Same binary & settings:** Identical `4.0.0` binary built from **`4dcfc84`** (same `pool-modes` codegen as **`adb98bf`**, `all-features`, `rustc 1.95.0`) across all 4 modes for the `c = 64` headline table, and **`d7af954`** for the `c = 16, 128`, `workers = 4`, and durable arms (`pooling_mode = "transaction"`, `max_pool_size = 64`, `TOKIO_WORKER_THREADS` unset, `ulimit -n 65536`). If `src/` changes again before release, at least the headline cases must be re-measured.
- **Order & spread:** 3 alternating passes (`10 s` per pass, `0` failed transactions) rotating mode order per pass; `p99` computed from `pgbench --log --sampling-rate` per-transaction microsecond logs (`0.05` reads, `0.25` writes, `1.0` durable).
- **Release regression checks (`v3.6.1` → `4.0.0`):**
  - Full 16-cell default check on `d7af954` (`session`/`transaction` × `simple`/`prepared` × `c = 16, 64` × `read`/`committed_write`, `workers = 0`, 4 alt passes): **`16/16 PASS`** (`-1.84%..+2.58%` TPS, `-5.98%..+2.76%` p99 against `3.0%` budget).
  - Paired 4-cell default `simple/64` confirmation on `4dcfc84` (`adb98bf`, 4 alt passes): **`4/4 PASS`** (`+0.07%..+1.04%` TPS, `-1.52%..+0.30%` p99).

---

## 4. Why the Gain Depends on `DISCARD ALL` Cost

Direct 1,000-RTT sequential `DISCARD ALL` timing on PostgreSQL `18.4` (`pg18-discard-all.json`):

| Database | `min` | `p50` | `mean` | `p95` | `p99` | `max` |
|---|---:|---:|---:|---:|---:|---:|
| **PostgreSQL `18.4`** | `0.0483 ms` | `0.0578 ms` | **`0.0584 ms`** | `0.0647 ms` | `0.0677 ms` | `0.0964 ms` |
| **HeliosDB-Nano `5.6.1`** | *Pending* | *Pending* | *Pending* | *Pending* | *Pending* | *Pending* |

Skipping a `0.058 ms` round-trip plus prepared-statement re-creation explains why `reset_on_owner_change = true` delivers `+54%..+65%` on PostgreSQL `18.4` prepared reads (and why `skip_clean_reset = true` alone skips `0%` of prepared statements while delivering `+24%..+36%` on simple reads). Any backend where `DISCARD ALL` is costlier sees a proportionally larger factor (to be measured directly on released `HeliosDB-Nano 5.6.1`).

---

## 5. Implications

| Flag | What is skipped | Still detected & reset | Cannot see (static SQL limit) | Do NOT use when |
|---|---|---|---|---|
| `default` (`false`/`false`) | Nothing (strict `DISCARD ALL` every tx) | Everything | N/A (safe baseline) | N/A |
| `skip_clean_reset = true` | `DISCARD ALL` on clean simple SQL | `SET`, `set_config`, `DO`, explicit UDFs, `TEMP TABLE`, `PREPARE`, `LISTEN`, advisory lock, `WITH HOLD`, `SET ROLE` | Triggers, views, column defaults, custom operators, rewrite rules | Shared login across tenants or session-mutating DB objects |
| `reset_on_owner_change = true` | `DISCARD ALL` for same owner on clean prepared/simple SQL | Same list as above (simple & extended, incl. same-batch `Close`) + owner identity change | Triggers, views, column defaults, custom operators, rewrite rules | Shared login across tenants with RLS or session-mutating DB objects |

Operational guide, verification script, and dual-instance configs: [`docs/recipes/fast-shared-connections.md`](../recipes/fast-shared-connections.md).

---

## 6. How to Reproduce

```bash
# Run against a local PostgreSQL 18.4 container (`postgres:18.4-bookworm`, trust auth, scale 10):
unset TOKIO_WORKER_THREADS
ulimit -n 65536
pgbench -h 127.0.0.1 -p 6432 -U postgres -n -c 64 -j 4 -T 10 -r \
  -l --log-prefix=/tmp/pglog/tx --sampling-rate=0.05 -S -M prepared postgres
```

Toggle `[pool_mode] skip_clean_reset` and `[pool_mode] reset_on_owner_change` across the same compiled `4.0.0` binary and compare TPS, p99, and `GET /api/stats` → `pools.idle_pool.resets_skipped_total`.
