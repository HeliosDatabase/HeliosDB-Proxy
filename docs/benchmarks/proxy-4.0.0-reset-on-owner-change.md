# HeliosProxy `4.0.0` Benchmark: `reset_on_owner_change` & `skip_clean_reset`

- **Date:** `2027-01-01`
- **Binary:** HeliosProxy `4.0.0` (headline `c = 64` confirmed on commit `4dcfc84` / `adb98bf`, `all-features`, `rustc 1.95.0`; `4dcfc84..adb98bf` only adds `#[cfg(feature = "pool-modes")]` on `Word::qualified`, zero codegen change when `pool-modes` is enabled; PostgreSQL `c = 16, 128`, `workers = 4`, and durable arms measured on `d7af954` before allowing unqualified `current_setting()` for GUC multiplexing; all HeliosDB-Nano `5.6.1` arms and paired checks measured on `4dcfc84`) — **same binary** across all four modes; only `[pool_mode] skip_clean_reset` and `[pool_mode] reset_on_owner_change` differ.
- **Machine-readable dataset:** [`proxy-4.0.0-reset-on-owner-change.json`](proxy-4.0.0-reset-on-owner-change.json)
- **Operational guide:** [`docs/recipes/fast-shared-connections.md`](../recipes/fast-shared-connections.md)
- **Status:** Complete for **PostgreSQL `18.4`** (`452` cells, `0` failed transactions) and **HeliosDB-Nano `5.6.1`** (`452` matrix + relay cells + `240` durable-pair cells, `0` failed transactions, `runtime_mode = thread_per_core:24`). Never quote Nano numbers for PostgreSQL.

> **No blanket multiplier:** Gains depend strictly on workload type, protocol, concurrency, and durability settings. Prepared reads gain far more than simple writes or durable writes, and `skip_clean_reset = true` alone skips **`0%`** of prepared statements (zero gain or slight noise). Use the per-workload tables below — not a generic headline multiplier.

---

## 1. Headline Summary (`c = 64`, `transaction` pooling, `workers = 0`, non-durable)

In the table below, PostgreSQL ran with `fsync = off`, `synchronous_commit = off`, and HeliosDB-Nano `5.6.1` ran with `--no-durable` (`--data-dir /data` on a Docker volume). On spinning hard disks with safe writes enabled (Section 2.3 and Section 3.3), read gains persist (`+24%..+58%` PG, `+39%..+121%` Nano), while durable simple writes show no measurable difference (Nano `60`-pair log-scale geometric mean **`1.02×`**, 95% bootstrap CI **`0.96×–1.07×`**, median `1.03×`).

| Database | Workload | `default` (`false`/`false`) TPS (p99) | `skip_clean_reset = true` TPS (`%`, factor, p99) | `reset_on_owner_change = true` TPS (`%`, factor, p99) | `both = true` TPS (`%`, factor, p99) |
|---|---|---:|---:|---:|---:|
| **PostgreSQL `18.4`** | **Prepared read** *(headline)* | `91,091` (`1.54 ms`) | `90,394` (`-0.8%`, `0.99×`, `1.54 ms`) | **`149,957` (`+64.6%`, `1.65×`, `0.71 ms`)** | `149,657` (`+64.3%`, `1.64×`, `0.74 ms`) |
| **PostgreSQL `18.4`** | Prepared write | `11,131` (`25.89 ms`) | `10,979` (`-1.4%`, `0.99×`, `26.42 ms`) | `13,525` (`+21.5%`, `1.22×`, `23.36 ms`) | **`13,603` (`+22.2%`, `1.22×`, `22.63 ms`)** |
| **PostgreSQL `18.4`** | Prepared multi-stmt tx | `23,723` (`4.46 ms`) | `23,407` (`-1.3%`, `0.99×`, `4.49 ms`) | `30,672` (`+29.3%`, `1.29×`, `3.22 ms`) | **`30,917` (`+30.3%`, `1.30×`, `3.23 ms`)** |
| **PostgreSQL `18.4`** | Simple read | `94,437` (`1.51 ms`) | **`121,386` (`+28.5%`, `1.29×`, `1.15 ms`)** | `119,881` (`+26.9%`, `1.27×`, `1.15 ms`) | `118,840` (`+25.8%`, `1.26×`, `1.18 ms`) |
| **PostgreSQL `18.4`** | Simple write | `11,585` (`24.55 ms`) | **`12,071` (`+4.2%`, `1.04×`, `23.73 ms`)** | `11,911` (`+2.8%`, `1.03×`, `24.21 ms`) | `11,645` (`+0.5%`, `1.01×`, `24.89 ms`) |
| **PostgreSQL `18.4`** | Simple multi-stmt tx | `24,693` (`4.42 ms`) | **`27,018` (`+9.4%`, `1.09×`, `3.97 ms`)** | `26,694` (`+8.1%`, `1.08×`, `4.02 ms`) | `26,680` (`+8.0%`, `1.08×`, `4.05 ms`) |
| **HeliosDB-Nano `5.6.1`** | **Prepared read** *(headline)* | `68,659` (`1.36 ms`) | `66,801` (`-2.7%`, `0.97×`, `1.44 ms`) | **`158,569` (`+130.9%`, `2.31×`, `0.73 ms`)** | `153,479` (`+123.5%`, `2.23×`, `1.11 ms`) |
| **HeliosDB-Nano `5.6.1`** | Prepared write | `13,678` (`9.26 ms`) | `14,113` (`+3.2%`, `1.03×`, `7.46 ms`) | `18,904` (`+38.2%`, `1.38×`, `6.67 ms`) | **`19,162` (`+40.1%`, `1.40×`, `6.72 ms`)** |
| **HeliosDB-Nano `5.6.1`** | Prepared multi-stmt tx | `20,153` (`5.35 ms`) | `19,898` (`-1.3%`, `0.99×`, `5.99 ms`) | `28,045` (`+39.2%`, `1.39×`, `4.90 ms`) | **`28,948` (`+43.6%`, `1.44×`, `4.34 ms`)** |
| **HeliosDB-Nano `5.6.1`** | Simple read | `106,414` (`0.99 ms`) | **`156,318` (`+46.9%`, `1.47×`, `0.77 ms`)** | `151,787` (`+42.6%`, `1.43×`, `0.85 ms`) | `151,851` (`+42.7%`, `1.43×`, `0.83 ms`) |
| **HeliosDB-Nano `5.6.1`** | Simple write | `17,718` (`6.42 ms`) | `18,200` (`+2.7%`, `1.03×`, `6.42 ms`) | `17,920` (`+1.1%`, `1.01×`, `6.51 ms`) | **`18,702` (`+5.5%`, `1.06×`, `6.01 ms`)** |
| **HeliosDB-Nano `5.6.1`** | Simple multi-stmt tx | `27,918` (`4.09 ms`) | `28,898` (`+3.5%`, `1.03×`, `4.13 ms`) | `29,279` (`+4.9%`, `1.05×`, `3.86 ms`) | **`29,329` (`+5.1%`, `1.05×`, `3.85 ms`)** |

- **Smallest vs largest mean delta across `core_w0` (`c = 16..128`):**
  - **PostgreSQL `18.4`:**
    - `skip_clean_reset = true`: **`-2.9%`** (`c = 16` prepared `multi_stmt_tx`, `0%` skipped) to **`+35.8%`** (`1.36×`, `c = 128` simple read).
    - `reset_on_owner_change = true`: **`+1.7%`** (`c = 16` simple write) to **`+64.6%`** (`1.65×`, `c = 64` prepared read).
    - `both = true`: **`-1.0%`** (`c = 16` simple write) to **`+64.3%`** (`1.64×`, `c = 64` prepared read).
  - **HeliosDB-Nano `5.6.1`:**
    - `skip_clean_reset = true`: **`-3.8%`** (`c = 16` prepared read, `0%` skipped) to **`+49.7%`** (`1.50×`, `c = 128` simple read).
    - `reset_on_owner_change = true`: **`-1.7%`** (`c = 128` simple write; `-1.1%` at `c = 16` simple write) to **`+134.7%`** (`2.35×`, `c = 128` prepared read; `+130.9%` / `2.31×` mean and `2.35×` median at `c = 64`).
    - `both = true`: **`-1.7%`** (`c = 128` simple write) to **`+136.6%`** (`2.37×`, `c = 128` prepared read).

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

### 2.2 PostgreSQL `workers = 4` Comparison Arm (`c = 64`, `fsync = off`)

| Protocol | Workload | `default` TPS (p99) | `skip_clean_reset` TPS (`%`, p99) | `reset_on_owner_change` TPS (`%`, p99) | `both` TPS (`%`, p99) |
|---|---|---:|---:|---:|---:|
| `prepared` | `read` | `50,301` (`1.58 ms`) | `48,882` (`-2.8%`, `1.63 ms`) | `66,326` (`+31.9%`, `1.21 ms`) | **`67,538` (`+34.3%`, `1.18 ms`)** |
| `prepared` | `write` | `8,532` (`32.14 ms`) | `8,279` (`-3.0%`, `33.09 ms`) | `9,218` (`+8.0%`, `31.66 ms`) | **`9,259` (`+8.5%`, `30.06 ms`)** |
| `simple` | `read` | `49,918` (`1.57 ms`) | **`67,961` (`+36.1%`, `1.19 ms`)** | `62,809` (`+25.8%`, `1.27 ms`) | `63,088` (`+26.4%`, `1.26 ms`) |
| `simple` | `write` | `8,714` (`31.22 ms`) | **`8,847` (`+1.5%`, `30.97 ms`)** | `8,791` (`+0.9%`, `31.41 ms`) | `8,786` (`+0.8%`, `31.54 ms`) |

### 2.3 PostgreSQL Durable Commits Arm (`workers = 0`, `c = 64`, `fsync = on`, `synchronous_commit = on`)

| Protocol | Workload | `default` TPS (min–max, p99) | `skip_clean_reset` TPS (min–max, Δ, p99) | `reset_on_owner_change` TPS (min–max, Δ, p99) | `both` TPS (min–max, Δ, p99) |
|---|---|---:|---:|---:|---:|
| `prepared` | `read` | `91,087` (`89,886–92,324`, `1.57 ms`) | `89,744` (`87,295–91,284`, `-1.5%`, `1.59 ms`) | `142,746` (`142,255–143,247`, `+56.7%`, `0.74 ms`) | **`143,718` (`141,978–145,895`, `+57.8%`, `0.72 ms`)** |
| `prepared` | `write` | `408` (`371–442`, `899.8 ms`) | `374` (`363–386`, no measurable difference, `910.6 ms`) | `422` (`383–469`, no measurable difference, `862.0 ms`) | `361` (`314–399`, no measurable difference, `939.0 ms`) |
| `prepared` | `multi_stmt_tx` | `2,764` (`2,213–3,284`, `63.5 ms`) | `2,454` (`1,786–2,827`, no measurable difference, `94.1 ms`) | `2,956` (`2,618–3,194`, no measurable difference, `58.7 ms`) | `2,676` (`2,521–2,842`, no measurable difference, `68.3 ms`) |
| `simple` | `read` | `97,444` (`97,295–97,621`, `1.52 ms`) | **`124,504` (`122,087–126,471`, `+27.8%`, `1.05 ms`)** | `120,642` (`118,324–121,853`, `+23.8%`, `1.07 ms`) | `121,428` (`120,148–122,765`, `+24.6%`, `1.07 ms`) |
| `simple` | `write` | `432` (`399–486`, `869.4 ms`) | `394` (`357–427`, no measurable difference, `940.0 ms`) | `416` (`390–443`, no measurable difference, `895.8 ms`) | `405` (`353–506`, no measurable difference, `892.5 ms`) |

*With `fsync = on`, spinning-disk write flushes dominate durable writes (`314–506 TPS` across passes) and their pass-to-pass spread overlaps completely across modes (`no measurable difference`). These `3`-pass durable cells are **less certain** due to spinning-disk `fsync` variance. **Reads keep the full `+24%..+58%` gain** with tight, non-overlapping pass ranges.*

---

## 3. Full HeliosDB-Nano `5.6.1` Tables (Mean of 3 Alternating 10 s Passes, `0` Failed Txns)

Minimum safe version for `transaction`/`statement` pooling (including `reset_on_owner_change = true` and `skip_clean_reset = true`) is **HeliosDB-Nano `5.6.1`** (`ghcr.io/heliosdatabase/heliosdb-nano:5.6.1`, digest `sha256:64d51637...`), which fixes `DISCARD ALL`, `DISCARD TEMP`, and `DISCARD TEMPORARY` to drop session temporary tables before returning `CommandComplete` (verified live: SQLSTATE `42P01`, `5/5` `row14_live_isolation` modes, `50/50` checks PASS).

### 3.1 Core Matrix (`workers = 0`, `--no-durable`, `--data-dir /data`)

| Clients | Protocol | Workload | `default` TPS (p99) | `skip_clean_reset` TPS (`%`, factor, p99) | `reset_on_owner_change` TPS (`%`, factor, p99) | `both` TPS (`%`, factor, p99) |
|---:|---|---|---:|---:|---:|---:|
| 16 | `prepared` | `multi_stmt_tx` | `13,702` (`2.26 ms`) | `13,734` (`+0.2%`, `1.00×`, `2.08 ms`) | `18,184` (`+32.7%`, `1.33×`, `1.65 ms`) | `19,034` (`+38.9%`, `1.39×`, `1.61 ms`) |
| 16 | `prepared` | `read` | `64,512` (`0.39 ms`) | `62,059` (`-3.8%`, `0.96×`, `0.47 ms`) | `110,484` (`+71.3%`, `1.71×`, `0.22 ms`) | `111,094` (`+72.2%`, `1.72×`, `0.22 ms`) |
| 16 | `prepared` | `write` | `10,515` (`2.17 ms`) | `10,239` (`-2.6%`, `0.97×`, `2.27 ms`) | `12,989` (`+23.5%`, `1.24×`, `2.04 ms`) | `12,861` (`+22.3%`, `1.22×`, `2.29 ms`) |
| 16 | `simple` | `multi_stmt_tx` | `16,598` (`1.56 ms`) | `17,522` (`+5.6%`, `1.06×`, `1.49 ms`) | `17,074` (`+2.9%`, `1.03×`, `2.19 ms`) | `17,197` (`+3.6%`, `1.04×`, `1.52 ms`) |
| 16 | `simple` | `read` | `82,745` (`0.34 ms`) | `104,109` (`+25.8%`, `1.26×`, `0.23 ms`) | `101,775` (`+23.0%`, `1.23×`, `0.23 ms`) | `102,842` (`+24.3%`, `1.24×`, `0.23 ms`) |
| 16 | `simple` | `write` | `11,553` (`2.13 ms`) | `12,187` (`+5.5%`, `1.05×`, `1.97 ms`) | `11,422` (`-1.1%`, `0.99×`, `2.24 ms`) | `12,005` (`+3.9%`, `1.04×`, `2.07 ms`) |
| 64 | `prepared` | `multi_stmt_tx` | `20,153` (`5.35 ms`) | `19,898` (`-1.3%`, `0.99×`, `5.99 ms`) | `28,045` (`+39.2%`, `1.39×`, `4.90 ms`) | `28,948` (`+43.6%`, `1.44×`, `4.34 ms`) |
| 64 | `prepared` | `read` | `68,659` (`1.36 ms`) | `66,801` (`-2.7%`, `0.97×`, `1.44 ms`) | `158,569` (`+130.9%`, `2.31×`, `0.73 ms`) | `153,479` (`+123.5%`, `2.23×`, `1.11 ms`) |
| 64 | `prepared` | `write` | `13,678` (`9.26 ms`) | `14,113` (`+3.2%`, `1.03×`, `7.46 ms`) | `18,904` (`+38.2%`, `1.38×`, `6.67 ms`) | `19,162` (`+40.1%`, `1.40×`, `6.72 ms`) |
| 64 | `simple` | `multi_stmt_tx` | `27,918` (`4.09 ms`) | `28,898` (`+3.5%`, `1.03×`, `4.13 ms`) | `29,279` (`+4.9%`, `1.05×`, `3.86 ms`) | `29,329` (`+5.1%`, `1.05×`, `3.85 ms`) |
| 64 | `simple` | `read` | `106,414` (`0.99 ms`) | `156,318` (`+46.9%`, `1.47×`, `0.77 ms`) | `151,787` (`+42.6%`, `1.43×`, `0.85 ms`) | `151,851` (`+42.7%`, `1.43×`, `0.83 ms`) |
| 64 | `simple` | `write` | `17,718` (`6.42 ms`) | `18,200` (`+2.7%`, `1.03×`, `6.42 ms`) | `17,920` (`+1.1%`, `1.01×`, `6.51 ms`) | `18,702` (`+5.5%`, `1.06×`, `6.01 ms`) |
| 128 | `prepared` | `multi_stmt_tx` | `21,027` (`8.05 ms`) | `20,999` (`-0.1%`, `1.00×`, `8.04 ms`) | `32,172` (`+53.0%`, `1.53×`, `6.64 ms`) | `32,047` (`+52.4%`, `1.52×`, `6.47 ms`) |
| 128 | `prepared` | `read` | `69,460` (`2.35 ms`) | `69,841` (`+0.6%`, `1.00×`, `2.31 ms`) | `163,017` (`+134.7%`, `2.35×`, `1.14 ms`) | `164,349` (`+136.6%`, `2.37×`, `1.10 ms`) |
| 128 | `prepared` | `write` | `14,608` (`12.76 ms`) | `14,707` (`+0.7%`, `1.01×`, `11.93 ms`) | `21,318` (`+45.9%`, `1.46×`, `10.99 ms`) | `21,431` (`+46.7%`, `1.47×`, `11.13 ms`) |
| 128 | `simple` | `multi_stmt_tx` | `30,110` (`6.59 ms`) | `31,237` (`+3.7%`, `1.04×`, `6.82 ms`) | `30,983` (`+2.9%`, `1.03×`, `6.63 ms`) | `31,279` (`+3.9%`, `1.04×`, `6.47 ms`) |
| 128 | `simple` | `read` | `107,815` (`1.62 ms`) | `161,442` (`+49.7%`, `1.50×`, `1.14 ms`) | `160,596` (`+49.0%`, `1.49×`, `1.16 ms`) | `160,733` (`+49.1%`, `1.49×`, `1.22 ms`) |
| 128 | `simple` | `write` | `20,807` (`11.10 ms`) | `21,280` (`+2.3%`, `1.02×`, `10.93 ms`) | `20,445` (`-1.7%`, `0.98×`, `11.50 ms`) | `20,462` (`-1.7%`, `0.98×`, `11.73 ms`) |

*Median ratios over the 3 passes for `reset_on_owner_change = true`: prepared read `1.69×` (`c = 16`), `2.35×` (`c = 64`), `2.36×` (`c = 128`); simple read `1.24×–1.49×`; prepared write `1.26×–1.45×`; prepared `multi_stmt_tx` `1.28×–1.53×`; simple write `0.99×–1.03×`.*

### 3.2 Nano `5.6.1` `workers = 4` Comparison Arm (`c = 64`, `--no-durable`)

| Protocol | Workload | `default` TPS (p99) | `skip_clean_reset` TPS (`%`, factor, p99) | `reset_on_owner_change` TPS (`%`, factor, p99) | `both` TPS (`%`, factor, p99) |
|---|---|---:|---:|---:|---:|
| `prepared` | `read` | `56,302` (`1.55 ms`) | `54,013` (`-4.1%`, `0.96×`, `1.65 ms`) | `69,289` (`+23.1%`, `1.23×`, `1.19 ms`) | `70,175` (`+24.6%`, `1.25×`, `1.17 ms`) |
| `prepared` | `write` | `9,288` (`8.83 ms`) | `8,948` (`-3.7%`, `0.96×`, `9.14 ms`) | `9,878` (`+6.4%`, `1.06×`, `8.05 ms`) | `9,902` (`+6.6%`, `1.07×`, `8.01 ms`) |
| `simple` | `read` | `53,932` (`1.50 ms`) | `74,311` (`+37.8%`, `1.38×`, `1.08 ms`) | `67,823` (`+25.8%`, `1.26×`, `1.17 ms`) | `67,513` (`+25.2%`, `1.25×`, `1.17 ms`) |
| `simple` | `write` | `9,584` (`8.12 ms`) | `9,711` (`+1.3%`, `1.01×`, `8.13 ms`) | `9,536` (`-0.5%`, `0.99×`, `8.03 ms`) | `9,562` (`-0.2%`, `1.00×`, `8.11 ms`) |

### 3.3 Nano `5.6.1` Durable Commits Arm (`workers = 0`, `c = 64`, `--durable` on Docker volume)

*Note: the 3-pass durable cells below (especially writes and `prepared multi_stmt_tx`) are **less certain** due to high spinning-disk `fsync` variance. See the 60-pair alternating follow-up below for `simple write` and `prepared write`.*

| Protocol | Workload | `default` TPS (min–max, p99) | `skip_clean_reset` TPS (min–max, Δ, p99) | `reset_on_owner_change` TPS (min–max, Δ, p99) | `both` TPS (min–max, Δ, p99) |
|---|---|---:|---:|---:|---:|
| `prepared` | `multi_stmt_tx` *(less certain)* | `3,503` (`2,957–4,350`, `53.68 ms`) | `2,990` (`2,907–3,039`, no measurable difference, `64.57 ms`) | `3,972` (`3,720–4,332`, no measurable difference, `49.00 ms`) | `3,696` (`3,580–3,770`, no measurable difference, `57.86 ms`) |
| `prepared` | `read` | `69,577` (`69,414–69,736`, `1.28 ms`) | `69,361` (`68,949–70,044`, no measurable difference, `1.27 ms`) | `153,791` (`152,911–154,302`, `+121.0%`, `0.60 ms`) | `153,247` (`151,272–154,826`, `+120.3%`, `0.60 ms`) |
| `prepared` | `write` *(less certain; see 60-pair below)* | `2,700` (`2,203–2,977`, `72.38 ms`) | `2,938` (`2,802–3,198`, no measurable difference, `80.74 ms`) | `3,048` (`2,684–3,289`, no measurable difference, `65.25 ms`) | `3,324` (`3,113–3,684`, `+23.1%`, `59.28 ms`) |
| `simple` | `read` | `106,767` (`106,586–106,930`, `0.93 ms`) | `150,275` (`149,884–150,906`, `+40.8%`, `0.72 ms`) | `149,851` (`148,161–151,471`, `+40.4%`, `0.69 ms`) | `148,785` (`147,627–150,118`, `+39.4%`, `0.68 ms`) |
| `simple` | `write` *(less certain; see 60-pair below)* | `2,983` (`2,821–3,224`, `67.48 ms`) | `2,835` (`2,674–3,106`, no measurable difference, `60.37 ms`) | `2,772` (`2,380–3,452`, no measurable difference, `93.81 ms`) | `2,722` (`2,189–3,270`, no measurable difference, `79.22 ms`) |

#### 60-Pair Alternating Follow-Up on Nano `5.6.1` `--durable` Writes (`c = 64`, `workers = 0`)

Because the 3-pass `simple write` run showed a noisy `2,485` vs `2,904` median (`0.86×`, `2,380–3,452` range), we ran **`60` alternating pairs** (`default` vs `reset_on_owner_change = true`, `10 s` each, `0` failed txns) and analyzed per-pair ratios on the **log scale** (geometric mean with a **95% bootstrap confidence interval**, `20,000` resamples). With this spread under durable commits, the **`±3%` precision target was not reached** within the `60`-pair cap.

| Workload | Pairs (`n`) | `default` median TPS (min–max, p50 / p99) | `rooc = true` median TPS (min–max, p50 / p99) | Geometric mean ratio (`95%` bootstrap CI) | Paired median ratio | Faster pairs | Resets skipped |
|---|---:|---:|---:|---:|---:|---:|---:|
| `simple write` | `60` | `3,257` (`2,352–4,171`, `15.87 / 67.14 ms`) | `3,392` (`1,713–4,149`, `14.58 / 67.57 ms`) | **`1.02×`** (`0.96×–1.07×`) | **`1.03×`** | `35 / 60` | **`100.0%`** |
| `prepared write` | `60` | `3,021` (`1,446–4,082`, `17.08 / 73.44 ms`) | `3,635` (`2,101–4,245`, `13.32 / 68.94 ms`) | **`1.20×`** (`1.13×–1.27×`) | **`1.19×`** | `48 / 60` | **`100.0%`** |

- **Finding:** `durable simple write` shows **no measurable difference** — the `0.86×` of the initial 3 passes is **not confirmed**. Every transaction across all `60` pairs skipped reset (`resets_skipped_total == parked_total`, **`0` `DISCARD ALL` statements sent**); the earlier spread came from spinning-disk RAID `fsync` jitter (`p99` ranging `50–222 ms`). `durable prepared write` shows a **real gain** (**`1.20×`**, 95% bootstrap CI **`1.13×–1.27×`**, median **`1.19×`**) because skipping `DISCARD ALL` and `Parse` re-creation cuts round-trips around the disk-bound commit.

---

## 4. Method & Release Regression Check (`v3.6.1 → 4.0.0`)

- **Hardware class:** 16-core / 32-thread server (4 NUMA nodes, 24 CPUs exposed without `TOKIO_WORKER_THREADS`), spinning-disk RAID, loopback Docker networking.
- **Same binary & settings:** Identical `4.0.0` binary (`4dcfc84`, same `pool-modes` codegen as `adb98bf`, `all-features`, `rustc 1.95.0`) across all four modes (`d7af954` for PG `c = 16, 128`, `workers = 4`, and durable arms; `pooling_mode = "transaction"`, `max_pool_size = 64`, `TOKIO_WORKER_THREADS` unset, `ulimit -n 65536`). Nano `5.6.1` used `--data-dir /data` on a fresh Docker volume for both `--no-durable` and `--durable` (avoiding Docker's 64 MB `/dev/shm` limit).
- **Order & spread:** 3 alternating passes (`10 s` per pass, `0` failed transactions) rotating mode order per pass; `p99` computed from `pgbench --log --sampling-rate` per-transaction microsecond logs (`0.05` reads, `0.25` writes, `1.0` durable).
- **Release regression checks (`v3.6.1` → `4.0.0`, default flags, `workers = 0`, 4 alt passes):**
  - **PostgreSQL `18.4`:** `16/16 PASS` (`d7af954`, `-1.84%..+2.58%` TPS, `-5.98%..+2.76%` p99) + `4/4 PASS` `simple/64` confirmation (`4dcfc84`, `+0.07%..+1.04%` TPS, `-1.52%..+0.30%` p99).
  - **HeliosDB-Nano `5.6.1`:** Paired median TPS ratios across all `16` cells are **`0.990×–1.014×`** (`0` failed txns, `thread_per_core:24`). Mean `p99` was within `3.0%` on `13/16` cells; three `session` read cells tripped the `3.0%` mean `p99` threshold under host load (`load1` median `19.42`, flat TPS `-0.34%..+0.02%`): `session prepared c=16` (`0.181 → 0.189 ms`, `+4.14%`), `session prepared c=64` (`0.528 → 0.547 ms`, `+3.50%`), and `session simple c=16` (`0.205 → 0.218 ms`, `+6.35%`).

---

## 5. Why the Gain Is Larger on Nano `5.6.1` (`DISCARD ALL` Cost)

Direct 1,000-RTT sequential `DISCARD ALL` timing (`50` warm-up RTTs):

| Database | `min` | `p50` | `mean` | `p95` | `p99` | `max` |
|---|---:|---:|---:|---:|---:|---:|
| **PostgreSQL `18.4`** | `0.0483 ms` | `0.0578 ms` | **`0.0584 ms`** | `0.0647 ms` | `0.0677 ms` | `0.0964 ms` |
| **HeliosDB-Nano `5.6.1`** | `0.0846 ms` | `0.0942 ms` | **`0.0939 ms`** | `0.1018 ms` | `0.1079 ms` | `0.1274 ms` |

`DISCARD ALL` on HeliosDB-Nano `5.6.1` takes **`0.0939 ms`** mean — **`1.61×`** the `0.0584 ms` cost on PostgreSQL `18.4`. Skipping that round-trip plus prepared-statement re-creation explains why `reset_on_owner_change = true` delivers `+71%..+135%` (`1.71×–2.35×`) on Nano `5.6.1` prepared reads vs `+54%..+65%` (`1.54×–1.65×`) on PostgreSQL `18.4` prepared reads (and why `skip_clean_reset = true` alone skips **`0%`** of prepared statements on both databases).

---

## 6. Clear Rule: When to Switch On vs Keep `false`

| Engine | Minimum safe version | Switch ON when | Keep `false` (default) when |
|---|---|---|---|
| **PostgreSQL `14–18`** | Any supported (`18.4` measured) | One trusted app per DB login; short prepared statements (`reset_on_owner_change = true`: `+54%..+65%` reads, `+22%..+30%` non-durable writes) or plain simple CRUD (`skip_clean_reset = true`: `+24%..+36%` reads). | Multiple untrusted tenants share a login with RLS, app uses temp tables/`LISTEN`/advisory locks/`WITH HOLD`/`SET` without `LOCAL`, or triggers/views/defaults/operators/rules mutate session state. |
| **HeliosDB-Nano** | **`5.6.1`** *(fixes `DISCARD ALL` / `DISCARD TEMP` temp-table cleanup)* | Same trust boundary as above on **`5.6.1+`**: `reset_on_owner_change = true` for prepared workloads (`+71%..+135%` reads, `+24%..+46%` non-durable writes, `1.20×` durable prepared writes); `skip_clean_reset = true` for plain simple reads (`+26%..+50%`). | **Any Nano `< 5.6.1`**, shared multi-tenant login, or workloads relying on durable simple-write gains (no measurable difference). |

Operational guide, verification script, and dual-instance configs: [`docs/recipes/fast-shared-connections.md`](../recipes/fast-shared-connections.md).

---

## 7. How to Reproduce

```bash
# PostgreSQL 18.4 (`postgres:18.4-bookworm`, trust auth, scale 10) or
# HeliosDB-Nano 5.6.1 (`ghcr.io/heliosdatabase/heliosdb-nano:5.6.1 --data-dir /data --auth trust --no-durable`, scale 10):
unset TOKIO_WORKER_THREADS
ulimit -n 65536
pgbench -h 127.0.0.1 -p 6432 -U postgres -n -c 64 -j 4 -T 10 -r \
  -l --log-prefix=/tmp/pglog/tx --sampling-rate=0.05 -S -M prepared postgres
```

Toggle `[pool_mode] skip_clean_reset` and `[pool_mode] reset_on_owner_change` across the same compiled `4.0.0` binary and compare TPS, p99, and `GET /api/stats` → `pools.idle_pool.resets_skipped_total`.
