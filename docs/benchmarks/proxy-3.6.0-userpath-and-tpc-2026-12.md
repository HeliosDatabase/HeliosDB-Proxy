# HeliosProxy `3.6.0` User-Path & `thread_per_core` Benchmark Evidence (`2026-12`)

This report archives the paired alternating benchmark runs used to validate HeliosProxy `3.6.0` (commit `ec2ee7d`) against `3.4.0` (`34a7fbd`) and `3.5.1` (`dbd48aa`) and to promote `[runtime] mode = "thread_per_core"` (`pin_cores = false`, `driver = "auto"`) to the default runtime.

Machine-readable dataset: [`proxy-3.6.0-userpath-and-tpc-2026-12.json`](proxy-3.6.0-userpath-and-tpc-2026-12.json).

---

## 1. Environment & Binaries

- **Host:** Linux `x86_64` (kernel `5.14`), `32` logical CPUs
- **Client driver:** `pgbench 18.4` (`-j 4 -n -T 12`, `0` failed transactions in every run)
- **Backends (loopback containers):**
  - **PostgreSQL 18.4** (`synchronous_commit = off`, `max_connections = 300`, `shared_buffers = 512MB`, `max_wal_size = 2GB`)
  - **HeliosDB-Nano 5.5.0** (`--auth trust --no-durable --max-connections 300 --physical-replication=false --archive=false`, `TOKIO_WORKER_THREADS=4`)
- **Proxy config:** `tr_enabled = true`, `tr_mode = "session"`, `max_pool_size = 32`, `workers = 4`, `ORDER=alternate`, `BUDGET_PCT=3.0` (`GATE_SCOPE=all`, reads and writes gated equally)

| Binary | Commit | SHA-256 |
|---|---|---|
| `heliosdb-proxy` `3.4.0` | `34a7fbd` | `68e42e80855cab672a6e4d0b73eda893e04fda180469d610b1c90a672f2f5094` |
| `heliosdb-proxy` `3.5.1` | `dbd48aa` | `ee1453de7350e99fae3b5665cd6a0e70462fb7c51e48727b60410036a186c1c6` |
| `heliosdb-proxy` `3.6.0` candidate | `ec2ee7d` | `b02956008eb1c588d30b3f5762d1f26446fdf7b7f056e243ead754578274ec27` |

---

## 2. Before (`3.5.1` `work_stealing`) → After (`3.6.0` `work_stealing`, `tpc_pinned`, `tpc_unpinned`)

Two stacked improvements compound in `transaction` pooling:
1. **`3.5.1` → `3.6.0` (`work_stealing`):** `+30.4%..+35.1%` TPS on prepared `transaction` pooling across both PostgreSQL 18.4 and HeliosDB-Nano 5.5.0 (pipelined missing `Parse`, direct waiter connection handoff, `Arc`-shared `SessionSettings`, and zero-lock prepared read bypass).
2. **`work_stealing` → `thread_per_core`:** an additional `+29%..+48%` TPS on top, delivering **`+70%..+94%` total TPS** over `3.5.1` and roughly halving p99 latency.

### 2.1 Prepared Protocol (`-M prepared`)

#### PostgreSQL 18.4 (`prepared`)

| Cell | Before: `3.5.1` (`work_stealing`) | After: `3.6.0` (`work_stealing`) | After: `3.6.0` (`tpc_pinned`) | After: `3.6.0` (`tpc_unpinned`) |
|---|---:|---:|---:|---:|
| `session/16/read` | `61,993` TPS (`0.36 ms`) | `61,625` (`-0.6%`, `0.36 ms`) | **`84,713`** (**`+36.7%`**, `0.23 ms`) | `83,545` (`+34.8%`, `0.27 ms`) |
| `session/16/committed_write` | `11,145` TPS (`1.76 ms`) | `11,237` (`+0.8%`, `1.74 ms`) | **`16,001`** (**`+43.6%`**, `1.20 ms`) | `15,293` (`+37.2%`, `1.38 ms`) |
| `transaction/16/read` | `29,491` TPS (`0.71 ms`) | `38,880` (`+31.8%`, `0.57 ms`) | **`51,145`** (**`+73.4%`**, `0.38 ms`) | `50,903` (`+72.6%`, `0.44 ms`) |
| `transaction/16/committed_write` | `7,019` TPS (`2.73 ms`) | `9,405` (`+34.0%`, `2.06 ms`) | **`13,049`** (**`+85.9%`**, `1.44 ms`) | `12,363` (`+76.1%`, `1.71 ms`) |
| `session/64/read` | `60,199` TPS (`1.63 ms`) | `59,945` (`-0.4%`, `1.63 ms`) | **`87,174`** (**`+44.8%`**, `0.88 ms`) | `85,566` (`+42.1%`, `0.92 ms`) |
| `session/64/committed_write` | `10,668` TPS (`7.69 ms`) | `10,788` (`+1.1%`, `7.38 ms`) | **`16,070`** (**`+50.6%`**, `4.47 ms`) | `14,953` (`+40.2%`, `5.48 ms`) |
| `transaction/64/read` | `28,137` TPS (`3.24 ms`) | `36,783` (`+30.7%`, `2.66 ms`) | **`51,534`** (**`+83.2%`**, `1.41 ms`) | `50,709` (`+80.2%`, `1.59 ms`) |
| `transaction/64/committed_write` | `6,731` TPS (`11.60 ms`) | `8,928` (`+32.6%`, `8.87 ms`) | **`13,082`** (**`+94.4%`**, `5.54 ms`) | `12,279` (`+82.4%`, `6.53 ms`) |

#### HeliosDB-Nano 5.5.0 (`prepared`)

| Cell | Before: `3.5.1` (`work_stealing`) | After: `3.6.0` (`work_stealing`) | After: `3.6.0` (`tpc_pinned`) | After: `3.6.0` (`tpc_unpinned`) |
|---|---:|---:|---:|---:|
| `session/16/read` | `62,391` TPS (`0.37 ms`) | `62,899` (`+0.8%`, `0.36 ms`) | `86,616` (`+38.8%`, `0.23 ms`) | **`89,449`** (**`+43.4%`**, `0.23 ms`) |
| `session/16/committed_write` | `10,707` TPS (`2.22 ms`) | `11,144` (`+4.1%`, `1.81 ms`) | `14,687` (`+37.2%`, `1.36 ms`) | **`14,841`** (**`+38.6%`**, `1.50 ms`) |
| `transaction/16/read` | `30,058` TPS (`0.72 ms`) | `40,330` (`+34.2%`, `0.56 ms`) | `51,261` (`+70.5%`, `0.43 ms`) | **`55,527`** (**`+84.7%`**, `0.40 ms`) |
| `transaction/16/committed_write` | `7,042` TPS (`2.83 ms`) | `9,512` (`+35.1%`, `2.11 ms`) | `12,180` (`+72.9%`, `1.79 ms`) | **`12,583`** (**`+78.7%`**, `1.69 ms`) |
| `session/64/read` | `63,232` TPS (`1.61 ms`) | `63,633` (`+0.6%`, `1.57 ms`) | `90,139` (`+42.6%`, `0.83 ms`) | **`93,223`** (**`+47.4%`**, `0.86 ms`) |
| `session/64/committed_write` | `11,128` TPS (`8.45 ms`) | `11,144` (`+0.1%`, `7.48 ms`) | `14,965` (`+34.5%`, `7.45 ms`) | **`15,668`** (**`+40.8%`**, `7.29 ms`) |
| `transaction/64/read` | `29,979` TPS (`3.08 ms`) | `40,059` (`+33.6%`, `2.46 ms`) | `53,143` (`+77.3%`, `1.45 ms`) | **`56,637`** (**`+88.9%`**, `1.51 ms`) |
| `transaction/64/committed_write` | `7,184` TPS (`10.94 ms`) | `9,365` (`+30.4%`, `8.84 ms`) | `12,555` (`+74.8%`, `8.64 ms`) | **`12,981`** (**`+80.7%`**, `7.13 ms`) |

### 2.2 Simple Protocol (`-M simple`)

| Backend & Cell | Before: `3.5.1` (`work_stealing`) | After: `3.6.0` (`work_stealing`) | After: `3.6.0` (`tpc_pinned`) | After: `3.6.0` (`tpc_unpinned`) |
|---|---:|---:|---:|---:|
| **PG** `session/16/read` | `55,868` (`0.39 ms`) | `56,513` (`+1.2%`, `0.39 ms`) | **`70,952`** (**`+27.0%`**, `0.28 ms`) | `69,696` (`+24.8%`, `0.31 ms`) |
| **PG** `session/16/committed_write` | `10,439` (`1.86 ms`) | `10,637` (`+1.9%`, `1.82 ms`) | **`13,978`** (**`+33.9%`**, `1.39 ms`) | `13,437` (`+28.7%`, `1.62 ms`) |
| **PG** `transaction/16/read` | `36,110` (`0.61 ms`) | `39,289` (`+8.8%`, `0.56 ms`) | **`50,569`** (**`+40.0%`**, `0.39 ms`) | `50,406` (`+39.6%`, `0.44 ms`) |
| **PG** `transaction/16/committed_write` | `9,440` (`2.07 ms`) | `9,671` (`+2.4%`, `2.02 ms`) | **`12,789`** (**`+35.5%`**, `1.60 ms`) | `12,459` (`+32.0%`, `1.56 ms`) |
| **PG** `transaction/64/read` | `34,345` (`2.85 ms`) | `37,374` (`+8.8%`, `2.62 ms`) | **`51,455`** (**`+49.8%`**, `1.41 ms`) | `49,642` (`+44.5%`, `1.61 ms`) |
| **PG** `transaction/64/committed_write` | `9,112` (`8.70 ms`) | `9,249` (`+1.5%`, `8.57 ms`) | **`13,043`** (**`+43.1%`**, `5.47 ms`) | `12,319` (`+35.2%`, `5.94 ms`) |
| **Nano** `session/16/read` | `58,652` (`0.39 ms`) | `59,631` (`+1.7%`, `0.38 ms`) | `77,203` (`+31.6%`, `0.26 ms`) | **`79,503`** (**`+35.5%`**, `0.26 ms`) |
| **Nano** `session/16/committed_write` | `10,500` (`1.92 ms`) | `10,622` (`+1.2%`, `1.87 ms`) | `13,270` (`+26.4%`, `1.63 ms`) | **`13,901`** (**`+32.4%`**, `1.54 ms`) |
| **Nano** `transaction/16/read` | `37,631` (`0.62 ms`) | `40,372` (`+7.3%`, `0.57 ms`) | `51,659` (`+37.3%`, `0.37 ms`) | **`54,352`** (**`+44.4%`**, `0.38 ms`) |
| **Nano** `transaction/16/committed_write` | `9,468` (`2.13 ms`) | `9,587` (`+1.3%`, `2.13 ms`) | **`12,498`** (**`+32.0%`**, `1.59 ms`) | `12,380` (`+30.8%`, `1.73 ms`) |
| **Nano** `transaction/64/read` | `36,532` (`2.77 ms`) | `40,210` (`+10.1%`, `2.46 ms`) | `53,379` (`+46.1%`, `1.44 ms`) | **`54,612`** (**`+49.5%`**, `1.54 ms`) |
| **Nano** `transaction/64/committed_write` | `9,592` (`8.74 ms`) | `9,569` (`-0.2%`, `8.53 ms`) | **`12,979`** (**`+35.3%`**, `8.06 ms`) | `12,819` (`+33.6%`, `7.64 ms`) |

### 2.3 Regression Check vs `3.4.0` (`work_stealing`, PG 18.4 `simple`, 8 balanced passes)

- **Result:** `8/8` cells PASS (`0` regressions `> 3.0%`), mean TPS **`+1.82%`** (median `+0.41%`), mean p99 **`-1.60%`** (median `-0.84%`).
- **`transaction/16/read`:** `+6.8%` TPS, `-6.0%` p99 (fixes the `3.5.0` `-2.5%` regression).
- **`transaction/64/read`:** `+7.0%` TPS, `-6.5%` p99.
- **`c=64` median RSS:** `90.6 MB` (`3.4.0`) → **`93.0 MB`** (`3.6.0`, down from an intermediate `130.1 MB` regression after sharing `SessionSettings` via `Arc`).

---

## 3. Full 128-Cell `thread_per_core` Matrix (`c = 16, 32, 64, 128`)

Evaluated by `scripts/bench-tpc-matrix.sh --eval-only` (`WORKERS=4`, `BUDGET_PCT=3.0`, `MIN_GAIN_PCT=10.0`, `PASSES=4`, `ORDER=alternate`):

- **Verdict:** **`PROMOTE_DEFAULT`** (`exit_code = 0`, `invalid = []`, `regressions = []`).

| Leg | Cells | Fails | Mean TPS d% | Med TPS d% | Min TPS d% | Max TPS d% | Mean p99 d% | Worst p99 d% | Best p99 d% |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `pg-simple-tpc_pinned` | 16 | 0 | +37.12% | +38.94% | +25.07% | +44.38% | -37.12% | -20.98% | -50.12% |
| `pg-simple-tpc_unpinned` | 16 | 0 | +30.46% | +31.14% | +22.91% | +36.09% | -28.77% | -11.38% | -41.24% |
| `pg-prepared-tpc_pinned` | 16 | 0 | +42.07% | +42.52% | +31.06% | +48.39% | -38.39% | -15.48% | -51.55% |
| `pg-prepared-tpc_unpinned` | 16 | 0 | +36.72% | +36.69% | +30.45% | +42.94% | -33.22% | -17.53% | -56.35% |
| `nano-simple-tpc_pinned` | 16 | 0 | +31.16% | +31.14% | +24.35% | +35.30% | -32.11% | -3.54% | -51.18% |
| `nano-simple-tpc_unpinned` | 16 | 0 | +34.00% | +33.64% | +28.62% | +38.94% | -27.82% | -1.40% | -44.28% |
| `nano-prepared-tpc_pinned` | 16 | 0 | +34.66% | +34.09% | +27.89% | +43.39% | -29.65% | -2.37% | -48.18% |
| `nano-prepared-tpc_unpinned` | 16 | 0 | +39.53% | +40.52% | +33.06% | +46.70% | -26.96% | -5.42% | -46.08% |

**Combined rollup (`64` cells per arm):**
- **`tpc_pinned` (`pin_cores = true`):** mean TPS **`+36.25%`** (PG **`+39.59%`**, Nano `+32.91%`), worst **`+24.35%`**, worst p99 **`-2.37%`**, `0` regressions.
- **`tpc_unpinned` (`pin_cores = false`):** mean TPS **`+35.18%`** (PG `+33.59%`, Nano **`+36.77%`**), worst **`+22.91%`**, worst p99 **`-1.40%`**, `0` regressions.

**Why `pin_cores` differs by subsystem:** On a dedicated Linux host fronting PostgreSQL, 1:1 physical-core pinning (`pin_cores = true`) maximizes cache locality (`+39.59%` vs `+33.59%`). When HeliosDB-Nano (`TOKIO_WORKER_THREADS=4`) shares the same host, unpinned workers (`pin_cores = false`) avoid core-0..3 contention (`+36.77%` vs `+32.91%`). The built-in default is therefore `mode = "thread_per_core"`, `pin_cores = false`, `driver = "auto"`, and PostgreSQL profiles explicitly set `pin_cores = true`. See [configuration.md#subsystem-runtime-defaults](../configuration.md#subsystem-runtime-defaults).

---

## 4. Live Correctness Gates (`ec2ee7d`)

- **4-PG 18.4 `sharding_battery`:** **`89/89` PASS** (`2,018` differential statements: `1,916` agree, `0` differ, `32` refused; `30/30` 2PC crash points clean).
- **2-shard HeliosDB-Nano 5.5.0 `HD001`–`HD003` handover drill:** **`1/1` PASS** (`1.25s`).
- `[sharding]` remains marked **`preview`** pending broader production soak.

---

## 5. Honest Methodology, Transparency & Limitations

1. **Thread accounting:** Both arms in Section 3 used `workers = 4` data-plane event loops. `work_stealing` runs `5` OS threads (`1` main + `4` `tokio-rt-worker`); `thread_per_core` runs `9` OS threads in the benchmark harness (`1` main + `4` `helios-w0..3` data-plane loops + `4` `tokio-rt-worker` coordinator threads because `TOKIO_WORKER_THREADS=4` was exported in the shell; without that env var, the coordinator is capped at `1–2` threads).
2. **Paired comparison structure:** `3.5.1` → `3.6.0` (`work_stealing`) was measured directly in Gate 3A, and `3.6.0` (`work_stealing`) → `thread_per_core` was measured directly in Gate 3B on the same host, binary, and container flags. Total `3.5.1` → `thread_per_core` percentages compare those archived medians.
3. **Host background jitter & pooling:** Persistent background services on the test host caused occasional single-pass burst outliers on 4-pass and 6-pass PG `simple` runs and `±2%` identical-binary self-checks. Accordingly, `3.4.0` and `3.5.1` PG `simple` comparisons pool `8` consecutive balanced alternating passes via `scripts/regress/compare-usertp.py` (`8/8` PASS each). A prior baseline self-check on the same harness passed `8/8` identical cells within `±2%` (`mean TPS -0.20%`, `mean p99 +0.12%`) and caught `8/8` planted `5%` slowdowns (`mean TPS -5.58%`).
4. **Row 14 (`reset_on_owner_change`):** Remains default **`false`**. In `transaction` pooling with `reset_on_owner_change = true`, `pgbench -M prepared` hit `ERROR: prepared statement "P_0" already exists` when sharing backend connections across same-owner clients without `DEALLOCATE ALL`.
5. **Row 21 (`10 MB` streaming & idle footprint):** Over `10` alternating passes (`3.6.0` vs `3.5.1`), `10 MB` result streaming was `-2.89%` on plaintext (`20.329 -> 20.934 ms`, recovered from `-11.33%` via adaptive `4 -> 16 -> 64 KiB` reserves) and `+4.45%` on TLS (`21.837 -> 20.908 ms`) — neither clears the `+5.0%` promotion threshold. In `--release`, `row21_idle_session_footprint_within_20kib_budget` measured **`28.6 KiB`** vs the `20 KiB` target (debug CI `<= 32 KiB` passes).

---

## 6. Reproduce

```bash
# Paired user-path gate (PostgreSQL 18.4 or Nano via BK=nano)
ORDER=alternate PASSES=4 CLIENTS="16 64" DUR=12 MODES="session transaction" \
  TOKIO_WORKER_THREADS=4 GATE_SCOPE=all BUDGET_PCT=3.0 \
  PGBENCH_PROTOCOL=prepared \
  scripts/perf-gate-userpath.sh <base-heliosdb-proxy> <cand-heliosdb-proxy> <label>

# Full 3-arm thread_per_core matrix (PG 18.4 + Nano, c=16..128)
OUT=<dir> BACKENDS="pg nano" WORKERS=4 CLIENTS="16 32 64 128" \
  PROTOCOLS="simple prepared" MODES="session transaction" \
  PASSES=4 ORDER=alternate DUR=12 BUDGET_PCT=3.0 MIN_GAIN_PCT=10.0 ARM3_MODE=tpc_unpinned \
  scripts/bench-tpc-matrix.sh <heliosdb-proxy> <label>
```
