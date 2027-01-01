# Top-Arena Durability-Parity Benchmark Suite (`2026-12`)

This directory archives reproducible benchmark results, JSON summaries, and automation scripts comparing three 3-node database clusters behind identical `HeliosProxy` instances inside [`demos/top-arena/`](../../demos/top-arena/README.md):

1. **HeliosDB-Nano v5.0.0** — 3 primary shards (`16,384` `hdb_slot_v1` slots across `nano-shard-0..2`, `0` standbys per shard)
2. **PostgreSQL 18.4 HA** — 1 primary + 2 async streaming standbys (`pg-primary`, `pg-replica-1`, `pg-replica-2`) with `[load_balancer] read_write_split = true`
3. **Citus 13.0.1** — 1 coordinator + 2 distributed workers (`citus-coord`, `citus-worker-1`, `citus-worker-2`)

---

## Files in This Directory

| File | Purpose |
| :--- | :--- |
| [proxy-4.0.0-reset-on-owner-change.md](proxy-4.0.0-reset-on-owner-change.md) | HeliosProxy `4.0.0` transaction-pool reset-skipping benchmark (`default`, `skip_clean_reset`, `reset_on_owner_change`, `both`) on PostgreSQL `18.4` (`452` cells) and HeliosDB-Nano `5.6.1` (`452` matrix + relay cells + `60`-pair durable-write log-scale geometric-mean/bootstrap CI follow-up; `DISCARD ALL` direct timings `0.0584 ms` PG vs `0.0939 ms` Nano) |
| [proxy-4.0.0-reset-on-owner-change.json](proxy-4.0.0-reset-on-owner-change.json) | Machine-readable dataset for the `4.0.0` fast-shared-connections benchmark matrix |
| [proxy-3.6.0-userpath-and-tpc-2026-12.md](proxy-3.6.0-userpath-and-tpc-2026-12.md) | HeliosProxy `3.6.0` paired user-path gates (`3.4.0` / `3.5.1` → `3.6.0`, PG `18.4` & Nano `5.5.0`, `0` regressions) and 128-cell `thread_per_core` matrix (`PROMOTE_DEFAULT`, `+36.25%` pinned / `+35.18%` unpinned mean TPS, `+70%..+94%` stacked over `3.5.1`), plus live sharding/handover proofs and honest methodology notes |
| [proxy-3.6.0-userpath-and-tpc-2026-12.json](proxy-3.6.0-userpath-and-tpc-2026-12.json) | Machine-readable dataset for the `3.6.0` user-path gates, 8-leg `thread_per_core` matrix, RSS, Row 14/21 findings, and live correctness gates |
| [top-arena-durability-parity-2026-12.md](top-arena-durability-parity-2026-12.md) | Complete methodology, live durability parameters, Simultaneous + Isolated tables, `HeliosProxy v3.3.1` sharded `-M prepared` + standby offload drills, and Before-vs-After `nano-lgwr` comparison |
| [top-arena-durability-parity-2026-12.json](top-arena-durability-parity-2026-12.json) | Machine-readable dataset across all 9 parity suites (`27` `pgbench` runs including Option A `c=64`, `0` failed transactions), `HeliosProxy v3.3.1` sharded/standby drills, and baseline deltas |
| [proxy-3.2.0-baseline-2026-12.md](proxy-3.2.0-baseline-2026-12.md) | HeliosProxy `3.2.0` single-node PG 18.4 regression baseline (`r1` / passing `r3`, `synchronous_commit = off`), PgBouncer `2–3.5×` read comparison, sub-millisecond average proxy latency (`+0.10 to +0.83 ms`), and durable OLTP pool note |
| [summary.json](summary.json) | Machine-readable rollup linking historical `3.3.x` arena/HA/Criterion results and the `3.6.0` user-path and `thread_per_core` matrix summary |
| [../repo-stats.json](../repo-stats.json) | Small repo-maintained metadata manifest (`operator_skills_count`, verified PG-wire engine count) consumed lazily by the website |
| [scripts/setup-environment.sh](scripts/setup-environment.sh) | Helper to boot, tear down, switch between `stock` / `option-a` / `option-b` / `custom` cluster settings, and verify live Nano/PG/Citus durability configs |
| [scripts/reproduce-durability-parity.sh](scripts/reproduce-durability-parity.sh) | Turnkey runner reproducing all 9 simultaneous + isolated suites (or any filtered subset of cluster/option/mode) |
| [scripts/parse-parity-results.py](scripts/parse-parity-results.py) | Standalone Python 3 parser producing Markdown summary tables + JSON receipts from raw `pgbench` / `top` logs |

### Underlying Arena Harness Assets ([`demos/top-arena/`](../../demos/top-arena/))

- Orchestration & lifecycle: [`demo.sh`](../../demos/top-arena/demo.sh), [`workload.sh`](../../demos/top-arena/workload.sh), [`docker-compose.yml`](../../demos/top-arena/docker-compose.yml), [`Dockerfile.runtime`](../../demos/top-arena/Dockerfile.runtime)
- Proxy configs: [`nano-proxy.toml`](../../demos/top-arena/configs/nano-proxy.toml), [`pg-proxy.toml`](../../demos/top-arena/configs/pg-proxy.toml), [`citus-proxy.toml`](../../demos/top-arena/configs/citus-proxy.toml)
- Container init & seeding scripts: [`nano-shard-entrypoint.sh`](../../demos/top-arena/scripts/nano-shard-entrypoint.sh), [`pg-primary-init.sh`](../../demos/top-arena/scripts/pg-primary-init.sh), [`pg-replica-entrypoint.sh`](../../demos/top-arena/scripts/pg-replica-entrypoint.sh), [`bootstrap-clusters.sh`](../../demos/top-arena/scripts/bootstrap-clusters.sh), [`reset-clusters.sh`](../../demos/top-arena/scripts/reset-clusters.sh)
- Benchmark SQL script: [`workload.sql`](../../demos/top-arena/sql/workload.sql)

---

## Option Modes Supported

| Mode | Flag | Nano Shard Config | PG 18.4 HA & Citus Config |
| :--- | :--- | :--- | :--- |
| **Stock Defaults** | `stock` | `wal_sync_mode = "sync"`, `durable_commit = false`, `time_travel_enabled = true` | `fsync = on`, `synchronous_commit = on` |
| **Option A (Sync Parity)** | `--option-a` | `wal_sync_mode = "sync"`, `durable_commit = true`, `time_travel_enabled = false` (`nano-lgwr` redo ring) | `fsync = on`, `synchronous_commit = on` |
| **Option B (Async Parity)** | `--option-b` | `profile = "fast"` (`wal_sync_mode = "group_commit"`, `durable_commit = false`, `time_travel_enabled = false`) | `fsync = on`, `synchronous_commit = off` |

---

## Quick Reproduction Examples

```bash
# 1. Boot clean arena containers & verify live durability settings (optional NANO_BIN / PROXY_BIN overrides):
./docs/benchmarks/scripts/setup-environment.sh up
./docs/benchmarks/scripts/setup-environment.sh verify

# 2. Run the full 9-suite matrix (Stock + Option A c=8,24,64 + Option B, simultaneous & isolated):
./docs/benchmarks/scripts/reproduce-durability-parity.sh --hard-reset \
  --json-out "$HOME/.cache/helios-builds/parity-results.json"

# 3. Run only Option A isolated single-cluster benchmarks for Nano vs PG vs Citus:
./docs/benchmarks/scripts/reproduce-durability-parity.sh \
  --suite option-a --mode isolated --keep-logs

# 4. Run only Option B simultaneous runs on a custom concurrency schedule:
./docs/benchmarks/scripts/reproduce-durability-parity.sh \
  --suite option-b --mode simultaneous --clients-parity 8,16,32

# 5. Switch environments manually for interactive `demo.sh top <nano|pg|citus|all>` inspection:
./docs/benchmarks/scripts/setup-environment.sh switch option-a
./docs/benchmarks/scripts/setup-environment.sh verify
./docs/benchmarks/scripts/setup-environment.sh switch stock

# 6. Parse saved raw logs later:
./docs/benchmarks/scripts/parse-parity-results.py "$HOME/.cache/helios-builds/top-arena-parity-results/<timestamp>"
```
