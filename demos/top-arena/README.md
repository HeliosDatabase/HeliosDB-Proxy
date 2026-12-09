# `heliosdb-proxy top` 3-Cluster Live Arena

Reproducible Docker Compose environment that runs an **identical concurrent SQL workload** across three distinct database topologies simultaneously so you can watch how `heliosdb-proxy top` visualizes and controls them side by side:

1. **`nano`** — **Sharded HeliosDB-Nano** (`nano-shard-0`, `nano-shard-1`, `nano-shard-2`, 16,384 `hdb_slot_v1` hash slots) behind `nano-proxy` (`[sharding] enabled = true`).
2. **`pg`** — **PostgreSQL 18.4 HA Cluster** (`pg-primary` + 2 streaming WAL standbys `pg-replica-1`, `pg-replica-2`) behind `pg-proxy` (`read_write_split = true`, `read_strategy = "least_connections"`).
3. **`citus`** — **Citus 13 Distributed Cluster** (`citus-coord` + 2 workers `citus-worker-1`, `citus-worker-2`) behind `citus-proxy` with worker telemetry queried via `--db-url`.

Every container runs with an explicit role hostname inside the `helios-top-arena` bridge network and attaches `top` inside `top-console`.

## Prerequisites

- Docker and Docker Compose v2
- Built `heliosdb-proxy` binary (`cargo build --release --features all-features,postgres-topology`)
- `heliosdb-nano` binary (`NANO_BIN=/path/to/heliosdb-nano`)

## Quick Start

```bash
cd demos/top-arena

# 1. Start all 3 clusters and seed identical currencies + 240 tenant accounts
NANO_BIN=/path/to/heliosdb-nano ./demo.sh up

# 2. Run a timed 3-cluster workload benchmark and capture top snapshots
./demo.sh workload 20 8

# OR run continuous background / interactive workload while exploring live `top`
./workload.sh start --clients 8        # Continuous background traffic on all 3 clusters
./workload.sh status                   # Live QPS, row growth, and worker status
./workload.sh reset --resume           # Fast reset (~3s: clears proxy state/config + truncates & reseeds all 3 DBs + resumes load)
./workload.sh stop                     # Stop background traffic cleanly

# Foreground interactive controller ([r] reset+resume, [p] pause/resume, [q] quit)
./workload.sh run --clients 8

# 3. Inspect any cluster interactively with hot live tuning ([t], Enter=RAM, Ctrl+S=persist)
./demo.sh top nano
./demo.sh top pg
./demo.sh top citus
./demo.sh top all          # Unified fleet view across all 3 clusters at once

# 4. Tear down containers, volumes, and network cleanly
./demo.sh down
```

## What Each Interface Shows Under Identical Load

- **`top nano` (`F1 Topology` / `F2 Cluster/Shards`)**: `3. ROUTE: SHARD v1` with 3 green shard cards (`◆ shard-0`, `◆ shard-1`, `◆ shard-2`), equal ~33.3% key-routed traffic shares, live scatter-gather QPS from `SELECT COUNT(*), SUM(balance) FROM accounts`, and Nano `pg_stat_database` TPS + cache hits on `currencies`.
- **`top pg` (`F1 Topology` / `F6 Pools&HA`)**: `WR+TR` write conduit to `★ PRI pg-primary:5432` and `RO ok` read-offload conduits splitting `SELECT` traffic across `pg-replica-1:5432` and `pg-replica-2:5432`, streaming WAL lag, and PostgreSQL buffer hit ratio.
- **`top citus` (`F1 Topology` / `F3 Sessions&Locks`)**: Coordinator funnel through `★ PRI citus-coord:5432` alongside direct backend worker cards (`◈ WRK citus-worker-1:5432`, `◈ WRK citus-worker-2:5432`) fed by `--db-url` engine probes.
- **`[t]` Hot-Tune Drawer**: Adjust `load_balancer.read_strategy`, `pool_mode`, `[cache]` toggles, or rate limits live on any cluster with `Enter` (ephemeral in-memory) or `Ctrl+S` (persisted atomically to `/etc/helios/proxy.toml`), and revert with `u`.

## Optional Exercises: Parity (`--option-a` / `--option-b`) & High-TPS Stress (`--nano-fast`)

By default (`default` mode), the Nano shards run with stock engine settings (`time_travel_enabled = true`, `wal_sync_mode = "sync"`, `durable_commit = false`) while PostgreSQL HA and Citus run with `synchronous_commit = on`. Opt-in flags allow controlled comparisons without changing the default configuration:

- **`--option-a` (Strict Sync Durability Parity)**: Switches Nano shards to `--nano-profile parity` (`wal_sync_mode = "sync"`, `durable_commit = true`, `time_travel_enabled = false`) while keeping PostgreSQL HA & Citus at `synchronous_commit = on`.
- **`--option-b` (Async / Group-Commit Parity)**: Switches Nano shards to `--nano-fast` (`profile = "fast"`: `wal_sync_mode = "group_commit"`, `durable_commit = false`, `time_travel_enabled = false`) and switches PostgreSQL HA & Citus to `synchronous_commit = off` (`--pg-sync off`).
- **`--nano-fast` (`profile = "fast"`)**: Sets `wal_sync_mode = "group_commit"`, `durable_commit = false`, and `time_travel_enabled = false` without altering PG/Citus `synchronous_commit`.
- **`--nano-profile <default|safe|balanced|fast|fast_ingest|agent|parity>` / `--pg-sync <on|off>` / `--nano-offload <default|on|off>`**: Independent manual controls.
- **Examples**:
  ```bash
  # Option A (strict sync durability + no time-travel vs PG/Citus synchronous_commit=on):
  ./workload.sh reset --option-a
  ./demo.sh workload 20 8 --option-a
  # Option B (group_commit / async commit parity vs PG/Citus synchronous_commit=off):
  ./workload.sh reset --option-b
  ./demo.sh workload 20 8 --option-b
  # High-concurrency stress exercise in fast profile:
  ./workload.sh start --clients 32 --nano-fast
  # Restore standard defaults (Nano default profile + PG/Citus synchronous_commit=on):
  ./workload.sh reset
  # Or switch settings independently without wiping data:
  ./demo.sh nano-profile default
  ./demo.sh pg-sync on
  ```
