# Recipe: Coordinator-Free 1-Hop Sharding on Vanilla PostgreSQL 14–18, RDS, or HeliosDB-Nano

> **Use case:** You outgrew a single PostgreSQL primary's write throughput, want Vitess-style horizontal sharding **without** installing Citus C extensions (e.g., on Amazon RDS, Aurora, vanilla PostgreSQL, or HeliosDB-Nano), and want single-hop routing with per-shard physical standby read offload.

---

## Why Extension-Free 1-Hop Proxy Sharding

- **Zero C extensions on backends:** Standard PostgreSQL `14–18`, RDS/Aurora, and HeliosDB-Nano `v5.x` nodes run unmodified.
- **1-hop routing (`16,384` slots):** Supports `hdb_slot_v1` (XXH64 matching Nano), `pg_hash`, `list`, `range`, `schema`, and `tenant` functions.
- **Writes, prepared statements and read offload:**
  - Splits multi-row `INSERT` and `COPY FROM STDIN` across shards.
  - Resolves omitted-column `INSERT INTO t VALUES (...)` / `COPY` via `columns`, DDL fan-out capture, or one-time `LIMIT 0` probing, failing closed (`0A000`) instead of silently misrouting.
  - `[[sharding.tables.key_columns]]` `family` defaults to `"auto"`, which handles integer literals and text keys.
  - `SET helios.tenant = '<tenant>'` pins **both** writes and predicate-less `SELECT` reads on `function = "tenant"` tables.
  - `two_phase_commit_mode = "auto"` runs SQL 2PC on PostgreSQL, with crash recovery from `two_phase_journal_dir`, and negotiates atomic-per-shard `auto_1pc_nano` on HeliosDB-Nano. PostgreSQL shards need `max_prepared_transactions` above 0.
  - `[load_balancer] read_write_split = true` sends autocommit reads of one shard or of several to the per-shard `replicas`. In a [recorded run](../benchmarks/top-arena-durability-parity-2026-12.md) of `3.3.1` with three HeliosDB-Nano shards, all `35,295` such reads went to standbys.

---

## Validated 2-Shard + Reference + Per-Shard Standby `proxy.toml`

```toml
listen_address = "0.0.0.0:6432"
admin_address = "127.0.0.1:9090"

[pool_mode]
mode = "transaction"
prepared_statement_mode = "track"

[load_balancer]
read_strategy = "least_connections"
read_write_split = true

[lag_routing]
enabled = true
causal_lsn = true

[health]
check_interval_secs = 2
check_query = "auto" # runs SELECT heliosdb_require_ready() on HeliosDB, SELECT 1 on PG
user = "postgres"

[sharding]
enabled = true
default_function = "hdb_slot_v1"
keyless_write = "refuse"
two_phase_commit = true
two_phase_commit_mode = "auto"
two_phase_journal_dir = "/var/lib/heliosproxy/2pc" # recovery after a crash; one directory per proxy

[[sharding.shards]]
id = "s0"
primary = "shard0-pri:5432"
replicas = ["shard0-ro:5432"]
slot_ranges = [[0, 8191]]

[[sharding.shards]]
id = "s1"
primary = "shard1-pri:5432"
replicas = ["shard1-ro:5432"]
slot_ranges = [[8192, 16383]]

[[sharding.tables]]
name = "orders"
class = "sharded"
colocation_group = "orders_g"
key_columns = [{ name = "tenant_id" }] # family defaults to "auto"

[[sharding.tables]]
name = "currencies"
class = "reference"

[[nodes]]
host = "shard0-pri"
port = 5432
role = "primary"

[[nodes]]
host = "shard0-ro"
port = 5432
role = "standby"

[[nodes]]
host = "shard1-pri"
port = 5432
role = "primary"

[[nodes]]
host = "shard1-ro"
port = 5432
role = "standby"
```

---

## Bootstrap, Inspect & Explain With `heliosdb-proxy shard`

```bash
# Auto-discover shard keys and colocation groups from an existing database
heliosdb-proxy shard discover --from-db postgres://postgres@shard0-pri:5432/appdb

# Explain routing offline or in psql
heliosdb-proxy shard explain -c proxy.toml --sql "SELECT * FROM orders WHERE tenant_id = 'acme'"
psql -h 127.0.0.1 -p 6432 -U postgres -c "EXPLAIN SHARD SELECT * FROM orders WHERE tenant_id = 'acme'"

# Validate config strictly
heliosdb-proxy check --strict -c proxy.toml
```

- Statements that the proxy routes or merges wrongly, and how to avoid them: [Limits](../sharding.md#limits)
- Complete sharding CLI, 2PC, `SHARD REFERENCE`, and handover reference: [docs/sharding.md](../sharding.md)
- Reproducible 3-cluster arena benchmarks: [docs/benchmarks/README.md](../benchmarks/README.md)
