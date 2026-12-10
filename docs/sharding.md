# Intelligent Sharding (`PX-W09`, `S0`–`S5`)

HeliosProxy provides built-in, application-transparent sharding over PostgreSQL 14–18 (`pg_hash` / `PARTITION BY HASH` compatible), HeliosDB-Nano (`hdb_slot_v1` 16,384-slot map), list/range/schema/tenant/data-residency topologies, parallel cross-shard scatter-gather, multi-row/COPY splits, durable `fsync` Two-Phase Commit, slot-range live migration holds, and shard-skew advisory.

When `[sharding] enabled = false` (default), `ServerState::sharding` is `None` and the unsharded relay hot path takes zero additional allocations and incurs no measurable throughput/latency cost.

## Routing Functions

| Function | Description |
|---|---|
| `hdb_slot_v1` | Canonical 16,384-slot xxHash64 over type-prefixed canonical key bytes matching `HeliosDB-Nano` bit-for-bit across integers, booleans, floats (`-0.0`, `NaN`), decimals, strings, bytea, dates, timestamps, times, UUIDs, and composite keys. |
| `pg_hash` | Exact PostgreSQL `hash*_extended` (`lookup3` with seed `0x7A5B22367996DCFD`) + `hash_combine64` (`0x49a0f4dd15e5a8e3`) parity across native PG `PARTITION BY HASH` types. |
| `list` / `range` | Explicit value-to-shard mapping (`list_values`) or ordered half-open lexicographical bounds (`range_bounds = [start, end)`). |
| `schema` / `tenant` | Routes by qualified schema name (`schemas = [...]`) or authenticated/session tenant (`tenants = [...]`). |

## Configuration (`[sharding]`)

```toml
[sharding]
enabled = true
default_function = "hdb_slot_v1"   # hdb_slot_v1 | pg_hash | list | range | schema | tenant
keyless_write = "refuse"           # refuse (0A000) | fan_out
partial_results = "fail"           # fail | warn (NoticeResponse 01000)
max_merge_memory_bytes = 67108864  # SQLSTATE 53200 cap for scatter-gather buffers
max_scatter_wait_ms = 5000
two_phase_commit = true
two_phase_commit_mode = "auto"     # auto (2PC on PG, 1PC on Nano) | off | on (strict)
# two_phase_journal_dir = "/var/lib/heliosproxy/2pc"
epoch_pinning = false
reference_broadcast_guc = true

[[sharding.shards]]
id = "s0"
primary = "127.0.0.1:5432"
# replicas = ["127.0.0.1:5442"]     # Optional per-shard standbys when [load_balancer] read_write_split = true
slot_ranges = [[0, 8191]]

[[sharding.shards]]
id = "s1"
primary = "127.0.0.1:5433"
slot_ranges = [[8192, 16383]]

[[sharding.tables]]
name = "orders"
class = "sharded"                  # sharded | reference
colocation_group = "orders_g"
key_columns = [{ name = "tenant_id" }] # family defaults to "auto" (or "text", "integer", "uuid", ...)
# columns = ["id", "tenant_id", "amount"] # Optional: resolved automatically via CREATE TABLE or LIMIT 0 probe

[[sharding.tables]]
name = "currencies"
class = "reference"
```

## SQL Diagnostics, Overrides & Extended Protocol

- **Overrides & Tenant Pinning**: `/*helios:shard=<id|all>*/` comments and `SET helios.shard = '<id|all>'` / `RESET helios.shard` explicitly target a shard or fan out across all shards. On `function = "tenant"` tables, `SET helios.tenant = '<tenant>'` / `SHOW helios.tenant` / `RESET helios.tenant` (cleared on `RESET ALL` / `DISCARD ALL`) pin both writes and `SELECT` reads—with or without non-key `WHERE` filters—to the configured tenant shard or its `hdb_slot_v1` hash fallback, while explicit `WHERE <key_col> = ...` predicates override the session tenant.
- **Key Family Inference (`family = "auto"`)**: Omitting `family` on `[[sharding.tables.key_columns]]` defaults to `"auto"`, which parses integer literals identically to `integer` and falls back cleanly to `text` for non-integer values on `hdb_slot_v1`/`pg_hash`, and normalizes to `text` on `tenant`, `list`, `range`, and `schema` tables. Explicit families (`integer`, `text`, `uuid`, `numeric`, `bytea`, `boolean`, `float`, `date`, `timestamp`, `time`) remain supported.
- **Plans**: `EXPLAIN SHARD <sql>` displays mapped slots/shards without reaching backends; `EXPLAIN (HELIOS [, FORMAT JSON]) <sql>` includes a `sharding` diagnostic section.
- **Extended Protocol**: Decodes both text and binary `Parse`/`Bind` parameters (`int2`, `int4`, `int8`, `bool`, `float8`, `numeric`, `text`, `bytea`, `date`, `timestamp`, `uuid`, and `auto`) to route single-shard batches or execute scatter/fan-out queries.
- **Residency & Colocation**: Enforces optional `residency_column` pinning and rejects non-colocated cross-table joins with SQLSTATE `0A000`.
- **Automatic Retry (`HD001` / `HD002`)**: Intercepts backend `HD001` (`not_shard_owner` / `handover` / `new_shard`) and `HD002` (`stale_shard_epoch`), atomically refreshes the active `ShardMap`, invalidates query/edge caches, and transparently retries outside open transactions.

## Scatter-Gather (`S2`) & Write Coordination (`S3`)

- **Scatter-Gather Merge**: Parallel `JoinSet` reads across shards merge `ORDER BY`, `LIMIT` + `OFFSET`, `DISTINCT`, `GROUP BY`, `HAVING`, `COUNT`, `SUM`, `MIN`, `MAX`, `BOOL_AND`/`BOOL_OR`, `STRING_AGG`, `ARRAY_AGG`, and rewrites `AVG(x)` into partial `(SUM, COUNT)` pairs to guarantee exact global averages. Exceeding `max_merge_memory_bytes` fails closed with `53200`.
- **Multi-Row `INSERT`, `COPY FROM STDIN` & Columnless Writes**: Splits multi-tuple `INSERT INTO ... VALUES ...` and streaming `COPY ... FROM STDIN` rows per owning shard under `two_phase_commit`, aborting cleanly on invalid rows before commit. When `INSERT INTO t VALUES (...)` or `COPY t FROM STDIN` omits an explicit column list, HeliosProxy resolves shard-key column positions from `[[sharding.tables]] columns = [...]`, captures them from `CREATE TABLE` DDL fan-out (clearing on `ALTER`/`DROP TABLE`), or probes shard 0 once (`SELECT * FROM "<t>" LIMIT 0` `RowDescription`); writes whose column order remains unknown or lacks the shard key fail closed with SQLSTATE `0A000` instead of silently misrouting by column 0.
- **Durable 2PC, Auto-Negotiation & Recovery**: Explicit multi-shard transactions (`BEGIN; ... COMMIT;`) and multi-shard fan-out writes log `Preparing -> Committing -> Completed` via CRC32+`fsync` WAL; `TwoPhaseCoordinator::recover_in_doubt` reconciles `pg_prepared_xacts` at proxy startup. Setting `two_phase_commit_mode = "auto"` (default when `two_phase_commit = true`) automatically negotiates atomic-per-shard 1PC execution against HeliosDB-Nano shards without SQL 2PC while keeping full `PREPARE TRANSACTION` on PostgreSQL shards (`"on"` enforces strict fail-fast `0A000` refusal). Read-only participants in explicit transactions commit cleanly without creating unused prepared entries.
- **Reference Broadcast**: Writes to `class = "reference"` tables fan out concurrently across pooled shard connections inside `BEGIN; SET LOCAL hdb.reference_broadcast = 'on'; ...; COMMIT`, supporting both Simple and Extended (`-M prepared`) protocols.
- **Per-Shard Standby Read Offload**: When `[load_balancer] read_write_split = true`, autocommit `SingleShard` reads and `ScatterRead` queries distribute across healthy, lag-checked `[[sharding.shards]] replicas` (with WAL LSN lag compared strictly against each shard's own primary, RYW protection, and automatic primary fallback), incrementing `reads_offloaded_total` and `helios_shard_replica_reads_total`. With `[health] check_query = "auto"`, HeliosDB primaries/standbys run `SELECT heliosdb_require_ready()`.

## Live Slot Range Moves (`S4`) & Advisor (`S5`)

- `POST /api/sharding/map` accepts direct map updates as well as live handover transitions (`{"action": "begin_handover", "shard_id": "s0", "start_slot": 0, "end_slot": 1023}` and `{"action": "complete_move", "from_shard": "s0", "to_shard": "s1", ...}`).
- `begin_handover` arms `HoldScope::ShardRange` on `SwitchoverGate`: requests touching migrating slots pause seamlessly until `complete_move` releases them onto the destination shard and flushes stale caches, while disjoint slots execute unblocked.
- Observability endpoints:
  - `GET /api/sharding/status` — active map version, shard epochs, handover ranges, in-doubt 2PC count.
  - `GET /api/sharding/skew` — per-shard request counters, 16,384-slot distribution, max-to-median skew ratio.
  - `GET /api/sharding/advisor` — candidate shard-key and colocation recommendations.
  - `POST /api/sharding/what_if` — dry-run a candidate `[sharding]` layout over captured or supplied queries.
  - `GET /topology` includes `"sharding"` metadata; `GET /metrics/prometheus` exports `helios_shard_*` gauges and counters (`GET /api/stats` remains unchanged for schema compatibility).

## Sharding CLI (`heliosdb-proxy shard`)

Data movement and resharding remain the responsibility of the underlying database, never HeliosProxy. The `heliosdb-proxy shard` subcommand automates routing configuration generation, PostgreSQL `pg_catalog` schema discovery, offline simulation, live observability, and S4 handover signaling around database-driven moves:

```bash
# 1. Bootstrap a validated config with minimal input (auto-assigns s0..sN and splits 0..=16383)
heliosdb-proxy shard init \
  --nodes 10.0.1.10:5432,10.0.1.11:5432 \
  --table orders:tenant_id:text@orders_g \
  --reference currencies \
  -o proxy.toml

# 2. Or auto-discover shard keys, colocations, and lookup tables from PostgreSQL pg_catalog
heliosdb-proxy shard discover --from-db postgres://user:pass@10.0.1.10:5432/appdb
heliosdb-proxy shard init --nodes 10.0.1.10:5432,10.0.1.11:5432 --from-db postgres://user:pass@10.0.1.10:5432/appdb -o proxy.toml

# 3. Interactive wizard
heliosdb-proxy shard wizard -o proxy.toml

# 4. Offline routing explanation and workload simulation
heliosdb-proxy shard explain -c proxy.toml --sql "SELECT * FROM orders WHERE tenant_id = 'acme'"
heliosdb-proxy shard explain -c proxy.toml --table orders --key acme
heliosdb-proxy shard what-if -c proxy.toml --queries workload.sql

# 5. Live config push, skew/advisor inspection, and S4 handover holds around DB moves
heliosdb-proxy shard apply -c proxy.toml --admin http://127.0.0.1:9090
heliosdb-proxy shard status --admin http://127.0.0.1:9090
heliosdb-proxy shard skew --admin http://127.0.0.1:9090
heliosdb-proxy shard advisor --admin http://127.0.0.1:9090 --apply -c proxy.toml
heliosdb-proxy shard handover begin --shard s0 --slots 0..1023 --endpoints http://127.0.0.1:9090,http://127.0.0.1:9091
heliosdb-proxy shard handover complete --from s0 --to s1 --slots 0..1023 -c proxy.toml --endpoints http://127.0.0.1:9090,http://127.0.0.1:9091
```

Additional config editing helpers (`add-shard`, `remove-shard`, `add-table`, `remove-table`) mutate `[sharding]` and sync missing `[[nodes]]` entries atomically after validating with `ProxyConfig::from_file`. Adding a shard defaults `slot_ranges = []` unless `--slots` or `--rebalance-bootstrap` (fresh empty cluster bootstrap only) is specified, and removing a shard fails closed if it still owns slots unless `--force-clear-slots` is passed.
