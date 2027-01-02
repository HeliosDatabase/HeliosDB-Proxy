# Sharding

HeliosProxy provides built-in sharding over PostgreSQL 14–18 (`pg_hash` / `PARTITION BY HASH` compatible), HeliosDB-Nano (`hdb_slot_v1` 16,384-slot map), list/range/schema/tenant/data-residency topologies, parallel cross-shard scatter-gather, multi-row/COPY splits, two-phase commit, slot-range live migration holds, and shard-skew advisory. The proxy routes a statement by its text and parameters and does not evaluate conditions: read [Limits](#limits) before you use it.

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
two_phase_journal_dir = "/var/lib/heliosproxy/2pc"  # needed to recover after a crash; one per proxy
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

> **Runtime tip:** `[runtime] mode = "thread_per_core"` is the default since `3.6.0` with `pin_cores = false` (optimal for co-located HeliosDB-Nano shards and containers; `+36.77%` mean TPS vs `work_stealing`, up to `+88.9%` vs `3.5.1`). On dedicated Linux hosts fronting external PostgreSQL shards, set `pin_cores = true` (`+39.59%` mean TPS vs `work_stealing`, up to `+94.4%` vs `3.5.1`). `[sharding]` is **GA as of `v3.6.1`** (`29/29` known cases closed or explicitly refused with `0` silent misroutes, `90/90` live 4-PG `18.4` `sharding_battery` with `0` differ and `30/30` 2PC crashes clean, `100/100` live 2-shard HeliosDB-Nano `5.5.0` `kill -9` handover soak with `0` lost / `0` duplicates, and `4/4` real-driver suites: `psycopg 3`, `asyncpg`, `pgx/v5`, `@neondatabase/serverless`, and `pgjdbc`); see [configuration.md](configuration.md#subsystem-runtime-defaults) and [proxy-3.6.0-userpath-and-tpc-2026-12.md](benchmarks/proxy-3.6.0-userpath-and-tpc-2026-12.md).

## SQL Diagnostics, Overrides & Extended Protocol

- **Overrides & Tenant Pinning**: `/*helios:shard=<id|all>*/` comments and `SET helios.shard = '<id|all>'` / `RESET helios.shard` explicitly target a shard or fan out across all shards. On `function = "tenant"` tables, `SET helios.tenant = '<tenant>'` / `SHOW helios.tenant` / `RESET helios.tenant` (cleared on `RESET ALL` / `DISCARD ALL`) pin both writes and `SELECT` reads—with or without non-key `WHERE` filters—to the configured tenant shard or its `hdb_slot_v1` hash fallback, while explicit `WHERE <key_col> = ...` predicates override the session tenant.
- **Key Family Inference (`family = "auto"`)**: Omitting `family` on `[[sharding.tables.key_columns]]` defaults to `"auto"`, which parses integer literals identically to `integer` and falls back cleanly to `text` for non-integer values on `hdb_slot_v1`/`pg_hash`, and normalizes to `text` on `tenant`, `list`, `range`, and `schema` tables. Explicit families (`integer`, `text`, `uuid`, `numeric`, `bytea`, `boolean`, `float`, `date`, `timestamp`, `time`) remain supported.
- **Plans**: `EXPLAIN SHARD <sql>` displays mapped slots/shards without reaching backends; `EXPLAIN (HELIOS [, FORMAT JSON]) <sql>` includes a `sharding` diagnostic section.
- **Extended Protocol**: Decodes both text and binary `Parse`/`Bind` parameters (`int2`, `int4`, `int8`, `bool`, `float8`, `numeric`, `text`, `bytea`, `date`, `timestamp`, `uuid`, and `auto`) to route single-shard batches or execute scatter/fan-out queries.
- **Residency & Colocation**: Enforces optional `residency_column` pinning and rejects non-colocated cross-table joins with SQLSTATE `0A000`.
- **Shard errors (`HD001` / `HD002` / `HD003`)**: When a shard answers a simple-protocol statement with `HD001` (`reason=handover|importing|exporting|not_owned|retained|map_unset|map_unconfirmed`), `HD002` (stale `shard_map_version` or `authority_epoch`), or `HD003` (reference broadcaster required), the proxy updates its monotonic map version / shard authority epoch, fences older versions, invalidates query/edge caches, and — outside an open transaction — recovers cleanly:
  - `HD001` `handover` / `importing` / `exporting`: advances any `Preparing` handover into `Holding` and holds/retries against the active handover state machine (or bounded backoff if no proxy-side handover is registered) without falling back to the old owner.
  - `HD001` `not_owned` / `retained`: applies redirect ownership (`new_shard` / `owner`) if present, refreshes the active `ShardMap`, and retries once on the new owner (`retained` never silently re-sends writes to the old owner if ownership did not change).
  - `HD002`: refreshes `shard_map_version` and `authority_epoch`, fences older versions monotonically, and retries once outside a transaction.
  - `HD003`: when `[sharding] reference_broadcast_guc = true`, retries the write once as a reference broadcast (`BEGIN; SET LOCAL hdb.reference_broadcast = 'on'; ...; COMMIT`) across all shards; otherwise returns a clear `HD003` error.
  - Inside an open transaction, or over the extended protocol for single-shard statements, the backend error is returned to the client without hidden retries (while extended-protocol single-shard writes still honor the handover hold state machine before dispatch).

## Scatter-Gather & Write Coordination

- **Scatter-Gather Merge**: Bounded-memory streaming k-way heap merge across shards for `ORDER BY` (including hidden sort keys), `LIMIT` + `OFFSET` (stopping pulls as soon as `OFFSET + LIMIT` rows are emitted), `DISTINCT` (streaming `O(1)` memory on sorted streams; bounded hash fallback), `GROUP BY` (positional, named, hidden, or without aggregates, pushing group-key ordering to shards for `O(K)` streaming merge with bounded top-N or hash fallback), compound `HAVING`, `COUNT`, `SUM`, `MIN`, `MAX`, `BOOL_AND`/`BOOL_OR`, `STRING_AGG`, `ARRAY_AGG`, and `AVG(x)` rewritten into partial `(SUM, COUNT)` pairs. `SUM` and `AVG` over integers and `numeric` use exact arbitrary-precision decimal arithmetic (matching PostgreSQL scale and rounding), and `ORDER BY` / `MIN` / `MAX` use exact typed comparisons across `numeric`, dates, times, timestamps, intervals, and arrays. Rows stream incrementally to the client as they merge; errors arriving mid-stream emit a clean `ErrorResponse` (preserving the shard's SQLSTATE) and `ReadyForQuery`. Exceeding `max_merge_memory_bytes` fails closed with `53200`.
- **Multi-Row `INSERT`, `COPY FROM STDIN` & Columnless Writes**: Splits the rows of a multi-row `INSERT INTO ... VALUES ...` and of `COPY ... FROM STDIN` (text, CSV, and PostgreSQL binary format) per owning shard. `COPY` streams incoming `CopyData` chunks directly to participating shards with bounded per-shard write buffers (emitting a valid binary header, routed tuples, and `-1` trailer per shard for binary `COPY`), unescaping text keys before hashing and mapping shard errors back to client input row numbers. With `two_phase_commit` the shards commit together. When `INSERT INTO t VALUES (...)` or `COPY t FROM STDIN` omits an explicit column list, HeliosProxy resolves shard-key column positions from `[[sharding.tables]] columns = [...]`, captures them from `CREATE TABLE` DDL fan-out (clearing on `ALTER`/`DROP TABLE`), or probes shard 0 once (`SELECT * FROM "<t>" LIMIT 0` `RowDescription`); writes whose column order remains unknown or lacks the shard key fail closed with SQLSTATE `0A000` instead of silently misrouting by column 0.
- **Two-phase commit & recovery**: Transactions and writes over several PostgreSQL shards use `PREPARE TRANSACTION`. PostgreSQL refuses it unless `max_prepared_transactions` is above 0 on every shard (its default is 0). The client is told `COMMIT` only when every shard has confirmed it. Otherwise it gets the error of the shard that refused, `40001` if a connection was lost and nothing is stored, or `08007` if the outcome is not known or only some of the shards have committed. The same error tells it that a shard no longer has the part it had prepared, for example because somebody ended it by hand: check the data of the shard that the message names. With `two_phase_journal_dir` the proxy logs each step (`Preparing -> Committing -> Completed`, CRC32 and `fsync`) and finishes what a crash or a lost shard left open: at startup, and every `[health] check_interval_secs` while a transaction is in doubt. It logs in as the `[health]` user (`postgres` if none is set); PostgreSQL lets a user end only its own prepared transactions unless it is a superuser. A shard that did not answer `PREPARE TRANSACTION` may still carry it out later, so the proxy looks for that part for an hour. The proxy ends only transactions of its own log. Every proxy needs a directory of its own, which it locks. Since `4.0.0`, journal `fsync` calls run off the async worker, and if no transaction is left open at startup the proxy atomically compacts `hdb_2pc_coordinator.log` under the exclusive owner lock. Since `4.1.0`, concurrent `Preparing` and `Committing` durability flushes are coalesced on a dedicated `"hdb-2pc-journal"` writer thread (`group_commit_enabled = true`, `group_commit_max_batch = 64`, `group_commit_delay_us = 250`, `group_commit_queue_capacity = 1024`), `Completed`/`RolledBack` end records piggyback onto the next durable flush (or flush after `end_record_flush_ms = 250`), and the writer thread performs serialized atomic runtime compaction once `hdb_2pc_coordinator.log` exceeds `journal_compact_threshold_bytes` (`16 MiB`; skipped if the adopted log had damaged/torn lines or after any writer I/O error). If a coalesced `Committing` batch `fsync` fails, every waiter in that batch follows fail-closed Row 9 semantics and receives SQLSTATE `08007` (`Uncertain`) rather than issuing `ROLLBACK PREPARED`. On spinning-disk RAID hardware (`~13.3 ms` mean `fsync`, journal and two PostgreSQL `18.4` shards sharing one disk, `fsync = on`, `synchronous_commit = on`, `max_prepared_transactions = 200`, disjoint per-client cross-shard transfers, `0` failed txns, `0` leaked `pg_prepared_xacts`), measured durable 2PC throughput improved from `10.6 / 13.1 / 14.3 TPS` (`94.7 / 612.0 / 2,236.9 ms` avg latency at `c=1/8/32`) on `4.0.0` (`6a7ad9a`) to **`12.2 / 39.7 / 118.2 TPS`** (`82.1 / 201.4 / 270.7 ms` avg latency — **`1.15×` / `3.04×` / `8.26×`**) on `4.1.0` (`group_commit_max_batch = 64`), with every transaction verified via `"state":"committing"` journal records (`122/122`, `402/402`, `1,225/1,225`), runtime compaction keeping `400` txns at **`25,184 B`** (`threshold = 65,536 B`), and mid-load `kill -9` recovery resolving `5/2` prepared xacts to `0/0` with exact balance conservation. Place `two_phase_journal_dir` on an NVMe/SSD volume for peak durable cross-shard writes. Without `two_phase_journal_dir`, cross-shard transactions that a crash of the proxy interrupts stay prepared on the shards, holding their locks, until someone ends them by hand (`SELECT gid FROM pg_prepared_xacts WHERE gid LIKE 'hdb2pc_%'`); startup and `heliosdb-proxy check` warn about it. Setting `two_phase_commit_mode = "auto"` (default when `two_phase_commit = true`) automatically negotiates atomic-per-shard 1PC execution against HeliosDB-Nano shards without SQL 2PC while keeping full `PREPARE TRANSACTION` on PostgreSQL shards (`"on"` enforces strict fail-fast `0A000` refusal). Read-only participants in explicit transactions commit cleanly without creating unused prepared entries.
- **Reference Broadcast**: Writes to `class = "reference"` tables fan out concurrently across pooled shard connections inside `BEGIN; SET LOCAL hdb.reference_broadcast = 'on'; ...; COMMIT`, supporting both Simple and Extended (`-M prepared`) protocols.
- **Per-Shard Replication Groups & Standby Read Offload**: Each shard runs its own isolated primary/standby replication group backed by a monotonic timeline and retired-leader fence. Promoting a standby on one shard updates that shard's primary and authority epoch without affecting other shards, and a missed poll or returning older-timeline primary never reclaims write authority (unresolved split-brain conflicts fence writes on that shard alone). When `[load_balancer] read_write_split = true`, autocommit `SingleShard` reads and `ScatterRead` queries distribute strictly across healthy, lag-checked standbys belonging to that shard's own replication group (with WAL LSN lag compared strictly against each shard's own primary, RYW protection, and automatic primary fallback), incrementing `reads_offloaded_total` and `helios_shard_replica_reads_total`. With `[health] check_query = "auto"`, HeliosDB primaries/standbys run `SELECT heliosdb_require_ready()`.

## Limits

The proxy gives no error in these cases unless one is named. `EXPLAIN SHARD <sql>` shows where a statement would run.

- **Conditions.** Conditions around `key = value` and `key IN (...)` that cannot prove a single shard (such as `OR` or `NOT`) scatter reads or refuse keyless writes with `0A000`. Use `/*helios:shard=all*/` to force a fan-out when desired.
- **Key values** must be literals or parameters. An `INSERT` with an unprovable expression or function call in the key column (such as `1 + 1` or `abs(...)`) is refused with `0A000` (`shard key expression cannot be proved at routing time`). `INSERT ... SELECT` without provable `VALUES` tuples and `UPDATE` changing the shard key column across shards are also refused with `0A000`. As of `4.0.0`, **`[sharding] hash_mode = "strict_v2"` is the default**: it preserves leading/trailing whitespace in text keys, keeps literal `'null'` strings distinct from SQL `NULL`, and detects canonical hyphenated UUID strings under `family = "auto"` so text and binary UUIDs (`OID 2950`) route to the same shard. Legacy deployments upgrading from `3.6.x` can temporarily pin `hash_mode = "legacy_v1"` while running `heliosdb-proxy shard migrate-hash -c proxy.toml --live --emit-sql migrate.sql` (`audit-hash`) to locate and rebalance any rows whose slot changes before switching to `strict_v2`.
- **Joins.** Comma joins (`FROM a, b`), `UPDATE ... FROM b`, and `DELETE ... USING b` are checked for colocation and reject non-colocated cross-table joins with SQLSTATE `0A000`.
- **One statement at a time.** Multi-statement simple queries and extended-protocol batches that target multiple shards (or mix sharded and unsharded statements whose target shard cannot be proved) are refused with `0A000` (`multi-statement query targets multiple shards` / `batch statements target multiple shards`). Queries and batches beginning with `BEGIN` are routed by the following statement when it proves a single shard. Send statements targeting different shards in separate requests.
- **Tables that are not listed** under `[[sharding.tables]]`, sequences (`nextval`/`currval`/`setval`/`lastval`), and advisory locks (`pg_advisory_*`/`pg_try_advisory_*`) route deterministically to one fixed home shard (the lowest-ID shard by default, or the configured home shard) rather than drifting with the session's last-used shard. When migrating an existing cluster, run `heliosdb-proxy shard audit-unlisted -c proxy.toml` (`check-home`) to find rows of unlisted tables or advanced sequences already spread across non-home shards. Session-local `LISTEN` and `SET` still run on the session's active shard.
- **Split writes & reference writes.** Inside an explicit transaction, split `INSERT` (including `ON CONFLICT` and `RETURNING`; `DO UPDATE SET <shard_key>` is refused with `0A000`) and `COPY` stream on the client's open transaction connections so `ROLLBACK` undoes them. Outside an explicit transaction, split `INSERT` and multi-shard fan-out writes execute behind a coordinator barrier (two-phase commit when enabled; otherwise `BEGIN` on all participants followed by `COMMIT` only if every shard succeeded, or `ROLLBACK` on all shards if any failed — only a crash or connection loss during `COMMIT` can leave one shard committed). Extended-protocol split `INSERT` and 2PC fan-out writes renumber `$n` placeholders per shard and forward raw `Bind` parameter frames (preserving undeclared binary text parameters). `COPY ... FROM STDIN` works for both sharded tables (split per shard) and reference tables (broadcast with `SET LOCAL hdb.reference_broadcast = 'on'` when enabled, returning the single-shard row count); over the extended protocol it is refused with `0A000`. `COPY ... TO STDOUT` spanning multiple shards is refused with `0A000` (`COPY TO STDOUT across multiple shards is not supported`). Reference-table writes return the single-shard row count and `RETURNING` rows rather than summing across shards. `COPY` supports text, standard CSV, and PostgreSQL binary format (`PGCOPY`); custom CSV quote/escape options are not parsed.
- **Reads over several shards.** Streaming merge supports `ORDER BY` (including hidden columns and exact typed comparisons), `LIMIT` + `OFFSET` (including `OFFSET` without `LIMIT`), `FETCH FIRST`/`NEXT ... ROW(S) ONLY` (with integer count), `DISTINCT`, `GROUP BY` (by name, position, hidden column, or without aggregates), compound `HAVING`, and exact decimal `SUM` / `AVG`. Multi-shard `ScatterRead` queries fail closed with `0A000` instead of returning partial or misordered rows for: `FETCH WITH TIES, PERCENT, or non-integer row count is not supported across shards`, `SELECT DISTINCT ON is not supported across shards`, `set operations (UNION/INTERSECT/EXCEPT) are not supported across shards` (plain `UNION ALL` without top-level `ORDER BY`/`LIMIT`/`OFFSET`/`FETCH` is allowed), `CTE with aggregates, grouping, DISTINCT, limits, windows, or set operations is not supported across shards`, `derived table subquery with aggregates, grouping, DISTINCT, limits, windows, or set operations is not supported across shards`, `aggregates with DISTINCT are not supported across shards`, `ordered STRING_AGG or ARRAY_AGG is not supported across shards`, `compound expressions over aggregates are not supported across shards`, `COLLATE in ORDER BY or GROUP BY is not supported across shards`, `window function without shard-key PARTITION BY is not supported across shards`, `scalar subquery is not supported across shards`, `subquery predicate across shards is not supported` (colocated shard-key correlated `EXISTS` is allowed), and `outer join preserving a reference table or FULL OUTER JOIN across shards is not supported`.
- **Cursors.** Single-shard `DECLARE ... CURSOR FOR <query>` routes to its owning shard and pins subsequent `FETCH`/`MOVE`/`CLOSE` operations on that cursor to the same shard. Multi-shard cursors are refused with `0A000` (`DECLARE CURSOR spanning multiple shards is not supported`).
- **Binary results of a read over several shards.** Booleans, integers, floats, `numeric`, `date`, `time`, `timetz`, `timestamp`, `timestamptz`, `interval`, `uuid`, `bytea`, `jsonb`, text types, and 1-D/N-D arrays of those element types are returned in PostgreSQL binary format when the client asks for it. For other built-in types without a binary encoder (such as geometric, network, range, or full-text types), it gets `0A000`: ask for text format, or cast the column to a supported type such as `text`. A type that an extension or `CREATE TYPE` added is returned as its text, which is right for an enum only.
- **Transactions over several shards.** Every shard gets the options of `BEGIN` and the savepoints. End such a transaction with a `COMMIT` or `ROLLBACK` in a request of its own: together with other statements, and with `AND CHAIN` or `PREPARE TRANSACTION`, the proxy refuses it with `0A000`, also when one of the other statements is the first one for a second shard. If a shard cannot join the transaction, the transaction has failed and has to be rolled back. A statement that the proxy itself refuses for its form does not fail the transaction: roll back if you need all or nothing. A `Bind` without its `Execute` is refused with `0A000` for a statement that needs several shards. If the connection to one shard is lost, the client gets `40001` and has to roll back. A read over several shards can see a transaction as committed on one shard and not yet on another. Transaction Replay does not know shards: use `tr_mode = "none"` if your transactions write to sharded tables.
- **Pipelines with `Flush`.** A `Flush` after `Parse`, `Describe` or `Close` is fine: the next statement goes to the shard of its own values. After a `Flush` that follows a `Bind` or `Execute`, the statements up to the next `Sync` must belong to the same shard. One for another shard, or for several, ends the session with `0A000`, and what it had not committed is rolled back. Send a `Sync` first.
- **Statements that write inside.** A `SELECT` that calls a function which writes counts as a read: its shard does not take part in the two-phase commit. A data-modifying CTE (`WITH ... AS (INSERT INTO ...)`) targeting a sharded table is refused with `0A000` (`data-modifying WITH containing INSERT into sharded table`); run the `INSERT` separately or add a `/*helios:shard=...*/` hint.
- **`SET LOCAL`** on non-`helios.*` settings is broadcast to all open shards in the transaction and replayed on any shard joining later. **`SET LOCAL helios.tenant`** and **`SET LOCAL helios.shard`** revert to their pre-transaction values on `COMMIT` or `ROLLBACK` (and are no-ops with notice `25P01` outside a transaction block). Session-scoped `SET helios.tenant` and `SET helios.shard` last until reset or the session ends.

## Live Slot Range Moves & Advisor

`[sharding]` and live slot-range handovers are **GA as of `v3.6.1`**, verified end-to-end against 4-shard PostgreSQL `18.4` (`90/90`, `0` differ, `30/30` 2PC crashes clean), 2-shard HeliosDB-Nano `5.5.0` (`100`-move `kill -9` soak, `0` lost / `0` duplicates), and `4/4` real-driver suites (`psycopg 3`, `asyncpg`, `pgx/v5`, `@neondatabase/serverless`, `pgjdbc`).

- **Durable Per-Range Handover State Machine**: Each migrating slot range follows a strict, monotonic lifecycle:
  `Idle -> Preparing -> Holding -> Cutover -> Finalized | Aborted`.
  Every transition increments a monotonic generation counter and, when a handover state file is configured (`ShardRuntime::with_handover_state_path` / `[sharding] handover_state_path`), is persisted atomically (`write` + `fsync` + `rename` + parent directory `fsync`) before taking effect in memory. Illegal skips, regressive phases, stale generations, stale `shard_map_version` / `authority_epoch` values, and overlapping active ranges are rejected fail-closed. On crash/restart, the proxy reloads persisted confirmed slot ownership and in-flight ranges so holds remain active across restarts.
- **No Fallback on Gate Timer Expiry**: While a slot range is in `Preparing`, `Holding`, or `Cutover`, single-shard writes (simple and extended protocol) targeting slots inside that range are held. Even if `[switchover] max_hold_ms` (default `5000` ms) expires on the `SwitchoverGate`, the proxy consults the handover state machine and **continues holding** up to `write_timeout_secs`, then refuses with retryable SQLSTATE `57P03` (`the statement was not run`) rather than silently falling back to the old owner.
- **Confirm vs. Abort Semantics**:
  - **Confirm (`Cutover -> Finalized`)**: Requires explicit destination confirmation with a strictly newer `shard_map_version` and monotonic `authority_epoch`. Atomically persists the new ownership, updates `ShardMap`, flushes stale caches, and wakes held writes to route directly to the new owner at the confirmed map version.
  - **Abort (`Preparing | Holding | Cutover -> Aborted`)**: Explicitly cancels an in-flight move while keeping the original owner in `ShardMap`, flushes caches, and wakes held writes to proceed on the old owner.
- **Scope & Reads**: Reads follow `[switchover] hold_reads` (`false` by default — reads are not held unless `hold_reads = true`). Statements already inside an open transaction and multi-shard statements (split `INSERT` / `COPY`, fan-out, DDL) are not held. Slots outside the migrating range continue unblocked.
- **Admin & CLI Control**: `POST /api/sharding/map` accepts direct map updates (invalid maps return HTTP 400) and handover actions (`begin_handover`, `complete_move`, plus explicit state-machine actions `prepare_handover`, `cutover_handover`, `confirm_handover`, `abort_handover` when wired). The CLI exposes `heliosdb-proxy shard handover {prepare,begin,cutover,confirm,abort,complete,status}`.
- Observability endpoints:
  - `GET /api/sharding/status` — active map version, shard epochs, handover ranges, in-doubt 2PC count.
  - `GET /api/sharding/skew` — per-shard request counters, 16,384-slot distribution, max-to-median skew ratio.
  - `GET /api/sharding/advisor` — candidate shard-key and colocation recommendations.
  - `POST /api/sharding/what_if` — dry-run a candidate `[sharding]` layout over captured or supplied queries.
  - `GET /topology` includes `"sharding"` metadata; `GET /metrics/prometheus` exports `helios_shard_*` gauges and counters including `helios_shard_handover_{active_ranges,generation,holds_total,finalized_total,aborts_total,timeouts_total}` (`GET /api/stats` remains unchanged for schema compatibility).

## Sharding CLI (`heliosdb-proxy shard`)

Data movement and resharding remain the responsibility of the underlying database, never HeliosProxy. The `heliosdb-proxy shard` subcommand automates routing configuration generation, PostgreSQL `pg_catalog` schema discovery, offline simulation, live observability, and handover signaling around database-driven moves:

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

# 5. Audit unlisted tables & sequences spread across non-home shards
heliosdb-proxy shard audit-unlisted -c proxy.toml --user postgres --database appdb

# 6. Live config push, skew/advisor inspection, and handover holds around DB moves
heliosdb-proxy shard apply -c proxy.toml --admin http://127.0.0.1:9090
heliosdb-proxy shard status --admin http://127.0.0.1:9090
heliosdb-proxy shard skew --admin http://127.0.0.1:9090
heliosdb-proxy shard advisor --admin http://127.0.0.1:9090 --apply -c proxy.toml
heliosdb-proxy shard handover begin --shard s0 --slots 0..1023 --endpoints http://127.0.0.1:9090,http://127.0.0.1:9091
heliosdb-proxy shard handover complete --from s0 --to s1 --slots 0..1023 -c proxy.toml --endpoints http://127.0.0.1:9090,http://127.0.0.1:9091
```

Additional config editing helpers (`add-shard`, `remove-shard`, `add-table`, `remove-table`) mutate `[sharding]` and sync missing `[[nodes]]` entries atomically after validating with `ProxyConfig::from_file`. Adding a shard defaults `slot_ranges = []` unless `--slots` or `--rebalance-bootstrap` (fresh empty cluster bootstrap only) is specified, and removing a shard fails closed if it still owns slots unless `--force-clear-slots` is passed.
