# Transaction Replay (TR) — Deep Dive

> **How to read this guide.** [In-session replay](#in-session-replay-the-core-path)
> describes the recovery path a live client actually takes. Transaction Replay ships in
> the default build; `tr_enabled = false` (or `--tr=false`) turns it off at runtime.
> Everything about the transaction journal, the replay engine and time-travel replay
> describes the operator tooling behind `POST /api/replay`, which is not on that
> recovery path. The [2026-09 audit](internal/audit-2026-09/README.md) records what was
> fixed and what remains.

Transaction Replay is HeliosProxy's failover-continuity subsystem: a per-write
transaction journal plus a replay engine that can re-execute journaled statements on a
new backend after a primary change, so that a failover looks to the client like a slow
query rather than a dropped connection.

This document is grounded in the code. Every concrete claim below — config key, default,
mode name, behavior — is verifiable in `src/transaction_journal.rs`,
`src/failover_replay.rs`, `src/failover_controller.rs`, `src/switchover_buffer.rs`,
`src/replay/mod.rs`, and the TR fields of `ProxyConfig` in `src/config.rs`. Where the
narrative describes intent rather than shipped runtime behavior, it says so explicitly.

**Last verified against the post-1.8.0 tree with the TR-07 recovery-journal slice.** The
in-session recovery path described in [In-session replay](#in-session-replay-the-core-path)
is the current behavior; the journal and administrative replay sections below describe
the operator tooling, which is compiled into every build and disabled at runtime by
`tr_enabled = false`.

---

## Why Transaction Replay Matters

In a plain PostgreSQL HA setup, when the primary fails:

1. The connection pool detects the failure and drops active connections.
2. In-flight transactions receive an error (connection reset, server closed the
   connection).
3. The application must detect the error, reconnect, and retry the transaction from
   scratch.
4. Many applications do not implement retry logic correctly (or at all).

Transaction Replay targets that failure mode. The proxy journals every write, and after a
primary change the replay engine can re-apply the journaled statements against the new
primary. Where full replay is not in play, the proxy still buffers writes for a bounded
window (`write_timeout_secs`) so that a fast failover resumes writes without surfacing an
error to the client.

### Industry Comparison

Oracle Database has offered comparable capabilities for years:

- **Oracle TAF (Transparent Application Failover)** — reconnects sessions and optionally
  re-executes SELECT statements after failover, but does not replay DML transactions.
- **Oracle TAC (Transparent Application Continuity)** — full transaction replay including
  DML, introduced in Oracle 12c.

HeliosProxy's Transaction Replay is aimed at the same problem space for PostgreSQL-wire
backends, built on an in-memory journal rather than a driver-side capture buffer.

---

## Build and Runtime Gating

Transaction Replay is **in the default build** — there is no cargo feature to enable.
`ha-tr` is retained as a deprecated no-op (`Cargo.toml`: `ha-tr = []`) so downstream
feature mappings keep resolving, but it gates nothing.

`tr_enabled` is the runtime master switch (`proxy.toml`, or `--tr` on the CLI). Setting
it to `false`:

- **stops write journaling** — the write-path capture hooks are skipped, so no new
  transactions are recorded;
- **disables in-session recovery** — `effective_tr_mode()` returns `TrMode::None`
  regardless of `tr_mode`, so a backend fault gets the plain one-error-then-close
  behavior instead of replay;
- **makes `POST /api/replay` return `503`** with
  `{"error": "transaction replay disabled (tr_enabled = false)"}`.

The modules (`transaction_journal`, `failover_replay`, `replay`, `cursor_restore`,
`session_migrate`, `upgrade_orchestrator`, `shadow_execute`), the `ServerState` journal
field and the `FailoverController` coordinated replay are always compiled. `POST
/api/shadow` stays available with `tr_enabled = false`: it is an explicit operator
validation tool, not part of failover recovery.

---

## Configuration

Transaction Replay is configured through three top-level `proxy.toml` keys, all fields of
`ProxyConfig` in `src/config.rs`:

```toml
# Enable Transaction Replay journaling / failover write-buffering.
tr_enabled = true

# TR policy: "none" | "session" | "select" | "transaction"
tr_mode = "session"

# Seconds to wait for a healthy primary during failover before a write
# returns an error. Also the ceiling on the write-buffering window.
write_timeout_secs = 30
```

| Key | Type | Default | Meaning |
|-----|------|---------|---------|
| `tr_enabled` | bool | `true` | Master switch for Transaction Replay: journaling, in-session replay (forces `tr_mode = none` when off) and `POST /api/replay`. |
| `tr_mode` | enum | `session` | Selects the replay policy (see below). Stored on each session and surfaced at `/config`. |
| `write_timeout_secs` | u64 | `30` | `default_write_timeout_secs()` = 30. Exposed as `ProxyConfig::write_timeout()` → `Duration`. Since 1.7.0 it is **one deadline for the whole recovery** — waiting for a primary, connect/auth, session restore and replay all share it, rather than each having its own timeout. |
| `tr_read_functions` | list | `[]` | Functions to treat as side-effect-free when deciding whether an interrupted read may be re-executed. No function is trusted without being listed, built-in ones such as `count` included. Every word in front of a `(` counts as a call, forms such as `IN (...)` and `CAST(...)` included. Plain identifiers only. See [the re-executable read subset](configuration.md#transaction-replay-the-re-executable-read-subset-tr-03). |
| `[tr] restore_temp_tables`, `restore_cursors` | bool | `false` | Recreate some temporary tables and `WITH HOLD` cursors on the new primary instead of ending the session. See [Session state](#session-state-set-is-restored-the-rest-is-not). |
| `[limits] tr_max_observation_bytes` | usize | `1048576` | Per-statement budget for the response digest used to verify a replay. A response beyond it makes the transaction non-replayable. |
| `[limits] tr_buffer_small_reads_bytes` | usize | `0` (off) | Hold a re-executable read's response until its `ReadyForQuery`, up to this many bytes, so a fault before then retries the read instead of answering with an error (see below). |
| `[limits] tr_max_session_set_statements` | usize | see `configuration.md` | Cap on **distinct** tracked `SET` variables. Exceeding it refuses failover with `08006` rather than re-homing with incomplete state. |
| `[limits] max_backend_frame_bytes` | usize | `104857600` | Ceiling on any single backend protocol frame on every streaming relay. |
| `[limits] backend_response_timeout_secs` | u64 | `0` (off) | Whole-response deadline; bounds a backend that drips bytes inside one response, which the per-read timeout cannot. |

> **No `tr_max_journal_bytes` or `switchover_drain_timeout_secs` key exists.** Earlier
> revisions of this document invented both. Journal size caps are code constants (see
> [Transaction Journal](#1-transaction-journal)); the SIGUSR2 drain window is
> `shutdown_drain_timeout_secs`, a separate binary-handoff setting documented in
> [configuration.md](configuration.md).

### TR Modes (`tr_mode`)

`TrMode` (`src/config.rs`) is a four-variant enum; the doc-comments on each variant are
the authoritative one-line semantics:

| Mode | Behavior (from `TrMode`) |
|------|--------------------------|
| `none` | No transaction replay. In-flight transactions are aborted on failover. |
| `session` | Re-establish session only. *(Default.)* |
| `select` | Re-execute SELECT queries. |
| `transaction` | Full transaction replay. |

**`tr_mode` is live.** Since 1.6.0 the mode is enforced on the session's own recovery
path, not only reported: `none` aborts, `session` re-establishes the connection and its
tracked session state, `select` additionally re-executes an interrupted read when that
read is provably side-effect-free, and `transaction` replays the recorded transaction.
The modes are cumulative — each does everything the one before it does.

---

## In-session replay (the core path)

This is what a client actually experiences when its backend dies mid-session. It is
independent of the journal and administrative replay modules documented further down;
both ship in the default build and both are turned off together by `tr_enabled = false`.

**What is recorded.** While a session is inside a transaction under `tr_mode = select` or
`transaction`, the proxy records each statement, the session state it changed, and a
bounded digest of the response frames the client was shown (`[limits]
tr_max_observation_bytes`, default 1 MiB). Autocommit traffic records nothing.

**What happens on a backend fault.** The proxy classifies how far the statement got. If
the outcome is *not delivered*, recovery is safe. If the outcome is *unknown* and the
statement may have committed (an autocommit write, or a `COMMIT`), it is never re-executed;
the client receives `08007` with instructions to verify. Once any part of a response has
reached the client, the statement is not run again, because a second result must not follow
the first: the client gets `08007` after the rows it has. The session is closed instead where no error may follow, that is when
the client has already seen the statement's completion, or part of the cycle through a
`Flush`. A request that continues an
extended-protocol cycle the lost backend held open (anything after a `Flush` forwarded part
of it, or after an extended `COPY` ended, up to its `Sync`) has an unknown outcome as well:
part of its cycle ran there, so it is never re-run alone on the replacement connection.

**Holding small reads (opt-in).** Responses stream: the first rows reach the
client while the backend is still producing the rest, so a backend that dies mid-result
leaves the client with part of it and an error. With `[limits]
tr_buffer_small_reads_bytes` set, a read the proxy may re-execute (the same test as above:
known side-effect-free, under `select` or `transaction`) is held in the proxy until its
`ReadyForQuery`, up to that many bytes, and then written at once. A fault while it is held
has published nothing, so the read is re-executed (or the transaction replayed) and the
client sees one complete result. A response that outgrows the bound is published at that
point and streams on, with the usual rule from then on. The cost is the time to first row
(nothing is shown until the whole held response arrived) and up to the bound in memory per
session; writes, COPY and every response outside these modes are never held. A batch
whose unnamed `Parse` the proxy answered from its promotion cache has already shown the
client a `ParseComplete`, so holding cannot make that batch retryable.

Measured on 2026-10-13 with the P-01 user-path harness (`scripts/regress/bench-usertp.sh`,
16 clients, `tr_mode = "select"`, 3 interleaved passes, same binary, holding off vs
`tr_buffer_small_reads_bytes = 65536`, PostgreSQL 18.4 on the same host):

| pool mode | read TPS | read p99 | first-row latency | proxy RSS |
|---|---|---|---|---|
| session | 47,551 → 48,721 (+2.5 %) | 0.44 → 0.40 ms | 35.9 → 38.4 ms | 11.6 → 11.8 MB |
| transaction | 34,108 → 34,235 (+0.4 %) | 0.60 → 0.55 ms | 37.8 → 37.7 ms | 14.2 → 14.2 MB |

pgbench's reads return one row, which PostgreSQL sends in one flush, so holding costs
nothing measurable there. The first-row column times 20 one-row `psql` round trips,
including client start-up, and moves within its noise. The cost grows with the size of
the held response, because no row reaches the client until the whole response arrived.

**What recovery does.** Under one deadline (`write_timeout_secs`) it waits for a healthy
primary, connects and authenticates, restores the session's tracked `SET` state, and
replays the recorded transaction. Each replayed statement's response is hashed and
compared with what the client originally saw; any divergence rolls the replay back and
returns `40001` rather than continuing on top of rows the client never observed. The
comparison covers statements sent in one request with the `BEGIN`, as many drivers do, the
output of a `Flush` and the rows of a `COPY ... TO STDOUT`.

**What it refuses.** Recovery is declined, conservatively, when:

- the transaction ran at `SERIALIZABLE` or `REPEATABLE READ` — no replay can reproduce
  that snapshot;
- a response was larger than `tr_max_observation_bytes`, so it cannot be verified;
- the transaction holds a statement whose text is not UTF-8 (a `client_encoding` such as
  LATIN1), or a `COPY ... FROM STDIN`;
- a read outside a transaction, or under `select` any statement of the transaction, calls a
  function that is not listed in `tr_read_functions`. Every word in front of a `(` counts as
  a call: `SELECT count(*) FROM t` needs `count` in the list, and `WHERE id IN (1, 2)` needs
  `in`. Never list a function with a side effect (`nextval`, `pg_notify`, `set_config`, an
  advisory lock);
- the number of distinct tracked `SET` variables exceeded
  `[limits] tr_max_session_set_statements`, so the session cannot be restored completely
  (`08006`);
- the client logged in with pass-through authentication (`[auth] mode = "passthrough"`, the
  default) and the new primary asks for a password (`08006`): the proxy does not hold it. In
  transaction and statement pooling the proxy first waits for a connection that another
  session of that user and database releases, for one `[health] check_interval_secs` at most
  (5 seconds by default). Use `[auth] mode = "scram"` with an `auth_file`, or a backend that
  trusts the proxy's address;
- a commit boundary cannot be established lexically;
- an `Execute` refers to a named statement or portal the proxy cannot vouch for (see
  below).

**Named statements and portals from earlier cycles.** Drivers usually prepare a named
statement once and `Bind`/`Execute` it in later protocol cycles, often inside a
transaction opened afterwards. The proxy keeps, per session, the named statements the
backend *acknowledged*: a `Parse` counts once the batch that carried it reached
`ReadyForQuery` without an error. A later cycle that binds one is classified by that
statement's SQL, recorded together with the acknowledged `Parse`, and on replay the
replacement connection first gets exactly that definition (`Close` + `Parse` + `Sync`
inside the replayed transaction block) before the cycle is re-sent. Likewise a named
portal bound by an earlier cycle of the open transaction (a cursor-style fetch with a row
limit) keeps the classification of the statement it was bound to; replaying the binding
cycle recreates it, and its first fetches are verified like any other replayed response.
The proxy forgets a name, so that a reference to it refuses as before, when a batch that
`Parse`d or `Close`d it failed (the backend may hold the old definition, the new one or
none), when its cycle had Flush-terminated chunks or yielded for `COPY` (an error there
never reaches the cycle's `Sync`), when the session runs SQL `PREPARE`, `DEALLOCATE` or
`DISCARD`, and when a cycle uses a statement and then redefines it. A batch the proxy
itself refuses with `25P02` after a failover aborted the transaction is never forwarded,
so its `Parse`s are undone: the statement registry keeps the definitions the backend
kept. Both registries are bounded by
`[limits] max_prepared_statements`; past it, a reference refuses.

---

## What happens on the live write path (the journal hook)

Beyond the in-session recovery above, two mechanisms observe a primary change
in the running daemon:

**1. Write journaling** (`src/server/journal_hooks.rs` capture hooks + `src/journal_capture.rs`).
When `tr_enabled`, the proxy journals **real transactions** as the backend reports them
(TR-07). The forward path registers what it sends — a simple-query string, or the
`Parse`/`Bind`/`Execute`/`Close` messages of an extended batch including every bound
parameter value byte for byte with its text/binary format and the declared type OIDs —
and the relay observes what the backend answers: each `CommandComplete` tag,
`PortalSuspended`, `EmptyQueryResponse`, the first `ErrorResponse`, and the
`ReadyForQuery` status byte. A per-session state machine reconciles the two:

- `BEGIN` opens an active journal; each data-changing statement the backend completed is
  appended with its command tag (and the rows it reported); `SAVEPOINT` / `ROLLBACK TO`
  are applied structurally (a rollback to a savepoint truncates the entries after it);
  the transaction moves into **committed history** only when the backend's closing tag
  was `COMMIT` — a `COMMIT` in an aborted transaction answers `ROLLBACK` and is treated
  as one. Auto-commit statements and implicit multi-statement transactions become one
  committed transaction each.
- A statement the backend rejected is never journaled; a rolled-back transaction, a
  session that ends mid-transaction and a two-phase `PREPARE TRANSACTION` leave no
  committed history.
- Each committed transaction carries its source identity (client address, user,
  database, backend node, tenant) and a **global commit sequence** assigned in the order
  this proxy observed the commit responses.
- Reads are not journaled (a read with side effects — `nextval`, `set_config`, a volatile
  function — is not reproduced). A `COPY … FROM STDIN`, an `EXECUTE` of a session-scoped
  prepared statement, a statement over `[journal] max_statement_bytes` or a
  per-transaction cap marks the transaction *incomplete*: it stays in the journal, but
  committed-history replay refuses it rather than apply it partially.
- Only writes arm the relay's capture; an auto-commit read pays no capture work.

Committed transactions are kept in a bounded in-memory store and, when
`[journal] dir` is set, appended to a segmented on-disk journal and reloaded at startup
(see [Transaction Journal](#1-transaction-journal)). `POST /api/replay` reports what
backs every run in its `coverage` block.

**2. Failover write-buffering** (`src/server/routing.rs`, `select_primary_with_timeout`).
When a write needs the primary and the configured-primary node is not healthy, the proxy
does **not** immediately error. It waits for up to `write_timeout_secs`, and as soon as a
node with `role = "primary"` is enabled and healthy, the write proceeds against it. It looks
again when the routing state changes, and otherwise after a random pause that grows up to
`[switchover] reconnect_backoff_cap_ms` (default 2 seconds). If the window elapses with no
healthy primary, the proxy increments the `failovers` metric and returns `NoHealthyNodes`.

With static topology (the default) the "current primary" is the configured `[[nodes]]` entry
whose `role = "primary"` and whose health check is passing. With another `[topology]`
provider it is the leader that the provider names, and only that one (see
[topology-providers.md](topology-providers.md) for how the primary is determined and how
`/topology` reports it). The `FailoverController` type is a library module for programs that
embed the crate; the daemon does not use it.

---

## Components

### 1. Transaction Journal

`src/transaction_journal.rs`. The per-transaction log the capture feeds, plus the
committed store and the durable sink.

A `TransactionJournalEntry` holds: `tx_id`, `session_id`, `node_id` (derived from the
backend address), `started_at`, `start_lsn`, the ordered `entries`, `current_sequence`,
`active`, `has_mutations`, `savepoints`, the `source` identity, and — once committed —
`commit_seq`, `committed_at`, `commit_tag`, and `incomplete_reason` when some effect could
not be captured. Each `JournalEntry` captures:

- `sequence` — monotonically increasing within the transaction.
- `statement` — the SQL text (a simple-query string may hold several statements).
- `parameters: Vec<JournalValue>` — `Text` / `TextRaw` / `Binary` for captured `Bind`
  values (format preserved), plus `Null` / `Bool` / `Int64` / `Float64` / `Bytes` /
  `Array` for library callers; `param_types` — the OIDs declared in `Parse`.
- `outcome` — `Succeeded { tag }` / `Failed { sqlstate, message }` / `Unobserved`;
  `rows_affected` parsed from the tag; `protocol` (`Simple` / `Extended`).
- `result_checksum`, `timestamp`, `statement_type`, `duration_ms`.

`StatementType::from_sql` classifies by leading keyword into `Select`, `Insert`, `Update`,
`Delete`, `Ddl`, `Transaction` (BEGIN/COMMIT/ROLLBACK/SAVEPOINT), `Set`, or `Other`.

**Commit order.** `commit_transaction` moves an active journal into the committed store
and assigns the next `commit_seq`; `record_committed` does the same for an auto-commit
transaction; `rollback_transaction` drops it. `committed_in_window(from, to)` returns
committed transactions in commit order; `entries_in_window` (time-window replay) reads
the committed store's statements in timestamp order. Empty transactions (nothing to
replay) are not retained.

**Bounds (`[journal]`, see [configuration.md](configuration.md#recovery-journal-journal)).**
`max_active_transactions` caps open journals (oldest evicted), `max_entries_per_transaction`
/ `max_bytes_per_transaction` cap one transaction (beyond them it is marked incomplete),
`max_committed_transactions` / `max_committed_bytes` cap the committed store (oldest
evicted), `max_statement_bytes` caps one statement's captured text.

**Durability (`src/journal_store.rs`).** With `[journal] dir` set, every committed
transaction is handed to a `JournalSink` backed by a writer thread that appends
CRC-checked records to `journal-<first-commit-seq>.log` segments (rotated at
`segment_bytes`, oldest segments retired beyond `retain_bytes`), fsync'ed per the
`fsync` policy. The data path never waits on disk: the hand-off is a bounded queue. A
record that finds the queue full, or that cannot be written, is lost; both are logged and
counted (`coverage.dropped_transactions`). At startup
the segments are read back, a torn or corrupt tail is truncated at the last intact record,
the newest `max_committed_transactions` are reloaded and numbering continues after the
highest recovered `commit_seq`. The record is written **after** the backend reported the
commit — the proxy is not a participant in the backend's commit — so a crash in between
loses that record: the store is a faithful log of what this proxy observed, not a WAL the
backend waits on (the D-02 boundary). The segments contain statement text and bound parameter
values in clear; protect the directory like the database's own data files.

Two limits follow from this design. A lost record is missing on disk: the next start finds the
missing commit numbers and `committed_history` refuses a window that needs them, but records lost
at the very end, for example in a crash, leave no trace. And two processes must not share one
directory, as they would during a SIGUSR2 handoff: they use the same commit numbers. See
[the journal limits](configuration.md#recovery-journal-journal) for what to do about both.

### 2. Replay Engine

`src/failover_replay.rs`. `FailoverReplay` drives replay of a `TransactionJournalEntry`
against a target node, governed by `ReplayConfig`:

| `ReplayConfig` field | Default | Effect |
|----------------------|---------|--------|
| `verify_results` | `true` | Compare replay outcome to recorded metadata. |
| `statement_timeout_ms` | `30000` | Per-statement / WAL-wait timeout bound. |
| `retry_on_error` | `true` | Retry a failed statement. |
| `max_retries` | `3` | Retry ceiling (100 ms backoff between tries). |
| `skip_read_only` | `false` | Skip `SELECT` entries during replay. |
| `wait_for_wal_sync` | `true` | Wait for the target's WAL to reach `start_lsn` first. |
| `max_wal_lag_bytes` | `0` | `0` = wait for full sync. |

Replay proceeds through the `ReplayState` machine — `Pending` → `WaitingForWal` →
`Replaying` → (`Completed` | `Failed`):

1. **WAL wait** (if `wait_for_wal_sync`): connect to the target and poll
   `SELECT pg_last_wal_replay_lsn()::text` every 200 ms until it is `>= start_lsn`,
   bounded by `statement_timeout_ms`. LSNs are parsed from PG's `hi/lo` hex text form via
   `pg_lsn_to_u64`.
2. **Statement replay**, in strict `sequence` order. Read-only statements are skipped when
   `skip_read_only` is set; `Transaction`-control statements are always skipped (BEGIN/
   COMMIT/ROLLBACK are handled by the surrounding flow, not replayed verbatim).
3. **Execution** on **one connection inside one `BEGIN … COMMIT`** (TR-07): each entry
   goes through `BackendClient::execute_journaled`, the extended protocol with the
   declared type OIDs and every parameter re-sent in its captured text/binary format
   (typed library values are rendered as text; arrays as PostgreSQL array literals). The
   first failure — a backend error, or a `rows_affected` mismatch under `verify_results`
   — rolls the transaction back and stops; the target never holds a partial transaction.
4. **Verification**: `rows_affected` is compared against the recorded count when one was
   captured. Checksum matching is best-effort — the engine does not recompute a
   server-side hash, so an entry with no recorded checksum counts as matched.
5. **Retry**: `max_retries` (100 ms apart) applies to the connection attempt only; a
   statement cannot be retried inside an aborted transaction.

`FailoverReplay` keeps `active_replays`, a bounded `completed_replays` history (last 100),
and exposes `get_state`, `get_progress`, `cancel_replay`, `history`, and `stats`.

> **No-backend path.** Without an attached backend template/endpoint, the
> backend-touching calls now fail explicitly instead of reporting a synthetic success:
> `execute_statement` refuses when no template or endpoint is attached,
> `wait_for_wal_sync` refuses a nonzero LSN it cannot verify, and `/api/replay` rejects a
> blank target — so a coordinated replay reports `successful_replays: 0`. Real replay
> requires `with_backend_template` plus `register_endpoint` (see
> [Failover Coordination](#3-failover-coordination)).

### 3. Failover Coordination

`src/failover_controller.rs`. `FailoverController` is a library module for programs that embed
the crate. The daemon does not use it, and no `proxy.toml` key configures it.
`FailoverConfig` defaults: `detection_time = 10 s`, `failover_timeout = 60 s`,
`auto_failover = true`, `prefer_sync_standby = true`, `max_lag_bytes = 16 MiB`,
`retry_failed = true`, `max_retries = 3`.

- **Candidate selection** (`select_best_candidate`): sort standbys by sync status (sync
  preferred when `prefer_sync_standby`), then by replication lag, then by priority.
- **Sync wait** (`wait_for_sync`): poll `pg_last_wal_replay_lsn()` at 200 ms cadence; the
  same LSN must be observed across three consecutive polls (`stable_polls >= 2`, i.e. two
  repeat observations) before the standby is treated as "caught up as far as it can" (the
  dead primary is producing no new WAL). Bounded by `failover_timeout`.
- **Promotion** (`promote_standby`): `SELECT pg_promote(true, N)` with `N` clamped to
  10–300 s, then verify on a fresh connection that `pg_is_in_recovery()` is now `false`.
- **Split-brain guard** (`on_old_primary_recovered`): deliberately read-only. PostgreSQL
  has no in-place "demote" — rejoining a recovered old primary needs `pg_rewind` /
  `pg_basebackup` out of band — so the controller only probes and emits
  `OldPrimaryRecovered`, logging loudly if the recovered node still reports itself primary.

**Coordinated replay** (`coordinate_failover_replay`): collect the failed node's
active transactions (`get_transactions_for_node`), compute their maximum `start_lsn`,
`wait_for_lsn_catchup` on the new primary, then run `FailoverReplay` (with
`wait_for_wal_sync = false`, since the wait already happened) over each transaction. The
result is a `CoordinatedReplayResult` with `total_transactions`, `successful_replays`,
`failed_replays`, per-transaction `ReplayResult`s, and `all_successful()` / `success_rate()`
helpers.

> **It needs a backend template.** Attach one with
> `FailoverController::with_backend_template`; the replay then reaches the new primary with
> it. Without one, every statement returns a **failure** ("no backend configured … refusing
> to report a replay that never executed"), and `successful_replays` is `0`.
> `wait_for_lsn_catchup` asks the new primary for its WAL position until it has reached
> `target_lsn`, for at most `failover_timeout`. It returns at once when `target_lsn` is 0,
> which is always the case for transactions that the proxy captured (`start_lsn = 0`).

### 4. Switchover Buffer

`src/switchover_buffer.rs`. For a **planned** switchover, `SwitchoverBuffer` queues write
queries during the brief promotion window and replays them to the new primary once it is
ready. `BufferConfig` defaults: `buffer_timeout = 5 s`, `max_buffered_queries = 10_000`,
`max_buffer_memory = 100 MiB`, `allow_queries_during_drain = true`. It moves through
`Passthrough` → `Buffering` → `Draining`; queries that outlast `buffer_timeout` complete
with `BufferResult::Timeout` rather than blocking forever.

The daemon uses it as the [switchover hold gate](configuration.md#switchover-hold-gate-switchover)
(`[switchover]`, `POST /api/switchover`). There a client's request waits at the gate and runs
once the hold ends, on the primary of that moment.

---

## Operator replay: time window and committed history

The same journal powers the admin endpoint `POST /api/replay` (`src/replay/mod.rs`), which
offers two modes (see [admin-api.md](admin-api.md#post-apireplay) for the request/response
shape):

- **`time_window`** (best effort): pulls the statements of every committed transaction in a
  `[from, to]` timestamp window (`entries_in_window`), flattens them across transactions in
  timestamp order and re-executes each independently on one target connection; failures
  are counted, not fatal (`partial: true`). It replays what is in memory and does not say when
  part of the window is no longer there. "Re-run yesterday 10:00–11:00 against staging."
- **`committed_history`** (recovery grade, TR-07): selects the transactions whose *commit*
  was observed in the window (`committed_in_window`, optionally after a resume point
  `after_commit_seq`), and applies them in commit order, one at a time, each inside its own
  `BEGIN … COMMIT` on one connection. Simple-query DML batches remain one unchanged
  Query message; extended entries re-send every parameter in its captured format
  through the extended protocol. The first failure attempts rollback and stops
  the run (`partial: true`, `stopped_at`). `last_commit_seq` identifies the last
  acknowledged commit; a lost COMMIT response still requires outcome reconciliation.
  A window that needs transactions which are no longer in memory (evicted by a cap or a tenant's
  budget, deleted from disk, or missing) is refused as a whole, and the error names the commit
  sequence to continue after. A transaction marked incomplete is refused
  before it starts. The overall `[limits] replay_deadline_secs` is honoured between and
  inside transactions (a deadline mid-transaction rolls it back).

Both modes carry the `coverage` block (retained active/committed counts and bytes, the
caps, `commit_seq_high`, `dropped_transactions`, and the structural guarantees
`transaction_boundaries` / `parameter_values` / `outcomes` — now `true` — plus
`survives_restart`, `true` when `[journal] dir` is configured). Like the journal, the
endpoint is controlled by `tr_enabled`: with `tr_enabled = false` the handler returns
`503 {"error": "transaction replay disabled (tr_enabled = false)"}` (`src/admin.rs`).

---

## Limitations and Trade-offs

### What the journal does and does not capture
The journal records what the backend confirmed: completed data-changing statements with
their outcomes, real transaction boundaries, savepoint structure, bound parameter values
and a proxy-observed commit order. It does **not** record reads (so a read with side
effects — `nextval`, `set_config`, a volatile function — is not reproduced) or `SET`
statements such as `SET search_path`. It also does not record the data of
a `COPY … FROM STDIN`, the effect of an `EXECUTE` of a session-scoped prepared
statement, a statement whose text is not UTF-8, a statement whose first word holds a
non-ASCII character other than a space
(HeliosDB-Lite matches keywords upper-cased the Unicode way and runs `ınsert ınto kv …`,
with a dotless `ı`, as an INSERT), or (in builds with a result cache, `query-cache` or
`edge-proxy`) a statement whose leading comment PostgreSQL and HeliosDB-Nano/Lite end in
different places (`/* a /* b */ UPDATE …`, which one of them runs and the other rejects;
`/* it's */ UPDATE t SET v = 'a; DELETE FROM b; --'`, where HeliosDB-Lite's
statement splitter, which knows no comments, takes the quote for the start of a literal
and runs the DELETE); those mark the transaction incomplete and committed-history replay
refuses it. A leading comment holding a `;` or a `$`, or leaving a quote open, counts only
when a `;` other than the final one follows it; one whose quotes all close (a
sqlcommenter tag such as `/*controller='posts',action='index'*/`) leaves the statement
journaled and replayed by its first word.
Sequence values, `now()`, `random()` and other non-deterministic expressions inside a
journaled statement produce fresh values on replay — replay re-executes SQL, it does not
copy rows.

Replay also refuses a journal entry containing transaction-ending SQL (`COMMIT`,
`END`, `ROLLBACK`, `ABORT`, or `PREPARE TRANSACTION`) or ambiguous lexical boundaries
before sending that entry. This includes historical entries and complete
`BEGIN; ...; COMMIT` batches: replay owns the enclosing transaction, so an embedded
commit must not escape it. Ordinary multi-statement DML batches remain supported.
The guard conservatively refuses `ROLLBACK TO`; captured savepoints are handled by
truncating the journal's rolled-back entries instead. Legacy library entries with
bound parameters retain extended execution even when their protocol field defaults
to Simple.

**Retention is bounded and documented (TR-07).** Without `[journal] dir` the journal is
per-process memory bounded by `[journal] max_committed_*`: nothing survives a restart.
With `dir` set, committed transactions survive a restart up to `retain_bytes` on disk and
`max_committed_transactions` reloaded, subject to the fsync policy — a record is written
after the backend reported the commit, so a crash between the two loses that record.
The commit order is the order this proxy observed commits: a total order over everything
routed through it, not necessarily the backend's WAL order for commits that raced on
different sessions, and transactions that bypassed the proxy are not in it. This applies
to the write journal, **not** to in-session recovery: that path records its own
per-statement response digest and verifies it during replay (see
[In-session replay](#in-session-replay-the-core-path)).

**Time-window replay is not committed-history replay.** `time_window` flattens
interleaved transactions into timestamp order and continues past failures; it is a
best-effort tool for hydrating a staging copy. `committed_history` is the ledger-safe
mode: commit order, one transaction at a time, stop on first failure. Both say which one
they are (`mode`) and what backed them (`coverage`). Both send the transactions of every
database the proxy served to the one target database.

### Session state: `SET` is restored, the rest is not
The in-session path tracks `SET`/`RESET` transactionally — a `SET` inside a transaction is
restored only if that transaction commits, `ROLLBACK TO SAVEPOINT` discards the ones made
after the savepoint — and replays the resulting state onto the replacement backend, up to
`[limits] tr_max_session_set_statements` distinct variables. Beyond that cap the failover
is refused (`08006`) rather than completed with incomplete state.

`SET`s are tracked inside and outside transactions, alone or batched, in either protocol,
by reading each multi-statement query's or extended-protocol cycle's statements in order.
When a failed cycle leaves it open which of them ran, the session's settings become
unknown, and its failover is refused (`08006`) rather than completed without them, until
`DISCARD ALL`. Protocol-level prepared statements (`Parse` with a name) are re-prepared on
the replacement from the proxy's registry.

**State only the failed backend had ends the session instead of being left behind.**
Temporary tables, views and sequences; cursors declared `WITH HOLD`; statements prepared
with SQL `PREPARE`; `LISTEN` registrations; and session-level advisory locks exist only in
the backend that failed (an advisory lock was released when it died, so carrying on would
silently break the application's mutual exclusion). The proxy marks a session once such a
statement reaches its backend, in either protocol and inside multi-statement queries, and
a failover of a marked session is refused with `08006` naming what it held ("the session
held temporary tables, views or sequences, ... on the failed backend, which a replacement
backend cannot be given"); the client reconnects and recreates them. Marks are
conservative: a statement counts once it reached the backend, also if it failed, and a kind
is cleared only by a statement that clears all of it and succeeded: `DISCARD ALL` (every
kind), `DISCARD TEMP`, `CLOSE ALL`, `DEALLOCATE ALL`, `UNLISTEN *`,
`pg_advisory_unlock_all()`. Inside a transaction the marks wait for its end: a replay
(`tr_mode = transaction`) re-runs the statements that made them on the replacement, so only
state from before the transaction blocks it, while a re-home that aborts the transaction
is refused for what PostgreSQL keeps after a rollback (SQL prepared statements and advisory
locks). Under `tr_mode = none`, where nothing is restored, a session whose backend died
while it was idle is redialed only when it held nothing there; one with settings or any of
the state above gets `57P01` and is closed, as that mode promises.

**Two switches, both off by default, keep some of these sessions.** They act in every
`tr_mode` except `none`:

- `[tr] restore_temp_tables = true` creates the session's temporary tables again on the new
  primary, if they were declared with a column list and never received rows.
- `[tr] restore_cursors = true` declares the session's `WITH HOLD` cursors again: transaction
  replay runs the cursor's query a second time and skips the rows the client had already
  fetched. This is right only if the query returns the same rows in the same order again. The
  proxy does not check that: if rows before that position were inserted or deleted in the
  meantime, the client misses rows or gets rows twice, without an error.

Everything they do not cover still ends the session with `08006`. The conditions are in the
[configuration reference](configuration.md#temporary-tables-and-cursors-after-a-failover-tr).

### Snapshot-pinned transactions are not replayed
A transaction at `SERIALIZABLE` or `REPEATABLE READ` — set on `BEGIN`, through
`SET TRANSACTION`, or inherited from `default_transaction_isolation` — is marked
non-replayable. Its reads were taken against a snapshot that no replacement backend can
reproduce, so recovery reports the failure instead of silently continuing against a
different snapshot. The same applies to a response too large to have been digested within
`[limits] tr_max_observation_bytes`.

### Non-deterministic functions and sequences
`random()`, `clock_timestamp()`, `txid_current()`, and `nextval()` produce different
values on replay. Row-count verification will flag DML whose affected-row count diverges;
sequence values are not synchronized. This is inherent to statement-level replay.

### Array and binary parameters
Captured `Bind` values are replayed in their original format, so arrays and
binary-encoded values reproduce exactly under `committed_history` and in the library
replay. Library-recorded `JournalValue::Array` values render as PostgreSQL array
literals. The text-interpolating `time_window` path cannot render a binary-format value
and sends `NULL` for it; use `committed_history` for parameterised extended-protocol
writes.

### The proxy does not promote a standby by default
The daemon holds writes while it waits for an eligible primary, and it follows the leader that
a `[topology]` provider such as `postgres` or `patroni` names (`postgres-topology` feature). An
external HA manager or an operator must promote the database and fence the old primary; the
provider then moves the write destination. With static topology, configured roles must instead
be updated after promotion. See [topology providers](topology-providers.md). With a single
proxy, the opt-in [`[auto_promote]`](configuration.md#automatic-promotion-auto_promote) can
promote a standby.

---

## Comparison

| Capability | HeliosProxy TR | Oracle TAF | Oracle TAC | PgBouncer |
|---|---|---|---|---|
| Failover write-buffering (bounded by `write_timeout_secs`) | Yes | N/A | N/A | No |
| DML statement replay (journal-driven) | Yes (replay engine) | No | Yes | No |
| SELECT re-execution | Yes (`skip_read_only = false`) | Yes (read-only) | Yes | No |
| WAL-LSN wait before replay | Yes (`pg_last_wal_replay_lsn()`) | N/A | Yes | No |
| Result verification on replay | Ordered response digest, verified; divergence returns `40001` | Basic | Full | N/A |
| Session-state migration | `SET` state restored transactionally, protocol prepared statements re-prepared; a session holding temp tables, held cursors, SQL `PREPARE`, `LISTEN` or advisory locks is ended with `08006` rather than continued without them (`[tr]` can recreate some temp tables and held cursors; off by default) | Yes | Yes | No |
| Planned-switchover buffering | Yes (`SwitchoverBuffer`) | No | Yes | No |
| Persisted journal | Optional (`[journal] dir`, segmented, CRC-checked) | N/A | N/A | N/A |
| Open source | Yes | No | No | Yes |
| Proxy-level (no app driver) | Yes | Requires OCI | Requires JDBC | Yes (no TR) |

---

## See Also

- [Configuration Reference](configuration.md) — the `tr_*` keys and `write_timeout_secs`.
- [Topology Providers](topology-providers.md) — how the current primary is determined.
- [Admin API Reference](admin-api.md) — `/topology`, `/api/replay`, `/api/chaos`.
- [Architecture](architecture.md) — system overview and module map.
