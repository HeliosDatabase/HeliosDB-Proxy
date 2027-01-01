# Upgrading from HeliosProxy 3.6.x to 4.0.0

HeliosProxy `4.0.0` introduces four deliberate breaking or behavioral changes
plus an opt-in commit-outcome token to eliminate ambiguous `08007` outcomes on
`COMMIT` failures.

## 1. Upgrading from 3.x (Library users): removed deprecated modules, `ha-tr` feature, and internal-only public API

- **Deleted modules:** `heliosdb_proxy::pipeline` and
  `heliosdb_proxy::load_balancer`. Extended-protocol `Flush`/`Sync` pipelining
  and runtime load balancing live directly in `server`.
- **Removed Cargo feature:** `ha-tr` (previously a deprecated no-op). Transaction
  Replay is always compiled and controlled at runtime by `tr_enabled` /
  `tr_mode`.
  - Downstream crates mapping `heliosdb-proxy?/ha-tr` must drop that feature
    reference when upgrading to `4.0.0`.
  - The capabilities manifest entry `"ha-tr"` is replaced by
    `"transaction-replay"` (`compiled = true`, `enabled = config.tr_enabled`,
    `wired = true`).
- **Privatized internal modules (`pub(crate)`):** `admin`, `agent_contract`,
  `auth_scram`, `auto_promote`, `branch`, `catalog`, `client_tls`,
  `database_name`, `failover_replay`, `gateway_cache`, `gateway_drain`,
  `gateway_policy`, `mirror`, `node_overrides`, `replay`, `request`,
  `routing_snapshot`, `tenant_controls`, `x509_leaf`.
- **Hidden CLI modules (`#[doc(hidden)] pub`):** `check_cli`, `cluster_cli`,
  `plugin_registry`, `release_manifest`, `shard_cli`, `skills`, `top`.

## 2. `[sharding] hash_mode` now defaults to `"strict_v2"`

In `3.6.x`, `[sharding] hash_mode` defaulted to `"legacy_v1"`. In `4.0.0`, the
default is `"strict_v2"`, which:

- preserves leading and trailing whitespace in text shard keys,
- keeps literal `"null"` strings (any ASCII case) distinct from SQL `NULL`, and
- hashes canonical hyphenated UUID text literals and binary UUID (`OID 2950`)
  parameters identically on `family = "auto"` columns.

### Upgrade / rollback options

- **If you have an existing `legacy_v1` cluster:** audit before upgrading with:

  ```bash
  heliosdb-proxy shard migrate-hash -c proxy.toml --live --emit-sql migrate.sql
  ```

  Or pin the previous behavior explicitly during rollout:

  ```toml
  [sharding]
  hash_mode = "legacy_v1"
  ```

- **If starting a fresh cluster:** keep the default (`"strict_v2"`).

## 3. `[pool_mode] reset_on_owner_change` stays `false` by default (hardened opt-in)

Transaction and statement pooling **keep `reset_on_owner_change = false` by
default** (and `skip_clean_reset = false`), preserving strict
PgBouncer-compatible unconditional `reset_query` execution on every transaction
release.

- Opting into `reset_on_owner_change = true` skips `DISCARD ALL` when consecutive
  transactions share the same `(user, database, role, tenant, startup options,
  tracked GUCs, role_changed)` owner identity and the prior lease stayed clean.
- A **fail-closed same-owner guard** forces a reset whenever the prior lease
  touched `CREATE TEMP TABLE`, `LISTEN`, session advisory locks, `WITH HOLD`
  cursors, SQL `PREPARE`, direct `set_config(..., false)`, untracked `SET`s,
  `DO` blocks, or explicit SQL function calls.
  *(Release note for upgrades from earlier versions:
  - `skip_clean_reset = true` (introduced in `1.4.0`, affected `1.4.0–3.6.1`):
    missed calls to user-defined SQL functions in simple queries, allowing
    session state (such as a tenant GUC set inside a UDF) to persist on a reused
    connection so a subsequent client could see another client's rows under RLS.
    Closed in `4.0.0`.
  - `reset_on_owner_change = true` (introduced in `3.6.0`, affected
    `3.6.0–3.6.1`): missed SQL function calls in prepared/extended (and
    single-statement simple) queries. Closed in `4.0.0`, along with the
    `pending_owner_reset` flag-clearing ordering.)*
- **Server-side bypass caveat:** triggers, views, column defaults, custom
  operators, and rewrite rules can still mutate session state without any
  function call appearing in client SQL text. Keep `reset_on_owner_change = false`
  and `skip_clean_reset = false` when sharing one DB login across untrusted
  tenants or using such server-side objects.
- `PoolingMode::Session` is unaffected (no-op).
- See [Fast Shared Connections](recipes/fast-shared-connections.md) and the
  [PG 18.4 + Nano 5.6.1 fast-settings benchmark](benchmarks/proxy-4.0.0-reset-on-owner-change.md)
  to decide which setting fits your workload (minimum safe HeliosDB-Nano version
  is **`5.6.1`**, which fixes `DISCARD ALL` / `DISCARD TEMP` temp-table cleanup;
  also covers the `tr_enabled = false` write-throughput trade against failover replay).
- **Pass-through SCRAM auth under burst concurrency:** when client concurrency
  exceeds `max_pool_size` with pass-through SCRAM authentication, set
  `[[nodes]] max_connections` (engaging direct connection handoff) or configure
  `[auth] mode = "scram"` with an `auth_file` so burst pool misses do not
  attempt unauthenticated backend dials.

## 4. Opt-in `[commit_outcome]` token (eliminating `08007` on `COMMIT`)

Disabled by default (`enabled = false`). Under `tr_mode = "transaction"` on
non-sharded primaries, enable `[commit_outcome]` to stamp a 128-bit random token
inside each write-bearing transaction before forwarding a plain single-statement
`COMMIT`/`END`. If the backend drops while `COMMIT` is in flight, recovery probes
the replacement primary and either synthesizes `COMMIT` (replaying any pending
committed GUCs), replays a confirmed rollback with a fresh token, or returns
retryable SQLSTATE `40001` with `ReadyForQuery('I')`.

```toml
[commit_outcome]
enabled = true
table = "public.helios_commit_outcomes"
auto_create_table = true
retention_secs = 3600
prune_interval_secs = 300
```

When `auto_create_table = false`, pre-create:

```sql
CREATE TABLE public.helios_commit_outcomes (
    token TEXT PRIMARY KEY,
    created_at BIGINT NOT NULL
);
```

Grant the application role `INSERT` and `SELECT`, and grant the `[health]`
pruner role `DELETE` (if `prune_interval_secs > 0`).

## 5. Hash-sharded `family = "auto"` column-type resolution at startup

In `4.0.0`, hash-sharded tables (`hdb_slot_v1` / `pg_hash`) with key columns left
on `family = "auto"` (either explicit or omitted `family`) resolve their real
column type at startup from `hdb_shard_keys` on HeliosDB-Nano or from the
`RowDescription` column type OID (`SELECT "<col>" FROM <table> LIMIT 0`) on
PostgreSQL. This ensures literals, text-format parameters, and binary-format
parameters always route to a single slot; integer key columns keep their
existing `Int8` slots.

- **Who is affected:** deployments using `hdb_slot_v1` or `pg_hash` tables whose
  `TEXT` (or `UUID`) shard-key column is configured with `family = "auto"`,
  especially tables containing numeric-looking text keys such as `'42'`.
- **Fail-closed startup:** if any `hash` + `family = "auto"` key column cannot
  be resolved at startup (missing `[health]`/`[topology]` credentials, missing
  table/column, unsupported column type OID, or conflicting types across
  reachable shards), HeliosProxy refuses to start with an actionable error.
- **How to check:** run `migrate-hash --live`, which resolves real column types
  and scans integer-looking text keys, whitespace-padded text, literal `"null"`,
  and UUID strings on `family = "auto"` columns:

  ```bash
  heliosdb-proxy shard migrate-hash -c proxy.toml --live --emit-sql migrate.sql
  ```

- **What to do:** configure explicit `family = "text"` / `"integer"` / `"uuid"`
  in `[[sharding.tables.key_columns]]` (or provide `[health]` / `[topology]`
  credentials for startup schema inspection), and move any rows flagged by
  `migrate-hash --live` during a maintenance window or handover hold.
