# Upgrading from HeliosProxy 3.6.x to 4.0.0

HeliosProxy `4.0.0` introduces four deliberate breaking or behavioral changes
plus an opt-in commit-outcome token to eliminate ambiguous `08007` outcomes on
`COMMIT` failures.

## 1. Removed deprecated modules, `ha-tr` feature, and internal-only public API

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

## 3. `[pool_mode] reset_on_owner_change` now defaults to `true`

Transaction and statement pooling now default to `reset_on_owner_change = true`
(same-owner connection reuse skips `DISCARD ALL` when clean, while changing
user, database, role, tenant, or GUCs runs a reset).

- A **fail-closed same-owner guard** forces a reset whenever the previous
  borrower ran `CREATE TEMP TABLE`, `LISTEN`, session advisory locks,
  `WITH HOLD` cursors, SQL `PREPARE`, direct `set_config(..., false)`, or
  untracked `SET` statements (`non_guc_dirty || session_locks`).
- **Caveat (opaque server-side code):** a direct `set_config(..., false)` call
  inside a PL/pgSQL function or trigger body cannot be observed from client SQL
  text. Applications that call `set_config(..., false)` inside stored
  functions across connections sharing the same DB user and GUCs should set
  `reset_on_owner_change = false` (PgBouncer-compatible eager reset on every
  checkout).
- `PoolingMode::Session` is unaffected (`reset_on_owner_change` is a no-op).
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
