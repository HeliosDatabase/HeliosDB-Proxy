# Fast Shared Connections (`skip_clean_reset` & `reset_on_owner_change`)

By default, HeliosProxy runs `reset_query` (`DISCARD ALL`) after every transaction in `transaction` and `statement` pooling, matching PgBouncer safety. This recipe explains when you can safely skip that round-trip, which combinations exist, what Proxy still catches vs cannot see, and how to measure and roll back.

> **TL;DR defaults (HeliosProxy `4.0.0`):** `skip_clean_reset = false` and `reset_on_owner_change = false` remain the defaults. Leave them `false` whenever multiple untrusted tenants share one DB login or when triggers, views, column defaults, custom operators, or rewrite rules mutate session state.

---

## 1. What Each Combination Does

| `skip_clean_reset` | `reset_on_owner_change` | Behavior on Transaction Release | Best Fit |
|---|---|---|---|
| `false` | `false` *(default)* | Always runs `DISCARD ALL` (or configured `reset_query`). Strict PgBouncer-compatible isolation. | Multi-tenant shared logins, RLS on session GUCs, databases with session-mutating triggers/views/defaults/operators/rules. |
| `true` | `false` | Skips `DISCARD ALL` when client SQL appears clean (no `SET`, temp table, `PREPARE`, `LISTEN`, advisory lock, `WITH HOLD`, `DO`, or explicit SQL function call). Any dirty statement still resets immediately on release. | High-throughput trusted **simple-protocol** autocommit services with plain SQL CRUD. |
| `false` | `true` | Tracks owner identity `(user, database, role, tenant, startup options, tracked GUCs, role_changed)` and prepared-statement signatures (`PooledPreparedState`). Skips `DISCARD ALL` when consecutive transactions share the same owner and stayed clean; resets on owner change or on dirty SQL/UDFs. | High-throughput trusted **prepared-statement** microservices with one DB login per trusted app (`0` `P_0` / `42P05` errors). |
| `true` | `true` | Combines clean-statement skipping with same-owner prepared-statement reuse. | Single-app workloads mixing plain simple SQL and prepared statements under one trusted login. |

> **Related throughput trade-off (`tr_enabled`):** Disabling Transaction Replay (`tr_enabled = false`) removed `~13.5%` write overhead in our single-pass PG `18.4` screening sweep (`session/prepared/64`), but removes failover replay without lost transactions. Keep `tr_enabled = true` unless your application explicitly handles retry/failover itself.

---

## 2. Measured Gains (`v4.0.0` Final Binary)

All figures come from [`docs/benchmarks/proxy-4.0.0-reset-on-owner-change.md`](../benchmarks/proxy-4.0.0-reset-on-owner-change.md) and [`proxy-4.0.0-reset-on-owner-change.json`](../benchmarks/proxy-4.0.0-reset-on-owner-change.json) (same final `4.0.0` binary for every arm; never quote HeliosDB-Nano numbers for PostgreSQL).

| Database | Workload (`c = 64`, `workers = 0`, `fsync = off`) | `default` (`false`/`false`) | `skip_clean_reset = true` | `reset_on_owner_change = true` | `both = true` |
|---|---|---:|---:|---:|---:|
| **PostgreSQL `18.4`** | Prepared read *(headline)* | `90,485` (`1.55 ms`) | `90,107` (`-0.4%`) | **`149,220` (`+64.9%`, `1.65×`, `0.73 ms`)** | `148,306` (`+63.9%`, `1.64×`) |
| **PostgreSQL `18.4`** | Prepared write | `11,023` (`26.14 ms`) | `10,983` (`-0.4%`) | `13,582` (`+23.2%`, `1.23×`) | **`13,671` (`+24.0%`, `1.24×`)** |
| **PostgreSQL `18.4`** | Prepared multi-statement tx | `23,572` (`4.46 ms`) | `23,331` (`-1.0%`) | **`31,061` (`+31.8%`, `1.32×`, `3.13 ms`)** | `30,538` (`+29.6%`, `1.30×`) |
| **PostgreSQL `18.4`** | Simple read | `96,100` (`1.49 ms`) | **`124,242` (`+29.3%`, `1.29×`, `1.12 ms`)** | `121,418` (`+26.3%`, `1.26×`) | `122,907` (`+27.9%`, `1.28×`) |
| **PostgreSQL `18.4`** | Simple write | `12,000` (`23.54 ms`) | `12,303` (`+2.5%`) | `12,316` (`+2.6%`) | `12,264` (`+2.2%`) |
| **PostgreSQL `18.4`** | Simple multi-statement tx | `25,898` (`4.16 ms`) | **`27,737` (`+7.1%`, `1.07×`, `3.78 ms`)** | `27,280` (`+5.3%`) | `27,067` (`+4.5%`) |
| **HeliosDB-Nano `5.6.1`** | All workloads | *Pending `5.6.1` release* | *Pending `5.6.1` release* | *Pending `5.6.1` release* | *Pending `5.6.1` release* |

- **`fsync = on` (durable commits):** spinning-disk writes (`361–432 TPS`) mask the write gain; **reads keep `+24%..+58%`**.
- **Single `DISCARD ALL` RTT (PG `18.4`):** `0.0584 ms` mean (`p50 = 0.0578 ms`, `p99 = 0.0677 ms`).
- **Release check (`v3.6.1` → `4.0.0`, default flags, `workers = 0`, 4 alternating passes):** **`16/16 PASS`** (`-1.84%..+2.58%` TPS, `-5.98%..+2.76%` p99).

---

## 3. Risk: What Proxy Detects vs Cannot See (Live-Tested on PostgreSQL `18.4`)

In `4.0.0`, `skip_clean_reset = true`, `multiplex_session_settings = true`, and `reset_on_owner_change = true` all run both `stmt_leaves_session_state` and `sql_may_call_opaque_function` across both simple and extended protocols.

> **Upgrade note (`3.6.1` → `4.0.0`):** In `3.6.1`, opting into `reset_on_owner_change = true` missed SQL function calls inside prepared/extended queries. `4.0.0` closes both simple and extended SQL function calls and fixes `pending_owner_reset` flag-clearing ordering.

### Explicit client SQL state classes (verified `35/35 PASS` on live PG `18.4` across all modes)

| State class | Detected & reset? |
|---|---|
| `SET` / `RESET` (standard & custom GUCs, `work_mem`, `search_path`, `statement_timeout`, `application_name`, `helios.tenant`, `app.tenant_id`) | Yes |
| Direct `set_config(..., false)` (simple & extended) | Yes |
| `DO $$ ... $$` anonymous blocks | Yes |
| Explicit / schema-qualified / extension UDF calls (`SELECT fn(...)`, `SELECT public.fn(...)`, simple & extended, incl. same-batch `Close`) | Yes |
| `CREATE TEMP TABLE` (simple & extended) | Yes |
| SQL `PREPARE` and extended same-name `P_0` reuse | Yes |
| `pg_advisory_lock` (session-level, simple & extended) | Yes |
| `LISTEN` channels (simple & extended) | Yes |
| `DECLARE ... WITH HOLD` cursors (simple & extended) | Yes |
| `SET ROLE` / `SET SESSION AUTHORIZATION` | Yes |

### Server-side mechanisms (live PG `18.4` 7-mechanism probe, pure target SQL, warmed same-PID reuse)

| Mechanism | Example client SQL | `default` (`false`/`false`) | `skip_clean_reset = true` | `reset_on_owner_change = true` | `both = true` | `multiplex_session_settings = true` |
|---|---|---|---|---|---|---|
| `trigger` | `INSERT INTO t_trig VALUES (1)` | Safe | **LEAKS** | **LEAKS** | **LEAKS** | Safe without matching GUC digest* |
| `view` | `SELECT * FROM v_dirty` | Safe | **LEAKS** | **LEAKS** | **LEAKS** | Safe without matching GUC digest* |
| `column_default` | `INSERT INTO t_def (id) VALUES (1)` | Safe | **LEAKS** | **LEAKS** | **LEAKS** | Safe without matching GUC digest* |
| `custom_operator` | `SELECT 1 ===# 2` | Safe | **LEAKS** | **LEAKS** | **LEAKS** | Safe without matching GUC digest* |
| `rewrite_rule` | `INSERT INTO t_rule VALUES (1)` | Safe | **LEAKS** | **LEAKS** | **LEAKS** | Safe without matching GUC digest* |
| `do_block` | `DO $$ ... set_config(..., false) ... $$` | Safe | Safe | Safe | Safe | Safe |
| `extension_qualified_fn` | `SELECT public.fn_set_tenant('ext_a')` | Safe | Safe | Safe | Safe | Safe |

*\*Under `multiplex_session_settings = true`, a connection is only parked without reset when a tracked GUC digest is active and matches; if two clients share that exact tracked GUC digest, server-side triggers/views/defaults/operators/rules remain invisible to static SQL inspection.*

---

## 4. Not For You If

- Multiple tenants share one database login and Row-Level Security (RLS) reads a session setting (`current_setting('app.tenant_id', true)`).
- Your application relies on temporary tables, `LISTEN`, session-level `pg_advisory_lock`, `WITH HOLD` cursors, or `SET` without `LOCAL`.
- Any table, view, column default, custom operator, or rewrite rule mutates session GUCs or roles behind plain `SELECT`/`INSERT`/`UPDATE`/`DELETE`.

## 5. Good For

- One trusted application (or one tenant isolation boundary) per database login.
- Short, high-frequency prepared statements (`reset_on_owner_change = true`) or plain simple-protocol CRUD (`skip_clean_reset = true`).
- Workloads that set per-transaction context using `SET LOCAL` inside `BEGIN ... COMMIT`.

---

## 6. How to Check Before Switching On (and Roll Back)

1. **Audit your database for hidden session mutations** before enabling either flag:

   ```sql
   SELECT proname, prosrc
   FROM pg_proc
   WHERE prosrc ILIKE '%set_config%'
      OR prosrc ILIKE '%advisory%'
      OR prosrc ILIKE '%CREATE%TEMP%';
   ```

2. **Watch skipped vs total parked resets** on the Admin API (`GET /api/stats` — note that `resets_skipped_total` is currently exposed on `/api/stats`, not as a Prometheus `heliosdb_proxy_pool_*` counter):

   ```bash
   curl -s http://127.0.0.1:9100/api/stats | python3 -c "
   import json, sys
   p = json.load(sys.stdin)['pools']['idle_pool']
   parked = p['parked_total']
   skipped = p['resets_skipped_total']
   print(f'reuses={p[\"reuses_total\"]} parked={parked} resets_skipped={skipped} resets_forced={parked - skipped}')
   "
   ```

3. **Run the live isolation test** against a staging database:

   ```bash
   HELIOS_ROW14_PG_ADDR=127.0.0.1:5432 \
     cargo test --locked --release --test row14_live_isolation live_pg_ -- --ignored --nocapture --test-threads=1
   ```

4. **Rollback:** Set `skip_clean_reset = false` and `reset_on_owner_change = false` and restart (or redeploy) HeliosProxy. Unconditional `DISCARD ALL` resumes immediately on every transaction release.

---

## 7. Running One Fast Pool and One Strict Pool

`[pool_mode]` settings are **process-global** (per-tenant overrides in `[[tenants]]` control `pool_max_idle` and connection caps, not `skip_clean_reset` or `reset_on_owner_change`). To keep strict reset isolation for multi-tenant traffic while accelerating a trusted service, run **two HeliosProxy instances**:

```toml
# proxy-strict.toml (multi-tenant / RLS / triggers) — port 6432
listen_address = "0.0.0.0:6432"
admin_address  = "127.0.0.1:9100"

[pool_mode]
mode = "transaction"
max_pool_size = 64
skip_clean_reset = false
reset_on_owner_change = false

[[nodes]]
host = "pg-primary.internal"
port = 5432
role = "primary"
enabled = true
```

```toml
# proxy-fast.toml (single trusted app, prepared statements) — port 6433
listen_address = "0.0.0.0:6433"
admin_address  = "127.0.0.1:9101"

[pool_mode]
mode = "transaction"
max_pool_size = 64
skip_clean_reset = false
reset_on_owner_change = true

[[nodes]]
host = "pg-primary.internal"
port = 5432
role = "primary"
enabled = true
```
