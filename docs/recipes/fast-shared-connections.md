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

All figures come from [`docs/benchmarks/proxy-4.0.0-reset-on-owner-change.md`](../benchmarks/proxy-4.0.0-reset-on-owner-change.md) and [`proxy-4.0.0-reset-on-owner-change.json`](../benchmarks/proxy-4.0.0-reset-on-owner-change.json) (headline `c = 64` confirmed on HeliosProxy `4.0.0` commit `4dcfc84` / `adb98bf`, PostgreSQL `c = 16, 128` / `workers = 4` / durable on `d7af954`, all Nano `5.6.1` arms on `4dcfc84`, same binary for every arm; never quote HeliosDB-Nano numbers for PostgreSQL). Gains vary sharply by workload — cells with zero gain or slight noise are shown alongside the gains.

In the table below, PostgreSQL ran with `fsync = off`, `synchronous_commit = off`, and HeliosDB-Nano `5.6.1` ran with `--no-durable` (`--data-dir /data`). With safe disk writes enabled on spinning hard disks, read gains persist (`+24%..+58%` PG, `+39%..+121%` Nano) while durable simple writes show no measurable difference (Nano `60`-pair log-scale geometric mean **`1.02×`**, 95% bootstrap CI **`0.96×–1.07×`**, median `1.03×`).

| Database | Workload (`c = 64`, `workers = 0`, non-durable) | `default` (`false`/`false`) | `skip_clean_reset = true` | `reset_on_owner_change = true` | `both = true` |
|---|---|---:|---:|---:|---:|
| **PostgreSQL `18.4`** | Prepared read *(headline)* | `91,091` (`1.54 ms`) | `90,394` (`-0.8%`) | **`149,957` (`+64.6%`, `1.65×`, `0.71 ms`)** | `149,657` (`+64.3%`, `1.64×`) |
| **PostgreSQL `18.4`** | Prepared write | `11,131` (`25.89 ms`) | `10,979` (`-1.4%`) | `13,525` (`+21.5%`, `1.22×`) | **`13,603` (`+22.2%`, `1.22×`, `22.63 ms`)** |
| **PostgreSQL `18.4`** | Prepared multi-statement tx | `23,723` (`4.46 ms`) | `23,407` (`-1.3%`) | `30,672` (`+29.3%`, `1.29×`) | **`30,917` (`+30.3%`, `1.30×`, `3.23 ms`)** |
| **PostgreSQL `18.4`** | Simple read | `94,437` (`1.51 ms`) | **`121,386` (`+28.5%`, `1.29×`, `1.15 ms`)** | `119,881` (`+26.9%`, `1.27×`) | `118,840` (`+25.8%`, `1.26×`) |
| **PostgreSQL `18.4`** | Simple write | `11,585` (`24.55 ms`) | **`12,071` (`+4.2%`, `1.04×`, `23.73 ms`)** | `11,911` (`+2.8%`) | `11,645` (`+0.5%`) |
| **PostgreSQL `18.4`** | Simple multi-statement tx | `24,693` (`4.42 ms`) | **`27,018` (`+9.4%`, `1.09×`, `3.97 ms`)** | `26,694` (`+8.1%`) | `26,680` (`+8.0%`) |
| **HeliosDB-Nano `5.6.1`** | Prepared read *(headline)* | `68,659` (`1.36 ms`) | `66,801` (`-2.7%`, `0.97×`) | **`158,569` (`+130.9%`, `2.31×`, `0.73 ms`)** | `153,479` (`+123.5%`, `2.23×`) |
| **HeliosDB-Nano `5.6.1`** | Prepared write | `13,678` (`9.26 ms`) | `14,113` (`+3.2%`, `1.03×`) | `18,904` (`+38.2%`, `1.38×`) | **`19,162` (`+40.1%`, `1.40×`, `6.72 ms`)** |
| **HeliosDB-Nano `5.6.1`** | Prepared multi-statement tx | `20,153` (`5.35 ms`) | `19,898` (`-1.3%`, `0.99×`) | `28,045` (`+39.2%`, `1.39×`) | **`28,948` (`+43.6%`, `1.44×`, `4.34 ms`)** |
| **HeliosDB-Nano `5.6.1`** | Simple read | `106,414` (`0.99 ms`) | **`156,318` (`+46.9%`, `1.47×`, `0.77 ms`)** | `151,787` (`+42.6%`, `1.43×`) | `151,851` (`+42.7%`, `1.43×`) |
| **HeliosDB-Nano `5.6.1`** | Simple write | `17,718` (`6.42 ms`) | `18,200` (`+2.7%`, `1.03×`) | `17,920` (`+1.1%`, `1.01×`) | **`18,702` (`+5.5%`, `1.06×`, `6.01 ms`)** |
| **HeliosDB-Nano `5.6.1`** | Simple multi-statement tx | `27,918` (`4.09 ms`) | `28,898` (`+3.5%`, `1.03×`) | `29,279` (`+4.9%`, `1.05×`) | **`29,329` (`+5.1%`, `1.05×`, `3.85 ms`)** |

- **Flat / negative cells to keep in mind:** `skip_clean_reset = true` skips **`0%`** of prepared statements on both databases (`-4.1%..+3.2%`, noise). Simple writes at `c = 16` or `c = 128` show `-1.7%..+5.5%` (flat to marginal).
- **Durable commits on spinning hard disks:**
  - **PostgreSQL `18.4` (`fsync = on`, 3 passes, less certain):** writes (`314–506 TPS`) show **no measurable difference** across modes; reads keep **`+24%..+58%`**.
  - **HeliosDB-Nano `5.6.1` (`--durable`, `60` alternating pairs at `c = 64`, log-scale geometric mean & 95% bootstrap CI; `±3%` precision was not reached within `60` pairs):** `simple write` geometric mean **`1.02×`** (`0.96×–1.07×`, median **`1.03×`**, `100%` resets skipped — **no measurable difference**, the initial 3-pass `0.86×` is not confirmed); `prepared write` geometric mean **`1.20×`** (`1.13×–1.27×`, median **`1.19×`**, **real gain**). Other 3-pass durable cells are **less certain**; reads keep **`+39%..+121%`**.
- **Single `DISCARD ALL` RTT:** PG `18.4` `0.0584 ms` mean (`p50 = 0.0578`, `p99 = 0.0677`) vs Nano `5.6.1` `0.0939 ms` mean (`p50 = 0.0942`, `p99 = 0.1079`, **`1.61×`** costlier).
- **Release check (`v3.6.1` → `4.0.0`, default flags, `workers = 0`, 4 alternating passes):** PG `18.4` `d7af954` **`16/16 PASS`** (`-1.84%..+2.58%` TPS, `-5.98%..+2.76%` p99) + `4dcfc84` `simple/64` **`4/4 PASS`**; Nano `5.6.1` paired median TPS ratios **`0.990×–1.014×`** (`13/16` within `3.0%` mean `p99`; `3` `session` read cells `+3.50%..+6.35%` under `load1` median `19.42` with flat TPS `-0.34%..+0.02%`).

### One Clear Rule: When to Switch On (and Minimum Versions)

- **PostgreSQL `14–18`:** Keep both flags **`false`** unless one trusted application owns each DB login with no session-mutating triggers/views/defaults/operators/rules. When safe, use `reset_on_owner_change = true` for prepared workloads (`+54%..+65%` reads, `+22%..+30%` non-durable writes) or `skip_clean_reset = true` for plain simple reads (`+24%..+36%`).
- **HeliosDB-Nano (minimum version `5.6.1`):** Do **not** enable `transaction`/`statement` pooling reset optimizations on Nano `< 5.6.1` (`5.6.1` fixes `DISCARD ALL` / `DISCARD TEMP` / `DISCARD TEMPORARY` to drop session temp tables before returning `CommandComplete`, verified `50/50` checks across `5/5` `row14_live_isolation` modes). On **`5.6.1+`** with one trusted app per login, use `reset_on_owner_change = true` for prepared workloads (`+71%..+135%` reads, `+24%..+46%` non-durable writes, `1.20×` durable prepared writes) or `skip_clean_reset = true` for plain simple reads (`+26%..+50%`).

---

## 3. Risk: What Proxy Detects vs Cannot See (Live-Tested on PostgreSQL `18.4`)

In `4.0.0`, `skip_clean_reset = true`, `multiplex_session_settings = true`, and `reset_on_owner_change = true` all run both `stmt_leaves_session_state` and `sql_may_call_opaque_function` across both simple and extended protocols.

> **Upgrade note (earlier versions → `4.0.0`):**
> - `skip_clean_reset = true` (introduced in **`1.4.0`**, affected **`1.4.0–3.6.1`**) missed calls to user-defined SQL functions in simple queries, allowing session state to persist on a reused connection so a subsequent client could see another client's rows under RLS. Closed in `4.0.0`.
> - `reset_on_owner_change = true` (introduced in **`3.6.0`**, affected **`3.6.0–3.6.1`**) missed SQL function calls in prepared/extended (and single-statement simple) queries. Closed in `4.0.0`, along with `pending_owner_reset` flag-clearing ordering.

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

1. **Audit your database (non-system schemas) for hidden session mutations** before enabling either flag:

   ```sql
   WITH flagged_procs AS (
       SELECT
           p.oid,
           n.nspname,
           p.proname,
           l.lanname,
           pg_get_function_identity_arguments(p.oid) AS args,
           CASE
               WHEN l.lanname IN ('c', 'internal') THEN 'opaque_language:' || l.lanname
               WHEN p.proconfig IS NOT NULL THEN 'proconfig'
               ELSE 'source_pattern'
           END AS reason
       FROM pg_proc p
       JOIN pg_namespace n ON n.oid = p.pronamespace
       JOIN pg_language l ON l.oid = p.prolang
       WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
         AND n.nspname NOT LIKE 'pg_toast%'
         AND (
             l.lanname IN ('c', 'internal')
             OR p.proconfig IS NOT NULL
             OR p.prosrc ~* '(\mset_config\M|\mset\s+(local\s+)?(role|session\s+authorization|[a-z_][a-z0-9_.]*\s*(=|to))|\mexecute\M|\mlisten\M|\mprepare\M|\madvisory|\mcreate\s+(temp|temporary)\M|\mwith\s+hold\M)'
         )
   )
   SELECT 'function' AS object_type,
          nspname || '.' || proname || '(' || args || ')' AS object_name,
          reason AS detail
   FROM flagged_procs
   UNION ALL
   SELECT 'trigger',
          n.nspname || '.' || c.relname || '.' || t.tgname,
          'calls ' || fp.nspname || '.' || fp.proname
   FROM pg_trigger t
   JOIN pg_class c ON c.oid = t.tgrelid
   JOIN pg_namespace n ON n.oid = c.relnamespace
   JOIN flagged_procs fp ON fp.oid = t.tgfoid
   WHERE NOT t.tgisinternal
     AND n.nspname NOT IN ('pg_catalog', 'information_schema')
     AND n.nspname NOT LIKE 'pg_toast%'
   UNION ALL
   SELECT 'view',
          n.nspname || '.' || c.relname,
          'depends on ' || fp.nspname || '.' || fp.proname
   FROM pg_class c
   JOIN pg_namespace n ON n.oid = c.relnamespace
   JOIN pg_rewrite r ON r.ev_class = c.oid AND r.rulename = '_RETURN'
   JOIN pg_depend d ON d.classid = 'pg_rewrite'::regclass AND d.objid = r.oid
   JOIN flagged_procs fp ON d.refclassid = 'pg_proc'::regclass AND d.refobjid = fp.oid
   WHERE c.relkind = 'v'
     AND n.nspname NOT IN ('pg_catalog', 'information_schema')
     AND n.nspname NOT LIKE 'pg_toast%'
   UNION ALL
   SELECT 'column_default',
          n.nspname || '.' || c.relname || '.' || a.attname,
          pg_get_expr(ad.adbin, ad.adrelid)
   FROM pg_attrdef ad
   JOIN pg_class c ON c.oid = ad.adrelid
   JOIN pg_namespace n ON n.oid = c.relnamespace
   JOIN pg_attribute a ON a.attrelid = ad.adrelid AND a.attnum = ad.adnum
   LEFT JOIN pg_depend d ON d.classid = 'pg_attrdef'::regclass AND d.objid = ad.oid
       AND d.refclassid = 'pg_proc'::regclass
   LEFT JOIN flagged_procs fp ON fp.oid = d.refobjid
   WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
     AND n.nspname NOT LIKE 'pg_toast%'
     AND (
         fp.oid IS NOT NULL
         OR pg_get_expr(ad.adbin, ad.adrelid) ~* '(\mset_config\M|\mset\s+|\mlisten\M|\mprepare\M)'
     )
   UNION ALL
   SELECT 'operator',
          n.nspname || '.' || o.oprname,
          'calls ' || fp.nspname || '.' || fp.proname
   FROM pg_operator o
   JOIN pg_namespace n ON n.oid = o.oprnamespace
   JOIN flagged_procs fp ON fp.oid = o.oprcode
   WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
     AND n.nspname NOT LIKE 'pg_toast%'
   UNION ALL
   SELECT 'rule',
          n.nspname || '.' || c.relname || '.' || r.rulename,
          pg_get_ruledef(r.oid)
   FROM pg_rewrite r
   JOIN pg_class c ON c.oid = r.ev_class
   JOIN pg_namespace n ON n.oid = c.relnamespace
   LEFT JOIN pg_depend d ON d.classid = 'pg_rewrite'::regclass AND d.objid = r.oid
       AND d.refclassid = 'pg_proc'::regclass
   LEFT JOIN flagged_procs fp ON fp.oid = d.refobjid
   WHERE r.rulename <> '_RETURN'
     AND n.nspname NOT IN ('pg_catalog', 'information_schema')
     AND n.nspname NOT LIKE 'pg_toast%'
     AND (
         fp.oid IS NOT NULL
         OR pg_get_ruledef(r.oid) ~* '(\mset_config\M|\mset\s+|\mlisten\M|\mprepare\M)'
     )
   ORDER BY 1, 2;
   ```

   > **Important:** an empty result is **not proof of safety**. Functions written in C or other compiled/external languages, installed extensions, dynamic SQL assembled across helpers, or indirect calls cannot be proved free of session side effects by scanning `pg_proc.prosrc`.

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

3. **Test your own application workload for leftover session state** against a staging Proxy configured with `workers = 1` and `max_pool_size = 1` (with your chosen `skip_clean_reset` / `reset_on_owner_change` flags). Save your application's representative statements in `app_workload.sql`, then run:

   ```bash
   #!/usr/bin/env bash
   # Usage:
   #   PGHOST=127.0.0.1 PGPORT=6432 PGUSER=app PGDATABASE=app \
   #     [EXTRA_GUCS=app.tenant_id,app.user_id] ./check-app-session-leak.sh app_workload.sql
   set -euo pipefail
   WORKLOAD="${1:?usage: $0 <app_workload.sql>}"
   SIGDIR="$(mktemp -d)"
   trap 'rm -rf "$SIGDIR"' EXIT
   export READY_FILE="$SIGDIR/b_ready"
   export GO_FILE="$SIGDIR/go_b"

   # Optional custom placeholder GUCs (e.g. app.* / tenant.*) that PostgreSQL omits from pg_settings.
   EXTRA_GUC_SQL=""
   if [[ -n "${EXTRA_GUCS:-}" ]]; then
     IFS=',' read -ra GUCS <<< "$EXTRA_GUCS"
     for g in "${GUCS[@]}"; do
       g="$(printf '%s' "$g" | xargs)"
       [[ -n "$g" ]] || continue
       if [[ ! "$g" =~ ^[a-zA-Z_][a-zA-Z0-9_]*(\.[a-zA-Z_][a-zA-Z0-9_]*)?$ ]]; then
         echo "ERROR: invalid GUC name in EXTRA_GUCS: $g" >&2
         exit 2
       fi
       EXTRA_GUC_SQL+="SELECT 'custom_guc', '$g=' || current_setting('$g', true), '' WHERE NULLIF(current_setting('$g', true), '') IS NOT NULL;"$'\n'
     done
   fi

   # Client B: connect and warm up first so both clients authenticate before reuse,
   # then wait and inspect all 6 session-state categories inside one transaction.
   (
     psql -X -q -t -A -F $'\t' -v ON_ERROR_STOP=1 >"$SIGDIR/check.out" <<SQL
   SELECT 1;
   \\! touch "\$READY_FILE"
   \\! sh -c 'i=0; while [ ! -f "\$GO_FILE" ] && [ "\$i" -lt 400 ]; do sleep 0.05; i=\$((i + 1)); done; test -f "\$GO_FILE"'
   BEGIN;
   SELECT 'pid', pg_backend_pid()::text, '';
   SELECT 'setting', name || '=' || setting, 'source=' || source
     FROM pg_settings WHERE source = 'session';
   ${EXTRA_GUC_SQL}SELECT 'temp_table', n.nspname || '.' || c.relname, ''
     FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
     WHERE c.relpersistence = 't' AND n.nspname LIKE 'pg_temp_%';
   SELECT 'prepared', name, statement
     FROM pg_prepared_statements;
   SELECT 'advisory_lock', classid::text || ':' || objid::text || ':' || objsubid::text, mode
     FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid();
   SELECT 'listen', ch, ''
     FROM pg_listening_channels() AS ch;
   SELECT 'role', 'current_user=' || current_user, 'session_user=' || session_user
     WHERE current_user <> session_user;
   COMMIT;
   SQL
   ) &
   B_PID=$!

   for _ in $(seq 1 200); do
     if [[ -f "$READY_FILE" ]]; then break; fi
     sleep 0.05
   done
   if [[ ! -f "$READY_FILE" ]]; then
     echo "ERROR: client B failed to warm up" >&2
     kill "$B_PID" 2>/dev/null || true
     exit 2
   fi

   # Client A: warm up, record the pooled backend PID *before* running the workload
   # (so pg_backend_pid() never resets state left behind by the workload), then run it.
   OUT_A=$(psql -X -q -t -A -v ON_ERROR_STOP=1 <<SQL
   SELECT 1;
   SELECT '__HELIOS_PID__:' || pg_backend_pid()::text;
   \\i $WORKLOAD
   SQL
   )
   PID_A=$(printf '%s\n' "$OUT_A" | awk -F':' '$1 == "__HELIOS_PID__" && !seen { print $2; seen = 1 }')

   # Give Proxy a moment to finish parking Client A's backend before Client B checks it out.
   sleep 0.3
   touch "$GO_FILE"
   wait "$B_PID"

   CHECK_OUT="$(cat "$SIGDIR/check.out")"
   PID_B=$(printf '%s\n' "$CHECK_OUT" | awk -F'\t' '$1 == "pid" && !seen { print $2; seen = 1 }')
   if [[ -z "$PID_A" || "$PID_A" != "$PID_B" ]]; then
     echo "ERROR: did not reuse the same backend (client A pid=${PID_A:-none}, client B pid=${PID_B:-none}); use workers=1 and max_pool_size=1" >&2
     exit 2
   fi

   LEFTOVERS=$(printf '%s\n' "$CHECK_OUT" | awk -F'\t' '$1 != "pid" && $1 != "1" && NF > 0')
   if [[ -n "$LEFTOVERS" ]]; then
     echo "FAIL: leftover session state visible to client B on backend pid=$PID_B:" >&2
     printf '%s\n' "$LEFTOVERS" >&2
     exit 1
   fi
   echo "PASS: client B reused backend pid=$PID_B with zero leftover session state"
   ```

   > **Note on custom GUCs:** PostgreSQL omits unregistered custom placeholder GUCs (such as `app.tenant_id`) from `pg_settings`. Always pass every custom GUC your application or RLS policies use via `EXTRA_GUCS=app.tenant_id,...`.

   *(Optionally, you can also run Proxy's built-in isolation suite against a staging database:)*

   ```bash
   HELIOS_ROW14_PG_ADDR=127.0.0.1:5432 \
     cargo test --locked --release --test row14_live_isolation live_pg_ -- --ignored --nocapture --test-threads=1
   ```

4. **Rollback:** Set `skip_clean_reset = false` and `reset_on_owner_change = false` and restart (or redeploy) HeliosProxy. Unconditional `DISCARD ALL` resumes immediately on every transaction release.

---

## 7. Running One Fast Pool and One Strict Pool

### Option A: Single Proxy with Per-Tenant / Per-Route Overrides (`v4.2.0+`)

Starting in `v4.2.0`, you can keep fail-closed global defaults (`reset_on_owner_change = false`, `skip_clean_reset = false`) and selectively opt in a trusted tenant (`[[multi_tenancy.tenant_settings]]`) or trusted route (`[[pool_mode.overrides]]`) inside **one** HeliosProxy instance. Precedence per knob is: explicit `[[multi_tenancy.tenant_settings]]` > first matching `[[pool_mode.overrides]]` > global `[pool_mode]`.

Sessions with different effective reset policies are pooled in physically disjoint buckets (`\0rp=1..3`), so relaxed connections are **never** handed to strict sessions:

```toml
# single-proxy-mixed.toml — port 6432
listen_address = "0.0.0.0:6432"
admin_address  = "127.0.0.1:9100"

[pool_mode]
mode = "transaction"
max_pool_size = 64
skip_clean_reset = false
reset_on_owner_change = false

# Trusted prepared-statement service accelerated via route override:
[[pool_mode.overrides]]
name = "trusted-api"
database = "app"
user = "api_fast"
reset_on_owner_change = true

# Optional multi-tenant override (explicit tenant rule beats route overrides):
[multi_tenancy]
enabled = true
identify_by = "application_name"

[[multi_tenancy.tenant_settings]]
id = "tenant_strict"
reset_on_owner_change = false
skip_clean_reset = false

[[multi_tenancy.tenant_settings]]
id = "tenant_trusted_batch"
reset_on_owner_change = true

[[nodes]]
host = "pg-primary.internal"
port = 5432
role = "primary"
enabled = true
```

### Option B: Two Proxy Instances (Process-Level Isolation)

When you also want separate OS processes, listener ports, or independent memory/CPU cgroups for multi-tenant traffic vs a trusted service, run **two HeliosProxy instances**:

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
