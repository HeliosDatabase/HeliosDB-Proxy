# Drivers & ORMs Onboarding Guide

HeliosProxy speaks the PostgreSQL wire protocol (`v3.0` and PostgreSQL 18 `v3.2`) and tracks named extended-protocol prepared statements per client session in `transaction` and `statement` pooling modes. Real applications using standard PostgreSQL drivers and ORMs work with zero code rewrites.

## Verified Matrix (`v4.2.0`)

Every target below is verified end-to-end inside disposable containers against live PostgreSQL `18.4` and HeliosProxy (`PoolingMode::Transaction`, fail-closed global defaults, opt-in `[[pool_mode.overrides]]` `reset_on_owner_change = true`, and `[commit_outcome] enabled = true`):

| Target | Runtime / Package | Prepared Statements in Tx Pool | Sharded `strict_v2` Matrix | Harness |
|---|---|---|---|---|
| **psycopg 3** | Python (`psycopg[binary]`) | Supported (`prepare=True`, default) | Verified (`sharding-real-drivers.sh`) | `scripts/regress/drivers-orm-matrix.sh` |
| **asyncpg** | Python (`asyncpg`) | Supported (`statement_cache_size > 0` works without disabling cache) | Verified (`sharding-real-drivers.sh`) | `scripts/regress/drivers-orm-matrix.sh` |
| **pgx/v5** | Go (`github.com/jackc/pgx/v5/pgxpool`) | Supported (`QueryExecModeCacheStatement` and `QueryExecModeSimpleProtocol`) | Verified (`sharding-real-drivers.sh`) | `scripts/regress/drivers-orm-matrix.sh` |
| **pgjdbc** | Java (`org.postgresql:postgresql:42.7.5`) | Supported (`prepareThreshold=1` and default `5`, `CopyManager`) | Verified (`sharding-real-drivers.sh`) | `scripts/regress/drivers-orm-matrix.sh` |
| **Prisma** | Node.js (`@prisma/client` `5.x`) | Supported with default prepared statements **and** `?pgbouncer=true` | — | `scripts/regress/drivers-orm-matrix.sh` |
| **Drizzle ORM** | Node.js (`drizzle-orm` + `pg` and `postgres.js`) | Supported with `postgres.js` `prepare: true` **and** `node-postgres` | — | `scripts/regress/drivers-orm-matrix.sh` |

See also [docs/compatibility.md](compatibility.md) for backend engine coverage (`PostgreSQL 14–18`, `HeliosDB-Nano 5.6.1+`, `CockroachDB`, `YugabyteDB`, `Citus`).

---

## Quick-Start Recipes

### 1. Transaction Pooling with Safe Defaults + Opt-In Per-Route / Per-Tenant Acceleration (`4.2.0+`)

Keep `[pool_mode] reset_on_owner_change = false` and `skip_clean_reset = false` globally so multi-tenant and ad-hoc connections always receive an unconditional `DISCARD ALL`. Accelerate a single trusted application login or tenant inside the **same** HeliosProxy instance using `[[pool_mode.overrides]]` or `[[multi_tenancy.tenant_settings]]`:

```toml
[pool_mode]
mode = "transaction"
max_pool_size = 64
reset_on_owner_change = false
skip_clean_reset = false

# Trusted prepared-statement service gets its own isolated pool bucket (\0rp=1).
[[pool_mode.overrides]]
name = "trusted-api"
database = "app"
user = "api_service"
reset_on_owner_change = true

# Optional: eliminate ambiguous SQLSTATE 08007 on COMMIT-in-flight failovers.
[commit_outcome]
enabled = true
```

Sessions with different effective reset policies are pooled in physically disjoint buckets, so relaxed pools never share a backend socket with strict sessions. See [docs/recipes/fast-shared-connections.md](recipes/fast-shared-connections.md) for the full risk table, application leak check, and PostgreSQL `18.4` / HeliosDB-Nano `5.6.1` benchmarks.

### 2. Driver-Specific Tips

- **psycopg 3 (Python):** Use standard `psycopg.connect(...)` or `psycopg_pool.ConnectionPool` with `prepare=True`. Explicit `with conn.transaction():` blocks pin a backend connection until `COMMIT` / `ROLLBACK`.
- **asyncpg (Python):** Unlike PgBouncer, you do **not** need `statement_cache_size=0` in `transaction` mode — HeliosProxy tracks and transparently re-prepares named statements across backend checkouts.
- **pgx/v5 (Go):** Default `pgx.QueryExecModeCacheStatement` works out of the box on `pgxpool`; `pgx.QueryExecModeSimpleProtocol` is also supported.
- **pgjdbc (Java):** Server-side prepared statements (`prepareThreshold=1` or default `5`) work in `transaction` mode without `preferQueryMode=simple`.
- **Prisma (Node.js / TypeScript):** Both standard `DATABASE_URL="postgresql://user:pass@proxy:6432/db"` and `?pgbouncer=true` work cleanly, including interactive `prisma.$transaction(...)` blocks.
- **Drizzle ORM (Node.js / TypeScript):** Works over both `drizzle-orm/node-postgres` (`pg.Pool`) and `drizzle-orm/postgres-js` (`postgres(..., { prepare: true })`).

### 3. Sharded Deployments (`strict_v2` & `migrate-hash`)

When connecting drivers to a sharded cluster (`[sharding] hash_mode = "strict_v2"`, default since `4.0.0`):

1. Always include the shard key column in single-shard `INSERT`, `UPDATE`, `DELETE`, and point `SELECT` predicates.
2. Text keys that look like integers (e.g. `'42'`) hash identically whether sent as SQL literals, text parameters, or binary parameters because `4.0.0+` resolves `family = "auto"` from the real column type at startup.
3. When upgrading from `3.x` `legacy_v1`, inspect affected keys with `heliosdb-proxy shard migrate-hash` before cutting over (see [docs/upgrading-to-4.0.md](upgrading-to-4.0.md) and [docs/sharding.md](sharding.md)).

---

## Reproducing Locally

Run the full 6-driver & ORM matrix against a compiled `heliosdb-proxy` binary (uses only Docker and `python3`; zero host language installs):

```bash
bash scripts/regress/drivers-orm-matrix.sh ./target/release/heliosdb-proxy
```

Run a subset (for example, Prisma + Drizzle only):

```bash
TARGETS=prisma,drizzle bash scripts/regress/drivers-orm-matrix.sh ./target/release/heliosdb-proxy
```

Run the 2-shard `strict_v2` real-driver matrix (`psycopg 3`, `asyncpg`, `pgx/v5`, `pgjdbc`, `@neondatabase/serverless`):

```bash
bash scripts/regress/sharding-real-drivers.sh ./target/release/heliosdb-proxy
```

Both suites also execute automatically in `.github/workflows/live-sharding-ha.yml` (weekly schedule, release publish, and `workflow_dispatch`).
