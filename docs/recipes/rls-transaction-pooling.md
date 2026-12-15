# Recipe: Multiplex `SET ROLE` & PostgreSQL RLS (`app.tenant_id`) at Zero Extra RTTs

> **Use case:** Multi-tenant SaaS apps using PostgreSQL Row-Level Security (`CREATE POLICY ... USING (tenant_id = current_setting('app.tenant_id'))`) or `SET ROLE` normally break under PgBouncer transaction pooling — or pay expensive connection pinning / `DISCARD ALL` round-trips. HeliosProxy solves this with SHA-256 `guc_digest` backend matching.

---

## How `0-RTT` RLS GUC Multiplexing Works

When `[pool_mode] multiplex_session_settings = true` is set:

1. HeliosProxy tracks committed session `SET`, `RESET`, `SET ROLE`, and `SET SESSION AUTHORIZATION` state (including two-part custom RLS GUCs such as `app.tenant_id`) into a domain-separated 256-bit SHA-256 `guc_digest`.
2. On transaction checkout, `BackendIdlePool` looks first for an idle backend socket already carrying that exact `guc_digest` (**`0` extra `SET` or `DISCARD ALL` round-trips on hit**).
3. On a miss, HeliosProxy emits only the minimal diff (or `RESET ALL` + `SET`) so backend connections are safely shared across thousands of tenants without cross-tenant GUC bleed.
4. Combined with `prepared_statement_mode = "track"` and `skip_clean_reset = true` (skipping `DISCARD ALL` when lexical statement facts prove zero session state changed), Prisma, Drizzle, `pgx`, `psycopg`, and `node-postgres` run in full transaction mode with zero pooling incompatibilities.

---

## Validated `proxy.toml`

```toml
listen_address = "0.0.0.0:6432"
admin_address = "127.0.0.1:9090"

[pool_mode]
mode = "transaction"
max_pool_size = 64
min_idle = 8
prepared_statement_mode = "track"
multiplex_session_settings = true
skip_clean_reset = true

[health]
user = "postgres"

[[nodes]]
host = "127.0.0.1"
port = 5432
role = "primary"
```

---

## Test Two Tenants Over 1 Shared Backend Connection

```sql
-- Tenant A checkout:
SET ROLE tenant_reader;
SET app.tenant_id = 'acme';
SELECT current_setting('app.tenant_id'), COUNT(*) FROM invoices;

-- Tenant B checkout (reuses pooled socket safely, restores digest automatically on re-use):
SET ROLE tenant_reader;
SET app.tenant_id = 'globex';
SELECT current_setting('app.tenant_id'), COUNT(*) FROM invoices;
```

- Pair with `[auth]` (`mode = "jwt"`, `tenant_binding = "from_claim"`) for Clerk / Auth0 / Supabase Auth JWT enforcement: see [examples/builders/nextjs-jwt-rls-pooling/](../../examples/builders/nextjs-jwt-rls-pooling/README.md).
- For 3-axis `[multi_tenancy]` quotas (`row` / `schema` / `database`), see [docs/configuration.md](../configuration.md).
