# Recipe: Multiplex `SET ROLE` & PostgreSQL RLS (`app.tenant_id`) in Transaction Pooling

> **Use case:** Multi-tenant SaaS apps using PostgreSQL Row-Level Security (`CREATE POLICY ... USING (tenant_id = current_setting('app.tenant_id'))`) or `SET ROLE` normally break under PgBouncer transaction pooling, or need session pinning. HeliosProxy tracks the settings of each session and gives every transaction a connection that has them, matched by a SHA-256 `guc_digest`.

---

## How RLS GUC Multiplexing Works

When `[pool_mode] multiplex_session_settings = true` is set:

1. HeliosProxy tracks committed session `SET`, `RESET`, `SET ROLE`, and `SET SESSION AUTHORIZATION` state (including two-part custom RLS GUCs such as `app.tenant_id`) into a domain-separated 256-bit SHA-256 `guc_digest`.
2. On transaction checkout, `BackendIdlePool` looks first for an idle backend socket already carrying that exact `guc_digest`, which needs no `SET` and no reset.
3. On a miss, HeliosProxy sends `RESET ALL` (if the connection has other settings) and the tracked `SET`s, one round trip each, so backend connections are safely shared across thousands of tenants without cross-tenant GUC bleed.
4. A connection that served only simple-protocol statements keeps its settings when it returns to the pool. After a prepared statement (extended protocol, the default of most drivers) it is reset with `DISCARD ALL`, and the settings are sent again at the next checkout.
5. `prepared_statement_mode = "track"` keeps prepared statements working in transaction mode. `skip_clean_reset = true` skips `DISCARD ALL` for connections whose statements provably changed no session state; it does not apply after prepared statements either.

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

With pass-through authentication (the default) the proxy does not hold the users' passwords. If a session needs a connection, none of its user and database is idle and the backend asks for a password, the request waits for one that another session releases, for one `[health] check_interval_secs` at most (5 seconds by default), and then the session is ended with `08006`. Use `[auth] mode = "scram"` with an `auth_file` that holds the passwords in plain text, or let the backend trust the proxy's address. With pass-through authentication `min_idle` does not open connections ahead of use for such a backend either.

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
