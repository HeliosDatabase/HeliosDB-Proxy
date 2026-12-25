# Recipe: Scale PostgreSQL Reads with Mathematical Zero Stale Reads (`causal_lsn`)

> **Use case:** Timer-based read-your-writes proxies wait too long when standbys are already caught up — and silently return stale rows when replication lag spikes past the timer. HeliosProxy's `[lag_routing] causal_lsn = true` tracks exact WAL positions (`pg_current_wal_lsn()` / `pg_last_wal_replay_lsn()`).

---

## How Exact WAL LSN Causal Routing Works

1. `[health] user` enables credentialed health probes so HeliosProxy continuously samples `primary_lsn` on primaries and `replay_lsn` on standbys (`pg_current_wal_lsn()`, `pg_last_wal_replay_lsn()`, or RDS/Aurora replay fallback).
2. Whenever a session commits a write at WAL position e.g. `0/16B3748`, HeliosProxy records that floor:
   - **Same PG-wire session:** Offloads the very next `SELECT` in `0 ms` to any standby whose `replay_lsn >= 0/16B3748`, or stays on primary until standbys catch up.
   - **Cross-service / serverless HTTP `/sql` / GraphQL / multi-proxy `[fleet]`:** Responses emit HMAC-SHA256-signed `X-Helios-Commit-LSN`; callers pass it back via `X-Helios-Min-LSN`, `SET helios.min_lsn = '0/...'`, or `/*helios:min_lsn=0/...*/`.
   - **`v3.3.2` Sharded Replica-Less Support:** Primary LSN sampling still runs on replica-less sharded primaries so HTTP `/sql` and GraphQL gateways consistently emit `X-Helios-Commit-LSN`.

---

## Validated `proxy.toml`

*(Requires the `lag-routing` cargo feature, which is part of `all-features`.)*

```toml
listen_address = "0.0.0.0:6432"
admin_address = "127.0.0.1:9090"

[pool_mode]
mode = "transaction"
prepared_statement_mode = "track"

[load_balancer]
read_strategy = "least_connections"
read_write_split = true
standby_reads = "async"

[lag_routing]
enabled = true
causal_lsn = true
ryw_window_ms = 500
max_lag_bytes = 10485760 # 10 MiB max replica lag
require_known_lag = false
causal_token_secret = "${HELIOS_CAUSAL_SECRET:-dev-causal-secret}"

[health]
check_interval_secs = 2
user = "postgres" # REQUIRED to sample primary_lsn / replay_lsn and emit X-Helios-Commit-LSN

[http_gateway]
enabled = true
listen_address = "127.0.0.1:9093"
backend_host = "127.0.0.1"
backend_port = 6432
backend_user = "postgres"
auth_token = "${HTTP_GW_TOKEN:-dev-token}"

[[nodes]]
host = "127.0.0.1"
port = 5432
role = "primary"

[[nodes]]
host = "127.0.0.1"
port = 5433
role = "standby"
```

A read runs on a standby only if the proxy can show that it has no side effects. Every word in front of a `(` counts as a function call: built-in functions such as `count`, and forms such as `IN (...)`, `CAST(...)` or `WHERE (...)`. A read with such a call stays on the primary until the top-level key `tr_read_functions` lists the word. See [Read offload](../configuration.md#read-offload).

---

## Inspect Routing Decisions Without Executing Queries

```sql
EXPLAIN (HELIOS, FORMAT JSON)
/*helios:min_lsn=0/16B3748*/ SELECT id, status FROM orders WHERE id = 42;
```

- Check live standby LSNs and lag in `heliosdb-proxy top --admin http://127.0.0.1:9090` or `GET /topology`.
- Full HTTP `/sql` causal TypeScript example: [examples/builders/serverless-http-sql/](../../examples/builders/serverless-http-sql/README.md).
