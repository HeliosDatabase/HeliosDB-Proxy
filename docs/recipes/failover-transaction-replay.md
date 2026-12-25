# Recipe: Survive PostgreSQL Primary Failover Without Dropping Sessions (`tr_mode`)

> **Use case:** You run PostgreSQL with Patroni, repmgr, Stolon, Amazon RDS/Aurora, or Cloud SQL and want client sessions — including interrupted reads and uncommitted multi-statement transactions — to survive a planned switchover or sudden primary crash (`kill -9`). [Limits](#limits) lists the cases in which the application still gets an error.

---

## How It Works

1. HeliosProxy tracks the promoted leader using `[topology]` (`postgres` polls `pg_is_in_recovery()`, `patroni` polls Patroni's REST API `/cluster` with leader-lock verification, or `heliosdb`).
2. During planned switchovers or leader loss (`auto_hold_on_leader_loss = true`), `[switchover]` briefly pauses new writes up to `max_hold_ms` instead of failing with `read-only` errors.
3. Transaction Replay (`tr_enabled = true`, `tr_mode = "transaction"`) reconnects client sessions to the new primary, restores session `SET` / `ROLE` and prepared statements, replays uncommitted statements, hashes every row returned earlier to verify equivalence (`SQLSTATE 40001` on divergence), and **never retries an ambiguous `COMMIT`** (`SQLSTATE 08007`).

---

## Validated `proxy.toml` (Patroni or `pg_is_in_recovery()`)

*(Requires `--features postgres-topology`, included in official Docker images and GitHub Releases.)*

```toml
listen_address = "0.0.0.0:6432"
admin_address = "127.0.0.1:9090"

tr_enabled = true
tr_mode = "transaction" # "session" (default) | "select" | "transaction" | "none"
write_timeout_secs = 30

[pool_mode]
mode = "transaction"
prepared_statement_mode = "track"
multiplex_session_settings = true

[load_balancer]
read_strategy = "least_connections"
read_write_split = true

[health]
check_interval_secs = 2
user = "postgres"

[topology]
provider = "patroni" # or "postgres" for RDS/Aurora/repmgr
patroni_endpoints = ["http://patroni-1:8008", "http://patroni-2:8008"]
patroni_confirm_leader_lock = true
poll_interval_secs = 2
lease_timeout_secs = 10

[switchover]
max_hold_ms = 5000
max_held_requests = 10000
auto_hold_on_leader_loss = true
release_jitter_ms = 100

[[nodes]]
host = "pg-1"
port = 5432
role = "primary"

[[nodes]]
host = "pg-2"
port = 5432
role = "standby"

# The proxy itself logs in to the new primary. Unless the backends trust its address, it
# needs the passwords (see Limits):
# [auth]
# mode = "scram"
# auth_file = "/etc/heliosproxy/userlist.txt"
```

---

## Limits

- **Unknown outcomes.** An autocommit write or a `COMMIT` that was sent when the connection broke may have been applied. The proxy does not send it again: the client gets `08007` and has to check the outcome. An interrupted read outside a transaction is repeated only if `tr_read_functions` lists every word in front of a `(`, built-in functions such as `count` and forms such as `IN (...)` included; otherwise it gets `08007` as well.
- **Partial results.** When a part of the result has reached the client, the statement is not repeated: the client gets an error or its session is closed.
- **Pass-through authentication.** With `[auth] mode = "passthrough"` (the default) the proxy does not hold the users' passwords. If the new primary asks for one, the session ends with `08006`. Use `[auth] mode = "scram"` with an `auth_file` that holds the passwords in plain text, or let the backends trust the proxy's address.
- **State that only the old primary had.** A session that holds temporary tables, `WITH HOLD` cursors, SQL `PREPARE` statements, `LISTEN` registrations or session-level advisory locks is ended with `08006`. `[tr] restore_temp_tables` and `[tr] restore_cursors`, both off by default, recreate [some temporary tables and cursors](../configuration.md#temporary-tables-and-cursors-after-a-failover-tr). A cursor is restored by running its query again, so the query needs a stable result order.
- **Isolation levels.** A transaction at `REPEATABLE READ` or `SERIALIZABLE` is not replayed.
- **Promotion.** The proxy follows the new leader. Patroni or another HA manager promotes it and fences the old one.

---

## Verify Offline & Run Live Drill

```bash
# Validate config before deploying
heliosdb-proxy check --strict -c proxy.toml

# Trigger a controlled write hold during manual maintenance:
curl -s -X POST http://127.0.0.1:9090/api/switchover -H 'Content-Type: application/json' -d '{"action":"hold"}'
# ...promote standby...
curl -s -X POST http://127.0.0.1:9090/api/switchover -H 'Content-Type: application/json' -d '{"action":"release"}'
```

- See the runnable live Docker Patroni `kill -9` demo: [examples/patroni-failover/README.md](../../examples/patroni-failover/README.md)
- Full replay boundary rules (`08007`, `40001`, `08006`): [docs/transaction-replay.md](../transaction-replay.md)
