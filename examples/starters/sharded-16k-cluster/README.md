# Starter: Coordinator-Free 1-Hop `16,384`-Slot Sharded Cluster

Launches two vanilla PostgreSQL 18 shard nodes (`shard-0` slots `0..8191`, `shard-1` slots `8192..16383`) behind **HeliosProxy `v3.3.2`** with zero C extensions required on PostgreSQL backends:
- Deterministic `hdb_slot_v1` `16,384`-slot hashing
- Automatic `KeyFamily::Auto` key literal resolution on `orders.tenant_id`
- Reference table fan-out on `currencies`
- Strict refusal of keyless writes (`keyless_write = "refuse"`)

> For cross-shard explicit multi-shard transactions on PostgreSQL, set `two_phase_commit = true`, `two_phase_commit_mode = "auto"`, and `two_phase_journal_dir = "/var/lib/helios/2pc"`, and start every shard with `max_prepared_transactions` above 0. On HeliosDB-Nano backends, `two_phase_commit_mode = "auto"` automatically negotiates `auto_1pc_nano`.

## Run

```bash
cd examples/starters/sharded-16k-cluster
docker compose up -d
```

## Verify Routing & Queries

```bash
# Offline strict config validation
heliosdb-proxy check --strict -c proxy.toml

# Inspect routing decisions without mutating data
PGPASSWORD=postgres psql -h 127.0.0.1 -p 6432 -U postgres -c "EXPLAIN SHARD INSERT INTO orders (order_id, tenant_id, currency, amount_cents) VALUES (1, 'acme', 'USD', 4200);"
PGPASSWORD=postgres psql -h 127.0.0.1 -p 6432 -U postgres -c "EXPLAIN SHARD SELECT count(*) FROM orders;"

# Insert into single shards (one statement per -c: the first statement of a query decides the shard) and read from both
PGPASSWORD=postgres psql -h 127.0.0.1 -p 6432 -U postgres -c "INSERT INTO orders VALUES (1, 'acme', 'USD', 4200);" -c "INSERT INTO orders VALUES (2, 'globex', 'EUR', 8500);"
PGPASSWORD=postgres psql -h 127.0.0.1 -p 6432 -U postgres -c "SELECT tenant_id, amount_cents FROM orders ORDER BY order_id;"

# Inspect sharding status via Admin API or CLI
curl -s -H "Authorization: Bearer dev-admin-token" http://127.0.0.1:9090/api/sharding/status | jq .
```

## Cleanup

```bash
docker compose down -v
```
