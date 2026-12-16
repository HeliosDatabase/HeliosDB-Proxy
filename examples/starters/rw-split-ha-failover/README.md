# Starter: Read/Write Split + Causal LSN + HA Failover Replay

One command launches a streaming PostgreSQL 18 primary/standby pair fronted by **HeliosProxy `v3.3.2`** with:
- Transaction pooling (`prepared_statement_mode = "track"`) + `0-RTT` RLS/GUC multiplexing (`multiplex_session_settings = true`)
- Automatic primary/standby tracking (`[topology] provider = "postgres"`)
- Exact WAL LSN causal read-your-writes (`[lag_routing] causal_lsn = true` + `[health] user = "postgres"`)
- Failover-safe Transaction Replay (`tr_mode = "transaction"`) and request-boundary switchover hold gate (`[switchover]`)

## Run

```bash
cd examples/starters/rw-split-ha-failover
docker compose up -d
```

## Verify

```bash
# Offline strict config validation
heliosdb-proxy check --strict -c proxy.toml

# Write on primary, read with causal standby freshness via single :6432 endpoint
PGPASSWORD=postgres psql -h 127.0.0.1 -p 6432 -U postgres -c "CREATE TABLE IF NOT EXISTS demo (id int primary key, note text); INSERT INTO demo VALUES (1, 'ok') ON CONFLICT (id) DO UPDATE SET note = EXCLUDED.note;"
PGPASSWORD=postgres psql -h 127.0.0.1 -p 6432 -U postgres -c "EXPLAIN (HELIOS) SELECT * FROM demo WHERE id = 1;"

# Inspect topology, standby lag, and live pooling stats
curl -s -H "Authorization: Bearer dev-admin-token" http://127.0.0.1:9090/topology | jq .
curl -s -H "Authorization: Bearer dev-admin-token" http://127.0.0.1:9090/api/stats | jq .
```

## Cleanup

```bash
docker compose down -v
```
