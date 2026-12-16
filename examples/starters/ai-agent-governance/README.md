# Starter: Governed AI Agent SQL, Branch Sandboxes & Tenant Quotas

Demonstrates **HeliosProxy `v3.3.2`** guarding PostgreSQL `18` for autonomous AI coding and SQL agents with zero extra sidecar containers:
- **13-tool contract-governed MCP server** (`[mcp]` on `:9092`): `query`, `list_tables`, `explain`, `explain_route`, `branch_{create,list,switch,drop}`, and `memory_{put,get,list,search,delete}`.
- **Deterministic SQL guardrails (`[[agent_contracts]]`)**: read-only `SELECT` allowlist, allowed table scope (`customers`, `orders`), mandatory `LIMIT`, max `500` rows, and cached tool hits (`tool_cache_enabled = true`).
- **Ephemeral branch sandboxes (`[branch]`)**: isolated per-agent database clones (`route_mode = "database"`) or instant HeliosDB-Nano copy-on-write branches (`route_mode = "nano"`).
- **Per-tenant budgets & SQL cost rate limiting (`[multi_tenancy]` + `[rate_limit]`):** throttles expensive full scans without giving AI agents raw DB admin credentials.

## Run & Exercise

```bash
cd examples/starters/ai-agent-governance
heliosdb-proxy check --strict -c proxy.toml
docker compose up -d

# 1. List available MCP tools
curl -s -X POST http://127.0.0.1:9092/ \
  -H "Authorization: Bearer dev-agent-token" \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}' | jq .

# 2. Allowed read query (passes contract)
curl -s -X POST http://127.0.0.1:9092/ \
  -H "Authorization: Bearer dev-agent-token" \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"query","arguments":{"sql":"SELECT id, name, tier FROM customers LIMIT 10"}}}' | jq .

# 3. Blocked mutation (rejected deterministically by agent_contract)
curl -s -X POST http://127.0.0.1:9092/ \
  -H "Authorization: Bearer dev-agent-token" \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"query","arguments":{"sql":"DELETE FROM customers"}}}' | jq .
```

## Cleanup

```bash
docker compose down -v
```
