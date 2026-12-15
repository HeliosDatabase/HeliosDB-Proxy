# Recipe: Turn Any PostgreSQL or HeliosDB Instance Into a Governed AI Agent MCP Server

> **Use case:** Standard PostgreSQL MCP servers hand LLMs raw database credentials with no SQL contract firewall, no query-result cache, no tenant quotas, and no safe database branching. HeliosProxy's built-in `[mcp]` gateway puts deterministic contracts, SQLi protection, `~395 ns` cached tool hits, persistent agent memory, and isolated branch sandboxes in front of vanilla PostgreSQL or HeliosDB-Nano.

---

## Built-In 13-Tool MCP Surface (`POST /` JSON-RPC 2.0 on `:9092`)

- **Core (enabled when `[mcp] enabled = true`):** `query`, `list_tables`, `explain`, `explain_route`
- **Branch Sandboxes (`[mcp] branch_tools_enabled = true` + `[branch] enabled = true`):** `branch_create`, `branch_list`, `branch_switch`, `branch_drop`
  - **PostgreSQL backends (`route_mode = "database"`):** Executes `CREATE DATABASE "<name>" TEMPLATE "<base>"`.
  - **HeliosDB-Nano backends (`route_mode = "nano"`, or auto-detected via `v3.3.2` handshake):** Executes unquoted `CREATE DATABASE BRANCH <name> FROM <parent>` (`base_branch = "main"` default), `SHOW BRANCHES` filtered to `Active`, and `DROP DATABASE BRANCH IF EXISTS <name>`, giving agents `~0.45 ms` Copy-on-Write branches.
- **Persistent Agent Memory (`[mcp] memory_enabled = true`):** `memory_put`, `memory_get`, `memory_list`, `memory_search`, `memory_delete` (scoped per `(principal, tenant)` with TTLs).

---

## Validated `proxy.toml` (With Contracts, Memory Role & Branch Sandboxes)

```toml
listen_address = "127.0.0.1:6432"

[mcp]
enabled = true
listen_address = "127.0.0.1:9092"
backend_host = "127.0.0.1"
backend_port = 5432
backend_user = "postgres"
read_only = true
contract = "sandbox-agent"
tool_cache_enabled = true
branch_tools_enabled = true
memory_enabled = true
memory_auto_create = true
memory_backend_user = "helios_memory"
memory_backend_password = "${MCP_MEMORY_PASSWORD:-memory-dev-pw}"

[[mcp.principals]]
id = "coding-agent"
token = "${MCP_AGENT_TOKEN:-dev-agent-token}"

[[agent_contracts]]
id = "sandbox-agent"
read_only = true
allowed_verbs = ["SELECT"]
allowed_tables = ["orders", "customers", "products"]
require_limit = true
max_rows = 500
allow_branch_tools = true

[branch]
enabled = true
backend_host = "127.0.0.1"
backend_port = 5432
admin_user = "postgres"
base_database = "postgres"
base_branch = "main"
route_enabled = true
route_mode = "database" # set "nano" for HeliosDB-Nano <base>@<branch>

[[nodes]]
host = "127.0.0.1"
port = 5432
role = "primary"
```

---

## Test With `curl`

```bash
# List available MCP tools
curl -s http://127.0.0.1:9092/ \
  -H "Authorization: Bearer ${MCP_AGENT_TOKEN:-dev-agent-token}" \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}' | jq .

# Dry-run routing via explain_route without hitting backends
curl -s http://127.0.0.1:9092/ \
  -H "Authorization: Bearer ${MCP_AGENT_TOKEN:-dev-agent-token}" \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"explain_route","arguments":{"sql":"SELECT id FROM orders LIMIT 10"}}}' | jq .
```

- Runnable Docker starter: [examples/builders/ai-agent-mcp-sandbox/](../../examples/builders/ai-agent-mcp-sandbox/README.md)
- Complete `[mcp]`, `[[agent_contracts]]`, and `[branch]` reference: [docs/configuration.md](../configuration.md)
