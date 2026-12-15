# Governed AI Agent MCP + Isolated Branch Sandboxes Starter

> Expose a **contract-enforced 13-tool MCP server** (`query`, `list_tables`, `explain`, `explain_route`, `branch_{create,list,switch,drop}`, `memory_{put,get,list,search,delete}`) over PostgreSQL or HeliosDB-Nano — enforcing SQL verb/table/limit contracts (`[[agent_contracts]]`), isolated sandbox databases/branches (`[branch]`), persistent per-principal memory, and `~395 ns` cached tool hits.

## Quick Start

```bash
cd examples/builders/ai-agent-mcp-sandbox
docker compose up -d

# List all 13 MCP tools
curl -s http://127.0.0.1:9092/ \
  -H "Authorization: Bearer dev-agent-token" \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}' | jq .

# Dry-run a query route without touching PostgreSQL
curl -s http://127.0.0.1:9092/ \
  -H "Authorization: Bearer dev-agent-token" \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"explain_route","arguments":{"sql":"SELECT id FROM orders LIMIT 10"}}}' | jq .
```

Use [`mcp-client.json`](mcp-client.json) as your HTTP MCP configuration reference for Claude Code, Cursor, or custom agent runtimes.
