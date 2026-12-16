# Zero-Friction Starter Templates (`v3.3.2`)

Copy-paste, ready-to-run `docker-compose.yml` + validated `proxy.toml` starter topologies for core HeliosProxy workloads. All `proxy.toml` files in this directory pass `heliosdb-proxy check --strict` offline with zero warnings.

*(Looking for Next.js JWT RLS, Serverless TypeScript HTTP `/sql`, or Vercel/Cursor AI app examples? See [`examples/builders/`](../builders/README.md).)*

---

## Starters in This Directory

| Starter | Topology & Capabilities Demonstrated | Ports | Link |
|---|---|---|---|
| **R/W Split + HA Failover** | PG 18 primary + streaming standby, `postgres` topology tracking, `0-RTT` `guc_digest` transaction pooling, causal WAL LSN reads, verified Transaction Replay (`tr_mode`), switchover hold gate | `:6432` PG wire, `:9090` Admin | [`rw-split-ha-failover/`](rw-split-ha-failover/README.md) |
| **1-Hop 16K-Slot Sharding** | Coordinator-free `16,384`-slot `hdb_slot_v1` sharding across 2 vanilla PG 18 backends, `SHARD REFERENCE` table broadcast, `EXPLAIN SHARD`, `-M prepared` fan-out, `KeyFamily::Auto` | `:6432` PG wire, `:9090` Admin | [`sharded-16k-cluster/`](sharded-16k-cluster/README.md) |
| **WASM Plugin Starter** | Sandboxed Wasmtime plugin configuration (`memory_limit_mb`, `timeout_ms`, fuel metering, hot reload), Ed25519 trust-root workflow via `helios-plugin` CLI | `:6432` PG wire, `:9090` Admin | [`wasm-plugin-starter/`](wasm-plugin-starter/README.md) |
| **AI Agent Governance** | Contract-governed 13-tool MCP gateway (`[[agent_contracts]]`), isolated PostgreSQL/Nano `[branch]` sandboxes, `[mcp]` persistent memory, `[multi_tenancy]`, SQL-cost `[rate_limit]` | `:6432` PG wire, `:9090` Admin, `:9092` MCP | [`ai-agent-governance/`](ai-agent-governance/README.md) |

## Quick Validation Before Running

```bash
# Validate any starter offline with strict checking (exit 0 = clean):
heliosdb-proxy check --strict -c examples/starters/rw-split-ha-failover/proxy.toml
heliosdb-proxy check --strict -c examples/starters/sharded-16k-cluster/proxy.toml
heliosdb-proxy check --strict -c examples/starters/wasm-plugin-starter/proxy.toml
heliosdb-proxy check --strict -c examples/starters/ai-agent-governance/proxy.toml
```
