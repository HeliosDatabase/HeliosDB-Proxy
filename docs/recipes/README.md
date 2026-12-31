# HeliosProxy Task Recipes

Copy-pasteable, validated configurations solving the five hardest operational problems in PostgreSQL and HeliosDB deployments — without modifying application SQL or changing drivers.

| Problem / Prompt | Recipe | Core Feature(s) Used |
|---|---|---|
| *"How do I keep PostgreSQL sessions & open transactions alive across primary failover?"* | [Failover Transaction Replay](failover-transaction-replay.md) | `tr_mode`, `[topology]`, `[switchover]`, `08007`/`40001` |
| *"How do I multiplex `SET ROLE` and Row-Level Security (`app.tenant_id`) in transaction pooling?"* | [RLS Transaction Pooling](rls-transaction-pooling.md) | `[pool_mode] multiplex_session_settings`, `guc_digest`, `skip_clean_reset` |
| *"How do I skip `DISCARD ALL` safely for fast shared transaction-pool connections?"* | [Fast Shared Connections](fast-shared-connections.md) | `[pool_mode] skip_clean_reset`, `reset_on_owner_change`, `GET /api/stats` |
| *"How do I scale reads to standbys with zero stale reads (Read-Your-Writes)?"* | [Causal LSN Read Replicas](causal-read-replicas.md) | `[lag_routing] causal_lsn`, `[health] user`, HMAC `X-Helios-Commit-LSN` |
| *"How do I shard PostgreSQL 14–18 or RDS horizontally without Citus C extensions?"* | [1-Hop Sharding Without Citus](shard-postgres-without-citus.md) | `[sharding]`, `hdb_slot_v1` / `pg_hash`, `SHARD REFERENCE`, `Auto`, standby offload |
| *"How do I give AI agents safe SQL + ephemeral branch sandboxes over Postgres or Nano?"* | [Governed AI Agent MCP & Branches](governed-postgres-mcp.md) | `[mcp]`, `[[agent_contracts]]`, `[branch]`, `McpToolCache` |

Check a configuration with `heliosdb-proxy check --strict -c proxy.toml` before you deploy it. The recipes need the cargo features they use: the prebuilt binaries and images have all of them. Also see runnable Docker/TypeScript starters under [examples/builders/](../../examples/builders/README.md).
