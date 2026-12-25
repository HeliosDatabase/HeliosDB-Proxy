# HeliosProxy vs. Yandex Odyssey (`v3.5.0`)

> **Verdict:** **Odyssey** (`C`, `BSD-3-Clause`) is an advanced multi-threaded PostgreSQL connection pooler focused on raw multi-core pooling, SCRAM/TLS auth, and online config reload. **HeliosProxy** (`Rust`, `Apache-2.0`) delivers those pooling foundations plus **RLS GUC digest multiplexing**, **failover-safe Transaction Replay (`tr_mode`)**, **exact WAL LSN read/write splitting**, **coordinator-free 1-hop `16,384`-slot sharding**, **catalog-verified L1/L2/L3 caching**, **OIDC/JWT/LDAP/mTLS auth**, **WASM plugins**, and **HTTP `/sql`, GraphQL, and governed MCP gateways**.

---

## Side-by-Side Comparison

| Capability | **HeliosProxy (`3.5.0`)** | **Yandex Odyssey** |
|---|---|---|
| **Language, License & Model** | Async Tokio Rust · `Apache-2.0` | Multi-threaded C (machinarium) · `BSD-3-Clause` |
| **Pooling & Prepared Statements** | Session, Transaction, Statement; tracked prepared statements | Multi-threaded Session & Transaction pooling; prepared statement support |
| **`SET ROLE` / RLS (`app.tenant_id`) Multiplexing** | **SHA-256 `guc_digest` matching** (`multiplex_session_settings = true`) | Session reset / client-route rules |
| **Open Transactions Survive Failover** | **Yes (`tr_mode`, `08007`/`40001` verified + `[switchover]` hold gate)** | **No:** drops active transactions when primary disappears |
| **Read/Write Split & Freshness** | Automatic SQL classification + **exact WAL `causal_lsn`** (`replay_lsn >= min_lsn`) + Patroni/PG/Nano tracking | Separate route rules / multi-host selection without WAL LSN RYW causality tokens |
| **Coordinator-Free 1-Hop Sharding** | **Yes (`16,384` slots, `-M prepared`, `COPY` split, 2PC / `auto_1pc_nano`, standby offload)** | **No** |
| **Catalog-Verified Query Cache** | **Yes (`SHOW ALL` + `pg_depend`/`pg_policy` + WAL CDC + `[edge]` SSE)** | **No** |
| **Zero-Trust Auth & Extensibility** | SCRAM + JWT/OIDC/OAuth/API-key/LDAP/mTLS (`tenant_binding`), Ed25519 WASM plugins | PAM, LDAP, SCRAM, MD5, TLS client cert rules |
| **Serverless / AI Gateways** | Neon-style HTTP `/sql`, `__schema` GraphQL, 13-tool governed MCP + branch sandboxes | **No** |
| **Upgrades & Live Telemetry** | `SIGUSR2` drain with `SO_REUSEPORT` (no refused connections, clients reconnect), `SIGHUP`, `heliosdb-proxy top` TUI, Prometheus, `/api/admin/tune` | Online config reload + Prometheus stats |

---

## When to Choose Each

- **Choose HeliosProxy (`v3.5.0`) when:** You want one PostgreSQL data plane handling pooling, multi-tenant RLS multiplexing (`guc_digest`), Patroni/RDS failovers that keep client sessions (`tr_mode`), lag-safe read offload (`causal_lsn`), horizontal sharding without Citus, catalog-verified caching, or serverless HTTP/GraphQL/MCP gateways.
- **Choose Yandex Odyssey when:** Your team already runs Odyssey on Linux strictly as a pure multi-threaded C connection pooler in front of self-hosted PostgreSQL and prefers C operational minimalism over Rust feature breadth.

## Related Guides

- [Master Comparison Matrix](../comparisons.md) · [Technical FAQ](../FAQ.md)
- [Standalone Deployment](../deployment/standalone.md) · [Configuration Reference](../configuration.md)
