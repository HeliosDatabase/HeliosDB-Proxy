# HeliosProxy vs. Pgpool-II (`v3.5.0`)

> **Verdict:** **Pgpool-II** (`C`, `BSD-like`) bundles PostgreSQL connection pooling, load balancing, an in-memory query cache, and built-in watchdog/failover shell orchestration using a **pre-forked process-per-connection** worker model. **HeliosProxy** (`Rust`, `Apache-2.0`) delivers **async Tokio multi-core concurrency** (holding `~17 MiB` RSS across a 48-client HA reconnect wave in October 2026), **RLS GUC digest multiplexing**, **verified Transaction Replay (`tr_mode`)**, **catalog `pg_depend`/RLS + WAL CDC cache invalidation**, **1-hop sharding**, and **`SIGUSR2` upgrades without refused connections**, while cleanly delegating leader election and fencing to Patroni or your HA manager.

---

## Side-by-Side Comparison

| Capability | **HeliosProxy (`3.5.0`)** | **Pgpool-II (`4.x`)** |
|---|---|---|
| **Process / Concurrency Model** | Single async Tokio binary (`~16.5–17.7 MiB` RSS measured under 48–50 HA clients, October 2026) | Multi-process pre-fork (`num_init_children` worker processes × backends) |
| **Multiplex `SET ROLE` / RLS GUCs in Txn Mode** | **Yes (SHA-256 `guc_digest`)** | **No:** resets session via `reset_query_list` on close |
| **Open Transactions Survive Primary Failover** | **Yes (`tr_mode`, `08007`/`40001` row-verified)** | **No:** drops connections and aborts in-flight transactions |
| **Failover & Quorum Architecture** | Pairs cleanly with **Patroni** / RDS (`[topology] provider = "patroni" \| "postgres" \| "heliosdb"`); no split-brain acknowledgement in the HA lab (October 2026) | Built-in watchdog + user-written `failover_command` / `follow_primary_command` bash scripts |
| **Read/Write Split & Freshness** | Exact primary/standby WAL LSN (`causal_lsn` + HMAC headers) | Weight-based load balance + replication delay threshold check |
| **Query Cache Safety** | Fail-closed `SHOW ALL` + `pg_depend` / `pg_policy` / `pg_inherits` invalidation + optional `pgoutput` logical CDC | `memqcache` (shared/memcached) with table OID invalidation; lacks fine-grained RLS/view policy dependency graphs |
| **Horizontal Sharding (1-Hop)** | **Yes (`16,384` slots, `-M prepared`, `COPY` split, durable 2PC)** | Deprecated in `3.x` / removed in `4.x` (use native partitioning/Citus) |
| **Modern Auth & Agent Gateways** | OIDC/JWT/OAuth/LDAP/mTLS (`tenant_binding`), WASM plugins, HTTP `/sql`, GraphQL, 13-tool MCP | PG HBA / SCRAM / LDAP via PAM |
| **Upgrades & Live Config** | `SIGUSR2` drain with `SO_REUSEPORT` (no refused connections, clients reconnect), `SIGHUP` (incl. TLS cert rotation), `/api/admin/tune`, `check --strict` | `pgpool reload` (limited keys) or worker respawn |

---

## Key Architectural Differences

1. **Memory Scaling Under Connection Spikes:** Pgpool-II allocates an OS child process per concurrent client (`num_init_children`), magnifying memory and context-switching costs as microservice concurrency scales. HeliosProxy multiplexes thousands of async client tasks over a bounded pool of backend sockets — holding `16.5 → 17.3 MiB` RSS through a 48-client `pgbench` kill-and-reconnect wave in [`docs/ha-lab-results.md`](../ha-lab-results.md) (October 2026).
2. **Cache Correctness Across Views, RLS Policies & Triggers:** Naive table-name invalidation misses underlying view writes (`pg_rewrite`), Row-Level Security policy lookups (`pg_policy`), and database triggers. HeliosProxy resolves `pg_depend` graphs automatically (`[cache] dependency_resolution = "catalog"`) and supports PostgreSQL `pgoutput` logical replication streaming (`invalidation_source = "logical"`) so even direct backend writes and triggers invalidate stale entries.
3. **Clear HA Separation of Concerns:** Pgpool-II mixes pooling with custom `failover_command` shell scripts and watchdog quorum. HeliosProxy keeps consensus fencing in Patroni/RDS/CloudNativePG and focuses on surviving promotions at the wire layer without dropping sessions or risking split-brain writes.

## When to Choose Pgpool-II Instead

- Your operations team already relies on Pgpool-II's built-in watchdog + online-recovery shell scripts (`pcp_recovery_node`) rather than Patroni, CloudNativePG, or managed cloud HA.

## Related Guides

- [HA Chaos Lab Results](../ha-lab-results.md) · [Topology Providers](../topology-providers.md)
- [Master Comparison Matrix](../comparisons.md) · [Technical FAQ](../FAQ.md)
