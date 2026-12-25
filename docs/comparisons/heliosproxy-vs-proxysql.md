# HeliosProxy vs. ProxySQL (`v3.5.0`)

> **Verdict:** This is primarily a **database-protocol choice**: **ProxySQL** is built for **MySQL and MariaDB** (with limited PostgreSQL protocol support added only recently), whereas **HeliosProxy** (`Apache-2.0`, `Rust`) is **PostgreSQL wire-protocol native (`v3.0` and PostgreSQL 18 `v3.2`)**, live-verified across **13 PostgreSQL-wire engines** with Transaction Replay, RLS GUC multiplexing, WAL LSN causal routing, 1-hop `16,384`-slot sharding, and HTTP `/sql` + GraphQL + governed MCP gateways. Choose **ProxySQL** for MySQL/MariaDB fleets; choose **HeliosProxy** for PostgreSQL-wire fleets.

---

## Side-by-Side Comparison

| Dimension | **HeliosProxy (`3.5.0`)** | **ProxySQL** |
|---|---|---|
| **Primary Wire Protocol** | **PostgreSQL (`v3.0` & PG 18 `v3.2`)** | **MySQL / MariaDB** (PG support secondary) |
| **PostgreSQL Extended Query (`-M prepared`), `COPY`, RLS & `DISCARD ALL`** | **Native & complete:** tracked prepared statements, `COPY FROM STDIN` shard splits, SHA-256 `guc_digest` RLS multiplexing | Limited vs. mature PG wire poolers |
| **Tested PG-Wire Matrix** | **13 live engines** (`124/124` checks, recorded for `3.3.2`: PG 14–18, Nano, Lite, CRDB, YB, Citus, PgBouncer, CrateDB, QuestDB) | Focused on MySQL/Galera/InnoDB Cluster |
| **Failover Open-Transaction Recovery** | **Yes (`tr_mode`, `08007`/`40001` verified)** + `[switchover]` hold gate | Hostgroup reader/writer switching & retry limits for MySQL |
| **1-Hop Sharding (`16,384` Slots)** | **Yes:** `hdb_slot_v1`, `pg_hash`, range, list, tenant, `SHARD REFERENCE`, `fsync` 2PC / `auto_1pc_nano` | MySQL sharding rules via query rules (`hostgroup`) |
| **Query Cache** | **Yes:** `SHOW ALL` + `pg_depend`/`pg_policy` + WAL CDC + `[edge]` SSE | MySQL query cache with TTL rules |
| **Modern App / AI Gateways** | `@neondatabase/serverless` HTTP `/sql`, introspected GraphQL, 13-tool governed MCP + branch sandboxes, WASM plugins | SQLite admin interface + MySQL protocol |

---

## Choosing Cleanly by Stack

- **Running PostgreSQL `14–18`, Amazon RDS/Aurora Postgres, Patroni, Citus, CockroachDB, YugabyteDB, or HeliosDB-Nano?**
  Choose **HeliosProxy** — PostgreSQL Extended protocol (`Parse`/`Bind`/`Execute`), binary parameters, Row-Level Security GUCs (`SET ROLE` / `SET app.tenant_id`), `pg_depend` view/policy cache invalidation, and `pg_is_in_recovery()` / WAL LSN tracking are first-class primitives, covered by the `3,761` Rust tests of `3.5.0` and by the matrix of `13` PG-wire targets.
- **Running MySQL, Percona Server, Galera, or MariaDB?**
  Choose **ProxySQL** — HeliosProxy speaks PostgreSQL wire protocol only (`HeliosDB-Nano` speaks both PostgreSQL `:5432` and MySQL `:3306` directly at the database layer).

## Related Guides

- [Supported Backends & Compatibility Matrix](../compatibility.md) · [Configuration Reference](../configuration.md)
- [Master Comparison Matrix](../comparisons.md) · [Technical FAQ](../FAQ.md)
