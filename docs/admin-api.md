# HeliosProxy Admin API Reference

The Admin API provides REST endpoints for monitoring, management, HA/migration control, and SQL routing. It runs on a dedicated TCP listener, separate from the PostgreSQL client port.

**Default address:** `127.0.0.1:9090` (loopback). Configurable via `admin_address` in `proxy.toml` or `--admin` on the command line.

All responses use `Content-Type: application/json` unless otherwise noted. The three exceptions are the embedded web UI (`GET /` and `/ui`, served as `text/html`), Prometheus metrics (`GET /metrics/prometheus`, served as `text/plain; version=0.0.4; charset=utf-8` by default, or `application/json` when `?format=json` is passed), and the edge SSE stream (`GET /api/edge/subscribe`, `text/event-stream`).

Source of truth for everything below is the dispatch `match` in `src/admin.rs`.

---

## Security Model

### Bind default

The admin API is privileged (it can execute SQL, disable nodes, force chaos faults, cut over migrations). It therefore defaults to loopback (`127.0.0.1:9090`). If you set a **non-loopback** `admin_address` (e.g. `0.0.0.0:9090`), the proxy **refuses to start** unless one of the following is also true:

- `admin_token` is set (bearer-token auth is enabled), **or**
- `admin_allow_insecure = true` is set (explicit opt-in to an unauthenticated non-loopback bind).

This guard lives in `ProxyConfig::validate` (`src/config.rs`) and only fires for non-loopback binds; a loopback bind with no token is allowed.

### Bearer-token authentication

When `admin_token` is set, **every route requires** `Authorization: Bearer <token>`, verified with a constant-time compare, **except** the token-exempt health paths (below) and the static web-UI shell (`GET /`, `/ui`) — the shell holds no privileged data and injects the token into its own API calls client-side (see [Web UI](#web-ui)). Requests without a valid token get `401 Unauthorized` with body `{"error":"missing or invalid admin bearer token"}`.

```bash
curl -H "Authorization: Bearer $ADMIN_TOKEN" http://localhost:9090/nodes
```

When `admin_token` is **unset**, no route requires a token (rely on the loopback bind for protection).

### Token-exempt health paths

The auth gate exempts a fixed set of `GET` health paths so orchestrators can probe without the token:

```
/health   /health/live   /health/ready   /healthz   /livez   /readyz
```

The static web-UI shell (`GET /`, `/ui`) is also served without a token (it holds no privileged data); see [Web UI](#web-ui).

All six are routed and token-exempt. The z-suffixed paths are Kubernetes-style aliases of the slash-form health routes and return byte-for-byte the same responses:

| Path | Alias of | Response |
|------|----------|----------|
| `/health` | — | 200 `{"status":"ok"}` |
| `/healthz` | `/health` | 200 `{"status":"ok"}` |
| `/livez` | `/health/live` | 200 `{"alive":true}` |
| `/readyz` | `/health/ready` | 200 if the current primary is healthy and the proxy is not draining, else 503 |

**Recommendation for Kubernetes probes:** point the liveness probe at `/healthz` (or `/livez`) and the readiness probe at `/readyz` — all three are open (no token) and always routed.

### Connection & request caps

The admin listener is hardened against slow-loris and oversized-request abuse with hard caps (constants in `src/admin.rs`):

| Cap | Value | Meaning |
|-----|-------|---------|
| `MAX_ADMIN_CONNS` | 256 | Max concurrent admin connections (semaphore-bounded). |
| `RESERVED_PROBE_CONNS` | 64 | Further connections for the health paths only, so that probes are answered while the 256 are in use. Any other request then gets `503 {"error":"admin connection limit reached"}`. |
| `ADMIN_READ_TIMEOUT` | 15 s | Bounds the request-line/header/body read phase; a stalled reader is dropped. |
| `MAX_ADMIN_HEADERS` | 100 | Max header lines per request. |
| `MAX_ADMIN_HEADER_BYTES` | 64 KiB | Max total header bytes. |
| `MAX_ADMIN_BODY_BYTES` | 8 MiB | Max request body; larger `Content-Length` is rejected. |
| `ADMIN_SSE_WRITE_TIMEOUT` | 30 s | Per-write timeout on the long-lived edge SSE stream (paired with a 15 s heartbeat) so a wedged subscriber can't hold a connection permit forever. |

---

## Feature gating

The default build (`default = ["pool-modes"]`) compiles in only a subset of routes. Feature-gated routes are **always present in the dispatch table**, but return **`503 Service Unavailable`** with an explanatory `error` message when their cargo feature is not compiled in. The prebuilt binaries and images are built with `--features all-features,postgres-topology,oads,observability`. A handful of routes are always routed but return `503` when the corresponding subsystem is not configured at runtime (mirror/migration, branch databases, plugin manager).

---

## Endpoint Summary

Auth column: **token** = requires bearer token when `admin_token` is set; **open** = token-exempt.

| Method | Path | Purpose | Feature gate | Auth |
|--------|------|---------|--------------|------|
| `GET` | `/health` | Liveness (`{"status":"ok"}`) | — | open |
| `GET` | `/healthz` | Liveness — alias of `/health` | — | open |
| `GET` | `/health/live` | Liveness (`{"alive":true}`) | — | open |
| `GET` | `/livez` | Liveness — alias of `/health/live` | — | open |
| `GET` | `/health/ready` | Readiness — 200 if the current primary is healthy, else 503 | — | open |
| `GET` | `/readyz` | Readiness — alias of `/health/ready` | — | open |
| `GET` | `/metrics` | Server metrics (JSON) | — | token |
| `GET` | `/metrics/prometheus` | Prometheus text exposition (`text/plain; version=0.0.4`, or `{"text":…}` with `?format=json`) | — | token |
| `GET` | `/api/stats` | One versioned stats document for pollers (`schema_version` 1): `nodes`, `pools`, `sessions`, `traffic`, `cache`, `tenants`, `rate_limit`, `transaction_replay`, `gateways`, `switchover`, `batch`, `circuit_breaker`, `analytics`, `auth`, `schema_routing`; every section always present (`{"enabled":false,"reason":…}` when off). See [GET /api/stats](#get-apistats--schema_version-1) | — | token |
| `GET` | `/version` | Proxy version | — | token |
| `GET` | `/capabilities` | Per-subsystem compiled/enabled/wired manifest + `strict_config` flag (D-05); also at `/api/capabilities` | — | token |
| `GET` | `/config` | Current configuration snapshot | — | token |
| `GET` | `/runtime`, `/api/runtime` | How the threads that serve client connections are set up: mode, workers, pinned CPUs, connections of each worker. See [GET /runtime](#get-runtime) | — | token |
| `GET` | `/topology` | Primary + healthy/unhealthy node sets in one call | — | token |
| `GET` | `/nodes` | All backend nodes with health and WAL LSNs | — | token |
| `GET` | `/nodes/{addr}` | Single node health (404 if unknown) | — | token |
| `POST` | `/nodes/{addr}/enable` | Re-enable a node into routing | — | token |
| `POST` | `/nodes/{addr}/disable` | Remove a node from routing | — | token |
| `GET` | `/sessions` | Active client session count | — | token |
| `GET` | `/pools` | Per-node connection pool stats | — | token |
| `POST` | `/api/sql` | Execute SQL with transparent write routing | — | token |
| `POST` | `/api/route/explain` | Non-executing route, hint, cache & policy explanation (`{"sql":…}`) | — | token |
| `GET` | `/plugins` | Loaded WASM plugins (503 if manager not attached) | `wasm-plugins` | token |
| `GET` | `/plugins/files` | Every file of the plugin directory and its state | `wasm-plugins` | token |
| `POST` | `/plugins/reload` | Rescan the plugin directory now; report the changes | `wasm-plugins` | token |
| `GET` | `/admin/kv/{plugin}/{key}` | Read a plugin KV value (`{"plugin","key","value"}`; 404 if absent) | `wasm-plugins` | token |
| `GET` | `/admin/kv/{plugin}/` | List a plugin's KV keys (trailing slash) | `wasm-plugins` | token |
| `PUT` | `/admin/kv/{plugin}/{key}` | Set a plugin KV value (UTF-8 body; 413 on cap breach) | `wasm-plugins` | token |
| `DELETE` | `/admin/kv/{plugin}/{key}` | Delete a plugin KV value (idempotent 200) | `wasm-plugins` | token |
| `GET` | `/anomalies` | Anomaly-detector recent events (`?limit=N`) | `anomaly-detection` | token |
| `GET` | `/analytics`, `/api/analytics` | Top queries (`?order_by=calls\|total_time\|avg_time\|errors\|p99\|rows&limit=N`) + slow-query count | `query-analytics` | token |
| `GET` | `/analytics/slow`, `/api/analytics/slow` | Recent slow-query ring buffer (`?limit=N`, normalized unless `expose_query_text = true`) | `query-analytics` | token |
| `GET` | `/analytics/patterns`, `/api/analytics/patterns` | N+1 and burst pattern alerts (`?kind=n_plus_one\|burst&limit=N`) | `query-analytics` | token |
| `GET` | `/analytics/intents`, `/api/analytics/intents` | Query verb and intent breakdown | `query-analytics` | token |
| `GET` | `/api/rate_limit` | Rate-limiter summary and decision totals, or one bucket (`?key=user:alice`) | `rate-limiting` | token |
| `GET` | `/api/schema_routing`, `/api/schema_routing/tables` | Discovered/configured table workloads and routing rules (also `/api/schema-routing*`) | `schema-routing` | token |
| `POST` | `/api/schema_routing/analyze` | Classify a SQL query's schema/vector routing decision (`{"sql":…}`) | `schema-routing` | token |
| `POST` | `/api/schema_routing/refresh` | Trigger an immediate catalog metadata refresh | `schema-routing` | token |
| `GET` | `/api/cache/heatmap` | Per-table query-cache heatmap + recommendations (`{"enabled":false}` while off) | `query-cache` | token |
| `POST` | `/api/cache/warm` | Run `[cache] warm_queries`, or the statements in `{"queries":[…]}`, now and store their results | `query-cache` | token |
| `POST` | `/api/cache/invalidate`, `/api/cache/flush` | Drop the cached results of `{"tables":[…]}`, or all of them; passed on to the `[fleet] peers` | `query-cache` or `edge-proxy` | token |
| `GET` | `/api/mcp/cache` | MCP tool-result cache counters, totals and per-owner (principal, tenant) usage (`{"enabled":false}` while off) | `query-cache` | token |
| `POST` | `/api/mcp/cache/clear` | Clear the MCP tool-result cache: `{}` all, or the owners `{"principal","tenant"}` select (503 while off) | `query-cache` | token |
| `GET` | `/api/chaos` | Read current chaos overrides | — | token |
| `POST` | `/api/chaos` | Inject/clear a fault (`force_unhealthy`/`restore`/`reset`) | — | token |
| `GET` | `/api/switchover` | Switchover hold-gate state, held waiters, and counters | — | token |
| `POST` | `/api/switchover` | Begin or release a switchover hold (`{"action":"hold"\|"release","scope"?:…}`) | — | token |
| `GET` | `/api/promotion`, `/api/promotion/candidates`, `/api/promotion/history` | Automatic standby promotion (`[auto_promote]`): state, ranked standbys, past attempts | — | token |
| `POST` | `/api/replay` | Replay a journal window against a target backend (503 when `tr_enabled = false`) | *(default build)* | token |
| `POST` | `/api/shadow` | Dual-execute a query and diff the results | *(default build)* | token |
| `GET` | `/api/circuit` | Per-node circuit-breaker state, adaptive stats, and recent transitions | `circuit-breaker` | token |
| `POST` | `/api/circuit` | Force a node's circuit (`{"node":…,"action":"open"\|"close"\|"reset"}`) | `circuit-breaker` | token |
| `GET` | `/api/edge` | Edge/geo cache + registered-edge stats | `edge-proxy` | token |
| `POST` | `/api/edge/register` | Register an edge with the home proxy | `edge-proxy` | token |
| `POST` | `/api/edge/invalidate` | Broadcast a table-level invalidation | `edge-proxy` | token |
| `GET` | `/api/edge/subscribe` | Long-lived SSE invalidation stream (`?edge_id=…`) | `edge-proxy` | token |
| `GET` | `/api/migration/status` | Traffic-mirror / migration status (503 if mirror off) | — | token |
| `POST` | `/api/migration/snapshot` | Snapshot-bootstrap named tables into the mirror | — | token |
| `POST` | `/api/migration/cutover` | Promote the mirror target to primary | — | token |
| `POST` | `/api/migration/cutover/rollback` | Revert a cutover to the original primary | — | token |
| `GET` | `/api/branch`, `/branch` | List branch databases (503 if branching off) | — | token |
| `POST` | `/api/branch`, `/branch` | Create a branch database | — | token |
| `DELETE` | `/api/branch`, `/branch` | Drop a branch database (`?name=…`) | — | token |
| `GET` | `/api/sharding/status`, `/skew`, `/advisor` | Shard map, load per shard, shard-key advice (`[sharding]`). See [Sharding, fleet and upgrades](#sharding-fleet-and-upgrades) | — | token |
| `POST` | `/api/sharding/map`, `/what_if` | Change the running shard map, simulate another layout | — | token |
| `GET` | `/api/fleet/status` | This proxy in its fleet (`[fleet]`): identity, peers, quorum size, draining | — | token |
| `POST` | `/api/fleet/promote_claim`, `/invalidate`, `/session_handoff` | Requests between the proxies of a fleet, not for operators | — | token or fleet signature |
| `POST` | `/api/admin/drain`, `/undrain` | Put the proxy into or out of a drain without stopping it. See [fleet-and-ha.md](fleet-and-ha.md) | — | token |
| `POST` | `/api/admin/reload` | Reload the configuration file, as a SIGHUP does | — | token |
| `GET` | `/api/admin/tune` | Settings that can be changed at runtime | — | token |
| `POST` | `/api/admin/tune`, `/api/admin/tune/undo` | Change such settings, or take back the last change | — | token |
| `GET` | `/api/db/vitals` | Activity of the database nodes (`[admin.db_vitals]`) | — | token |
| `GET` | `/api/upgrade`, `/api/upgrade/{id}` | Major-version upgrade jobs | — | token |
| `POST` | `/api/upgrade/start`, `/api/upgrade/{id}/tick`, `/api/upgrade/{id}/cancel` | Start, advance or cancel such a job | — | token |
| `GET` | `/`, `/ui` | Embedded admin web UI (HTML) — static shell only; its API calls are gated | — | open |

> The `/api/migration/*` and `/api/branch` routes also accept the same paths without the `/api` prefix (e.g. `/migration/cutover`, `/branch`).

Any path/method not in this table returns `404 {"error":"Not found"}`.

---

## Health Endpoints

### GET /health, GET /healthz

Basic liveness. Always 200 while the process is running. **Token-exempt** — both spellings are routed and open, so either is a correct target for an unauthenticated liveness probe (`/healthz` is the Kubernetes-conventional alias).

```bash
curl http://localhost:9090/health
curl http://localhost:9090/healthz
```

```json
{ "status": "ok" }
```

### GET /health/live, GET /livez

Simple alive indicator. Always 200. **Token-exempt**, both spellings.

```bash
curl http://localhost:9090/health/live
curl http://localhost:9090/livez
```

```json
{ "alive": true }
```

### GET /health/ready, GET /readyz

Readiness. Returns 200 if the proxy knows the current primary and that node is healthy, `503` otherwise: healthy standbys alone do not make it ready. It returns `503` with `"message": "Proxy is draining"` once a drain has begun (SIGUSR2, SIGTERM, SIGINT, or `POST /api/admin/drain`). **Token-exempt**, both spellings.

```bash
curl http://localhost:9090/health/ready
curl http://localhost:9090/readyz
```

```json
{ "ready": true, "message": "Proxy is ready" }
```

```json
{ "ready": false, "message": "Proxy is not ready" }
```

---

## Topology & Node Management

### GET /topology

Joins the config (node roles) with live health so a controller can read the current primary and the healthy/unhealthy node sets in a single, non-blocking round-trip. Designed for polling.

```bash
curl -H "Authorization: Bearer $ADMIN_TOKEN" http://localhost:9090/topology
```

```json
{
  "currentPrimary": "pg-b:5432",
  "healthyNodes": 2,
  "unhealthyNodes": 0,
  "totalNodes": 2,
  "lastFailoverAt": null,
  "routing": {
    "epoch": 2,
    "authoritative": true,
    "leader": "pg-b:5432",
    "leaderValidMs": 7480,
    "replicas": [{"address": "pg-a:5432", "weight": 1, "latencyMs": 0.6, "lagBytes": 0}],
    "ageMs": 20,
    "leaderChangesTotal": 1,
    "evictedIdleTotal": 3
  }
}
```

`routing` is the snapshot writes, reads and pool eviction use (H-01 step 3); with a
topology provider, `authoritative` and `conflictingPrimariesTotal` are present as well.
Field reference: [topology-providers.md](topology-providers.md#the-topology-response).

### GET /nodes

List all configured backend nodes with their current health status.

```bash
curl -H "Authorization: Bearer $ADMIN_TOKEN" http://localhost:9090/nodes
```

```json
[
  {
    "address": "db-primary.internal:5432",
    "healthy": true,
    "last_check": "2026-07-08T10:15:30.123Z",
    "failure_count": 0,
    "last_error": null,
    "latency_ms": 0.5,
    "replication_lag_bytes": null
  },
  {
    "address": "db-replica-1.internal:5432",
    "healthy": false,
    "last_check": "2026-07-08T10:15:30.123Z",
    "failure_count": 0,
    "last_error": null,
    "latency_ms": 0.6,
    "replication_lag_bytes": 0,
    "override": {
      "kind": "disabled",
      "since": "2026-07-08T10:12:00Z",
      "note": "disabled via POST /nodes/{addr}/disable"
    }
  }
]
```

| Field | Type | Description |
|-------|------|-------------|
| `address` | string | Node address in `host:port` format. |
| `healthy` | bool | Whether the node is currently passing health checks. |
| `last_check` | string | ISO 8601 timestamp of the most recent health check. |
| `failure_count` | u32 | Consecutive health-check failures; resets to 0 on success. |
| `last_error` | string \| null | Error from the most recent failed health check. |
| `latency_ms` | f64 | Round-trip latency of the most recent successful check. |
| `replication_lag_bytes` | u64 \| null | Replication lag in bytes (standby/replica only). |
| `override` | object | Present while an operator override holds the node out of routing: `kind` (`disabled` from `POST /nodes/{addr}/disable`, `force_unhealthy` from `POST /api/chaos`), `since` (RFC 3339), `note`. `healthy` is `false` for as long as it is present. |

### GET /nodes/{address}

Single node health. `{address}` is the node's `host:port` string. `404 {"error":"Node not found"}` if unknown.

```bash
curl -H "Authorization: Bearer $ADMIN_TOKEN" \
  http://localhost:9090/nodes/db-primary.internal:5432
```

### POST /nodes/{address}/enable — POST /nodes/{address}/disable

Disable holds a node out of routing on this proxy instance: it publishes as unhealthy and
counts as `enabled = false` from the moment the request returns (`/nodes`, `/topology` and the
next query all see it), whatever its health probes say, until it is enabled again. New queries
stop routing to it; a session whose connection is on the node moves at its next request, as
after any lost backend (an open transaction is reported lost, see `tr_mode`). Useful for
draining a **single backend** for maintenance. Enable clears the override, including a chaos
fault from `POST /api/chaos`; the node is routed to again at once when its probe counters
already prove it (no failure in progress, `success_threshold` consecutive passes), otherwise
when its next probe passes. Overrides are per proxy instance, live in memory only, and do
not survive a restart; `404` when the address is not a configured node.

```bash
curl -X POST -H "Authorization: Bearer $ADMIN_TOKEN" \
  http://localhost:9090/nodes/db-replica-1.internal:5432/disable
# → {"status":"disabled"}

curl -X POST -H "Authorization: Bearer $ADMIN_TOKEN" \
  http://localhost:9090/nodes/db-replica-1.internal:5432/enable
# → {"status":"enabled"}
```

> Draining the **whole proxy** is a different operation: send `SIGUSR2` for a binary-handoff drain, or `SIGTERM` / `SIGINT` to shut down (both bounded by `shutdown_drain_timeout_secs`; see [Signals](configuration.md#signals)). While either runs, `GET /health/ready` answers 503 `Proxy is draining`. There is no `/drain` route.

---

## Failover & Chaos

The proxy automatically routes to an eligible primary, but **does not promote a
standby** unless the opt-in `[auto_promote]` section is enabled (see
`GET /api/promotion` below). With static topology, eligibility requires a configured `primary` role
and a passing health check. With an authoritative topology provider, it requires
the provider's current leader. Promotion and fencing belong to the database or
external HA manager; see [topology providers](topology-providers.md). In-session
recovery is governed by `tr_mode`; setting the master switch `tr_enabled = false`
disables both write journaling and in-session replay (effective mode `none`).
There is **no `/failover` endpoint.** The chaos API holds nodes out of routing on this
proxy instance; it does not change database roles or make a standby writable, and it never
starts an `[auto_promote]` promotion (the promoter probes the databases itself).

### GET /api/chaos

Read the current chaos overrides — "what is broken on purpose right now".

```bash
curl -H "Authorization: Bearer $ADMIN_TOKEN" http://localhost:9090/api/chaos
```

### POST /api/chaos

Inject or clear a controlled fault. Supported actions: `force_unhealthy`, `restore`, `reset`.

`force_unhealthy` takes effect before the request returns: the node publishes as unhealthy and
counts as `enabled = false` for routing, so `/nodes` shows `healthy: false` with an `override`
of kind `force_unhealthy`, `/topology` no longer names it, and no new query is routed to it;
its health probes keep running but cannot re-admit it. With a static topology, writes move to
the next healthy configured `primary` if there is one, otherwise they wait and fail closed
with `08006` after `write_timeout_secs`. Under an authoritative provider (Patroni, postgres)
forcing the leader stops writes through this proxy the same way until the override is cleared
or the provider names another leader; forcing a replica removes it from the read set.
`restore` clears one override, `reset` clears every `force_unhealthy` override and leaves
operational `disable`s alone; a restored node is routed to again at once when its probe
counters already prove it, otherwise when its next probe passes. `404` for an address that is
not a configured node.

```bash
# Force the primary unhealthy (does not promote a standby)
curl -X POST -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"action":"force_unhealthy","target_node":"db-primary.internal:5432"}' \
  http://localhost:9090/api/chaos

# Restore that node
curl -X POST -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"action":"restore","target_node":"db-primary.internal:5432"}' \
  http://localhost:9090/api/chaos

# Clear all chaos overrides at once
curl -X POST -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"action":"reset"}' \
  http://localhost:9090/api/chaos
```

### GET /api/switchover — POST /api/switchover

Inspect or control the switchover hold gate (`[switchover]` in `proxy.toml`). While a hold
is active, incoming request-boundary writes (and reads when `[switchover] hold_reads = true`)
wait until the hold ends (at most `max_held_requests` of them, `53400` above that); sessions
already inside an explicit `BEGIN ...` transaction are never held so lock holders can
finish. A hold ends by `release`, when the tracked write leader moves to another node, when what
began it is over (a cutover, a promotion, the loss of the leader), or by itself after
`max_hold_ms`. The waiting requests then run against the write leader of that moment. A request
that has waited `write_timeout_secs` is answered with SQLSTATE `57P03` and not run.

```bash
# Inspect state, held waiter count, and counters
curl -H "Authorization: Bearer $ADMIN_TOKEN" http://localhost:9090/api/switchover

# Begin a hold of all writes (with [sharding], a "scope" such as
# {"type":"shard_range","shard_id":"s2","start_slot":0,"end_slot":4095} limits it to a slot range)
curl -X POST -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"action":"hold"}' \
  http://localhost:9090/api/switchover

# Release held requests (with anti-stampede release_jitter_ms spread)
curl -X POST -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"action":"release"}' \
  http://localhost:9090/api/switchover
```

### GET /api/promotion

Inspect the single-proxy automatic standby promoter (`[auto_promote]`; reports
`"enabled": false` when disabled).

```bash
curl -H "Authorization: Bearer $ADMIN_TOKEN" http://localhost:9090/api/promotion
```

### GET /api/circuit — POST /api/circuit

Inspect per-node circuit-breaker state (`closed` / `open` / `half_open`), failure and
fast-fail counters, rolling adaptive threshold statistics (`adaptive`), and recent state
transitions (`recent_transitions`), or manually force a node's circuit (`open`, `close`,
or `reset`). **`503` unless built with `--features circuit-breaker` and
`[circuit_breaker] enabled = true`.**

```bash
curl -H "Authorization: Bearer $ADMIN_TOKEN" http://localhost:9090/api/circuit

curl -X POST -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"node":"db-standby-1.internal:5432","action":"reset"}' \
  http://localhost:9090/api/circuit
```

---

## Metrics, Sessions, Pools, Version, Config

### GET /metrics

Server metrics in JSON.

```json
{
  "connections_accepted": 15234,
  "connections_rejected": 0,
  "connections_closed": 15100,
  "connections_active": 134,
  "queries_processed": 892451,
  "bytes_received": 45623891,
  "bytes_sent": 189234567,
  "failovers": 1,
  "startup_waits_total": 0,
  "startup_wait_timeouts_total": 0,
  "copy_input_timeouts": 0,
  "query_cache_context_bypassed": 0,
  "sessions_drained": 0,
  "draining": false
}
```

`startup_waits_total` and `startup_wait_timeouts_total` count client startups that
waited for an eligible healthy node (`[limits] startup_node_wait_ms`) and the waits that
expired. `copy_input_timeouts` counts COPY inputs ended by `[limits]
copy_idle_timeout_secs`, `query_cache_context_bypassed` cacheable reads not looked up
because their session may have changed its execution context, and `sessions_drained`
sessions ended by a shutdown or handoff drain; `draining` is `true` once a SIGTERM,
SIGINT or SIGUSR2 drain has started. With the MCP memory tools on, `mcp_memory` carries
their counters. The example is shortened: more objects follow, described with the
Prometheus table below.

`connections_active` is computed as `accepted − closed`. `connections_rejected`
counts connections refused because the `[limits] max_client_connections` cap was
saturated (they are also counted in `accepted`/`closed`); cancel requests are
never refused.

### GET /metrics/prometheus

Standard Prometheus text exposition format (`Content-Type: text/plain; version=0.0.4; charset=utf-8`), directly scrapable by Prometheus and OpenMetrics collectors:

```bash
curl -H "Authorization: Bearer $ADMIN_TOKEN" http://localhost:9090/metrics/prometheus
```

Pass `?format=json` (`GET /metrics/prometheus?format=json`) when a JSON caller wants the legacy `{"text": "# HELP heliosdb_proxy_connections_total ...\n..."}` envelope.

Besides the counters above, the body carries:

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `heliosdb_proxy_failover_reconnect_seconds` | histogram | — | Backend fault on a live session until a replacement backend is connected and authenticated. |
| `heliosdb_proxy_failover_duration_seconds` | histogram | — | Backend fault on a live session until its recovery ended, successful or not: the reconnect, a wait for a replay permit and the replay of an open transaction. Running the interrupted statement again is not included. |
| `heliosdb_proxy_replay_queue_wait_seconds` | histogram | — | Time a transaction replay waited for a permit at `[limits] max_concurrent_replays_per_node` (only replays that had to wait). |
| `heliosdb_proxy_tr_replay_seconds` | histogram | — | Replaying an open transaction's statements on the replacement backend (successful or not). |
| `heliosdb_proxy_admission_wait_seconds` | histogram | — | Time a client waited for a slot at `[limits] max_client_connections` (only connections that had to wait). |
| `heliosdb_proxy_journal_apply_seconds` | histogram | — | Applying a response's captured operations to the recovery journal. |
| `heliosdb_proxy_operator_replay_seconds` | histogram | — | `POST /api/replay` runs. |
| `heliosdb_proxy_tr_replay_refusals_total` | counter | `reason` = `outcome_unknown`, `not_replayable`, `cap_exceeded`, `diverged`, `deadline`, `backend_unavailable` | Backend faults Transaction Replay did not transparently continue. `cap_exceeded` covers transactions over the `[limits] tr_max_replay_*` caps and over their tenant's `[multi_tenancy]` replay-byte budget; `heliosdb_proxy_tr_replay_cap_exceeded_total` counts only the `[limits]` caps. |
| `heliosdb_proxy_reads_offloaded_total` | counter | — | Requests served by a standby under `[load_balancer] standby_reads`. |
| `heliosdb_proxy_startup_waits_total` | counter | — | Client startups that found no eligible healthy node and entered the `[limits] startup_node_wait_ms` wait (a startup that finds one at once does not count). |
| `heliosdb_proxy_startup_wait_timeouts_total` | counter | — | Startup waits that expired without an eligible node; those clients were refused with 08006. A subset of `heliosdb_proxy_startup_waits_total`. |
| `heliosdb_proxy_read_mirror_failures_total` | counter | — | Offloaded reads served by the primary because the standby connection could not be opened (for example a standby that wants a password pass-through auth does not hold) or could not take the session's `SET`s. |
| `heliosdb_proxy_cache_hits_total` | counter | `tier` = `l1`, `l2`, `l3` | Query cache hits (`[cache] enabled`). |
| `heliosdb_proxy_cache_misses_total`, `_puts_total`, `_invalidations_total` | counter | — | Query cache misses, stores, invalidation operations. |
| `heliosdb_proxy_cache_stale_rejected_total` | counter | — | Hits refused because a table they read was written since the fetch. |
| `heliosdb_proxy_cache_fills_raced_total` | counter | — | Fills not stored because a write raced their backend fetch. |
| `heliosdb_proxy_cache_unseen_write_invalidations_total` | counter | — | Whole-cache invalidations for a simple-query string with a `;` inside text PostgreSQL and HeliosDB-Nano/Lite read differently, which may end a statement the proxy's journal capture does not see; see [Query Cache](configuration.md#query-cache-cache). |
| `heliosdb_proxy_cache_refresh_hint_total` | counter | — | Reads hinted `cache_refresh` (also `refresh`, `nocache_read`, `cache=refresh`): no tier looked up, the result stored (not counted as misses); see [Cache hints](configuration.md#cache-hints). |
| `heliosdb_proxy_cache_refresh_ahead_claims_total` | counter | — | Reads that claimed the refill of an entry past `[cache] refresh_ahead_ratio` of its TTL (each is also a miss); see [Refresh-ahead](configuration.md#refresh-ahead). |
| `heliosdb_proxy_cache_refresh_ahead_completed_total`, `_abandoned_total` | counter | — | Claims whose refill was stored, and claims that ended without a stored refill (error response, oversized result, a write racing the fetch, a standby's answer, a lost client) or were taken over after `refresh_ahead_claim_timeout_ms`. `claims − completed − abandoned` are in flight. |
| `heliosdb_proxy_cache_single_flight_collapsed_total`, `_timeouts_total`, `_unfilled_total` | counter | — | Reads that missed the cache while another read of the same entry was being fetched, and waited for it (`[cache] single_flight`): served from that fetch; not served within `single_flight_wait_ms`; not served because it ended without a result they could use. The last two go to the backend. |
| `heliosdb_proxy_cache_single_flight_wait_seconds` | histogram | — | How long these reads waited, whatever the outcome. |
| `heliosdb_proxy_cache_retained_bytes` | gauge | `tier` | Bytes the query cache retains per tier (L1 includes per-entry overhead; L3 counts entries plus remembered embeddings). |
| `heliosdb_proxy_cache_evictions_total` | counter | `tier` = `l1`, `l2`, `l3` | Entries a tier dropped to stay within its bounds: L1 `[cache] l1_max_entries` / `l1_max_bytes` (per connection, summed), L2 `l2_max_bytes` (including the expired and write-retired entries an eviction pass sheds), L3 `semantic_max_entries` / `semantic_max_bytes` / `semantic_max_variants`. Not counted: expiry found by a lookup, hits refused as stale (`_stale_rejected_total`), replacements of the same key. |
| `heliosdb_proxy_cache_entries` | gauge | `tier` | Entries the query cache retains per tier (L1: every connection's). |
| `heliosdb_proxy_cache_compression_saved_bytes` | gauge | — | Bytes `[cache] l2_compression` saves on the entries L2 retains: their raw minus their stored payload size (`0` with `"none"`). `_retained_bytes{tier="l2"}` already counts the stored size. |
| `heliosdb_proxy_cache_excluded_total` | counter | — | Cacheable reads neither result cache looked up or stored because they name a table of `[cache] exclude_tables` / `[[cache.tables]] exclude = true` (always emitted). |
| `heliosdb_proxy_rate_limit_concurrency_refused_total` | counter | — | Requests refused with SQLSTATE `53400` because their rate-limit bucket was at `[rate_limit] max_concurrent` requests in flight (always emitted; `0` while the cap is not set). |
| `heliosdb_proxy_cache_catalog_skipped_total` | counter | — | Cacheable reads no result cache tier (L1, L2, L3, `[edge]`) looked up or stored because they may name a system catalog relation: a word starting with `pg_` or `information_schema`, anywhere in the text, or a Unicode-escaped quoted identifier (`U&"…"`, which can spell one without its bytes) (always emitted; see [Query Cache](configuration.md#query-cache-cache)). |
| `heliosdb_proxy_cache_time_travel_skipped_total` | counter | — | Cacheable reads no result cache tier looked up or stored because a comment holds `AS OF` or `VERSIONS BETWEEN` (any whitespace between the words; always emitted). |
| `heliosdb_proxy_cache_ambiguous_text_skipped_total` | counter | — | Cacheable reads no result cache tier looked up or stored because PostgreSQL and HeliosDB-Nano/Lite may read their text differently: a backslash before a quote in a `'…'` literal, a nested `/*`, a `--` comment ended by a lone `\r`, a dollar quote holding a quote or a comment marker, a `$` where HeliosDB-Nano and HeliosDB-Lite open a dollar quote and PostgreSQL does not (`a$$`, `a$b$`, `$1$`) or the reverse (a non-ASCII tag, `$é$`), a comment holding `;` or `$` or leaving a quote open (`-- it's`) before a later `;` (HeliosDB-Lite's splitter knows no comments; a comment whose quotes all close, such as a sqlcommenter tag, does not count), an unterminated token (always emitted; the full list is in [Query Cache](configuration.md#query-cache-cache)). |
| `heliosdb_proxy_cache_semantic_endpoint_state` | gauge | `state` = `unknown`, `up`, `down` | 1 on the semantic tier's embedding-endpoint state, 0 on the others. `unknown` until a call completes (at `semantic_similarity_threshold = 1.0` it is never called). The semantic series appear only when the tier is on. |
| `heliosdb_proxy_cache_semantic_embed_requests_total`, `_embed_errors_total`, `_embed_skipped_total` | counter | — | Column-name embedding calls made (background and startup probe), failed (error, timeout, non-2xx, bad JSON, wrong dimension, oversized body), and not made (already known or in flight, no memo room while the entries hold `semantic_max_bytes`, no permit free, endpoint down inside its retry window). |
| `heliosdb_proxy_cache_semantic_embed_seconds` | summary | — | Time spent in embedding calls (`_sum`, `_count`). No read waits on them. |
| `heliosdb_proxy_cache_semantic_approximate_hits_total` | counter | — | Semantic hits that served a similar column at the same position (a subset of `cache_hits_total{tier="l3"}`). |
| `heliosdb_proxy_cache_semantic_ineligible_total` | counter | — | Reads hinted `cache=semantic` that are outside the semantic tier's grammar, or that a `semantic_match = "canonical"` tier refused because a backend reported a HeliosDB `server_version` (they use L1/L2 only; see [Semantic tier](configuration.md#semantic-tier-l3)). |
| `heliosdb_proxy_cache_semantic_too_large_total` | counter | — | Results not stored in the semantic tier because their entry alone exceeds `[cache] semantic_max_bytes` (they use L1/L2 only; nothing is evicted for them). |
| `heliosdb_proxy_cache_semantic_entries`, `_embeddings` | gauge | — | Semantic entries retained, and column-name embeddings remembered. |
| `heliosdb_proxy_edge_cache_retained_bytes` | gauge | — | Bytes the edge cache retains (`edge-proxy` builds). |
| `heliosdb_proxy_edge_gap_flushes_total` | counter | — | Edge cache flushes after an invalidation-stream gap (C-03). |
| `heliosdb_proxy_gateway_pool_reuses_total`, `_misses_total`, `_discards_total` | counter | `gateway` = `mcp`, `http`, `graphql` | Gateway backend checkouts that reused a pooled connection, dialed a fresh one, or dropped one instead of pooling it (H-06). |
| `heliosdb_proxy_gateway_results_refused_total` | counter | `gateway` = `http`, `graphql` | Gateway requests refused because their result passed `[http_gateway]` or `[graphql_gateway]` `max_result_rows` / `max_result_bytes` (refused, not truncated: HTTP 413 for `/sql`, a `RESULT_TOO_LARGE` GraphQL error for GraphQL). A capped request is not counted as a gateway pool event. |
| `heliosdb_proxy_gateway_pool_idle` | gauge | `gateway` | Idle pooled gateway backend connections. |
| `heliosdb_proxy_node_backend_connections`, `_connection_limit` | gauge | `node` | Backend connections held (in use or parked) to a node with `[[nodes]] max_connections`, and that limit (H-05). Only capped nodes appear. |
| `heliosdb_proxy_node_backend_slot_waits_total`, `_slot_refusals_total` | counter | `node` | New backend connections that waited for a slot, and those refused with 53300 at the cap. |
| `heliosdb_proxy_backend_reconnects_in_progress`, `_reconnects_peak`, `_reconnect_limit` | gauge | — | Backend connections being opened on a session's behalf right now (all nodes), the most opened at once to one node since startup (never above the limit), and `[limits] max_concurrent_reconnects_per_node` (H-05). Absent when the limit is `0`. |
| `heliosdb_proxy_backend_reconnect_waits_total`, `_reconnect_refusals_total` | counter | — | Such connections that waited for a permit, and requests refused with 53300 waiting for one. |
| `heliosdb_proxy_backend_slot_wait_seconds` | histogram | — | How long the waits for a node slot or a reconnect permit took. |
| `heliosdb_proxy_tenant_clients`, `_client_limit` | gauge | `tenant` | Client sessions a tenant with a client cap holds on this proxy, and the cap (`[multi_tenancy] max_clients_per_tenant` / `tenant_max_clients`, H-05). Only capped tenants appear. |
| `heliosdb_proxy_tenant_admission_queue_depth` | gauge | `tenant` | Client connections of the tenant waiting for one of its slots now. |
| `heliosdb_proxy_tenant_admission_waits_total`, `_admission_refusals_total` | counter | `tenant` | Client connections of the tenant that waited at its cap, and those refused with 53300. |
| `heliosdb_proxy_tenant_active_queries`, `_active_query_limit` | gauge | `tenant` | Active-query permits the tenant holds now (requests in progress, open transactions), and its cap (`[multi_tenancy] max_active_queries_per_tenant` / `tenant_max_active_queries`). Only tenants with an active-query cap appear in this and the next five rows. |
| `heliosdb_proxy_tenant_active_queries_idle` | gauge | `tenant` | Permit holders idle now (in a transaction, holding session-level advisory locks, or behind a plugin-blocked `Query` that left an extended cycle open): "busy" versus "pinned". |
| `heliosdb_proxy_tenant_query_queue_depth` | gauge | `tenant` | Requests of the tenant waiting for a permit now. |
| `heliosdb_proxy_tenant_queries_admitted_total`, `_query_waits_total`, `_query_refusals_total` | counter | `tenant` | Requests that took a permit, that had to wait for one, and that were refused with 53300. |
| `heliosdb_proxy_tenant_query_wait_cancels_total` | counter | `tenant` | Waits ended by a CancelRequest (57014) or a client disconnect. |
| `heliosdb_proxy_tenant_idle_permit_timeouts_total` | counter | `tenant` | Sessions terminated by `[multi_tenancy] idle_permit_timeout_ms`. |
| `heliosdb_proxy_tenant_replay_bytes`, `_replay_byte_limit` | gauge | `tenant` | Transaction-replay bytes the tenant's sessions hold now, and its budget (`[multi_tenancy] max_replay_bytes_per_tenant` / `tenant_max_replay_bytes`). Only tenants with a replay-byte budget appear in this and the next row. |
| `heliosdb_proxy_tenant_replay_budget_refusals_total` | counter | `tenant` | Transactions marked non-replayable by the tenant's replay-byte budget. |
| `heliosdb_proxy_tenant_journal_bytes`, `_journal_byte_limit` | gauge | `tenant` | Recovery-journal bytes the tenant holds now, and its budget (`[multi_tenancy] max_journal_bytes_per_tenant` / `tenant_max_journal_bytes`). Only tenants with a journal budget appear in this and the next row. |
| `heliosdb_proxy_tenant_journal_budget_refusals_total` | counter | `tenant` | Recovery-journal reservations refused by the tenant's byte budget (the transaction is then marked incomplete for recovery). |
| `heliosdb_proxy_sessions_drained_total` | counter | — | Sessions ended with FATAL `57P01` by a SIGTERM / SIGINT shutdown drain or a SIGUSR2 handoff drain. |
| `heliosdb_proxy_copy_input_timeouts_total` | counter | — | `COPY FROM STDIN` inputs ended by `[limits] copy_idle_timeout_secs` (FATAL `57014`). |
| `heliosdb_proxy_query_cache_context_bypassed_total` | counter | — | Cacheable reads the query cache did not look up because their session ran a statement that may change its execution context (a write, `SET`, `SET ROLE`, a function call, ...). |
| `heliosdb_proxy_cache_scope_proofs_total`, `_scope_proofs_reused_total` | counter | — | Backend settings proofs (`SHOW ALL`) taken for result-cache reads, and reads that reused their connection's proof within `[cache] proof_ttl_ms`. |
| `heliosdb_proxy_cache_gateway_write_invalidations_total` | counter | `gateway` = `http`, `mcp`, `graphql` | Writes through a gateway that retired cached reads. |
| `heliosdb_proxy_branch_moves_total` | counter | — | Sessions moved to another branch database by a `branch=` hint or a route plugin's `branch` answer (`[branch] route_enabled`). |
| `heliosdb_proxy_mcp_results_truncated_total` | counter | — | MCP tool results cut at `[mcp] max_result_rows` / `max_result_bytes`. |
| `heliosdb_proxy_mcp_cache_hits_total`, `_misses_total`, `_stores_total`, `_stale_rejected_total`, `_expired_total`, `_fills_raced_total` | counter | — | MCP tool-result cache activity (`[mcp] tool_cache_enabled`). No principal or tenant labels. |
| `heliosdb_proxy_mcp_cache_skipped_total` | counter | `reason` | Cacheable MCP calls not cached, by reason. |
| `heliosdb_proxy_mcp_cache_evictions_total` | counter | `scope` = `principal`, `global` | Entries evicted to stay within the per-owner or overall bounds. |
| `heliosdb_proxy_mcp_cache_entries`, `_retained_bytes`, `_owners` | gauge | — | Entries, bytes and owners the MCP tool-result cache holds. |
| `heliosdb_proxy_mcp_memory_ops_total` | counter | `op` | MCP memory tool calls completed, by tool (`[mcp] memory_enabled`). |
| `heliosdb_proxy_mcp_memory_refused_total` | counter | `reason` | MCP memory tool calls refused, by reason. |
| `heliosdb_proxy_mcp_memory_entries_quota_hits_total` | counter | — | `memory_put` calls refused by `[mcp] memory_max_entries_per_owner`. |
| `heliosdb_proxy_tenant_pool_limit`, `_pool_in_use` | gauge | `tenant` | A tenant's `pool_max_connections` and the backend connections (in use and parked) holding its slots now. Only tenants with pool settings of their own (`pool_max_idle` / `pool_max_connections`) appear in this and the next rows; these two only with `pool_max_connections`. |
| `heliosdb_proxy_tenant_pool_waits_total`, `_pool_refusals_total` | counter | `tenant` | Backend connections of the tenant that waited for a slot, and requests refused with 53300 at its cap. |
| `heliosdb_proxy_tenant_pool_dials_total`, `_pool_checkouts_total` | counter | `tenant` | Backend connections opened for the tenant's sessions, and parked connections they borrowed. |
| `heliosdb_proxy_pool_idle_connections` | gauge | — | Backend connections parked in the data-path pool (transaction/statement pooling; this and the next rows only then). |
| `heliosdb_proxy_pool_reuses_total` | counter | — | Checkouts that reused a parked connection. |
| `heliosdb_proxy_pool_parked_total` | counter | — | Released backend connections parked in the data-path idle pool (since `4.1.0`). |
| `heliosdb_proxy_pool_resets_skipped_total` | counter | — | Pooled backend connection releases where `DISCARD ALL` was skipped (since `4.1.0`). |
| `heliosdb_proxy_pool_lifetime_expired_total` | counter | — | Pooled connections closed for outliving `max_lifetime_secs` (at release, checkout or by the reaper). |
| `heliosdb_proxy_pool_acquire_timeouts_total` | counter | — | Requests refused with 53300 at `[pool_mode] acquire_timeout_secs`. |
| `heliosdb_proxy_pool_stale_lease_redials_total` | counter | — | Connections leased without the liveness probe (`[pool] test_on_acquire = false`) that refused their first write and were replaced by a fresh dial. |
| `heliosdb_proxy_pool_topped_up_total`, `_topup_failures_total` | counter | — | Connections the idle reaper opened ahead of use (`min_idle`, `min_connections`), and such dials that failed. |
| `heliosdb_proxy_pool_handed_over_total` | counter | — | Released connections closed instead of parked because a session was waiting for their node's slot (`max_connections`) or their tenant's (`pool_max_connections`): the waiter gets the slot at once. |
| `heliosdb_proxy_tenant_query_wait_seconds` | histogram | — | How long requests waited for a tenant active-query permit (only requests that waited; every wait, whether it ended admitted, refused, cancelled or abandoned). One series for all tenants, not labelled by tenant: its `_count` is the sum of `heliosdb_proxy_tenant_query_waits_total` over all tenants. |
| `heliosdb_proxy_rate_limit_wait_seconds` | histogram | — | How long requests waited for rate-limit capacity with `[rate_limit] on_limit = "queue"` or `"throttle"` (only requests that waited). |
| `heliosdb_proxy_journal_committed_total`, `_rolled_back_total` | counter | — | Transactions the recovery journal recorded as committed, and captured transactions the backend rolled back. |
| `heliosdb_proxy_journal_statements_total` | counter | — | Statements added to the recovery journal. |
| `heliosdb_proxy_observability_enabled` | gauge | — | `1` when tracing is on (`[observability] enabled = true`), else `0`. This and the next rows only in builds with the `observability` feature. |
| `heliosdb_proxy_otlp_exported_spans_total` | counter | — | Trace spans the collector accepted. |
| `heliosdb_proxy_otlp_dropped_spans_total` | counter | — | Spans that were to be exported and were lost: the queue was full, the export failed, the collector rejected them, or they were left over at the end of the last export. |
| `heliosdb_proxy_otlp_export_failures_total` | counter | — | Export requests that failed. |
| `heliosdb_proxy_otlp_queued_spans` | gauge | — | Spans waiting for export now, at most `[observability] max_queue_size`. |

Histogram buckets are `[limits] latency_buckets_ms`, exported in seconds as `_bucket{le="…"}`,
`_sum` and `_count`. `GET /metrics` carries the same data as JSON under `latency`
(`bounds_us`, cumulative counts, `sum_us` and `count` for each of `failover_reconnect`,
`failover_duration`, `replay_queue_wait`, `tr_replay`, `admission_wait`, `journal_apply`,
`operator_replay`, `backend_slot_wait`, `tenant_query_wait` and `rate_limit_wait`, and
`tr_replay_refusals`), `gateway_pools`, `query_cache`, `edge_cache`, `tenant_slots`, `tenant_budgets`,
`tenant_pools` and `backend_pool` (the pool counters above, unsuffixed, including `parked` and `resets_skipped` since `4.1.0`).
`query_cache` carries `entries`, `evictions` (each by `l1`, `l2`, `l3`) and
`compression_saved_bytes` next to the counters above.
`query_cache.semantic` is the semantic tier's state (`endpoint`, `embed_requests`,
`embed_errors`, `embed_skipped`, `embed_seconds_sum`, `embed_seconds_count`,
`approximate_hits`, `ineligible`, `too_large`, `entries`, `embeddings`), `null` when the
tier is off; `query_cache.refresh_hint` and `query_cache.refresh_ahead` (`claims`,
`completed`, `abandoned`; zeros while refresh-ahead is off) are the refresh counters above,
and `query_cache.single_flight` (`collapsed`, `timeouts`, `unfilled`, and the histogram as
`wait`) the single-flight ones. `replay_slots` is the state of
`[limits] max_concurrent_replays_per_node` (absent when it is `0`). In builds with the
`observability` feature, `observability` holds `enabled`, `propagate_traceparent`,
`endpoint_configured`, `exported_spans`, `dropped_spans`, `export_failures` and
`queued_spans`;
the server counters carry `cache_excluded`, `cache_catalog_skipped`,
`cache_time_travel_skipped` and `cache_ambiguous_skipped`.

> `GET /metrics/prometheus` returns raw `text/plain; version=0.0.4; charset=utf-8` directly scrapable by Prometheus; pass `?format=json` to receive `{"text": "..."}` as JSON. In addition to the series above, enabled subsystems export `heliosdb_proxy_rate_limit_decisions_total{decision}`, `heliosdb_proxy_rate_limit_buckets`, `heliosdb_proxy_rate_limit_overflow_requests_total`, `heliosdb_proxy_circuit_state{node}`, `heliosdb_proxy_circuit_opens_total{node}`, `heliosdb_proxy_circuit_fast_fail_total{node}`, `heliosdb_proxy_analytics_*`, `heliosdb_proxy_auth_*`, `heliosdb_proxy_switchover_*`, `heliosdb_proxy_batch_*`, `heliosdb_proxy_schema_routing_*`, `heliosdb_proxy_cache_single_flight_*`, and `heliosdb_proxy_cache_dependencies_*`. Every build serves this endpoint; the `observability` cargo feature only adds the `heliosdb_proxy_observability_enabled` and `heliosdb_proxy_otlp_*` series.

### GET /sessions

```json
{ "active_sessions": 42 }
```

### GET /pools

Per-node backend connection statistics, for every node the proxy knows (sorted):

```json
[{ "node": "db-1:5432", "active_connections": 12, "idle_connections": 4,
   "pending_requests": 0, "total_connections_created": 310,
   "total_connections_closed": 294, "max_connections": 100 }]
```

`active_connections` serve sessions now and `idle_connections` are parked in the data-path
pool (transaction/statement pooling; 0 in session pooling); together they are the node's
open connections (health and topology probes not counted). `pending_requests` are sessions
waiting for a slot on the node's cap now. `total_connections_created` / `_closed` count
backend connections opened and closed since startup. `max_connections` is the node's cap
(`[[nodes]] max_connections`, else `[pool] max_connections`), `null` when unlimited.
Useful for watching a single-node drain complete.

### GET /version

```json
{ "version": "3.5.0", "build_time": "3.5.0" }
```

> Both fields derive from the crate version (`CARGO_PKG_VERSION`); `build_time` is the version string, not a wall-clock timestamp.

### GET /config

Returns a snapshot of the running configuration (secrets such as `admin_token` and TLS material that serialize as `None` are omitted). `ignored_config_keys` lists the keys the loaded file carried that the proxy does not know (each was warned at load with the key it most likely meant; `strict_config = true` refuses them); it follows a SIGHUP reload. `GET /health` reports their count as `ignored_config_keys` and `/metrics/prometheus` the gauge `heliosdb_proxy_config_ignored_keys`, so a monitor can alert on a policy that silently runs at its defaults.

### GET /runtime

How the threads that serve PostgreSQL-wire client connections are set up (`[runtime]`, see
the [configuration reference](configuration.md#runtime-runtime)). `GET /api/runtime` is the
same. Since 3.5.0.

```bash
curl -H "Authorization: Bearer $ADMIN_TOKEN" http://localhost:9090/runtime
```

With `mode = "work_stealing"` (opt-out):

```json
{
  "mode": "work_stealing",
  "configured_driver": "auto",
  "active_driver": "tokio_work_stealing",
  "dispatch_policy": "work_stealing",
  "listen_address": "0.0.0.0:5432",
  "workers": 8,
  "pin_cores": false,
  "pinned_cores": [],
  "worker_active_connections": [],
  "worker_dispatched_connections": []
}
```

With `mode = "thread_per_core"` (default since `3.6.0`) and four workers:

```json
{
  "mode": "thread_per_core",
  "configured_driver": "auto",
  "active_driver": "epoll",
  "dispatch_policy": "least_loaded",
  "listen_address": "0.0.0.0:5432",
  "workers": 4,
  "pin_cores": true,
  "pinned_cores": [0, 1, 2, 3],
  "worker_active_connections": [12, 11, 12, 11],
  "worker_dispatched_connections": [340, 338, 341, 339]
}
```

| Field | Meaning |
|-------|---------|
| `mode` | The mode the proxy runs in: `thread_per_core` (default since `3.6.0`) or `work_stealing`. A SIGHUP does not change it. |
| `configured_driver` | `[runtime] driver` or `--runtime-driver`: `auto` or `epoll`. |
| `active_driver` | The I/O driver of the workers: `epoll` on Linux, `kqueue` elsewhere; `tokio_work_stealing` in `work_stealing` mode. |
| `dispatch_policy` | How a new connection finds its thread: `least_loaded` (the worker with the fewest connections) or `work_stealing` (no fixed thread). |
| `listen_address` | The address the client listener is bound to. |
| `workers` | Number of worker threads. In `work_stealing` mode, the threads of the Tokio work-stealing runtime. |
| `pin_cores` | Whether pinning was asked for (`[runtime] pin_cores`); always `false` in `work_stealing` mode. |
| `pinned_cores` | The CPU of each worker that is pinned, in worker order. Shorter than `workers` when a worker could not be pinned, empty without pinning. With `workers = 0` and a container CPU limit below the number of CPUs, no worker is pinned. |
| `worker_active_connections` | Client connections each worker serves now, in worker order. Empty in `work_stealing` mode. |
| `worker_dispatched_connections` | Client connections each worker has been given since startup. Empty in `work_stealing` mode. |

---

## Stats for Pollers

### GET /api/stats — schema_version 1

One JSON document with the proxy's state, for external pollers (HeliosDB-Lite fills its
`helios_proxy_*` system views from it) that would otherwise stitch `/metrics`, `/nodes`,
`/topology`, `/api/circuit`, `/api/cache/heatmap`, `/api/mcp/cache` and `/sessions`
together. It reads the snapshots those endpoints take, plus configuration values:
building it adds no counter to the data path. It is token-gated like every other
`/api/*` route, ignores a query string, and always answers `200` (a missing subsystem is
reported inside the document).

```bash
curl -H "Authorization: Bearer $ADMIN_TOKEN" http://localhost:9090/api/stats
```

**Stability contract**

- `schema_version` is `1`. Within version 1, fields and enum values are only ever added.
  None is removed or renamed, and none changes type or meaning. A breaking change bumps
  `schema_version`. A poller must ignore fields and enum values it does not know.
- Every section below is always present. A section, gateway or sub-section whose cargo
  feature is not compiled in, or whose configuration switch is off, is exactly
  `{"enabled": false, "reason": "..."}`. With `"enabled": true` it carries every field of
  its table. `reason` is for people: it names the feature or the key, and its wording is
  not part of the contract.
- A field whose name ends in `_total` is a counter since the proxy started; it restarts
  from 0 with the process, a SIGUSR2 binary handoff included. Every other number is a
  value now. A *nullable* field is `null` when the value is not known: nothing is
  reported as an invented zero.
- Lists (`nodes.items`, `tenants.items`) are sorted by their key and cut at
  `[admin] stats_max_items` (default 1000). `count` is the full length and `truncated`
  says whether the list was cut. Totals such as `nodes.healthy_count` are taken before
  the cut.
- Timestamps are RFC 3339, UTC, with millisecond precision
  (`2026-11-06T10:15:02.123Z`).
- Configuration values are those the proxy started with; a SIGHUP reload does not
  change them here.
- Machine-readable contract: `tests/fixtures/api-stats-v1.schema.json` (JSON Schema
  2020-12), with a full example in `tests/fixtures/api-stats-v1.example.json`. The
  proxy's contract test validates the live response strictly against the schema (a field
  the schema does not list fails it), so the schema, this section and the response change
  together.

Example (abridged; the example fixture has every field):

```json
{
  "schema_version": 1,
  "proxy_version": "3.5.0",
  "generated_at": "2026-11-06T10:15:02.123Z",
  "uptime_secs": 86400,
  "nodes": {
    "enabled": true, "write_leader": "db-a:5432", "load_balancer": "round_robin",
    "failovers_total": 1, "count": 2, "healthy_count": 2, "truncated": false,
    "items": [
      { "address": "db-a:5432", "role": "primary", "write_leader": true, "healthy": true,
        "latency_ms": 0.42, "lag_bytes": null, "circuit": "closed", "override": null,
        "backend_connections": { "limit": 200, "in_use": 38, "waits_total": 0, "refusals_total": 0 } },
      { "address": "db-b:5432", "role": "standby", "write_leader": false, "healthy": true,
        "latency_ms": 0.57, "lag_bytes": 4096, "circuit": "closed", "override": null,
        "backend_connections": null }
    ]
  },
  "pools": { "enabled": true, "mode": "transaction", "max_pool_size": 20,
             "idle_pool": { "idle": 14, "reuses_total": 912344 } },
  "sessions": { "enabled": true, "active": 42, "connections_open": 43, "waiting_admission": 0 },
  "traffic": { "enabled": true, "queries_total": 892451 },
  "cache": {
    "enabled": true,
    "tiers": { "l1": { "entries": 1200, "bytes": 2457600, "hits_total": 50211, "evictions_total": 310 } },
    "misses_total": 40112, "compression_saved_bytes": 10485760,
    "refresh_ahead": { "claims_total": 0, "completed_total": 0, "abandoned_total": 0 },
    "heatmap": { "enabled": false, "reason": "the cache heatmap is off ([cache] heatmap_enabled = false)" }
  },
  "tenants": { "enabled": true, "count": 2, "truncated": false,
               "items": [ { "tenant": "acme", "queries": { "limit": 8, "active": 3, "refusals_total": 2 } } ] },
  "rate_limit": { "enabled": true, "key_by": "user", "max_concurrent": 64, "concurrency_refused_total": 0 },
  "transaction_replay": { "enabled": true, "mode": "session", "failovers_total": 1,
                          "journal": { "committed_total": 120044 } },
  "gateways": {
    "enabled": true,
    "http": { "enabled": true, "results_refused_total": 0, "write_invalidations_total": 220 },
    "graphql": { "enabled": false, "reason": "[graphql_gateway] enabled = false" },
    "mcp": { "enabled": true, "tool_cache": { "enabled": true, "entries": 37, "hits_total": 812 } }
  }
}
```

**Top level**

| Field | Type | Description |
|-------|------|-------------|
| `schema_version` | integer | `1`. |
| `proxy_version` | string | The proxy's version, as `GET /version`. |
| `generated_at` | string | When the document was built. |
| `uptime_secs` | integer, seconds | Since the admin API started, at daemon startup. |
| `nodes`, `pools`, `sessions`, `traffic`, `cache`, `tenants`, `rate_limit`, `transaction_replay`, `gateways`, `switchover`, `batch`, `circuit_breaker`, `analytics`, `auth`, `schema_routing` | object | The 15 sections below, always present (`{"enabled": false, "reason": "..."}` when compiled out or off). |

**`nodes`**: always enabled. From `/nodes`, `/topology`, `/api/circuit` and `/metrics`
(`node_slots`, `reconnect_slots`, the server counters).

| Field | Type | Description |
|-------|------|-------------|
| `write_leader` | string, nullable | The node writes go to now (`/topology` `currentPrimary`); `null` while there is none. |
| `load_balancer` | string | `[load_balancer] read_strategy`: `round_robin`, `weighted_round_robin`, `least_connections`, `latency_based`, `random` or `power_of_two`. |
| `failovers_total` | counter | Primary switches (`/metrics` `failovers`). |
| `reconnect_attempts_total` | counter | Jittered waits in the primary-select recovery loops. |
| `backend_capacity_waits_total` | counter | Backend connections refused at the backend's `max_connections` (53300) and retried after an idle pooled connection was closed. |
| `backend_capacity_refusals_total` | counter | Clients refused with 53300 because the backend stayed at `max_connections` for the whole acquire timeout. |
| `reconnects` | object, nullable | `[limits] max_concurrent_reconnects_per_node`, `null` when it is `0`: `limit_per_node`, `in_progress` (connections being opened on a session's behalf now, all nodes), `peak_per_node` (most at once to one node since startup), `waits_total`, `refusals_total`. |
| `count` | integer | Nodes known: the configured ones and any other the health checker reports. |
| `healthy_count` | integer | Of those, the ones passing health checks. |
| `truncated` | boolean | `items` was cut at `stats_max_items`. |
| `items` | array | One object per node, by address (below). |

Per node:

| Field | Type | Description |
|-------|------|-------------|
| `address` | string | `host:port`. |
| `role` | string, nullable | Configured role: `primary`, `standby` or `replica`. `null` for a node the proxy learned after startup. Under a topology provider the write target is `write_leader`, not this. |
| `enabled` | boolean, nullable | Configured `enabled`; `null` as for `role`. |
| `weight` | integer, nullable | Configured `weight`; `null` as for `role`. |
| `write_leader` | boolean | This node is `nodes.write_leader`. |
| `healthy` | boolean, nullable | Passing health checks (`false` while an override holds it out); `null` before its first check. |
| `latency_ms` | number, nullable, milliseconds | Latency of the last successful check. |
| `failure_count` | integer, nullable | Consecutive failed checks. |
| `last_check` | string, nullable | Time of the last check. |
| `last_error` | string, nullable | Error of the last failed check. |
| `lag_bytes` | integer, nullable, bytes | Replication lag from the WAL-position probe; `null` when unknown (a primary, or no probe has succeeded). |
| `lag_sampled_at` | string, nullable | When `lag_bytes` was sampled. |
| `primary_lsn` | string, nullable | Latest sampled primary WAL LSN (`X/Y`); `null` when unavailable. |
| `replay_lsn` | string, nullable | Latest sampled standby replay WAL LSN (`X/Y`); `null` when unavailable. |
| `override` | string, nullable | The operator override holding the node out of routing: `disabled` (`POST /nodes/{addr}/disable`) or `force_unhealthy` (`POST /api/chaos`). |
| `circuit` | string, nullable | Circuit-breaker state: `closed`, `open` or `half_open`. `null` without the `circuit-breaker` feature or with `[circuit_breaker] enabled = false`. |
| `backend_connections` | object, nullable | Only for a node with `[[nodes]] max_connections`: `limit`, `in_use` (backend connections held to it now, in use or parked idle), `waits_total`, `refusals_total` (53300 at the cap). `null` for an uncapped node: the proxy does not count its connections. |

**`pools`**: needs the `pool-modes` feature (in the default build). Configuration from
`[pool_mode]` and `[limits]`, and the counters of the data-path idle pool.

| Field | Type | Description |
|-------|------|-------------|
| `mode` | string | `[pool_mode] mode`: `session`, `transaction` or `statement`. |
| `max_pool_size` | integer | Idle connections kept per (node, user, database) identity. |
| `min_idle` | integer | `[pool_mode] min_idle`: idle connections kept ready per recently used identity (pooled modes). |
| `max_total_idle` | integer | `[limits] max_total_idle_backend_conns`: idle connections kept across all identities. |
| `idle_timeout_secs` | integer, seconds | `[pool_mode] idle_timeout_secs`. |
| `acquire_timeout_secs` | integer, seconds | `[pool_mode] acquire_timeout_secs`: the overall deadline on opening a connection for a session (0 = none). |
| `prepared_statement_mode` | string | The prepared-statement mode in effect: `named`, `track` or `disable`. |
| `min_connections`, `max_connections` | integer | `[pool] min_connections` (0 = none) and `max_connections` (0 = unlimited). |
| `test_on_acquire` | boolean | `[pool] test_on_acquire`. |
| `effective_idle_timeout_secs`, `effective_max_lifetime_secs` | integer, seconds | The idle TTL and max lifetime in effect: the smaller non-zero of the `[pool]` and `[pool_mode]` keys (0 = none). |
| `idle_pool` | object, nullable | The data-path pool of parked, authenticated backend connections (transaction and statement mode); `null` in session mode. `idle` (parked now), `reuses_total` (checkouts that reused one), `parked_total` (check-ins), `over_capacity_total` (check-ins refused at an idle cap), `stale_evicted_total` (found dead at checkout), `reaped_total` (closed by the idle reaper), `resets_skipped_total` (parked without the reset query because provably clean: `skip_clean_reset`, or a connection leased only to prove its settings for a cache hit), `capacity_evictions_total` (closed to make room on a backend at `max_connections`), `lifetime_expired_total` (closed for outliving the max lifetime), `acquire_timeouts_total` (requests refused at `acquire_timeout_secs`), `stale_lease_redials_total` (unprobed leases replaced after a failed first write), `topped_up_total` / `topup_failures_total` (connections opened ahead of use, and failed such dials), `handed_over_total` (released connections closed instead of parked so a session waiting for their node's or tenant's slot got it). |

Version 1 has no per-(user, database) breakdown: the proxy keeps no counters by pool
identity. Per-node connection counts are `nodes.items[].backend_connections`.

**`sessions`**: always enabled. From `/sessions` and `/metrics`.

| Field | Type | Description |
|-------|------|-------------|
| `active` | integer | Client sessions registered now (`/sessions`). |
| `connections_open` | integer | Client connections open now: accepted minus closed, including ones still in startup or waiting for admission. |
| `waiting_admission` | integer | Connections waiting now for a slot at `[limits] max_client_connections` or at their tenant's cap. |
| `accepted_total` | counter | Client connections accepted. |
| `closed_total` | counter | Client connections closed. |
| `rejected_total` | counter | Connections refused at `max_client_connections` (also counted in `accepted_total` and `closed_total`). |
| `admission_waited_total` | counter | Admissions that waited for a slot. |
| `admission_timeouts_total` | counter | Waits that expired (a subset of `rejected_total`). |
| `startup_waits_total` | counter | Startups that waited for an eligible node (`[limits] startup_node_wait_ms`). |
| `startup_wait_timeouts_total` | counter | Those waits that expired (refused with 08006). |

**`traffic`**: always enabled. From `/metrics`.

| Field | Type | Description |
|-------|------|-------------|
| `queries_total` | counter | Queries processed. |
| `bytes_received_total` | counter, bytes | Received from clients. |
| `bytes_sent_total` | counter, bytes | Sent to clients. |
| `reads_offloaded_total` | counter | Requests served by a standby under `[load_balancer] standby_reads`. |
| `read_mirror_failures_total` | counter | Offloaded reads served by the primary because the standby connection could not be opened or could not take the session's settings. |

**`cache`**: the query-result cache, from `/metrics` `query_cache` and the server
counters. Disabled without the `query-cache` feature or with `[cache] enabled = false`.

| Field | Type | Description |
|-------|------|-------------|
| `tiers` | object | `l1`, `l2` and `l3`, each with `entries` (now), `bytes` (retained now), `hits_total` and `evictions_total`. L1 sums every connection's cache; L3 is the semantic tier (zeros while it is off). |
| `misses_total` | counter | Lookups no tier answered. A miss is counted once per lookup, not per tier. |
| `skips_total` | counter | Lookups skipped by a cache hint. |
| `puts_total` | counter | Results stored. |
| `invalidations_total` | counter | Invalidation operations. |
| `tables_invalidated_total` | counter | Tables those operations named. |
| `clears_total` | counter | Whole-cache clears. |
| `stale_rejected_total` | counter | Hits refused because a table they read was written since the fetch. |
| `fills_raced_total` | counter | Fills not stored because a write raced their backend fetch. |
| `unseen_write_invalidations_total` | counter | Whole-cache invalidations for a statement the journal capture could not see. |
| `refresh_hint_total` | counter | Reads hinted `cache_refresh`. |
| `compression_saved_bytes` | integer, bytes | Bytes L2 compression saves on the entries L2 holds now. |
| `refresh_ahead` | object | `claims_total`, `completed_total`, `abandoned_total`; zeros while `[cache] refresh_ahead_ratio = 0`. |
| `single_flight` | object | Cold-miss coalescing counters (`[cache] single_flight`): `collapsed_total`, `timeouts_total`, `unfilled_total`. |
| `dependencies` | object | Catalog dependency resolver counters (`[cache] dependency_resolution`): `resolutions_total`, `unsupported_total`, `failed_total`, `map_hits_total`, `map_misses_total`, `fills_dropped_total`, `opaque_total`, `unresolvable_total`, `unsupported_reads_total`, `overflow_total`, `changes_total`, `evictions_total`. |
| `not_cached` | object | Cacheable reads kept out of the cache: `oversize_total` (response over `max_cacheable_response_bytes`, not stored), `excluded_total` (`exclude_tables`), `catalog_total` (may name a system catalog), `time_travel_total` (an `AS OF` / `VERSIONS BETWEEN` comment), `ambiguous_text_total` (text PostgreSQL and HeliosDB-Nano/Lite may read differently). The last four are not looked up either. |
| `heatmap` | object | Disabled while `[cache] heatmap_enabled = false`. Otherwise a summary of `GET /api/cache/heatmap` without per-table data: `window_secs`, `bucket_secs`, `max_tables`, `tables_tracked`, `tables_in_window`, `recommendations` (how many), `untracked_misses` and `invalidate_all` (in the window), `overflow_total`. |

**`tenants`**: from `/metrics` `tenant_slots`, `tenant_budgets` and `tenant_pools`.
Disabled while `[multi_tenancy] enabled = false`.

| Field | Type | Description |
|-------|------|-------------|
| `count`, `truncated`, `items` | | As for `nodes`, by tenant name. Only tenants with a client cap, an active-query cap, a replay-byte budget or pool settings of their own are listed: the proxy keeps no counters for the others. |

Per tenant:

| Field | Type | Description |
|-------|------|-------------|
| `tenant` | string | Tenant id. |
| `sessions` | object, nullable | The client cap (`max_clients_per_tenant` / `tenant_max_clients`), `null` without one: `limit`, `active` (sessions holding a slot now), `waiting` (now), `waits_total`, `refusals_total` (53300). |
| `queries` | object, nullable | The active-query cap (`max_active_queries_per_tenant` / `tenant_max_active_queries`), `null` without one: `limit`, `active` (permits held now), `idle` (holders idle now), `waiting` (now), `admitted_total`, `waits_total`, `refusals_total` (53300), `wait_cancels_total`, `idle_permit_timeouts_total`. |
| `replay` | object, nullable | The replay-byte budget (`max_replay_bytes_per_tenant` / `tenant_max_replay_bytes`), `null` without one: `byte_limit`, `bytes` (held now), `refusals_total` (transactions marked non-replayable). |
| `pool` | object, nullable | The tenant's own pool (`pool_max_idle` / `pool_max_connections`), `null` without one: `limit` (`pool_max_connections`, `null` without it), `in_use` (connections holding its slots now, `null` without a cap), `waiting` (now), `waits_total`, `refusals_total` (53300), `dials_total` (connections opened for its sessions), `checkouts_total` (parked connections they borrowed). |

**`rate_limit`**: disabled without the `rate-limiting` feature or with
`[rate_limit] enabled = false`.

| Field | Type | Description |
|-------|------|-------------|
| `key_by` | string | `[rate_limit] key_by`: `user`, `client_ip`, `database`, `tenant` or `global`. |
| `default_qps`, `default_burst` | integer | Active default QPS and burst capacity per bucket. |
| `max_concurrent` | integer | `[rate_limit] max_concurrent`, the in-flight cap per bucket; `0` = none. |
| `on_limit` | string | Active exceeded action: `reject`, `queue`, or `throttle`. |
| `cost_estimation` | boolean | Whether single-pass SQL cost estimation is enabled. |
| `concurrency_refused_total` | counter | Requests refused with 53400 at `max_concurrent`. |
| `tracked_keys`, `waiting`, `overflow_requests_total`, `decisions_total` | nullable | Live bucket count, queued waiters, overflow-bucket requests, and decision counters by outcome (`allowed`, `queued`, `throttled`, `warned`, `refused`, `paced`, `cancelled`); `null` when no limiter instance is attached. |

**`transaction_replay`**: from `/metrics`. Disabled while `tr_enabled = false`.

| Field | Type | Description |
|-------|------|-------------|
| `mode` | string | The effective `tr_mode`: `session`, `select`, `transaction` or `none`. |
| `failovers_total`, `statements_reexecuted_total`, `transactions_replayed_total`, `replay_failures_total`, `unknown_outcome_errors_total`, `replay_cap_exceeded_total`, `session_set_cap_exceeded_total`, `session_set_untracked_total` | counter | The in-session replay counters, as the `/metrics` `tr_*_total` fields. |
| `refusals_total` | object, nullable | Backend faults replay did not transparently continue, by reason: `outcome_unknown`, `not_replayable`, `cap_exceeded`, `diverged`, `deadline`, `backend_unavailable` (as `heliosdb_proxy_tr_replay_refusals_total`). `null` when the latency histograms are not attached (library use). |
| `journal` | object | The recovery journal (TR-07): `committed_total`, `rolled_back_total`, `statements_total`. |

**`gateways`**: always enabled. `http`, `graphql` and `mcp` are each disabled while that
gateway is off (`[http_gateway] enabled`; `[graphql_gateway] enabled` with the
`graphql-gateway` feature; `[mcp] enabled`).

| Field | Type | Description |
|-------|------|-------------|
| `pool` | object, nullable | The gateway's backend pool, `null` when not attached (library use): `idle` (now), `reuses_total`, `misses_total` (fresh dials), `discards_total`. The gateways count no requests as such; `reuses_total + misses_total` is the number of backend checkouts. |
| `results_refused_total` | counter | `http` and `graphql` only: requests refused at `max_result_rows` / `max_result_bytes`. |
| `results_truncated_total` | counter | `mcp` only: tool results cut at `[mcp] max_result_rows` / `max_result_bytes`. |
| `write_invalidations_total` | counter, nullable | Statements through the gateway that retired cached reads (C-02); `null` without the `query-cache` feature. |
| `tool_cache` | object | `mcp` only: the MCP tool-result cache. Disabled without the `query-cache` feature or while `[mcp] tool_cache_enabled = false`. Otherwise `entries`, `bytes` and `owners` (now), `hits_total` and `misses_total` (all tools), `stores_total`, `stale_rejected_total`, `expired_total`, `fills_raced_total`, `evictions_total` (per-owner and global). Per-owner usage is `GET /api/mcp/cache`. |

**`switchover`**: enabled when the switchover hold gate is attached (`[switchover]`).

| Field | Type | Description |
|-------|------|-------------|
| `state` | string | `"passthrough"` (no hold) or `"holding"`. |
| `reason` | string, nullable | Reason for an active hold (`"manual"`, `"cutover"`, `"promotion"`, `"leader_lost"`), or `null` without a hold. |
| `held_for_ms` | integer, nullable | Milliseconds the current hold has been active (`null` without a hold). |
| `held_requests`, `max_hold_ms`, `max_held_requests` | integer | Waiters held now, and the configured bounds. |
| `holds_total`, `held_total`, `hold_timeouts_total`, `hold_refused_total`, `forced_releases_total` | counter | Since start: holds, requests held, held requests answered `57P03` because the hold outlasted `write_timeout_secs`, requests refused with `53400` because `max_held_requests` were waiting, and holds ended by `max_hold_ms`. |

**`batch`**: disabled while `[batch] enabled = false`.

| Field | Type | Description |
|-------|------|-------------|
| `open_batches` | integer | Micro-batches collecting rows right now. |
| `members_total`, `committed_total`, `coalesced_total`, `unknown_outcome_total` | counter | Single-row inserts admitted, committed batches, rows coalesced into multi-row statements, and transport-fault `08007` batches. |

**`circuit_breaker`**: disabled without the `circuit-breaker` feature or while `[circuit_breaker] enabled = false`.

| Field | Type | Description |
|-------|------|-------------|
| `failure_threshold`, `failure_window_secs`, `open_secs` | integer | Default breaker thresholds. |
| `adaptive_threshold` | boolean | `[circuit_breaker] adaptive_enabled`. |
| `open_nodes`, `half_open_nodes` | integer | Nodes currently `open` or `half_open`. |
| `opens_total`, `fast_fails_total` | counter | Total circuit opens and fast-failed requests across all nodes. |

**`analytics`**: disabled without the `query-analytics` feature or while `[analytics] enabled = false`.

| Field | Type | Description |
|-------|------|-------------|
| `expose_query_text` | boolean | `[analytics] expose_query_text`. |
| `slow_query_ms`, `fingerprints_tracked` | integer | Effective slow-query threshold (ms) and distinct fingerprints currently tracked. |
| `queries_total`, `errors_total`, `slow_queries_total`, `dropped_total` | counter | Queries recorded, query errors, slow queries, and events shed by `queue_capacity`. |
| `pattern_alerts_total` | object | Pattern alerts by kind (`n_plus_one`, `burst`). |

**`auth`**: disabled without the `auth-proxy` feature or while `[auth] mode` is `passthrough` / `scram`.

| Field | Type | Description |
|-------|------|-------------|
| `mode`, `tenant_binding` | string | Active identity mode (`jwt`, `oauth`, `api_key`, `ldap`, `cert`) and `[auth] tenant_binding`. |
| `require_tls`, `allow_loopback_plaintext` | boolean | TLS enforcement flags. |
| `attempts_total`, `successes_total`, `rejections_total`, `refused_total`, `cache_hits_total`, `provider_errors_total`, `tls_required_total`, `protocol_errors_total`, `jwks_refreshes_total`, `jwks_refresh_failures_total`, `api_key_reloads_total`, `api_key_reload_failures_total` | counter | Authentication attempts, verified logins, rejections, refusals, SHA-256 credential-cache hits, provider errors, and JWKS/API-key refresh counters. |

**`schema_routing`**: disabled without the `schema-routing` feature or while `[schema_routing] enabled = false`.

| Field | Type | Description |
|-------|------|-------------|
| `tables` | integer | Known table workload entries (discovered + static). |
| `discovery_enabled`, `backend_unsupported` | boolean | Whether catalog discovery is enabled and whether the backend lacked PostgreSQL catalog tables. |
| `analytics_decisions_total`, `vector_decisions_total`, `preferred_decisions_total`, `rule_decisions_total`, `ddl_signals_total`, `refreshes_ok_total`, `refreshes_failed_total`, `refreshes_unsupported_total` | counter | Routing decisions by class and catalog refresh outcomes. |

---

## SQL Execution & Route Explain API

### POST /api/sql

Execute a SQL query through the proxy with transparent write routing (TWR): writes go to the primary, reads are load-balanced across healthy standby/replica nodes. The proxy forwards to the backend's HTTP SQL API and returns the result plus routing metadata.

```bash
curl -X POST -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"query": "SELECT * FROM users LIMIT 10"}' \
  http://localhost:9090/api/sql
```

```json
{
  "query_type": "read",
  "routed_to": "db-standby-1.internal:5432",
  "node_role": "standby",
  "result": { "columns": ["id","name"], "rows": [[1,"Alice"]], "row_count": 1 }
}
```

**Request body**

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `query` | string | yes | SQL to execute. |
| `params` | array | no | Parameters (reserved for prepared-statement support). |

**Write classification** — routed to the primary when the statement starts with: `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `UPSERT`, `CREATE`, `ALTER`, `DROP`, `TRUNCATE`, `GRANT`, `REVOKE`, `VACUUM`, `REINDEX`, `BEGIN`, `COMMIT`, `ROLLBACK`, `SAVEPOINT`. Everything else (chiefly `SELECT`) is a read. `node_role` is reported as `primary` / `standby` / `replica`.

**Error responses** include `{"error":"No healthy primary node available"}` and `{"error":"Empty query"}`.

### POST /api/route/explain

Compute the proxy's full routing, hint, schema/vector classification, causal LSN, cache-eligibility, and circuit-breaker decision for a SQL statement **without opening or touching any backend connection** (the HTTP counterpart of `EXPLAIN (HELIOS) <sql>` on the PG-wire listener and `explain_route` on MCP).

```bash
curl -X POST -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"sql": "SELECT * FROM embeddings ORDER BY vec <=> $1 LIMIT 10", "tenant": "acme", "min_lsn": "0/16B3748"}' \
  http://localhost:9090/api/route/explain
```

Optional request fields alongside `"sql"` (or `"query"`): `"tenant"`, `"user"`, `"database"`, `"in_transaction"` (bool), and `"min_lsn"` (PostgreSQL LSN string `"X/Y"` or integer).

---

## Observability & Diagnostics (feature-gated)

### GET /plugins

Loaded WASM plugins in dispatch order (the order of their file names) — name, version, description, hooks, state, invocation and error counts, the file each was loaded from (`path`) and the SHA-256 of its module (`sha256`). Returns `503 {"error":"plugin manager not attached"}` when the proxy runs without a plugin manager, and `503 {"error":"wasm-plugins feature not compiled in"}` in a build without `--features wasm-plugins`.

### GET /plugins/files

Every `.wasm` / `.tar.gz` file of `[plugins] plugin_dir`, as of the latest rescan, with its state:

| `state` | Fields | Meaning |
|---|---|---|
| `loaded` | `plugin` | Its current version is the loaded plugin. |
| `stale` | `plugin`, `error` | It changed and the new version failed; the plugin keeps running the version loaded before. |
| `shadowed` | `plugin`, `provided_by` | It declares a plugin another file provides (a `.tar.gz` before a bare `.wasm`, then file-name order). |
| `failed` | `error` | No plugin is loaded from it (unreadable, bad signature, refused module, `max_plugins` reached). |
| `pending` | | It changed within `hot_reload_debounce_ms`; not acted on yet. |

```json
[
  {"path": "/etc/heliosproxy/plugins/10-guard.tar.gz", "state": "loaded", "plugin": "guard"},
  {"path": "/etc/heliosproxy/plugins/20-router.wasm", "state": "failed",
   "error": "Signature verification failed: ... requires a sidecar .sig file (trust root active)"}
]
```

Same `503` answers as `GET /plugins`.

### POST /plugins/reload

Rescan the plugin directory now, as a SIGHUP does (changes count as settled at once), and report what changed: `200 {"loaded": [...], "updated": [...], "unloaded": [...], "failed": [{"path", "error"}]}`. A plugin whose new version failed keeps running its previous one. Same `503` answers as `GET /plugins`. See "Loading, reloading and the plugin directory" in `docs/configuration.md`.

### /admin/kv/{plugin}/{key} — plugin runtime KV

Read, write, delete, and list a loaded plugin's key-value state — the same per-plugin namespace the plugin sees through its `kv_get` / `kv_set` host imports. Operators use it to push runtime config (budgets, region maps, mask rules, allowlists) without restarting the proxy. All four verbs sit behind the normal admin bearer gate.

| Method | Path | Behavior |
|--------|------|----------|
| `GET` | `/admin/kv/{plugin}/{key}` | `200 {"plugin","key","value"}`, or `404 {"error":"key not found"}` |
| `GET` | `/admin/kv/{plugin}/` | `200 {"plugin","keys":[...]}` — the trailing slash lists the namespace; an optional `?prefix=` filters the listing |
| `PUT` | `/admin/kv/{plugin}/{key}` | `200 {"ok":true}`, or `413` when a cap is exceeded |
| `DELETE` | `/admin/kv/{plugin}/{key}` | `200 {"ok":true}` — idempotent (200 even when the key is absent); deleting a namespace's last key frees its slot |

- **`{key}` may contain `/`.** The first path segment after `/admin/kv/` is the plugin name; everything after it is the key. Any query string is stripped before the split, so `?…` never leaks into a key or plugin name; on a list request `?prefix=<p>` (percent-decoded) filters the returned keys.
- **Values are UTF-8 text.** PUT bodies are decoded with `String::from_utf8_lossy` (the admin body limit still applies), and GET returns the value as a JSON string. Store binary blobs base64-encoded.
- **Caps** guard against runaway writes; all four are tunable in `[plugins]` and `0` means unlimited. `kv_max_value_bytes` (default 65536) bounds a single key's OR value's length; `kv_max_keys_per_plugin` (default 1024) bounds the distinct keys per namespace; `kv_max_plugins` (default 256) bounds how many `<plugin>` namespaces can exist at once (so a token-holder cannot exhaust memory by writing to unboundedly-many namespace names); and `kv_max_total_bytes` (default 67108864 / 64 MiB) bounds the TOTAL retained size across all namespaces (each entry's key + value bytes plus each live namespace's name bytes) — the single backstop that keeps the whole store within a survivable ceiling regardless of the per-axis product `kv_max_plugins × kv_max_keys_per_plugin × kv_max_value_bytes` (which can otherwise reach tens of GiB). Overwriting an existing key never trips the key-count cap, and writing to an already-present namespace never trips the namespace cap. A PUT that would exceed a cap returns `413` (`{"error":"kv_max_value_bytes exceeded"}` for an oversized body, or `{"error":"kv_max_value_bytes, kv_max_keys_per_plugin, kv_max_plugins, or kv_max_total_bytes exceeded"}`).
- **Keys containing `?` are not addressable here.** The query string is stripped before the plugin/key split (that is what lets `?prefix=` filter a listing), so a key that itself contains `?` — a plugin can create one through `kv_set` — cannot be read or deleted through this endpoint: the strip eats everything from the first `?`, and path segments are not percent-decoded, so `%3F` does not reach it either. Such a key still appears in the trailing-slash listing. Avoid `?` in KV keys.
- **`400`** on a malformed path (`/admin/kv/{plugin}` with no key segment) or an empty `{plugin}` segment (`/admin/kv//{key}`).
- **`405`** on an unsupported method.
- **`503 {"error":"plugin runtime not enabled"}`** when no plugin manager is attached (plugins disabled in config).
- **`501 {"error":"proxy built without the wasm-plugins feature"}`** in a build without `--features wasm-plugins` — note this is `501`, not the `503` other feature-gated routes use, because the entire KV subsystem is absent from the binary.

```bash
curl -H "Authorization: Bearer $ADMIN_TOKEN" -X PUT \
  http://localhost:9090/admin/kv/helios-plugin-cost-governor/tenant:tenant-a:budget \
  --data-raw '{"minute":1.0,"hour":10.0,"day":100.0}'
curl -H "Authorization: Bearer $ADMIN_TOKEN" \
  http://localhost:9090/admin/kv/helios-plugin-cost-governor/tenant:tenant-a:budget
# {"plugin":"helios-plugin-cost-governor","key":"tenant:tenant-a:budget","value":"{\"minute\":1.0,\"hour\":10.0,\"day\":100.0}"}
```

### GET /anomalies

Recent events from the in-process anomaly detector (SQL-injection heuristics, auth bursts, rate spikes, novel query shapes), newest-first. Optional `?limit=N` clamps the response (default 100). **`503` unless built with `--features anomaly-detection`.**

```bash
curl -H "Authorization: Bearer $ADMIN_TOKEN" "http://localhost:9090/anomalies?limit=20"
```

### GET /analytics (alias /api/analytics) and sub-views

Query analytics views (`--features query-analytics`, `[analytics] enabled = true`; `503` otherwise):

- **`GET /api/analytics?order_by=calls|total_time|avg_time|errors|p99|rows&limit=50`** (alias `/analytics`) — top query fingerprints (`fingerprint`, `normalized`, `calls`, `total_ms`, `avg_ms`, `p99_ms`, `rows`, `errors`), `slow_query_count`, and `analytics_dropped_total`.
- **`GET /api/analytics/slow?limit=50`** (alias `/analytics/slow`) — recent slow-query ring buffer, newest-first (`timestamp_ms`, `duration_ms`, `query`, `fingerprint`, `user`, `database`, `client_ip`, `node`, `rows`, `error`); `query` is the normalized statement unless `[analytics] expose_query_text = true`.
- **`GET /api/analytics/patterns?kind=n_plus_one|burst&limit=100`** (alias `/analytics/patterns`) — active N+1 and query-burst pattern alerts, newest-first.
- **`GET /api/analytics/intents`** (alias `/analytics/intents`) — statement counts grouped by verb and workload intent.

```bash
curl -H "Authorization: Bearer $ADMIN_TOKEN" "http://localhost:9090/api/analytics?order_by=p99&limit=20"
curl -H "Authorization: Bearer $ADMIN_TOKEN" "http://localhost:9090/api/analytics/slow?limit=20"
curl -H "Authorization: Bearer $ADMIN_TOKEN" "http://localhost:9090/api/analytics/patterns"
curl -H "Authorization: Bearer $ADMIN_TOKEN" "http://localhost:9090/api/analytics/intents"
```

### GET /api/rate_limit

Inspect active rate-limiter settings, bucket count (`tracked_keys` / `max_buckets`), queued waiters, overflow requests, and decision counters (`allowed`, `queued`, `throttled`, `warned`, `refused`, `paced`, `cancelled`), or pass `?key=<scope>` (`user:<name>`, `ip:<addr>`, `db:<db>`, `tenant:<id>`, `global`) to inspect a single bucket's tokens, sliding window, in-flight requests, and decisions. **`503` unless built with `--features rate-limiting` and `[rate_limit] enabled = true`.**

```bash
curl -H "Authorization: Bearer $ADMIN_TOKEN" http://localhost:9090/api/rate_limit
curl -H "Authorization: Bearer $ADMIN_TOKEN" "http://localhost:9090/api/rate_limit?key=tenant:acme"
```

### GET /api/schema_routing, POST /api/schema_routing/{analyze,refresh}

Inspect and exercise schema and vector routing (`--features schema-routing`, `[schema_routing] enabled = true`; hyphenated `/api/schema-routing*` aliases are also wired):

- **`GET /api/schema_routing`** (alias `/api/schema_routing/tables`) — discovered and configured table workloads, vector columns/indexes, node tags, and routing rules.
- **`POST /api/schema_routing/analyze`** (`{"sql": "SELECT ..."}`) — classify a statement's workload (`oltp`, `olap`, `vector`, …) and target node without executing it.
- **`POST /api/schema_routing/refresh`** — run an immediate catalog discovery pass against the backend.

```bash
curl -H "Authorization: Bearer $ADMIN_TOKEN" http://localhost:9090/api/schema_routing
curl -X POST -H "Authorization: Bearer $ADMIN_TOKEN" -H "Content-Type: application/json" \
  -d '{"sql":"SELECT id FROM embeddings ORDER BY vec <-> $1 LIMIT 5"}' \
  http://localhost:9090/api/schema_routing/analyze
curl -X POST -H "Authorization: Bearer $ADMIN_TOKEN" http://localhost:9090/api/schema_routing/refresh
```

### GET /api/mcp/cache

The MCP gateway's tool-result cache ([configuration.md → MCP tool-result
cache](configuration.md#mcp-tool-result-cache)): the counters also on `/metrics`
(`hits` and `misses` by tool, `stores`, `stale_rejected`, `expired`, `fills_raced`,
`skipped` by reason, `evictions` by scope), the totals (`entries`, `retained_bytes`,
`owners`), and `owners_usage`, one `{"principal", "tenant", "entries", "bytes"}` per owner,
ordered by principal then tenant. It names principals and tenants, which the metrics do
not. While `[mcp] tool_cache_enabled` is off the answer is **`200 {"enabled": false,
"reason": "…"}`**. **`503` unless built with `--features query-cache`.**

```bash
curl -H "Authorization: Bearer $ADMIN_TOKEN" http://localhost:9090/api/mcp/cache
```

### POST /api/mcp/cache/clear

Drop tool-cache entries after a write the proxy did not see (a direct connection,
another proxy instance). No body or `{}` clears everything; `{"principal": "etl-agent"}`,
`{"tenant": "acme"}` or both clear only the owners they select. Answers
`{"cleared": N}`; `400` for a body that is not such an object, **`503`** while the cache is
off or the build lacks `query-cache`.

```bash
curl -X POST -H "Authorization: Bearer $ADMIN_TOKEN" -d '{"principal":"etl-agent"}' \
  http://localhost:9090/api/mcp/cache/clear
```

### GET /api/cache/heatmap

The query cache's per-table heatmap over its window (`[cache] heatmap_bucket_secs ×
heatmap_buckets`, 24 h by default), hottest table first, with recommendations that each
name a real config key (`key` is its dotted path). What every field counts, and the
rules behind the recommendations, are in
[configuration.md → Cache heatmap](configuration.md#cache-heatmap). A table with nothing
left in the window is not listed (`tables_tracked` still counts it until a full set drops
it). Per-table retained bytes are not reported: the cache keeps no per-table byte count
(`stored_bytes` is what was stored in the window).

While the query cache (`[cache] enabled`) or its heatmap (`[cache] heatmap_enabled`) is
off the answer is **`200 {"enabled": false, "reason": "…"}`**, never 404, so a dashboard
can poll it either way. **`503` unless built with `--features query-cache`.**

```bash
curl -H "Authorization: Bearer $ADMIN_TOKEN" http://localhost:9090/api/cache/heatmap
```

```json
{
  "enabled": true,
  "window_secs": 86400,
  "bucket_secs": 300,
  "buckets": 288,
  "max_tables": 1024,
  "min_samples": 100,
  "tables_tracked": 2,
  "overflow": 0,
  "untracked_misses": 2,
  "invalidate_all": 0,
  "tables": [
    { "table": "fx_rates", "hits": 840, "misses": 410, "expired": 362, "stores": 410,
      "stored_bytes": 98400, "invalidations": 0, "stale_rejected": 0, "fills_raced": 0,
      "hit_ratio": 0.672, "temperature": "hot", "last_access_secs_ago": 3 },
    { "table": "orders", "hits": 61, "misses": 380, "expired": 4, "stores": 352,
      "stored_bytes": 1441792, "invalidations": 377, "stale_rejected": 290, "fills_raced": 28,
      "hit_ratio": 0.1383, "temperature": "cold", "last_access_secs_ago": 0 }
  ],
  "recommendations": [
    { "table": "fx_rates", "key": "cache.tables.ttl_secs", "action": "raise",
      "reason": "362 of its 410 misses in the last 86400 s found the entry expired (its [[cache.tables]] ttl_secs = 10): a longer TTL would have served them unless a write retired them first" },
    { "table": "orders", "key": "cache.exclude_tables", "action": "add",
      "reason": "377 invalidations against 61 hits in the last 86400 s: writes retire its entries faster than reads reuse them" }
  ]
}
```

---

## HA / Time-Travel

### POST /api/replay

Replay journaled history against a target backend (typically a staging DB) — for
failover validation, hydrating staging from prod, or forensics. Body is a
`ReplayRequestBody`. **`503 {"error":"transaction replay disabled (tr_enabled = false)"}`**
when TR is disabled at runtime; Transaction Replay ships in the default build.

Body fields: `from` / `to` (RFC 3339), `target_host`, `target_port`, optional
`target_user` / `target_password` / `target_database`, optional `mode`, and (for
`committed_history`) optional `after_commit_seq`.

`mode` selects one of two replays (TR-07); any other value is `400`:

| `mode` | What is replayed | Order | On failure |
|---|---|---|---|
| omitted / `"time_window"` | The statement text of every **committed** transaction whose statements fall in `[from, to]` | timestamp order, flattened across transactions, each statement independent | continues; `partial: true`, first error reported |
| `"committed_history"` | Every transaction whose **commit** was observed in `[from, to]` (and `commit_seq > after_commit_seq`) | commit order, one transaction at a time, each in its own `BEGIN … COMMIT` on one connection, parameters re-sent in their captured format | rolls that transaction back and **stops**; `partial: true`, `stopped_at` says where |

Committed-history replay never leaves a partial transaction on the target: a transaction
the journal could not capture completely (a `COPY … FROM STDIN`, an `EXECUTE` of a
session-scoped prepared statement, in builds with a result cache (`query-cache` or
`edge-proxy`) a statement whose leading comment the backends end in
different places (`/* a /* b */ …`, or `/* it's */ …` before a later `;`, which
HeliosDB-Lite's comment-blind splitter reads as the start of a literal; a leading
sqlcommenter tag whose quotes all close is no such comment), a statement whose text is not
UTF-8, a statement whose first word
holds a non-ASCII character other than a space (HeliosDB-Lite runs `ınsert …` as an
INSERT), a statement over `[journal] max_statement_bytes`, a per-transaction cap) is
refused before it starts. `last_commit_seq` in the response is the
resume point for the next call. A window that needs transactions which are no longer in
memory (evicted by a cap or a tenant's budget, deleted from disk, or missing) is refused with
HTTP 500 before anything runs, and the error names the commit sequence to set
`after_commit_seq` to. `time_window` does not check this.

Both modes send the statements of every database and user that the proxy served in the window
to the one target database. `SET` statements of a session, such as `SET search_path`, are not in
the journal and are not replayed.

```json
{
  "mode": "committed_history",
  "transactions_replayed": 12,
  "statements_replayed": 41,
  "transactions_selected": 15,
  "last_commit_seq": 1042,
  "partial": true,
  "deadline_exceeded": false,
  "stopped_at": { "tx_id": "…", "commit_seq": 1043, "sequence": 2,
                  "error": "duplicate key value violates unique constraint" },
  "elapsed_ms": 813,
  "from": 1756684800,
  "to": 1756771200,
  "coverage": {
    "retained_transactions": 3,
    "retained_entries": 7,
    "retained_bytes": 512,
    "max_journals": 50000,
    "committed_transactions": 1042,
    "committed_entries": 3901,
    "committed_bytes": 1048576,
    "max_committed_transactions": 50000,
    "max_committed_bytes": 268435456,
    "commit_seq_high": 1042,
    "dropped_transactions": 0,
    "survives_restart": true,
    "transaction_boundaries": true,
    "parameter_values": true,
    "outcomes": true
  }
}
```

A `time_window` response keeps its previous shape (`statements_replayed`, `failures`,
`partial`, `deadline_exceeded`, `first_error`) plus the same `coverage` block.

What the journal contains (TR-07): real transactions as the backend reported them. On
both the simple and the extended protocol, every data-changing statement the backend
completed is journaled with its `CommandComplete` tag, the extended-protocol `Bind`
parameter values byte for byte with their text/binary format and the declared type OIDs,
the source identity (client address, user, database, backend, tenant) and — once the
backend answered `COMMIT` — a global commit sequence. Rejected statements, rolled-back
transactions, work undone by `ROLLBACK TO SAVEPOINT` and two-phase transactions never
enter committed history. Reads are not journaled, so a read with side effects (`nextval`,
`set_config`, a volatile function) is not reproduced. `survives_restart` is true when
`[journal] dir` is configured (see [configuration.md](configuration.md#recovery-journal-journal)).
The commit order is the order this proxy observed the commit responses, which is a total
order over everything routed through it but not necessarily the backend's WAL order for
commits that raced on different sessions.

### POST /api/shadow

Run a query against a source **and** a shadow backend in parallel and diff the results — used for major-version-upgrade validation, schema-migration canaries, and replica-drift detection. Body is a `ShadowRequestBody`. Available in the default build (not gated by `tr_enabled`).

The two sides now execute **concurrently**: the shadow runs in its own task and connection while the primary is awaited, so its latency overlaps instead of adding to the request (O-03). Two optional body fields bound the comparison: `max_rows` (default `10000`) and `max_bytes` (default 16 MiB). A result over either ceiling is returned with `"budget_exceeded": true` and is deliberately **not** certified clean (`"is_clean": false`) even when counts and digests match. The comparison is an order-independent digest and retains no copy of either result set beyond what the backend client materialises.

---

## Edge / Geo Mode (feature `edge-proxy`)

All edge routes return `503 {"error":"edge-proxy feature not compiled in"}` in a build without `--features edge-proxy`.

### GET /api/edge

Home-side stats: registered edges and cross-region cache stats.

### POST /api/edge/register

Register an edge with the home proxy (ack-only compatibility path; the long-lived stream is `/subscribe`).

### POST /api/edge/invalidate

Broadcast a table-level invalidation to subscribed edges (last-write-wins TTL coherence). Handy for ops drills.

### GET /api/edge/subscribe

Long-lived **Server-Sent Events** stream of invalidations. Requires an `?edge_id=<id>` query parameter (optional `region`, `base_url`); a missing `edge_id` gets `400`. This route is intercepted before the normal one-shot dispatch (a `Content-Length`-framed JSON response cannot hold a stream open), but the bearer-token gate still applies — an unauthenticated subscribe gets the same `401`. Each write is bounded by `ADMIN_SSE_WRITE_TIMEOUT` (30 s) and a 15 s heartbeat keeps the connection permit from leaking.

```bash
curl -N -H "Authorization: Bearer $ADMIN_TOKEN" \
  "http://localhost:9090/api/edge/subscribe?edge_id=eu-west-1"
```

---

## Migration / Traffic Mirror

These routes are always compiled in but return `503 {"error":"traffic mirroring not enabled"}` unless a `[mirror]` migration is configured. Each path also accepts the non-`/api` spelling.

### GET /api/migration/status

Mirror lag/backlog/drop counters plus a `cutover_active` flag. `migration_ready` is
true only when `lag`, `dropped`, `errors` **and** `unmirrored` are all 0. A mirrored write whose
apply failed stays visible in both `errors` and `lag`, and blocks an unforced cutover.
`unmirrored` counts writes that the mirror did not take, for example those of prepared
statements. It does not see all of them: read the
[limits of the mirror](configuration.md#traffic-mirror-mirror).

### POST /api/migration/snapshot

Snapshot-bootstrap named tables from the source into the mirror. Body: `{"tables":["orders","users"]}` — an empty/missing `tables` array returns `400`. Response reports per-table rows copied and a `rows_copied` total.

### POST /api/migration/cutover

Promote the mirror target to primary — new connections and every later request of open ones go there, and statements are not mirrored any more. A transaction that is open on the old primary is split: stop the writers first. If the mirror is not `migration_ready` (backlog, drops, errors or writes that were not mirrored) the call returns `409` with the current status; pass `force=true` (query string or `{"force":true}` body) to override.

```bash
curl -X POST -H "Authorization: Bearer $ADMIN_TOKEN" \
  "http://localhost:9090/api/migration/cutover?force=true"
```

### POST /api/migration/cutover/rollback

Revert a cutover so new connections route to the original primary again.

---

## Branch Databases

Always compiled in; each returns `503 {"error":"branch databases not enabled"}` unless `[branch]` is configured.

```bash
# List
curl -H "Authorization: Bearer $ADMIN_TOKEN" http://localhost:9090/api/branch

# Create (base optional; defaults to the configured base database)
curl -X POST -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name":"feature-x","base":"main"}' \
  http://localhost:9090/api/branch

# Drop
curl -X DELETE -H "Authorization: Bearer $ADMIN_TOKEN" \
  "http://localhost:9090/api/branch?name=feature-x"
```

Creating without a `name` returns `400 {"error":"provide 'name'"}`; dropping without `?name=` returns `400 {"error":"provide ?name=<branch>"}`.

---

## Web UI

`GET /` and `GET /ui` serve an embedded admin dashboard (single HTML file compiled into the binary). The static shell is **token-exempt** — it is served even when `admin_token` is set, because the HTML itself carries no privileged data; every API call the dashboard makes (`/nodes`, `/metrics`, `/api/sql`, …) still goes through the bearer gate.

When `admin_token` is set, the dashboard handles auth entirely client-side:

- On first load, the first API call returns `401` and the page prompts **once** for the admin token (the same value as `admin_token` in `proxy.toml`).
- The token is kept in the tab's `sessionStorage` under the key `helios_admin_token` — it dies with the tab, is never written to disk, and never appears in the URL. A wrapped `window.fetch` injects `Authorization: Bearer <token>` into every request (a caller-supplied `Authorization` header still wins).
- A **token** button in the header bar clears the saved token and reloads, so a wrong token can be re-entered without closing the tab.

When `admin_token` is unset, the dashboard works with no prompt (rely on the loopback bind for protection).

---

## Error Handling

All JSON errors share the shape `{"error":"<description>"}`.

| Status | Meaning |
|--------|---------|
| `200` | Success. |
| `400` | Bad request (malformed input, missing required field/param). |
| `401` | Missing/invalid admin bearer token (only when `admin_token` is set). |
| `404` | Unknown node address, or an unrouted path. |
| `409` | Migration cutover blocked (mirror not `migration_ready`); retry with `force=true`. |
| `500` | Internal server error. |
| `503` | Not ready / no healthy backends, **or** a feature/subsystem is not compiled in / not enabled. |

---

## Usage Examples

### Liveness / readiness in a script

```bash
# Liveness — open path, no token needed
curl -sf http://localhost:9090/health >/dev/null && echo "alive"

# Readiness — open path, no token needed
if curl -sf http://localhost:9090/health/ready >/dev/null; then
  echo "ready"
else
  echo "NOT ready" >&2; exit 1
fi
```

### Drain a single backend for maintenance

```bash
NODE=db-standby-1.internal:5432
AUTH="Authorization: Bearer $ADMIN_TOKEN"

curl -X POST -H "$AUTH" "http://localhost:9090/nodes/$NODE/disable"

while true; do
  active=$(curl -s -H "$AUTH" http://localhost:9090/pools | \
    jq --arg n "$NODE" '.[] | select(.node == $n) | .active_connections')
  [ "$active" = "0" ] && break
  echo "waiting for $active connections to drain..."; sleep 5
done

# ...maintenance...
curl -X POST -H "$AUTH" "http://localhost:9090/nodes/$NODE/enable"
```

### Simulate primary unavailability

In static mode, with no other healthy configured primary, this drill makes
`currentPrimary` null at once and writes fail with `08006` after `write_timeout_secs`;
with a second configured `primary` that is healthy, writes move to it. Under an
authoritative provider the forced leader is dropped from routing and writes wait the
same way; the proxy does not promote. Restore the override when done. To test a
successful failover, separately arrange a fenced database promotion and let the
provider report it.

```bash
AUTH="Authorization: Bearer $ADMIN_TOKEN"
# Mark the primary unhealthy; promotion requires the database HA manager
curl -X POST -H "$AUTH" -H "Content-Type: application/json" \
  -d '{"action":"force_unhealthy","target_node":"db-primary.internal:5432"}' \
  http://localhost:9090/api/chaos

curl -s -H "$AUTH" http://localhost:9090/topology | jq '.currentPrimary'

# Restore when done
curl -X POST -H "$AUTH" -H "Content-Type: application/json" \
  -d '{"action":"reset"}' http://localhost:9090/api/chaos
```

### Prometheus scrape

```yaml
scrape_configs:
  - job_name: heliosproxy
    metrics_path: /metrics/prometheus
    authorization:                       # only when admin_token is set
      credentials_file: /etc/prometheus/heliosproxy.token
    static_configs:
      - targets: ["heliosproxy:9090"]
```

`/metrics/prometheus` answers with plain Prometheus text, which Prometheus reads without any conversion. Do not add `?format=json` to the scrape job: it wraps the text in a JSON `text` field.

---

## See Also

- [Architecture](architecture.md)
- [Configuration Reference](configuration.md)
- [Deployment Guides](deployment/)

---

## Automatic promotion status

`GET /api/promotion` reports the `[auto_promote]` loop: `enabled`, `state`
(`idle`, `primary_absent`, `promoting`, `cooldown`, `gave_up`),
`primary_absent_secs`, `attempts_this_outage`, `promotions_total`,
`last_attempt_at`, `last_target`, `last_result`, and `GET /api/promotion/{candidates,history}`. With the feature off it
returns `{"enabled": false, ...}`.

---

## Sharding, fleet and upgrades

- `GET /api/sharding/status` — active shard map version, shard epochs, handover ranges, in-doubt 2PC count, and query/fan-out totals.
- `POST /api/sharding/map` — push shard map updates directly or coordinate live slot range moves (`begin_handover` / `complete_move`).
- `GET /api/sharding/skew` — per-shard request counters, 16,384-slot counts, and max-to-median skew ratio.
- `GET /api/sharding/advisor` & `POST /api/sharding/what_if` — shard-key/colocation recommendations and candidate layout simulation (`docs/sharding.md`).
- `GET /api/fleet/status`, `POST /api/fleet/{promote_claim,invalidate}`, and `POST /api/admin/{drain,undrain,reload}` — multi-proxy fleet state, quorum voting, cache invalidation fan-out, draining, and live reload (`docs/fleet-and-ha.md`).
- `POST /api/upgrade/start`, `GET /api/upgrade`, `GET /api/upgrade/{id}`, `POST /api/upgrade/{id}/{tick,cancel}` — a PostgreSQL major-version upgrade by logical replication, advanced one step per `tick` (see [fleet-and-ha.md](fleet-and-ha.md#major-version-upgrades-apiupgrade)).

### GET /api/fleet/status

```json
{
  "enabled": true,
  "node_id": "proxy-1",
  "config_sha256": "9f2b0c…",
  "draining": false,
  "primary": "db-a:5432",
  "peers": ["http://10.0.0.12:9090", "http://10.0.0.13:9090"],
  "last_voted_term": 0,
  "quorum_size": 2,
  "session_migrate_sessions": 0
}
```

`config_sha256` is a digest of the running configuration, without the addresses, names and
passwords in which the proxies of a fleet may differ; `heliosdb-proxy cluster drift` compares
it. The digest covers every key a version knows, so compare only proxies of the same version.
`quorum_size` is the number of votes a promotion needs. `session_migrate_sessions` counts
the sessions recorded with `[fleet] session_migrate_enabled`, this proxy's own and those its
peers sent; it is `0` while that is off.

### POST /api/fleet/session_handoff

Experimental. A proxy that is drained with SIGUSR2 sends the identity of each of its sessions
(user, database, node) to this endpoint of its `[fleet] peers`, when
`[fleet] session_migrate_enabled = true` on both sides. Proxies call it, not operators. The
receiver keeps the entry until `session_migrate_token_ttl_secs` has passed. **Nothing is
restored to a client that reconnects**: see the
[fleet keys](configuration.md#fleet-keys).

| Status | Meaning |
|--------|---------|
| `200` | `{"accepted": true, "session_id": "…", "min_lsn": 0}`: the entry is kept. |
| `400` | `{"error": "…"}`: invalid JSON, `session_migrate_enabled` is off on this proxy, the signed token in the body is invalid or too old, or `session_migrate_max_sessions` entries are held already. |
| `401` | The request carries neither the admin bearer token nor a valid fleet signature. Proxies sign with the `[fleet]` secret (HMAC-SHA256) in the headers `X-Helios-Fleet-Timestamp` and `X-Helios-Fleet-Signature`; a signature is valid for 60 seconds, so the clocks of the proxies must agree. |
| `503` | The fleet coordinator is not running. |

---

## Database Engine Vitals & Live Hot Control Plane

### `GET /api/db/vitals`

Returns a read-only, single-flight TTL-cached (`[admin.db_vitals] cache_ttl_ms`, default `1000` ms) engine vitals snapshot across all enabled backend nodes (including shard nodes when `[sharding]` is enabled):
- `pg_stat_database`: live `commit_tps`, `rollback_tps`, `tup_read_per_sec`, `tup_write_per_sec`, `buffer_hit_ratio`, `deadlocks_total`, `temp_bytes_total`.
- `pg_stat_activity`: active, idle, `idle in transaction`, lock-waiting, and IO-waiting session counts, `max_query_age_ms`, plus top 15 active/blocked sessions (`pg_blocking_pids`, query text redacted unless `[analytics] expose_query_text = true`).
- `pg_stat_replication` / standby WAL receive-to-replay delta and checkpointer/bgwriter statistics.

Returns `503` when `[admin.db_vitals] enabled = false`. Opens zero backend connections when unpolled.

### `GET /api/admin/tune`, `POST /api/admin/tune`, `POST /api/admin/tune/undo`

Inspect and hot-patch runtime configuration parameters in-memory (ephemeral by default, `"persist": false`) or atomically persist touched keys to the running `proxy.toml` (`"persist": true`, preserving secrets and `${VAR}` placeholders), backed by a bounded 32-entry undo ring (`POST /api/admin/tune/undo`).

Supported `POST /api/admin/tune` keys:
- **Routing & HA:** `read_write_split`, `read_strategy`, `standby_reads`, `read_your_writes_ms`, `latency_threshold_ms`, `lag_routing_enabled`, `max_lag_bytes`, `ryw_window_ms`, `write_timeout_secs`, `tr_enabled`, `tr_mode`, `health_check_interval_secs`.
- **Rate Limiting & Tenancy:** `rate_limit_qps` (alias `rate_limit_default_qps`), `rate_limit_burst` (alias `rate_limit_default_burst`), `rate_limit_max_concurrent`, `rate_limit_on_limit` (alias `rate_limit_exceeded_action`; `reject` | `queue` | `throttle`), `tenant_caps` (aliases `tenant_quotas`, `tenants`: `[{id, max_clients, max_active_queries, max_replay_bytes, max_journal_bytes, cache_tier, rate_limit}]`).
- **Circuit Breaker:** `circuit_failure_threshold`, `circuit_open_secs`, `circuit_adaptive_enabled`, `circuit_adaptive_sigma`.
- **Cache & Analytics:** `max_cacheable_response_bytes`, `slow_query_ms`, `analytics_sample_rate`, `expose_query_text`.

### Per-Tenant Runtime Controls (`/api/tenants`)

All tenant control endpoints sit behind the admin Bearer token gate and use canonical JSON field names aligned with `proxy.toml` (accepting legacy aliases on input). When `[multi_tenancy] quota_state_path` is configured, runtime mutations are persisted atomically (`0600`, tmp+rename) and reloaded at startup.

- `GET /api/tenants` (alias `GET /api/admin/tenants`) — list all configured/overridden tenants with effective `max_clients`, `max_active_queries`, `max_replay_bytes`, `max_journal_bytes`, `cache_tier`, `rate_limit` (`key`, `qps`, `burst`, `max_concurrent`, `on_limit`), and optional `latency` histogram snapshot.
- `GET /api/tenants/<id>` (aliases `/api/tenants/<id>/quota`, `/api/admin/tenants/<id>`) — inspect one tenant's quotas, cache tier, rate limit, and latency histogram.
- `POST`/`PUT /api/tenants/<id>/quota` (aliases `/api/tenants/<id>`, `/api/tenants/<id>/quotas`) — update any subset of `max_clients`, `max_active_queries`, `max_replay_bytes`, `max_journal_bytes`, `cache_tier`, and `rate_limit` live.
- `GET`/`POST`/`PUT /api/tenants/<id>/rate_limit` (alias `/rate-limit`) — read or set the `tenant:<id>` override (`qps`, `burst`, `max_concurrent`, `on_limit`; or `{"clear": true}` to reset to defaults).
- `GET`/`POST`/`PUT /api/tenants/<id>/cache_tier` (alias `/cache-tier`) — read or set the tenant's cache tier (`all`, `l1_only`, `shared_only`, `disabled`; or `{"clear": true}` to revert to `default_cache_tier`).

When `[multi_tenancy] latency_histogram = true`, per-tenant statement latencies are exposed in `GET /api/stats` (`tenants.items[].latency` and `tenants.latency_overflow`), `GET /metrics` (`tenant_latency`), and `GET /metrics/prometheus` (`heliosdb_proxy_tenant_statement_duration_seconds{tenant="..."}`, bounded by `latency_max_tenants` with excess tenants folded into `tenant="_overflow"`).
