# Multi-Proxy Fleet Coordination, Causal Resume Tokens & Upgrades

## Fleet Coordination (`[fleet]`)

Multiple stateless `heliosdb-proxy` instances can share cache invalidation events, promotion voting, and operational introspection over HMAC-SHA256 authenticated Admin HTTP RPCs:

```toml
[fleet]
enabled = true
node_id = "proxy-1"
peers = ["http://127.0.0.1:9092", "http://127.0.0.1:9093"]
secret_file = "/etc/heliosproxy/fleet.secret"
quorum_promote = true
fanout_timeout_ms = 1500
```

All keys are in the [configuration reference](configuration.md#fleet-keys).

- **Promotion votes**: With `quorum_promote = true` and `[auto_promote] enabled = true`, a proxy asks its `peers` for signed votes (`POST /api/fleet/promote_claim`) and promotes a standby only when a majority of the fleet, itself included, agrees. A proxy that still sees the old primary healthy votes no. With two proxies both votes are needed, so nothing is promoted while one of them is down; run three.
- **Cluster Cache Invalidation**: `POST /api/cache/invalidate` / `POST /api/cache/flush` also sends the request to every peer (`POST /api/fleet/invalidate`).
- **Drain**: `POST /api/admin/drain` puts a running proxy into a drain, for example before maintenance behind a load balancer. `/health/ready` answers `503`, new sessions are refused with FATAL `57P01`, and each open session is ended with `57P01` once nothing of it is in flight; an idle one is ended when its client sends the next request. The process and its listeners stay up. `POST /api/admin/undrain` ends the drain.
- **Config Reload**: `POST /api/admin/reload` reads the configuration file again, as a SIGHUP does. Some settings [need a restart](configuration.md#what-a-sighup-does-not-apply).

### Limit: the vote is not a fence

The votes do not make automatic promotion safe with more than one proxy. A proxy does not yet remember which candidate it voted for: a later request in the same outage gets its vote too. Two proxies can therefore both win a majority in one outage and promote different standbys. Leave promotion and fencing to an external HA manager when more than one proxy runs, and let the proxies follow it with `[topology]`. Use `[auto_promote]` in one proxy only.

### Session handoff bookkeeping (experimental)

`session_migrate_enabled = true` (default `false`) is a first step towards moving sessions between proxies. It does not move them yet. When a proxy is drained with SIGUSR2, it sends the identity of each session (session id, user, database and node) to its `peers`, which keep it until `session_migrate_token_ttl_secs` has passed. A client that reconnects to a peer starts a new session: no settings, no prepared statements and no transaction are restored. `GET /api/fleet/status` shows the number of entries as `session_migrate_sessions`.

## `heliosdb-proxy cluster` CLI

Operate a fleet directly from the command line against `admin_address` URLs. `--endpoints` lists the admin addresses of all proxies and `--token` is their admin token; the environment variables `HELIOS_CLUSTER_ENDPOINTS` and `HELIOS_ADMIN_TOKEN` replace them. `--json` prints JSON.

```bash
export HELIOS_CLUSTER_ENDPOINTS=http://127.0.0.1:9090,http://127.0.0.1:9092

heliosdb-proxy cluster status
heliosdb-proxy cluster drift          # exit code 2 when the configurations differ
heliosdb-proxy cluster reload
heliosdb-proxy cluster cache-flush
heliosdb-proxy cluster drain http://127.0.0.1:9090
heliosdb-proxy cluster undrain http://127.0.0.1:9090
```

`drain` and `undrain` without an address act on all endpoints. `heliosdb-proxy cluster --help` lists the other commands (`topology`, `nodes`, `circuit`, `plugins-reload`, `upgrade`).

## Signed Causal Resume Tokens (`helios.resume_token`)

When `[lag_routing] causal_lsn = true` and `causal_token_secret` (or `[fleet] secret` / `secret_file`) is configured:

- Applications inspect `SHOW helios.resume_token` after writes and pass `SET helios.resume_token = '<token>'` or `SET LOCAL helios.resume_token = '<token>'` on subsequent read connections (invalid/tampered tokens are refused with SQLSTATE `22023`).
- Over `[http_gateway] POST /sql`, responses carry `X-Helios-Resume-Token`, and clients can pass `X-Helios-Resume-Token: <token>` in requests (`400` on invalid/tampered tokens).

## Major-version upgrades (`/api/upgrade`)

`/api/upgrade` moves the write traffic of the proxy to a server with a newer PostgreSQL major version, through logical replication. The new server must run already and hold the tables (logical replication does not create them), and the source needs `wal_level = logical`. The proxy connects to both servers with the `user`, `password` and `database` of `[topology]`.

- `POST /api/upgrade/start` — create a job: `{"from_version": 16, "to_version": 18, "to_address": "new-db:5432"}`. `from_address` is optional and defaults to the current primary. Nothing is changed yet.
- `GET /api/upgrade` / `GET /api/upgrade/{id}` — the jobs and their `state`: `pending`, `standby_catching_up`, `shadow_executing`, `validated`, `cutover`, `draining`, `complete` or `failed`.
- `POST /api/upgrade/{id}/tick` — do the next step. The steps are:
  1. create a publication for all tables on the source and a subscription on the target;
  2. check that the subscription is enabled;
  3. compare the row counts of up to 64 tables, and fail the job if one differs;
  4. hold client writes; promote the target if it is a physical standby;
  5. wait until the target has applied everything the source committed (repeat `tick` until then), copy the sequence values and disable the subscription;
  6. send the traffic to the target and drop the subscription and the publication.
- `POST /api/upgrade/{id}/cancel` — stop the job. Writes that were held then run on the source. The publication and the subscription stay; drop them by hand.

Client writes wait from step 4 to step 6. An error in a step fails the job, and the waiting writes run on the source.

**Set `[switchover] max_hold_ms` before you start.** A hold ends by itself after that time (default 5 seconds), whether or not the job is done, and clients then write to the source again. Rows written there after step 5 never reach the target. Choose a time that is certainly longer than steps 4 to 6 take, set `write_timeout_secs` longer than that too (a request that has waited this long fails with `57P03`), and let a script send the ticks without a pause. `GET /api/switchover` shows whether the hold is still active: `state` is then `holding`.

The row counts are taken from live tables, so do step 3 when few writes are under way. Logical replication does not copy schema changes: run no DDL during the upgrade.

## Live Terminal Monitor & Hot Control Plane (`heliosdb-proxy top`)

Monitor a single instance or a fleet of HeliosProxy nodes plus underlying database engine vitals in real time:

```bash
# Single proxy + automatic DB vitals (/api/db/vitals)
heliosdb-proxy top --admin http://127.0.0.1:9090 --token "$HELIOS_ADMIN_TOKEN"

# Multi-proxy cluster + optional direct PostgreSQL probe
heliosdb-proxy top \
  --endpoints http://p1:9090,http://p2:9090,http://p3:9090 \
  --db-url postgres://monitor:secret@10.0.1.10:5432/postgres

# Headless snapshot / CI output (7-bit ASCII or JSON)
heliosdb-proxy top --endpoints http://127.0.0.1:9090 --once --ascii
heliosdb-proxy top --endpoints http://127.0.0.1:9090 --once --json
```

### Interactive Controls
- **`F1`–`F6` / `1`–`6` (or mouse click):** Switch views (`Topology`, `Cluster/Shards`, `Sessions&Locks`, `SlowSQL`, `Cache`, `Pools&HA`).
- **`Tab` / `←` / `→`:** Cycle focus across `[ALL FLEET]` or individual cluster proxies.
- **`Space` / `[` / `]` / `{` / `}` / `L`:** Pause and scrub backward/forward through the 15-minute in-memory DVR ring buffer.
- **`t`:** Open the **Live Hot Control Plane** modal:
  - **`Enter`:** Apply changes **ephemerally in RAM** (`POST /api/admin/tune` with `persist: false`).
  - **`Ctrl+S`:** Apply live AND atomically **persist** touched keys to `proxy.toml` (`persist: true`, keeping secrets & `${VAR}` intact).
  - **`u`:** Revert the last patch via `POST /api/admin/tune/undo`.
  - **`s`:** Toggle target scope (`[Focused Proxy]` vs `[Entire Fleet]`).
