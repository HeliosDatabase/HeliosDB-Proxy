# Multi-Proxy Fleet Coordination, Causal Resume Tokens & Upgrades (`PX-H01`, `PX-H02`, `PX-W11`)

## Fleet Coordination & Quorum Fencing (`[fleet]`)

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

- **Quorum Fencing**: With `quorum_promote = true` and `[auto_promote] enabled = true`, a proxy requests signed promotion votes (`POST /api/fleet/promote_claim`) from configured peers and only promotes a standby when a majority agrees (`last_voted_term` fencing).
- **Cluster Cache Invalidation**: `POST /api/cache/invalidate` / `POST /api/cache/flush` automatically fans out `POST /api/fleet/invalidate` across all healthy peers.
- **Drain & Config Reload**: `POST /api/admin/drain`, `POST /api/admin/undrain`, and `POST /api/admin/reload` toggle readiness/draining and live disk config reload without restarts.

## `heliosdb-proxy cluster` CLI (`PX-H02`)

Operate a fleet directly from the command line against `admin_address` URLs:

```bash
heliosdb-proxy cluster status --admin http://127.0.0.1:9090 --peer http://127.0.0.1:9092
heliosdb-proxy cluster drift --admin http://127.0.0.1:9090 --peer http://127.0.0.1:9092
heliosdb-proxy cluster reload --admin http://127.0.0.1:9090 --peer http://127.0.0.1:9092
heliosdb-proxy cluster cache-flush --admin http://127.0.0.1:9090 --tables orders
heliosdb-proxy cluster drain --admin http://127.0.0.1:9090
heliosdb-proxy cluster undrain --admin http://127.0.0.1:9090
```

## Signed Causal Resume Tokens (`helios.resume_token`)

When `[lag_routing] causal_lsn = true` and `causal_token_secret` (or `[fleet] secret` / `secret_file`) is configured:

- Applications inspect `SHOW helios.resume_token` after writes and pass `SET helios.resume_token = '<token>'` or `SET LOCAL helios.resume_token = '<token>'` on subsequent read connections (invalid/tampered tokens are refused with SQLSTATE `22023`).
- Over `[http_gateway] POST /sql`, responses carry `X-Helios-Resume-Token`, and clients can pass `X-Helios-Resume-Token: <token>` in requests (`400` on invalid/tampered tokens).

## Zero-Downtime Upgrade Orchestrator (`PX-W11`)

`/api/upgrade` coordinates orchestrated major-version upgrades and blue/green switchovers (`physical_standby` and logical replication `logical_subscriber` strategies):

- `POST /api/upgrade` — create & validate an upgrade job (`source`, `target`, `strategy`, credentials).
- `GET /api/upgrade` / `GET /api/upgrade/{id}` — inspect progress across `Prepare`, `Catchup`, `Drain`, `Cutover`, `Retire`, `Validate`, `Done`.
- `POST /api/upgrade/{id}/tick` — drive the next deterministic phase transition (arms `SwitchoverBuffer` during `Drain`/`Cutover`, syncs sequences & disables subscription for `logical_subscriber`, and verifies live row counts).
- `POST /api/upgrade/{id}/cancel` — abort safely and fail or drain buffered requests.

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
