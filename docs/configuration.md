# HeliosProxy Configuration Reference

Complete reference for HeliosProxy (`heliosdb-proxy`) configuration. HeliosProxy uses
TOML for its configuration file. The authoritative parser is `ProxyConfig` (and its
section structs) in `src/config.rs`; every key documented here is a real field of that
type. Keys, sections, and defaults are kept in sync with the code — if a section is not
listed here, it is not part of `ProxyConfig`: it has no effect, and startup logs a warning
for it (see [Unknown Keys](#unknown-keys-are-warned-not-rejected-by-default)).

---

## Usage

```bash
# Start with a configuration file
heliosdb-proxy --config /etc/heliosproxy/config.toml

# Start with command-line arguments (no config file)
heliosdb-proxy \
  --listen 0.0.0.0:6432 \
  --admin 127.0.0.1:9090 \
  --primary db-primary:5432 \
  --standby db-standby-1:5432 \
  --standby db-standby-2:5432

# Override log level
heliosdb-proxy --config config.toml --log-level debug

# Emit JSON-structured logs
heliosdb-proxy --config config.toml --json-logs

# Validate a configuration file offline (exit 0 = valid, 1 = not valid)
heliosdb-proxy check --config config.toml --strict --json
```

---

## Command-Line Arguments

| Argument | Default | Description |
|----------|---------|-------------|
| `--config`, `-c` | *(none)* | Path to TOML configuration file. |
| `--listen`, `-l` | `0.0.0.0:5432` | Client (PostgreSQL-wire) listen address. |
| `--admin` | `127.0.0.1:9090` | Admin API listen address. Loopback by default — see [Admin API Security](#admin-api-security). |
| `--admin-token` | *(none)* | Admin bearer token in CLI mode. Prefer a protected config file with `${VAR}` substitution when shell history/process arguments must not contain secrets. |
| `--admin-allow-insecure` | `false` | Explicitly permit an unauthenticated admin listener in CLI mode. Development only; exposes privileged operations. |
| `--primary` | *(none)* | Primary node `host:port`. |
| `--standby` | *(none)* | Standby node `host:port` (repeatable). |
| `--tr` | `true` | Enable Transaction Replay. Takes an optional value: `--tr false` or `--tr=false` turns it off; a bare `--tr` means `true`. |
| `--log-level` | `info` | Log level: `trace`, `debug`, `info`, `warn`, `error`. The environment variable `RUST_LOG`, when set, takes precedence. |
| `--json-logs` | `false` | Emit logs in JSON format. |
| `--runtime-mode` | *(from `[runtime]`)* | `work_stealing` or `thread_per_core`: overrides [`[runtime]`](#runtime-runtime) `mode`. |
| `--runtime-workers` | *(from `[runtime]`)* | Number of worker threads of the `thread_per_core` mode (`0` = automatic): overrides `[runtime] workers`. |
| `--runtime-driver` | *(from `[runtime]`)* | `auto` or `epoll`: overrides `[runtime] driver`. |
| `--runtime-pin-cores` | *(from `[runtime]`)* | `true` or `false` (the value is required): overrides `[runtime] pin_cores`. |

Subcommands:

- **`heliosdb-proxy check --config <path> [--strict] [--json]`** — validates `<path>` offline without binding listeners or connecting to backends: runs `${VAR}` environment substitution, deserializes `ProxyConfig`, reports unknown keys with rename/typo hints, runs `ProxyConfig::validate`, checks the `[[hba]]` addresses, the referenced certificate/auth/JWKS/API-key/secret files and the `[plugins]` artefacts, and reports enabled features this binary was built without. Exits `0` when the file is valid (warnings do not change that), `1` when it is not (a file that cannot be read or parsed included), and `2` when no path was given. `--strict` (like `strict_config = true`) turns these warnings into errors: unknown keys, enabled features that are not compiled in, and `[sharding]` two-phase commit in mode `on` without a `two_phase_journal_dir`.
- **`heliosdb-proxy install skills`** (`--target claude|codex|both`, `--symlink`, `--force`, `--dry-run`) — installs the bundled agent skills.
- **`heliosdb-proxy top`**, **`heliosdb-proxy cluster`**, **`heliosdb-proxy shard`** — clients of the admin API of running proxies: a live terminal view, fleet operations (see [fleet-and-ha.md](fleet-and-ha.md)) and shard topologies (see [sharding.md](sharding.md)). `--help` lists their options.

When `--config` is provided, the file sets the configuration. `--listen`, `--admin`, `--tr`
and the node arguments (`--primary`, `--standby`) build an in-memory config only when no
config file is supplied; with `--config` they are ignored. The two admin security flags also
apply only in CLI mode; combining them with `--config` is rejected rather than silently
ignoring authentication settings. The `--runtime-*` flags work in both cases: each one that
is given overrides its key of the `[runtime]` section. `--log-level` and `--json-logs` also
apply in both cases.

### Signals

- **SIGHUP** — live configuration reload: the proxy reads the file given with `--config`
  again. A file that cannot be parsed or does not validate changes nothing, and the error
  is logged. New connections use the reloaded settings; sessions already open keep the
  ones they began with, except for what all sessions share (rate limits, circuit breakers,
  analytics), which follows at once. Some settings are read at startup only: see
  [What a SIGHUP does not apply](#what-a-sighup-does-not-apply). A proxy started without
  `--config` logs a warning and changes nothing.
- **SIGTERM**, **SIGINT** (Ctrl-C) — shutdown drain, bounded by
  `shutdown_drain_timeout_secs` (env override `HELIOS_DRAIN_TIMEOUT_SECS`). The PG-wire
  listener closes and `/health/ready` (`/readyz`) answers 503 `Proxy is draining`; the
  admin API stays up until the process exits. Every session is then ended with a FATAL
  `57P01` (`terminating connection: the proxy is shutting down`) as soon as nothing of it
  is in flight: at once when it is idle outside a transaction, otherwise when its
  transaction, its extended-protocol cycle or its COPY is over. A query in flight is
  answered in full first. A connection accepted just before the listener closed is ended
  the same way at its startup message (a cancel request is still served). The HTTP SQL,
  MCP and GraphQL gateways stop accepting at the same moment and answer the requests
  they already accepted. The process exits 0 when the last session and gateway request
  are gone, or at the timeout with whatever is still open cut (a transaction left open
  by its client, for instance). A second SIGTERM or SIGINT ends the wait at once. Ended
  sessions are counted in `sessions_drained` / `heliosdb_proxy_sessions_drained_total`.
  Before exiting, the proxy writes out the records the recovery journal (`[journal]
  dir`) still holds in memory. `docker stop` sends SIGKILL after 10 seconds and
  Kubernetes after `terminationGracePeriodSeconds` (30 by default): set those at least as
  long as `shutdown_drain_timeout_secs`, or lower the timeout, so the drain is not cut
  short.
- **SIGUSR2** — the same drain, for an upgrade or restart without refused connections:
  start the new process on the same addresses first, then send SIGUSR2 to the old one.
  Both can listen on one address (`SO_REUSEPORT`), and once the old process has closed its
  listeners every new connection goes to the new one. Client connections are not handed
  over: the old process ends each session with FATAL `57P01` once nothing of it is in
  flight, and the client reconnects to the new process. Nothing in flight is cut unless
  the timeout is reached. With a recovery journal on disk, give the new process a
  `[journal] dir` of its own: two processes must not write to the same directory (see the
  limits of the [recovery journal](#recovery-journal-journal)). With `[cache]
  peer_mesh_enabled = true` this upgrade does not work: `peer_mesh_listen` cannot be
  shared, so the new process stops at startup while the old one runs. Stop the old process
  with SIGTERM first. The address stays open throughout, but Linux resets a connection that
  the old process had not yet accepted when it closed its listener. Clients should retry a
  failed connection attempt; `sysctl net.ipv4.tcp_migrate_req=1` (Linux 5.14 or later) hands
  such connections to the new process instead.

### What a SIGHUP does not apply

These settings are read at startup. A SIGHUP that changes one keeps the running value and,
for most of them, logs a warning that names it. Restart the proxy, or start a new process
and send SIGUSR2 to the old one, to apply them.

| Section | Kept until a restart |
|---------|----------------------|
| Top level | `listen_address`, `admin_address`, `tr_read_functions` |
| `[runtime]`, `[observability]`, `[oads]`, `[journal]`, `[topology]`, `[auto_promote]`, `[switchover]`, `[batch]`, `[mirror]`, `[branch]`, `[edge]`, `[http_gateway]`, `[graphql_gateway]`, `[mcp]`, `[[agent_contracts]]`, `[routing_hints]`, `[query_rewrite]`, `[schema_routing]`, `[sharding]`, `[anomaly]`, `[limits]` | the whole section (a running shard map can be changed with `POST /api/sharding/map`) |
| `[plugins]` | all settings; the plugin directory itself is rescanned |
| `[cache]` | everything except `max_cacheable_response_bytes` |
| `[pool]` | `max_connections` |
| `[pool_mode]` | `mode`, `max_pool_size` |
| `[rate_limit]` | `enabled`, `key_by`, `unknown_tenant_key` |
| `[circuit_breaker]` | `enabled` |
| `[analytics]` | `enabled`, `queue_capacity`, `fingerprint_cache_size`, `fingerprint_cache_max_sql_bytes` |
| `[auth]` | `mode`, `tenant_binding`, `tenant_claim`, `max_credential_bytes`, `provider_timeout_ms`, `provider_max_response_bytes`, `cache_ttl_secs`, `cache_max_entries`, `[auth.oauth]`, `[auth.ldap]`, `[auth.cert]`, and `[auth.jwt]` except its `jwks_file` and `hs256_secret_file` |
| `[multi_tenancy]` | everything except the size of caps and byte budgets that tenants already have (see [Multi-Tenancy](#multi-tenancy-multi_tenancy)) |
| `[fleet]` | `node_id`, `fanout_timeout_ms`, `session_migrate_enabled`, `session_migrate_max_sessions`, `session_migrate_temp_tables` |
| `[admin]` | `stats_max_items` |

Among the settings a SIGHUP does apply are `[[nodes]]`, `[[hba]]`, `[load_balancer]`,
`admin_token`, `tr_mode` (for new sessions) and the certificate files of `[tls]`.

---

## Environment-Variable Substitution

Before the file is parsed as TOML, HeliosProxy expands environment-variable references
in the raw text (`ProxyConfig::from_file` → `substitute_env`):

| Syntax | Meaning |
|--------|---------|
| `${NAME}` | Replaced with the value of environment variable `NAME`. If `NAME` is **unset**, startup fails fast with an error naming the variable — the literal is never left in the output. |
| `${NAME:-default}` | Replaced with `NAME` if set, otherwise the literal `default` text (which may be empty; it runs up to the first `}`). |

```toml
listen_address = "${HELIOS_LISTEN:-0.0.0.0:5432}"
admin_token    = "${ADMIN_TOKEN}"          # fails at startup if ADMIN_TOKEN is unset

[branch]
admin_password = "${PGPASSWORD}"

# max_connections = ${POOL_MAX:-100}       # unquoted numeric substitution is valid TOML
```

Rules and limits:

- `NAME` must match `[A-Za-z_][A-Za-z0-9_]*`.
- Substitution is **in place**, so an unquoted `${POOL_MAX:-100}` becomes the bare
  token `100` (valid TOML) and a quoted `"${X:-y}"` becomes `"y"`.
- **Env lookup only.** No shell is spawned and nothing is evaluated — only the env
  lookup plus the `:-` default operator run.
- **Comment handling is line-level.** A line whose first non-whitespace byte is `#` (a
  full-line comment) is copied verbatim and never substituted, so commented `${VAR}`
  examples in the shipped reference configs do not trigger the unset-variable error. A
  trailing `#` comment on a value line is **not** treated as a comment.
- **Trust boundary.** Substitution is textual and runs *before* the TOML parse, so a
  substituted value containing a quote or newline can inject arbitrary TOML structure.
  Environment variables and the config file are operator-controlled, which makes this
  acceptable — but do **not** feed an untrusted-party-controlled environment variable
  into a `${...}` reference.

### Real environment variables

There is **no** generic `HELIOS_PROXY_*` "override any value" system. The proxy consults
only these environment variables directly:

| Variable | Effect |
|----------|--------|
| `HELIOS_DRAIN_TIMEOUT_SECS` | Overrides `shutdown_drain_timeout_secs` at runtime (bound of the SIGUSR2, SIGTERM and SIGINT drains). |
| `RUST_LOG` | Log filter, for example `debug`, or `helios=debug` for the proxy's own messages only. A filter on `heliosdb_proxy` alone hides the messages about failover, pools and tenants: their targets begin with `helios::`. Takes precedence over `--log-level`. |
| `HELIOS_SNAPSHOT_USE_COPY` | `0` makes the `[mirror]` snapshot (`POST /api/migration/snapshot`) load the target with `INSERT` statements instead of `COPY`. |
| `OADS_SIGNING_SECRET` | With [`[oads]`](#open-agent-data-standards-oads) `enabled = true`: the secret its engines sign with. Unset: a random secret for each start. |

The client commands read `HELIOS_ADMIN_TOKEN` and `HELIOS_CLUSTER_ENDPOINTS`
(`heliosdb-proxy top`, `cluster`, `shard`) and `HELIOS_ADMIN_URL` (`top`).

Everything else is configured through the file (optionally via `${VAR}` substitution
above) or the command-line arguments.

---

## Unknown Keys Are Warned, Not Rejected (By Default)

`ProxyConfig` does **not** use `deny_unknown_fields`. Except for the rejected `[ha]`
section described below, any TOML key that is not a
recognized `ProxyConfig` field — top-level *or nested inside a known section* — is
parsed-and-ignored, and each one is logged once at startup as a warning, with its full
dotted path:

```
WARN unknown config key '<key>' ignored (not part of ProxyConfig)
WARN unknown config key 'cache.enabed' ignored (not part of ProxyConfig); did you mean 'cache.enabled'?
WARN unknown config key 'rate_limit.global_qps' ignored (not part of ProxyConfig); did you mean 'rate_limit.default_qps'?
```

Each warning names the key most likely meant: a known rename or never-existed key
(table below), else the closest key of the same section when the typo is small. The
same hint appears in the `strict_config` error. The list of ignored keys also stays
available after startup, so a monitor can catch a policy that silently ran at its
defaults: `GET /config` returns `ignored_config_keys`, `GET /health` returns their
count, and `/metrics/prometheus` exposes the gauge `heliosdb_proxy_config_ignored_keys`
(all follow a SIGHUP reload).

Renamed or non-existent keys operators reach for:

| Written | Reality |
|---|---|
| `[rate_limit] global_qps`, `global_burst` | `default_qps`, `default_burst` (per bucket, see `key_by`). With the wrong names the limiter runs at its defaults, 1000 qps / burst 2000. |
| `[pool_mode] validation_query` | Never a key. `[pool] test_on_acquire` checks that a pooled socket is alive before handing it out (no query); `[health] check_query` probes nodes. |
| `[pool_mode] queue_timeout_secs`, `max_queue_size` | Never keys: the pool does not queue acquisitions; `acquire_timeout_secs` bounds the wait. |
| `[ha]` | Rejected (below). |
| `[logging]`, `[metrics]` | `--log-level` / `--json-logs`; `/metrics` and `/metrics/prometheus` are always on. |
| `[routing]`, `[lag]`, `[rewriter]`, `[graphql]`, `[[tenants]]`, `[[schema_routes]]`, `[cache.l1]` | `[load_balancer]` / `[routing_hints]` / `[lag_routing]`, `[query_rewrite]`, `[graphql_gateway]`, `[multi_tenancy]`, `[schema_routing]`, flat `[cache]` keys. |
| `[ai_cache]` (`semantic_cache_enabled`, `similarity_threshold`, `rag_chunk_cache_size`, …) | Never a section. The semantic tier is configured under `[cache]`: `semantic_enabled` (was `semantic_cache_enabled`) and `semantic_similarity_threshold` (was `similarity_threshold`), used by statements that carry `/*helios:cache=semantic*/` ([Semantic tier](#semantic-tier-l3)). MCP conversation/RAG memory and tool-result caching use the separate `[mcp] memory_*` and `tool_cache_*` keys, with authenticated principal/tenant identity; they are separate from SQL-result caching. The legacy `distribcache` module is not configured by the daemon. |
| `[cache.query]` (`max_result_size`, `exclude_patterns`) | `[cache]` with `max_result_bytes`. There is no exclusion pattern: only single-statement `SELECT` reads are cached and writes always invalidate; keep a table out of the cache with `[cache] exclude_tables` or `[[cache.tables]] exclude = true`. |
| `[cache.semantic]`, `[cache.l3]`, `[cache] similarity_threshold`, `semantic_cache_enabled` | The semantic keys are flat under `[cache]`: `semantic_enabled`, `semantic_similarity_threshold`, `semantic_*`. |
| `[cache] exclude_patterns`, `excluded_tables` | `exclude_tables` (whole table names; writes are never cached). |
| `[[cache.tables]] ttl`, `table`, `exclude_columns`; `[cache] exclude_columns` | `ttl_secs`, `name`. `exclude_columns` is **refused at load** in any spelling under `[cache]` (flat, per table, as a table, or inside any other table such as `[cache.query]` or `[cache.l3]`, at any depth and in any case), even without `strict_config`: column-level exclusion cannot be enforced (a `SELECT *`, a view or a function hides which columns a read returns); set `exclude = true` for the table, or list it in `exclude_tables`. |
| `[tenancy]`, `[[tenancy.tenant]]` | `[multi_tenancy]` (`identify_by`, `tenant_column`, `tenant_tables`, `tenants`, `tenant_settings`, `max_clients_per_tenant`, `tenant_max_clients`, `max_active_queries_per_tenant`, `tenant_max_active_queries`, `active_query_wait_ms`, `idle_permit_timeout_ms`, `max_replay_bytes_per_tenant`, `tenant_max_replay_bytes`, `max_journal_bytes_per_tenant`, `tenant_max_journal_bytes`). |
| `[rate_limit] global_connections`, `[[rate_limit.tenant]]` | Rate limits apply per bucket (`key_by = "user" \| "client_ip" \| "database" \| "tenant" \| "global"`) with optional `[[rate_limit.overrides]]` (`key = "tenant:acme"`). Per-tenant concurrency is `[multi_tenancy] max_active_queries_per_tenant`. |
| `[circuit_breaker] reset_timeout`, `half_open_requests` | `open_secs`, `success_threshold`, `half_open_max_probes`. |
| `[auth] enabled`, `[auth.api_key]` | `[auth] mode = "passthrough" \| "scram" \| "jwt" \| "oauth" \| "api_key" \| "ldap" \| "cert"` plus `auth_file` and `[auth.api_keys]` (plural); admission rules are `[[hba]]`. |
| `[transparent_write_routing]`, `[upgrade]`, `[[upgrade.stages]]` | Never sections: writes always go to the primary (`tr_mode`, `write_timeout_secs`, `[load_balancer] read_write_split`); a major-version upgrade has no section, it is started through the admin API (`POST /api/upgrade/start`). |
| `[[plugins]]` (array of `name`, `source`, `hooks`, `verify_with`) | `[plugins]` is one table (`enabled`, `plugin_dir`, `trust_root`, limits); an array where a table is expected is a parse error, not an ignored key. |

This makes silent doc-drift and typos visible without breaking pre-existing configs.
Historical example blocks such as `[logging]`, `[metrics]`, `[routing]`,
`[distribcache]`, `[graphql]`, `[[tenants]]`, and `[[schema_routes]]` are **not** part of
`ProxyConfig` — they will be warned and ignored. Their real counterparts are documented
below (`lag_routing`, `multi_tenancy`, `graphql_gateway`, `schema_routing`, …).

**Exception: `[ha]` is rejected even with `strict_config = false`.** Silently
ignoring `auto_failover` would leave an operator expecting a promotion loop that
the daemon does not run. Remove that section, configure database promotion and
fencing externally, and select a compatible `[topology]` provider to discover
the promoted leader. See [topology providers](topology-providers.md#setting-up-automatic-routing-after-promotion).

Detection covers every nesting depth (built on `serde_ignored`, not a hand-maintained
whitelist), so a typo inside an otherwise-valid section — e.g. `[cache] l1_max_byts = 1`
instead of `max_result_bytes`, or `[journal] fsyncc = "commit"` instead of `fsync` — is
caught exactly like an unknown top-level section. Set `strict_config = true` to turn
every one of these warnings into a hard startup failure instead (see below).

---

## Top-Level Options

```toml
listen_address = "0.0.0.0:5432"
admin_address  = "127.0.0.1:9090"
# admin_token          = "..."     # bearer token for the admin API (see below)
# admin_allow_insecure = false
# strict_config        = false     # reject settings this build cannot deliver (D-05)
tr_enabled     = true
tr_mode        = "session"
tr_read_functions = []
write_timeout_secs        = 30
optimize_unnamed_parse    = true
function_call             = "large-objects"
shutdown_drain_timeout_secs = 60
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `listen_address` | string | `"0.0.0.0:5432"` | Address/port for PostgreSQL client connections. |
| `admin_address` | string | `"127.0.0.1:9090"` | Address/port for the admin HTTP API. Loopback by default. |
| `admin_token` | string | *(none)* | Bearer token required on every admin endpoint except the health probes. See [Admin API Security](#admin-api-security). |
| `admin_allow_insecure` | bool | `false` | Explicit opt-in to expose the admin API on a non-loopback address **without** a token. |
| `strict_config` | bool | `false` | Opt-in strict configuration (D-05): startup fails when an enabled subsystem was not compiled into the binary (e.g. `[cache] enabled = true` without the `query-cache` feature) or when an unknown config key is present, at any nesting depth (an unknown top-level section, or a typo'd key inside a known section such as `[cache] l1_max_byts`). Default `false` keeps the historical warn-and-continue behaviour. `GET /capabilities` reports the per-subsystem compiled/enabled/wired state. |
| `tr_enabled` | bool | `true` | Master switch for Transaction Replay, which ships in the default build. When `false`: the write journal stops recording, `tr_mode` is forced to `none`, and `POST /api/replay` returns `503`. |
| `tr_mode` | string | `"session"` | Transaction Replay mode: `none`, `session`, `select`, `transaction`. |
| `tr_read_functions` | array of string | `[]` | TR-03 read re-execution policy extension. Calls are never implicitly trusted by builtin spelling. List names (case-insensitive) only when every reachable definition/overload is side-effect-free. This explicit trust permits retry and standby offload; normal execution otherwise uses the primary. Call-shaped SQL constructs can also conservatively bypass retry unless listed. Reads calling anything else, quoted-identifier calls, `SELECT … INTO`, and sequence functions are classified as opaque and never re-executed. |
| `write_timeout_secs` | u64 | `30` | Seconds to buffer writes during failover before returning an error — and, since 1.7.0, the **single deadline for a whole session recovery**: waiting for a primary, connect/auth, session-state restore and replay all draw on it, instead of each having its own timeout. |
| `optimize_unnamed_parse` | bool | `true` | Skip re-forwarding an identical unnamed extended-protocol `Parse` a backend already holds, synthesizing `ParseComplete` locally. A statement with a literal such as `'now'` or `'today'`, whose value PostgreSQL fixes when it parses the statement, is always sent. A kill-switch for drivers that depend on the redundant round trip. |
| `function_call` | string | `"large-objects"` | Which legacy `FunctionCall` (fastpath) messages are forwarded: `large-objects` (the built-in large-object functions only), `any` (every function OID) or `refuse`. See [Legacy function-call protocol](#legacy-function-call-protocol). |
| `shutdown_drain_timeout_secs` | u64 | `60` | How long a drain keeps serving in-flight connections before dropping them: the SIGUSR2 binary handoff, and the SIGTERM / SIGINT shutdown (see [Signals](#signals)). Runtime override: `HELIOS_DRAIN_TIMEOUT_SECS`. |

Only backend identity is required: configure at least one `[[nodes]]` with `host`
and `role`, including a primary. Node ports default to 5432, weight to 100, and
`enabled` to true. Omitted top-level settings and omitted fields in `[pool]`,
`[pool_mode]`, `[load_balancer]`, and `[health]` use their documented defaults.
Explicit values still undergo validation; admin authentication is still required
for non-loopback listeners. For example, this is a complete minimal file:

```toml
listen_address = "127.0.0.1:6432"

[[nodes]]
host = "127.0.0.1"
role = "primary"
```

The explicit proxy port avoids conflicting with a local database on port 5432.
Without this override, the proxy listener defaults to `0.0.0.0:5432`.

See `config/proxy.minimal.toml` for a copyable minimal configuration and
`config/proxy.example.toml` for a commented starter with tuning options.

### Transaction Replay Modes (`tr_mode`)

`tr_mode` governs **in-session failover**: what a live client session experiences
when its backend connection fails while a request is in flight (write error /
timeout, read error, EOF, reset) or dies while idle. It needs no cargo feature —
Transaction Replay is in the default build — but `tr_enabled = false` forces the
effective mode to `none` and disables the operator-driven `POST /api/replay`
engine at the same time. Two fault phases are distinguished:
**not-delivered** (the request never reached the backend — it certainly did not
run) and **outcome-unknown** (written, then the connection failed before
`ReadyForQuery`).

| Mode | Behaviour on a backend fault |
|------|-------------|
| `none` | One `ErrorResponse` (SQLSTATE `57P01`, naming the failed node) + `ReadyForQuery`, then the client connection is closed. |
| `session` (default) | The client connection stays open. The proxy waits for a healthy primary (`write_timeout_secs`), reconnects (startup parameters re-sent), replays the session's tracked `SET`/`RESET` statements, and re-prepares named prepared statements lazily. A not-delivered statement issued **outside** an explicit transaction is re-executed transparently. Anything else gets ONE error — `57P01` (not delivered inside a transaction) or `08007 transaction_resolution_unknown` — the client-visible transaction is aborted (`ROLLBACK` and retry; other statements get `25P02` until then) and the session continues on the new primary. |
| `select` | `session`, plus: an outcome-unknown **read** (`SELECT`/`SHOW`/`VALUES`/read-only `WITH`/`COPY … TO`) is re-executed transparently outside a transaction, **but only when every function it calls is known side-effect-free** — a name you explicitly listed in `tr_read_functions`. A read calling a user-defined function, `nextval`, `pg_notify`, `set_config`, an advisory lock, a quoted-identifier call, or using `SELECT … INTO` is opaque: it returns `08007` and is never run twice. A **read-only** explicit transaction is replayed from its `BEGIN` first and the interrupted statement re-run inside it. |
| `transaction` | `select`, plus: an **uncommitted** explicit transaction is replayed from its `BEGIN` on the new primary (recorded simple-protocol text / raw extended-protocol batches) and the in-flight statement is re-executed inside it. Replay is **verified**: each statement's original response frames were digested as the client saw them (within `[limits] tr_max_observation_bytes`) and the replacement backend's responses are digested the same way — any divergence rolls the replay back and returns `40001`, so a replay that would silently continue on different rows fails loudly instead. A replayed statement that fails, or that leaves the transaction closed, produces the same `40001`. A `COMMIT`/`END`/`PREPARE TRANSACTION`/`COMMIT PREPARED` whose outcome is unknown is **never** retried (`08007`). Still opt-in: verification catches divergent *results*, it does not make `now()` or a `RETURNING` serial reproduce its first value. |

Hard rules in every mode: a write whose outcome is unknown is never re-executed
except as part of `transaction` mode's replay of an uncommitted transaction (the
original died uncommitted with the old backend); a `COMMIT` with unknown outcome
is never retried; `SAVEPOINT`/`RELEASE`/`ROLLBACK TO` are ordinary replayed
statements; a `COPY` in progress at the fault → `08006` and the connection is
closed. A transaction is marked non-replayable (so `transaction` degrades to
`session` for it) when it exceeds `[limits] tr_max_replay_statements` /
`tr_max_replay_bytes` or its tenant's `[multi_tenancy]` replay-byte budget,
enters the failed state, contains a `COPY ... FROM STDIN` or a statement whose text
is not UTF-8, had a statement transformed by query-rewrite / multi-tenancy, runs at
`SERIALIZABLE` or `REPEATABLE READ` (explicitly, via `SET TRANSACTION`, or
inherited from a tracked `default_transaction_isolation` — no replay can
reproduce that snapshot), or produced a response too large to have been digested
within `[limits] tr_max_observation_bytes`.

Session `SET` tracking is transactional: a `SET` inside a transaction takes effect
in the restore set only when that transaction commits, `ROLLBACK TO SAVEPOINT`
discards the ones made after the savepoint, and `RESET`/`RESET ALL`/`DISCARD ALL`
inside a transaction are deferred to commit. Variables are keyed by name, so
repeating a `SET` reuses its slot; the cap `tr_max_session_set_statements` counts
**distinct variables**, and exceeding it refuses the failover with `08006` rather
than re-homing a session with incomplete state. It covers simple-protocol
queries and extended-protocol cycles. A multi-statement query's or a cycle's
statements are read in order, the way PostgreSQL runs them in one implicit
transaction. That covers a pool reset such as `SET SESSION AUTHORIZATION
DEFAULT;RESET ALL;...`, a JDBC `BEGIN` in front of a transaction's first
statement, pgjdbc `autosave` savepoints and batches. Extended-protocol
`COMMIT`/`ROLLBACK`/`SAVEPOINT`/`RELEASE`/`ROLLBACK TO` (and the `AND CHAIN` forms)
settle deferred settings like simple-protocol ones. Leading comments do not hide a
statement, and `SET LOCAL` is not a session setting.

The proxy counts the statements of each request that completed (`CommandComplete`,
`EmptyQueryResponse`, `PortalSuspended`, output answering a `Flush` included) and notes
any error in its responses, so a failed cycle is read exactly: the statement after the
last one that completed failed. Only when that count is not whole (a backend fault or
re-home during the request, a `[query_rewrite]` rule that changed its text, or a count
that does not fit the request) are all the places the error could have come from
considered. When a failed cycle leaves it open which of its statements ran, or a cycle
cannot be read statement by statement, the session's settings become unknown (inside a
transaction, once it commits). Examples: a statement the proxy has no record of, an
Execute of a portal bound in another cycle, a call of `set_config(..., false)`, a `SET`
before a `CALL` or `DO` in the same cycle or query, or more statements than
`tr_max_cycle_statements`. A failover is then refused with `08006`
(`tr_session_set_untracked_total`) until `DISCARD ALL`. `SET SESSION AUTHORIZATION`
ends a tracked `SET ROLE`, as in PostgreSQL. At most `tr_max_tracked_savepoints`
savepoints per transaction are tracked. `SET`s run inside functions, procedures or `DO`
blocks are not seen. SQL-level `PREPARE`d statements, temporary tables, `WITH HOLD`
cursors, `LISTEN` registrations and session-level advisory locks are not restored: a
session holding any of them is ended with `08006` at a failover instead of continuing
without them (see [transaction-replay.md](transaction-replay.md#session-state-set-is-restored-the-rest-is-not)).
Two opt-in keys change this for empty temporary tables and for `WITH HOLD` cursors: see
[`[tr]`](#temporary-tables-and-cursors-after-a-failover-tr).

**Backend credentials.** Re-homing a session means opening a *fresh* backend
connection. In pass-through auth mode the proxy never sees the client's
password (SCRAM is designed for that), so a fresh connection can only be
completed against a backend that does not challenge (trust); a challenging
backend fails the recovery with `08006` ("the proxy could not
authenticate to the replacement primary"), in transaction and statement pooling after it has
waited, for one `[health] check_interval_secs` at most, for a connection another session
releases. To fail over onto password-protected
(SCRAM-SHA-256 / MD5 / cleartext) backends, make the proxy the auth boundary:
`[auth] mode = "scram"` with a **plaintext** `auth_file` entry for the user —
the proxy then authenticates the client itself and uses the same secret as a
SCRAM client towards every backend connection it opens (this also removes the
former "scram mode needs a trust backend" restriction on the first connection).

Counters on `/metrics` and `/metrics/prometheus`: `tr_failovers_total`,
`tr_statements_reexecuted_total`, `tr_transactions_replayed_total`,
`tr_replay_failures_total`, `tr_unknown_outcome_errors_total`,
`tr_replay_cap_exceeded_total`, `tr_session_set_cap_exceeded_total`,
`tr_session_set_untracked_total`.

### Temporary tables and cursors after a failover (`[tr]`)

A session that holds a temporary table or a `WITH HOLD` cursor is ended with `08006` at a
failover. With the two switches below, both off by default, the proxy recreates them on the
new primary in the cases it can follow; every other case still ends with `08006`. They do
nothing under `tr_mode = "none"`.

```toml
[tr]
restore_temp_tables = false
restore_cursors = false
max_cursors_per_session = 16
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `restore_temp_tables` | bool | `false` | Run the session's `CREATE TEMP TABLE` statements again on the new primary. Only for tables declared with a column list that never received rows. Not covered: `CREATE TEMP TABLE ... AS`, `ON COMMIT ...`, other temporary objects, and a table the session wrote to. Only the `CREATE` statement runs again: an index or an `ALTER TABLE` made later is lost. |
| `restore_cursors` | bool | `false` | Declare the session's `WITH HOLD` cursors again on the new primary and skip the rows already fetched. Only for one read-only query without volatile functions and without `$n` parameters, read forward with a plain row count (`FETCH`, `FETCH n`, `FETCH NEXT`, `FETCH FORWARD n`, the same forms of `MOVE`, and `MOVE ABSOLUTE n`). |
| `max_cursors_per_session` | usize | `16` | Most cursors followed per session with `restore_cursors = true`. A session that declares more is ended with `08006` at a failover. Must be ≥ 1 when `restore_cursors = true`. |

**A restored cursor is not compared with the original one.** The original is a snapshot; the
restored one runs its query again on the data as it is then, and the proxy skips as many rows
as the client had fetched. The query therefore needs a stable result order (an `ORDER BY` on
unique columns). If rows before that position were inserted or deleted in the meantime, the
client misses rows or gets rows twice, without an error. A job that deletes the rows it has
just fetched must not use it.

### Commit-outcome token (`[commit_outcome]`)

When a backend fails between receiving a plain `COMMIT` and returning its acknowledgement,
transaction replay normally returns SQLSTATE `08007` (`transaction_resolution_unknown`).
With `[commit_outcome] enabled = true` (default `false`), `tr_mode = "transaction"`, and
non-sharded traffic, the proxy inserts a 128-bit random token row into `table` inside the
same transaction right before forwarding a plain single-statement `COMMIT` (or `END`) for a
write-bearing transaction. If the socket drops while `COMMIT` is in flight, recovery probes
`SELECT 1 FROM <table> WHERE token = '<hex>'` on the replacement primary:

- **Token present** — the transaction definitely committed; the proxy synthesizes `CommandComplete("COMMIT")` + `ReadyForQuery('I')` (and replays any pending committed GUCs onto the replacement connection).
- **Token absent** — the transaction definitely rolled back; the proxy replays the transaction (if replayable) with a fresh token and `COMMIT`, or returns SQLSTATE `40001` with `ReadyForQuery('I')` so the client can safely retry.
- **Probe error** — fails closed to SQLSTATE `08007`.

Read-only transactions (`BEGIN READ ONLY` / `SELECT`-only) skip the token insert.

```toml
[commit_outcome]
enabled = false
table = "public.helios_commit_outcomes"
auto_create_table = true
retention_secs = 3600
prune_interval_secs = 300
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | bool | `false` | Enable pre-`COMMIT` token stamping and post-failover outcome resolution. |
| `table` | string | `"public.helios_commit_outcomes"` | Unquoted SQL identifier (`name` or `schema.name`, ASCII `[A-Za-z_][A-Za-z0-9_]*`, max 63 bytes per segment). Schema: `(token TEXT PRIMARY KEY, created_at BIGINT NOT NULL)`. |
| `auto_create_table` | bool | `true` | Issue `CREATE TABLE IF NOT EXISTS` once per `(node, db)` while idle on a primary. Set `false` when pre-created by a DBA. |
| `retention_secs` | u64 | `3600` | Seconds to retain token rows before pruning (must be `>= 60` when `enabled = true`). |
| `prune_interval_secs` | u64 | `300` | Interval in seconds between background prune passes using `[health]` credentials (`0` disables pruning). |

When `auto_create_table = false`, grant the application role `INSERT` and `SELECT` on `table`, and grant the `[health]` pruning role `DELETE` on `table` (if `prune_interval_secs > 0`).

Metrics exposed on `/metrics/prometheus` and `/api/stats`: `tr_commit_outcome_stamped_total`, `tr_commit_outcome_resolved_committed_total`, `tr_commit_outcome_resolved_aborted_total`, and `tr_commit_outcome_replayed_total`.

---

## Admin API Security

The admin API runs privileged operations (arbitrary SQL via `/api/sql`, forced failover
via `/api/chaos`, migration cutover, branch `CREATE`/`DROP DATABASE`, replay/shadow
against operator-chosen targets), so its exposure is guarded at startup:

- **Default bind is loopback** (`127.0.0.1:9090`). A fresh install is safe.
- If `admin_address` parses to a **non-loopback** IP **and** `admin_token` is unset
  **and** `admin_allow_insecure` is `false`, the proxy **refuses to start** with a
  descriptive error. Fix it by setting `admin_token`, binding to `127.0.0.1`, or
  setting `admin_allow_insecure = true` (only when you front the admin port with your
  own authenticating proxy / network policy).
- When `admin_token` is set, every admin endpoint requires
  `Authorization: Bearer <token>`, except the health probes (`GET /health`,
  `/health/live`, `/health/ready` and their aliases `/healthz`, `/livez`, `/readyz`) and
  the static dashboard page (`/`, `/ui`), which asks for the token itself.

Startup validation also rejects `health.check_interval_secs = 0` (a zero interval would
panic the health-check timer and silently stop probing).

---

## Admin API Tunables (`[admin]`)

Tunables of the admin API. Its address and token stay the top-level keys
`admin_address`, `admin_token` and `admin_allow_insecure` above. An absent `[admin]`
block changes nothing.

```toml
[admin]
stats_max_items = 1000
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `stats_max_items` | usize | `1000` | Most entries `GET /api/stats` reports in one list (`nodes.items`, `tenants.items`). A longer list is sorted, cut to this many entries, and reports `"truncated": true` with its full length in `count`. Must be ≥ 1 (`validate()` rejects `0`). Read once at startup. See [GET /api/stats](admin-api.md#get-apistats--schema_version-1). |

---

## Runtime (`[runtime]`)

Which threads serve the PostgreSQL-wire client connections. Since `3.6.0`, the default is
`thread_per_core` (`pin_cores = false`, `driver = "auto"`): a fixed number of worker
threads, each with its own event loop and least-loaded dispatch. `work_stealing` (Tokio's
multi-threaded scheduler, where any thread can run any session) remains available via
config or `--runtime-mode work_stealing`. The section is read at startup only: **every
key needs a restart** (or a `SIGUSR2` handoff).

```toml
[runtime]
mode = "thread_per_core"         # thread_per_core (default) | work_stealing
workers = 0                      # 0 = as many as the process may run at once
pin_cores = false                # true recommended on dedicated Linux PostgreSQL hosts
driver = "auto"                  # auto | epoll
metrics_flush_interval_ms = 100
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `mode` | string | `"thread_per_core"` | `thread_per_core` (default since `3.6.0`) or `work_stealing`. The other keys except `workers` apply only with `thread_per_core`. |
| `workers` | usize | `0` | Number of worker threads, at most `1024`. `0` = honors `TOKIO_WORKER_THREADS`, else as many as the process may run at once (its CPU affinity mask or container CPU limit). |
| `pin_cores` | bool | `false` | Pin each worker to one CPU of the process's affinity mask, one per physical core first. Linux only. Defaults to `false` to avoid contention on containers, macOS/BSD, and co-located HeliosDB-Nano hosts; set `true` on dedicated Linux PostgreSQL hosts. With `workers = 0`, workers are not pinned when a container CPU limit allows fewer of them than the mask has CPUs; set `workers` to pin them. A worker that cannot be pinned still runs; startup logs a warning. With more workers than CPUs, workers share CPUs. |
| `driver` | string | `"auto"` | I/O driver of the workers: `auto` (the platform's own: `epoll` on Linux, `kqueue` on macOS/BSD) or `epoll` (Linux-only). |
| `metrics_flush_interval_ms` | u64 | `100` | How often a worker adds its own counts of queries and bytes to the counters on `/metrics` (≥ 1). It also does so after 64 queries or 64 KiB, so these counters can lag by this long. |

### Subsystem Runtime Defaults

Measured in the [`v3.6.0` paired benchmark matrix](benchmarks/proxy-3.6.0-userpath-and-tpc-2026-12.md) (`128/128` cells across PostgreSQL `18.4` and HeliosDB-Nano `5.5.0`, `workers = 4`, `0` regressions):

| Subsystem / Deployment | Recommended `[runtime]` | Measured Gain vs `work_stealing` (and vs `v3.5.1`) | Notes |
|---|---|---|---|
| **Dedicated Linux PostgreSQL `14–18` (`transaction` pooling)** | `mode = "thread_per_core"`, `pin_cores = true`, `driver = "auto"` | **`+39.59%`** mean TPS (up to **`+94.4%`** vs `v3.5.1` on `tx/64/write`) | 1:1 physical-core pinning maximizes locality when proxy does not contend with co-located DB threads. |
| **HeliosDB-Nano (co-located / shared host / containers)** | `mode = "thread_per_core"`, `pin_cores = false`, `driver = "auto"` | **`+36.77%`** mean TPS (up to **`+88.9%`** vs `v3.5.1` on `tx/64/read`) | Unpinned avoids core-0..3 contention with Nano workers (`+36.77%` unpinned vs `+32.91%` pinned). |
| **macOS / BSD** | `mode = "thread_per_core"`, `pin_cores = false`, `driver = "auto"` | Uses `kqueue` | Zero startup warnings; `driver = "epoll"` is rejected on non-Linux hosts. |
| **WASM CPU-heavy hooks / Gateway-dominated (HTTP, GraphQL, MCP) / Skewed long-lived `session` pooling** | `mode = "work_stealing"` (opt-out) | Hot-path transaction-pooling wins (`+30.4%..+35.1%` vs `v3.5.1`) still apply | Prevents synchronous plugin hooks or skewed long-lived sessions from stalling one single-threaded worker core. |

With `mode = "thread_per_core"`:

- A new connection goes to the worker with the fewest connections and stays there until it
  ends. A worker does not take over sessions of a busier one, so a few busy sessions on one
  worker compete for its CPU while others are idle.
- `[pool]`, `[pool_mode]`, `[limits]` and tenant limits hold for all workers together. Idle
  backend connections are shared: a worker that has none takes one another worker parked.
- Only client connections run on the workers. The accept loop, the admin API, the gateways,
  the health checks and other background work stay on the coordinator runtime threads.
- With `[sharding] two_phase_journal_dir`, a commit over several PostgreSQL shards offloads its
  `fsync` calls onto a dedicated `"hdb-2pc-journal"` writer thread (since `4.1.0`, replacing
  `4.0.0`'s per-call `spawn_blocking`), so sibling non-2PC sessions on the same worker do not
  stall. Concurrent `Preparing` / `Committing` flushes coalesce via group commit
  (`group_commit_enabled = true`, `group_commit_max_batch = 64`), and `Completed` /
  `RolledBack` end records piggyback on the next durable flush (or `end_record_flush_ms = 250`).
  Place the journal on a fast NVMe/SSD volume for peak durable cross-shard throughput.
- Startup fails if a worker cannot start its event loop or if `driver = "epoll"` is requested on a non-Linux OS.

`GET /runtime` (also `GET /api/runtime`) on the admin API shows the mode, the number of
workers, the CPUs they are pinned to and the connections of each worker: see
[GET /runtime](admin-api.md#get-runtime). The flags `--runtime-mode`, `--runtime-workers`,
`--runtime-driver` and `--runtime-pin-cores` override the section, with and without
`--config`.

Measure with your own traffic when tuning `pin_cores` or comparing against `work_stealing`.

---

## Pool Mode (`[pool_mode]`)

Controls Session/Transaction/Statement pooling.

```toml
[pool_mode]
mode = "transaction"
max_pool_size = 100
min_idle = 0
idle_timeout_secs = 600
max_lifetime_secs = 0
acquire_timeout_secs = 0
reset_query = "DISCARD ALL"
# prepared_statement_mode: "named" in session pooling, "track" in transaction/statement pooling
skip_clean_reset = false
multiplex_session_settings = false
reset_on_owner_change = false
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `mode` | string | `"session"` | Pooling mode: `session` (a client keeps its backend connection), `transaction` (the connection returns to the pool when the client is outside a transaction block: after each autocommit statement, or at a transaction's end), `statement` (it returns after every statement, so no transaction block may stay open across statements: a lone `BEGIN` / `START TRANSACTION` is refused with `0A000` on either protocol and the session goes on; a block that one request opens and ends, such as `BEGIN; ...; COMMIT` in one query or an extended cycle's implicit transaction, runs; a request that leaves a block open anyway is answered, then its session ends with FATAL `0A000` and its connection is closed, so the backend rolls the block back, as in PgBouncer's statement mode). Prepared statements work in both pooled modes (`prepared_statement_mode`). Read at startup (a SIGHUP keeps the running mode). |
| `max_pool_size` | u32 | `100` | Most idle connections parked per `(node, user, database)` identity (at least 1) in the pooled modes; `[limits] max_total_idle_backend_conns` caps them across identities. Not a cap on a node's connections: that is `[pool] max_connections`. Read at startup. |
| `min_idle` | u32 | `0` | Pooled modes: idle connections the idle reaper keeps ready per identity a session parked a connection of within the idle timeout. Every `[limits] pool_reap_interval_secs` it opens the missing ones ahead of use (never waiting for a node or tenant slot, never above `max_pool_size`), and the idle timeout spares the newest `min_idle` of each identity (the max lifetime does not). Opening a connection without a client needs a credential the proxy holds (`[auth] auth_file` plaintext entry) or a trust backend; with pass-through auth an identity whose backend asks for a password is never opened ahead of use, a warning is logged once, and no node fault is recorded. `0` = none. Must be ≤ `max_pool_size`. |
| `idle_timeout_secs` | u64 | `600` | Pooled modes: close a parked connection idle this long. With `[pool] idle_timeout_secs` also set, the smaller non-zero value applies. `0` = never. |
| `max_lifetime_secs` | u64 | `0` | Pooled modes: a pooled connection older than this is closed instead of being parked (at the end of a transaction), dropped when it would be handed out, and closed by the idle reaper. A connection in use, and every session-pooling connection, is never closed for its age. With `[pool] max_lifetime_secs` also set, the smaller non-zero value applies. Counted in `/api/stats` `pools.idle_pool.lifetime_expired_total` and `heliosdb_proxy_pool_lifetime_expired_total`. `0` = no limit. |
| `acquire_timeout_secs` | u64 | `0` | Pooled modes: one deadline over opening a backend connection for a session (not its first, whose authentication the client takes part in): the node and tenant slot waits, the reconnect permit, the connect, the authentication and the retries of a backend at `max_connections`. On expiry the request is refused with SQLSTATE 53300 (the session goes on; no node fault) and counted in `acquire_timeouts_total`. `0` = only the individual bounds apply (`[limits] backend_slot_wait_ms`, `[pool] acquire_timeout_secs`). |
| `reset_query` | string | `"DISCARD ALL"` | SQL run when a connection returns to the pool. When the default `DISCARD ALL` fails with SQLSTATE `0A000`, `42601`, or `XX000` at idle (`'I'`), such as on upstream poolers (`PgBouncer`, `Supavisor`) or partial-SQL engines (`HeliosDB-Lite`, `CrateDB`, `QuestDB`), the reset path falls back once to `"RESET ALL; DEALLOCATE ALL"`. |
| `prepared_statement_mode` | string | `"named"` in session pooling, `"track"` in transaction/statement pooling | How prepared statements live across the connections a session borrows (see below). Session pooling accepts only `named`; `named` with transaction or statement pooling is a startup error. |
| `skip_clean_reset` | bool | `false` | Transaction/Statement pooling only: park a connection whose client SQL appears to touch **no** session state (no `SET`/GUC, temp table, prepared statement, `LISTEN`, advisory lock, or opaque SQL function call) *without* running `reset_query`, saving a round-trip per clean transaction. Explicit UDF calls force a reset, but server-side **triggers, views, column defaults, custom operators, and rewrite rules** can mutate session state without appearing in client SQL. Keep `false` (default) when sharing one DB login across untrusted tenants or when such server-side objects mutate session state. See [Fast Shared Connections](recipes/fast-shared-connections.md) and [PG 18.4 benchmark](benchmarks/proxy-4.0.0-reset-on-owner-change.md). |
| `multiplex_session_settings` | bool | `false` | Transaction/Statement pooling only: track session-level `SET` / `RESET` GUCs (including custom two-part RLS GUCs such as `SET app.tenant_id = '42'`), tag each pooled connection with a 256-bit SHA-256 digest of its effective settings, prefer an idle connection already carrying that exact digest, and replay `RESET ALL` + tracked `SET`s (one round trip each) when leasing a connection with a different digest. A matching connection needs no extra round trip, but only a connection that served simple-protocol statements keeps its settings in the pool: after a prepared statement (extended protocol) it is reset with `reset_query`, and the settings are sent again at the next lease. Sessions holding temp tables, cursors, `LISTEN` or advisory locks still run `reset_query` when released. |
| `reset_on_owner_change` | bool | `false` | Transaction/Statement pooling only (no-op in `session` mode). `false` (default) enforces strict PgBouncer-compatible unconditional `reset_query` execution on every transaction release. Opting into `true` for high-throughput same-owner prepared workloads skips unconditional release resets and records owner identity `(user, database, role, tenant, startup options, tracked GUCs, role_changed)` plus prepared-statement signatures (`PooledPreparedState`). Different owners receive a fail-closed pipelined `DISCARD ALL` (with `RESET SESSION AUTHORIZATION; RESET ROLE;` when role changed). Even for the **same owner**, the proxy automatically forces a fail-closed reset before the next borrower's first statement whenever the prior lease touched `non_guc_dirty \|\| session_locks` (`CREATE TEMP TABLE`, `LISTEN`, session-level `pg_advisory_lock`, `DECLARE ... WITH HOLD` cursors, SQL `PREPARE`, direct `set_config(..., false)`, untracked `SET`s, `DO` blocks, or SQL function calls), while clean same-owner prepared workloads reuse sockets and statements with `0` reset RTTs (`0` `P_0` / `42P05` collisions). **Server-side caveat:** triggers, views, column defaults, custom operators, and rewrite rules remain outside static client SQL inspection; keep `reset_on_owner_change = false` when sharing a single DB user across distinct tenants/clients if server-side objects mutate session state. See [Fast Shared Connections](recipes/fast-shared-connections.md) and [PG 18.4 benchmark](benchmarks/proxy-4.0.0-reset-on-owner-change.md). |
| `overrides` (`[[pool_mode.overrides]]`) | array of tables | `[]` | Optional per-route reset overrides (`name`, optional exact matchers `database`, `user`, `tenant`, plus `reset_on_owner_change` and/or `skip_clean_reset`). Precedence per knob: explicit `[[multi_tenancy.tenant_settings]]` (`reset_on_owner_change`, `skip_clean_reset`) > first matching `[[pool_mode.overrides]]` rule > global `[pool_mode]` defaults (fail-closed `false`). Sessions with different effective reset policies are pooled in physically disjoint buckets (`\0rp=1..3`), so relaxed pools never share backend connections with strict sessions. |

The keys that only act in transaction/statement pooling (`[pool] min_connections`,
`idle_timeout_secs`, `max_lifetime_secs`, `test_on_acquire`, `[pool_mode] min_idle`,
`max_lifetime_secs`, `acquire_timeout_secs`, a `prepared_statement_mode` other than
`named`, a tenant's `pool_max_idle`) are warned about at startup when set with `mode =
"session"`, and refused under `strict_config`.

**Which clients share connections.** In transaction and statement pooling a client only gets a
connection that was opened with the same user, database and startup parameters as its own, because
`DISCARD ALL` restores the settings a connection was started with. `application_name` is not
compared: a reused connection shows the name that the client which opened it had sent. Clients that
should share connections must send the same startup parameters.

**Pass-through authentication limits the pooled modes.** With `[auth] mode = "passthrough"`
(the default) the proxy does not hold the users' passwords. In transaction and statement
pooling a session borrows a connection whenever it needs one, and when no idle connection of
its user, database and startup settings is left the proxy has to open a new one. A backend
that asks for a password then refuses it. With Transaction Replay on, which is the default,
the request then waits for a connection that another such session releases, for one `[health]
check_interval_secs` at most (5 seconds by default) and never longer than
`write_timeout_secs`; if none comes free, the session is ended with `08006`. With `tr_mode =
"none"` or `tr_enabled = false` the session is ended with `57P01` at once. Use `[auth] mode =
"scram"` with an `auth_file` that holds the passwords in plain text, or a backend that trusts
the proxy's address.

### Pooling Modes

| Mode | Returns To Pool | Best For |
|------|-----------------|----------|
| `session` | When the client disconnects (1:1 client↔backend). | Prepared statements, long-running sessions, legacy apps. |
| `transaction` | After `COMMIT`/`ROLLBACK`. | Web apps, microservices, connection-starved environments. |
| `statement` | After each statement. | Simple read-heavy workloads without multi-statement transactions. |

### Prepared Statement Modes

| Mode | Pooling | Behavior |
|------|---------|----------|
| `named` | session | Prepared statements stay on the session's own connection; protocol-level named statements are prepared again on a replacement after a failover re-home. The only value session pooling accepts. |
| `track` | transaction, statement | Named protocol-level statements are kept in the session's registry and prepared again (out of band) on whichever connection runs them. Statements prepared with SQL `PREPARE` are tracked too: the session keeps each `PREPARE` text (bounded by `[limits] max_prepared_statements` and `max_prepared_bytes`; a `PREPARE` beyond them is refused with 54000), and before a statement that uses one (`EXECUTE name`, `EXPLAIN ... EXECUTE name`, `CREATE TABLE ... AS EXECUTE name`, `DEALLOCATE name`) runs on a connection that lacks it, the proxy runs the `PREPARE` there first (inside a transaction block under a savepoint, so a refused one leaves the transaction as it was; a refused one is not retried and the statement goes to the backend as written). `DEALLOCATE` and `DISCARD ALL` forget them. On the extended protocol this happens at a cycle start, unless the cycle uses the unnamed statement of an earlier cycle. |
| `disable` | transaction, statement | A named protocol-level `Parse`, and a SQL `PREPARE` (simple Query or `Parse`), is refused with SQLSTATE 0A000; on the extended protocol the error is sent and the cycle discarded up to its `Sync`. Unnamed statements work as usual. |

---

## Connection Pool (`[pool]`)

Per-node bounds and connection-level timeouts. *(Optional section: every key has a default.)*

```toml
[pool]
min_connections = 0
max_connections = 0
idle_timeout_secs = 0
max_lifetime_secs = 0
acquire_timeout_secs = 30
test_on_acquire = true
backend_protocol_version = "3.0"
forward_hdb_params = false
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `min_connections` | usize | `0` | Pooled modes: backend connections (in use and parked) the proxy keeps open to each enabled, healthy node. The idle reaper opens the missing ones ahead of use with the identity the node served most recently (never waiting for a slot), and the idle timeout does not close a node's parked connections below it. Same credential rule as `[pool_mode] min_idle`. `0` = none. Must be ≤ each node's cap. |
| `max_connections` | usize | `0` | Most backend connections (in use and parked) the proxy keeps to each node; a `[[nodes]] max_connections` overrides it for its node. A full node first gives up one idle pooled connection, then waits up to `[limits] backend_slot_wait_ms`, then refuses with SQLSTATE 53300 (at startup a FATAL; on a later connection, the request, and the session goes on). In the pooled modes a connection released while a session waits for its node is closed instead of parked, so the waiter gets the slot at once (`handed_over_total`). Health and topology probes are not counted. `0` = unlimited. Must be ≤ `Semaphore::MAX_PERMITS`. Read at startup (a SIGHUP keeps the running value); `/pools` reports each node's connections. |
| `idle_timeout_secs` | u64 | `0` | Pooled modes: idle timeout of a parked connection; the smaller non-zero of this and `[pool_mode] idle_timeout_secs` applies. `0` = off. |
| `max_lifetime_secs` | u64 | `0` | Pooled modes: lifetime of a pooled connection (see `[pool_mode] max_lifetime_secs`); the smaller non-zero of the two applies. `0` = off. |
| `acquire_timeout_secs` | u64 | `30` | TCP connect timeout of a backend connection, and how long a connection the backend refuses at its `max_connections` (53300) keeps being retried: each retry first closes one idle pooled connection to that node, and only after this timeout does the client receive the 53300. A read offloaded to a standby does not wait: it runs on the primary at once. Must be ≥ 1. |
| `test_on_acquire` | bool | `true` | Pooled modes: probe a parked connection for liveness (one non-blocking read) when it is handed out, and drop one the backend closed while it was parked. `false` skips the probe: a connection whose first write then fails (the backend reset it while it was parked) is replaced by a fresh dial once and the request sent again, with no node fault recorded (`stale_lease_redials_total`); a request that reached a connection the backend had closed fails like any lost connection. |
| `backend_protocol_version` | string | `"3.0"` | PG wire protocol version negotiated with backends when the client also speaks that version or newer: `"3.0"` or `"3.2"` (PostgreSQL 18 variable-length `CancelKeyData`, 4–256 bytes). When `"3.2"` is configured and a backend rejects `3.2` startup with SQLSTATE `0A000`, the proxy automatically downgrades once to `"3.0"`. |
| `forward_hdb_params` | bool | `false` | Whether to relay internal HeliosDB `hdb_*` `ParameterStatus` frames (`hdb_shard_id`, `hdb_shard_epoch`, `hdb_node_id`, …) to clients during startup and active relay. When `false`, the proxy still captures `hdb_*` and `server_version` metadata into `GET /topology` `shardNodes` while suppressing non-standard `hdb_*` frames from PostgreSQL clients. |

---

## Load Balancer (`[load_balancer]`)

*(Optional section: every key has a default.)*

```toml
[load_balancer]
read_strategy = "round_robin"
# write_strategy = "round_robin"
read_write_split = true
standby_reads = "async"     # "async" | "sync" | "primary"
read_your_writes_ms = 1000
latency_threshold_ms = 0
latency_readmit_ratio = 0.7
latency_smoothing = 0.3
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `read_strategy` | string | `"round_robin"` | Read routing strategy (see below). |
| `write_strategy` | string | *(inherits `read_strategy`)* | Optional strategy (`round_robin`, `weighted_round_robin`, `least_connections`, `latency_based`, `random`, `power_of_two`) used to select among healthy active writers when `[topology] multi_writer = true` (CockroachDB nodes, Citus coordinators, Aurora Limitless routers). |
| `read_write_split` | bool | `true` | Route writes to the primary and, per `standby_reads`, reads to standby/replica nodes. `false`: every statement stays on the session's node (the primary). |
| `standby_reads` | string | `"async"` | Which standbys serve reads: `async` — any healthy standby or read replica, which may lag the primary; `sync` — only synchronous standbys (`[[nodes]] synchronous = true`, or Patroni's `sync_standby` member with `[topology] provider = "patroni"`), reads stay on the primary while there is none; `primary` — reads stay on the primary. |
| `read_your_writes_ms` | u64 | `1000` | For this long after a session sends a write — or `SET`, a transaction statement, or any statement the proxy cannot show is a side-effect-free read (`CALL`, `DO`, a function that may write) — its reads stay on the primary, so it reads back what it just wrote despite replica lag. `0` disables. A `/*helios:route=standby*/` hint overrides it. |
| `latency_threshold_ms` | u64 | `0` | A standby or read replica whose smoothed health-probe latency is above this many milliseconds serves no offloaded reads (they go to the other eligible standbys, else the primary), and a session's sticky read node is dropped once it crosses it. It serves reads again once the smoothed latency is below `latency_readmit_ratio` of the threshold. A node not probed yet counts as eligible. Probes with `[health]` credentials include connect and authentication time, so set the threshold above a remote standby's normal probe time. Writes are never affected. `0` = off. |
| `latency_readmit_ratio` | f64 | `0.7` | The fraction of `latency_threshold_ms` a held-out node's smoothed latency must fall below to serve reads again. In (0, 1]. |
| `latency_smoothing` | f64 | `0.3` | Weight of the newest probe in a node's smoothed latency (an exponential moving average; `1` uses the last probe alone). In (0, 1]. |

### Read offload

With `read_write_split = true` and `standby_reads` other than `primary`, a statement runs on
a standby only when the proxy can show it is a side-effect-free read:

- one `SELECT`, `VALUES`, `TABLE` or `WITH` statement that transaction replay classifies as a
  read: every word in front of a `(`, built-in functions such as `count` and forms such as
  `IN (...)` included, must be listed in `tr_read_functions`, it has no `INTO`, and a `WITH`
  contains no `INSERT`, `UPDATE`, `DELETE` or `MERGE`;
- without a row-locking clause (`FOR UPDATE`, `FOR SHARE`, …), and without a function that
  answers about the primary or fails during recovery (`pg_is_in_recovery()`, the WAL-position,
  replay-status, transaction-id and snapshot functions);
- outside an explicit transaction. `BEGIN` goes to the primary and the whole transaction
  stays there;
- for the extended protocol, every statement the `Sync`-terminated batch executes must
  qualify (a batch split by `Flush` stays on the primary). A `Bind` of a named statement
  prepared earlier is classified from that statement's SQL, and is re-prepared on the
  standby when needed;
- not part of a cycle a backend already holds open. Everything the client sends after a
  `Flush` forwarded part of a cycle, or after an extended-protocol `COPY` ended, up to and
  including the `Sync` or `Query` that settles it, goes to the connection holding that
  cycle, whatever a hint, read offload or the node's health would pick for a new request:
  only that backend can finish the cycle. If that connection is gone, the request fails
  like any statement whose backend failed (`tr_mode`), with an unknown outcome: part of
  its cycle ran there, so it is never re-run alone on a replacement connection. After a
  `Flush`-forwarded part the session closes; a `Sync` or `Query` continuing an ended
  extended `COPY` (whose rows died uncommitted with the connection) gets `08007` and the
  session goes on (`tr_mode = none`: `57P01`, and the session closes).

Everything else (writes, `SET`, `SHOW`, `COPY`, `EXPLAIN`, functions that may write, a
`/*helios:route=primary*/` hint) runs on the primary. A `/*helios:route=standby*/` hint
sends a statement the proxy cannot classify to a standby, but never one it classifies as
a write or transaction control; `/*helios:node=<name>*/` still targets that node.

A session's offloaded reads stay on one standby while it remains eligible (healthy, circuit
closed, within `[lag_routing] max_lag_bytes`, synchronous for `sync`), so its reads do not
alternate between standbys at different replay positions. With no eligible standby the
primary serves the read. A result a standby served is never stored in the query cache or
the edge cache: it may predate a write the cache was just invalidated for. Counters:
`heliosdb_proxy_reads_offloaded_total`, `heliosdb_proxy_read_mirror_failures_total`.

**Session state.** Session-level `SET`/`RESET` go to the primary and are mirrored onto a
standby connection before its next read (`RESET ALL`, then the session's settings, once per
change; session pooling only, since transaction and statement pooling reset connections
anyway). That covers the simple protocol and extended-protocol `SET`/`RESET`/`DISCARD
ALL`, alone or batched, as JDBC, Npgsql and tokio-postgres send them; inside a
transaction a `SET` applies when the transaction commits, in either protocol. Comments,
such as sqlcommenter tags, do not hide a statement from this tracking or from read
classification. `RESET ALL` keeps `SET ROLE` and `SET SESSION AUTHORIZATION`, as in
PostgreSQL; `DISCARD ALL` resets them. While the session's default isolation level is
SERIALIZABLE its reads stay on the primary (a hot standby refuses them). A session that
creates state only its primary connection holds keeps its reads on the primary for the
rest of its life: temporary tables (`CREATE TEMP …`, `SELECT … INTO`), cursors
(`DECLARE`), SQL `PREPARE`, `LISTEN`, `LOAD`, `set_config()`, a multi-statement simple
query, an extended-protocol cycle whose settings the proxy cannot tell (see Transaction
Replay Modes above), more tracked `SET`s than
`[limits] tr_max_session_set_statements`, or a `SET` the standby refuses.

**Authentication.** A standby connection is opened by the proxy itself. With the default
pass-through auth (`[auth] mode = "passthrough"`) the proxy holds no password for that, so a
standby that requires one refuses it: the read is served by the primary, the session keeps
its reads there, and later sessions of the same user and database without a credential skip
that standby (one warning per standby, user and database; other logins keep offloading, and
`heliosdb_proxy_read_mirror_failures_total` counts the fallbacks). A SIGHUP reload lets them
try again. To offload with password-protected standbys, use `[auth] mode = "scram"` with an
`auth_file` holding the users' passwords, or let the standbys trust the proxy's address.

**Connections.** In session pooling a session that has offloaded a read keeps one standby
connection besides its primary connection for its lifetime: size the standbys'
`max_connections` (and `[[nodes]] max_connections`) for the session count. The idle
session's primary connection is the one watched for backend loss; a standby connection
that died while idle is replaced before its next read.

**Consistency.** A read on an asynchronous standby can miss a write committed just before
it. `read_your_writes_ms` keeps a session's reads on the primary for a while after its own
writes; it does not cover other sessions' writes. For stronger guarantees bound the lag with
`[lag_routing] max_lag_bytes`, or use
`standby_reads = "sync"` with the primary's `synchronous_commit = remote_apply` (with `on`,
a synchronous standby has the commit flushed but not necessarily applied yet).

### Routing Strategies

| Strategy | Description |
|----------|-------------|
| `round_robin` | Rotate through nodes equally. |
| `weighted_round_robin` | Rotate proportionally to each node's `weight`. |
| `least_connections` | Route to the node with the fewest live sessions currently attached to it. |
| `latency_based` | Route to the node with the lowest measured health-probe latency. |
| `random` | Pick a node at random. |
| `power_of_two` | Sample two eligible nodes and pick the one with fewer attached sessions, breaking ties on measured latency (H-03). Cheaper and more herd-resistant than global least-connections. |

All strategies are applied to the healthy, enabled standbys after circuit-breaker and
lag exclusion; a strategy is only ever asked to choose among eligible nodes. The daemon
honors `[load_balancer] read_strategy` on the read path (the pre-1.8.1 daemon hardcoded
round-robin).

---

## Health Checks (`[health]`)

*(Optional section: every key has a default.)*

```toml
[health]
check_interval_secs = 5
check_timeout_secs = 3
failure_threshold = 3
success_threshold = 2
check_query = "SELECT 1"
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `check_interval_secs` | u64 | `5` | Interval between probes. **Must be ≥ 1** (0 is rejected at startup). |
| `check_timeout_secs` | u64 | `3` | Max wait for a probe response. |
| `failure_threshold` | u32 | `3` | Consecutive failures before marking a node unhealthy. |
| `success_threshold` | u32 | `2` | Consecutive successes before a node marked unhealthy is considered healthy again. |
| `check_query` | string | `"SELECT 1"` | Health-check query. Set `"auto"` to run `SELECT heliosdb_require_ready()` on HeliosDB backends and `SELECT 1` on PostgreSQL. Used only when `[health] user` is set; default credential-less probes use `SSLRequest`. |
| `user` / `password` / `database` | string / string / string | *(none)* | Optional credentials for the daemon's health and lag probes. When set, the daemon connects and runs `check_query` (and, for standbys, WAL-position lag probes) instead of the credential-less protocol probe. This login needs a free connection: on a server at its `max_connections` the check fails and the node is marked as failed, so give the user a reserved one (`reserved_connections` with the role `pg_use_reserved_connections` since PostgreSQL 16, `superuser_reserved_connections` for a superuser). |

---

## Topology (`[topology]`)

Authoritative primary tracking (H-01). Optional; absent = `provider = "static"`,
which preserves the historical behaviour (the configured `role = "primary"` node whose
health check passes is the primary).

```toml
[topology]
provider = "static"          # static | postgres | patroni | heliosdb
poll_interval_secs = 2
lease_timeout_secs = 10
user = "postgres"
# password = "${HELIOS_PROXY_TOPOLOGY_PASSWORD}"
database = "postgres"
# multi_writer = false
# patroni_endpoints = ["http://10.0.0.1:8008", "http://10.0.0.2:8008"]
# patroni_request_timeout_ms = 2000
# patroni_confirm_leader_lock = true
# patroni_ttl_secs = 30
# patroni_loop_wait_secs = 10
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `provider` | string | `"static"` | `static`: configured roles + the daemon health checker decide the primary. `postgres`: poll `pg_is_in_recovery()` on every configured node and treat the non-recovering node as the primary. `patroni`: poll the Patroni REST API (`GET /cluster`) and treat the cluster's running leader as the primary. `postgres` and `patroni` require the `postgres-topology` cargo feature — a config that requests them on a build without that feature is rejected at startup. `heliosdb`: poll the HTTP endpoint `/ready` (`/health` where it does not exist) of each HeliosDB node and treat the writable node that reports the role `primary`, `leader` or `standalone` as the primary; requires the `heliosdb-topology` cargo feature (part of `all-features`). |
| `poll_interval_secs` | u64 | `2` | Seconds between provider polls. **Must be ≥ 1** (0 is rejected at startup). |
| `lease_timeout_secs` | u64 | `10` | How long a provider observation stays authoritative without a refresh (H-02). When the provider cannot be reached, the write path stops after at most this long instead of proceeding on stale knowledge. **Must be ≥ 1**. |
| `user` | string | `"postgres"` | User for the provider's own probe connections. |
| `password` | string | *(none)* | Password for the probe user, if required. |
| `database` | string | `"postgres"` | Database the probe connects to. |
| `multi_writer` | bool | `false` | Permit multiple simultaneous writable nodes (`static` or `postgres` provider) without triggering single-primary split-brain fencing or `pg_control_checkpoint()` timeline probes. Automatically enabled when any node uses `multi_writer = true` or `role = "multi_writer" \| "coordinator" \| "router"`. |
| `patroni_endpoints` | list of URLs | `[]` | Patroni REST API base URLs (`http(s)://host:8008`), tried in order each poll; the first that answers is used. **Required** for `provider = "patroni"`; each must start with `http://` or `https://`. |
| `patroni_request_timeout_ms` | u64 | `2000` | Timeout for one Patroni REST request. **Must be ≥ 1**. |
| `patroni_confirm_leader_lock` | bool | `true` | *(patroni)* Count the leader `GET /cluster` names only while its own REST API answers `GET /primary` with 200, i.e. it holds Patroni's DCS leader lock (H-02). |
| `patroni_ttl_secs` | u64 | `30` | *(patroni)* The cluster's Patroni `ttl`. `lease_timeout_secs` must be below `patroni_ttl_secs - patroni_loop_wait_secs`, or startup fails. |
| `patroni_loop_wait_secs` | u64 | `10` | *(patroni)* The cluster's Patroni `loop_wait`. |
| `heliosdb_endpoints` | list of URLs | `[]` | *(heliosdb)* HTTP base URLs of the HeliosDB nodes; each must start with `http://` or `https://`. Empty = `http://<host>:<http_port>` of every `[[nodes]]` entry. |

When a provider is configured it is **authoritative for the write path**: writes go only
to the provider's leader (which must be an enabled `[[nodes]]` entry), the answer waits
rather than falling back to a configured role while no leader is known, and
`GET /topology` reports the leader plus an `authoritative` block with its authority
epoch (incremented on every observed leader change), `valid`, and the remaining lease.
This is how a real promotion moves the write destination without hand-editing
`proxy.toml` roles.

Unless [`[auto_promote]`](#automatic-promotion-auto_promote) is enabled, the proxy does not
initiate database promotion. A healthy `standby` is not a
writable primary: if the primary fails and no replacement is authorized,
`currentPrimary` becomes null and writes fail after `write_timeout_secs`.
Configure promotion and fencing in the database HA manager, then use a compatible
`postgres` or `patroni` provider to discover its result. `[ha] auto_failover = true`
is not a supported proxy configuration option, and enabling `ha-tr` does not add
a promotion loop. See [the failover setup guide](topology-providers.md#setting-up-automatic-routing-after-promotion).

**Fencing limits (H-02).** A proxy-side epoch/lease cannot fence a client that connects
directly to a database node: the proxy can only refuse to route, and it fails closed once
the lease expires (`valid: false`, writes wait). Preventing two sides of a partition from
both accepting writes requires enforcement by the database (synchronous replication and
promotion fencing) or by exclusive network/backend control. The proxy never advertises
zero-loss (RPO 0) for an asynchronous replica that has not acknowledged the last commit —
configure synchronous replication at the database if that is your requirement.

---

## Automatic promotion (`[auto_promote]`)

Opt-in and **off by default**. Requires `[topology] provider = "postgres"` (so the
proxy rediscovers the promoted node) and at least one enabled `role = "standby"`
node. **Single-proxy only**: two proxies with this enabled over one cluster can
promote different standbys. With Patroni or another HA manager, leave it off.

A `[fleet]` with `quorum_promote = true` makes a proxy ask its peers for a majority before it
promotes. That does not make several promoting proxies safe: a proxy does not yet remember
which candidate it voted for, so two proxies can both win a majority in one outage. Let an
external HA manager do promotion and fencing when more than one proxy runs.

Promotion happens only when the topology has had no primary for `down_after_secs`,
a fresh probe of every node finds no writable primary and no primary that runs but cannot be asked
(it is full, for example, or refuses the login; a node with `enabled = false` is asked too), the best-ranked standby (see
`prefer_sync_standby`) has a known lag within `max_lag_bytes`, and `fence_command` (if set)
exits 0. The old primary is never demoted: use `fence_command` to stop or isolate it.

| Key | Default | Meaning |
|---|---|---|
| `enabled` | `false` | Master switch. |
| `down_after_secs` | `30` | Primary must be absent this long. |
| `check_interval_secs` | `5` | Decision-loop period. |
| `max_lag_bytes` | `16777216` | Max last-sampled lag of the chosen standby. |
| `allow_unknown_lag` | `false` | Promote without a lag sample (needs no `[health] user`). |
| `cooldown_secs` | `300` | Minimum gap between promotions. |
| `max_attempts` | `3` | Failed attempts per outage before giving up. |
| `promote_timeout_secs` | `60` | Bound on promote and on verification. |
| `method` | `"pg_promote"` | `pg_promote`, `command` or `http`. |
| `promote_command` | `[]` | argv for `command`; env `HELIOS_PROMOTE_TARGET`, `HELIOS_PROMOTE_OLD_PRIMARY`. |
| `promote_url` | none | URL for `http`; POSTs `{"target","old_primary"}`. |
| `fence_command` | `[]` | argv run before promotion; non-zero exit aborts. |
| `fence_timeout_secs` | `30` | Bound on `fence_command`. |
| `prefer_sync_standby` | `true` | Rank standbys marked `synchronous = true` in `[[nodes]]` before the others, then by `priority`, then by replay LSN. |
| `state_path` | none | Path to the durable promotion vote state JSON file. When omitted, defaults to `HELIOS_AUTO_PROMOTE_STATE_PATH` or a per-cluster path under `$XDG_STATE_HOME/heliosdb-proxy`. |

Probes and `pg_promote` use `[topology] user/password/database`. Status:
`GET /api/promotion`. Nano has no fenced promote of its own; use `method = "command"`
with your own tooling.

---

## Switchover Hold Gate (`[switchover]`)

Controls the request-boundary switchover hold gate (`GET/POST /api/switchover`,
`/api/migration/cutover`, `[auto_promote]`, and optional leader-loss holds) plus
reconnect wait backoffs. Always compiled in; when idle, each request pays one relaxed
atomic load.

```toml
[switchover]
max_hold_ms               = 5000
max_held_requests         = 10000
hold_reads                = false
auto_hold_on_leader_loss  = false
release_jitter_ms         = 100
reconnect_backoff_base_ms = 100
reconnect_backoff_cap_ms  = 2000
standby_redial_ms         = 100
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `max_hold_ms` | u64 | `5000` | Longest time a hold stays active (`1..=31536000000` ms). Then it ends by itself (`forced_releases_total`), and the waiting requests run against the write leader of that moment. A request that has waited `write_timeout_secs` is answered with SQLSTATE `57P03` and not run (`hold_timeouts_total`). |
| `max_held_requests` | usize | `10000` | Maximum requests held concurrently across all sessions (`>= 1`). Requests beyond the cap are refused immediately with SQLSTATE `53400` (`hold_refused_total`). |
| `hold_reads` | bool | `false` | Also hold autocommit read statements while a switchover hold is active; when `false`, standby-eligible reads keep flowing and only primary-bound requests wait. |
| `auto_hold_on_leader_loss` | bool | `false` | Automatically begin a bounded switchover hold when the topology poller or health checker observes loss of the write leader, releasing as soon as a new leader is observed. |
| `release_jitter_ms` | u64 | `100` | Uniform random `0..=release_jitter_ms` spread applied when releasing held requests after `release` or leader discovery (`0..=60000` ms), preventing a reconnect stampede. |
| `reconnect_backoff_base_ms` | u64 | `100` | Initial retry sleep when waiting for a healthy primary (`>= 1`). |
| `reconnect_backoff_cap_ms` | u64 | `2000` | Upper bound on the exponential primary-wait retry sleep (`>= reconnect_backoff_base_ms`). |
| `standby_redial_ms` | u64 | `100` | Pause before redialing a standby connection on read-offload error (`>= 1`). |

Sessions already inside an explicit transaction (`BEGIN ...`) are never held at the
gate so lock holders can finish and commit or abort before cutover completes.

---

## Batch Operations (`[batch]`)

Opt-in autocommit `INSERT` coalescing (`src/batch.rs`) on the PG-wire relay path. Off
by default.

```toml
[batch]
enabled     = false
tables      = ["public.events"]
max_rows    = 1000
max_wait_ms = 2
max_bytes   = 1048576
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | bool | `false` | Coalesce eligible concurrent autocommit single-row `INSERT INTO <table> (<cols>) VALUES (...)` statements (without `RETURNING`, `ON CONFLICT`, CTEs, or subqueries). |
| `tables` | list of strings | `[]` | Required when `enabled = true`: allowlisted permanent tables (`schema.table` or `table`). Statements targeting any other table run individually. |
| `max_rows` | usize | `1000` | Maximum single-row inserts combined into one multi-row `INSERT` (`>= 2`). |
| `max_wait_ms` | u64 | `2` | Maximum micro-batch collection window before flushing (`1..=60000` ms). |
| `max_bytes` | usize | `1048576` | Maximum combined SQL payload bytes per batch (`>= 1`). |

Batches are strictly partitioned by `(node, database, user, tenant, settings_digest)` so
two users, tenants, databases, or GUC environments never share a batch. Each member
receives its own `INSERT 0 1` `CommandComplete` + `ReadyForQuery` on commit, or the
backend error on failure; transport faults after dispatch surface `08007`
(`unknown_outcome_total` in `GET /api/stats` `batch`).

---

## Nodes (`[[nodes]]`)

One entry per backend. At least one node with `role = "primary"` is required.

```toml
[[nodes]]
host = "db-primary.internal"
port = 5432
http_port = 8080
role = "primary"
weight = 100
enabled = true
name = "primary-1"

[[nodes]]
host = "db-standby-1.internal"
port = 5432
role = "standby"
weight = 100
enabled = true
name = "standby-1"
tags = ["analytics", "vector"]
```

| Key | Type | Default | Required | Description |
|-----|------|---------|----------|-------------|
| `host` | string | — | Yes | Backend hostname or IP. |
| `port` | u16 | `5432` | No | PostgreSQL-protocol port. |
| `http_port` | u16 | `8080` | No | HTTP API port on the backend node (SQL API forwarding). |
| `role` | string | — | Yes | `primary`, `multi_writer` (or `multi-writer`), `coordinator`, `router`, `standby`, or `replica`. |
| `weight` | u32 | `100` | No | Load-balancing weight. |
| `synchronous` | bool | `false` | No | The standby replicates synchronously (it is listed in the primary's `synchronous_standby_names`). Only such standbys serve reads with `[load_balancer] standby_reads = "sync"`, and `[auto_promote] prefer_sync_standby` ranks them first. |
| `priority` | i32 | `0` | No | *([auto_promote])* Among standbys that may be promoted, the one with the higher priority is preferred. |
| `max_connections` | usize | `0` | No | Most backend connections this proxy keeps to the node at once, in use and parked idle alike (H-05); must be ≤ `tokio::sync::Semaphore::MAX_PERMITS`; `0` = unlimited (falls back to `[pool] max_connections`). A full node first gives up one idle pooled connection, then waits up to `[limits] backend_slot_wait_ms`, then refuses the request with SQLSTATE 53300 (the node is not marked unhealthy). Health and topology probes are not counted: keep the backend's own `max_connections` above the sum of every proxy's caps plus probes and admins. |
| `enabled` | bool | `true` | No | Whether the node is routable. Toggleable at runtime via the admin API. |
| `name` | string | *(none)* | No | Human-readable name for logs/metrics/admin/hints. |
| `tags` | list of strings | `[]` | No | Capability labels (e.g. `["analytics", "vector"]`) matched by `[schema_routing]` (`target = "analytics"`, `"vector"`, or `"tag:<label>"`) and `/*helios:route=vector*/`. |
| `multi_writer` | bool | `false` | No | Marks this `primary` node as a concurrent writer in a multi-writer topology (also enabled automatically for `role = "multi_writer" \| "coordinator" \| "router"`). |
| `tls_sni` | string | *(uses `host`)* | No | Optional TLS SNI server name used during outbound TLS verification when `[tls] backend_tls_mode` is `"prefer"` or `"require"` (for SNI-routed endpoints such as Neon or IP-addressed endpoints behind hostname certificates). |

### Node Roles

| Role | Description |
|------|-------------|
| `primary` | Read/write node. All writes and transaction-control statements route here. At least one writable node is required. |
| `multi_writer` / `multi-writer` | Concurrent read/write member (sets `multi_writer = true` and enables `[topology] multi_writer` routing via `[load_balancer] write_strategy`). |
| `coordinator` | Distributed coordinator primary alias (e.g. Citus coordinator nodes); implies `multi_writer = true`. |
| `router` | Distributed query router alias (e.g. AWS Aurora Limitless DB shard routers); implies `multi_writer = true`. |
| `standby` | Receives side-effect-free reads when `read_write_split` is on (see [Read offload](#read-offload) and `standby_reads`). Becomes a write destination only after external promotion and discovery by an authoritative provider, or an operator updates its configured role to `primary`. The proxy promotes it only with `[auto_promote]` enabled. |
| `replica` | Read-only replica. Not promotable; receives reads only. |

---

## TLS (`[tls]`)

Optional TLS termination for client connections. Omit the whole section to disable.
A `SIGHUP` reloads this section and the files it names: to rotate the certificate,
replace `cert_path` / `key_path` on disk and send `SIGHUP`; every new connection then
handshakes with the new certificate, established sessions keep the one they started
with, and a certificate or key that fails to load keeps the running TLS configuration
(logged as an error) rather than dropping to plaintext. Enabling or disabling the
section on reload takes effect for new connections the same way.

```toml
[tls]
enabled = true
cert_path = "/etc/heliosproxy/server.crt"
key_path = "/etc/heliosproxy/server.key"
ca_path = "/etc/heliosproxy/ca.crt"
require_client_cert = false
backend_tls_mode = "disable"
# backend_ca_path = "/etc/heliosproxy/backend-ca.crt"
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | bool | `false` | Enable TLS for client-facing connections. |
| `cert_path` | string | `""` | PEM server certificate path (required when `enabled = true`). |
| `key_path` | string | `""` | PEM private key path (required when `enabled = true`). |
| `ca_path` | string | *(none)* | CA cert for client-certificate verification (`require_client_cert = true`, `[auth] mode = "cert"`). |
| `require_client_cert` | bool | `false` | Require a valid client X.509 certificate signed by `ca_path`. |
| `backend_tls_mode` | string | `"disable"` | Outbound TLS policy for proxy→backend PostgreSQL connections (PG-wire relay, health/topology probes, and gateways): `"disable"` (plaintext), `"prefer"` (negotiate `SSLRequest` TLS when offered, fall back to plaintext if declined), or `"require"` (fail closed when the backend refuses TLS or presents an untrusted certificate). |
| `backend_ca_path` | string | *(none)* | Optional PEM CA bundle used to verify backend server certificates when `backend_tls_mode` is `"prefer"` or `"require"` (uses system roots when omitted). |

---

## Query Cache (`[cache]`)

In-process query-result cache. Only active with the `query-cache` feature and
`enabled = true`. Two tiers are always on: L1 (hot; per connection, keyed by the exact
text) and L2 (warm; shared, keyed by the statement's fingerprint — comments and
whitespace removed, literals kept in order, every word kept as written: HeliosDB-Nano
labels an output column as written, so `SELECT Name …` and `SELECT name …` return
different column names and never share an entry, and in a `client_encoding` such as SJIS
or BIG5 a letter byte can belong to a multi-byte character). Where HeliosDB-Nano reads a
statement otherwise than PostgreSQL, the fingerprint keeps the text as written: every
space and comment of a statement whose `AS OF` / `VERSIONS BETWEEN`, `SECURITY DEFINER` / `SECURITY INVOKER` or
`AS IDENTITY (…)` rewrite depends on them (`SELECT v AS of FROM t` loses its `FROM t`
there, `SELECT v AS  of FROM t` does not; `FROM xsecurity definer` reads the table `x`,
`FROM xsecurity  definer` the table `xsecurity`), of one with a string literal, dollar
quote, quoted identifier or comment holding one of those texts (HeliosDB-Nano's planner
and HeliosDB-Lite search the raw statement for `AS OF` and cut the clause up to a keyword
spelled with one space; `/* was offline */` holds `AS OF`), and of one naming a catalog
HeliosDB-Nano answers by matching the raw text (any `pg_…` or `information_schema` text:
its `pg_settings` and `pg_tables` read `name IN ('x')` and `name IN  ('x')`
differently). Whitespace is PostgreSQL 16's: `\v` included. **On a HeliosDB backend
the L2 key keeps every run of whitespace and every comment of every statement** (only
literal values are folded, and a dollar quote keeps its delimiters, so two texts share a
key only when they differ in literals alone), and so does the `[edge]` key: once a backend connection's startup reports a
`server_version` naming HeliosDB (HeliosDB-Nano sends `16.0 (HeliosDB Nano x.y.z)`,
HeliosDB-Lite `17.0 (HeliosDB-Lite 2.0)`), a process-wide sticky flag switches both keys
and retires every entry stored before; it is logged once. Those engines read comments,
spacing and case before they parse: HeliosDB-Lite's `SIMILAR TO` and `COLLATE` rewrites
take a quote inside a comment for the start of a literal, HeliosDB-Nano's point-lookup
fast path declines any statement holding a comment and looks its table up as written
while its planner folds the name, and its empty-projection rewrite matches `select from `
with single spaces only. The flag is set before the connection answers its first read,
so no entry from such a backend is keyed the PostgreSQL way. The L3 semantic tier is
opt-in, per key and per statement ([below](#semantic-tier-l3)).

`[cache] trust_backend_read_effects` defaults to `false` and applies to the
query cache and the independent edge cache, including when query caching is off.
By default, only `SELECT` followed by one nonnegative decimal int32 literal
(and optional final semicolon) can be cached. Other SQL still executes natively.
Setting this flag to `true` explicitly vouches that every otherwise eligible
read can skip repeated native execution without omitting hidden per-read actions
or hidden volatility (including time/random behavior), and that its stable result
depends only on the proved context and invalidation dependencies. A view, RLS policy, catalog
operator/type or hidden setting can violate that contract. `cache_tables`,
routing hints and TR trust do not grant it. All existing call, volatility,
transaction, scope, dependency and fill-race guards still apply. Restart to change.

The MCP tool-result cache has a separate `[mcp] trust_backend_read_effects = false`
default. Enabling it vouches both for safe-to-skip hidden read effects and for
equivalence of every pooled backend context sharing an owner/tool/SQL cache key,
including hidden/custom state, role defaults and backend/catalog generations.
It requires `tool_cache_enabled = true` as well. With the contract off, tools run
natively without cache consultation or cache/fresh advertisement. Manual cache
attachment cannot bypass the gate. The PG cache or TR trust flags do not grant
this MCP contract. Both contracts are startup settings and SIGHUP keeps the
running values. The public Rust cache APIs retain their explicit caller-owned
execution contract; attaching a gateway cache additionally requires this config.

Daemon result-cache keys include every startup parameter, the selected backend
node, and the effective settings returned by that backend's `SHOW ALL`. Routing,
connection acquisition and tracked-setting mirroring happen before lookup. By
default the proxy verifies settings before each candidate lookup and again before
publishing a native miss; a changed proof declines the fill, and a change of scope
retires this client's L1. Equal contexts still share L2/L3 entries. These probes add
backend work and a round trip even on a cache hit. Cache entries are not served
when a backend scope cannot be established, including during an outage. The
immutable-context option also requires a proved physical connection; a failed
replacement cannot inherit an old proof. Transaction/statement pool checkouts and
backend replacements obtain their own proof.

The HTTP gateway's `POST /sql` can use this result cache when its configured
backend is a `[[nodes]]` target, this proxy's own listener, or the logical
invalidation source is enabled with `[cache]`. Otherwise HTTP reads execute
natively and the daemon logs that it bypassed caching: without a visible C-02
write, a cached response could outlive a write through this proxy. Its key also
binds the backend endpoint, user, database, tenant, typed parameter values and
Neon array/object result shape. Results over the HTTP row/byte limits, errors,
session-dependent statements and detected function calls are never cached.
`trust_backend_read_effects` additionally vouches that the HTTP backend's
pooled contexts are equivalent, including hidden settings and role defaults;
without it only literal scalar `SELECT` statements are considered. The MCP
tool-result cache has its own separate key and trust contract.

`[cache] backend_context_immutable = true` reuses the proof for a physical
connection. Enable this only when the backend's effective execution context is
guaranteed immutable for that connection, including backend configuration reloads.
This opt-in provides a lower guarantee if the contract is violated. It also applies
to `[edge]` caching. Default `false`; restart to change it.

`[cache] proof_ttl_ms` (default `1000`, at most `300000`; takes effect on reload)
keeps each backend connection's proof for that long. The proof is a `SHOW ALL`
round trip on the connection that would run the read; reads after it on the same
connection reuse it while nothing but proven cacheable reads reached that
connection. It is taken again at the next cached read after:

- any other statement on that connection: a write, a `SET` or `RESET`, a
  `FunctionCall`, a statement the cache does not read, an extended batch that is
  not a cached read;
- any ParameterStatus the backend sends to the session (a reported setting
  changed);
- `proof_ttl_ms` since it was taken. This bounds how long a backend
  configuration reload (`pg_reload_conf()`, SIGHUP), which changes settings
  without telling the session, can go unseen by cached reads.

Under transaction and statement pooling the proof is parked with the connection. A
proof taken while the connection still held its reset settings (nothing but proven
cacheable reads ran on it since it was opened or last reset) survives the
`DISCARD ALL` reset, and the next lease reuses it within `proof_ttl_ms` if its
session has the same startup parameters. With any other `[pool_mode] reset_query`,
or when the reset reply reports a parameter, the next lease proves again. A lease
that only served a cache hit is parked again without the reset query, since nothing
but the proof reached it. Proofs taken and
reused are counted by `heliosdb_proxy_cache_scope_proofs_total` and
`heliosdb_proxy_cache_scope_proofs_reused_total`. `proof_ttl_ms = 0` proves before
every lookup and again before every store, as 2.2 did.

That per-read proof is several times the cost of a cheap read. Measured on
2026-11-16/17 with pgbench's select-only script (random keys, so about two reads in
three miss and store), 16 clients, session pool mode, one PostgreSQL 18.4 on the same
host: with `[cache] enabled = true` and `trust_backend_read_effects = true` the proxy
answered about 4 200 reads per second over the simple protocol and 4 400 over the
prepared protocol, against 66 000 and 84 000 with `backend_context_immutable = true`
added (a build from before the proof existed measured 68 000 over the simple protocol
in the same run). Under the default proof the cache pays off only for reads that cost the backend
clearly more than two `SHOW ALL` statements; `proof_ttl_ms` (3.0.0) removes most of
that cost without the immutability contract.

#### Extended-protocol reads

`[cache] extended_protocol` (restart to change it) says which reads sent with the
extended protocol the query cache answers:

| Value | Reads looked up |
|---|---|
| `"hint"` (default) | Only a statement whose text asks for it with the cache hint `/*helios:cache=on*/` (also `yes`, `true`, `enable`, `all`), placed after the statement: `SELECT abalance FROM accounts WHERE aid = $1 /*helios:cache=on*/`. Every other extended batch goes to the backend untouched, as in 2.2.0. |
| `"on"` (or `true`) | Every read a simple query's lookup would take. |
| `"off"` (or `false`) | None; the hint is ignored. |

The hint is part of the statement's text, so an application chooses per statement
(a prepared statement carries it for every execution on its connection), and
`cache=skip` still wins over it. `"hint"` is the default because a looked-up read
that misses costs more than an unread one (a lookup, a captured response and a
store), which pays off only for statements whose results repeat: with pgbench's
prepared select-only script over random keys (nearly every read a miss) `"on"`
raised read p99 latency by 11–24 % and the p99 of concurrent writes by 4–16 %
against 2.2.0, while leaving those reads to the backend stayed inside 3 %.

A looked-up read is under every condition a simple query's lookup has
(`trust_backend_read_effects`, the backend settings proof, `exclude_tables`, cache
hints, never inside a transaction block, never for a session that has written or
changed its execution context). A batch is looked up when it has one of two exact
shapes, ended by `Sync`:

- `Parse` (unnamed, first in the batch), `Bind`, optionally `Describe` of the
  portal, `Execute` — what libpq `PQexecParams`, pgbench `-M extended` and most
  drivers send for a statement they do not prepare. This shape needs
  `optimize_unnamed_parse = true` (the default).
- `Bind` of a named statement the session prepared earlier, optionally `Describe`
  of the portal, `Execute` — a server-prepared statement's execution.

Both use the unnamed portal and no row limit. Any other batch (several statements
before one `Sync`, a named portal, a row limit, a `Describe` of the statement, a
`Close`, a `Flush`) goes to the backend, as does the `Parse` that prepares a named
statement.

An entry is the backend's whole response to the batch. Its key holds the statement
text, the parameter types the `Parse` declares, the parameter format codes and
values of the `Bind`, the result format codes, the batch's shape (whether it
carries the `Parse` and the `Describe`) and the session scope a simple query's
entry has. A text result and a binary result of the same statement are two
entries; so are two parameter values, or the same value sent as text and as
binary. The statement's name is not part of the key: sessions that prepared the
same text under different names share an entry. Entries live in the per-connection L1 tier
(keyed by the exact batch signature, parameter OIDs, format codes and bound values) as well
as the shared tiers (L2, and L3 when enabled) and are invalidated, expired and bounded like
any other.

A hit runs nothing on the backend. The client was told its unnamed `Parse`
succeeded, so the connection the batch was routed to is given that statement
(one `Parse` round trip, only when it holds a different one): a later `Bind` of
the unnamed statement without a `Parse` runs what the client expects. Without
`backend_context_immutable`, the settings proof is a simple query, which destroys
the backend's unnamed statement; the proxy re-establishes the one the client
holds, and skips the cache for a batch where it could not (an unnamed statement
whose `Parse` was not the first message of its batch).

`max_backend_context_bytes` defaults to `524288` (512 KiB), must be positive, and
bounds the complete probe response along with `[limits] max_pending_bytes` and
`max_backend_frame_bytes`. The whole exchange uses `[limits] reprepare_timeout_secs`.
Both keys are startup settings. A clean unsupported or incomplete `SHOW ALL` result
bypasses both caches and executes natively. A result is complete when it holds
`search_path`, `row_security`, `DateStyle`, `TimeZone`, `client_encoding`,
`standard_conforming_strings` and `server_version`, each once; names are compared
ignoring case, as PostgreSQL does. Cancellation, permission and resource
errors terminate the pending business request with the backend's error; the business
SQL is neither executed nor automatically retried. A wire fault, timeout or exceeded
budget abandons that socket. Internal proof rows and RFQ are hidden; asynchronous backend
notifications, notices and parameter status remain visible to their client.

Function-call-shaped reads, including familiar builtin names and calls separated
from `(` by comments, cannot establish a neutral execution context: they run
natively and permanently bypass later cache lookup/store for that session. A
function name does not prove its resolved schema or overload. Hidden view/RLS
catalog dependencies and custom placeholder GUCs absent from `SHOW ALL` still need
separate dependency validation; this settings proof does not certify them.

What is cached: single-statement reads that **start with** `SELECT` (a leading comment
makes a read uncacheable; see [Cache hints](#cache-hints) for leading hints), outside an
explicit transaction, without `FOR UPDATE`/`FOR SHARE`, `SELECT … INTO` or volatile
functions (`now()`, `random()`, `nextval()`, `set_config()`, `localtimestamp`, `txid_current()`,
`pg_backend_pid()`, the `'now'`/`'today'` literals, …; `[cache] extra_volatile_functions` adds
yours). `VALUES`, `TABLE` and
`WITH … SELECT` are not cached. Writes and DDL invalidate. Reads sent with the extended
protocol (prepared statements; asyncpg; psycopg 3 with parameters) are cached in the two
batch shapes described under [Extended-protocol reads](#extended-protocol-reads); other
extended batches reach the backend. A result a standby served is never stored.

Never looked up, captured or stored by **any tier** (L1, L2, L3 and `[edge]`):

- a read that may name a **system catalog** relation: a word starting with `pg_` or
  `information_schema`, in any case, anywhere in the text — the schema `pg_catalog`, an
  unqualified `pg_settings` or `pg_stat_activity`, `'pg_class'::regclass`, a quoted
  `"pg_class"`, a comment mentioning one, one after a Unicode space (U+00A0, U+3000),
  which HeliosDB-Nano and HeliosDB-Lite read as whitespace — and any read with a
  Unicode-escaped quoted identifier (`U&"…"`, which can spell `pg_settings` without its
  bytes: `U&"\0070g_settings"`). Fail-closed: a function such as `pg_backend_pid()` or
  a column named `pg_x` only costs the hit. Such reads depend on
  the session (`pg_settings` reflects `SET`), change with DDL no write through the proxy
  announces, and HeliosDB-Nano answers several from a router that matches the raw text.
  Counted in `heliosdb_proxy_cache_catalog_skipped_total`. **HeliosDB-Nano's own live
  system views** are not PostgreSQL catalogs and are not recognised:
  `helios_topology`, `helios_ha_status`, `helios_node_aliases`, `helios_sync_status`,
  `helios_query_history`, `helios_table_memory_stats`, `helios_transaction_stats`,
  `heliosdb_config`, `heliosdb_compression_stats`, `heliosdb_compression_events`,
  `heliosdb_pattern_stats`, `heliosdb_art_indexes`, `heliosdb_simd_capabilities`. No write
  through the proxy changes them (a failover or the engine does), so a cached read of
  one would be served stale until its TTL: on HeliosDB-Nano, list the ones your clients
  read in `exclude_tables`. Nor are its code-graph and knowledge-graph tables, which the
  engine fills itself and reads under two names (`_hdb_code_symbols` and
  `_hdb_code.symbols`): list the names of both spellings, `_hdb_code_symbols` and
  `symbols` ([Exclusions and per-table TTL](#exclusions-and-per-table-ttl)), and expect a
  write through one spelling not to retire a cached read through the other;
- a read with a **comment holding `AS OF` or `VERSIONS BETWEEN`**, with any run of
  whitespace between the words, in any ASCII case (`/* as  of now */`, `-- was offline`):
  the keys leave comments out, while HeliosDB-Nano and HeliosDB-Lite read a time-travel
  clause in one (Lite cuts it out of the raw text across the end of the comment). Counted
  in `heliosdb_proxy_cache_time_travel_skipped_total`;
- a read whose text **PostgreSQL and HeliosDB-Nano/Lite read differently**: a backslash
  right before a quote in a plain `'…'` literal (`'C:\'`, `E'\''`: the server's
  `standard_conforming_strings`, which the proxy does not track, ends it in different
  places), a nested `/*` in a block comment (PostgreSQL nests them, HeliosDB-Nano ends
  one at its first `*/`), a `--` comment ended by a lone `\r` (PostgreSQL ends it there,
  HeliosDB-Nano at `\n`), a dollar quote holding a quote or a comment marker
  (HeliosDB-Nano strips comments without knowing dollar quotes), a `$` where
  HeliosDB-Nano and HeliosDB-Lite open a dollar quote and PostgreSQL does not (inside a
  name, `a$$` or `a$b$`, or before a tag starting with a digit, `$1$`: PostgreSQL reads
  a name or a parameter) or the reverse (a tag holding a non-ASCII byte, `$é$`, which
  HeliosDB-Nano's statement splitter does not know), a comment holding a `;` or a `$`, or
  leaving a quote open (`-- it's`: a `'` or `"` that no later one of its kind closes
  inside the comment), when a `;` other than the text's final one comes after its start
  (HeliosDB-Lite's statement splitter knows no comments: it runs the DELETE of
  `SELECT v FROM a -- ; DELETE FROM b` and of `SELECT 1 -- it's` newline
  `, 'a; DELETE FROM b; --'`; a comment whose quotes all close, such as a sqlcommenter tag
  `/*controller='users',action='index'*/`, leaves it where PostgreSQL is), an
  unterminated literal, identifier or comment, or a quoted literal where the table
  extraction reads a table name (below): `SELECT v FROM public.'kv'` (or `FROM 'kv'`)
  reads `kv` on HeliosDB-Nano and HeliosDB-Lite, whose parser takes a `'…'` string
  there for a name, and fails on PostgreSQL. The proxy does not tell a function's `FROM`
  from a table's, so a literal right after `FROM` inside a function call counts too
  (`substring(s FROM 'x')`, `EXTRACT(year FROM '2024-01-01'::date)`,
  `trim(BOTH FROM ' x ')`; a column or a `$n` parameter there does not), and neither
  the `FROM` of `IS [NOT] DISTINCT FROM` (HeliosDB-Nano and HeliosDB-Lite may take `is`
  for a column and `DISTINCT` for its alias: `SELECT kv.is DISTINCT FROM 'kv'` reads
  `kv`), so a literal after it counts too (`WHERE status IS DISTINCT FROM 'done'`); so
  does one right after a number running into a word, which they read as a number and a
  word (`SELECT 1from 'kv'` reads `kv`). Such text is rare, and the proxy does not try to read it every way: it is
  never cached, counted in
  `heliosdb_proxy_cache_ambiguous_text_skipped_total` (JSON `cache_ambiguous_skipped`),
  and as a write it invalidates the whole cache (below).

```toml
[cache]
enabled = true
ttl_secs = 300
max_result_bytes = 1048576
# tier sizes (the defaults) and opt-in L2 payload compression
l1_max_entries = 500
l1_max_bytes = 33554432
l2_max_bytes = 268435456
l2_compression = "none"
# keep these tables out of both result caches (this one and [edge])
exclude_tables = ["payroll"]
# opt-in semantic tier; "verbatim" = the same statement text only
semantic_enabled = false
semantic_match = "verbatim"
semantic_similarity_threshold = 1.0

[[cache.tables]]
name = "fx_rates"
ttl_secs = 10
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | bool | `false` | Serve read SELECT results from the L1/L2 cache. |
| `ttl_secs` | u64 | `300` | Time-to-live for cached results. A client `cache_ttl` hint can only shorten it; a `[[cache.tables]]` TTL can shorten or lengthen it (below). |
| `max_result_bytes` | usize | `1048576` | Largest single result to cache; larger results bypass. |
| `max_dependency_tables` | usize | `64` | Bound inferred/declaration/catalog metadata names per result. Larger sets bypass caching; positive and applied at construction. Increasing it permits more per-entry metadata. |
| `dependency_resolution` | string | `"catalog"` when `trust_backend_read_effects = true`, `"off"` otherwise | How cached reads discover underlying base relations: `"catalog"` queries `pg_rewrite`, `pg_depend`, `pg_policy`, and `pg_inherits` on the backend so views, RLS policy subqueries, and partition/inheritance hierarchies invalidate automatically when any underlying table is written; `"off"` uses only relation names extracted from the SQL text plus `cache_tables` hints. |
| `dependency_resolution_unsupported` | string | `"bypass"` | Action when a backend cannot run the catalog dependency query (e.g. non-PostgreSQL wire engines): `"bypass"` (fail-closed default: run natively without caching for `dependency_resolution_ttl_secs`), `"names"` (fall back to SQL-text relation names), or `"refuse"` (return SQLSTATE `0A000`). |
| `dependency_resolution_ttl_secs` | u64 | `300` | TTL of cached catalog dependency entries per `(node, database, search_path)` scope (`1..=86400`); DDL through the proxy invalidates the map immediately. |
| `dependency_resolution_max_entries` | usize | `4096` | Maximum entries retained in the catalog dependency map (`1..=4194304`). |
| `single_flight` | bool | `false` | Coalesce concurrent cold cache misses for the same scoped cache key so one leader fetches from the backend and shares the result with waiting readers. |
| `single_flight_wait_ms` | u64 | `250` | Maximum milliseconds a follower waits on an in-flight miss leader before fetching natively (`0..=3600000`). |
| `max_cacheable_response_bytes` | usize | `4194304` | Ceiling on the response the proxy buffers while streaming a cacheable read to the client, shared by this cache and `[edge]`; past it the capture is dropped (the client still receives everything) and `heliosdb_proxy_cache_capture_oversize_total` counts it. Applies even with `enabled = false` while `[edge]` caches reads. Must be ≥ 1. |
| `invalidation_source` | string | `"proxy"` | `proxy`: only writes through this proxy invalidate (below). `logical`: also every committed change decoded from a `pgoutput` logical replication slot on the primary — writes from other proxies, direct connections, triggers and cron jobs (C-02 slice 2). |
| `logical_dsn` | string | `""` | *(logical)* libpq-style `host=... port=... user=... password=... dbname=...` of a role with `REPLICATION` on the primary; its own connection, separate from data-path credentials. Required for `logical`. |
| `logical_slot` | string | `"heliosdb_proxy_cache"` | *(logical)* Slot name; created with the `pgoutput` plugin if missing. Lower-case identifier. **One slot per proxy instance**: reading a slot consumes its changes, so two proxies sharing one would each see only part of them. |
| `logical_publication` | string | `"heliosdb_proxy_cache"` | *(logical)* Publication the slot decodes. Must exist: `CREATE PUBLICATION heliosdb_proxy_cache FOR ALL TABLES`. |
| `logical_feedback_ms` | u64 | `1000` | *(logical)* Milliseconds between polls of the slot: how long a write that bypassed the proxy can still be served from cache. |
| `logical_max_changes_per_poll` | u64 | `10000` | *(logical)* Changes read per poll (whole transactions); a full batch is followed by an immediate next poll. |
| `logical_max_slot_lag_bytes` | u64 | `1073741824` | *(logical)* A slot lagging more than this behind the primary's WAL invalidates the whole cache and logs an error (an unread slot also retains WAL on the primary). |
| `l2_shed_batch` | usize | `1024` | When L2 is full and writes have retired entries, one eviction pass sheds them on the `cache-reclaim` thread, this many per step (`0` = all at once). |
| `l2_evict_headroom_pct` | u8 | `5` | When L2 is full, one eviction pass scans the map once and frees the least recently used entries until the store fits with this percentage of `l2_max_bytes` to spare (`0..=50`), so the next stores need no pass. |
| `l2_shed_pause_us` | u64 | `2000` | Pause between those steps, microseconds (`0` = none). After a write retires a whole working set (10^5-10^6 entries) the shed then contends with concurrent readers at a lower rate, for longer, instead of at full rate for 3-5 s. |
| `l1_max_entries` | usize | `500` | Entries each client connection's L1 holds at most; the least recently used is evicted first (`heliosdb_proxy_cache_evictions_total{tier="l1"}`). A connection's L1 allocates its index for this many entries (about 20-40 bytes each) at its first cached read. Range 1..=100000. |
| `l1_max_bytes` | usize | `33554432` | Bytes each client connection's L1 retains at most: payloads, query texts and per-entry overhead (32 MiB). Least recently used first; a result larger than this is not kept in L1 and evicts the connection's other entries on its way through. Multiply by the client connections for the worst case. Range 1..=1073741824 (1 GiB). |
| `l2_max_bytes` | usize | `268435456` | Bytes the shared L2 retains at most (256 MiB), counted at the **stored** size: with `l2_compression` a compressed payload counts its compressed bytes, so the same budget holds more entries. When a store needs room, one eviction pass sheds the expired and write-retired entries (`l2_shed_*`), else the least recently used. Range 1..=1099511627776 (1 TiB). |
| `l2_compression` | string | `"none"` | How L2 stores a payload of at least `l2_compression_min_bytes`: `"none"` (as received), `"lz4"` (fast, a moderate ratio), `"zstd"` (`l2_zstd_level`; a better ratio, slower to compress) or `"adaptive"` (LZ4 below `l2_adaptive_zstd_min_bytes`, zstd from there on). It trades CPU for L2 memory: it saves L2 bytes (`heliosdb_proxy_cache_compression_saved_bytes`) and costs a compression on every L2 store and a **decompression on every L2 hit**, before the result is served or promoted to the connection's L1 (L1 keeps the raw bytes, so repeat hits on one connection decode nothing). It only pays when the hot set does not fit `l2_max_bytes` uncompressed: watch `heliosdb_proxy_cache_evictions_total{tier="l2"}`. A payload it does not shrink is stored raw. zstd compresses on the blocking thread pool, not on the connection's async worker; LZ4 runs inline. An entry that does not decompress (unknown marker, damaged frame, wrong length) is dropped and the read misses; like a raw entry, a payload carries no checksum. Any other value is a startup error. |
| `l2_compression_min_bytes` | usize | `4096` | Smallest payload `l2_compression` compresses; smaller results are stored raw (compressing them saves little and costs the same per hit). Range 1..=1073741824. |
| `l2_adaptive_zstd_min_bytes` | usize | `32768` | With `l2_compression = "adaptive"`: payloads of at least this many bytes use zstd, smaller ones LZ4. Range 1..=1073741824, and not below `l2_compression_min_bytes` with `"adaptive"`. |
| `l2_zstd_level` | i32 | `3` | zstd level of `l2_compression = "zstd"` and `"adaptive"`: higher levels compress better and store more slowly (decompression speed barely changes). Range 1..=19; validated whichever codec is chosen. |
| `admission_policy` | string | `"always"` | What a full L2 does with a new result. `"always"`: store it. `"tinylfu"`: store it only if, by an estimate, it is asked for at least as often as the least recently used entry it would replace, so results that are read once do not push out hot ones. |
| `admission_sketch_counters` | usize | `65536` | Size of the frequency estimate of `admission_policy = "tinylfu"`, in 4-bit counters. ≥ 1024. |
| `warm_queries` | list of strings | `[]` | Statements the proxy runs once at startup on the primary, as `[topology] user`, to fill the cache. Their results serve sessions of the same user, database and session settings only. A failure is logged and does not stop the startup. |
| `warm_database` | string | *(none)* | Database for `warm_queries`. Without it, `[topology] database`. |
| `peer_mesh_enabled` | bool | `false` | Share L2 entries with other proxies over TCP and pass on invalidations (needs the `distribcache` cargo feature). **The connection between the proxies has neither authentication nor encryption**: whoever reaches the port can read and write cached results. Use it only on a private network. |
| `peer_mesh_listen` | string | *(none)* | *(peer mesh)* `ip:port` this proxy answers its peers on. Two processes cannot share it, which rules out a SIGUSR2 upgrade (see [Signals](#signals)). |
| `peer_mesh_peers` | list of strings | `[]` | *(peer mesh)* `ip:port` of the other proxies. |
| `peer_mesh_replication_factor` | u32 | `1` | *(peer mesh)* How many proxies keep a copy of an entry. ≥ 1. |
| `exclude_tables` | list of strings | `[]` | Tables whose reads neither result cache (this one and `[edge]`) looks up, captures or stores. Bare identifiers (`[a-z_][a-z0-9_]*`, case-insensitive, at most 63 bytes, no schema or quotes). On HeliosDB-Nano, list its live system views that clients read (`helios_ha_status`, `helios_topology`, …, above). See [Exclusions and per-table TTL](#exclusions-and-per-table-ttl). |
| `extra_volatile_functions` | list of strings | `[]` | Extra volatile function names or prefixes (for user-defined functions that return a different value per call or per session). A read of either result cache (this one and `[edge]`) that names one is never looked up or stored, in addition to the built-in list (`now`, `random`, `clock_timestamp`, `localtime`, `txid_current`, `pg_backend_pid`, `inet_client_`, `current_setting`, `current_user`, `session_user`, the `'now'`/`'today'`/`'tomorrow'`/`'yesterday'` literals, and so on). ASCII, non-empty, no whitespace or control characters; matched case-insensitively as substrings of the statement, so a prefix covers every name it starts. Matching is lexical: a column or literal that contains the fragment only means that read is not cached. Startup only (a SIGHUP keeps the running list). |
| `[[cache.tables]]` `name`, `ttl_secs`, `exclude` | table array | none | Per-table settings: `name` (required, same rule, unique) and exactly one of `ttl_secs` (≥ 1) or `exclude = true` (same as listing the table in `exclude_tables`). `exclude_columns` is refused at load, here or flat under `[cache]`. |
| `semantic_enabled` | bool | `false` | Turn on the L3 semantic tier (with `enabled = true`; alone it only logs a warning). Used only by statements that carry `/*helios:cache=semantic*/` (also `semantic`, `cache=l3`, `cache=vector`), after L1 and L2 miss, and only by single-table SELECTs of its [grammar](#semantic-tier-l3); any other statement uses L1/L2. Under `strict_config`, a build without `query-cache` refuses it. |
| `semantic_match` | string | `"verbatim"` | How the semantic tier matches a read. `"verbatim"`: an entry stored for the same statement text as the backend receives it, hint comments included (still only statements of the [grammar](#semantic-tier-l3)); sound on every backend. `"canonical"`: the canonical form (hint comments, whitespace, keyword case, `!=`/`<>`, the relation alias and `AS` fold; names keep their case), **PostgreSQL semantics only**: once a backend reports a HeliosDB `server_version` the tier neither stores nor serves (counted in `semantic_ineligible`) and one warning names this key and the node. Any other value is a startup error. |
| `semantic_similarity_threshold` | f64 | `1.0` | `1.0`: exact matches only; the embedding endpoint is **never contacted**. Below 1.0 (only with `semantic_match = "canonical"`; with `"verbatim"` a startup error names both keys), a bare select-list column of a statement without `DISTINCT` or `GROUP BY` may be served from an entry listing another column at the same position whose name embeds at or above this cosine (an approximate hit). **Caution: such a hit returns the values of a different column at that position** (the stored statement's rows, never other rows), under the stored column's name. Must be finite, > 0 and ≤ 1. |
| `semantic_max_entries` | usize | `5000` | Maximum semantic entries (the whole tier), and remembered column-name embeddings; entries are evicted oldest-inserted first within each of the tier's shards, so only approximately in insertion order across the tier ([bounds and eviction](#semantic-tier-l3)). It also sets the shard count: `semantic_max_entries / 32` rounded down to a power of two, 1 to 64 (64 at the default). ≥ 1. |
| `semantic_max_variants` | usize | `16` | Maximum entries of one statement shape that differ only in their bare select-list columns (a full shape replaces its oldest). Bounds the cost of a lookup. 1–1024. |
| `semantic_max_bytes` | usize | `67108864` | Byte budget for semantic entries plus remembered embeddings. Embeddings take at most a quarter of it and yield first (least recently used first); entries are evicted oldest first (within a shard, as for `semantic_max_entries`) only while they alone exceed it, never to make room for embeddings. A result whose entry alone exceeds it (the result plus the entry's statement and bookkeeping) is not stored in the tier — it uses L1/L2 only, nothing is evicted for it, and it is counted in `semantic_too_large`; startup logs a warning when this is below `max_result_bytes`. `0` = no byte budget (`semantic_max_entries` still applies to both). |
| `semantic_ttl_secs` | u64 | `3600` | Upper bound on a semantic entry's lifetime: min(hint TTL, table TTL or `ttl_secs`, this). ≥ 1. |
| `semantic_embedding_endpoint` | string | `"http://localhost:11434"` | Base URL of an Ollama-compatible embedding service (`POST {url}/api/embeddings` with `{"model","prompt"}`). http or https with a host, no user, password, query or fragment, no leading or trailing whitespace and no control characters; a trailing `/` is ignored; system HTTP proxies are not used. It only ever receives column names, in the background. |
| `semantic_embedding_model` | string | `"all-minilm"` | Model name sent with each request. Non-empty, no control characters. |
| `semantic_embedding_dim` | usize | `384` | Expected embedding length. A response of another length, or larger than `dim × 32 + 4096` bytes, is an endpoint failure (it is never padded). 1–65536. |
| `semantic_embedding_timeout_ms` | u64 | `5000` | Total time limit (DNS, connect, body) of one background embedding call; it bounds how long a permit is held, reads never wait on it. 1–60000. |
| `semantic_embedding_concurrency` | usize | `4` | Background embedding calls in flight at most. When none is free the call is skipped (`semantic_embed_skipped`), nothing waits. 1–256. |
| `semantic_embedding_retry_secs` | u64 | `30` | After an endpoint failure (error, timeout, non-2xx, bad JSON, wrong dimension, oversized body) no embedding call is made for this long; then exactly one call probes the endpoint. Exact canonical hits continue meanwhile. 1–86400. |
| `semantic_max_statement_bytes` | usize | `16384` | Longest statement the semantic tier's grammar is parsed for. A longer one is not parsed at all (parsing takes about a hundred times the statement's size, transiently): it never uses the tier (counted in `semantic_ineligible` when hinted) and a `[[cache.tables]]` TTL longer than `ttl_secs` never applies to it (a shorter one still does). Applies whether or not the tier is enabled. Range 1..=1048576 (1 MiB): a statement at the bound parses in about 100 MiB on the connection's task, so the bound stays far below `[limits] max_pending_bytes`. |
| `refresh_ahead_ratio` | f64 | `0.0` | Refresh-ahead ([below](#refresh-ahead)): once a shared (L2) entry's age reaches this fraction of its TTL, exactly one read of it is treated as a miss and refills it on its own backend connection, while every other read is still served the entry until the refill lands or the TTL ends. What it buys: no expiry stampede on hot keys, and no latency cliff at expiry. What it costs: one extra backend read per hot entry per TTL (refilled every ratio × TTL instead of every TTL). `0` = off (the lookup pays one branch); otherwise in (0, 1), e.g. `0.8`. Validated whether or not the cache is enabled; with `enabled = false` it only logs a warning. |
| `refresh_ahead_claim_timeout_ms` | u64 | `5000` | How long a refresh-ahead claim holds: a claimant whose refill has neither been stored nor failed by then (a slow statement, a lost task) is taken over by the next read that finds the entry due, so a lost claimant never blocks refreshes (counted as abandoned). 1–3600000. |
| `heatmap_enabled` | bool | `false` | Keep a per-table [heatmap](#cache-heatmap) of the cache (hits, misses, expiries, stores, write invalidations, stale and raced fills, in time buckets) with recommendations, served at `GET /api/cache/heatmap`. Needs `enabled = true` (alone it only logs a warning). Off, every cache access pays one branch. Under `strict_config`, a build without `query-cache` refuses it. |
| `heatmap_bucket_secs` | u64 | `300` | Length of one heatmap bucket, seconds. 1–86400. |
| `heatmap_buckets` | usize | `288` | Buckets kept; the window is `heatmap_bucket_secs × heatmap_buckets` (24 h by default). Each tracked table holds one 72-byte slot per bucket (about 20 KiB per table at the default), allocated when the table is first seen. ≥ 1, and `heatmap_buckets × heatmap_max_tables` at most 4194304 (288 MiB). |
| `heatmap_max_tables` | usize | `1024` | Tables tracked at most (about 20 MiB at the defaults with all of them tracked). Samples of another table count in `overflow`; once per bucket a full set drops the tables with nothing left in the window. ≥ 1. |
| `heatmap_min_samples` | u64 | `100` | Reads (hits + misses) a table needs in the window before any recommendation is made for it. ≥ 1. |

Every key is validated at startup whether or not its tier is enabled, and an error names
the key. **`[cache]` is applied at startup only:** a SIGHUP that changes it keeps the
running section and logs a warning (restart to apply) — except
`max_cacheable_response_bytes`, which every read takes from the reloaded config, on
connections opened before the reload too (both the capture ceiling and the `[edge]`
cache's per-entry ceiling; entries already stored stay).

**Invalidation is commit-aware on both protocols (C-02).** Every cached result records
the write generation of the tables it read, taken before its backend fetch, and every
hit — L1, L2 or L3 — is served only while no write to those tables has happened since.
Writes are recognised from what the backend actually executed (the same capture that
feeds the transaction journal), on the simple and the extended protocol alike:

- a successful autocommit write moves its tables' generation before the
  `ReadyForQuery` that acknowledges it reaches the client, so no read that starts
  afterwards can hit an older entry;
- inside an explicit transaction the tables are staged (other sessions cannot see the
  rows yet, and a session in a transaction is never served from the cache) and moved
  when the backend reports the commit, before the client sees it, so an entry a
  concurrent reader refilled from pre-commit data is refused; a rollback drops the
  stage;
- a successful `COMMIT PREPARED` invalidates the whole cache before its
  completion reaches the client, even when another session prepared the
  transaction or the client uses Execute/Flush without Sync; `PREPARE
  TRANSACTION` and `ROLLBACK PREPARED` do not publish changes;
- a result whose tables were written while it was being fetched is not stored;
- a write whose tables cannot be read from its text — DDL, `TRUNCATE`, `COPY`,
  `EXECUTE`, `CALL`, `DO`, a `MERGE` other than PostgreSQL's `MERGE INTO`
  (HeliosDB-Nano's `MERGE [DATABASE] BRANCH src INTO dst` changes every table of the
  branch it merges into; `[edge]` flushes on it too), an `INSERT` without `INTO`
  (HeliosDB-Nano and HeliosDB-Lite accept `INSERT orders SELECT …` and write `orders`;
  `[edge]` flushes on it too), a write whose text PostgreSQL and HeliosDB-Nano/Lite read
  differently (the backend-ambiguous text listed above, anywhere in the statement: after
  a leading `-- v2` and a lone `\r`, PostgreSQL runs the `CREATE OR REPLACE VIEW …`
  HeliosDB-Nano reads as a comment; `[edge]` flushes on it too), a statement, read or
  write, whose first word follows a leading comment the backends end in different places
  (`/* purge /tmp/* entries */ DELETE FROM sessions …` is an unterminated comment for
  PostgreSQL and a DELETE for HeliosDB-Nano: the capture journals it as a statement it
  cannot reproduce, so committed-history replay refuses its transaction; `[edge]`
  flushes on it too), a statement whose first word holds a non-ASCII character other
  than a space (HeliosDB-Lite matches keywords upper-cased the Unicode way and runs
  `ınsert ınto kv …`, with a dotless `ı`, as an INSERT: the capture journals it as a
  statement it cannot reproduce; `[edge]` flushes on it too), a write naming, where the
  table extraction reads a table name — after `FROM`, `JOIN`, `INTO`, `UPDATE`, `TABLE`,
  `COPY`, `INSERT` or `ONLY` (or a `(` after one), or after the dot of a name there, but
  not after the `FROM` of `IS [NOT] DISTINCT FROM`, which starts an expression — a
  quoted identifier (`INSERT INTO "app_book" …`, as Django and Rails write every name;
  `UPDATE s."t" …`; a `FROM "t"` in a subquery counts too, since a data-modifying CTE's
  `DELETE FROM "t"` reads the same) or a name with a `$` or a non-ASCII character
  other than a space (`t$x`, `café`), which the table extraction cannot read whole, a
  quoted literal where it reads the name of a table the write may change — after
  `UPDATE`, `INTO`, `TABLE`, `COPY`, `INSERT`, `ONLY` or `JOIN`, after a number running
  into a word (`1into`, which HeliosDB-Nano and HeliosDB-Lite read as `1` and `INTO`),
  or after any `FROM` once a `DELETE` came before it (`UPDATE public.'kv' …`, a write of
  `kv` on HeliosDB-Nano and HeliosDB-Lite; `DELETE x FROM 'kv' …`, which they run as a
  delete from `kv`, ignoring the names between), a Unicode-escaped identifier (`U&"t"`)
  anywhere, or anywhere a non-ASCII word whose upper case (the Unicode way) is one of
  the keywords of sqlparser 0.53, which HeliosDB-Lite then reads as that keyword
  (`ınsert ınto kv` in a CTE, `ſet`, `ﬁlter` with a `ﬁ` ligature), or, for a word
  starting with a digit, any ASCII text (`1ınsert` is `1` and `INSERT` there)
  (`[edge]` flushes on all of these too; a quoted or non-ASCII column,
  conflict target or alias, as in `UPDATE accounts SET "lastLogin" = now() …`,
  `UPDATE kunden SET größe = 3 …` or `UPDATE kunden SET straße = 'x' …`, and a literal
  value name no table and leave the write's tables read: so does a literal after any
  other `FROM` in a write without a `DELETE`, a table the write only reads, as in
  `UPDATE t SET s = substring(s FROM 'x')`, and one after the `FROM` of
  `IS [NOT] DISTINCT FROM` in any write, as in
  `UPDATE jobs SET status = 'done' WHERE … AND status IS DISTINCT FROM 'done'`), an `UPDATE` with
  sqlparser's conflict clause or an `INSERT` with Hive's `LOCAL` after `INTO`
  (`UPDATE OR IGNORE kv …`, `UPDATE REPLACE kv …`, `INSERT INTO LOCAL kv …`, which
  HeliosDB-Nano and HeliosDB-Lite run as writes of `kv`; a table really named `replace`
  or `local` after those keywords counts too; `[edge]` flushes on them as well), and a
  write of more than one statement (`UPDATE a …; TRUNCATE b`; `[edge]` flushes on it
  too) — invalidates the whole cache. Statement boundaries are the proxy lexer's: a `;`
  outside literals, quoted identifiers, dollar quotes and comments. A `;` inside one
  ends nothing and no literal's or comment's text is read as SQL, so
  `UPDATE posts SET body = 'Hi; do you know?' WHERE id = 1` retires only `posts`.
  An `INSERT` names its table whether or not `INTO`
  follows (`OR REPLACE`, `REPLACE` and `OVERWRITE` are skipped), and a Unicode space
  (U+00A0, U+3000, …) before a keyword or around a dotted name's dot separates words,
  as HeliosDB-Nano and HeliosDB-Lite read it;
- a simple-query string, read or write, with a `;` inside backend-ambiguous text
  (above) may run a statement the proxy's capture
  does not see (`SELECT E'\'' ; UPDATE b …` runs the UPDATE with
  `standard_conforming_strings` on; HeliosDB-Nano runs the DELETE of
  `SELECT 1 /* a /* b */ ; DELETE FROM b */` and of `SELECT 1 AS a$$ -- $$; DELETE FROM
  b`, HeliosDB-Lite the UPDATE of `SELECT 1 -- ; UPDATE b SET v = 2`): it invalidates
  the whole cache before its `ReadyForQuery` reaches the client, and again at the commit
  when it leaves a transaction open, counted in
  `heliosdb_proxy_cache_unseen_write_invalidations_total` (JSON
  `unseen_write_invalidations`). Nothing else does: a `;` inside a plain literal or a
  quoted identifier invalidates nothing, nor does a comment holding a quote with no `;`
  after it (`SELECT * FROM products WHERE name ILIKE '%a;b%' /*controller='search'*/`)
  or whose quotes all close (`/*application='app'*/ UPDATE t SET note = 'a;b' …` retires
  only `t`), and a `$`, a backslash or a comment marker alone is no ambiguity. The capture splits a
  string as PostgreSQL does: a `$` that continues an identifier is part of it
  (`SELECT 1 AS a$b$ ; UPDATE b …` is the write it is), a dollar tag may hold non-ASCII
  bytes and never starts with a digit, and a `--` comment ends at a lone `\r`;
- a statement sent through the HTTP `/sql`, MCP or GraphQL gateway that may have
  written moves the generations once its backend answered, failed or timed out
  (whatever the outcome: a statement that timed out may still commit): the tables its
  text as sent (after `[query_rewrite]` and the tenant filter) names, by the same
  extraction as above, or everything when they are unknown. "May have written" is what
  the capture does not read as a read (a write, DDL, `COPY`, `EXECUTE`, transaction
  control), a string with a `;` inside backend-ambiguous text (above), and an `EXPLAIN`
  with `ANALYZE` only when the statement it runs is such a statement (`EXPLAIN ANALYZE
  UPDATE t …` moves `t`; an `EXPLAIN ANALYZE` of a `SELECT` moves nothing; a statement
  it cannot read moves everything). A `SELECT`, a function
  called from one included, moves nothing, as on the PG-wire listener. The gateways run
  their own backend connections, so before this they moved nothing and a cached PG-wire
  read stayed stale after a gateway write until its TTL.
  Counted per statement in `heliosdb_proxy_cache_gateway_write_invalidations_total`
  (label `gateway` = `http`, `mcp`, `graphql`).
- **A gateway statement that times out.** It moves the generations at the timeout,
  but the backend may still commit it afterwards. A read that another session refilled
  from the pre-commit data in between is then stale until the next write to its tables
  or its TTL; the proxy cannot see that commit. Choose a `[cache]` TTL that is short
  enough for the staleness you accept, and keep the gateway statements' timeouts
  (`query_timeout_ms` of each gateway) above the longest write you run through them.
- **`[edge] role = "home"`.** A gateway write that moves the generations also
  invalidates the home's `[edge]` cache for its tables and broadcasts the invalidation
  to the registered edges, as a PG-wire write does (the same table extraction, the
  whole cache when the tables are unknown). An `EXPLAIN ANALYZE` write is classified by
  the statement it runs, as on the PG-wire listener.

Not covered with `invalidation_source = "proxy"` (the default): writes that do not pass
through this proxy (another proxy, a direct connection, a trigger or function writing a
table other than the one named in the statement). A `COMMIT PREPARED` sent through this
proxy is covered even if the transaction was prepared elsewhere; a commit bypassing this
proxy is not. Such changes become visible when the entry's `ttl_secs` expires; keep the
TTL short, or leave the cache off, for tables written that way.

**`invalidation_source = "logical"`** closes that gap. The proxy polls a `pgoutput`
logical replication slot (`pg_logical_slot_get_binary_changes`, an ordinary connection,
every `logical_feedback_ms`) and, for each committed transaction, moves the generation of
every table it wrote, whoever wrote it. Requirements: `wal_level = logical` on the
primary, the publication, and a `REPLICATION` role in `logical_dsn`; at startup the proxy
checks the publication and creates the slot if needed, and refuses to start if it cannot.
It invalidates the whole cache when it cannot account for a change: a relation it has no
name for, a lost connection or slot (changes may have been consumed and not applied; the
next successful attach invalidates everything once), or a slot lagging beyond
`logical_max_slot_lag_bytes`. Staleness from a write that bypasses the proxy is then
bounded by about one `logical_feedback_ms` plus the poll, not by `ttl_secs`. Limits: the
slot lives on the node `logical_dsn` names — after a failover point it at the new
primary (until then the source keeps reattaching and every reattach invalidates
everything); and an unread slot retains WAL, so remove it (`SELECT
pg_drop_replication_slot('heliosdb_proxy_cache')`) when you turn the source off.
Status: `/metrics` (`query_cache.logical_source`) and
`heliosdb_proxy_cache_logical_*` on `/metrics/prometheus`.

**Daemon cache entries include the complete PostgreSQL startup identity.** The
shared L2/L3 and refresh keys include a length-framed SHA-256 digest of every
startup parameter, sorted by name, including `options`, `application_name`, the
user and database/branch spelling. L1 remains private to that connection.

**Runtime context changes permanently bypass result caching for that session.**
On either simple-query SQL or an extended Parse, anything not provably a neutral
read makes the session ineligible for subsequent lookup and store. This includes
`SET`/`RESET`, role or search-path changes, temp objects, transaction controls,
DML (a trigger may change settings), opaque function calls, and ambiguous SQL.
The decision remains sticky after errors, rollback, or RESET: the proxy does not
claim it has reconstructed the backend's security context. Existing L1 entries
cannot answer after the change. A pristine read-only session still uses the shared
cache, and other sessions' writes still invalidate its entries.

Upgrade impact: sessions mixing reads with writes or context controls may have
fewer cache hits. Open a separate read-only connection when that fits the
application's permissions and consistency needs; do not move requests between
security contexts just to preserve hits. The library `CacheContext` interface
retains its existing contract; its caller owns runtime execution identity.

This is not catalog dependency proof: a view, an RLS policy or a supposedly pure
backend function can hide dependencies/effects from SQL-text classification.
Keep caching off where those cannot be established, and use native backend RLS
for isolation. The proxy's own simple-query tenant filter rewrites SQL before
lookup; write hints as block comments so that filter lands (see "Cache hints").
Opaque dependencies remain tracked separately from startup/session identity.

The admin JSON `/metrics` exposes `query_cache_context_bypassed` for otherwise
cacheable reads bypassed by this sticky decision. Prometheus exports
`heliosdb_proxy_query_cache_context_bypassed_total`. COPY inactivity expiry is
reported as `copy_input_timeouts` / `heliosdb_proxy_copy_input_timeouts_total`.
Counters start at zero for each proxy process; the default-off COPY deadline does
not increment its counter.

Tier hints apply to lookup and store: `cache=l1` stays connection-local, and
`cache=l2` neither consults nor populates L1. `cache=all` permits the normal
hierarchy; L3 still needs a semantic hint and enabled semantic configuration.
An unavailable requested tier bypasses capture. Client and rewritten hints take
the shortest TTL and intersect tier restrictions; incompatible restrictions skip.

`[cache] max_dependency_tables` (default 64, positive) bounds inferred/declaration
metadata per result. Larger sets bypass caching. The library setter is
`QueryCache::with_max_dependency_tables`; this limit is applied at construction,
not to live shared caches.

`cache_tables=base_a,base_b` adds dependencies to inferred SQL relations before
both lookup and the in-flight fill snapshot. A result missing a required declared
dependency is a miss. Declarations accept one to three dot-qualified unquoted
ASCII identifiers (PostgreSQL's identifier-length bound); invalid declarations
bypass caching. Keys are coarse lowercase basenames, as write invalidation uses.
They must be supplied on every dependent read; they do not discover hidden view,
function or RLS dependencies automatically. That catalog coverage remains open.

### Semantic tier (L3)

Opt-in twice: `semantic_enabled = true` turns the tier on, and only reads that carry a
`cache=semantic` hint use it, after L1 and L2 miss. The tier accepts only statements of
one small grammar — an allow-list, not a list of refused shapes. **A statement outside it
simply uses L1/L2** (exact text, and the fingerprint with literals in place); it is counted
in `semantic_ineligible`, never an error. The accepted statements read one table:

```text
SELECT [ALL | DISTINCT] <select list> FROM <relation> [WHERE <condition>]
  [GROUP BY <column>, …] [ORDER BY <column> [ASC | DESC] [NULLS FIRST | LAST], …]
  [LIMIT <digits>] [OFFSET <digits>] [;]
```

- **select list**: `*`, or items that are each a column or one of `count(*)`,
  `count|sum|min|max|avg([DISTINCT] <column>)`, with an optional output alias
  (`[AS] <name>`);
- **relation**: `<table>` or `<schema>.<table>`, with an optional alias (`[AS] <alias>`);
- **column**: `<name>` or `<qualifier>.<name>`, where the qualifier is the relation's
  alias (or, without an alias, the table's own name);
- **condition**: comparisons joined by `AND`/`OR`, each optionally preceded by `NOT`, in
  parentheses as needed; a comparison is `<column> <op> <literal or column>` (`=`, `<>`,
  `!=`, `<`, `<=`, `>`, `>=`), `<column> IS [NOT] NULL|TRUE|FALSE`, `<column> [NOT] IN
  (<literal>, …)`, `<column> [NOT] BETWEEN <literal> AND <literal>`, or `<column> [NOT]
  LIKE|ILIKE '<pattern>'`;
- **literal**: a number (`42`, `-1.5`, `.5`, `1e3`; no `_` separators), a plain `'…'`
  string (no `E`/`B`/`X`/`U&`/`N` prefix, no backslash), `TRUE`, `FALSE`, `NULL`;
- **names**: unquoted, ASCII (a name with a non-ASCII byte is refused: the proxy does not
  know the session's `client_encoding`, in which case folding could change a multi-byte
  character), at most 63 bytes, and not a PostgreSQL reserved word or a word of this
  grammar (`count`, `first`, `nulls`, …); a qualifier is spelled exactly like the alias
  (or the table) in case too;
- **comments**: only `helios:` hints made of words and `key=value` pieces
  (`/*helios:cache=semantic,cache_ttl=30*/`); any other comment makes the statement
  ineligible;
- **length**: at most `semantic_max_statement_bytes` (16 KiB by default); a longer
  statement is not parsed.

Refused, among others: quoted identifiers, `::` casts, any function other than the five
aggregates, `CASE`, arithmetic and string operators, `$n` parameters, dollar quotes,
prefixed strings, subqueries, joins and comma lists in `FROM`, `ONLY`, `TABLESAMPLE`,
`LATERAL`, `UNION`/`INTERSECT`/`EXCEPT`, `HAVING`, `WINDOW`, `FETCH`, `FOR UPDATE`/`SHARE`,
`GROUP BY ALL`/`DISTINCT`, ordinals in `ORDER BY`/`GROUP BY` (`ORDER BY 1`), `COLLATE`,
`OPERATOR(…)`, three-part names (`s.t.c`), a column named like the table or its alias
(PostgreSQL reads that as the whole row), an unqualified `GROUP BY` or `ORDER BY` name
equal to an output alias (in any case), a qualifier spelled otherwise than the alias or
the table (`SELECT T.id FROM kv t`), and a relation the table extraction did not find (a
write could not invalidate it). Also refused, because HeliosDB-Nano refuses or rewrites
them while their canonical form is that of a statement it runs: a relation alias without
`AS` that its SQL parser reserves (`FROM kv sort`; `sort`, `view`, `set`, `start`,
`format`, `global`, `partition`, `top`, `explain`, … — with `AS` any name works), the
names `exists`, `interval`, `struct`, `trim` and `top` (it cannot read `trim.val`), a
comment it ends elsewhere than PostgreSQL (a nested block comment, a `--` comment a lone
`\r` ends), and a statement one of its spacing-exact text rewrites may fire on: its
`AS OF` / `VERSIONS BETWEEN` rewrite, its removal of the first `SECURITY DEFINER` /
`SECURITY INVOKER` (`FROM xsecurity definer` reads the table `x` there) and its removal of
the list after `AS IDENTITY`. That is two words that end in `as` and start with `of` or
`identity`, end in `versions` and start with `between`, or end in `security` and start
with `definer` or `invoker`, or a string literal holding `AS OF`, `VERSIONS BETWEEN`,
`SECURITY DEFINER`, `SECURITY INVOKER` or `AS IDENTITY` in any case. A statement naming
a catalog it emulates — any `pg_…` or `information_schema` text, a table such as
`pg_settings`, `pg_tables` or `pg_catalog.pg_class`, or that text in a literal — is
refused (and a read naming a system catalog is cached by no tier at all, above): it answers those from a router that matches the raw text, spacing included
(`WHERE name='work_mem'` keeps every `pg_settings` row, `WHERE name = 'work_mem'` one;
`tablename='kv'` answers `pg_tables` with eight columns, `tablename = 'kv'` with five).
And a comment other than a plain hint is refused because HeliosDB-Nano and
HeliosDB-Lite read comments as text: Nano's planner searches the raw statement for
`AS OF` (`/* was offline */` holds it, and the statement fails), Lite cuts an `AS OF`
clause out of the raw text across the end of a comment (`-- as of now`, a newline,
`WHERE id = 1` loses its `WHERE`), and Lite's `SIMILAR TO` and `COLLATE` rewrites track
quotes without knowing comments (a quote in one flips what they take for a literal).

**How a read matches an entry is `semantic_match`**; neither mode needs an embedding
service.

- **`"verbatim"` (the default)**: the entry stored for the same statement text as the
  backend receives it, byte for byte, hint comments included (removing a hint would glue
  the words around it — `FROM t/*helios:…*/x` reads the table `t` aliased `x`, `FROM tx`
  another table — and HeliosDB-Nano reads a statement with a comment through another
  path than the same text without one). Case, whitespace, aliases, literals and the
  hint's own text all count. The grammar above still decides eligibility, so every
  entry reads one relation that writes retire exactly. Approximate substitution is not
  available (a threshold below 1.0 is a startup error). Sound on every backend.
- **`"canonical"` (PostgreSQL semantics only)**: the canonical form below. HeliosDB-Nano
  and HeliosDB-Lite re-read the raw text, so statements PostgreSQL reads alike may read
  differently there (an alias decides between Nano's point-lookup fast path and its
  planner, which fold names differently; Lite's `SIMILAR TO` rewrite reads `dissimilar
  tolerance` and `dissimilar  tolerance` differently). Once a backend connection's
  startup reports a HeliosDB `server_version`, the tier neither stores nor serves (every
  hinted read counts in `semantic_ineligible` and uses L1/L2), every entry stored before
  is retired, and one warning per process names `cache.semantic_match` and the node.

With `"canonical"`, a read is served from an entry with the same **canonical form**. Hint
comments, whitespace, keyword case, `!=` vs `<>`, the relation's alias and `AS` in
`FROM`, and which alias a qualifier uses do not matter:
`select val from kv where id = 1` and `SELECT val FROM kv AS t WHERE id = 1` are one
entry, and so are `SELECT t.val FROM kv AS t WHERE t.id = 1` and
`SELECT kv.val FROM kv WHERE kv.id = 1`. **Names keep their case**: the table, its
schema, every column and every output alias is compared as written. PostgreSQL folds
unquoted names, but HeliosDB-Lite never does (`Orders` and `orders` are two tables
there, `Name` and `name` two columns), HeliosDB-Nano's point lookups find a table as
written, and Nano reports an output column's label (its alias, or else its column's
name) as written in the RowDescription. So `SELECT val FROM KV …` and
`SELECT val FROM kv …`, `SELECT VAL …` and `SELECT val …`, or `… AS Total` and
`… AS total` never serve each other exactly; case variants only cost hit rate (an
aggregate is labelled by its function's name, which every backend folds: `COUNT(*)` and
`count(*)` are one entry). Below a threshold of 1.0 a bare column spelled in another
case is at most an approximate hit, with the stored label (see below).
**Whether a column is qualified does matter**:
PostgreSQL reads `t.f` as the column `f` when the table has one and otherwise as the
function call `f(t)` (attribute notation, the "computed field" pattern), while a bare `f`
is then an error, so `t.val` and `val` are never one entry. Everything else is kept as
written: the relation with its schema, the output aliases and a select-list `AS`, every
literal in place, parentheses, `ASC`/`DESC`/`NULLS` (no defaults filled in), `LIMIT` and
`OFFSET`. `id = 1` and `id = 2`, `<` and `>`, `ASC` and `DESC`, `s1.kv` and `s2.kv` never
share an entry. **`ORDER BY` and `GROUP BY` keys are compared as written**, never by what
they resolve to, since backends resolve a lone name differently: PostgreSQL sorts
`SELECT price_eur AS price FROM items ORDER BY price` by the output column `price`
(`price_eur`), HeliosDB-Nano by the table's own `price` column. Such a statement, a lone
`ORDER BY` or `GROUP BY` name equal to an output alias, is refused (it uses L1/L2);
`ORDER BY price_eur` and `ORDER BY items.price` are accepted, and `ORDER BY a` and
`ORDER BY t.a` are never one entry.

**Approximate column substitution** (only with `semantic_match = "canonical"` and
`semantic_similarity_threshold` below 1.0). In a statement without `DISTINCT` (in the select list or an aggregate) and without
`GROUP BY`, an unqualified select-list column without an output alias may be served from
an entry that lists another unqualified column at the same position, when the two column
names' embeddings have a cosine at or above the threshold,
position by position (names are compared as written: a column in another case is
another name, matched only through its embedding). A qualified column (`t.f`) is never substituted: it may
be the function call `f(t)`, which can return another number of rows (a set-returning
function) or fail where the stored column did not. Aggregates are always
compared exactly. The client then receives the **stored** statement's rows — the same
rows by construction — with the **stored column's values and name** in its
RowDescription. That is the only way the tier is approximate; approximate hits are counted
in `semantic_approximate_hits`. `1.0` (the default) switches it off entirely.

**What leaves the proxy.** Only the column names of stored results are sent to the
embedding endpoint, in clear text over http (use https, or keep the endpoint on
loopback), never literals, operators or table names. A name is embedded once a statement
listing it has returned a result and been stored; a lookup never sends the names its own
statement lists, which no backend has answered yet. So an approximate hit needs a stored
statement for each of the two names (the client's column is embedded after its first
miss, or after any other stored row that lists it). Embeddings are computed in the
background, at most
`semantic_embedding_concurrency` at a time, once per name in flight, and remembered in a
bounded LRU (at most `semantic_max_entries` names, and at most a quarter of
`semantic_max_bytes`, which the entries take first: an embedding never evicts an entry);
no lookup or store waits on the endpoint. A name is sent only when the memo has room for
every name it must be remembered with (a stored statement's columns; for a lookup, which
only fetches a stored entry's name it lacks, both names of each column it would
substitute, next to those of newer candidates): else it could not be kept, or would
evict the one it is compared with. While the entries leave the
memo too little room, no such name is sent (counted in `semantic_embed_skipped`):
**approximate matching pauses until the entries shrink**
(they expire, or writes retire them), while exact canonical hits continue. Size
`semantic_max_bytes` for the entries plus the embeddings you want remembered. A failure (error, timeout, non-2xx,
bad JSON, wrong dimension, oversized body) marks the endpoint down: no call is made for
`semantic_embedding_retry_secs`, then exactly one call at a time probes it (a probe that
outlasts the window keeps every other call off until it ends). Exact canonical hits
continue while it is down; only approximate matching pauses. At startup the daemon probes
it once (only when the threshold is below 1.0). Watch
`heliosdb_proxy_cache_semantic_endpoint_state`, `…_embed_errors_total` and
`…_embed_seconds` ([Admin API](admin-api.md)).

**Ollama** unloads an idle model; a cold load can exceed `semantic_embedding_timeout_ms`
and mark the endpoint down for a retry window. Set `OLLAMA_KEEP_ALIVE` (e.g. `-1`) on the
Ollama server, or raise the timeout.

**Bounds and eviction.** The tier's entries are split into shards by statement shape and
session context (`semantic_max_entries / 32` rounded down to a power of two, from 1 to 64;
64 at the default 5000 entries, about 78 each). A lookup or a store locks only its own
shard, and a store copies and sizes everything it keeps before it takes that lock, so
hinted reads of different statements do not wait on each other (the miss path of a
random-key workload stores on every read). `semantic_max_entries` and
`semantic_max_bytes` bound the **whole tier**: a store that takes it over either bound
evicts the oldest entries of its own shard, and only when that shard holds nothing older
than the new entry the oldest of the following shards, in turn. Eviction is therefore
oldest-inserted first within a shard and only approximately across the tier: an entry
can outlive an older one of a shard that received fewer stores (a tier below 64 entries
is one shard, an exact FIFO). The bounds hold whenever no store is in progress; while
stores run concurrently each can hold the tier one entry over them (or evict one more than
needed) for the moment it takes. With `semantic_similarity_threshold` at 1.0 a store never
touches the embedding memo.

**Cost of a hinted miss.** A hinted read that L1 and L2 miss is parsed once for the
tier's grammar, looked up, and stored in the tier when the backend's result arrives, on
top of the L1/L2 miss path. In the single-threaded `cache/l3/*` cases of
`benches/BASELINE.md` that work is about 3 µs for a short point read, most of it the
parse; with 8 threads missing and storing at once, a round takes about three times one
thread's lookup and store (`store_lookup_contended_8`). A hit saves a backend round trip,
so the hint pays off on reads that repeat or are paraphrased; on reads that never repeat
it is only overhead. End to end, on pgbench point reads of random keys, where every hinted
read missed and stored (2026-10-29: 16 and 64 clients, session and transaction pooling,
`semantic_match = "canonical"`, threshold 0.92), hinted reads ran 5–10 % fewer per second
than the same reads unhinted, and the concurrent writes stayed within the harness's noise.
Hint the reads that repeat, not every read.

Other limits: simple query protocol only; a standby-served result is never stored, so
with read offload (`[load_balancer] standby_reads`) hinted reads that a standby serves
never fill the tier; and HeliosDB-Nano before 4.42.0 answers a statement that starts with
a block comment with no rows — leading hints therefore only work through the
`[routing_hints]` strip, which forwards the statement without the comment.

### Exclusions and per-table TTL

`exclude_tables` and `[[cache.tables]] exclude = true` are enforced in the relay, ahead
of **both** result caches (this one and `[edge]`): a cacheable read that names an
excluded table is neither looked up, captured nor stored, and counts once in
`heliosdb_proxy_cache_excluded_total`. The check is **fail-closed**: it searches the raw
statement text, comments and literals included, for each name as a whole identifier
(case-insensitive), so `public.payroll`, `"Payroll"`, `FROM a, payroll` and
`FROM/**/payroll` are all caught. It is one pass over the statement whatever the number
of names: its cost grows with the statement's length, not with the length of the list. PostgreSQL truncates an identifier longer than 63 bytes
(clipping a multi-byte character), so a name of 60 bytes or more is also matched as the
start of a longer identifier. A name next to a character other than an ASCII letter
or digit, `_`, `$` or a letter (a Unicode space, U+00A0 or U+3000, which HeliosDB-Nano
and HeliosDB-Lite read as whitespace) is a whole identifier: `FROM`, a U+00A0 and
`payroll` is caught, `payrollé` is not. It also over-excludes: a column, an alias, a literal, a
comment or a keyword with the same name excludes the read too (a table named like an
unreserved keyword, `values` or `name`, matches every use of that keyword), and so does
any Unicode-escaped quoted identifier (`U&"…"`, which can spell a name without its
bytes). A PostgreSQL reserved or type/function-name keyword (`order`, `user`, `left`,
`table`, …) is **refused as a name at load**, in `exclude_tables` and `[[cache.tables]]`
alike: a table so named is only ever written quoted (`"order"`) or after a schema, while
the scan would match the keyword in nearly every statement (`ORDER BY`), excluding almost
every read or giving it that table's TTL. **Views and functions**
over an excluded table are not detected: list them as well. So are **partitions and
inheritance children**: a read of a parent returns its children's rows, and a read of a
child its parent's data, without naming the other; list the parent and every partition
or child. A `[[cache.tables]]` `ttl_secs` entry for a table that `exclude_tables` lists is
refused at load. **HeliosDB-Nano's `_hdb_code_<t>` and `_hdb_graph_<t>` tables** (its
code graph and knowledge graph, written by the engine itself, never by a statement
through the proxy) are also read as `_hdb_code.<t>` and `_hdb_graph.<t>`, the spelling
its `pg_tables` lists: a name may only be listed bare, and the scan matches whole
identifiers, so excluding such a table, or giving it a shorter TTL, takes both its
storage name and the bare `<t>` (`exclude_tables = ["_hdb_code_symbols", "symbols"]`;
the bare name also matches user tables called `symbols`).

`[[cache.tables]] ttl_secs` sets a table's TTL. A read of several tables uses the
shortest of their TTLs (`ttl_secs` for tables without one). A table TTL **longer** than
`ttl_secs` applies only to a read of the [semantic tier's grammar](#semantic-tier-l3)
(one relation, which the table extraction found, spelled in lower case like the
configured name — `FROM Orders` is another table than `orders` on a backend that does not
fold names — and none of the shapes it refuses, such as a lone `ORDER BY` name equal to
an output alias, a comment other than a hint, or a `pg_…` catalog) without a qualified column (`t.f` may
call a function `f(t)` that reads other tables) — whether or not the read is hinted for
the tier, and whether or not the tier is on; any other read (a join, a comma list, a
subquery, a quoted or function relation, a qualified column, a statement over
`semantic_max_statement_bytes`, …) is capped at `ttl_secs`. That check is syntactic: it
sees that the statement names one relation, not what that relation reads. **Writes that
reach a table without naming it do not retire its entries** with
`invalidation_source = "proxy"` (the default): a write to a partition or an inheritance
child (a read of the parent returns its rows), a foreign key's `ON DELETE`/`ON UPDATE`
`CASCADE`/`SET NULL`/`SET DEFAULT`, a trigger, or a **function called from a `SELECT`**
(`SELECT place_order(42, 3)`, as RPC-style applications write), which the proxy treats
as a read and never invalidates on. Likewise a **view** (a security-barrier
view, or a relation a rule rewrites, alike) returns rows that change with writes to its
base tables, and a table with a **row-level security policy** that reads other tables
(`USING (EXISTS (SELECT 1 FROM acl …))`) returns rows that change with writes to those;
a read of either never names them. Such cached reads are served until their TTL ends, so
never give such a table or view a longer TTL (with `"logical"`, cascades, triggers and a
function's writes are decoded as changes of the table itself, so give a table written
through functions a longer TTL only with `invalidation_source = "logical"`; but a
partition's change still names the partition, or with `publish_via_partition_root` the
root, never both, and a view's or a policy's tables only ever name themselves). A shorter TTL on a table does not reach a
view over it either: give the view its own `[[cache.tables]]` entry, as exclusions list
views too. A **shorter** table TTL holds fail-closed: for a
read outside that grammar the statement text is also scanned, the way exclusions are,
and every configured name it mentions anywhere (as a whole identifier, comments and
literals included, a name of 60 bytes or more also as the start of a longer identifier,
which PostgreSQL truncates to 63 bytes) applies its TTL; a Unicode-escaped identifier
(`U&"…"`) applies the shortest. L1 admits TTLs up to the longest configured. A table name
applies to that table in every schema. A client `cache_ttl` hint can only shorten the
result. **Table TTLs bind `[edge]` too**, as a cap: an edge entry lives
`[edge] default_ttl_secs`, or less when its read names a table whose `ttl_secs` is
shorter (found by the same fail-closed text scan, comments and literals included): then
that table's TTL. A longer table TTL never extends an edge entry. This holds whether or
not `[cache]` itself is enabled.

### Refresh-ahead

Without it, a hot key's entry ends for every reader at once: each connection's L1 copy
and the shared L2 entry expire together, and every client that reads the key in the next
round trip misses and runs the statement on the backend (a stampede), each paying the full
backend latency. With `refresh_ahead_ratio = r` (0 < r < 1), the first read that finds an
L1 or L2 entry at least r × its own TTL old (the TTL a `cache_ttl` hint or a
`[[cache.tables]]` TTL gave it) **claims its refill**: that one read is treated as a miss
— it bypasses its own L1 copy, runs on its own backend connection, and its result is
stored through the normal store path (every guard applies: `max_result_bytes`, the
capture ceiling, exclusions, the C-02 write generation taken when the fill starts),
replacing the entry. Every other read keeps being served the current entry until the
refill lands or the entry's TTL ends. So:

- the backend runs a hot statement once per refresh window instead of once per client at
  expiry, and a key read at least once between its refresh point and its end is refilled
  before it ends, so its readers see no expiry miss (unless the refill takes longer than
  the TTL left);
- an entry nobody reads after its refresh point is not refilled: it expires as before.
  There is no background work and no proxy-owned connection: the refill is a client's own
  read, under that client's credentials and session;
- the cost is one extra backend read per hot entry per TTL (an entry refreshed at
  `0.8` is refilled every 0.8 × TTL instead of every TTL). What a read is served between
  the refresh point and the refill is never older than without refresh-ahead.

**L1 copies.** A connection whose L1 copy is past the refresh point checks the shared
entry on each read (the L2 lookup an L1 hit otherwise skips) until it picks up the refill
from L2; until the refill lands it is served its own copy. A connection that does not read
the key in that window keeps its old copy, which expires on its own TTL; its next read then
takes the refill from L2. L3 (semantic) entries are not refreshed ahead: they expire on
their TTL. Refresh-ahead needs L2, which the daemon always runs.

**Claims.** A claim ends when the claimant's refill is stored (counted in
`heliosdb_proxy_cache_refresh_ahead_completed_total`), or when it is not stored for any
reason — an error response, a result over `max_result_bytes` or the capture ceiling, a
write that raced the fetch, a standby's answer, a client that went away (counted in
`heliosdb_proxy_cache_refresh_ahead_abandoned_total`); the next read past the refresh point
then claims again. A claim older than `refresh_ahead_claim_timeout_ms` is taken over by the
next read that finds the entry due (counted as abandoned), so a lost claimant never blocks
refreshes; its refill is still stored if it arrives. Claims are counted in
`heliosdb_proxy_cache_refresh_ahead_claims_total` (each is also a miss); JSON
`query_cache.refresh_ahead` on `/metrics`. `[cache]` is read at startup, so a new ratio
takes a restart.

### Cache heatmap

With `heatmap_enabled = true` (and `enabled = true`) the cache counts, per table and per
time bucket, what happens to the reads and writes it sees; `GET /api/cache/heatmap`
([admin API](admin-api.md#get-apicacheheatmap)) sums the buckets inside the window
(`heatmap_bucket_secs × heatmap_buckets`) and lists the tables hottest first. The table
names are the ones C-02 invalidation uses (lower-case, unqualified: `public.orders` and
`orders` are one table). Per table:

| Field | What it counts in the window |
|-------|------------------------------|
| `hits` | Hits on any tier (L1, L2, L3), counted on every table of the served entry (a join's hit counts for each of its tables). A compressed L2 entry counts once decoded; an L1 copy served past its refresh point while another read refills it ([refresh-ahead](#refresh-ahead)) is a hit too. |
| `misses` | Lookups that went to the backend, on the statement's tables (already extracted by the lookup; the heatmap adds no parse). A table's misses count once it is tracked: before its first hit, store, write or refusal they count in `untracked_misses`, so reads of tables that do not exist cannot fill the set. A read that claims a [refresh-ahead](#refresh-ahead) refill is a miss (never `expired`); a `cache_refresh` read is not one (it looks nothing up, as for `heliosdb_proxy_cache_misses_total`), but its store counts. An L2 entry that does not decompress is a miss, not `expired`. |
| `expired` | Of `misses`: the L2 entry was there but past its TTL. |
| `stores`, `stored_bytes` | Results stored, and their size before any L2 compression (not what is retained now: the cache keeps no per-table byte count, so `retained_bytes` is not reported). |
| `invalidations` | C-02 write marks of the table: one per autocommit write cycle or committed transaction that wrote it through this proxy, and with `invalidation_source = "logical"` one per decoded transaction too (a write through the proxy then counts twice). Whole-cache invalidations (writes of unknown scope) count once in the top-level `invalidate_all`. |
| `stale_rejected` | Entries refused because the table was written since their fetch, per tier (a read whose L1 and L2 entries were both retired counts 2), like `heliosdb_proxy_cache_stale_rejected_total`. |
| `fills_raced` | Results not stored because a write to the table raced their fetch. |
| `hit_ratio` | `hits / (hits + misses)`; `null` without a read. |
| `temperature` | `hot`, `warm`, `cold` or `frozen`: the quartile of the table's reads among the tables read in the window (top quartile hot); a table with no read is `frozen`. |
| `last_access_secs_ago` | Seconds since its last hit or miss (`null` if it never had one). |

**Recommendations** are derived from those counters only, for a table with at least
`heatmap_min_samples` reads in the window whose name the `[cache]` table keys accept, at
most one per table:

- **`cache.exclude_tables`, `add`** — more `invalidations` than `hits`: writes retire its
  entries faster than reads reuse them, so caching it costs a capture and a store per
  fill and serves little.
- **`cache.tables.ttl_secs`, `raise`** (a `[[cache.tables]]` entry for the table) — more
  of its misses were `expired` than not: entries outlive every write but not their TTL.
  The reason quotes the TTL in force; a TTL longer than `ttl_secs` applies only to
  single-table reads of the [semantic grammar](#semantic-tier-l3) (see
  [Exclusions and per-table TTL](#exclusions-and-per-table-ttl)). Not made when the
  churn rule applies.

No "lower the TTL" recommendation is made: a stale rejection is a write the proxy saw,
which C-02 already handles whatever the TTL, and writes the proxy does not see (the TTL's
real job) show in no counter.

Recording takes no lock: each tracked table owns its ring of atomic counters, the table
set is replaced copy-on-write when a table is first seen, and the first record of a new
bucket resets the slot it reuses without making other recorders wait (a sample landing
during those few stores is dropped). `overflow` counts samples of tables the full set
could not take since startup.

### Cache hints

Hints are SQL block comments `/*helios:key=value,…*/`, read only outside string literals
and quoted identifiers; one comment may carry several, comma-separated
(`/*helios:cache=semantic,cache_ttl=60*/`), also together with routing hints. **Do not put
cache hints next to `route=primary` or `consistency=strong`**: with `[routing_hints]` on,
those make the proxy treat the read as a write — it runs on the primary and bypasses
every cache tier, neither looked up nor stored. A result a standby serves
(`route=standby`) is never stored either. The parser
also reads a `-- helios:key=value` line comment, but do not use that form with
`[multi_tenancy]`: a line comment runs to the end of the line, so it also comments out
the tenant filter the proxy appends to a SELECT without `WHERE`. The cache acts on:

| Hint | Effect |
|---|---|
| `cache=skip` (also `bypass`, `none`, `no`, `off`, `false`, `disable`) | Neither look up nor store this read. `bypass` and `none` are the routing parser's words for it too, which strips them (below). |
| `cache_ttl=N` / `ttl=N` (seconds, or `500ms`, `5m`, `1h`, `1d`) | A shorter TTL for this result; a longer one is capped at the configured TTL. It also bounds what the read is served: an entry older than `N` (stored by an unhinted read, or under a longer hint) is a miss on every tier, and the result is fetched and stored with the shorter TTL. A zero TTL (`0`, `0ms`) means "always fresh" and acts as `cache=skip` (nothing looked up, captured or stored, so the entry unhinted reads share stays). A value too large or unparsable is ignored. |
| `cache=semantic` (also `semantic`, `cache=l3`, `cache=vector`) | Use the semantic tier (with `semantic_enabled`). |
| `cache_refresh` (also `refresh`, `nocache_read`, `cache=refresh`, `cache=force`, `cache=update`) | Look nothing up on any tier: the read goes to the backend and its result is stored as a miss's is, every guard included (a cacheable read outside a transaction, exclusions, `max_result_bytes`, a write racing the fetch), replacing the shared L2 entry, this text's L1 copy on this connection and, with `cache=semantic`, its L3 entry. Other connections' L1 copies, and this connection's copy under another text of the statement, are served until their TTL ends (or, with [refresh-ahead](#refresh-ahead), until they pick the refill up past their refresh point). With `cache=skip` it is a skip. Counted in `heliosdb_proxy_cache_refresh_hint_total`, not as a miss. `cache=refresh`, `force` and `update` are the routing parser's refresh words too, which it strips (so a leading `/*helios:cache=refresh*/` works with `[routing_hints]`; a leading bare `cache_refresh` does not, below). |

`cache=l1` / `cache=l2` restrict both lookup and store to that tier; an L2 hit
under `cache=l2` is not promoted into L1. `cache=all` permits the normal hierarchy
(L3 still requires its semantic hint). `cache=on` (also `yes`, `true`, `enable`,
`all`) is also what an extended-protocol read needs under the default
`[cache] extended_protocol = "hint"` (see
[Extended-protocol reads](#extended-protocol-reads)); on the simple protocol it
changes nothing. `cache_tables=a,b` adds declared relations
to inferred dependencies; it never removes inferred ones. Declarations must be
present on every dependent read. Malformed or oversized dependency lists and
incompatible client/rewriter tier restrictions bypass caching.
Placement: a hint **after** the statement always works (`SELECT … /*helios:cache=skip*/`).
A **leading** hint works when `[routing_hints] enabled` (with the default `strip_hints`)
and the key is one the routing parser knows (`cache=…`, `cache_ttl=<seconds>`): the
strip forwards the statement without the comment, and the cache reads the hints from the
client's own text. Any other leading comment keeps the read uncacheable. `[edge]` ignores
cache hints.

---

## Lag-Aware Routing (`[lag_routing]`)

Replica-lag-aware routing + timer and causal-LSN read-your-writes. Only enforced with the
`lag-routing` feature and `enabled = true`.

```toml
[lag_routing]
enabled = true
ryw_window_ms = 500
max_lag_bytes = 0
require_known_lag = false
causal_lsn = true
# causal_token_secret = "${HELIOS_CAUSAL_SECRET}"
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | bool | `false` | Enable lag-aware read routing + read-your-writes. |
| `ryw_window_ms` | u64 | `500` | Fallback timer window (milliseconds) keeping a session's reads on the primary after a write when LSNs are unavailable (`0` disables the timer window). |
| `max_lag_bytes` | u64 | `0` | Exclude a standby when its measured replication lag exceeds this many bytes (`0` = no lag-based exclusion). |
| `require_known_lag` | bool | `false` | Strict freshness: when `true`, a standby whose lag was never measured is excluded instead of being treated as fresh. Lag and WAL positions (`primary_lsn` / `replay_lsn`) are measured when `[health] user` is configured. |
| `causal_lsn` | bool | `true` | Causal read-your-writes: records the primary's latest `primary_lsn` on a session write (or accepts an explicit `SET [LOCAL] helios.min_lsn = '0/...'`, `/*helios:min_lsn=0/...*/`, or gateway `X-Helios-Min-LSN` header) and admits standbys whose sampled `replay_lsn >= min_lsn`, falling back to the primary when no standby has caught up. |
| `causal_token_secret` | string | *(none)* | Optional HMAC-SHA256 secret signing and verifying `X-Helios-Commit-LSN` / `X-Helios-Min-LSN` tokens on the HTTP SQL and GraphQL gateways so untrusted clients cannot forge LSN floors. |

> **Requirement for WAL LSN & `X-Helios-Commit-LSN` measurement:** Primary/standby WAL positions (`primary_lsn` / `replay_lsn`), byte lag, causal LSN routing, and HTTP `/sql` `X-Helios-Commit-LSN` emission are measured only when `[health] user` is set (e.g., `user = "postgres"`; trust backends need no password). Without `[health] user`, health probes send a credential-less SSLRequest, WAL LSN stays unknown (`X-Helios-Commit-LSN` is omitted), and both daemon startup and `heliosdb-proxy check` emit a warning.

---

## Routing Hints (`[routing_hints]`) and `EXPLAIN (HELIOS)`

SQL-comment routing hints (`/*helios:route=primary*/`). Only honored with the
`routing-hints` feature and `enabled = true`.

```toml
[routing_hints]
enabled = true
strip_hints = true
vector_fallback = "read"
bounded_max_lag_ms = 1000
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | bool | `false` | Parse and honor `/*helios:...*/` hints; an applied hint overrides default verb routing (but never a plugin `Block`). |
| `strip_hints` | bool | `true` | Remove the hint comment from SQL before forwarding to the backend. |
| `vector_fallback` | string | `"read"` | Fallback when `/*helios:route=vector*/` finds no healthy node tagged `"vector"` (`[[nodes]] tags`): `"read"` (normal read-pool routing), `"primary"` (route to the primary), or `"refuse"` (return SQLSTATE `57P03`). The same applies when the node does not accept the session's connection. |
| `bounded_max_lag_ms` | u64 | `1000` | Maximum standby lag budget (milliseconds) honored by `/*helios:consistency=bounded*/` (`>= 1`). |

Supported routing hint keys inside `/*helios:...*/`:
- `route=primary | standby | vector`, `node=<name_or_host:port>`
- `consistency=strong | bounded | eventual` (`max_lag=<ms>`)
- `min_lsn=<X/Y>` (causal WAL LSN floor)
- `branch=<name>` (moves session to `<name>` or `<base>@<name>`; see [Branch routing](#branch-routing))
- `cost=<N>` (honored when `[rate_limit] cost_hints = "raise_only"`)
- `cache=on|skip|refresh|semantic|l1|l2|all`, `cache_ttl=<duration>`, `cache_tables=a,b`

Hints are recognised only in comments outside string literals, dollar-quoted
literals and quoted identifiers; text such as `/*helios:route=standby*/` inside a
literal is data, neither routed on nor changed.

**Prepared statements.** A hint that chooses where a statement runs (`route`, `node`,
`consistency`, `max_lag`, `min_lsn`, `branch`) counts, in a prepared statement, only for the
request that parses the statement. When the statement is executed again, with `Bind` and
`Execute` but without a `Parse`, the hint is not looked at and the request is routed as if it
had none. One exception: with read offload (`[load_balancer] read_write_split = true`) the
hint of the first statement of such a request still counts. An application that chooses the
node of every execution has to send the statement unprepared.

### In-proxy route inspection (`EXPLAIN (HELIOS)`)

Any PG-wire session can run `EXPLAIN (HELIOS) <sql>` or `EXPLAIN (HELIOS, FORMAT JSON) <sql>`
(case-insensitive, simple or extended protocol) to inspect how the proxy classifies and
routes `<sql>` **without executing `<sql>` on any backend**. The synthetic result set
reports the target node, role, routing reason, read/write classification, cache
eligibility, parsed hints, causal LSN floor, circuit-breaker state, and pooling mode. The
same non-executing route decision engine backs `POST /api/route/explain` on the admin API
and the `explain_route` MCP tool.

---

## Rate Limiting (`[rate_limit]`)

Token-bucket, sliding-window, SQL-cost, priority, and concurrency limiting. Only enforced
with the `rate-limiting` feature and `enabled = true`. Rate, burst, window, cost, priority,
and per-key overrides reload live on `SIGHUP`; inspect live bucket state at
`GET /api/rate_limit`.

```toml
[rate_limit]
enabled = true
default_qps = 1000
default_burst = 2000
max_concurrent = 0
key_by = "user"
unknown_tenant_key = "_unknown"
cost_estimation = false
cost_hints = "ignore"
on_limit = "reject"

[rate_limit.priority]
critical = 0.5
high = 0.75
normal = 1.0
low = 1.5
background = 2.0

[rate_limit.costs]
select = 1
insert = 2
update = 3
delete = 3
ddl = 10
vector_search = 3
full_scan_multiplier = 5

[[rate_limit.overrides]]
key = "tenant:acme"
qps = 500
burst = 1000
max_concurrent = 16
on_limit = "queue"
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | bool | `false` | Enforce rate limits. |
| `default_qps` | u32 | `1000` | Sustained tokens/sec per bucket. |
| `default_burst` | u32 | `2000` | Token-bucket depth (burst) per bucket. |
| `max_concurrent` | u32 | `0` | Enforced per bucket: at most this many requests of one `key_by` bucket are in flight at once (`53400` above it; `COMMIT`/`ROLLBACK` always pass so a session can end its transaction). `0` = not enforced. |
| `key_by` | string | `"user"` | Bucket key: `user`, `client_ip`, `database`, `tenant`, or `global`. |
| `unknown_tenant_key` | string | `"_unknown"` | Bucket key used under `key_by = "tenant"` when a session or gateway request carries no resolved tenant. |
| `window_max_requests` | u32 | `0` | Optional sliding-window ceiling within `window_secs` (`0` = off). |
| `window_secs` | u64 | `60` | Length of the sliding window, seconds (`>= 1`). |
| `window_sub_windows` | usize | `60` | Ring-buffer sub-windows dividing `window_secs` (`1..=3600`, ~264 bytes/key at 60). |
| `cleanup_interval_secs` | u64 | `60` | How often idle buckets back at full capacity are dropped (`>= 1`). |
| `max_buckets` | usize | `100000` | Cap on distinct tracked buckets; excess keys share one overflow bucket (`0` = unbounded). |
| `cost_estimation` | bool | `false` | Charge single-pass lexical SQL cost (`[rate_limit.costs]`) instead of `1` token per statement. |
| `cost_hints` | string | `"ignore"` | `"ignore"` or `"raise_only"` (`/*cost=N*/` or `/*helios:cost=N*/` can only raise the estimated cost, never lower it). |
| `max_cost` | u32 | `0` | Per-request cost ceiling (`0` uses `[rate_limit.costs].max_cost`, capped at bucket burst so a single query never exceeds bucket capacity). |
| `on_limit` | string | `"reject"` | Action when a bucket lacks tokens: `"reject"` (return `53400` / HTTP `429` immediately), `"queue"` (FIFO wait up to `max_wait_ms`, bounded by `queue_size`), or `"throttle"` (pace for up to `throttle_delay_ms`). |
| `max_wait_ms` | u64 | `5000` | Maximum wait in `"queue"` mode before rejecting (`1..=300000`). |
| `queue_size` | usize | `1000` | Maximum concurrent waiters across `"queue"` buckets (`>= 1`). |
| `throttle_delay_ms` | u64 | `100` | Pacing delay in `"throttle"` mode (`1..=60000`). |
| `priority_by_user` | map | `{}` | Map of PostgreSQL username → priority tier (`critical`, `high`, `normal`, `low`, `background`); sessions can also set `helios.priority` via startup options or `SET helios.priority`. |
| `[rate_limit.priority]` | table | `0.5 / 0.75 / 1.0 / 1.5 / 2.0` | Cost multipliers for `critical`, `high`, `normal`, `low`, and `background` priority tiers (`> 0`). |
| `[rate_limit.costs]` | table | see example | Base token costs (`select`, `insert`, `update`, `delete`, `ddl`, `admin`, `transaction`, `vector_search`, `other`), additive weights (`expensive_clause`, `join`, `subquery`, `aggregation`, `cte`), `full_scan_multiplier`, and `max_cost`. |
| `[[rate_limit.overrides]]` | table array | `[]` | Per-bucket overrides (`key` = `user:<name>`, `ip:<addr>`, `db:<db>`, `tenant:<id>`, or `global`, with `qps`, `burst`, optional `max_concurrent` and `on_limit`). |

> The keys are `default_qps` / `default_burst`. A file that says `global_qps` /
> `global_burst` loads with a warning naming the right key and the limiter runs at its
> defaults; `strict_config = true` refuses it instead.

A refused statement (53400) never reaches the backend. Inside a transaction its
`ReadyForQuery` reports the transaction's real status (`T`, or `E` in a failed one), and unlike an error from
PostgreSQL the refusal does not abort the transaction: the backend transaction stays open,
so a `COMMIT` sent after it commits the statements that ran before the refused one. A
client that carries on after an error inside a transaction (a psql script without
`ON_ERROR_STOP`, an application that logs the error and continues) must roll back itself.
The circuit breaker's fast-fail and a plugin `Block` behave the same way.

A message that continues an extended-protocol cycle the backend already holds open —
anything the client sends after a `Flush` forwarded part of the cycle (more
`Bind`/`Execute`/`Flush` batches of a pipeline, up to the `Sync`), or after an
extended-protocol `COPY` ended, and the `Sync` or `Query` that settles it — is never
refused, by the limiter or by an open circuit, and never answered from the query or edge
cache: it belongs to a request admitted at the cycle's first forwarded batch, and only the
backend's own reply settles the cycle. (A refusal there would tell the client that the
cycle failed while the backend kept it open, to skip the next cycle or to commit the
flushed part with it.) Such a message is still charged: one that runs statements of its
own (a batch with an `Execute`, or a `Query`) takes a token like any request, and with the
bucket empty it waits for the token to refill (the limiter's retry delay, at most 5 s,
the same cap as any backpressure sleep) instead of being refused, then runs. A client
pipelining `Execute`s behind `Flush`es without a `Sync` therefore runs at the bucket's
rate. A `Sync`, `Flush`, `Describe` or `Close` alone runs no statement and costs nothing.
A bare `Flush` with no extended cycle open never reaches the limiter (or an open circuit)
at all: the proxy consumes it, as PostgreSQL answers nothing to one, so it is never
refused and never discards the request the client sends after it.

A refused `Flush`-terminated batch that starts an extended cycle is that cycle's error. As
PostgreSQL does after an error, everything the client sends after it up to the `Sync`
(more `Bind`/`Execute`/`Flush` batches, a `Query`) is discarded and never reaches the
backend, even once the bucket has refilled, so no later part of the cycle runs, or is
committed by the `Sync`, behind the error; the `Sync` is answered with `ReadyForQuery`
(the transaction's status) and is not charged. An open circuit's fast-fail of such a batch,
and the error a failover answers one with when it does not re-run it, end the cycle the
same way.

---

## Circuit Breaker (`[circuit_breaker]`)

Per-node sliding-window and rolling adaptive circuit breaker. Only enforced with the
`circuit-breaker` feature and `enabled = true`. Thresholds, SQLSTATE trip lists, adaptive
settings, and per-node overrides reload live on `SIGHUP`; operators can inspect and force
node states via `GET/POST /api/circuit`.

```toml
[circuit_breaker]
enabled = true
failure_threshold = 5
failure_window_secs = 30
open_secs = 10
success_threshold = 3
half_open_max_probes = 2
trip_on_sqlstates = ["57P01", "57P03"]
adaptive_enabled = false
adaptive_window_secs = 3600
adaptive_min_threshold = 0
adaptive_max_threshold = 100
adaptive_sigma = 3.0
adaptive_min_samples = 10

[[circuit_breaker.nodes]]
node = "standby-1"
failure_threshold = 10
open_secs = 30
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | bool | `false` | Trip failing backends out of rotation. |
| `failure_threshold` | u32 | `5` | Backend faults within `failure_window_secs` that open a node's circuit (`>= 1`). |
| `failure_window_secs` | u64 | `30` | Sliding window over which backend faults are counted (`>= 1`). |
| `open_secs` | u64 | `10` | Cooldown duration (alias `cooldown_secs`) before an open circuit transitions to half-open (`>= 1`). |
| `success_threshold` | u32 | `3` | Consecutive successful half-open probes (alias `half_open_success_threshold`) required to close the circuit (`>= 1`); any failed probe reopens it. |
| `half_open_max_probes` | u32 | `2` | Maximum concurrent half-open probes admitted to a node at once (`>= 1`); excess requests fast-fail while probes are in flight. |
| `trip_on_sqlstates` | list of strings | `[]` | 5-character PostgreSQL SQLSTATE codes (e.g. `"57P01"`, `"57P03"`, `"53300"`) that count as breaker failures alongside transport/connect faults. |
| `adaptive_enabled` | bool | `false` | Compute a dynamic failure threshold from rolling failure-count history (`mean + adaptive_sigma * stddev`), clamped to `[adaptive_min_threshold, adaptive_max_threshold]` once `adaptive_min_samples` windows are collected. |
| `adaptive_window_secs` | u64 | `3600` | Rolling baseline window for adaptive threshold calculation (`>= 60`). |
| `adaptive_min_threshold` | u32 | `0` | Floor on the adaptive threshold (`0` uses `failure_threshold`). |
| `adaptive_max_threshold` | u32 | `100` | Ceiling on the adaptive threshold (`>= failure_threshold`). |
| `adaptive_sigma` | f64 | `3.0` | Standard-deviation multiplier above the rolling mean (`> 0`, finite). |
| `adaptive_min_samples` | usize | `10` | Minimum completed sample buckets before the adaptive threshold activates (`>= 1`). |
| `[[circuit_breaker.nodes]]` | table array | `[]` | Per-node overrides matching a `[[nodes]]` `name` or `host:port` (`node`, `failure_threshold`, `failure_window_secs`, `open_secs`, `success_threshold`, `half_open_max_probes`). |

While a circuit is open, reads prefer other nodes; once its `open_secs` have passed the
node is eligible again, so a recovered node takes traffic back without a restart. The
same applies to the HTTP SQL, MCP and GraphQL gateways (a fast-fail there is HTTP 503).

A fast-fail (08006 `circuit open for node ...`) never reaches the backend. Inside a
transaction it reports the transaction's status (`T`) and does not abort the transaction: a
later `COMMIT` commits the statements before it (see Rate Limiting above). A message that
continues a cycle a node already holds open (anything after a `Flush` forwarded part of the
cycle up to its `Sync`, see Rate Limiting above) is never fast-failed, executing batches of
a `Flush`-chained pipeline included: it goes to that node's connection, whose reply or
failure settles the cycle. The circuit applies again from the next request. A fast-fail of
a `Flush`-terminated batch that starts a cycle discards the rest of that cycle up to its
`Sync` (see Rate Limiting above).

---

## Operational Limits (`[limits]`)

Session/protocol safety bounds and relay timeouts. Each key was previously a
compiled-in constant; the defaults reproduce those constants exactly, so an
absent `[limits]` block is byte-for-byte unchanged. All values are resolved once
at startup. `validate()` rejects `0` for any of these (a `0` disables a safety
bound rather than meaning anything useful).

```toml
[limits]
max_cancel_keys = 100000
startup_timeout_secs = 30
backend_write_timeout_secs = 30
backend_read_timeout_secs = 30
client_write_timeout_secs = 60
reprepare_timeout_secs = 15
max_prepared_statements = 8192
max_prepared_bytes = 67108864
max_pending_bytes = 67108864
max_backend_frame_bytes = 104857600
backend_response_timeout_secs = 0
backend_cancel_timeout_ms = 5000
tr_max_observation_bytes = 1048576
max_total_idle_backend_conns = 8192
pool_reap_interval_secs = 30
replay_deadline_secs = 300
max_client_connections = 0
client_idle_timeout_secs = 0
client_admission_wait_secs = 0
client_tcp_keepalive_secs = 60
gateway_pool_max_idle = 16
tr_max_replay_statements = 1000
tr_max_replay_bytes = 4194304
tr_max_session_set_statements = 256
tr_max_tracked_savepoints = 1024
tr_max_cycle_statements = 16
latency_buckets_ms = [1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000]
tr_buffer_small_reads_bytes = 0
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `max_cancel_keys` | usize | `100000` | Capacity of the query-cancellation key map (a client's `BackendKeyData` → its session). At capacity the oldest key makes room, that of an ended session first if one is among the oldest few. |
| `startup_timeout_secs` | u64 | `30` | Deadline for the pre-auth startup exchange (TLS negotiation + startup/authentication); bounds slow-loris handshakes. |
| `backend_write_timeout_secs` | u64 | `30` | Timeout for a single backend write on the forward path. When it expires, the client's statement fails; the node is not marked as failed. |
| `backend_read_timeout_secs` | u64 | `30` | How long the backend may send nothing while a statement runs. After that the proxy cancels the statement and the client gets `08007` (outcome unknown); with `tr_mode = "none"` the session ends with `57P01`. Raise it for statements that work longer without sending anything, such as a large aggregate or `CREATE INDEX`. The node is not marked as failed. |
| `client_write_timeout_secs` | u64 | `60` | Timeout for a single client write, so a wedged client cannot pin a proxy task (and its backend connection) forever. |
| `reprepare_timeout_secs` | u64 | `15` | Timeout for the out-of-band re-prepare exchange performed on a backend connection switch. When it expires, for example behind a lock on the table, the client's statement fails with `57P01` and the session goes on (with `tr_mode = "none"` it ends); the node is not marked as failed. After a `Flush` in the same cycle, the larger of this and `backend_read_timeout_secs` applies. |
| `max_prepared_statements` | usize | `8192` | Per-session cap on distinct named prepared statements. |
| `max_prepared_bytes` | usize | `67108864` | Per-session cap on aggregate bytes retained in the statement registry (64 MiB). |
| `max_pending_bytes` | usize | `67108864` | Per-session cap on the un-flushed extended-protocol `pending` buffer (64 MiB). |
| `max_backend_frame_bytes` | usize | `104857600` | Cap on the declared length of one backend response frame on every streaming relay; a header above it or below the 4-byte minimum closes the backend as malformed (100 MiB, the frontend message cap). Bounds a frame, not a result set. |
| `backend_response_timeout_secs` | u64 | `0` | Whole-response deadline for one backend response on the streaming relays, first read to `ReadyForQuery`. `backend_read_timeout_secs` re-arms per read and cannot catch a slow drip inside one response; this can. `0` disables (prior behaviour). |
| `backend_cancel_timeout_ms` | u64 | `5000` | Bound on sending one CancelRequest to a backend: the TCP connect, the request, and the backend closing that connection once it has signalled the statement (as libpq's `PQcancel` waits for it). Covers a client's CancelRequest, which goes to every backend connection its session holds at that moment, and the one the proxy sends itself before it drops a backend connection on which a request it delivered may still be running: a `backend_read_timeout_secs` or `backend_response_timeout_secs` expiry, a client gone mid-response, another fault that leaves the socket open, or a session that ends (client gone, `Terminate`, an idle timeout) with an extended cycle a `Flush` dispatched, or an extended COPY's end, still open there. PostgreSQL notices a closed client socket only when it next writes to it (`client_connection_check_interval` is off by default), so without the cancel such a statement runs on with its locks for its whole duration, and outside `[multi_tenancy] max_active_queries_per_tenant`, whose permit the session returns only after the cancel was sent. The cancel stops the statement only on a backend that implements CancelRequest (PostgreSQL; PgBouncer forwards it); one that does not (HeliosDB-Nano ignores it) runs the statement to completion. Only a session whose tenant has an active-query cap waits for that cancel (up to this bound); every other session (no `[multi_tenancy]`, an unknown tenant, or one without an active-query cap) sends it in the background, so its failover, re-execution or next message never waits for a backend host that does not answer. A backend that already closed or reset the connection gets none; one that does not close the cancel connection in time is assumed to have taken the request. A pooled connection is not handed to another session while a client's cancel is on its way to it, and it is closed if the backend did not confirm that cancel in time. Must be 1..=31536000000 (1 year). Applied at startup. |
| `tr_max_observation_bytes` | usize | `1048576` | In-session TR: response bytes hashed per recorded statement into an observation digest, re-verified when the transaction is replayed; divergence rolls the replay back with `40001`. A response over the cap has no verifiable digest, so its transaction becomes non-replayable. |
| `max_total_idle_backend_conns` | usize | `8192` | Global ceiling on idle backend-pool connections across all `(node,user,db)` identities. Only consumed with the `pool-modes` feature; parsed-and-ignored otherwise. |
| `pool_reap_interval_secs` | u64 | `30` | How often the idle-connection reaper runs. |
| `replay_deadline_secs` | u64 | `300` | Overall wall-clock deadline for one operator time-window replay (`POST /api/replay`). `query_timeout` bounds each statement; this bounds the run. On expiry the replay stops at the current statement and reports `deadline_exceeded` + partial progress. `0` disables the overall deadline. Max `31536000`. |
| `max_client_connections` | usize | `0` | Ceiling on concurrently-served client connections on the PG-wire listener. `0` = unlimited. Excess connections are refused with SQLSTATE 53300 (see `client_admission_wait_secs`). Applied at startup; a SIGHUP change is ignored with a warning. |
| `client_idle_timeout_secs` | u64 | `0` | Close an authenticated idle session after this many seconds. `0` = wait forever (historical behaviour). Applied at startup. |
| `copy_idle_timeout_secs` | u64 | `0` | Most seconds without client input during `COPY FROM STDIN`. `0` disables the deadline. Unlike `client_idle_timeout_secs`, it covers a paused COPY and a partially received CopyData frame. Each read of client bytes resets it; backend notifications do not. An extended COPY also remains bounded while its client owes the final Sync, once the backend has completed or failed the input. The proxy requests a Flush after the COPY end so a buffered completion reaches the client; backend processing time before that completion does not count as stalled input. Expiry sends FATAL `57014` and closes the session, rolling back the unfinished COPY and releasing its tenant capacity. Must be ≤ 31536000 (one year). Applied at startup; SIGHUP preserves the running value. |
| `client_admission_wait_secs` | u64 | `0` | Bounded fair-admission queue (H-05): when `max_client_connections` is reached, a new connection waits up to this many seconds for a permit before being refused with 53300. `0` refuses immediately. Health/admin traffic is unaffected (health probes hold no client slot; admin is a separate listener). Applied at startup. |
| `client_tcp_keepalive_secs` | u64 | `60` | TCP keepalive on every accepted PG-wire client socket: after this many seconds without traffic from the client the kernel probes it, repeating the probe at the same interval (Linux, macOS, FreeBSD, NetBSD, Android, Windows; elsewhere the OS's interval), and once the OS's probe count (`net.ipv4.tcp_keepalive_probes`, 9 on Linux) goes unanswered the connection fails. A client that vanished without a FIN or RST (a NAT or load-balancer flow dropped, a client host frozen or powered off) then ends its session, about ten times this long after its last traffic, and what the session held returns: its `[multi_tenancy]` active-query permit (an idle transaction, advisory locks, a stalled COPY), its client slot, its backend connections. A live client's kernel answers the probes, so they never end an idle session, and they keep idle flows open through NAT and load balancers whose idle timeout is longer than this value. Unlike the keys above it has no compiled-in predecessor: before it the proxy enabled no keepalive, and such a session waited on its client until the proxy restarted; `0` restores that. Must be ≤ 32767 (the largest keepalive time and interval Linux accepts). Applied at startup; a SIGHUP change is ignored with a warning. |
| `gateway_pool_max_idle` | usize | `16` | Idle authenticated backend connections kept per identity by each non-PG-wire gateway (HTTP SQL, MCP, GraphQL) for reuse (H-06). `0` disables pooling (each gateway request dials, the pre-H-06 behaviour). Gateways have separate pools so a session policy (e.g. MCP read-only) cannot leak across interfaces. Applied at startup. |
| `tr_max_replay_statements` | usize | `1000` | In-session TR (`tr_mode = select\|transaction`): cap on statements recorded per explicit transaction for failover replay. Over the cap the transaction is marked non-replayable (`transaction` degrades to `session` for it; `tr_replay_cap_exceeded_total`). |
| `tr_max_replay_bytes` | usize | `4194304` | In-session TR: cap on bytes (statement text / raw extended-protocol frames) recorded per explicit transaction (4 MiB). Same degradation as above. |
| `backend_slot_wait_ms` | u64 | `5000` | How long a new backend connection waits for a slot on a node at its `[[nodes]] max_connections`, or for a `max_concurrent_reconnects_per_node` permit, before the request is refused with 53300 (H-05). Must be ≥ 1. Applied at startup. |
| `startup_node_wait_ms` | u64 | `5000` | How long a new client startup waits for an eligible healthy node when none is healthy at that moment (for example both nodes were marked unhealthy during a promotion, and the health checker has not yet re-marked the new leader). The startup re-checks with the jittered reconnect backoff (100 ms doubling to a 2 s cap) until a node is eligible or the bound expires; a node that becomes eligible in time serves the connection normally. When the bound expires the client is refused with SQLSTATE 08006 `Startup failed: No healthy nodes available`, as before. Only startups wait; in-session writes keep using `[pool]`/`write_timeout_secs`. `0` refuses at once (the pre-wait behaviour). The wait counts against `[limits] startup_timeout_secs` (the whole startup exchange), so keep that above this value. Must be ≤ 600000 (10 minutes). Counted by `heliosdb_proxy_startup_waits_total` and `heliosdb_proxy_startup_wait_timeouts_total`. Applied at startup. |
| `max_concurrent_reconnects_per_node` | usize | `16` | Most backend connections the proxy opens at once to one node on a session's behalf after its startup connection — a transaction-replay re-home, a reconnect after a lost backend, a standby connection for offloaded reads — from TCP connect through authentication (H-05). Must be ≤ `tokio::sync::Semaphore::MAX_PERMITS`. Meters the reconnect wave a failover sends to the new primary; client startup connections are bounded by `max_client_connections` and `[[nodes]] max_connections` instead. Over the limit a dial waits up to `backend_slot_wait_ms`, then the request is refused with 53300 (the node is not marked unhealthy); a transaction-replay re-home keeps retrying until its recovery deadline. A wave of N such connections takes about N × (connect + authentication time) / the limit: 1000 re-homes at 20 ms each take about 1.25 s at the default. `0` = unlimited. Applied at startup. |
| `max_concurrent_replays_per_node` | usize | `8` | Most transactions the proxy replays at once on one node after a failover (`tr_mode = select\|transaction`). Further ones wait; waiting tenants are served in turn, so that one tenant with many open transactions does not hold up the others. The wait is measured in `heliosdb_proxy_replay_queue_wait_seconds`. `0` = unlimited. Applied at startup. |
| `latency_buckets_ms` | list of numbers | `[1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000]` | Bucket upper bounds, in milliseconds, of every latency histogram on `/metrics` and `/metrics/prometheus` (for example failover reconnect and duration, replay queue wait, transaction replay, admission wait, cache single-flight wait, journal apply, operator replay). 1 to 32 values, strictly increasing, each at least `0.001`; an implicit `+Inf` bucket follows. Applied at startup. |
| `tr_buffer_small_reads_bytes` | usize | `0` | In-session TR (`tr_mode = select\|transaction`): hold the response of a read the proxy may re-execute until its `ReadyForQuery`, up to this many bytes, so a backend fault before then has shown the client nothing and the read is retried transparently instead of ending in `08007`. A response that outgrows the bound is published at that point and streams on as usual. Costs the client its time to first row (the whole held response arrives at once) and up to this many bytes per session. `0` = off (stream every response). Applied at startup. |
| `tr_max_session_set_statements` | usize | `256` | In-session TR (`tr_mode != none`): cap on DISTINCT session variables whose latest `SET` is replayed onto the replacement backend (a later `SET` of the same variable replaces the earlier one; `RESET name` removes it; `DISCARD ALL` clears all; `RESET ALL` clears all but `SET ROLE` / `SET SESSION AUTHORIZATION`, which it keeps as PostgreSQL does and which are tracked even past the cap). Over the cap tracking stops (`tr_session_set_cap_exceeded_total`) and a subsequent failover is refused with `08006` rather than re-homing the session with incomplete state. |
| `tr_max_tracked_savepoints` | usize | `1024` | In-session TR and read offload: cap on the savepoints of one transaction whose position among its deferred `SET`s is tracked, so `ROLLBACK TO SAVEPOINT` undoes the right ones (simple or extended protocol). Past the cap the records start over; a later `ROLLBACK TO` one that was dropped while `SET`s were deferred makes the session's settings unknown once the transaction commits (reads stay home, a failover is refused with `08006`). 1024 covers a JDBC `autosave` transaction of that many statements, at most about 72 KiB per session. Must be ≥ 1. Applied at startup. |
| `tr_max_cycle_statements` | usize | `16` | Session-settings tracking (TR and read offload): statements of one extended-protocol cycle (Parse/Bind/Execute up to a Sync) or multi-statement simple query that are read one by one, in order, to follow its `SET`s and transaction control; consecutive statements that touch neither count once. A longer one that carries a `SET` or a transaction end makes the session's settings unknown (reads stay home, a failover is refused with `08006`). 16 covers the longest shapes drivers send (JDBC `BEGIN` + `autosave` `SAVEPOINT` + statement; pool resets take at most 8). 1 to 256: reading a failed cycle replays it once per place the error could have come from, so its cost grows with the square of this limit. Applied at startup. |

With this deadline enabled, the proxy also watches the COPY backend while waiting
for client bytes. A backend error disarms the input deadline; the backend remains
pinned until its ReadyForQuery. Lost COPY backends close the client with `08006`,
rather than being counted as client-input timeouts. Journal completion/error
metadata survives Flush/COPY yields until the final response and is bounded by
`limits.max_pending_bytes`; row payloads are not retained.
An oversized prefix ends the session with an unverified outcome; it is never
truncated into a successful journal record.


---

## Recovery Journal (`[journal]`)

Retention and durability of the Transaction Replay recovery journal (TR-07) — the
committed-transaction log behind `POST /api/replay`. Journaling itself follows the
top-level `tr_enabled`; this section only bounds what is kept and where. Every key
defaults to the value it had as a compiled-in constant, and an absent `[journal]`
block keeps the journal in process memory only. `validate()` rejects `0` for every
cap (a `0` would disable a safety bound), an unknown `fsync` value, and
`fsync_interval_ms = 0` under `fsync = "interval"`.

```toml
[journal]
max_active_transactions = 50000
max_entries_per_transaction = 10000
max_bytes_per_transaction = 67108864
max_committed_transactions = 50000
max_committed_bytes = 268435456
max_statement_bytes = 1048576
dir = ""
segment_bytes = 67108864
retain_bytes = 1073741824
fsync = "interval"
fsync_interval_ms = 100
writer_queue = 4096
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `max_active_transactions` | usize | `50000` | Cap on **open** (uncommitted) transaction journals across all sessions; the oldest are evicted at the cap. Only bites when many sessions hold long transactions. |
| `max_entries_per_transaction` | usize | `10000` | Statements journaled per transaction. Beyond it the transaction is kept but marked *incomplete* (committed-history replay refuses it rather than apply it partially). |
| `max_bytes_per_transaction` | usize | `67108864` | Bytes (statement text + parameters) journaled per transaction (64 MiB). Same incomplete marking. |
| `max_committed_transactions` | usize | `50000` | **Committed** transactions retained in memory for replay, oldest evicted first. Also the number reloaded from `dir` at startup. |
| `max_committed_bytes` | usize | `268435456` | Bytes of committed transactions retained in memory (256 MiB). |
| `max_statement_bytes` | usize | `1048576` | A single statement longer than this (1 MiB) is journaled without its text and marks its transaction incomplete — bounds per-statement memory on the capture path. |
| `dir` | string | `""` | Directory of the durable segment store. Empty = memory only: **nothing survives a restart**. When set, every committed transaction is appended to `journal-<first-commit-seq>.log` segments there and the newest `max_committed_transactions` are reloaded at startup with commit numbering continuing after the highest recovered sequence. An unwritable directory fails startup. The segments hold statement text and bound parameter values of committed writes, unencrypted: protect the directory like the database's own data files. Records are CRC-checked and postcard-encoded (record format `HJ02`); a directory written by a pre-release 1.9.0 build (format `HJ01`) is refused at startup with an explicit error rather than truncated. |
| `segment_bytes` | u64 | `67108864` | Bytes after which the current segment is closed and a new one started (64 MiB). |
| `retain_bytes` | u64 | `1073741824` | Total on-disk bytes to keep; the oldest whole segments beyond it are deleted (1 GiB). |
| `fsync` | string | `"interval"` | When appended records reach stable storage: `"commit"` = `fdatasync` after every record, `"interval"` = group `fdatasync` every `fsync_interval_ms`, `"none"` = leave it to the OS page cache. The data path never waits on disk under any policy (see `writer_queue`). |
| `fsync_interval_ms` | u64 | `100` | Group-`fsync` period for `fsync = "interval"`. |
| `writer_queue` | usize | `4096` | Bounded queue between the data path and the segment writer thread. A full queue never stalls a client: the record is dropped and counted (`coverage.dropped_transactions` in the answer of `POST /api/replay`; see the limits below). |

What the journal records is described in [transaction-replay.md](transaction-replay.md#what-happens-on-the-live-write-path-the-journal-hook).

Limits of the journal on disk:

- **Records can be missing.** A record is lost when the writer's queue is full or when it
  cannot be written. Both are logged and counted in `coverage.dropped_transactions` in the
  answers of `POST /api/replay`, which starts at 0 again after a restart. The next start finds
  the missing commit numbers, logs a warning, and `committed_history` refuses a window that
  needs them. Records lost at the very end, for example in a crash, leave no trace: their
  numbers are used again. Raise `writer_queue` if you see drops.
- **One process per directory.** Two processes that share a directory, for example during a
  SIGUSR2 handoff, use the same commit numbers, and the new one can cut off a record that the
  old one is writing. The next start reports the repeated numbers, and `committed_history`
  refuses the history of that time. Give the new process a `dir` of its own (it then starts
  with an empty history), or stop the old one with SIGTERM before you start the new one.

---

## Query Analytics (`[analytics]`)

Fingerprinting, sortable per-query stats (`GET /api/analytics`), slow-query ring buffer and
optional log sink (`GET /api/analytics/slow`), N+1 and burst pattern detection
(`GET /api/analytics/patterns`), and verb/intent classification
(`GET /api/analytics/intents`). Only active with the `query-analytics` feature and
`enabled = true`. Recording enqueues onto a bounded non-blocking channel (`queue_capacity`)
so client latency never waits on analytics; thresholds, sampling, and pattern settings
reload live on `SIGHUP`.

```toml
[analytics]
enabled = true
slow_query_ms = 1000
max_fingerprints = 10000
queue_capacity = 8192
fingerprint_cache_size = 10000
fingerprint_cache_max_sql_bytes = 4096
expose_query_text = false

[analytics.slow_query]
enabled = true
max_query_length = 4096
max_recent_entries = 1000
# log_file = "/var/log/heliosproxy/slow.log"

[analytics.patterns]
n_plus_one_detection = true
n_plus_one_threshold = 5
n_plus_one_window_ms = 5000
burst_detection = true
burst_threshold = 50
burst_window_ms = 100
session_history_size = 100
session_timeout_secs = 300
max_sessions = 10000
max_alerts = 1000

[analytics.sampling]
enabled = false
rate = 1.0
always_sample_slow = true
always_sample_errors = true
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | bool | `false` | Record per-query statistics, slow-query entries, and pattern alerts. |
| `slow_query_ms` | u64 | `1000` | Default slow-query threshold in milliseconds (`[analytics.slow_query] threshold_ms` overrides it when set). |
| `max_fingerprints` | u32 | `10000` | Maximum distinct query fingerprints retained (`>= 1`). |
| `queue_capacity` | usize | `8192` | Bounded capacity of the async analytics ingestion channel (`>= 1`); events beyond it increment `analytics_dropped_total` without blocking relays. |
| `fingerprint_cache_size` | usize | `10000` | Memoized raw-SQL → fingerprint cache entries (`0` disables memoization). |
| `fingerprint_cache_max_sql_bytes` | usize | `4096` | Longest SQL string eligible for fingerprint memoization. |
| `expose_query_text` | bool | `false` | Redaction default: when `false`, slow-query entries store and expose only the literal-stripped normalized fingerprint (`raw_sql` is `null`); set `true` to retain raw SQL up to `max_query_length` (bound parameters are never logged). |
| `[analytics.slow_query]` | table | see example | `enabled` (`true`), optional `threshold_ms`, `max_query_length` (`4096`), `max_recent_entries` (`1000`), and optional `log_file` path. |
| `[analytics.patterns]` | table | see example | Per-session N+1 (`n_plus_one_detection`, `n_plus_one_threshold`, `n_plus_one_window_ms`) and burst (`burst_detection`, `burst_threshold`, `burst_window_ms`) detectors, bounded by `session_history_size`, `session_timeout_secs`, `max_sessions`, and `max_alerts`. |
| `[analytics.sampling]` | table | see example | Probabilistic sampling (`enabled`, `rate` in `0.0..=1.0`, `always_sample_slow`, `always_sample_errors`). |

---

## Tracing (`[observability]`)

Records one OpenTelemetry span for each request to the HTTP SQL gateway (`POST /sql`), the
GraphQL gateway and the MCP gateway, and exports the spans to a collector as OTLP over HTTP
with JSON. Since 3.5.0, off by default. It needs the `observability` cargo feature, which is
not part of `all-features`; the prebuilt binaries and images have it. The section is read at
startup only: **every key needs a restart**.

PostgreSQL-wire traffic is **not** traced by default; set `trace_pg_wire = true` (since `4.1.0`) to also emit `pg.query` / `pg.scatter` client and shard spans.

```toml
[observability]
enabled = true
otlp_endpoint = "http://otel-collector.internal:4318/v1/traces"
service_name = "heliosdb-proxy"
deployment_environment = "production"
sample_ratio = 0.1
max_queue_size = 4096
max_batch_size = 256
export_interval_ms = 2000
export_timeout_ms = 5000
propagate_traceparent = true
trace_pg_wire = false

# [observability.headers]
# x-api-key = "${OTLP_API_KEY}"
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | bool | `false` | Record and export spans. Needs `otlp_endpoint`: without it nothing is exported, and startup logs a warning. |
| `otlp_endpoint` | string | *(none)* | Full URL the spans are sent to, path included; most collectors take traces at `/v1/traces` on port 4318. `http://` or `https://`; anything else fails validation. OTLP over gRPC is not supported. |
| `service_name` | string | `"heliosdb-proxy"` | Resource attribute `service.name`. Must not be empty when `enabled = true`. |
| `deployment_environment` | string | *(none)* | Resource attribute `deployment.environment`. |
| `sample_ratio` | f64 | `1.0` | Share of the requests **without** an inbound trace context whose span is exported, `0.0..=1.0`. With an inbound context the caller's sampled flag decides. |
| `max_queue_size` | usize | `4096` | Spans that may wait for export. ≥ 1. When the queue is full, new spans are dropped and counted; requests never wait. |
| `max_batch_size` | usize | `256` | Most spans in one export request. 1 to `max_queue_size`. |
| `export_interval_ms` | u64 | `2000` | Longest time between two exports. ≥ 1. A full batch is sent at once. |
| `export_timeout_ms` | u64 | `5000` | Timeout of one export request. ≥ 1. It also bounds the last export when the proxy stops. |
| `[observability.headers]` | table | empty | HTTP headers sent with every export request, for example an API key. An invalid name or value fails validation. `GET /config` does not show them. |
| `propagate_traceparent` | bool | `true` | Read the caller's W3C trace context and answer with the span's own. `false`: ignore an inbound context and send none back. Spans are recorded either way. |
| `trace_pg_wire` | bool | `false` | Since `4.1.0`. Also emit opt-in PG-wire client and shard spans (`pg.query`, `pg.scatter`) when `enabled = true`. Off by default so gateway tracing adds no per-statement overhead to hot PG-wire paths. |

How it behaves:

- **Spans.** They are named `http_gateway.sql`, `graphql_gateway.query` and `mcp.request`, and
  carry the start, the duration, the HTTP status and the database user or MCP principal of
  the request. `--log-level` has no influence on them.
- **Trace context.** The proxy reads the `traceparent` HTTP header. For `/sql` it also reads a
  comment in the statement, `/*traceparent='00-...'*/` or `/*helios:traceparent=00-...*/`; the
  header wins. With a context, the span is a child of the caller's span. Without one, it
  starts a new trace. The response carries one `traceparent` header that names the span.
- **Errors.** The span gets the error status when the statement fails, when the answer is a
  GraphQL or JSON-RPC error (also with HTTP status 200), at an HTTP status of 500 or above, and
  when no response was sent. A request that is refused with a 4xx status before anything runs
  does not count as an error. SQL text, parameter values and credentials are not put into a
  span.
- **Export.** The proxy does not follow redirects and does not send a batch a second time: the
  spans of a failed export are lost. The first failure is logged as a warning, the next ones
  at debug level until an export works again. Dropped spans and failed exports are counted,
  see the `heliosdb_proxy_otlp_*` series in the
  [admin API reference](admin-api.md#get-metricsprometheus). When the proxy stops, it sends
  what is still queued, for `export_timeout_ms` at most.

The latency histograms on `/metrics` and `/metrics/prometheus` do not depend on this section
or on the cargo feature.

---

## Anomaly Detection (`[anomaly]`)

Tunables for the in-process anomaly detector (SQL-injection patterns, failed-auth
bursts, per-tenant rate spikes, novel-query shapes). The section is parsed on
every build for config round-tripping, but the detector is only active with the
`anomaly-detection` feature. The defaults reproduce the prior hardcoded behavior
exactly, so an absent `[anomaly]` block changes nothing.

The detector is built **once at startup**, so changing `[anomaly]` requires a
restart — a SIGHUP config reload does not rebuild it.

```toml
[anomaly]
enabled = true
rate_window_secs = 60
spike_z_threshold = 3.0
auth_window_secs = 60
auth_critical_count = 10
auth_warning_count = 5
event_buffer_size = 1024
emit_novel_queries = true
max_seen_fingerprints = 100000
max_auth_windows = 10000
```

The failed-auth detector is fed every client authentication outcome: a failure is the
proxy's own SCRAM check failing (`[auth]` with an `auth_file`), a plugin's Authenticate
hook denying the connection, or, in pass-through mode, the backend refusing the client's
credentials (SQLSTATE class 28, such as `28P01`); a refusal for another reason (an
unknown database, `max_connections`, an `[[hba]]` rule) is not counted. Failures are
counted per `(user, client address)` inside `auth_window_secs`; a successful
authentication of that pair clears its count. A burst reaching `auth_warning_count` or
`auth_critical_count` is recorded as an `AuthBurst` event (`GET /anomalies`) and logged.

`GET /anomalies` shows an excerpt of the statement an event is about. The log line does not,
because the values in a statement can be credentials or personal data; a novel query is logged
with its fingerprint, which has `?` in place of each value (and is left out too when it holds a
backslash, a dollar sign, a comment or a double quote).

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | bool | `true` | Run the detector. On by default in builds with the `anomaly-detection` feature. |
| `rate_window_secs` | u64 | `60` | Rolling window for the per-tenant rate EWMA, seconds. Must be `>= 1`. |
| `spike_z_threshold` | f64 | `3.0` | Minimum z-score before a rate spike fires. Must be finite and `> 0`. |
| `auth_window_secs` | u64 | `60` | Window for failed-auth (credential-stuffing) bursts, seconds. Must be `>= 1`. |
| `auth_critical_count` | u32 | `10` | Failures inside the auth window that escalate to Critical. Must be `>= 1`. |
| `auth_warning_count` | u32 | `5` | Failures inside the auth window that escalate to Warning. Must be `<= auth_critical_count`. |
| `event_buffer_size` | usize | `1024` | Maximum events kept in the in-memory ring buffer. Must be `>= 1`. |
| `emit_novel_queries` | bool | `true` | Emit first-seen query fingerprints as informational events; set `false` on high-churn workloads. |
| `max_seen_fingerprints` | usize | `100000` | Upper bound on the novel-query fingerprint set before it is cleared (bounds memory on high-cardinality SQL). Must be `>= 1`. |
| `max_auth_windows` | usize | `10000` | Most `(user, client address)` failure counts kept at once (bounds memory when failures come from many sources, such as an attacker rotating user names). At the cap, counts with no failure left inside the window are dropped first, then the one whose last failure is oldest. Must be `>= 1`. |

---

## Query Rewriting (`[query_rewrite]`)

Rules-engine SQL rewriting. Only active with the `query-rewriting` feature and
`enabled = true`.

```toml
[query_rewrite]
enabled = true

[[query_rewrite.rules]]
match_table = "orders"
append_where = "deleted_at IS NULL"

[[query_rewrite.rules]]
match_regex = "^SELECT \\* FROM events"
add_limit = 1000
```

`[query_rewrite]` keys:

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | bool | `false` | Apply the rewrite rules on the query path. |
| `rules` | array | `[]` | Ordered rewrite rules (`[[query_rewrite.rules]]`). |

Each `[[query_rewrite.rules]]` entry (first matching transformation is applied):

| Key | Type | Description |
|-----|------|-------------|
| `match_table` | string | Apply to queries referencing this table. |
| `match_regex` | string | Apply to queries matching this regex. |
| `replace_table_with` | string | Rewrite `match_table` → this table name. |
| `append_where` | string | Add `<expr>` to the statement's own WHERE clause: `WHERE a OR b` becomes `WHERE (a OR b) AND (<expr>)`. Without a WHERE clause it adds one. Of a `UNION` only the last `SELECT` gets the condition; a sub-select and a query in `WITH` do not. For an `INSERT` it restricts the rows that its `SELECT` reads and those that `ON CONFLICT DO UPDATE` changes. Do not rely on it for access control: use row-level security or `[multi_tenancy]`. |
| `add_limit` | u32 | Add `LIMIT n` to an unbounded query. |

The rules apply to simple queries and to the SQL of every extended-protocol `Parse`
(see [Statement hooks on the extended protocol](#statement-hooks-on-the-extended-protocol)).
A rule must leave the statement's `$n` parameters as they are: the `Parse` keeps the
parameter types its client declared.

---

## Multi-Tenancy (`[multi_tenancy]`)

Per-tenant isolation (row filters injected into statements, or a schema, database or
branch of the tenant's own), per-tenant client caps, request budgets and backend-connection
pools. Only active with the `multi-tenancy` feature and `enabled = true` (a build without
the feature logs a startup warning; under `strict_config` it is a startup error, and so is a
tenant with schema, database or branch isolation in any such build, which would otherwise
reach the shared database and schema).

The section is built at startup. A SIGHUP reload can **resize** the per-tenant caps and
byte budgets that tenants already run under, set in a tenant's entry or in the section:
`max_clients` / `max_clients_per_tenant` / `tenant_max_clients`, `max_active_queries` /
`max_active_queries_per_tenant` / `tenant_max_active_queries`, `max_replay_bytes` /
`max_replay_bytes_per_tenant` / `tenant_max_replay_bytes`, `max_journal_bytes` /
`max_journal_bytes_per_tenant` / `tenant_max_journal_bytes`, and a tenant's
`pool_max_connections` and `pool_max_idle`. Each change is logged with the tenant, the keys
and the old and new value, and `/config` shows the new section.

- A **raised** cap admits waiting sessions or requests at once, in the order they queued.
- A **lowered** cap never ends a session or a request. The tenant keeps what it holds and
  admits nobody new until enough holders have finished to bring it under the new cap; the
  metrics report the new limit next to the higher number still in use meanwhile. A lowered
  byte budget refuses growth until the tenant's use is back under it.

Any other change to the section is refused as a whole — no cap is resized, the reload logs
a warning naming the reason and keeps the running settings (the rest of the reload still
applies): another key (`enabled`, the list of tenants, a tenant's `isolation`, `schema`,
`database` or `branch`, `identify_by`, `schema_apply`, `lock_search_path`, the row filter
keys, `active_query_wait_ms`, `idle_permit_timeout_ms`, `unknown_tenant`), and a cap or budget
that a tenant would gain or lose (`0` on either side of the change), because sessions
decide at their start which caps they take part in. Apply those with a restart or the
SIGUSR2 handoff.

```toml
[multi_tenancy]
enabled = true
identify_by = "application_name"
tenant_column = "tenant_id"
tenant_tables = ["orders", "invoices"]
tenants = ["acme", "globex"]
max_clients_per_tenant = 50
max_active_queries_per_tenant = 20
active_query_wait_ms = 5000
idle_permit_timeout_ms = 60000
max_replay_bytes_per_tenant = 67108864

[multi_tenancy.tenant_max_clients]
acme = 200

[multi_tenancy.tenant_max_active_queries]
acme = 50
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | bool | `false` | Enable multi-tenancy: per-tenant row isolation (with `tenants` / `tenant_tables`) and the per-tenant client caps and request budgets below. Needs the `multi-tenancy` feature. |
| `identify_by` | string | `"application_name"` | Connection attribute naming the tenant: a startup parameter name (e.g. `application_name`, `user`) or the literal `database`. With `database`, a HeliosDB-Nano branch name `<db>@<branch>` resolves like Nano: the whole value if it is a configured tenant, otherwise its base before the first `@`, so `acme@feat` is tenant `acme` (its row filter and caps). Without a `database` parameter the user name is used, as PostgreSQL does. Row filtering and the per-tenant caps share this resolution. |
| `tenant_column` | string | `"tenant_id"` | The row-level tenant column injected into queries. |
| `tenant_tables` | array | `[]` | Tables that get the tenant filter injected; others pass through. |
| `refused_functions` | array | `["table_to_xml", "table_to_xmlschema", "table_to_xml_and_xmlschema", "query_to_xml", "query_to_xmlschema", "query_to_xml_and_xmlschema", "cursor_to_xml", "cursor_to_xmlschema", "schema_to_xml", "schema_to_xmlschema", "schema_to_xml_and_xmlschema", "database_to_xml", "database_to_xmlschema", "database_to_xml_and_xmlschema", "dblink", "dblink_exec", "dblink_open", "dblink_fetch", "dblink_send_query", "lo_import", "lo_export", "pg_read_file", "pg_read_binary_file"]` | Functions a statement may not call under row isolation: a word followed by `(`, case-insensitive, schema-qualified or not. A `DO` or `CALL` statement is always refused. Literals that merely contain a name are not refused. `[]` refuses none (not recommended). |
| `tenants` | array of strings | `[]` | Known tenant ids, each with row isolation and the section's caps unless a `tenant_settings` entry of the same id says otherwise. Repeated or empty ids are warned about. |
| `tenant_settings` | array of tables | `[]` | *(3.1)* Per-tenant settings, inline (`tenant_settings = [{ id = "acme", isolation = "schema" }]`) or as `[[multi_tenancy.tenant_settings]]` blocks. An entry's id is a known tenant whether or not `tenants` lists it. Keys: `id` (required), `isolation` (`row` (default), `schema`, `database`, `branch`; see "Isolation and per-tenant pools"), `schema` / `database` / `branch` (the tenant's schema, database or branch, each only with its own isolation; default: the id), the caps `max_clients`, `max_active_queries`, `max_replay_bytes`, `max_journal_bytes` (each resolved entry → `tenant_max_*` map → section value; setting one both in the entry and in the map is a startup error), `cache_tier` (`all` | `l1_only` | `shared_only` | `disabled`; resolved entry → `tenant_cache_tiers` → `default_cache_tier`), and the pool settings `pool_max_idle` and `pool_max_connections`. A misspelt key is reported with its path (`multi_tenancy.tenant_settings.0.isolaton`) and refused under `strict_config`. Ids must be unique and non-empty. |
| `schema_apply` | string | `"startup"` | How a schema-isolated tenant gets its `search_path`: `startup` adds `-c search_path="<schema>"` to the startup packet's `options` (and drops a `search_path` startup parameter of the client's), so `RESET`/`DISCARD ALL` return to it; `set_on_acquire` runs `SET search_path TO "<schema>"` on every backend connection the session opens or borrows (one more round trip per pooled checkout), for a backend that ignores `options`. |
| `lock_search_path` | bool | `true` | Refuse (42501) a statement of a schema-isolated session that changes its `search_path`: `SET [SESSION | LOCAL] search_path`, `SET SCHEMA`, a `set_config` call naming `search_path`, and under `schema_apply = "set_on_acquire"` also `RESET search_path`, `RESET ALL` and `DISCARD ALL`. `search_path` only picks the default schema; a schema-qualified name reaches any schema the role may use, so keep backend grants (or row security) as the boundary. |
| `max_clients_per_tenant` | usize | `0` | Most client sessions one known tenant may hold on this proxy at once (H-05). Counts PG-wire sessions only: the HTTP, MCP and GraphQL gateways run stateless requests, which take no client slot (their per-tenant bound is `max_active_queries_per_tenant`). The tenant is read from the startup packet (`identify_by`; `database` falls back to `user` as PostgreSQL does). A tenant at its cap waits up to `[limits] client_admission_wait_secs` for one of its own sessions to end, then is refused with SQLSTATE 53300 naming the tenant; other tenants are not affected. The tenant slot is taken before the process-wide `[limits] max_client_connections` slot, so connections queued at their tenant's cap never hold process-wide capacity. Sessions naming no known tenant count only against `max_client_connections`. To guarantee a small tenant its share, keep the sum of tenant caps at or below `max_client_connections`. `0` = no per-tenant cap. Must be ≤ `Semaphore::MAX_PERMITS`. |
| `tenant_max_clients` | table | `{}` | Per-tenant overrides of `max_clients_per_tenant` (`0` = no cap for that tenant). Every key must be a known tenant (`tenants` or `tenant_settings`) (startup error otherwise); each value ≤ `Semaphore::MAX_PERMITS`. |
| `max_active_queries_per_tenant` | usize | `0` | Most requests one known tenant may have in progress through this proxy at once. Applies to PG-wire sessions and, with `[http_gateway]`, `[mcp]` and `[graphql_gateway]` `tenant_header`, to their requests: a gateway request of a tenant at its cap takes the same permit, waits the same `active_query_wait_ms`, and is refused with HTTP 429 (MCP: a tool error; GraphQL: a 429 with a GraphQL error), holding the permit for the length of its request (an MCP call only while it runs SQL on the backend: a `[mcp]` tool-cache hit takes none). A request — a simple `Query`, or an extended cycle from its first `Parse`/`Bind`/`Describe`/`Execute`/`Close` to its `Sync` — that starts while its session is idle takes one of the tenant's permits and holds it until the session is idle again: an explicit transaction holds one permit from `BEGIN` to its end and its statements are never refused, a partly received extended cycle (or one a `Query` interrupts) keeps it, and under session pooling a session holding session-level advisory locks (which outlive `ReadyForQuery`; a statement takes them when its text names `pg_advisory_lock`, `pg_advisory_lock_shared`, `pg_try_advisory_lock` or `pg_try_advisory_lock_shared` as a whole word, in any case and anywhere in it, string literals and comments included, so a `DO` block's body counts, while other text containing `advisory_lock`, such as a table `job_advisory_locks` or a literal `'advisory_lock'`, does not) keeps it until a `pg_advisory_unlock_all()` (a call outside string literals and comments, in a statement without a backslash) or `DISCARD ALL` succeeds on the backend connection that took them, over either protocol, or until that connection ends (one that never reaches it, refused by the rate limiter, an open circuit or a plugin or answered from a cache, released nothing and keeps the permit held; a lock statement is seen at its `Parse` and at each `Bind` of a named statement that takes one, and counts once its request reaches a backend: one a failover answers with an error without re-running it took none; on the extended protocol an unlock counts only when a `Bind` of it is actually executed (`Execute`) without error (a prepare-only `Parse` of `pg_advisory_unlock_all()` does not release held locks, and a `Bind`+`Flush` waits for its `Execute`); the unnamed statement of an earlier cycle is not read, so executing it again releases nothing; a cycle that both takes and releases locks keeps the permit). Single-key `pg_advisory_unlock(key)` is intentionally not tracked because the session may hold other advisory locks. Locks end with their backend connection: when it is lost, or the session moves to a replacement after a failover, they no longer keep the permit. A connection lost while its session idles returns the permit at once, without waiting for the client's next message (unless a transaction, or a cycle the client is still in, keeps it: the client's next request replays a lost transaction where its `tr_mode` allows, and is told it was lost otherwise); a session moved during a request returns it at that request's end. So a session idle inside a transaction keeps its permit for as long as its client stays connected, also after the backend ended that transaction (`idle_in_transaction_session_timeout`, `pg_terminate_backend`): bound such sessions with `idle_permit_timeout_ms`. A client that vanishes without closing its connection is detected by `[limits] client_tcp_keepalive_secs` (on by default), and its session then ends and returns the permit. With keepalive off, such a session keeps its permit until the proxy restarts unless a timeout ends it: `idle_permit_timeout_ms` ends only an idle permit holder (inside a transaction, holding advisory locks), `[limits] client_idle_timeout_secs` also one in the middle of an extended cycle (after a `Flush`, owing its `Sync`), and `[limits] copy_idle_timeout_secs` optionally bounds a stalled `COPY FROM STDIN` (including partial input and the final extended Sync); outside COPY a partially received message still disarms the general idle timers; a warning says so at startup when keepalive is off and a tenant has an active-query cap. A lock statement a transaction replay runs again on the replacement keeps it there. At the cap a request waits in FIFO order up to `active_query_wait_ms`, then is refused with SQLSTATE 53300 `too many active queries for tenant "X" (limit N)`; the session stays usable. On the simple protocol the refusal is followed by `ReadyForQuery`; on the extended protocol the error is sent at once and everything up to `Sync` is discarded (Flush and Query included), as PostgreSQL does after an error; the backend never sees a refused request. A CancelRequest for a waiting session ends the wait with 57014 `canceling statement due to user request` (a key that several live sessions were relayed, from a backend that issues colliding BackendKeyData, ends no wait, since the cancel may come from a session running a statement: it is forwarded to the backend as before); a client that disconnects while waiting abandons its request. A message that continues a cycle a backend holds open (after a `Flush`, or the end of an extended-protocol `COPY`, up to the `Sync` or `Query` that settles it) goes to the connection holding that cycle and is never refused by the rate limiter (which paces it) or an open circuit nor answered from a cache (see `[rate_limit]`), so that backend's reply settles the cycle and the permit returns then. Only a plugin `Block` of such a `Query` leaves the cycle open on the backend: the session keeps its permit (and, under transaction/statement pooling, its backend connection) until a later request reaches the backend and settles it, and meanwhile counts as an idle permit holder (`idle_permit_timeout_ms`). When that connection is lost meanwhile, the cycle dies with it (the backend rolls it back) and the permit returns at once; the client's next request is answered as after any loss of an open cycle. A message other than COPY data that arrives while a `COPY ... FROM STDIN` is in copy-in ends that COPY (PostgreSQL fails it, 08P01, without running the message) and goes to the COPY's connection the same way; that backend's ReadyForQuery ends the session's COPY and leaves it idle (its permit returns), and a plugin `Block` of such a `Query` leaves the COPY open there and the session an idle permit holder. When the connection holding a cycle its client is still in (and may be waiting on: the rest of a `Flush`-dispatched cycle's results, which only the idle backend watch relays, or the answer to an extended `COPY`'s end) is lost while the session waits for that client, the session ends at once with FATAL 08006 `backend ... connection lost while an extended-protocol cycle was open on it (its outcome is unknown)`, and its permit returns: no backend will answer that client. A session that ends with a cycle still open on its backend (its client gone, a `Terminate`, an idle or idle-permit timeout) closes that connection, never resets or parks it, so the backend rolls the cycle back; it first sends that backend a CancelRequest, so on a backend that implements one (PostgreSQL; PgBouncer forwards it) a flushed `Execute` (or the end of an extended COPY) still running there stops before the permit returns. Likewise, a statement the relay abandons while its backend may still run it (silent past `[limits] backend_read_timeout_secs`, past `backend_response_timeout_secs`, or its client gone mid-response) gets a CancelRequest on its connection (bounded by `[limits] backend_cancel_timeout_ms`) before the connection closes and the permit returns, so on such a backend it does not run on outside the cap (only a capped session waits for that cancel). A backend that does not implement CancelRequest (HeliosDB-Nano ignores it) runs such a statement to completion, outside the cap, after its permit returned. With read offload, while a cycle its client is still in is open on a standby (a `route=standby` or `node=` hint sent it there), the session watches that standby's connection rather than its home's, so the rest of the cycle's results reach the waiting client and the loss of that connection ends the session as above. Under transaction/statement pooling a waiting or refused session first parks its idle backend connections, so it holds no backend connection while it waits; the cap does not bound backend connections otherwise. Query-cache and edge-cache hits, rate-limit refusals and the in-request primary wait of a failover all count as active. A single-statement simple-protocol `COMMIT PREPARED` / `ROLLBACK PREPARED` runs without a permit (it can only release locks that permit holders wait on). On the extended protocol the same exemption covers one fresh cycle that runs only that completion: an unnamed `Parse` of it (no declared parameter OIDs, with an optional `Describe` of that unnamed statement) or a `Bind` of a named statement prepared earlier whose text is one, bound to the unnamed portal with no parameter format codes or values (result format codes may be given), an optional `Describe` of the portal, one `Execute` without a row limit, and the `Sync`; ordinary TCP fragmentation of this logical cycle is supported. PostgreSQL accepts no parameters in these statements, so there is no parameterised form. The statement is read after the statement hooks (plugins, `[query_rewrite]`, the tenant row filter), as it will run: a completion they leave unchanged is exempt, one they rewrite into other work is not. The unnamed statement of an earlier cycle, an intervening Flush, additional work or repeated Executes use ordinary admission. Completion proof uses the existing pending-byte bounds and configured session idle policy; it adds no assembly deadline. Locks taken inside functions or by an SQL `EXECUTE` of a `PREPARE`d statement are not seen, so set `lock_timeout` as the backstop for lock-wait/permit-wait cycles. A forwarded `FunctionCall` message takes the permit like a simple query (and keeps it, as for a session-level lock, when `function_call = "any"` forwards a function outside the large-object set); one the proxy refuses takes none. `0` = no cap. Must be ≤ `Semaphore::MAX_PERMITS`. |
| `tenant_max_active_queries` | table | `{}` | Per-tenant overrides of `max_active_queries_per_tenant` (`0` = no cap for that tenant). Every key must be a known tenant (`tenants` or `tenant_settings`); each value ≤ `Semaphore::MAX_PERMITS`. |
| `active_query_wait_ms` | u64 | `5000` | How long a request waits for one of its tenant's active-query permits before it is refused with 53300. `0` = refuse at once. Must be ≤ 31536000000 (1 year). |
| `idle_permit_timeout_ms` | u64 | `0` | A session that sits idle (waiting for its client) while holding one of its tenant's active-query permits — inside a transaction, or holding session-level advisory locks — is terminated after this long: FATAL 25P03 `terminating connection due to idle-in-transaction timeout` inside a transaction, 57P05 otherwise. The permit returns. A session whose `Query` a plugin blocked while its backend held an extended cycle, or a COPY in copy-in, open (see `max_active_queries_per_tenant`) is idle too: it has been answered `ReadyForQuery`. A bare `Flush` with no extended cycle open, or sent after such a blocked `Query`, has nothing to flush for its client (PostgreSQL answers nothing to an idle one): the proxy consumes it (in every session, capped or not), so it never makes an idle session look busy, and nothing refuses it. Never applies to a session without a permit, nor to one in the middle of an extended cycle (after a `Flush`, before the `Sync` the client still owes, also when that `Flush` was answered with an error before reaching a backend, such as a rate-limit or open-circuit refusal or the error a failover answers it with when it does not re-run it; `[limits] client_idle_timeout_secs` bounds that); when `[limits] client_idle_timeout_secs` is also armed, the earlier deadline wins. A stalled `COPY FROM STDIN` is not idle (both idle timeouts are disarmed during COPY). `[limits] copy_idle_timeout_secs` can bound its input pauses and the final extended Sync; with that limit off, it holds its permit (and, under transaction or statement pooling, its backend connection) until its client sends the rest of the COPY or closes its socket. A client host that vanishes without a FIN or RST is detected by `[limits] client_tcp_keepalive_secs` (on by default, about ten times its value after the client's last traffic), which ends the session and returns the permit; with keepalive off it is never detected. With `[limits] copy_idle_timeout_secs` off, during copy-in the proxy reads only the client, so a backend that ends the COPY (or is terminated with `pg_terminate_backend`) goes unnoticed while the client stays connected; size the cap with headroom for it. When that limit is enabled, the proxy also watches the backend: its ReadyForQuery ends a simple COPY and disarms the input deadline, an extended COPY error leaves the client owing a bounded final Sync, and loss of the COPY connection ends the client session. `0` = never. Must be ≤ 31536000000 (1 year). |
| `max_replay_bytes_per_tenant` | usize | `0` | Most transaction-replay bytes (`[limits] tr_max_replay_bytes`'s measure: statement text and raw extended-protocol frames) all sessions of one known tenant may hold at once. Applies to sessions whose `tr_mode` is `select` or `transaction` (`tr_mode` follows a SIGHUP for new sessions; a warning is logged at startup when no recording mode is configured, and on a SIGHUP that changes it). A `select`-mode transaction with writes is never replayed, so it is not charged, and a `Flush` chunk that may write is not checked against the budget either (its write is recorded only at the cycle's `Sync`). The statement whose recording would take the tenant over marks its transaction non-replayable, the same degradation as `tr_max_replay_bytes` (P-03 refusal reason `cap_exceeded`; `heliosdb_proxy_tr_replay_cap_exceeded_total` keeps counting only the `[limits]` caps, and a transaction one of them degrades is not counted as a tenant refusal as well). Inside a transaction, chunks of an open Flush-terminated cycle are checked against the budget and charged when the `Sync` records the cycle; an autocommit chunk holds no budget bytes (a cycle that opens a transaction is charged, or refused, at its `Sync`). The bytes return at transaction end and at session end. `0` = no budget. |
| `tenant_max_replay_bytes` | table | `{}` | Per-tenant overrides of `max_replay_bytes_per_tenant` (`0` = no budget for that tenant). Every key must be a known tenant (`tenants` or `tenant_settings`). |
| `max_journal_bytes_per_tenant` | usize | `0` | Most recovery-journal bytes kept in memory for one tenant, open and committed transactions together. The size is an estimate with a fixed overhead per entry, not the memory of the process. When the budget is full, the tenant's own oldest committed transactions leave memory; with `[journal] dir` they stay on disk. A transaction that does not fit even then still runs on the backend, but is kept as *incomplete*, and committed-history replay stops at it. If not even that fits, the commit counts as missing and a warning is logged once. Committed-history replay covers all tenants together, so it refuses a window that needs history which any tenant's budget has pushed out. At startup, history read from `[journal] dir` counts too, newest first. `0` = unlimited. |
| `tenant_max_journal_bytes` | table | `{}` | Per-tenant overrides of `max_journal_bytes_per_tenant` (`0` = unlimited). Every key must be a known tenant (`tenants` or `tenant_settings`). |
| `unknown_tenant` | string | `"refuse"` | What a session whose tenant cannot be identified may do on `tenant_tables` under row isolation (`identify_by` names no configured tenant). `"refuse"`: a statement whose code references a tenant table (a simple `Query`, or the `Parse` of an extended-protocol statement) is refused with SQLSTATE 42501 and never forwarded; the session stays usable and other statements are unaffected. A table name inside a string literal, a comment or a dollar-quoted body does not count; a double-quoted identifier, a schema-qualified name (`public.orders`) or a CTE reference does. An unterminated literal or comment is treated as code. Identifiers are read as PostgreSQL truncates them (the first 63 bytes), as the row filter reads them. The check is conservative: a column with the same name as a tenant table is refused too. The check reads SQL text only: a legacy `FunctionCall` carries none, and a tenant table reached through a view, a function or a table name not listed in `tenant_tables` is not seen; use PostgreSQL row-level security for a hard isolation boundary. `"passthrough"`: the statement is forwarded unfiltered, as before this key existed. Any other value is a startup error. **Upgrade note:** the default changes behaviour for deployments with `enabled = true` and non-empty `tenant_tables` that have sessions with no identified tenant; set `unknown_tenant = "passthrough"` to keep the old behaviour. |
| `default_cache_tier` | string | `"all"` | Default result-cache tier policy for sessions: `"all"` (L1/L2/L3 + edge), `"l1_only"` (skip shared/edge tiers), `"shared_only"` (skip connection-local L1), or `"disabled"` (bypass result caches). Can be overridden per tenant via `tenant_cache_tiers`, `tenant_settings.cache_tier`, or at runtime via `POST /api/tenants/<id>/cache_tier`. |
| `tenant_cache_tiers` | table | `{}` | Per-tenant overrides of `default_cache_tier`. Every key must be a known tenant (`tenants` or `tenant_settings`). |
| `quota_state_path` | string | *unset* | Optional JSON state file path where runtime per-tenant quota, rate-limit, and cache-tier updates (`POST /api/tenants/<id>/*`, `POST /api/admin/tune` with `tenant_caps`) are persisted atomically (temp file + `fsync` + `rename`, Unix mode `0600`) and reloaded automatically at startup. |
| `latency_histogram` | bool | `false` | Opt-in per-tenant statement latency histograms (bucket bounds from `[limits] latency_buckets_ms`), exposed under `GET /api/stats` (`tenants.items[].latency`), `GET /metrics` (`tenant_latency`), and `GET /metrics/prometheus` (`heliosdb_proxy_tenant_statement_duration_seconds{tenant="..."}`). Zero hot-path cost when `false`. |
| `latency_max_tenants` | usize | `128` | Bounded cardinality ceiling for per-tenant statement latency histograms (`1..=4096`). Additional tenants beyond the ceiling aggregate into `tenant="_overflow"`. |

### Isolation and per-tenant pools

A session is pinned to its tenant at admission, from its startup packet (`identify_by`; a
value matches a tenant id exactly, else in lower case for a startup parameter). Its
isolation, caps and pool hold for the session's life, whatever its startup parameters are
rewritten to and whatever it later sets (`SET application_name` does not move a session to
another tenant).

| `isolation` | What the session gets |
|-------------|-----------------------|
| `row` | The shared tables, with the row filter on `tenant_tables` (below). |
| `schema` | Its `search_path` is the tenant's schema (`schema`, default the id), applied as `schema_apply` says and locked by `lock_search_path`. With `schema_apply = "startup"` its connections are pooled apart from other tenants' (`options` is part of the pool identity); with `set_on_acquire` the schema is set on each connection it gets and the pool's reset clears it before the connection is parked. |
| `database` | Its connections go to the tenant's database (`database`, default the id), whatever database the client named. |
| `branch` | Its connections go to the tenant's branch of the database the client named: `<database>@<branch>` with `[branch] route_mode = "nano"`, the branch's own database with `"database"`. |

The rewrite happens once, when the session's first backend connection is opened; every
later connection (a pooled one, a redial, a failover re-home) uses the rewritten
parameters. `[[hba]]` rules are checked for the database the client named and again for
the tenant's database when it differs (28000). With `identify_by = "database"` a session
stays its tenant's after its database was rewritten. A branch move (`branch=` hint or a
route plugin's branch answer) is refused with 0A000 while the session's tenant is isolated
by schema, database or branch.

Schema, database and branch isolation are refused at startup unless `identify_by` is `user`
(authenticated) or `database` (authorized by the backend): an identity the client chooses
freely (`application_name`) would let it pick another tenant's schema or database. They
are also refused together with `[mirror] enabled` (the mirror and its migration cutover run
every session's statements on one database and `search_path`), and with an HTTP, GraphQL or
MCP gateway that has a `tenant_header` (a gateway runs every request on its own backend
database and `search_path`, so it can serve tenants by their row filter only).

A tenant with `pool_max_idle` or `pool_max_connections` has its connections pooled apart
(its pool keys end in `\0t=<tenant>`). `pool_max_idle` caps its idle connections per
identity (instead of `[pool_mode] max_pool_size`; transaction/statement pooling).
`pool_max_connections` caps its backend connections, in use and parked, in every pooling
mode: a session's first connection takes a slot at admission (FATAL 53300 when none comes
free), any later one when it is opened; a full tenant first gives up one of its idle pooled
connections, then waits up to `[limits] backend_slot_wait_ms`, then the request is refused
with 53300; in the pooled modes a connection of the tenant released while one of its
sessions waits is closed instead of parked, so the waiter gets the slot at once
(`handed_over_total`). `/metrics` (`tenant_pools`), `/metrics/prometheus`
(`heliosdb_proxy_tenant_pool_*`) and `/api/stats` (`tenants.items[].pool`) report each such
tenant's limit, connections in use, waits, refusals, dials and checkouts.

### Row filter (`tenant_tables`)

Under row isolation (`tenant_column`), a simple-query statement that names a
`tenant_tables` entry, quoted or schema-qualified, is rewritten to add
`<table>.<tenant_column> = '<tenant>'` (an unqualified `<tenant_column> = '<tenant>'`
on the target of an UPDATE or DELETE). Keywords are found by a quote- and
comment-aware lexer: a `WHERE`, `ORDER`, `--` or `;` inside a string, a quoted
identifier or a comment decides nothing.

Shapes the rewrite handles:

- `SELECT` with tenant tables in its FROM or JOIN list (also `SELECT ... FOR UPDATE`).
  Each branch of `UNION`, `INTERSECT` or `EXCEPT` is filtered on its own tables.
- `UPDATE <table> SET ...` and `DELETE FROM <table> ...` (with `ONLY`, `USING`,
  `RETURNING`), where `<table>` is the tenant table.
- `INSERT INTO <table> (<columns>) VALUES (<row>) [, (<row>) ...] [ON CONFLICT [(<cols>)]
  DO NOTHING] [RETURNING ...]`, where `<columns>` is a column list that does not name the
  tenant column. The tenant column is added to the list and `'<tenant>'` to every row.

Placement: an existing `WHERE` becomes `WHERE <filter> AND <condition>`, with the
condition in parentheses when it has a top-level `OR`. Without a `WHERE`, the filter
goes right before the first top-level `ORDER BY`, `GROUP BY`, `HAVING`, `WINDOW`,
`LIMIT`, `OFFSET`, `FETCH`, `FOR`, `UNION`, `INTERSECT`, `EXCEPT` or `RETURNING`, or
after the last token before a trailing comment or `;`. It is never placed after a `--`
comment.

Refused with SQLSTATE `42501` (the message starts `statement refused under row-level
tenant isolation`), never forwarded to a backend, when the statement names a tenant
table in a shape the rewrite cannot filter with confidence:

- `WITH` (a CTE that reads a tenant table), a parenthesised query `(SELECT ...)`,
  `TABLE <t>`, `VALUES`, or any other statement that is not `SELECT`, `UPDATE`,
  `DELETE` or `INSERT`;
- more than one statement in one simple-query string;
- a tenant table read inside a subquery, a parenthesised expression or a CTE;
- a `SELECT` naming a tenant table outside its FROM and JOIN items;
- an `UPDATE`, `DELETE` or `INSERT` that also reads another tenant table (`FROM`,
  `USING`, a subquery, `INSERT ... SELECT`);
- an `INSERT` into a tenant table in any other shape: no column list, a column list that
  names the tenant column, `VALUES` absent (`INSERT ... SELECT`, `DEFAULT VALUES`), or an
  `ON CONFLICT` clause other than `DO NOTHING` (a conflicting row may belong to another
  tenant, so `DO UPDATE` is refused whatever its `SET` list);
- an `UPDATE` whose `SET` list names the tenant column (it would move the row to another
  tenant), quoted, qualified or not;
- a Unicode-escaped identifier (`U&"…"`) or a `UESCAPE` clause, anywhere, since it can spell
  a tenant table the lexer cannot read;
- text the lexer cannot read unambiguously (a backend-ambiguous comment or literal,
  or a non-ASCII keyword) that may name a tenant table.

Aliases are refused: a tenant table in FROM or JOIN followed by an alias (`FROM orders o`,
`FROM orders AS o`, or Nano's `FROM orders AS OF ...`) gets SQLSTATE 42501, since the filter
cannot qualify it. A derived table (`(SELECT ...) orders`, `(VALUES ...) orders(...)`) that
reuses a tenant table's name is not a tenant table, and a tenant table left unqualified by
it is refused.

Under row isolation the following are refused in any statement, tenant table or not: `DO`
and `CALL` (dynamic SQL can read a table the filter never sees), and any call to a function
in `refused_functions`. A tenant table's identifiers are matched as PostgreSQL stores them:
a longer spelling that PostgreSQL cuts to 63 bytes is the same table, so register names of
at most 63 bytes. A partition, an inheritance child or a table reachable under another name
is a separate table and must be listed under each name (no patterns). Writes use the table's
own tenant column (`tenant_tables` registration) and fall back to `tenant_column`.

An identified tenant with no `tenants` entry is filtered by the default config's row column
when that config is row isolation; otherwise its statements are refused with 42501.

This filter is not a hard boundary. A user-defined function, a view or a dynamic SQL path not
listed above can read a tenant table without the filter. For a hard boundary, use PostgreSQL
row-level security or a restricted database role for each tenant; keep this filter as
defence in depth.

A statement that names no tenant table passes unchanged, as does one a `tenant_tables`
entry excludes.

The tenant id is written into generated literals with each `'` doubled. A tenant id
containing a NUL byte or a backslash is refused for every statement. The alias limitation stands: for
`FROM orders o` the filter is qualified with the table name (`orders.tenant_id`), which
PostgreSQL rejects once the item is aliased, so the statement fails at the backend rather
than running unfiltered.

The extended protocol is covered like the simple one: the filter is applied to the SQL
of every `Parse`, so a prepared statement is registered, executed and (after a backend
switch) re-prepared in its filtered form, and a `Parse` the filter refuses is answered
42501 and never registered (see [Statement hooks on the extended
protocol](#statement-hooks-on-the-extended-protocol)). The HTTP, MCP and GraphQL gateways
apply the same rewrite and refuse a shape it cannot cover with HTTP 403 (MCP and GraphQL
report it as an error).

This is a proxy-side filter, not a security boundary: anything that reaches the backend
by another route is unfiltered. For a hard boundary, enforce tenant isolation in the
database with PostgreSQL row-level security (`ALTER TABLE ... ENABLE ROW LEVEL SECURITY`
with a policy on the tenant column, and a session setting the tenant), and keep this
filter as defence in depth.

`/metrics` reports `tenant_slots` (`tenant`, `limit`, `in_use`, `waiting`, `waits`,
`refusals`) for capped tenants; Prometheus has `heliosdb_proxy_tenant_clients`,
`heliosdb_proxy_tenant_client_limit`, `heliosdb_proxy_tenant_admission_queue_depth`,
`heliosdb_proxy_tenant_admission_waits_total` and
`heliosdb_proxy_tenant_admission_refusals_total`, labelled by `tenant`, and
`heliosdb_proxy_admission_queue_depth` (all connections waiting for admission now).
The caps bound client sessions; with session pooling that also bounds a tenant's backend
connections, while transaction pooling shares backend connections across tenants.

For tenants with a request budget, `/metrics` reports `tenant_budgets` (`tenant`,
`query_limit`, `queries_active`, `queries_idle`, `queries_waiting`, `queries_admitted`,
`query_waits`, `query_refusals`, `query_wait_cancels`, `idle_permit_timeouts`,
`replay_byte_limit`, `replay_bytes`, `replay_refusals`, `journal_byte_limit`,
`journal_bytes`, `journal_refusals`). Prometheus has, labelled by
`tenant`, for tenants with an active-query cap: `heliosdb_proxy_tenant_active_queries`,
`heliosdb_proxy_tenant_active_query_limit`, `heliosdb_proxy_tenant_active_queries_idle`
(permit holders idle in a transaction, holding locks, or behind a plugin-blocked `Query` that left
an extended cycle open), `heliosdb_proxy_tenant_query_queue_depth`,
`heliosdb_proxy_tenant_queries_admitted_total`, `heliosdb_proxy_tenant_query_waits_total`,
`heliosdb_proxy_tenant_query_refusals_total`, `heliosdb_proxy_tenant_query_wait_cancels_total`
and `heliosdb_proxy_tenant_idle_permit_timeouts_total`; for tenants with a replay-byte
budget: `heliosdb_proxy_tenant_replay_bytes`, `heliosdb_proxy_tenant_replay_byte_limit`
and `heliosdb_proxy_tenant_replay_budget_refusals_total`; for tenants with a recovery
journal-byte budget: `heliosdb_proxy_tenant_journal_bytes`,
`heliosdb_proxy_tenant_journal_byte_limit`, and
`heliosdb_proxy_tenant_journal_budget_refusals_total`. The histogram
`heliosdb_proxy_tenant_query_wait_seconds` records the wait of every request that waited
for a permit, however the wait ended (admitted, refused with 53300 at its end, cancelled, or
abandoned by its client). It is one series for all tenants, with no `tenant` label: its
count matches the sum of `heliosdb_proxy_tenant_query_waits_total` over all tenants, and its
buckets mix every tenant's waits, so it cannot show one tenant's wait latency (the
per-tenant counters show which tenants wait).

---

## Schema & Vector Routing (`[schema_routing]`)

Route analytical (OLAP), vector similarity (`<->`, `<#>`, `<=>`, `<+>`), and table-specific
reads using background catalog discovery, node capability tags (`[[nodes]] tags`), explicit
table workload classifications, and ordered rules. Only active with the `schema-routing`
feature and `enabled = true`. Inspect live metadata and rules via `GET /api/schema_routing`,
`GET /api/schema_routing/tables`, `POST /api/schema_routing/analyze`, and
`POST /api/schema_routing/refresh`.

```toml
[schema_routing]
enabled = true
analytics_node = "analytics-1"
discover = true
discovery_schemas = ["public"]
discovery_max_tables = 10000
discovery_timeout_ms = 10000
refresh_interval_secs = 300
ddl_refresh_delay_ms = 1000
olap_min_rows = 1000000
route_vector = true

[[schema_routing.tables]]
name = "events"
workload = "olap"
preferred_node = "analytics-1"

[[schema_routing.rules]]
pattern = "^SELECT .* FROM reporting\\."
target = "analytics"
priority = 100
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | bool | `false` | Enable schema, OLAP, and vector read routing. |
| `analytics_node` | string | `""` | Optional `name` (or `host:port`) of a configured `[[nodes]]` entry for analytical reads (in addition to nodes carrying `tags = ["analytics"]`). Naming an unknown node is a startup error. |
| `discover` | bool | `true` | Poll PostgreSQL catalog metadata (`pg_class` row estimates, pgvector `vector`/`halfvec`/`sparsevec` columns, HNSW/IVFFlat indexes) in the background; degrades cleanly without failing queries on backends without PostgreSQL catalogs. |
| `discovery_user` / `discovery_password` / `discovery_database` | string | `([health] credentials)` | Optional credentials for catalog discovery probes; defaults to `[health]` credentials when unset. |
| `discovery_schemas` | list of strings | `["public"]` | Schemas inspected by background catalog discovery. |
| `discovery_max_tables` | usize | `10000` | Maximum tables loaded per refresh (`>= 1`). |
| `discovery_timeout_ms` | u64 | `10000` | Per-refresh query timeout in milliseconds (`>= 1`). |
| `refresh_interval_secs` | u64 | `300` | Periodic catalog refresh cadence in seconds (`>= 1`). |
| `ddl_refresh_delay_ms` | u64 | `1000` | Debounce delay before refreshing catalog metadata after DDL passes through the proxy. |
| `olap_min_rows` | u64 | `1000000` | Estimated row threshold above which a discovered table is classified as `olap`. |
| `route_vector` | bool | `true` | Route read queries using pgvector distance operators (`<->`, `<#>`, `<=>`, `<+>`) or `vector` tables to healthy nodes carrying `tags = ["vector"]`. |
| `[[schema_routing.tables]]` | table array | `[]` | Static table overrides (`name`, `workload` = `oltp \| olap \| htap \| vector \| mixed`, optional `preferred_node`) that take precedence over catalog discovery. |
| `[[schema_routing.rules]]` | table array | `[]` | Priority-ordered routing rules (`pattern` regex, `table`, `workload`, `target` = node name / `host:port` / `"analytics"` / `"vector"` / `"primary"` / `"read"` / `"tag:<label>"`, `priority`). |

On the extended protocol a whole cycle is routed to a specialized node only when every
statement of it (each `Parse`, and each prepared statement it executes) agrees on that
read target and no `Flush` split it; a write in the same cycle keeps it on the primary. A
routing hint or a route plugin's node wins over schema routing. Every forced target must
be a configured node (by `name` or address): an unknown target is refused with `42704`.

---

## Authentication (`[auth]`) and HBA Rules (`[[hba]]`)

Client-side authentication mode, zero-trust identity providers (`auth-proxy` / `ldap-auth`),
role mapping, tenant claim binding, and pg_hba-style admission.

```toml
[auth]
mode = "scram"
auth_file = "/etc/heliosproxy/userlist.txt"
require_tls = true
allow_loopback_plaintext = false
role_selection = "mapped"
# default_role = "app_readonly"
# tenant_claim = "tenant_id"
tenant_binding = "off"

[[auth.role_map]]
role = "app_admin"
group = "dba"

# Configure at most one provider sub-table matching `mode` (`jwt`, `oauth`, `api_keys`, `ldap`, `cert`):
# [auth.jwt]
# issuers = ["https://idp.example.com"]
# audience = "helios-db"
# algorithms = ["RS256", "ES256"]
# jwks_url = "https://idp.example.com/.well-known/jwks.json"

[[hba]]
action = "allow"
user = "all"
database = "all"
address = "10.0.0.0/8"

[[hba]]
action = "reject"
user = "all"
database = "all"
address = "all"        # trailing rule = default-deny
```

`[auth]`:

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `mode` | string | `"passthrough"` | `"passthrough"` relays client auth straight to the backend (in transaction and statement pooling this has a limit, see [Pool Mode](#pool-mode-pool_mode)); `"scram"` terminates SCRAM-SHA-256 against `auth_file` (core); `"jwt"` verifies JWS tokens via `[auth.jwt]` (`auth-proxy`); `"oauth"` runs RFC 7662 token introspection via `[auth.oauth]` (`auth-proxy`); `"api_key"` verifies SHA-256 keys from `[auth.api_keys] file` (`auth-proxy`); `"ldap"` runs LDAP search-then-bind via `[auth.ldap]` (`ldap-auth`); `"cert"` authenticates the mTLS client X.509 certificate via `[auth.cert]` (`auth-proxy` + `[tls] require_client_cert = true`). |
| `auth_file` | string | *(none)* | Path to a pgbouncer-style user list (`user:secret`, secret = plaintext or `SCRAM-SHA-256$...`). Required for `"scram"`, and used in identity modes (`jwt`/`oauth`/`api_key`/`ldap`/`cert`) to supply backend credentials when opening pooled or failover connections as the mapped PostgreSQL role. |
| `require_tls` | bool | `true` | Require client TLS (`[tls] enabled = true`, or HTTPS on gateways) before accepting bearer/password credentials in identity modes (`jwt`, `oauth`, `api_key`, `ldap`). |
| `allow_loopback_plaintext` | bool | `false` | Permit loopback (`127.0.0.1` / `::1`) connections without TLS when `require_tls = true` (local development / sidecars). |
| `max_credential_bytes` | usize | `16384` | Maximum byte length of a client token/password payload (`256..=65536`). |
| `provider_timeout_ms` | u64 | `5000` | Timeout per outbound JWKS, OAuth introspection, or LDAP call (`100..=60000`). |
| `provider_max_response_bytes` | usize | `1048576` | Maximum HTTP body bytes accepted from JWKS or OAuth endpoints (`1024..=16777216`). |
| `cache_ttl_secs` | u64 | `60` | Positive-verification cache TTL (`0` disables caching). Keyed by SHA-256 of the presented credential and bounded by token `exp`; negative outcomes are never cached. |
| `cache_max_entries` | usize | `10000` | Maximum entries in the verified-credential cache. |
| `role_selection` | string | `"mapped"` | `"mapped"` selects the backend PostgreSQL role from the first matching `[[auth.role_map]]` rule (else `default_role`); `"requested"` allows the startup user requested by the client when authorized by identity roles. |
| `default_role` | string | *(none)* | Fallback PostgreSQL role when no `[[auth.role_map]]` rule matches. |
| `tenant_claim` | string | *(none)* | Claim or attribute name carrying the caller's tenant ID (e.g. `"tenant_id"`). |
| `tenant_binding` | string | `"off"` | `"off"`, `"verify"` (reject `28000` / HTTP `403` if client-supplied tenant disagrees with the verified claim), or `"from_claim"` (pin the session/request tenant directly from the verified claim). |
| `[[auth.role_map]]` | table array | `[]` | Ordered mapping rules (`role` target, matching any combination of `group`, `claim` + `value`, `scope`, `email_domain`, `tenant`, `user`). |
| `[auth.jwt]` | table | *(none)* | Required when `mode = "jwt"`: `issuers`, `audience`, `algorithms` (`RS256`, `ES256`, `HS256`; `"none"` is always rejected), `jwks_url` / `jwks_file` / `hs256_secret_file`, `jwks_refresh_secs`, `jwks_min_refresh_secs`, `clock_skew_secs`, `max_age_secs`, `user_claim`, `roles_claim`, `groups_claim`, optional `ca_path`. |
| `[auth.oauth]` | table | *(none)* | Required when `mode = "oauth"`: `introspection_url`, `client_id`, `client_secret_file`, optional `issuer`, `audience`, `required_scopes`, `ca_path`. |
| `[auth.api_keys]` | table | *(none)* | Required when `mode = "api_key"`: `file` (`<key_id>:<sha256_hex>:<user>[:<tenant>]`), reloaded live on `SIGHUP`. |
| `[auth.ldap]` | table | *(none)* | Required when `mode = "ldap"` (`ldap-auth` feature): `server_url`, `bind_dn`, `bind_password_file`, `user_search_base`, `user_filter` (LDAP-escaped `{0}`), `group_attribute`, `starttls`, optional `ca_path`. |
| `[auth.cert]` | table | *(none)* | Optional with `mode = "cert"`: `identity` = `"cn"` (default), `"san_email"`, or `"san_dns"`. |

`[[hba]]` rules are evaluated in order; the first rule whose `user`, `database`, and
`address` all match decides the outcome. If **no** rule matches, the connection is
admitted (add a trailing `reject … all/all/all` for default-deny):

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `action` | string | — | `allow` or `reject`. |
| `user` | string | `"all"` | Matching PostgreSQL user, or `all`. |
| `database` | string | `"all"` | Matching database, or `all`. |
| `address` | string | `"all"` | `all`, a bare IP, or a CIDR (e.g. `10.0.0.0/8`, `::1/128`). |

**Database branches (`<db>@<branch>`).** HeliosDB-Nano selects a branch per connection
by startup `database=<db>@<branch>`. A `database` value with no `@` matches a startup
database if it equals the full value or its base (the part before the first `@`): the
rule `prod` with `reject` refuses `prod`, `prod@feature` and every other `prod@<branch>`,
and the rule `prod` with `allow` admits them. A rule whose `database` contains `@` (for
example `prod@feature`) matches only that exact startup value. `all` matches every
database. Rules are matched in order, as above. On PostgreSQL a database whose name
contains `@` is matched by its base name too, so a rule for `a` also covers a database
named `a@x`; use an exact `a@x` rule to address that database alone.

---

## WASM Plugins (`[plugins]`)

Plugin subsystem (a single `[plugins]` table, **not** an array of `[[plugins]]`). Only
consumed with the `wasm-plugins` feature; strictly opt-in.

```toml
[plugins]
enabled = true
plugin_dir = "/etc/heliosproxy/plugins"
hot_reload = false
hot_reload_interval_ms = 1000
hot_reload_debounce_ms = 500
max_artefact_bytes = 67108864
require_signed_manifest = false
memory_limit_mb = 64
timeout_ms = 100
max_plugins = 20
fuel_metering = true
fuel_limit = 1000000
kv_max_value_bytes = 65536
kv_max_keys_per_plugin = 1024
kv_max_plugins = 256
kv_max_total_bytes = 67108864
# trust_root = "/etc/heliosproxy/plugin-keys"
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | bool | `false` | Enable the plugin subsystem. |
| `plugin_dir` | string | `"/etc/heliosproxy/plugins"` | Directory of plugins: every `.wasm` module (with its `.sig`, `.yaml` / `.json` sidecars) and `.tar.gz` artefact in it, loaded at startup and on every rescan (below). A missing directory holds no plugins. |
| `hot_reload` | bool | `false` | Rescan `plugin_dir` (and `trust_root`) every `hot_reload_interval_ms` and apply what changed. Without it, a SIGHUP or `POST /plugins/reload` rescans. |
| `hot_reload_interval_ms` | u64 | `1000` | How often hot reload rescans (>= 100). |
| `hot_reload_debounce_ms` | u64 | `500` | How long a file change must be stable before a hot-reload rescan applies it, so a file still being written is never loaded (a SIGHUP or `POST /plugins/reload` does not wait). |
| `max_artefact_bytes` | u64 | `67108864` (64 MiB) | Largest plugin file, and largest decompressed content of a `.tar.gz` artefact (>= 1). |
| `require_signed_manifest` | bool | `false` | With `trust_root`, load only `.tar.gz` artefacts carrying a `manifest.sig` that verifies (bare modules are refused): the signature then binds the plugin's name, version and hooks, not only its code. Requires `trust_root`. |
| `memory_limit_mb` | usize | `64` | Linear-memory limit of each hook call (a manifest's lower `max_memory` wins): growing past it fails inside the plugin, and a module whose initial memory is above it cannot be called. |
| `timeout_ms` | u64 | `100` | Execution timeout per hook call. |
| `max_plugins` | usize | `20` | Maximum plugins loaded at once (>= 1); a plugin over the limit is refused until one is unloaded. |
| `fuel_metering` | bool | `true` | Enable per-call CPU-cycle (fuel) metering. |
| `fuel_limit` | u64 | `1000000` | Fuel units allowed per hook call when metering is on. |
| `kv_max_value_bytes` | usize | `65536` | Max bytes for a single plugin-KV key OR value (via `kv_set` or `PUT /admin/kv/<plugin>/<key>`); `0` = unlimited. A write past this cap is rejected (`kv_set` returns `-1`; the admin endpoint returns `413`). |
| `kv_max_keys_per_plugin` | usize | `1024` | Max distinct keys per plugin KV namespace; `0` = unlimited. Overwriting an existing key never trips the cap. |
| `kv_max_plugins` | usize | `256` | Max distinct plugin KV namespaces that may exist at once; `0` = unlimited. Bounds how many `<plugin>` namespaces `PUT /admin/kv/<plugin>/<key>` can create, so a token-holder cannot exhaust memory by writing to unboundedly-many namespace names. Writing to an already-present namespace never trips the cap; deleting a namespace's last key frees its slot. |
| `kv_max_total_bytes` | usize | `67108864` (64 MiB) | Max TOTAL retained bytes across ALL plugin KV namespaces (each entry's key + value bytes plus each live namespace's name bytes); `0` = unlimited. The single backstop that bounds the whole KV footprint regardless of the per-axis product `kv_max_plugins × kv_max_keys_per_plugin × kv_max_value_bytes` (which can otherwise reach tens of GiB), so a token-holding `PUT /admin/kv/<plugin>/<key>` caller cannot drive the proxy to an OOM. A write past this cap is rejected (`kv_set` returns `-1`; the admin endpoint returns `413`). |
| `trust_root` | string | *(none)* | Ed25519 trust root: a directory of `*.pub` files (one key each), a single key file, or the key inline as 64 hex digits. A key is a SubjectPublicKeyInfo PEM (`openssl pkey -pubout`), base64 of the 32 raw bytes, or 64 hex digits. When set, every plugin must be signed by one of its keys: a bare `.wasm` by its `.sig` sidecar, an artefact by its `plugin.sig` (and its `manifest.sig`, when present, must verify too). A trust root that does not load (a malformed key, no key) loads no plugin at startup and changes nothing later. When omitted, signatures are not checked, and startup logs a warning. |

### Loading, reloading and the plugin directory

The plugin directory is the source of truth. It is reconciled at startup, on every
SIGHUP, on `POST /plugins/reload` and, with `hot_reload`, every
`hot_reload_interval_ms`:

- A plugin file is a `.wasm` module or a `.tar.gz` artefact (`helios-plugin pack`); hidden
  files and symlinks are skipped. A module's manifest comes from its `.yaml` or `.json`
  sidecar, else from its `helios_manifest` custom section; a module with none loads
  under its file name with the hooks it exports (`pre_query`, `rewrite`, `route`,
  `post_query`, `authenticate`), for development.
- Each file version (with its sidecars) is read and verified once. A version that fails
  is retried when the file, a sidecar or the trust root changes. Versions are told apart
  by size, modification time, inode and a content digest.
- One file provides each plugin name: a `.tar.gz` before a bare `.wasm`, then the first
  file name in sort order. The others are *shadowed*.
- A new version replaces the running plugin only once it has loaded (compiled, linked,
  its exports checked): a version that fails leaves the previous one running (the file
  is *stale*). A removed file, or one that now declares another name, unloads its
  plugin. After a trust-root change, a plugin that no longer verifies is unloaded.
- A plugin is refused when it would never run: no hooks, a hook name the proxy does not
  know, a hook the proxy never calls (it calls `pre_query`, `rewrite`, `route`,
  `post_query` and `authenticate`), or a module that does not export a declared hook,
  `alloc`, `dealloc`
  or `memory` with the plugin ABI's signatures. Beyond `max_plugins`, a new plugin
  waits until one is unloaded.
- The plugins of a hook run in the order of their file names (`10-guard.tar.gz` before
  `20-router.tar.gz`); the first pre-query Block or Rewrite and the first route answer
  other than the default win. The `rewrite` plugins all run (see
  [The rewrite hook](#the-rewrite-hook)). Calls in flight finish on the version they
  started with.

`GET /plugins` lists the loaded plugins (with their file and module SHA-256),
`GET /plugins/files` every file and its state (`loaded`, `stale` with the new version's
error, `shadowed` with the file providing the plugin, `failed` with the reason,
`pending` within the debounce period), and `POST /plugins/reload` rescans at once and
reports what was loaded, updated, unloaded and failed. The `[plugins]` section itself is
read at startup: a SIGHUP keeps the running settings (logged) and rescans the directory.
Per-plugin settings are not configuration tables: push them at runtime with
`PUT /admin/kv/<plugin>/<key>`.

A statement a plugin blocks (42000) never reaches the backend. Inside a transaction the
reply reports the transaction's status (`T`) and does not abort the transaction: a later
`COMMIT` commits the statements before it (see Rate Limiting above).

### What a hook call carries

Every pre-query, rewrite, route and post-query call gets the statement (`query`), its
fingerprint (`normalized`: literals replaced by `?`), the relations it names (`tables`,
sorted, schema-qualified as written), `is_read_only`, and the session's `hook_context`:

- `request_id` (per call), `client_id` (the session), `identity` (the username an
  Authenticate plugin returned, else the startup `user`), `database` and `branch`
  (`<database>@<branch>` split).
- `attributes`: `client_ip`, `user`, `application_name`; `tenant_id` (the session's
  `[multi_tenancy]` tenant, else the Authenticate plugin's); `identity.user_id`,
  `identity.username`, `identity.roles` (comma-separated) and `identity.tenant_id` from
  that plugin's identity; and every `helios.*` setting of the session, given as a startup
  parameter or in `options` (`-c helios.region=eu-west` or `--helios.region=eu-west`).
  `helios.agent_id` and `helios.model_id` also appear as `agent_id` and `model_id`.

These are what the first-party plugins read: the cost governor its `tenant_id`, the
column mask `identity.roles`, the residency router `helios.region`, the token budget
`agent_id` / `model_id`, the audit chain `client_ip` and `identity`. A plugin answers
in either spelling of the result: `{"action": "block", "value": ...}` or the plugin
ABI's `{"kind": "block", "reason": ...}` (`rewrite`: `value` or `sql`; `cached`:
`data` or `bytes`). An answer that is neither, or a rewrite or cached answer without
its payload, counts as a failed hook call.

**A hook call that fails does not stop the statement.** A call that runs out of fuel, exceeds
`timeout_ms` or traps is logged as a warning, counted in the plugin's error count on
`GET /plugins`, and skipped: the statement, or the login for an `authenticate` hook, goes on
as if that plugin had said nothing. For a plugin that guards or masks data, alert on these
errors. `fuel_limit` holds for each call and does not grow with the statement, and a long
statement needs more fuel than a short one: raise it, or set `fuel_metering = false`, in
which case `timeout_ms` still bounds each call.

Plugins run for PostgreSQL-wire sessions only. A request to the HTTP SQL, GraphQL or MCP
gateway is not blocked, rewritten, masked or audited by any plugin, unless the gateway's
`backend_host` and `backend_port` are this proxy's own `listen_address`: its statements then
enter the proxy like those of any client. With `[plugins] enabled = true`, startup logs a
warning that names the enabled gateways the plugins do not see.

### The rewrite hook

A plugin that only changes SQL can declare the `rewrite` hook. It gets the same input as
`pre_query` and gives the same answers. The differences:

- It runs after the `pre_query` hook, on the statement that hook left, and before the `route`
  hook, the `[query_rewrite]` rules and the `[multi_tenancy]` row filter. It does not run when
  a `pre_query` plugin blocked the statement or answered it.
- All `rewrite` plugins run, in the order of their file names, and each one gets the SQL the
  one before it returned. A Block or a cached answer ends the chain.
- A call that fails is logged and skipped: the statement goes on without that rewrite.
- With a prepared statement the hook runs at the `Parse`, where its rewrite takes effect, and
  again at every later execution, as the `pre_query` hook does. It has to give the same
  rewrite each time: an execution for which the two hooks leave another text than at the
  `Parse` is refused with `0A000` (see below).

### Statement hooks on the extended protocol

Most drivers send statements as `Parse`/`Bind`/`Execute`, not as a simple `Query`. The
hooks that read a statement's SQL apply to both:

- Every `Parse` passes, in the simple path's order, the pre-query, rewrite and route plugin
  hooks, the `[query_rewrite]` rules and the `[multi_tenancy]` row filter (with
  `unknown_tenant`), before the proxy records anything of it. A rewrite (by a plugin, a
  rule or the row filter) replaces the SQL of the `Parse`, with its name and declared
  parameter types unchanged: that statement is what the proxy registers, routes by,
  caches, journals for Transaction Replay and re-prepares on another backend connection.
- A `Bind` that executes a statement Parsed in an earlier cycle (a prepared statement, or
  the unnamed statement of a separate prepare cycle) runs the pre-query, rewrite and
  route hooks again: the first two on the client's text, the route hook on the text the
  plugins left at the `Parse`, not the text the rewrite rules or the row
  filter registered; also for a plugin loaded after the `Parse`. A Block refuses that
  execution. When the pre-query and rewrite hooks now change the statement to another text
  than the one it was prepared with, the execution is refused with `0A000` ("prepared
  statement must be prepared again"): the backend holds the earlier rewrite, and running
  it would ignore the plugins; the client prepares it again and gets the new rewrite. When
  the plugins no longer change the statement, it runs as prepared. A plugin that counts or
  limits executions sees each one; with a
  prepared statement it also sees the `Parse` that prepares it.
- A cycle runs on one backend connection, so the route plugin's `primary` / `standby` /
  `node` answers for all of its statements (each `Parse`, and each `Bind` of a statement
  prepared earlier) are combined: `primary` wins over `standby`, a `node` wins over
  `standby`, the same `node` twice is that node. Answers that cannot be honoured
  together (a `node` and `primary`, or two different nodes) refuse the cycle with 42000
  ("... routed to different targets ...; send them in separate cycles") rather than run
  a statement where its plugin did not send it. A cycle with no `Parse` (it only
  executes prepared statements) is routed by the plugin's answer for that execution
  too; the proxy prepares the statement again on that connection if it has to. A
  routing hint in the SQL wins over the plugin. `[schema_routing]` sends a cycle to
  `analytics_node` only when every statement of it is an analytical read, and only a
  whole cycle (one that a `Flush` did not split).
- The post-query plugin hook fires once per cycle a `Sync` ended, with the cycle's first
  statement (for a cycle with no `Parse`, the first prepared statement it executes).

A refusal (a plugin Block, 42000; a tenant refusal, 42501) refuses the whole cycle, as
PostgreSQL abandons a cycle at its first error: the client gets the ErrorResponse at
once, everything of the cycle the proxy still holds is dropped (statements that preceded
the refused one in the same batch included, so none of them runs), the rest is discarded
up to the `Sync`, which is answered `ReadyForQuery` with the unchanged transaction
status. A refused statement is never registered, so a later `Bind` of its name fails
`26000`. When a `Flush` has already sent part of the cycle to the backend, an error alone
would let the backend commit that part at the `Sync`: the session is closed with the
refusal as a FATAL instead, and the backend rolls the cycle back.

A statement whose text is not valid UTF-8 (a `client_encoding` such as `LATIN1` sending
non-ASCII characters) cannot be read by any of these hooks. While one of them is active
(a pre-query, rewrite or route plugin, `[query_rewrite]`, `[multi_tenancy]`, `[oads]`), such a statement is
refused with `22021` ("statement text is not valid UTF-8 ... use client_encoding UTF8"),
on the simple and the extended protocol alike, instead of passing the hooks unread.
Without them it is forwarded as before. Text in any encoding that is plain ASCII is
valid UTF-8 and unaffected.

A pre-query plugin's cached result (`{"action": "cached", "data": ...}`, rows as
`{"columns": [...], "rows": [...]}`) answers a simple query, and an extended cycle that is
one execution the answer can stand for: a `Bind` of the unnamed portal with no parameter
values (an answer given at a `Parse` saw none) and text result formats, a `Describe` of
that portal (the client learns the plugin's columns from it), an `Execute` without a row
limit and a `Sync`, starting a cycle, outside a failed transaction (`E`). The statement is
the unnamed one the cycle Parses, a named statement prepared earlier (the hook runs again
at its `Bind`), or the unnamed statement of an earlier cycle. The proxy replies
`ParseComplete` (when the client sent the `Parse`), `BindComplete`, the rows,
`CommandComplete` and `ReadyForQuery` with the session's status; no backend sees the
cycle, and the post-query hook does not fire for it (as for a simple query a plugin
answers). Other shapes (no portal `Describe`, a binary result format, parameters, several
statements before one `Sync`, a named statement Parsed in the same cycle) run on the
backend. An unnamed statement a plugin answered exists for the client only: a later
cycle that binds it without a `Parse`, and that the plugin does not answer, first gives
the backend that statement (its own `Parse` and `Sync`, out of band); if the backend
refuses it, that cycle gets the backend's error, as a `Bind` of a statement it does not
hold would.

Limits: a legacy `FunctionCall` carries no SQL and passes none of these hooks (see
`function_call`).

---

## MCP Agent Gateway (`[mcp]`) and Agent Contracts (`[[agent_contracts]]`)

Native MCP server exposing `query` / `list_tables` / `explain` / `explain_route` tools,
with `memory_enabled` the [agent memory tools](#mcp-agent-memory-tools), and with
`branch_tools_enabled` + `[[agent_contracts]] allow_branch_tools = true` governed branch
sandbox tools (`branch_create`, `branch_list`, `branch_switch`, `branch_drop`). Disabled
by default.

```toml
[mcp]
enabled = true
listen_address = "127.0.0.1:9092"
backend_host = "127.0.0.1"
backend_port = 5432
backend_user = "postgres"
# backend_password = "..."
# backend_database = "app"
read_only = true
# contract = "reporting-agent"
auth_token = "${MCP_TOKEN}"
query_timeout_ms = 30000
max_concurrent_requests = 64
max_result_rows = 10000
max_result_bytes = 16777216
# Tool-result cache (off by default; needs the query-cache feature).
# tool_cache_enabled = true
# tool_cache_ttl_secs = 60
# tool_cache_catalog_ttl_secs = 30
# Agent memory tools (off by default; need a [[mcp.principals]] entry).
# memory_enabled = true
# memory_backend_user = "helios_memory"
# memory_backend_password = "${MCP_MEMORY_PASSWORD}"

# One entry per agent (optional, repeatable): its bearer token selects it.
[[mcp.principals]]
id = "etl-agent"
token = "${MCP_ETL_TOKEN}"

[[agent_contracts]]
id = "reporting-agent"
read_only = true
allowed_verbs = ["SELECT"]
allowed_tables = ["orders", "invoices"]
require_limit = true
max_rows = 1000
```

`[mcp]`:

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | bool | `false` | Serve the MCP JSON-RPC endpoint. |
| `listen_address` | string | `"127.0.0.1:9092"` | HTTP listen address for MCP. |
| `backend_host` | string | `"127.0.0.1"` | Backend the tool SQL runs against. |
| `backend_port` | u16 | `5432` | Backend port. |
| `backend_user` | string | `"postgres"` | Backend user. |
| `backend_password` | string | *(none)* | Backend password. |
| `backend_database` | string | *(none)* | Backend database. |
| `read_only` | bool | `true` | Each call runs as one statement in a read-only transaction that the proxy opens and rolls back. Writes, DDL, `SET` and transaction control are refused. The backend must support `BEGIN READ ONLY` and the extended protocol. The branch tools have a switch of their own (`branch_tools_enabled`). A function can still act outside its transaction, for example over `dblink`: give `backend_user` matching rights. |
| `contract` | string | *(none)* | Name of an `[[agent_contracts]]` entry to enforce on every tool call. |
| `auth_token` | string | *(none)* | Bearer token required on every MCP request (unless `use_proxy_auth = true`). Absent = open on loopback only (non-loopback binds require `auth_token`, `[[mcp.principals]]`, `use_proxy_auth = true`, or `allow_insecure = true`). Its holders are the one principal `default` (see `principals`). |
| `use_proxy_auth` | bool | `false` | Authenticate `Authorization: Bearer <token>` / `X-API-Key` through the proxy's `[auth]` identity verifier (`jwt`, `oauth`, `api_key`, `ldap`), pool backend connections per mapped role (`auth_file`), and apply `[auth] tenant_binding`. |
| `allow_insecure` | bool | `false` | Explicit opt-in to bind a non-loopback `listen_address` without `auth_token`, `principals`, or `use_proxy_auth`. |
| `use_proxy_tls` | bool | `false` | Terminate HTTPS on this listener using `[tls]` `cert_path` / `key_path`. |
| `enforce_hba` | bool | `true` | Evaluate `[[hba]]` rules against the caller IP, resolved backend role, and target database before executing tools. |
| `branch_tools_enabled` | bool | `false` | Expose governed branch sandbox tools (`branch_create`, `branch_list`, `branch_switch`, `branch_drop`) when `[branch]` is configured and the active `[[agent_contracts]]` entry sets `allow_branch_tools = true`. `branch_switch` pins only that principal's session sandbox without affecting other principals. On PostgreSQL the tools accept only databases that the proxy created, which it marks with `COMMENT ON DATABASE ... IS 'heliosdb-proxy branch'`, and names in `[branch] route_allow`. HeliosDB-Nano has no such mark: `branch_drop` accepts branches created since the proxy started and names in `route_allow`. One principal can drop the branch of another. |
| `principals` | array of tables | `[]` | Per-agent principals, `[[mcp.principals]]` with `id` and `token` (below). |
| `query_timeout_ms` | u64 | `30000` | Per-`tools/call` backend execution timeout, milliseconds. Was a hardcoded 30 s. Must be > 0. |
| `max_concurrent_requests` | usize | `64` | Maximum `tools/call` requests admitted concurrently; beyond this the gateway answers a JSON-RPC error (code `-32000`) instead of queuing indefinitely. `initialize`/`ping`/`tools/list` and notifications are never gated. Must be > 0. |
| `tenant_header` | string | `""` | With `[multi_tenancy]` (H-06): the request header naming the tenant (e.g. `X-Helios-Tenant`). Every request must name a known tenant in it (403 otherwise), and its statements get that tenant's row filter, as a PG-wire session does. Trusted as sent: put the gateway behind a front end that authenticates the caller and sets the header. Empty = no per-request tenant, which `[multi_tenancy]` refuses under `strict_config` (warns otherwise). |

| `max_result_rows` | usize | `10000` | Most rows a `query`, `list_tables` or `explain` result carries back. The gateway reads the backend's rows but stops storing them at this cap, drains the rest of the result so the backend connection stays in sync, and marks the result truncated. Must be 1 to 1000000. |
| `max_result_bytes` | usize | `16777216` (16 MiB) | Most cell bytes a tool result carries back: the text bytes of the stored values, NULL counting 0 (the table's separators and footer are not counted). Enforced while reading, like `max_result_rows`; a result that exactly fits is not truncated. Must be 1 to 1073741824 (1 GiB). |
| `tool_cache_enabled` | bool | `false` | Cache `query` and `list_tables` results ([tool-result cache](#mcp-tool-result-cache), below). Needs the `query-cache` feature: `strict_config` refuses it in a build without one (a warning otherwise, and nothing is cached). |
| `tool_cache_ttl_secs` | u64 | `60` | Longest a cached `query` result is served, seconds; a shorter `[[cache.tables]] ttl_secs` of a table the statement names applies instead. 1 to 86400. |
| `tool_cache_catalog_ttl_secs` | u64 | `30` | Longest a cached `list_tables` result is served, seconds. `0` = `list_tables` is not cached. 0 to 86400. |
| `tool_cache_max_entries` | usize | `10000` | Most entries the cache holds; past it the globally oldest go. At least 1. |
| `tool_cache_max_bytes` | usize | `67108864` (64 MiB) | Most bytes the cache holds (keys, results and table names counted); past it the globally oldest entries go. At least 1. |
| `tool_cache_max_entries_per_principal` | usize | `1000` | Most entries one owner — a principal *and* tenant pair — holds; past it only that owner's oldest go. 1 to `tool_cache_max_entries`. |
| `tool_cache_max_bytes_per_principal` | usize | `8388608` (8 MiB) | Most bytes one owner (principal, tenant) holds; past it only that owner's oldest entries go. 1 to `tool_cache_max_bytes`. |
| `tool_cache_max_entry_bytes` | usize | `1048576` (1 MiB) | Largest entry stored (key and result bytes); a larger result is served and not stored (`entry_too_large`). 1 to `tool_cache_max_bytes_per_principal`. |
| `tool_cache_max_statement_bytes` | usize | `16384` | Longest final statement whose result is cached (`statement_too_large` past it). 1 to 8388608 (the largest request body the gateway reads). |
| `memory_enabled` | bool | `false` | Add the agent memory tools `memory_put`, `memory_get`, `memory_list`, `memory_search` and `memory_delete` ([below](#mcp-agent-memory-tools)). Needs at least one `[[mcp.principals]]` entry: startup refuses it without one, because the shared principal `default` is refused. Off, the tool catalog and every response are unchanged. |
| `memory_table` | string | `"heliosdb_mcp_memory"` | The table on the MCP backend that holds the entries. An unquoted identifier, optionally `schema.table`, each part `[A-Za-z_][A-Za-z0-9_]*` and at most 63 bytes (PostgreSQL folds it to lower case). It is the only name written into the memory statements; every value is a bound parameter. |
| `memory_auto_create` | bool | `false` | `true`: the first memory call creates the table (`CREATE TABLE IF NOT EXISTS`, the DDL below) as the memory role. `false`: the gateway checks the table at startup and refuses to start, naming the DDL, when the backend says it is missing or unusable. When the backend cannot be reached at startup, the check runs again before the first memory call, and while the table is missing each call is refused with the DDL. |
| `memory_backend_user` | string | *(`backend_user`)* | The role the memory statements run as, on their own pooled connections. Give this role alone the privileges on `memory_table`: `query` and `explain` run as `backend_user`, which could otherwise read every principal's entries. `strict_config = true` refuses a memory role equal to `backend_user`; startup warns otherwise. |
| `memory_backend_password` | string | *(none)* | Password of `memory_backend_user`, and only with it (an error without it). Unset `memory_backend_user` means `backend_user` with `backend_password`. Never serialised. |
| `memory_max_key_bytes` | usize | `256` | Longest key, UTF-8 bytes; also bounds `prefix` and `cursor`. 1 to 1024. |
| `memory_max_value_bytes` | usize | `65536` (64 KiB) | Largest value, bytes of its compact JSON text. 1 to `max_result_bytes`, and at most 8388608 (the largest request body). |
| `memory_max_entries_per_owner` | usize | `1000` | Most live entries one owner (principal, tenant) holds. A `memory_put` of a new key past it is refused; replacing a held key is not. 1 to 1000000. |
| `memory_default_ttl_secs` | u64 | `604800` (7 days) | TTL of a `memory_put` without `ttl_secs`. 1 to `memory_max_ttl_secs`. |
| `memory_max_ttl_secs` | u64 | `2592000` (30 days) | Longest `ttl_secs` a `memory_put` may ask for. 1 to 315360000 (10 years). Every entry expires. |
| `memory_max_tags` | usize | `16` | Most distinct tags per entry; `0` refuses tags. 0 to 256. |
| `memory_max_tag_bytes` | usize | `64` | Longest tag, UTF-8 bytes. 1 to 1024. |
| `memory_list_max_limit` | usize | `100` | Most entries a `memory_list` or `memory_search` page returns, and the default `limit`. 1 to 10000. |

**Principals (`[[mcp.principals]]`).** A principal is the identity a request acts as:
its bearer token (`Authorization: Bearer <token>`) selects it. Each entry has:

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `id` | string | — | 1 to 64 characters of `A-Z a-z 0-9 _ . -`, unique. `default` is reserved for `auth_token`. Appears in the gateway's log lines. |
| `token` | string | — | The principal's bearer token: non-empty, unique, and not `auth_token`. Never logged, never in `/config`, never serialised, and not shown by `Debug`; validation errors name the `id` only. |

The presented token is hashed (SHA-256) and compared in constant time against every
configured token with no early exit. With no `auth_token` and no principals every caller is
the principal `default` (the gateway is open, as before). As soon as any token is
configured, a request without a matching one is refused with 401 before any work,
`ping` and `tools/list` included. `auth_token` keeps working unchanged: its holders are
`default`. Everyone holding one token is one principal, so per-principal isolation (the
tool-result cache below) cannot tell a shared token's holders apart: give each agent its
own `[[mcp.principals]]` entry. The owner of a request — the unit its cache entries and
budgets belong to — is the pair (principal, tenant), the tenant coming from
`tenant_header`. Like the rest of `[mcp]`, principals are read at startup (restart to
change them).

### MCP tool-result cache

With `tool_cache_enabled = true` the gateway answers a repeated `query` or `list_tables`
from memory. It is off by default; with it off, requests and responses are exactly as
before (no `_meta`, no `fresh` in the tool catalog). `explain` is never cached:
`EXPLAIN ANALYZE` runs the statement, and plans follow statistics no write tracks.

- **Key.** The owner (the request's principal and tenant), the tool and the final
  statement the backend would run — after `[query_rewrite]` and the tenant filter —
  compared on every byte; the hash table uses a per-process random key. Everything else
  that decides the backend's answer (the backend role, database, contract and result
  caps) is fixed for the gateway, so a hit returns only what the same request could have
  fetched. Holders of one token are one principal: give each agent its own
  `[[mcp.principals]]` entry.
- **Order of a call.** Admission (`max_concurrent_requests`), the read-only guard or
  contract, and the rate limit run first, unchanged: a refused statement never reaches
  the cache, and a hit consumes a rate-limit token like any call. The circuit breaker
  and the tenant's active-query permit (`[multi_tenancy] max_active_queries_per_tenant`)
  apply only on a miss: a hit runs nothing on the backend, so it takes no permit and is
  served while its tenant is at the cap; a miss or a `fresh` read waits for the permit
  and is refused (a tool error, nothing stored) like any call.
- **What is cached.** A `query` is eligible when its final statement is one plain
  `SELECT` (no `INTO`, no `FOR UPDATE`/`FOR SHARE`, nothing volatile: the result caches'
  own list plus `[cache] extra_volatile_functions`), names no system catalog, holds no
  backend-ambiguous text or time-travel comment, names no `[cache]` excluded table
  (`exclude_tables`, `[[cache.tables]] exclude = true`), names at least one table
  (`SELECT 1`, `SELECT now()` are not cached) and is at most
  `tool_cache_max_statement_bytes` long. `list_tables` reads the catalog: it is cached
  for at most `tool_cache_catalog_ttl_secs` and retired by any write of unknown scope
  (DDL, `GRANT`, `REVOKE`, `TRUNCATE`, ... through the proxy). Errors (`isError`) are
  never stored; a truncated result is stored with its `structuredContent`.
- **Freshness.** An entry is retired by the C-02 write generations
  ([`[cache]`](#query-cache-cache)), which every write through this proxy moves — the
  PG-wire listener's, the HTTP `/sql`, GraphQL and MCP gateways', and with `[cache]
  invalidation_source = "logical"` every decoded change — whether or not `[cache]` itself
  is enabled. A result whose tables were written while it was fetched is served and not
  stored. Otherwise an entry lives `tool_cache_ttl_secs`, or less when a
  `[[cache.tables]] ttl_secs` of a table its text names is shorter.
- **Staleness.** Writes the proxy cannot see stay visible as stale for up to the TTL:
  direct connections, other proxy instances, triggers, functions called from a `SELECT`,
  views over other tables, a failover to a standby missing commits. When the MCP
  backend (`backend_host:backend_port`) is neither a `[[nodes]]` address nor this
  proxy's own listener and no logical source runs, nothing the proxy sees writes it:
  startup warns, and `strict_config = true` refuses to start. After an out-of-band write,
  clear the cache with `POST /api/mcp/cache/clear`.
- **`fresh`.** With the cache on, `query` and `list_tables` take an optional
  `"fresh": true`: the lookup is skipped, the backend answers, and the result replaces
  the entry. Their descriptions in `tools/list` say how old a result may be.
- **`_meta`.** A cacheable call that reached the cache carries
  `"_meta": {"heliosdb.com/cache": …}` in its result: `{"hit": true, "age_ms": …,
  "expires_in_ms": …}` on a hit, or `{"hit": false, "stored": true|false}` with
  `"skipped": "<reason>"` when the lookup was skipped or the result not stored (the
  reasons below, or `raced` when a write moved the generations during the fetch).
  `content` is byte-identical on a hit and on a miss, and `_meta` never carries text
  derived from data.
- **Bounds.** Per owner and overall, in entries and bytes (keys counted). Past an
  owner's bound only that owner's oldest entries go; past the overall bound the
  globally oldest. Each operation is O(1) amortized, under one lock never held across
  I/O. The number of owners is bounded by principals × tenants.

Admin API (token-gated like every admin endpoint): `GET /api/mcp/cache` returns the
counters below, the totals and per-owner entries and bytes (`owners_usage`, which names
principals and tenants), or `{"enabled": false}` when the cache is off.
`POST /api/mcp/cache/clear` with `{}` (or no body) clears everything, with
`{"principal": "…"}`, `{"tenant": "…"}` or both only the owners they select, and
answers `{"cleared": N}`.

Metrics (no principal or tenant label): `heliosdb_proxy_mcp_cache_hits_total{tool}` and
`_misses_total{tool}` (`tool` = `query`, `list_tables`), `_stores_total`,
`_stale_rejected_total`, `_expired_total`, `_fills_raced_total`,
`_skipped_total{reason}` (`reason` = `write`, `volatile`, `catalog`, `excluded`,
`ambiguous`, `no_tables`, `statement_too_large`, `entry_too_large`, `error`, `fresh`),
`_evictions_total{scope}` (`principal` for the per-owner bounds, `global`), and the
gauges `heliosdb_proxy_mcp_cache_entries`, `_retained_bytes` and `_owners`; the same
under `mcp_cache` on `GET /metrics`. Gateway writes that moved the generations are
counted in `heliosdb_proxy_cache_gateway_write_invalidations_total{gateway}`.

Not provided: similarity matching or embeddings, `WITH` reads, stampede coalescing,
persistence or sharing across proxy instances, a flush on failover, and per-principal
metric labels. Like the rest of `[mcp]`, the cache is configured at startup only.

**Truncated tool results.** A result is truncated when either cap cut it. The text
table then ends with a `(truncated: the row limit was reached; the first N rows are
shown)` line (`row`, `byte` or `row and byte`), and the `tools/call` result carries a
`structuredContent` object with `truncated: true`, `rows_returned` (the rows kept),
`row_limit_hit` and `byte_limit_hit` (booleans; both may be set). A result within both
caps carries no `structuredContent` at all, so clients that do not read it see no change
beyond the text. Every truncated result increments
`heliosdb_proxy_mcp_results_truncated_total` on `/metrics/prometheus`. The caps apply to
the one MCP gateway's tool calls only; the HTTP `/sql` and GraphQL gateways are not capped
by these keys.

### MCP agent memory tools

With `memory_enabled = true` the gateway adds five tools that keep an agent's notes as rows
of one table on the MCP backend (`memory_table`). The rows are the source of truth, so the
entries survive a proxy restart and every proxy instance on that backend sees the same ones.
They are not a cache: nothing is held in proxy memory. With `memory_enabled = false` (the
default) the tool catalog and every response are exactly as before, and a `tools/call` of a
memory tool answers `unknown tool`.

**Tools.** Every result is a JSON object, sent both as `structuredContent` and as the
`text` of the one `content` item. A refusal is a tool error (`isError: true`) whose text
says why; it never echoes a stored value.

| Tool | Arguments | Result |
|------|-----------|--------|
| `memory_put` | `key` (string, required), `value` (any JSON value, required; a string for plain text), `ttl_secs` (integer, optional), `tags` (array of strings, optional) | `{"key", "stored": true, "created_at", "updated_at", "expires_at"}`. Replaces the key's value, tags and expiry. A write. |
| `memory_get` | `key` | `{"key", "found": true, "value", "tags", "created_at", "updated_at", "expires_at"}`, or `{"key", "found": false}` when there is no live entry |
| `memory_list` | `prefix`, `tag`, `limit`, `cursor` (all optional) | `{"entries": [{"key", "tags", "created_at", "updated_at", "expires_at"}], "next_cursor"}`: keys in key order, without values |
| `memory_search` | as `memory_list` | the same page with each entry's `value` |
| `memory_delete` | `key` | `{"key", "deleted"}`, `deleted` true when an entry was removed. A write. |

```json
{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"memory_put",
 "arguments":{"key":"plan/2026-11","value":{"step":2,"todo":["review","ship"]},
              "ttl_secs":86400,"tags":["plan"]}}}
```
```json
{"jsonrpc":"2.0","id":1,"result":{"isError":false,
 "content":[{"type":"text","text":"{\"created_at\":\"2026-11-06 10:00:00.12+00\",\"expires_at\":\"2026-11-07 10:00:00.12+00\",\"key\":\"plan/2026-11\",\"stored\":true,\"updated_at\":\"2026-11-06 10:00:00.12+00\"}"}],
 "structuredContent":{"key":"plan/2026-11","stored":true,"created_at":"2026-11-06 10:00:00.12+00",
                      "updated_at":"2026-11-06 10:00:00.12+00","expires_at":"2026-11-07 10:00:00.12+00"}}}
```
```json
{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"memory_search",
 "arguments":{"tag":"plan","limit":10}}}
```
```json
{"jsonrpc":"2.0","id":2,"result":{"isError":false,"content":[{"type":"text","text":"…"}],
 "structuredContent":{"entries":[{"key":"plan/2026-11","value":{"step":2,"todo":["review","ship"]},
   "tags":["plan"],"created_at":"…","updated_at":"…","expires_at":"…"}],"next_cursor":null}}}
```

- **Arguments.** A key is 1 to `memory_max_key_bytes` bytes with no control characters. A
  value is at most `memory_max_value_bytes` bytes as compact JSON and holds no NUL
  character. `ttl_secs` is 1 to `memory_max_ttl_secs` (default `memory_default_ttl_secs`).
  At most `memory_max_tags` distinct tags, each 1 to `memory_max_tag_bytes` bytes.
  `prefix` keeps the keys that start with it, compared as text (`%` and `_` are ordinary
  characters). `tag` keeps the entries that carry it. `limit` is 1 to
  `memory_list_max_limit` (its default). `cursor` is the previous page's `next_cursor`, which
  is `null` on the last page. The timestamps are as the backend renders `timestamptz`.
  Arguments the tools do not define, such as `owner_principal` or `tenant`, are ignored.
- **Isolation.** Every row belongs to an owner: the request's principal (its bearer
  token, `[[mcp.principals]]`) and tenant (from `tenant_header`, or `''` when the gateway
  applies no tenancy). The proxy binds them as `$1` and `$2` of every memory statement, and no
  tool argument reaches them, so through these tools an agent can neither read nor change
  another principal's or tenant's entries. The shared principal `default` (the `auth_token`
  holders, or every caller when no token is configured) is refused, because its holders
  cannot be told apart. The tenant is as trustworthy as `tenant_header`, which is trusted as
  sent. The statements are a fixed set built at startup from `memory_table`. They go
  through the extended protocol with every value bound, never interpolated, on connections
  of their own (`application_name` `heliosproxy-mcp-memory`) as `memory_backend_user`.
  `[query_rewrite]` and the tenant row filter do not apply to them: the owner columns are
  the filter.
- **The SQL tools.** While the memory tools are on, `query` and `explain` refuse any
  statement whose text names the memory table (the table part of `memory_table`, in any
  case). That is a lexical guard, not a boundary: a function or dynamic SQL can name the
  table without spelling it. The boundary is a `memory_backend_user` that alone holds
  privileges on the table, with none for `backend_user`; `strict_config` refuses a shared
  role.
- **Order of a call.** Admission (`max_concurrent_requests`). Then the read-only guard:
  `memory_put` and `memory_delete` are writes, refused when `read_only = true` or the
  gateway's contract is read-only. Then the principal and argument checks, the rate limit,
  the circuit breaker, the tenant's active-query permit, and the backend. Every write
  statement is then noted for the C-02 write generations whatever its outcome, so a
  cached read of the memory table is retired as by any write. A contract's verb and table
  lists govern SQL the agent sends; they do not apply to the memory statements.
- **Expiry.** Every entry expires, on the database's clock. Reads never return an expired
  row. Each `memory_put` first deletes its owner's expired rows. That batch is bounded by
  the quota: a put leaves its owner no expired row, and between two puts only rows that
  were live, at most `memory_max_entries_per_owner`, can expire. The rows of an owner that
  never writes again stay until they are deleted out of band, for example with a periodic
  `DELETE FROM heliosdb_mcp_memory WHERE expires_at <= now()`.
- **Quota.** A `memory_put` of a new key is refused once its owner holds
  `memory_max_entries_per_owner` live entries. The count is read just before the write,
  so concurrent puts of new keys by one owner can overshoot it by their number.
- **Untrusted data.** Memory is a persistent prompt-injection channel: an entry holds
  whatever an agent stored. Values come back inside the JSON envelope, and the tool
  descriptions tell the agent to treat them as data, not instructions.

**Table.** Create it as the memory role, or set `memory_auto_create = true`:

```sql
CREATE TABLE IF NOT EXISTS heliosdb_mcp_memory (
    owner_principal text        NOT NULL,
    owner_tenant    text        NOT NULL,
    key             text        NOT NULL,
    value           jsonb       NOT NULL,
    tags            jsonb       NOT NULL DEFAULT '[]',
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    expires_at      timestamptz NOT NULL,
    PRIMARY KEY (owner_principal, owner_tenant, key)
);
-- Only the memory role may touch it; the role of the query/explain tools may not.
REVOKE ALL ON heliosdb_mcp_memory FROM PUBLIC;
```

On PostgreSQL 15 and later, a role needs `CREATE` on the schema to create the table
(`memory_auto_create`). The proxy writes `value` as compact JSON text cast to `jsonb`, and
reads text that is not JSON back as a string. The primary key serves every statement:
each one filters on the owner columns first.

**Backends.** The memory statements are PostgreSQL: `jsonb` and `jsonb @>`, interval
arithmetic (`now() + INTERVAL '1 second' * $6`), `INSERT … ON CONFLICT … DO UPDATE`, and a
bound `LIMIT`. HeliosDB-Nano (4.41) and HeliosDB-Lite (3.7) accept the table's DDL, `jsonb`,
`ON CONFLICT … DO UPDATE` and the bound parameters. But Nano cannot multiply an interval by a
number and Lite has no interval type, so `memory_put` fails on both, and Lite's `LIMIT`
takes only a literal, so `memory_list` and `memory_search` fail there too. These findings
come from reading their source, not from running the statements. The memory tools
therefore need a PostgreSQL MCP backend; against Nano or Lite, a refused statement is a
tool error (`backend`), and the other MCP tools are unaffected.

**Metrics** (no principal or tenant label):
- `heliosdb_proxy_mcp_memory_ops_total{op}` counts completed calls (`op` = `put`, `get`,
  `list`, `search`, `delete`).
- `heliosdb_proxy_mcp_memory_refused_total{reason}` counts every other call. `reason` is
  `read_only`, `default_principal`, `invalid_argument`, `key_too_large`,
  `value_too_large`, `quota`, `policy` (rate limit, circuit, tenant cap), `not_ready` (the
  table is missing or unusable) or `backend`.
- `heliosdb_proxy_mcp_memory_entries_quota_hits_total` counts the `quota` refusals as a
  series of their own.

The same counters appear under `mcp_memory` on `GET /metrics` (`ops`, `refused`,
`entries_quota_hits`). `/capabilities` has an `mcp-memory` row.

Not provided: similarity or embedding search (`memory_search` is exact prefix and tag
match only); sharing between agents, principals or tenants; per-principal metric labels;
`resources/*` for the entries; a bytes-per-owner budget (entries × `memory_max_value_bytes`
bound it). Like the rest of `[mcp]`, the memory keys are read at startup only.

Each `[[agent_contracts]]` entry (scoped grants, referenced by `id` from `[mcp] contract`):

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `id` | string | — | Identifier matched against the agent. |
| `read_only` | bool | `true` | Reject write/DDL statements. |
| `allowed_verbs` | array | *(none)* | If set, only these SQL verbs are allowed (upper-case). |
| `allowed_tables` | array | *(none)* | If set, only these tables may be referenced. An entry is a table name, which matches in every schema, or `schema.table`, which matches only a reference with that schema. A statement whose tables cannot be determined is refused (`table_unresolved`). Names defined by `WITH` and functions in `FROM` count as tables. The check reads the statement text: tables behind a view or a user-defined function are not seen. |
| `denied_tables` | array | `[]` | Tables that may not be referenced (takes precedence over allow). `schema.table` also refuses a reference without a schema. The limits of `allowed_tables` apply; revoke the rights of `backend_user` for tables that must stay closed. |
| `require_predicate_on` | array of tables | `[]` | Required column predicates (`[[agent_contracts.require_predicate_on]]` with `table` and `column`) that must appear in `WHERE` when a named table is queried. |
| `require_limit` | bool | `false` | Require a LIMIT on SELECTs. |
| `max_rows` | u64 | *(none)* | Suggested/enforced row cap. |
| `allow_branch_tools` | bool | `false` | Permit this contract to invoke MCP branch sandbox tools (`branch_create`, `branch_list`, `branch_switch`, `branch_drop`) when `[mcp] branch_tools_enabled = true`. |

---

## HTTP SQL Gateway (`[http_gateway]`)

> **Request policies (H-06), all three gateways (HTTP, GraphQL, MCP):** `[rate_limit]`
> applies per request (keyed by `key_by`, including `tenant`; HTTP 429 on denial),
> `[query_rewrite]` rules rewrite every statement a gateway sends, `[circuit_breaker]`
> fast-fails a gateway (HTTP 503) while its backend's circuit is open, `[[hba]]` applies
> when `enforce_hba = true`, and `[multi_tenancy]` row isolation + active-query caps apply
> when `tenant_header` is set or `[auth] tenant_binding = "from_claim"` is used with
> `use_proxy_auth = true`.

`POST /sql` endpoint in the request and result format of the Neon serverless driver, for one
statement per request. A batch (`queries`) is refused with HTTP 400, and an error answer is
`{"error": "<message>"}`, without separate fields for the SQLSTATE and its details. Disabled by
default.

```toml
[http_gateway]
enabled = true
listen_address = "127.0.0.1:9093"
backend_host = "127.0.0.1"
backend_port = 5432
backend_user = "postgres"
# backend_password = "..."
# backend_database = "app"
auth_token = "${HTTP_GW_TOKEN}"
use_proxy_auth = false
cache_enabled = true
query_timeout_ms = 30000
max_concurrent_requests = 64
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | bool | `false` | Serve the HTTP SQL gateway. |
| `listen_address` | string | `"127.0.0.1:9093"` | HTTP listen address. |
| `backend_host` | string | `"127.0.0.1"` | Backend host. |
| `backend_port` | u16 | `5432` | Backend port. |
| `backend_user` | string | `"postgres"` | Backend user (default when `use_proxy_auth = false`). |
| `backend_password` | string | *(none)* | Backend password. |
| `backend_database` | string | *(none)* | Backend database. |
| `auth_token` | string | *(none)* | Static Bearer token required on requests (non-loopback binds require `auth_token`, `use_proxy_auth = true`, or `allow_insecure = true`). |
| `use_proxy_auth` | bool | `false` | Authenticate `Authorization: Bearer` / `X-API-Key` through `[auth]` (`jwt`, `oauth`, `api_key`, `ldap`), connect using the mapped role's `auth_file` credential, and apply `tenant_binding`. |
| `allow_insecure` | bool | `false` | Explicit opt-in to bind a non-loopback `listen_address` without authentication. |
| `use_proxy_tls` | bool | `false` | Serve HTTPS using `[tls]` `cert_path` / `key_path`. |
| `enforce_hba` | bool | `true` | Enforce `[[hba]]` rules against client IP, role, and database. |
| `cache_enabled` | bool | `true` | Serve eligible `SELECT` requests through `[cache]` when `[cache] enabled = true`, setting `X-Helios-Cache: hit \| miss \| bypass`. Writes return `X-Helios-Commit-LSN` (when `[health] user` is configured so the health checker samples the primary WAL LSN) and reads honor `X-Helios-Min-LSN` (HMAC-verified when `[lag_routing] causal_token_secret` is set). |
| `query_timeout_ms` | u64 | `30000` | Per-request backend execution timeout, milliseconds. Must be > 0. |
| `max_concurrent_requests` | usize | `64` | Maximum `/sql` requests admitted concurrently; beyond this the gateway answers `503 Service Unavailable` with `Retry-After` (`/health` is never gated). Must be > 0. |
| `tenant_header` | string | `""` | With `[multi_tenancy]`: request header naming the tenant (e.g. `X-Helios-Tenant`), verified or overridden by `[auth] tenant_binding` when `use_proxy_auth = true`. |
| `max_result_rows` | usize | `10000` | Most rows a `/sql` result carries; past it HTTP `413` is returned (`1..=1000000`). |
| `max_result_bytes` | usize | `16777216` (16 MiB) | Most cell bytes a `/sql` result carries; past it HTTP `413` is returned (`1..=1073741824`). |

---

## GraphQL Gateway (`[graphql_gateway]`)

GraphQL-to-SQL gateway on a separate HTTP listener with live PostgreSQL catalog
introspection, `$variables`, fragments, field aliases, nested PK/FK relationships, opt-in
parameterized mutations, and shared `[cache]` integration. Only active with the
`graphql-gateway` feature and `enabled = true`.

```toml
[graphql_gateway]
enabled = true
listen_address = "0.0.0.0:9091"
backend_host = "127.0.0.1"
backend_port = 5432
backend_user = "postgres"
# backend_password = "..."
# backend_database = "app"
auth_token = "${GQL_GW_TOKEN}"
use_proxy_auth = false
read_only = true
introspect = true
introspect_refresh_secs = 300
expose_all_columns = false
cache_enabled = false
cache_ttl_secs = 60
parsed_query_cache_entries = 10000
query_timeout_ms = 30000
max_concurrent_requests = 64

[[graphql_gateway.tables]]
name = "orders"
columns = ["id", "customer_id", "total", "created_at"]
```

`[graphql_gateway]`:

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | bool | `false` | Serve the GraphQL gateway. |
| `listen_address` | string | `"0.0.0.0:9091"` | HTTP listen address. |
| `backend_host` | string | `"127.0.0.1"` | Backend host. |
| `backend_port` | u16 | `5432` | Backend port. |
| `backend_user` | string | `"postgres"` | Backend user (default when `use_proxy_auth = false`). |
| `backend_password` | string | *(none)* | Backend password. |
| `backend_database` | string | *(none)* | Backend database. |
| `auth_token` | string | *(none)* | Static Bearer token required on requests (non-loopback binds require `auth_token`, `use_proxy_auth = true`, or `allow_insecure = true`). |
| `use_proxy_auth` | bool | `false` | Authenticate `Authorization: Bearer` / `X-API-Key` through `[auth]`, connect as the mapped PostgreSQL role, and enforce `tenant_binding`. |
| `allow_insecure` | bool | `false` | Explicit opt-in to bind a non-loopback `listen_address` without authentication. |
| `use_proxy_tls` | bool | `false` | Serve HTTPS using `[tls]` `cert_path` / `key_path`. |
| `enforce_hba` | bool | `true` | Enforce `[[hba]]` rules against client IP, role, and database. |
| `tables` | array | `[]` | Tables exposed as GraphQL types (`[[graphql_gateway.tables]]`; unlisted tables are never exposed). |
| `read_only` | bool | `true` | When `true`, only `Query` operations and `__schema` / `__type` introspection are allowed; set `false` to expose parameterized `insert_<table>`, `update_<table>` (requires non-empty `where`), and `delete_<table>` (requires non-empty `where`) mutations. |
| `introspect` | bool | `true` | Query PostgreSQL `information_schema` / `pg_catalog` for real column scalar types (`Int`, `Float`, `Boolean`, `String`, `JSON`), nullability, primary keys, and foreign-key relationships between allowlisted tables (degrading to `String` columns when unavailable). |
| `introspect_refresh_secs` | u64 | `300` | Periodic catalog introspection refresh interval in seconds (`0` = startup only). |
| `expose_all_columns` | bool | `false` | Allow a `[[graphql_gateway.tables]]` entry with `columns = []` to expose all introspected columns of that table. |
| `cache_enabled` | bool | `false` | Serve eligible read-only GraphQL queries from the shared `[cache]` (emitting `extensions.cache`), invalidated by C-02 table generations on mutations and PG-wire writes. |
| `cache_ttl_secs` | u64 | `60` | TTL cap for cached GraphQL responses (`>= 1`). |
| `parsed_query_cache_entries` | usize | `10000` | Bounded LRU cache of parsed GraphQL AST documents (`0` disables AST caching). |
| `query_timeout_ms` | u64 | `30000` | Per-request backend execution timeout, milliseconds. Must be > 0. |
| `max_concurrent_requests` | usize | `64` | Maximum GraphQL requests admitted concurrently; beyond this the gateway answers `503 Service Unavailable` with `Retry-After`. Must be > 0. |
| `tenant_header` | string | `""` | With `[multi_tenancy]`: request header naming the tenant (e.g. `X-Helios-Tenant`). |
| `max_result_rows` | usize | `10000` | Most rows one request's generated SQL may return (`RESULT_TOO_LARGE` above it; `1..=1000000`). |
| `max_result_bytes` | usize | `16777216` (16 MiB) | Most cell bytes one request's generated SQL may return (`RESULT_TOO_LARGE` above it; `1..=1073741824`). |

Each `[[graphql_gateway.tables]]`: `name` (string) and `columns` (array of strings; must be non-empty unless `expose_all_columns = true`).

---

## Traffic Mirror (`[mirror]`)

Continuously mirror a sampled share of live (simple-query) writes to a secondary
backend, off the client hot path. Disabled by default; the on-ramp to a PG→Nano
migration mirror.

```toml
[mirror]
enabled = true
sample_rate = 1.0
writes_only = true
queue_size = 10000
backend_host = "127.0.0.1"
backend_port = 5432
backend_user = "postgres"
# backend_password = "..."
# backend_database = "app"
# source_host / source_port / source_user / source_password / source_database
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | bool | `false` | Mirror eligible statements to the secondary. |
| `sample_rate` | f64 | `1.0` | Fraction of eligible statements to mirror (`0.0`–`1.0`). |
| `writes_only` | bool | `true` | Mirror only write/DDL statements; `false` mirrors all simple queries. |
| `queue_size` | usize | `10000` | Bounded queue depth; when full, statements are dropped (and counted) rather than blocking. |
| `backend_host` | string | `"127.0.0.1"` | Mirror-target host. |
| `backend_port` | u16 | `5432` | Mirror-target port. |
| `backend_user` | string | `"postgres"` | Mirror-target user. |
| `backend_password` | string | *(none)* | Mirror-target password. |
| `backend_database` | string | *(none)* | Mirror-target database. |
| `source_host` / `source_port` / `source_user` / `source_password` / `source_database` | — | localhost / `5432` / `postgres` / none / none | Source (primary) connection used by `POST /api/migration/snapshot` to bootstrap the secondary. |

**Limits.** The mirror does not take every write. Those that it left out are counted in `unmirrored`,
and `migration_ready` stays false while that is above 0. The count is not complete either: compare the
data on both sides before a cutover.

- Statements of the extended protocol, such as the prepared statements that most drivers send, are
  not mirrored. Their writes are counted.
- With `writes_only = true` the first word decides whether a statement is a write. `MERGE`, `CALL`,
  `DO`, `COPY ... FROM`, `WITH ... INSERT` and any write behind a comment are left out and counted.
- Writes through the HTTP `/sql`, GraphQL and MCP gateways, and those of a function that a `SELECT`
  calls, are neither mirrored nor counted.
- One connection to the target runs the statements of all sessions. A `BEGIN`, `ROLLBACK` or `SET` of
  one session therefore acts on the statements of the others.
- After a cutover every request goes to the target, also the next statement of a transaction that is
  open on the old primary. Stop the writers before the cutover.
- The mirror's connections do not use TLS.

---

## Edge / Geo Proxy (`[edge]`)

Two-region result caching. A `home`-role proxy is authoritative (routes writes, caches
reads, broadcasts SSE invalidations); an `edge`-role proxy serves reads from a local
cache and forwards misses/writes to the home. Disabled by default. Parsed on every
build, but `enabled = true` requires the `edge-proxy` compile-time feature (validation
rejects it otherwise).

**Reconnect cursors** acknowledge applied invalidations, not the replay tail
advertised by a warm resume marker. New homes sequence real events from one;
zero remains reserved for legacy and hello frames. The boot identity uses UUID
entropy within the existing u64 cursor format, rather than wall-clock time. A
split id/data event is not
acknowledged until its complete payload is validated and applied. Malformed
payloads, oversized lines or multiline events, or lost framing retire the local
cache and reconnect without advancing
that event's cursor. Legacy unsequenced events remain supported; they do not
advance a checkpoint. These rules do not fence a backend write that may commit
after a transport fault.

```toml
[edge]
enabled = true
role = "edge"                       # "home" (default) or "edge"
home_url = "https://home-proxy:9090"  # edge: home admin base URL
auth_token = "${EDGE_HOME_TOKEN}"     # edge: home admin bearer
allow_insecure_home_url = false
default_ttl_secs = 60
max_entries = 10000
max_total_bytes = 268435456
max_edges = 32
liveness_window_secs = 120
subscribe_gc_secs = 30
region = "eu-west"
edge_id = "edge-a"
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | bool | `false` | Master switch; requires the `edge-proxy` feature to enable. |
| `role` | string | `"home"` | `home` (authoritative) or `edge` (cache-first). |
| `home_url` | string | `""` | *(edge)* Home proxy admin base URL the edge subscribes to. Required for `role = "edge"`. |
| `auth_token` | string | `""` | *(edge)* Home admin bearer for the invalidation subscription. When set, `home_url` must be `https://` unless `allow_insecure_home_url = true`. |
| `allow_insecure_home_url` | bool | `false` | *(edge)* Allow presenting `auth_token` to a plain-http `home_url` (private links only). |
| `default_ttl_secs` | u64 | `60` | Default TTL for cache entries when the home supplies none. Must be ≥ 1 when edge is enabled. A shorter `[[cache.tables]] ttl_secs` of a table the read names caps it ([Exclusions and per-table TTL](#exclusions-and-per-table-ttl)). |
| `max_entries` | usize | `10000` | Cache entries before LRU eviction. |
| `max_total_bytes` | usize | `268435456` | Aggregate retained-payload budget (C-01): response bodies plus per-entry overhead. On insert the cache evicts LRU entries until the retained payload fits. `0` disables the budget (entry count x per-entry ceiling then bounds memory). |
| `max_edges` | usize | `32` | *(home)* Maximum simultaneously-registered edges. |
| `liveness_window_secs` | u64 | `120` | *(home)* Edges not seen within this window are GC-pruned. Keep comfortably above ~45s. Must be ≥ 1 when edge is enabled. |
| `subscribe_gc_secs` | u64 | `30` | *(home)* Registry GC sweep cadence. Must be ≥ 1 when edge is enabled. |
| `region` | string | `""` | *(edge)* Region label reported when subscribing. |
| `edge_id` | string | `""` | *(edge)* Stable registration id (empty → `edge-<pid>`). |

An `edge`-role proxy also requires at least one `[[nodes]]` entry pointing at the home's
PG-wire listener (its data plane), and cannot be combined with `[cache] enabled = true`
(the query-result cache does not receive edge invalidations).

A write through the home invalidates the edge entries of the tables its text names (the
query cache's table extraction, [C-02](#query-cache-cache)), or every entry when its
scope is unknown: DDL, `REFRESH MATERIALIZED VIEW`, `COMMENT`, `SECURITY LABEL`,
`IMPORT FOREIGN SCHEMA`, `REASSIGN OWNED`, `EXECUTE`, `CALL` and `DO` (a view, a function
or a `TRUNCATE … CASCADE` changes reads its text does not name), a `MERGE` other than
`MERGE INTO`, an `INSERT` without `INTO`, a write naming a quoted identifier or a name
with a `$` or a non-ASCII character where a table name is read (or a `U&"…"` one
anywhere) or a quoted literal where the name of a table it may write is read (a literal
after the `FROM` of an `UPDATE`, of a subquery or of a function in a write without a
`DELETE`, after `COPY t FROM`, or after `IS DISTINCT FROM` names no written table:
`COPY kv FROM '/tmp/kv.csv'` flushes `kv` on `[edge]`, while the query cache
invalidates everything on any `COPY`; after a `DELETE` any `FROM` counts, since
`DELETE x FROM 'kv'` deletes from `kv`), backend-ambiguous text and a string of more than one statement holding a write
or a statement not known to change no rows. Such a string is read one statement at a
time, split where the proxy's lexer finds a `;` outside literals, quoted identifiers and
comments: a string of reads (`SELECT`, `VALUES`, `TABLE`, `SHOW`, a `WITH` without a
data-modifying verb, an `EXPLAIN` without `ANALYZE`) and bare `BEGIN`, `START`,
`SAVEPOINT`, `RELEASE` and `ROLLBACK` alone (`SELECT a FROM t1; SELECT b FROM t2`)
invalidates nothing; any other statement in it (`REFRESH MATERIALIZED VIEW a;
REFRESH MATERIALIZED VIEW b`, a `LOCK`) flushes every entry, and so does a string the
backends may split differently (a `;` inside backend-ambiguous text). A string the lexer
finds one statement in is read as that statement, however many `;` its literals and
quoted identifiers hold (`COPY t TO STDOUT (DELIMITER ';')` and `NOTIFY c, 'a;b'`
invalidate nothing). An
`EXPLAIN ANALYZE`, which runs the statement it explains, invalidates the tables its text
names. A
simple-protocol statement is read from its first word past its leading comments
(`/* job */ UPDATE …` and `MERGE INTO … USING …` are writes), and one whose leading
comment the backends end in different places, or whose first word holds a non-ASCII
character other than a space (HeliosDB-Lite reads `ınsert` as `INSERT`), counts as a
write of unknown scope (so does a data-modifying CTE verb HeliosDB-Lite reads upper-cased
the Unicode way). A `WITH` statement is a write when a word outside its literals, quoted
identifiers and comments is `INSERT`, `UPDATE`, `DELETE` or `MERGE`:
`WITH r AS (SELECT … WHERE op = 'delete') SELECT …` is a read.

---

## Branch Databases (`[branch]`)

Provisions PostgreSQL branch databases through the proxy with
`CREATE DATABASE <branch> TEMPLATE <base>` (and `DROP DATABASE` for removal). Disabled by
default.

**PostgreSQL semantics.** `TEMPLATE` makes a full copy of the base database, so it is
not instant: creation time and disk use grow with the template's size. PostgreSQL
refuses the copy while any other session is connected to the base database, so keep
the base idle (no open connections) when creating a branch. Once created, a branch is
an ordinary database: clients connect to it by database name.

**HeliosDB-Nano.** When `route_mode = "nano"` or connecting to `[branch]` detects a
HeliosDB-Nano backend (`hdb_*` startup parameters or `HeliosDB` in `server_version`),
MCP `branch_*` sandbox tools (`branch_create`, `branch_list`, `branch_switch`,
`branch_drop`) and `/api/branch` translate operations natively: `CREATE DATABASE BRANCH
<name> FROM <parent>` (resolving omitted `base` or `base_database` to `base_branch`,
default `"main"`, while keeping explicit `<db>@<parent>` parents), `SHOW BRANCHES`
filtered to `Active` branches, `<base>@<branch>` session routing, and `DROP DATABASE
BRANCH IF EXISTS <name>` (protecting `"main"` and `base_branch`). Clients can also
connect directly using `database=<db>@<branch>`; pooling, query cache, and
transaction-replay re-homing all key on `database`, keeping each branch isolated and
subject to `[[hba]]` rules as described in
[Authentication (`[auth]`) and HBA Rules](#authentication-auth-and-hba-rules-hba).

```toml
[branch]
enabled = true
backend_host = "127.0.0.1"
backend_port = 5432
admin_user = "postgres"          # a role with CREATEDB
admin_password = "${PGPASSWORD}"
admin_database = "postgres"      # maintenance DB for CREATE/DROP DATABASE
base_database = "postgres"       # default template when a request omits `base`
base_branch = "main"             # default parent branch on HeliosDB-Nano backends
route_enabled = false            # let branch= hints / route plugins move sessions
route_mode = "database"          # "database" (PostgreSQL) or "nano" (<base>@<name>)
route_allow = []                 # branch names sessions may move to; empty = any
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | bool | `false` | Enable branch-database provisioning. |
| `backend_host` | string | `"127.0.0.1"` | Backend host. |
| `backend_port` | u16 | `5432` | Backend port. |
| `admin_user` | string | `"postgres"` | Role with CREATEDB privilege. |
| `admin_password` | string | *(none)* | Password for `admin_user`. |
| `admin_database` | string | `"postgres"` | Maintenance database to issue CREATE/DROP DATABASE against. |
| `base_database` | string | `"postgres"` | Default template database when a PostgreSQL branch request omits `base`. |
| `base_branch` | string | `"main"` | Default parent branch when creating branches on HeliosDB-Nano (used when `base` is omitted or equals `base_database`; also protected from deletion). |
| `route_enabled` | bool | `false` | Let a `/*helios:branch=<name>*/` routing hint or a route plugin's `branch` answer move a session to a branch (below). Off: such a statement is refused with `42000`, never run on the session's own database. Independent of `enabled`. |
| `route_mode` | string | `"database"` | How a branch name becomes the database the session connects to: `"database"` (PostgreSQL: the database of that name) or `"nano"` (HeliosDB-Nano: `<base>@<name>`, `<base>` being the database the session started on, without its own `@` part). Also hints MCP/`/api/branch` provisioning to use Nano branch DDL when backends are not yet inspected. |
| `route_allow` | list of strings | `[]` | Branch names a session may be moved to (`42501` otherwise); empty: any valid name (letters, digits and `_`, not starting with a digit, at most 63; `42602` otherwise). It also names databases that the MCP branch tools may use and drop although the proxy did not create them; when it is set, they accept only these names. |

### Branch routing

With `route_enabled`, a `branch=<name>` routing hint (`[routing_hints]`) or a route
plugin's answer `{"action": "branch", "target": "<name>"}` moves the session to that
branch before the statement runs, on either protocol, and the session stays there: its
later statements run on the branch until another branch request. `branch=` with no
name moves it back to the database it started on. A hint wins over the plugin.

Moving changes the session's `database` and gives it new backend connections, so it
is done only where nothing of the session lives on its current ones; otherwise the
statement is refused and runs nowhere:

- at a request boundary, outside a transaction block and with no extended-protocol
  cycle open (`25001`);
- while the session holds none of the state a connection to another database would
  lack — temporary tables, views or sequences, a cursor `WITH HOLD`, statements prepared
  with SQL `PREPARE`, `LISTEN`, session-level advisory locks, session settings (`SET`)
  — (`0A000`, naming what it holds; `DISCARD ALL` clears them). Protocol-level prepared
  statements are fine: the proxy prepares them again on the new connection.
- the `[[hba]]` rules must admit the session's user to the new database (`28000`).

The session's per-connection result cache is dropped at a move; the shared tiers key
on the database. Moves are counted in `heliosdb_proxy_branch_moves_total` and logged.
On PostgreSQL the backend must be able to log the session in to the branch database:
with pass-through authentication the client's credentials are not available again, so
use `[auth] mode = "scram"` with an `auth_file`, or backends that trust the proxy.

---

## Intelligent Sharding (`[sharding]`) and Fleet Coordination (`[fleet]`)

- `[sharding]` enables key/hash routing (`hdb_slot_v1`, `pg_hash`, `list`, `range`, `schema`, `tenant`), Extended `Parse`/`Bind` extraction, automatic `key_columns` `family = "auto"` type inference, `[[sharding.tables]] columns` / `CREATE TABLE` / lazy `LIMIT 0` column resolution for columnless `INSERT` & `COPY FROM STDIN`, `SET`/`SHOW`/`RESET helios.tenant` session read/write pinning, colocation & fail-closed `keyless_write = "refuse"`, `EXPLAIN SHARD`, parallel scatter-gather merging (`max_merge_memory_bytes`, `partial_results = "fail"|"warn"`), multi-row `INSERT` & `COPY FROM STDIN` splitting, durable `fsync` Two-Phase Commit (`two_phase_commit`, `two_phase_commit_mode = "auto"|"off"|"on"`, `two_phase_journal_dir`), dedicated writer-thread group commit and runtime compaction (table below, since `4.1.0`), per-shard `replicas` read offload (`[load_balancer] read_write_split = true`), and slot-range live handovers. Ready-to-edit starter profiles live under `config/profiles/{dedicated-pg,colocated-nano,sharded,direct-sessions}.toml`. See [docs/sharding.md](sharding.md).

### 2PC journal group-commit & compaction keys (`[sharding]`, since `4.1.0`)

| Key | Type | Default | Validation / Description |
|-----|------|---------|--------------------------|
| `group_commit_enabled` | bool | `true` | Batch concurrent `Preparing` / `Committing` durability flushes through a dedicated `"hdb-2pc-journal"` writer thread. |
| `group_commit_max_batch` | usize | `64` | Maximum durable records coalesced into one `fsync` batch (`>= 1`; `1` forces strict 1:1 per-record flush parity). |
| `group_commit_delay_us` | u64 | `250` | Optional coalescing window in microseconds when a batch is below `group_commit_max_batch` (`<= 50000`). |
| `group_commit_queue_capacity` | usize | `1024` | Bounded queue capacity for the writer thread (`>= 1`); overflow fails closed before any shard prepares. |
| `end_record_flush_ms` | u64 | `250` | Maximum idle delay in milliseconds before flushing piggybacked `Completed` / `RolledBack` end records (`<= 10000`; `0` flushes immediately). |
| `journal_compact_threshold_bytes` | u64 | `16777216` | Byte threshold (`16 MiB`) for writer-serialized atomic runtime compaction of `hdb_2pc_coordinator.log` (`0` disables runtime compaction; startup compaction remains active). |
- `[fleet]` connects several proxies in front of the same databases: they authenticate each other with a shared secret (HMAC-SHA256), pass on cache invalidations, and vote before one of them promotes a standby. Its secret also signs `helios.resume_token` causal tokens; `[lag_routing] causal_token_secret` is used for them only when no fleet secret is set. See [docs/fleet-and-ha.md](fleet-and-ha.md) for this, the `heliosdb-proxy cluster` command and `/api/upgrade*`.

### Fleet keys

```toml
[fleet]
enabled = true
node_id = "proxy-1"
peers = ["http://10.0.0.12:9090", "http://10.0.0.13:9090"]
secret_file = "/etc/heliosproxy/fleet.secret"
quorum_promote = true
fanout_timeout_ms = 1500
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | bool | `false` | Master switch. Needs a secret. |
| `node_id` | string | `proxy-<admin_address>` | Name of this proxy in the fleet. Read at startup. |
| `peers` | list of URLs | `[]` | Admin API base URLs of the **other** proxies, `http://` or `https://`. |
| `secret` / `secret_file` | string / path | *(none)* | Secret all proxies of the fleet share, in the file or in a file of its own. One of them is required with `enabled = true`; `secret` wins when both are set. |
| `quorum_promote` | bool | `true` | With `[auto_promote]` and at least one peer: ask the peers and promote only with the votes of a majority. This does not make several promoting proxies safe, see [Automatic promotion](#automatic-promotion-auto_promote). |
| `fanout_timeout_ms` | u64 | `1500` | Longest wait for the answer of a peer. ≥ 1; a value below 100 counts as 100. Read at startup. |
| `session_migrate_enabled` | bool | `false` | **Experimental.** Tell the peers which sessions this proxy had when it is drained with SIGUSR2 (below). Read at startup. |
| `session_migrate_max_sessions` | usize | `10000` | Most own sessions recorded, and separately most sessions of peers kept. ≥ 1 with `session_migrate_enabled = true`. Read at startup. |
| `session_migrate_temp_tables` | bool | `false` | Reserved. It has no effect today, because the proxy records no temporary tables for this. Read at startup. |
| `session_migrate_token_ttl_secs` | u64 | `300` | How long a peer keeps an entry it received, and the greatest age of an entry it accepts. ≥ 1 with `session_migrate_enabled = true`. Follows a SIGHUP. |

**What `session_migrate_enabled` does.** When the proxy is drained with SIGUSR2, it sends the
identity, tracked `guc_statements`, and `min_lsn` of each open session to its `peers`, which
keep it until `session_migrate_token_ttl_secs` has passed. Since `4.1.0`, a client that
reconnects and presents a `helios.resume_token` containing the matching `session_id` (verified
against `user` and `database`) restores `required_min_lsn` and replays `guc_statements` once
(single-use; mismatched claims leave the legitimate entry intact). `session_migrate_temp_tables`
remains reserved (temporary tables and open transactions are not migrated). A drain by SIGTERM
or SIGINT sends nothing.
`GET /api/fleet/status` shows the number of entries as `session_migrate_sessions`.

The entries are sent once, while the drain runs. A peer that refuses one, or does not answer
within `fanout_timeout_ms`, gets no more of them. When its last client has left, the old
process waits at most that long for the rest. A SIGHUP that sets `enabled = false` ends the
exchange; one that sets it to `true` does not start it, that needs a restart.

---

## Open Agent Data Standards (`[oads]`)

Switches on the proxy's hooks for the Open Agent Data Standards and attaches its built-in
reference engines to PostgreSQL-wire sessions, the HTTP SQL gateway and the MCP gateway. Off by
default. It needs the `oads` cargo feature, which is not part of `all-features`; the prebuilt
binaries and images have it since 3.5.0. The section is read at startup only: **every key
needs a restart**.

```toml
[oads]
enabled = true
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | bool | `false` | Attach the hooks and the built-in engines. `GET /v1/oads/standards` on the HTTP SQL gateway then lists the standards and those the proxy has engines for. |
| `spec_version` | string | `"0.1"` | Written to the startup log. It changes nothing else. |
| `emit_headers` | bool | `true` | **Accepted, not applied.** |
| `strict_headers` | bool | `false` | **Accepted, not applied.** |
| `enabled_standards` | list of strings | `[]` | **Accepted, not applied**: all built-in engines are attached. |

The engine behind `/v1/proposals` on the HTTP SQL gateway keeps records only. It opens no
branch, it answers the `prove` step of a proposal that has guards with HTTP 501, because it
cannot evaluate them, and promoting a proposal changes no data.

With `enabled = true`, startup logs a warning when one of the three keys that are not applied
differs from its default. The engines sign with the secret in the environment variable
`OADS_SIGNING_SECRET`. Set it to the same value on all proxies and for every start; without
it, each start uses a new random secret.

---

## Configuration Validation

At startup the proxy validates the loaded config and refuses to start if:

1. No backend nodes are configured.
2. No node has `role = "primary"`.
3. `pool.max_connections < pool.min_connections`.
4. `health.check_interval_secs = 0`.
5. `admin_address` is non-loopback but `admin_token` is unset and
   `admin_allow_insecure = false` (see [Admin API Security](#admin-api-security)).
6. `edge.enabled = true` without the `edge-proxy` feature, or an `edge` role missing its
   `home_url`, or its zero-value timing knobs, or combined with `[cache]`.
7. An `[ha]` section is present (even with `strict_config = false`), or
   `[schema_routing] analytics_node` names no `[[nodes]]` entry.
8. A key is out of its documented range (for example `[cache] proof_ttl_ms` above
   300000, `[admin] stats_max_items = 0`, `[rate_limit] window_secs = 0`), or
   `[mcp] memory_enabled = true` without a `[[mcp.principals]]` entry.

The list is not exhaustive: each section's table names the bounds its keys are checked
against.

Invalid configurations produce a descriptive error and a non-zero exit code. Unknown
keys are **warned**, not rejected (see
[Unknown Keys](#unknown-keys-are-warned-not-rejected-by-default)).

`heliosdb-proxy check` also reports an enabled section whose cargo feature is not compiled
into the binary, and `strict_config = true` makes that a startup error. Without
`strict_config` most of these sections then simply have no effect.

### Building the configuration in Rust code

Programs that use the crate as a library can build `ProxyConfig` and its section structs
directly. End such a struct literal with `..Default::default()`: a release can add fields.
3.5.0 added `observability` and `runtime` to `ProxyConfig`, and the four `session_migrate_*`
fields to `FleetConfig`.

---

## Complete Example

Ready-to-use examples live in `config/proxy.example.toml`, `config/proxy.full.toml`,
`config/proxy.postgres.toml`, and the working `scripts/regress/*.toml` files.

```toml
# HeliosProxy configuration example.

listen_address = "0.0.0.0:6432"
admin_address  = "127.0.0.1:9090"
# admin_token  = "${ADMIN_TOKEN}"
tr_enabled     = true
tr_mode        = "session"
write_timeout_secs = 30

[pool_mode]
mode = "transaction"
max_pool_size = 100
prepared_statement_mode = "track"
skip_clean_reset = true

[pool]
min_connections = 5
max_connections = 100
idle_timeout_secs = 300
max_lifetime_secs = 1800
acquire_timeout_secs = 30
test_on_acquire = true

[load_balancer]
read_strategy = "least_connections"
read_write_split = true
latency_threshold_ms = 50

[health]
check_interval_secs = 5
check_timeout_secs = 3
failure_threshold = 3
success_threshold = 2
check_query = "SELECT 1"

[[nodes]]
host = "db-primary.internal"
port = 5432
role = "primary"
weight = 100
enabled = true
name = "primary"

[[nodes]]
host = "db-standby-1.internal"
port = 5432
role = "standby"
weight = 100
enabled = true
name = "standby-1"

[tls]
enabled = false
cert_path = "/etc/heliosproxy/server.crt"
key_path = "/etc/heliosproxy/server.key"
require_client_cert = false
```

---

## See Also

- [Architecture](architecture.md)
- [Feature Flags](feature-flags.md)
- [Admin API Reference](admin-api.md)


## Transaction Replay: the re-executable read subset (TR-03)

`tr_mode = select` and `transaction` re-execute an interrupted statement on the
replacement backend only when its outcome on the failed backend cannot have had a
side effect. The proxy decides lexically, without a catalog round trip:

- Statement shape: `SELECT`, `VALUES`, `TABLE`, `SHOW`, `EXPLAIN` (without
  `ANALYZE`), `COPY … TO`, or a `WITH` whose CTEs contain no `INSERT`/`UPDATE`/
  `DELETE`/`MERGE`.
- No `INTO` (creates a table).
- Every call-shaped token — an identifier followed by `(` outside strings,
  quoted identifiers, dollar quotes and comments — must be
  explicitly listed in `tr_read_functions`. Builtin-looking names do not prove
  which schema or overload will execute. Names apply across schema qualifications
  and overloads, so the operator must vouch for every reachable definition.
  Comments between the name and `(` do not hide a call. Parenthesized SQL forms
  are conservatively treated as call-shaped too; without explicit trust they
  execute normally but are not retried on an uncertain outcome.
- A call through a quoted identifier (`"MyFn"(...)`) is never eligible: its
  case is opaque to the policy.

Everything else — user-defined functions, `nextval`/`setval`/`currval`/`lastval`,
`pg_notify`, `set_config`, `pg_advisory_*`, `txid_current`, `setseed`, large-object
and replication functions — makes the statement opaque: on an unknown outcome the
client receives SQLSTATE `08007` and the proxy does not run it again. Inside an
explicit transaction an opaque statement also marks the transaction as containing
a possible write, so `select` mode will not replay it. Nondeterministic but
side-effect-free calls may be explicitly trusted because an unknown-outcome
autocommit read published nothing to the client before the fault.

### Session state across a failover (TR-04)

`SET`/`RESET` issued through the simple query protocol, or alone through the extended
protocol outside a transaction, are tracked per session and replayed, in order, onto the
replacement backend when the session re-homes. The
tracking is transactional, mirroring PostgreSQL: a `SET` inside an explicit
transaction takes effect for restore only when that transaction commits; `ROLLBACK`
discards it; `ROLLBACK TO SAVEPOINT` discards the `SET`s made after the savepoint
(`RELEASE` keeps them); `RESET name`, `RESET ALL` and `DISCARD ALL` inside a
transaction are likewise deferred until commit. `SET LOCAL`, `SET TRANSACTION` and
`SET CONSTRAINTS` are transaction-scoped and never tracked. Variables are identified
by name (`SET TIME ZONE` is `timezone`, `SET SCHEMA` is `search_path`, `SET NAMES`
is `client_encoding`), so repeated `SET`s of one variable cost one slot; the role and the
session authorization always fit, because `RESET ALL` keeps them (as in PostgreSQL) while
`DISCARD ALL` resets them. Extended-protocol `SET`s are tracked as described under
[Transaction Replay Modes](#transaction-replay-modes-tr_mode). SQL `PREPARE`d statements,
temporary tables, `WITH HOLD` cursors, `LISTEN` and session-level advisory locks are not
restored: a session holding them is ended with `08006` at a failover. `[tr]` can restore some
temporary tables and cursors, see
[Temporary tables and cursors after a failover](#temporary-tables-and-cursors-after-a-failover-tr).

### Replay verification and the recovery deadline (TR-06)

While a transaction is recorded for `tr_mode = transaction` replay, the proxy hashes
each statement's response frames (`RowDescription`, `DataRow`, the rows of a `COPY ... TO
STDOUT`, `CommandComplete`, `EmptyQueryResponse`) up to `tr_max_observation_bytes`. That
includes the results of statements sent in one request with the `BEGIN`, as many drivers do,
and the output of a `Flush`. When the transaction is replayed on the replacement backend,
each response is hashed the same way; if any
digest differs — the data the client already saw is not what the new backend would
have returned — the replay is rolled back and the client receives `40001` for the
interrupted statement. Transactions opened at `SERIALIZABLE` or `REPEATABLE READ`
(explicitly, or through `default_transaction_isolation`) are never replayed: a
replay cannot reproduce the old snapshot.

One deadline, `write_timeout_secs`, bounds the whole recovery: waiting for a
healthy primary, connecting and authenticating, restoring session `SET`s, replaying
the transaction and re-executing the interrupted statement.

### Legacy function-call protocol

PostgreSQL's legacy `FunctionCall` message (the fastpath interface) executes a
function by OID with binary arguments and no SQL text. libpq's `lo_*` client
functions, JDBC's `LargeObject` API and `pg_dump` of large objects use it. The
top-level key `function_call` selects what HeliosProxy forwards:

| `function_call` | Forwarded | Everything else |
|-----------------|-----------|-----------------|
| `"large-objects"` (default) | PostgreSQL's built-in large-object functions, by their fixed catalog OIDs: `lo_open` (952), `lo_close` (953), `loread` (954), `lowrite` (955), `lo_lseek` (956), `lo_creat` (957), `lo_tell` (958), `lo_unlink` (964), `lo_create` (715), `lo_truncate` (1004), `lo_lseek64` (3170), `lo_tell64` (3171), `lo_truncate64` (3172) | refused, `0A000` |
| `"any"` | every function OID | — |
| `"refuse"` | nothing | refused, `0A000` |

A forwarded call is a request like a simple query:

- It takes the tenant's active-query permit (or is refused `53300` at the cap), is
  counted by the rate limiter and stopped by an open circuit, and always runs on
  the primary, on the session's transaction connection inside a transaction.
- It has no SQL text. Plugins, `[query_rewrite]` rules, `[multi_tenancy]` row
  filters, anomaly detection, analytics and the traffic mirror never see it.
  Deployments that rely on those for every statement set `function_call = "refuse"`.
- A transaction that ran one is not replayed after a failover (`tr_mode =
  "select"` / `"transaction"`): the client gets `57P01` or `08007` and rolls back.
  A call interrupted outside a transaction is re-run only when it provably never
  reached the backend. A journaled transaction that ran a call which writes
  (`lowrite`, `lo_creat`, `lo_create`, `lo_unlink`, `lo_truncate`,
  `lo_truncate64`, or any function under `"any"`) is marked incomplete, so
  `POST /api/replay` refuses it.
- Large-object functions change no setting, take no session-level lock and touch
  no user table, so the result caches, read offload and connection pooling treat
  the session as before the call.
- Under `"any"` the proxy cannot know what the function did. Each call retires
  every cached result (query cache and edge cache), keeps the session's reads on
  the primary, marks its backend connection for a full reset when it is parked,
  and, under `max_active_queries_per_tenant`, counts as holding a session-level
  lock: the session keeps its permit and its connection until
  `pg_advisory_unlock_all()` (or its end).

A refused call is answered with `0A000` and ReadyForQuery carrying the session's
current transaction status; the session continues. A `FunctionCall` whose body is
malformed, an unknown frontend tag and a backend-only message from a client
terminate the session with `08P01`: a terminal refusal closes the connection and
lets the backend roll back any uncommitted work, and never sends a synthetic
ReadyForQuery. The OIDs above are PostgreSQL's; a backend that numbers its
functions differently needs `"any"`.

### Admin Database Vitals (`[admin.db_vitals]`)

`GET /api/db/vitals` (used by `heliosdb-proxy top`) opens zero backend connections
unless polled and caches each sweep for `cache_ttl_ms` behind a single-flight lock.
Credentials default to `[health]` -> `[topology]` -> `[schema_routing]` -> `[http_gateway]`:

```toml
[admin]
stats_max_items = 1000

[admin.db_vitals]
enabled = true
cache_ttl_ms = 1000     # minimum 100 ms
query_timeout_ms = 1500 # minimum 100 ms
# user = "monitor"
# password = "${MONITOR_PASSWORD}"
# database = "postgres"
```
