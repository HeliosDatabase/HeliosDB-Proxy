# HeliosDB Proxy

HeliosProxy (`heliosdb-proxy`, Rust 2021, MSRV 1.86) is a PostgreSQL-wire-protocol
connection router: pooling (session/transaction/statement), automatic failover with
transaction replay, lag-aware query routing, caching, auth proxy, rate limiting, WASM
plugins, GraphQL/HTTP/MCP gateways. Works against PostgreSQL, HeliosDB-Lite/Nano/Full,
and any PG-wire backend. Repo conventions live in `AGENTS.md` — read it; this file adds
the mandatory quality gates and does not duplicate it. Where `AGENTS.md` conflicts
with this file, `Cargo.toml`, or `.github/workflows/ci.yml`, those win.

## Build & Test

- Build: `cargo build` (default = `pool-modes`); full: `cargo build --features all-features`
- Full test suite: `cargo test --features all-features`
- CI feature matrix (all must pass): `cargo test`, `cargo test --features ha-tr`,
  `cargo test --features all-features`, `cargo test --features all-features,postgres-topology`
- Backend-dependent integration tests (need a live PG/Nano, see `.github/workflows/ci.yml` env vars):
  `cargo test --test integration --features all-features,postgres-topology -- --include-ignored`
- Live regression battery: `BK=pg scripts/regress/run.sh <proxy-binary>` (or `BK=nano`).
  Needs Docker for the psql/pgbench client tooling AND an already-running backend — the
  script does not start one (BK=pg expects PG 18.4 at `127.0.0.1:25433`, user `bench`;
  BK=nano expects Nano at `100.64.0.2:54320`). `REGRESS_BACKEND=host:port:user:password:db`
  points it at a disposable backend instead (e.g. a host-network `postgres:18.4-bookworm`
  container you start and remove yourself)
- MSRV: `cargo check --locked --features msrv-features` on Rust 1.86

## Quality Gates (mandatory — every change must pass ALL before commit/merge)

1. **Full test suite passes**: `cargo test --features all-features` (plus the CI feature
   matrix above for changes touching feature-gated code). No skipped/`#[ignore]`d tests
   without a written justification in the commit message.
2. **No regression**: any behavior change must keep all existing tests green; add tests for
   every new code path (`#[cfg(test)]` unit tests next to the code; `tests/integration/` when
   behavior crosses network/backend/process boundaries).
3. **Benchmarks**: `cargo bench --features all-features` (Criterion: `benches/pooling.rs`,
   `benches/protocol.rs`, `benches/relay.rs`, `benches/routing.rs`; CI only compile-checks
   with `--no-run`). All available benchmarks must be non-negative vs the recorded
   baseline, and CUMULATIVE performance degradation across a work session must stay under
   3% vs baseline. Criterion baselines are recorded in
   `benches/BASELINE.md` (bench name, metric, value, date, host,
   features, commit; entries through 2026-09-21) — add a new entry there when a change
   introduces a benchable code path with no prior baseline. The gate tool is
   `scripts/bench-gate.sh <baseline-tree> <candidate-tree> <label>`: 3 interleaved rounds
   against a separate baseline worktree (e.g. `Proxy-base-1.8.0`, each tree with its own
   `CARGO_TARGET_DIR`); FAILs on a cumulative mean regression over `BUDGET_PCT` (default 3),
   a separated regression over `SEP_PCT` (default 2), or a benchmark case removed from the
   candidate; it is INVALID (exit 2) when any declared case is missing, malformed or stale
   in any round, when outputs for the label already exist (labels are single-use per tree),
   or when the executables that ran are not the ones built. Cases only the candidate
   declares are reported as NEW (add a BASELINE.md entry). `bench-gate.json` / the summary
   classify each bench executable pair by function body (`scripts/bench-gate-fde.py`):
   `body-identical` means only placement changed (layout class), `code-changed` means a
   function body differs. **Second-build confirmation** (owner decision 2026-11-17,
   `CONFIRM=1` by default, `scripts/bench-gate-confirm.py`): when the primary comparison
   fails only on separated regressions, those on body-identical executables are reported,
   not failing, and those on changed code are re-measured on a second, independent build
   of both trees (`CONFIRM_TARGET`, default `<tree>/target-confirm`) over the same
   interleaved rounds; one fails the gate only if it is again separated and slower there.
   **Per-function check** (owner decision 2026-11-19, `HOT_CHECK=1` by default,
   `scripts/bench-gate-hot.py`): each case that reproduced is then run alone in both
   primary executables under a cycles sampler (`perf_event_open`, user space only); when
   at most `HOT_MAX_CHANGED_PCT` (default 0.5) of its samples in either build fall in a
   function whose body the other build does not hold, the case is `function-identical`
   (the executable changed elsewhere) and is reported, not failing. A case that runs
   changed code, or that the sampler could not classify, still fails.
   The mean budget, removed cases and INVALID runs are final as before. The final verdict
   is `bench-gate-final.json` (and the summary's last lines); every reproduced regression
   must still be attributed by the reviewer. Comparator tests:
   `python3 scripts/tests/bench_gate_compare_test.py`,
   `python3 scripts/tests/bench_gate_confirm_test.py`,
   `python3 scripts/tests/bench_gate_hot_test.py`,
   `python3 scripts/tests/bench_gate_paired_test.py`,
   `python3 scripts/tests/compare_usertp_test.py`. The
   proxy-path scalability harness is `scripts/regress/bench-scalability.sh
   <proxy-binary>` (Dockerized pgbench against an already-running PG 18.4 backend at
   `127.0.0.1:25433`; heavy — see Resource Constraints); its evidence
   baseline tables live in `docs/perf-2026-07/README.md` and are re-measured back-to-back
   with the candidate, never compared across days.
   **User-path gate (mandatory for write-path changes and releases)**: Criterion runs one
   task per lock and cannot see scheduler convoys under concurrent write load — on
   2026-09-21 it passed a TR-07 candidate at +2.97% while the live-backend user-path harness
   showed -40% committed TPS at 16 clients (async-lock convoy, fixed in 8f412dc). For any
   change touching the `src/server/` relay paths (`relay.rs`, `client.rs`,
   `journal_hooks.rs`, `backend_conn.rs`), `src/journal_capture.rs`,
   `src/transaction_journal.rs`, or `src/pool/`, and before every release, run
   `scripts/perf-gate-userpath.sh <base-binary> <candidate-binary> <label>`. It wraps
   `scripts/regress/bench-usertp.sh` for 3 interleaved base/candidate passes
   (`CLIENTS="16 64" DUR=12 PGOPTIONS="-c synchronous_commit=off" MODES="session transaction"`)
   and gates on `scripts/regress/compare-usertp.py`. **Exit 1**: a proxy-mode cell, reads
   included, is more than `BUDGET_PCT` (default 3) worse in TPS or p99 (medians over passes),
   or the candidate collapsed or had failed transactions in a pass. **Exit 2 = INVALID, never
   a pass**: a pass or cell is missing or malformed, a base pass collapsed, the label was used
   before, or the arms ran with different worker thread counts (`ALLOW_THREAD_MISMATCH=1` when
   that is the point of the run), protocols or backends. `GATE_SCOPE=committed_write` is the
   rule used until 3.5.0 (only `committed_write` cells decide); use it to compare with older
   records. `BK=nano` with `NANO_BACKEND_*` or `REGRESS_BACKEND=host:port:user:password:db`
   measures against HeliosDB-Nano instead of PostgreSQL 18.4. `BASE_`/`CAND_EXTRA_TOML` and
   `BASE_`/`CAND_TOKIO_WORKER_THREADS` give the arms different settings.
   `<label>-compare-summary.json` is the record: binaries (sha256, version), both
   configurations, threads and runtime variables of each arm, CPUs, load average around each
   pass, backend version. `ORDER=alternate` with an even `PASSES` runs the candidate first in
   every other pass, so neither arm always measures on the backend state the other just left
   (the default `fixed` runs the base first in every pass).
   `scripts/perf-gate-selfcheck.sh <binary> <label>` shows whether the gate can judge on this
   host and backend: identical binaries must stay within 2% in every cell, and a candidate held
   still for 5% of the time must fail on reads and on writes. Run it once per backend before a
   cycle's first gate and after a change of host or harness. Like every Docker/pgbench harness
   here both need a live PostgreSQL or Nano backend and explicit owner approval per run (see
   Resource Constraints) — record that approval in the GATE-RECORD.
4. **Lint gates** (exact CI commands):
   - `cargo fmt --check`
   - `cargo clippy --features all-features -- -D warnings` (CI also runs the matrix: default,
     `ha-tr`, `all-features,postgres-topology`)
   - `cargo check --locked --features msrv-features` (Rust 1.86)
   - No `clippy.toml` / `deny.toml` exists; do not add suppressions — fix warnings.
5. **Interface coverage**: every new or changed function/feature must be reachable through at
   least one user-facing interface below (CLI flag, `proxy.toml` parameter, PG-wire behavior,
   admin HTTP endpoint, or gateway) and be tunable — no new hardcoded magic numbers; expose
   thresholds/sizes/timeouts as config parameters or CLI flags with documented defaults.

## Interfaces

- **CLI `heliosdb-proxy`** (src/main.rs, clap):
  - Daemon flags: `-c/--config <file>`, `-l/--listen` (default `0.0.0.0:5432`),
    `--admin` (default `127.0.0.1:9090`), `--admin-token <token>`, `--admin-allow-insecure`
    (both CLI-mode only: rejected together with `--config`), `--primary <host:port>`,
    `--standby <host:port>` (repeatable), `--tr` (default true), `--log-level`, `--json-logs`
  - Subcommands:
    - `check -c/--config <file> [--strict] [--json]` (offline pre-flight validator: TOML schema,
      compiled feature availability, `[[hba]]` CIDRs, `[auth]` files/keys, `[tls]` PEM pair +
      X.509 expiry, and `[plugins]` Ed25519 artefact signatures; opens zero network sockets)
    - `install skills [--target claude|codex|both] [--symlink] [--force] [--dry-run]`
  - Signals: SIGHUP = live config reload; SIGTERM / SIGINT = shutdown drain bounded by
    `shutdown_drain_timeout_secs` (env override `HELIOS_DRAIN_TIMEOUT_SECS`): listeners
    closed (PG wire and the HTTP/MCP/GraphQL gateways), `/health/ready` 503, each
    session ended with FATAL `57P01` once nothing of it is in flight, accepted gateway
    requests answered, recovery journal flushed, exit 0; a second signal exits at once.
    SIGUSR2 = the same drain for a zero-downtime binary handoff
- **CLI `helios-plugin`** (src/bin/helios-plugin.rs, format in src/plugin_artefact.rs):
  `keygen`, `pack`, `sign`, `inspect`, `verify`, `install`, `list`, `new` (artefacts,
  Ed25519 signatures, registry install, plugin scaffold)
- **Config file** `proxy.toml` — examples in `config/proxy.minimal.toml` (smallest valid
  file: one `[[nodes]]` with `host` + `role`; every other key/section has a serde default),
  `config/proxy.example.toml`, `config/proxy.full.toml`, `config/proxy.postgres.toml`; the working configs under
  `scripts/regress/*.toml` are the most current examples. Authoritative parser:
  `ProxyConfig` in `src/config.rs`.
  Top-level keys: `listen_address`, `admin_address`, `admin_token`,
  `admin_allow_insecure`, `tr_enabled`, `tr_mode`, `tr_read_functions`, `write_timeout_secs`,
  `optimize_unnamed_parse`, `function_call`, `shutdown_drain_timeout_secs`, `strict_config`.
  Sections: `[pool]`, `[pool_mode]` (+ `multiplex_session_settings`), `[load_balancer]`, `[health]`,
  `[[nodes]]` (+ `tags`, `synchronous`, `max_connections`), `[tls]` (+ `backend_tls_mode`, `backend_ca_path`),
  `[cache]` (+ `dependency_resolution`, `single_flight`, `extended_protocol`, `logical_*`),
  `[routing_hints]` (+ `vector_fallback`), `[lag_routing]` (+ `causal_lsn`, `causal_token_secret`),
  `[rate_limit]` (+ `[rate_limit.costs]`, `[rate_limit.priority]`, `[[rate_limit.overrides]]`),
  `[circuit_breaker]` (+ `[[circuit_breaker.nodes]]`, `adaptive_*`, `trip_on_sqlstates`),
  `[limits]`, `[analytics]` (+ `[analytics.slow_query]`, `[analytics.patterns]`, `[analytics.sampling]`),
  `[anomaly]`, `[multi_tenancy]` (+ `[[multi_tenancy.tenant_settings]]`),
  `[auth]` (`mode = "passthrough"|"scram"|"jwt"|"oauth"|"api_key"|"ldap"|"cert"`, `auth_file`,
  `[[auth.role_map]]`, `tenant_binding`, `[auth.jwt]`, `[auth.oauth]`, `[auth.api_keys]`, `[auth.ldap]`, `[auth.cert]`),
  `[[hba]]`, `[query_rewrite]` (+ `[[query_rewrite.rules]]`), `[plugins]`,
  `[graphql_gateway]` (+ `[[graphql_gateway.tables]]`, `introspect`, `read_only`, `cache_enabled`, `use_proxy_auth`),
  `[schema_routing]` (+ `discover`, `route_vector`, `[[schema_routing.tables]]`, `[[schema_routing.rules]]`),
  `[mcp]` (+ `[[mcp.principals]]`, `use_proxy_auth`, `branch_tools_enabled`, `tool_cache_*`, `memory_*`),
  `[[agent_contracts]]` (+ `allow_branch_tools`), `[http_gateway]` (+ `use_proxy_auth`, `cache_enabled`),
  `[mirror]`, `[edge]`, `[branch]`, `[topology]`, `[switchover]`, `[batch]`,
  `[journal]`, `[admin]` (`stats_max_items` for `GET /api/stats`), `[auto_promote]` (opt-in, off by default).
  `[ha]` is REJECTED at startup even without `strict_config` (the proxy promotes only via the opt-in
  `[auto_promote]` section, single-proxy; otherwise an external HA manager must, and
  `[topology]` tracks it); an empty `admin_token` is a startup error.
  CAUTION: other keys `ProxyConfig` does not know, at any depth, are ignored by the parser;
  startup logs one warning per ignored key path, and `strict_config = true` (or
  `heliosdb-proxy check --strict`) makes them and enabled features not compiled into the
  build a validation error instead. Legacy `[routing.*]`, `[lag]`, `[rewriter]`, `[graphql]`,
  `[cache.l1]`-style, `[logging]`, `[metrics]`, and `[distribcache]` blocks do NOT exist in
  `ProxyConfig`; the shipped examples, embedded `.claude/skills/**/*.md` snippets, and
  `scripts/regress/*.toml` are tested to load with zero ignored keys
  (`shipped_example_configs_load`, `regress_configs_have_no_unexpected_ignored_keys`,
  `embedded_skill_toml_blocks_parse_with_zero_ignored_keys`).
- **PG-wire listener** (default `:5432`): any PostgreSQL client; routing hints via
  SQL comments, e.g. `/*helios:route=primary*/` (`/*helios:key=value,...*/`,
  `src/routing/hint_parser.rs`; requires `routing-hints` + `[routing_hints] enabled = true`),
  and in-proxy dry-run diagnostics via `EXPLAIN (HELIOS [, FORMAT TEXT|JSON]) <sql>`
  (`src/server/explain_helios.rs`).
- **Admin HTTP API** (default `127.0.0.1:9090`; token-gated off loopback), src/admin.rs:
  `/health`, `/health/live`, `/health/ready` (plus token-exempt Kubernetes-style
  aliases `/healthz`→`/health`, `/livez`→`/health/live`, `/readyz`→`/health/ready`),
  `/metrics`, `/metrics/prometheus` (raw `text/plain; version=0.0.4` + `?format=json`),
  `/version`, `/capabilities` (`/api/capabilities`), `/config`, `/topology`, `/nodes`,
  `/nodes/{addr}`, `/nodes/{addr}/enable|disable`, `/sessions`, `/pools`,
  `/plugins` (+ `/plugins/files`, `POST /plugins/reload`), `/admin/kv/{plugin}/{key}`,
  `/anomalies`, `/branch`, `/api/sql`, `/api/route/explain`, `/api/chaos`, `/api/replay`,
  `/api/shadow`, `/api/branch`, `GET/POST /api/switchover`, `/api/promotion`,
  `GET /api/rate_limit` (`?key=...`), `GET/POST /api/circuit`,
  `GET /api/analytics` (+ `/slow`, `/patterns`, `/intents`, and `/analytics*` aliases),
  `GET /api/schema_routing` (+ `/tables`, `POST /analyze`, `POST /refresh`),
  `/api/stats` (schema version 1, 15 sections), `/api/cache/heatmap`,
  `GET /api/mcp/cache` (+ `POST /api/mcp/cache/clear`),
  `/api/edge` (+ `/register`, `/subscribe`, `/invalidate`),
  `/api/migration/{snapshot,cutover,cutover/rollback,status}`
- **Web UI**: embedded admin dashboard at `GET /` and `/ui` on the admin port
  (src/admin_ui.html)
- **HTTP SQL gateway** (`[http_gateway] enabled = true`): Neon-serverless-compatible
  `POST /sql` with `use_proxy_auth`, `[cache]` integration (`X-Helios-Cache`), and
  causal LSN headers (`X-Helios-Commit-LSN` / `X-Helios-Min-LSN`) (src/http_gateway.rs)
- **GraphQL gateway** (`[graphql_gateway] enabled = true`): separate HTTP listener
  (default `0.0.0.0:9091`), catalog introspection (`introspect`, `__schema`/`__type`),
  `$variables`, fragments, aliases, opt-in parameterized mutations (`read_only = false`),
  and `[cache]` integration (src/graphql_gateway.rs; tables exposed via `[[graphql_gateway.tables]]`)
- **MCP agent gateway** (`[mcp] enabled = true`): JSON-RPC 2.0 over HTTP POST; tools
  `query`, `list_tables`, `explain`, `explain_route`, opt-in governed branch sandbox tools
  (`branch_create`, `branch_list`, `branch_switch`, `branch_drop` via `branch_tools_enabled`),
  and opt-in PostgreSQL-backed `memory_put`, `memory_get`, `memory_list`, `memory_search`,
  `memory_delete` (src/mcp.rs). Supports `[[mcp.principals]]` and `use_proxy_auth = true`.
  See docs/configuration.md.

## Resource Constraints

The development host crashed on 2026-07-08 (suspected OOM; see the maintainers'
incident record `sprint/status/incident-2026-07-08.md`) and runs production-like services.
Therefore:

- Run at most ONE heavy build/test/benchmark at a time — never in parallel; no
  `cargo build & cargo test &`, no parallel feature-matrix runs. Prefer sequential
  matrix runs and let one finish before starting the next.
- Give each isolated worktree its own debug and plain-release target directories.
  Do not reuse a sibling worktree's `CARGO_TARGET_DIR`: copied source timestamps
  can leave stale artifacts that omit a new regression. Record Cargo's source
  path and require each named regression to run a nonzero test count.
- Cap benchmark dataset sizes and client counts to what the recorded baselines used
  (`bench-scalability.sh` defaults: `CLIENTS="1 16 64"`, `DUR=8`; the 2026-07-04
  evidence baseline in `docs/perf-2026-07/README.md` was run with `CLIENTS="1 4 16 64"`,
  `DUR=10` — match whichever baseline you compare against); never scale them up
  to "stress" the host.
- NEVER touch production data directories (`heliosdb-ada-data` and the like), any `/data`
  directories, or running heliosdb services/containers. Docker-backed harnesses vary: `tests/docker/*` compose up
  their own cluster and `scripts/regress/ldap-test.sh` starts its own LDAP container, but
  `scripts/regress/run.sh`, `scripts/regress/bench-scalability.sh`, and
  `benchmarks/bench-engines.sh` use Docker only for the psql/pgbench client tooling and
  REQUIRE an already-running backend (PG 18.4 at `127.0.0.1:25433` — the
  `pg_bench_nano_hostnet` container, host network, same volume as the (stopped)
  `pg_bench_nano` container it replaced on 2026-09-21 — or a live Nano). Docker's
  published ports are broken on this host (firewalld) — that is why these harnesses'
  client-image invocations always use `--network host` rather than a mapped port.
  Only run any of them with explicit user approval, one at a time, and clean up
  afterwards.

### Bounded benchmark invocation (mandatory — root cause of the 2026-07-08 host crash)
A runaway benchmark (38 GiB RSS) livelocked this host for 16h. Run ANY heavy benchmark or load-generating process in a bounded scope so it dies alone instead of taking the host down:
```bash
systemd-run --user --scope -p MemoryMax=24G -p MemorySwapMax=0 <bench command>
```
Full incident report: the maintainers' `sprint/status/incident-2026-07-08.md`.
