# Contributing to HeliosProxy

Thank you for your interest in contributing to HeliosProxy. This document
covers the development workflow, code standards, and how to submit changes.

## Prerequisites

- **Rust 1.86+** (MSRV)
- **cargo** (comes with Rust)
- **Git**

Optional (for integration tests):

- **PostgreSQL 14+** running locally or in Docker
- **Docker & Docker Compose** for containerized testing

## Building

```bash
# Default features only (pool-modes)
cargo build

# With Transaction Replay
cargo build --features ha-tr

# All proxy features (recommended for development)
cargo build --features all-features

# All features including PostgreSQL topology
cargo build --features all-features,postgres-topology

# Release build with the features of the prebuilt binaries and images
cargo build --release --features "all-features,postgres-topology,oads,observability"
```

## Testing

```bash
# Run all unit tests with all features enabled
cargo test --features all-features

# Run tests for a specific module
cargo test --features routing-hints routing::

# Run ignored integration tests (requires running backend)
cargo test --test integration -- --ignored

# Run benchmarks
cargo bench --features all-features
```

### Feature matrix

CI tests the following feature combinations. Make sure your changes pass
all of them before submitting a PR:

| Combination | Command |
|---|---|
| Default | `cargo test` |
| HA + Transaction Replay | `cargo test --features ha-tr` |
| All features | `cargo test --features all-features` |
| All + PostgreSQL topology | `cargo test --features all-features,postgres-topology` |
| Prebuilt binaries and images | `cargo test --features all-features,postgres-topology,oads,observability` |

## Code Style

### Formatting

All code must pass `cargo fmt`. The CI will reject unformatted code.

```bash
# Check formatting
cargo fmt --check

# Auto-format
cargo fmt
```

### Linting

All code must pass `cargo clippy` with no warnings.

```bash
# Lint with all features
cargo clippy --features all-features -- -D warnings
```

### Conventions

- Use `thiserror` for error types in library code.
- Use `anyhow` only in binary/integration test code.
- Prefer `tracing` over `println!` or `log`.
- Document public items with `///` doc comments.
- Add `#[cfg(feature = "...")]` guards for feature-gated modules.
- Keep modules self-contained: each feature module should work
  independently without requiring other optional features.

## Adding a Feature Module

HeliosProxy uses Cargo feature flags to keep the binary lean. To add a
new feature module:

1. **Create the module** under `src/your_module/`:

   ```
   src/your_module/
       mod.rs       # Module root with re-exports
       config.rs    # Configuration types
       metrics.rs   # Metrics (if applicable)
       ...
   ```

2. **Add the feature flag** to `Cargo.toml`:

   ```toml
   [features]
   your-module = []
   ```

   And include it in the `all-features` bundle:

   ```toml
   all-features = [
       ...,
       "your-module",
   ]
   ```

3. **Gate the module** in `src/lib.rs`:

   ```rust
   #[cfg(feature = "your-module")]
   pub mod your_module;
   ```

4. **Add unit tests** inside the module (inline `#[cfg(test)]` blocks).

5. **Add the feature to the CI matrix** in `.github/workflows/ci.yml`
   if it requires special testing.

6. **Document the feature** in the `README.md` feature table and in
   `CHANGELOG.md` under the next release.

## Pull Request Process

1. **Fork** the repository and create a feature branch:

   ```bash
   git checkout -b feat/your-feature
   ```

2. **Make your changes**, ensuring:
   - All tests pass: `cargo test --features all-features`
   - Code is formatted: `cargo fmt`
   - No clippy warnings: `cargo clippy --features all-features -- -D warnings`
   - MSRV is respected: `cargo check --locked --features msrv-features` with Rust 1.86

3. **Write tests** for new functionality. Aim for unit tests in the
   module and integration tests in `tests/integration/` if the feature
   involves network I/O.

4. **Update documentation**:
   - Add a CHANGELOG entry under `## [Unreleased]`.
   - Update README if adding a user-facing feature.

5. **Submit a pull request** against the `main` branch with a clear
   description of what changed and why.

6. **Address review feedback** promptly. PRs require at least one
   approval before merging.

## Releasing

Before tagging any release, or before merging a change that touches
the `src/server/` relay paths (`relay.rs`, `client.rs`, `journal_hooks.rs`,
`backend_conn.rs`), `src/journal_capture.rs`,
`src/transaction_journal.rs`, or `src/pool/`, run the user-path gate:

```bash
scripts/perf-gate-userpath.sh <base-binary> <candidate-binary> <label>
```

It drives live pgbench traffic through both binaries (base vs candidate, 3
interleaved passes by default; `ORDER=alternate` with an even `PASSES` for
release gates) and gates on `scripts/regress/compare-usertp.py`. Exit `1` means
a proxy-mode cell — reads included — regressed beyond `BUDGET_PCT` (default
`3%`) in median TPS or p99, or the candidate collapsed or had failed
transactions; exit `2` means `INVALID` (never a pass: missing/malformed pass,
collapsed base pass, reused label, or mismatched worker thread counts,
protocols, or backends). Use `GATE_SCOPE=committed_write` only to compare with
pre-3.6.0 records. Set `BK=nano` with `NANO_BACKEND_*` or
`REGRESS_BACKEND=host:port:user:password:db` to measure against HeliosDB-Nano.
Run `scripts/perf-gate-selfcheck.sh <binary> <label>` once per backend before a
cycle's first gate (identical binaries within `2%`; a `5%` planted stall must
fail on reads and writes). It needs a live PostgreSQL or Nano backend and
Docker for the pgbench client image, and, per `CLAUDE.md`'s Resource
Constraints, explicit owner approval for each run. Criterion still gates every
change for microbenchmark regressions; this gate is in addition to it, not
instead of it. pgbench runs the simple query protocol by default; for a change
to the extended-protocol path, also run it with `PGBENCH_PROTOCOL=prepared` (or
`extended`) under its own label.

1. Move `## [Unreleased]` in `CHANGELOG.md` to the new version and date; bump
   `version` in `Cargo.toml`.
2. Run `scripts/release/downstream-check.sh --apply`. HeliosDB-Lite pins this crate
   exactly (`=X.Y.Z`, path dependency), so a version bump without the pin update
   breaks every cargo command in that repository at dependency resolution, and an
   API change visible only to external constructors (a new private field on a `pub`
   struct) only surfaces when a consumer compiles. Commit the consumer's pin and
   lockfile change alongside the release.
3. Tag `vX.Y.Z` on the release commit and publish to crates.io.

## Project Structure

```
src/
    main.rs              # Binary entry point
    lib.rs               # Library root (feature gates)
    config.rs            # Global configuration
    server/              # Proxy server (wire protocol): mod.rs (lifecycle, state),
                         #   client, auth, relay, backend_conn, routing, tr, journal_hooks, ...
    protocol.rs          # PostgreSQL protocol codec
    admin.rs             # Admin REST API
    connection_pool.rs   # Core connection pool
    load_balancer.rs     # Load balancing strategies
    health_checker.rs    # Node health monitoring
    failover_controller.rs  # Failover controller (library only; the daemon does not use it)
    pool/                # Pool modes (session/tx/statement)
    routing/             # Query routing hints
    cache/               # Multi-tier query cache
    lag/                 # Lag-aware routing
    rate_limit/          # Rate limiting
    circuit_breaker/     # Circuit breaker
    analytics/           # Query analytics
    multi_tenancy/       # Multi-tenant isolation
    auth/                # Authentication proxy
    rewriter/            # Query rewriting
    plugins/             # WASM plugin system
    graphql/             # GraphQL gateway
    schema_routing/      # Schema-aware routing
    distribcache/        # Distributed caching
benches/
    pooling.rs           # Pool benchmarks (Criterion)
    routing.rs           # Routing benchmarks (Criterion)
tests/
    integration/mod.rs   # Integration test skeleton
```

## License

By contributing, you agree that your contributions will be licensed
under the same license as the project (Apache-2.0).
