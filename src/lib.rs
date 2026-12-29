//! HeliosProxy — Programmable, Failover-Safe PostgreSQL & HeliosDB Data-Plane
//!
//! Apache-2.0 Rust PostgreSQL wire-protocol (`v3.0` / PG 18 `v3.2`) proxy
//! fronting PostgreSQL `14–18`, Amazon RDS/Aurora, Patroni, HeliosDB-Nano `v5.x`,
//! and 13 PG-wire backends with zero application changes:
//!
//! - **Pooling & RLS Multiplexing (`[pool_mode]`)**: Session, transaction,
//!   and statement pooling with tracked named/unnamed prepared statements and
//!   SHA-256 `guc_digest` multiplexing for `SET ROLE` / `SET app.tenant_id`.
//! - **Failover-Safe Verified Transaction Replay (`tr_mode`, `[switchover]`)**:
//!   Re-homes sessions on promoted primaries (`postgres`, `patroni`, `heliosdb`),
//!   verifies replayed row digests (`SQLSTATE 40001`), never retries ambiguous
//!   `COMMIT`s (`08007`), and pauses writes cleanly across planned switchovers.
//! - **Causal LSN Read-Your-Writes (`[lag_routing]`)**: Exact `primary_lsn` /
//!   `replay_lsn` freshness with HMAC-SHA256 `X-Helios-Commit-LSN` / `X-Helios-Min-LSN`
//!   tokens across PG wire, HTTP `/sql`, GraphQL, MCP, and `[fleet]` proxies.
//! - **Coordinator-Free 1-Hop Sharding (`[sharding]`)**: `16,384`-slot
//!   `hdb_slot_v1` / `pg_hash` / list / range / schema / tenant routing, Extended
//!   Protocol (`-M prepared`) `SHARD REFERENCE` fan-out, `COPY` splits,
//!   durable `fsync` 2PC / `auto_1pc_nano`, `SET helios.tenant` read+write pinning,
//!   and per-shard standby read offload.
//! - **Catalog-Verified Caching & Zero-Trust Auth**: `SHOW ALL` + `pg_depend` /
//!   `pg_policy` invalidation (`L1`/`L2`/`L3` + `[edge]` SSE), OIDC/JWT/OAuth/LDAP/mTLS
//!   `tenant_binding = "from_claim"`, SQL-cost rate limiting, and signed WASM plugins.
//! - **Serverless HTTP, GraphQL & Governed MCP (`[http_gateway]`, `[mcp]`)**:
//!   `@neondatabase/serverless`-compatible `POST /sql`, introspected GraphQL, and a
//!   13-tool contract-governed MCP server with ephemeral PG/Nano branch sandboxes.
//! - **Thread-Per-Core Runtime & Gateway Tracing (`[runtime]`, `[observability]`)**:
//!   `[runtime] mode = "thread_per_core"` (`pin_cores = false`, `driver = "auto"`)
//!   is the default since `3.6.0` (set `pin_cores = true` on dedicated Linux
//!   PostgreSQL hosts; `work_stealing` remains available as opt-out). With the
//!   opt-in `observability` feature, emits one OTLP/HTTP span per request to the
//!   HTTP `/sql`, GraphQL and MCP gateways (PostgreSQL-wire statements are not
//!   traced).
//!
//! # Library Modules
//!
//! The proxy daemon does not use `failover_controller`, the `CursorRestore` type
//! of `cursor_restore`, or `pipeline`; they are for programs that embed this
//! crate. `pipeline` is deprecated and will be removed in 4.0.
//!
//! # Tests & Measurements
//!
//! - **`3.6.1` Wave 3 Hardening & `[sharding]` GA:** `[sharding]` promoted
//!   to GA (`29/29` remaining `known.rs` cases closed or refused `0A000`, `0`
//!   silent misroutes; `90/90` live 4-PG `18.4` `sharding_battery`, `0` differ,
//!   `30/30` 2PC crashes clean; `100/100` live 2-shard HeliosDB-Nano `5.5.0`
//!   `kill -9` handover soak, `0` lost / `0` duplicates; `4/4` real-driver
//!   suites). Opt-in `[pool_mode] reset_on_owner_change = true` fixed (`0`
//!   `P_0` errors; default `false` in `3.6.1`), `--release` idle session
//!   footprint cut to `19,200 B` (`<= 20,480 B`), and `32/32` user-path perf
//!   cells passed (`0` regressions `> 3.0%`). Enforces
//!   `#![forbid(unsafe_code)]`.
//! - **Tests of `3.6.0`:** `4,021` Rust tests passed (`3,792` in `src/`, `21`
//!   in the binaries, `207` in `tests/`, `1` documentation test) on default
//!   `thread_per_core`. `3.6.1` offline suite count is recorded in
//!   `docs/releases/3.6.1.md`.
//! - **Runs with earlier versions, not repeated for `3.6.0`:** `124/124` live
//!   multi-engine matrix checks across 13 PG-wire targets, recorded for `3.3.2`.
//! - **HA chaos lab (`docs/ha-lab-results.md`), 13 October 2026, pre-release
//!   build of `2.1.0`:** `2,452 / 2,454` transfers committed under `SIGKILL`
//!   primary promotion and `2,367 / 2,371` under unfenced old-primary return —
//!   `0` lost, `0` phantom, `0` unknown, and `0` split-brain writes acknowledged.
//! - **3.6.0 paired user-path & `thread_per_core` matrix
//!   (`docs/benchmarks/proxy-3.6.0-userpath-and-tpc-2026-12.md`):** `40/40`
//!   user-path cells passed with `0` regressions (`v3.5.1` → `v3.6.0` prepared
//!   mean TPS `+16.27%` PG / `+17.36%` Nano); 128-cell `thread_per_core`
//!   matrix passed `PROMOTE_DEFAULT` (`0/128` regressions; `pin_cores = true`
//!   `+36.25%` mean TPS, `pin_cores = false` `+35.18%`, up to `+94.4%` stacked
//!   over `3.5.1`).
//! - **Durability-parity & sharded drills with `3.3.1` and HeliosDB-Nano `5.0.0`
//!   (`docs/benchmarks/summary.json`):**
//!   `9,240.15 TPS` 1-hop `-M prepared` on 3 Nano shards (`0` failed),
//!   `100.0%` (`35,295 / 35,295`) physical standby read offload, and `1.31x–1.90x`
//!   Option A `fsync` parity TPS vs. PG 18.4 HA and Citus 13 across 27 runs.
//! - See `docs/FAQ.md`, `docs/comparisons/README.md`, and `llms.txt` in the
//!   repository for full guidance.
//!
//! # Quick Start
//!
//! ```bash
//! # Front PostgreSQL (:5432) behind HeliosProxy (PG wire :6432, Admin API :9090)
//! heliosdb-proxy --primary 127.0.0.1:5432 --listen 127.0.0.1:6432
//!
//! # Or validate a configuration file strictly offline before rollout
//! heliosdb-proxy check --strict -c proxy.toml
//! ```
//!
//! # Valid `proxy.toml` Example (`v3.6.1` — Top-Level Keys, No `[proxy]` Table)
//!
//! ```toml
//! listen_address = "127.0.0.1:6432"
//! admin_address = "127.0.0.1:9090"
//!
//! [pool_mode]
//! mode = "transaction"
//! multiplex_session_settings = true
//! prepared_statement_mode = "track"
//!
//! [load_balancer]
//! read_strategy = "least_connections"
//! read_write_split = true
//!
//! [health]
//! check_interval_secs = 5
//! user = "postgres"
//!
//! [[nodes]]
//! host = "127.0.0.1"
//! port = 5432
//! role = "primary"
//!
//! [[nodes]]
//! host = "127.0.0.1"
//! port = 5433
//! role = "standby"
//! ```

#![forbid(unsafe_code)]

// ── Core modules (always available) ──────────────────────────────────
pub(crate) mod accept;
pub mod admin;
pub mod agent_contract;
pub mod auth_scram;
pub mod auto_promote;
pub mod backend;
pub mod batch;
pub mod branch;
pub mod capabilities;
pub mod catalog;
pub mod check_cli;
pub mod client_tls;
pub mod cluster_cli;
pub mod config;
pub mod connection_pool;
pub mod database_name;
pub mod failover_controller;
pub mod fleet;
pub mod gateway_cache;
pub mod gateway_drain;
#[cfg(test)]
mod gateway_fake_pg;
pub mod gateway_policy;
pub mod gateway_pool;
pub mod health_checker;
pub mod http_gateway;
pub(crate) mod http_util;
pub mod load_balancer;
pub mod lsn;
pub mod mcp;
#[cfg(feature = "query-cache")]
pub mod mcp_cache;
pub mod mcp_memory;
pub mod metrics_hist;
pub mod mirror;
pub mod node_overrides;
pub mod node_slots;
/// Deprecated library-only pipelining stub (scheduled for removal in 4.0).
pub mod pipeline;
pub mod plugin_artefact;
pub mod plugin_registry;
pub mod primary_tracker;
pub mod protocol;
mod replay_sql;
pub mod request;
pub mod routing_snapshot;
pub mod runtime;
pub mod server;
pub mod shard_cli;
pub mod sharding;
pub mod switchover_buffer;
pub mod tenant_controls;
pub mod tenant_slots;
#[cfg(test)]
pub(crate) mod test_tmp;
pub mod top;
pub mod x509_leaf;

// ── Connection pooling modes (Session/Transaction/Statement) ─────────
#[cfg(feature = "pool-modes")]
pub mod pool;

// ── TR (Transaction Replay) modules ─────────────────────────────────
pub mod cursor_restore;
pub mod failover_replay;
pub mod journal_capture;
pub mod journal_store;
pub mod release_manifest;
pub mod replay;
pub mod session_migrate;
pub mod transaction_journal;

// ── Zero-downtime PG major-version upgrade orchestrator (T2.1) ─────
pub mod upgrade_orchestrator;

// ── Open Agent Data Standards (OADS) hooks ──────────────────────────
#[cfg(feature = "oads")]
pub mod oads;

// ── Opt-in OTLP/HTTP JSON tracing & W3C traceparent propagation ─────
#[cfg(feature = "observability")]
pub mod observability;

// ── R&D: shadow execution (T3.4) ────────────────────────────────────
pub mod shadow_execute;

// ── Query caching (L1/L2/L3 multi-tier cache) ──────────────────────
#[cfg(feature = "query-cache")]
pub mod cache;

// ── Quote-aware SQL lexer shared by every SQL-text feature ─────────
// Always built: INSERT coalescing (`[batch]`, `batch`) reads statements with
// it on every build; each feature-specific reader inside stays gated.
pub(crate) mod sql_lex;

// ── Quote-aware SQL text scanning shared by result caches, TR volatile
//    scan, and plugin hooks ──────────────────────────────────────────────
pub mod sql_text;

// ── The relations a statement names: both result caches, schema routing,
//    EXPLAIN (HELIOS), and the plugin hooks' statement context ────────
pub(crate) mod sql_relations;

// ── Query routing hints ─────────────────────────────────────────────
#[cfg(feature = "routing-hints")]
pub mod routing;

// ── Replica lag-aware routing ───────────────────────────────────────
#[cfg(feature = "lag-routing")]
pub mod lag;

// ── Rate limiting and query throttling ──────────────────────────────
#[cfg(feature = "rate-limiting")]
pub mod rate_limit;

// ── Circuit breaker pattern ─────────────────────────────────────────
#[cfg(feature = "circuit-breaker")]
pub mod circuit_breaker;

// ── Query analytics and slow query log ──────────────────────────────
#[cfg(feature = "query-analytics")]
pub mod analytics;

// ── Anomaly detection (T3.1) — rate spikes, credential stuffing,
// SQL injection heuristics, novel query shapes ─────────────────────
#[cfg(feature = "anomaly-detection")]
pub mod anomaly;

// ── Edge / geo proxy mode (T3.2) ───────────────────────────────────
//
// Always-on so `ProxyConfig` can carry an `[edge]` section on every
// build (same pattern as mcp/http_gateway/mirror). The cache/registry
// machinery inside is still gated behind the `edge-proxy` feature.
pub mod edge;

// ── Multi-tenancy support ───────────────────────────────────────────
#[cfg(feature = "multi-tenancy")]
pub mod multi_tenancy;

// ── Authentication proxy ────────────────────────────────────────────
#[cfg(feature = "auth-proxy")]
pub mod auth;

// ── Query rewriting ─────────────────────────────────────────────────
#[cfg(feature = "query-rewriting")]
pub mod rewriter;

// ── WASM plugin system ──────────────────────────────────────────────
#[cfg(feature = "wasm-plugins")]
pub mod plugins;

// ── GraphQL-to-SQL gateway ──────────────────────────────────────────
#[cfg(feature = "graphql-gateway")]
pub mod graphql;
#[cfg(feature = "graphql-gateway")]
pub mod graphql_gateway;

// ── Schema-aware routing ────────────────────────────────────────────
#[cfg(feature = "schema-routing")]
pub mod schema_routing;

// ── Distributed intelligent caching (DistribCache) ──────────────────
#[cfg(feature = "distribcache")]
pub mod distribcache;

// ── Embedded skill-bundle deployer ──────────────────────────────────
//
// Always-on: the `heliosdb-proxy install skills` subcommand calls
// into this. Adds ~80 KiB to the binary (the `.claude/skills/`
// bundle, embedded by `include_dir!`).
pub mod skills;

use thiserror::Error;
use uuid::Uuid;

/// Typed classification of a data-path or backend-connect failure so health
/// demotion, circuit breaking, and refusal counters never rely on scanning
/// error message strings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureClass {
    /// Real loss or connect failure of the backend node (reset, EOF, broken
    /// pipe, connect/TLS failure, server shutdown / fatal SQLSTATE).
    NodeFault,
    /// Client-side read/write error or timeout; never penalizes a backend.
    ClientError,
    /// Backend read/write/response/replay/recovery wait timed out while the
    /// backend may be running a slow query or waiting on a lock.
    TimeoutOrWait,
    /// This proxy's own per-node/acquire/reconnect/replay cap refused the call.
    ProxyCapRefused,
    /// Backend explicitly answered a login with a per-login refusal (wrong
    /// password, missing database, pg_hba) or auth exchange mismatch.
    LoginRefused,
    /// Backend explicitly refused a new connection at `max_connections` (53300).
    ServerFull,
    /// Backend explicitly rejected a replayed statement or returned a diverged
    /// result while otherwise healthy.
    ReplayStatementRefused,
    /// Backend refused a session/tenant setup statement (e.g. `search_path`).
    SessionConfigRefused,
}

impl FailureClass {
    /// True only when this failure indicates the backend node itself is
    /// unhealthy and should be demoted in-band / trip its circuit breaker.
    pub const fn is_node_fault(self) -> bool {
        matches!(self, Self::NodeFault)
    }

    /// True when the error originated on the client socket rather than the
    /// backend.
    pub const fn is_client_error(self) -> bool {
        matches!(self, Self::ClientError)
    }

    /// True when this failure proves the backend never executed the request
    /// (allowing Transaction Replay to safely re-execute on a replacement node
    /// when the fault phase permits).
    pub const fn proves_not_executed(self) -> bool {
        matches!(self, Self::NodeFault | Self::LoginRefused)
    }

    /// Stable lowercase label for logs and metrics.
    pub const fn label(self) -> &'static str {
        match self {
            Self::NodeFault => "node_fault",
            Self::ClientError => "client_error",
            Self::TimeoutOrWait => "timeout_or_wait",
            Self::ProxyCapRefused => "proxy_cap_refused",
            Self::LoginRefused => "login_refused",
            Self::ServerFull => "server_full",
            Self::ReplayStatementRefused => "replay_statement_refused",
            Self::SessionConfigRefused => "session_config_refused",
        }
    }
}

/// Proxy error types
#[derive(Debug, Error)]
pub enum ProxyError {
    #[error("{message}")]
    Classified {
        class: FailureClass,
        message: String,
    },

    #[error("Configuration error: {0}")]
    Config(String),

    #[error("Network error: {0}")]
    Network(String),

    #[error("Connection error: {0}")]
    Connection(String),

    #[error("Protocol error: {0}")]
    Protocol(String),

    #[error("Pool error: {0}")]
    Pool(String),

    #[error("Health check error: {0}")]
    HealthCheck(String),

    #[error("Failover error: {0}")]
    Failover(String),

    #[error("Failover failed: {0}")]
    FailoverFailed(String),

    #[error("Transaction replay failed: {0}")]
    ReplayFailed(String),

    #[error("Session migration failed: {0}")]
    SessionMigration(String),

    #[error("Cursor restore failed: {0}")]
    CursorRestore(String),

    #[error("Routing error: {0}")]
    Routing(String),

    #[error("Authentication error: {0}")]
    Auth(String),

    #[error("Pool exhausted: {0}")]
    PoolExhausted(String),

    #[error("Timeout: {0}")]
    Timeout(String),

    #[error("Configuration error: {0}")]
    Configuration(String),

    #[error("No healthy nodes available")]
    NoHealthyNodes,

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("Internal error: {0}")]
    Internal(String),
}

impl ProxyError {
    /// Construct a typed failure error preserving the exact display message.
    pub fn classified(class: FailureClass, message: impl Into<String>) -> Self {
        Self::Classified {
            class,
            message: message.into(),
        }
    }

    /// Client-side I/O error or timeout (never penalizes a backend).
    pub fn client_error(message: impl Into<String>) -> Self {
        Self::classified(FailureClass::ClientError, message)
    }

    /// Backend/replay read, write, response, or recovery deadline timeout.
    pub fn timeout_wait(message: impl Into<String>) -> Self {
        Self::classified(FailureClass::TimeoutOrWait, message)
    }

    /// Backend rejected a replayed statement or diverged during replay.
    pub fn replay_statement_refused(message: impl Into<String>) -> Self {
        Self::classified(FailureClass::ReplayStatementRefused, message)
    }

    /// Backend refused a session/tenant setup statement (e.g. `search_path`).
    pub fn session_config_refused(message: impl Into<String>) -> Self {
        Self::classified(FailureClass::SessionConfigRefused, message)
    }
}

pub type Result<T> = std::result::Result<T, ProxyError>;

/// Proxy version
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Default listen port
pub const DEFAULT_PORT: u16 = 5432;

/// Default admin port
pub const DEFAULT_ADMIN_PORT: u16 = 9090;

/// Node identifier
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct NodeId(pub Uuid);

impl NodeId {
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }
}

impl Default for NodeId {
    fn default() -> Self {
        Self::new()
    }
}

/// Node role in the cluster
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeRole {
    /// Primary node (accepts writes)
    Primary,
    /// Standby node (read-only, can be promoted)
    Standby,
    /// Read replica (read-only, cannot be promoted)
    ReadReplica,
    /// Unknown role (during discovery)
    Unknown,
}

/// Node endpoint information
#[derive(Debug, Clone)]
pub struct NodeEndpoint {
    /// Node identifier
    pub id: NodeId,
    /// Host address
    pub host: String,
    /// Port
    pub port: u16,
    /// Node role
    pub role: NodeRole,
    /// Weight for load balancing (higher = more traffic)
    pub weight: u32,
    /// Whether this node is enabled
    pub enabled: bool,
}

impl NodeEndpoint {
    pub fn new(host: impl Into<String>, port: u16) -> Self {
        Self {
            id: NodeId::new(),
            host: host.into(),
            port,
            role: NodeRole::Unknown,
            weight: 100,
            enabled: true,
        }
    }

    pub fn with_role(mut self, role: NodeRole) -> Self {
        self.role = role;
        self
    }

    pub fn with_weight(mut self, weight: u32) -> Self {
        self.weight = weight;
        self
    }

    pub fn address(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
}

// ── PostgreSQL compatibility integration test ───────────────────────
//
// Verifies that all feature modules can be instantiated and used in a
// PostgreSQL-only context (no HeliosDB dependencies required).

#[cfg(test)]
mod postgresql_compat_tests {
    use super::*;

    /// All core types work for PostgreSQL endpoints.
    #[test]
    fn test_pg_node_endpoints() {
        let primary =
            NodeEndpoint::new("pg-primary.example.com", 5432).with_role(NodeRole::Primary);
        let standby =
            NodeEndpoint::new("pg-standby-1.example.com", 5432).with_role(NodeRole::Standby);
        let replica = NodeEndpoint::new("pg-replica-1.example.com", 5433)
            .with_role(NodeRole::ReadReplica)
            .with_weight(50);

        assert_eq!(primary.role, NodeRole::Primary);
        assert_eq!(standby.role, NodeRole::Standby);
        assert_eq!(replica.weight, 50);
        assert_eq!(replica.address(), "pg-replica-1.example.com:5433");
    }

    /// Load balancer config works for PostgreSQL cluster with read/write splitting.
    #[test]
    #[allow(deprecated)]
    fn test_pg_load_balancer_config() {
        use load_balancer::*;

        let config = LoadBalancerConfig {
            read_write_split: true,
            read_strategy: RoutingStrategy::RoundRobin,
            write_strategy: RoutingStrategy::PrimaryOnly,
            ..Default::default()
        };

        assert!(config.read_write_split);
        assert_eq!(config.read_strategy, RoutingStrategy::RoundRobin);
        assert_eq!(config.write_strategy, RoutingStrategy::PrimaryOnly);

        // Verify the LB can be constructed
        let _lb = LoadBalancer::new(config);
    }

    /// Health checker works with standard PostgreSQL `SELECT 1` checks.
    #[test]
    fn test_pg_health_config() {
        use health_checker::*;

        let config = HealthConfig {
            check_query: "SELECT 1".to_string(),
            detailed_checks: true,
            ..Default::default()
        };

        assert_eq!(config.check_query, "SELECT 1");
        assert!(config.detailed_checks);
    }

    /// Failover controller works for PostgreSQL streaming replication.
    #[tokio::test]
    async fn test_pg_failover() {
        use failover_controller::*;

        let controller = FailoverController::new(FailoverConfig {
            auto_failover: true,
            prefer_sync_standby: true,
            ..Default::default()
        });

        let primary = NodeId::new();
        controller.set_primary(primary).await;
        assert_eq!(controller.get_primary().await, Some(primary));

        // Register candidates
        let sync_standby = NodeId::new();
        controller
            .register_candidate(FailoverCandidate {
                node_id: sync_standby,
                endpoint: NodeEndpoint::new("pg-sync", 5432).with_role(NodeRole::Standby),
                is_sync: true,
                lag_bytes: 0,
                priority: 1,
                last_heartbeat: None,
            })
            .await;

        let async_standby = NodeId::new();
        controller
            .register_candidate(FailoverCandidate {
                node_id: async_standby,
                endpoint: NodeEndpoint::new("pg-async", 5432).with_role(NodeRole::Standby),
                is_sync: false,
                lag_bytes: 1024,
                priority: 2,
                last_heartbeat: None,
            })
            .await;

        // Verify state
        assert_eq!(controller.state().await, FailoverState::Normal);
        assert_eq!(controller.failover_count(), 0);
    }

    /// Connection pool config works for PostgreSQL connections.
    #[test]
    fn test_pg_connection_pool() {
        use connection_pool::*;

        let config = PoolConfig {
            min_connections: 2,
            max_connections: 20,
            test_on_acquire: true,
            ..Default::default()
        };

        assert_eq!(config.min_connections, 2);
        assert_eq!(config.max_connections, 20);
        assert!(config.test_on_acquire);

        let _pool = ConnectionPool::new(config);
    }

    /// Switchover buffer works for PostgreSQL planned switchover.
    #[tokio::test]
    async fn test_pg_switchover_buffer() {
        use switchover_buffer::*;

        let buffer = SwitchoverBuffer::new(BufferConfig {
            buffer_timeout: std::time::Duration::from_secs(5),
            max_buffered_queries: 1000,
            ..Default::default()
        });

        assert_eq!(buffer.state(), BufferState::Passthrough);
        assert!(!buffer.is_buffering());

        // Simulate pg_ctl promote workflow
        buffer.start_buffering();
        assert!(buffer.is_buffering());

        let rx = buffer
            .buffer_query("INSERT INTO orders VALUES (1)".to_string(), vec![], 1)
            .unwrap();

        // Simulate promotion complete
        buffer.stop_buffering();
        buffer.drain(|_sql, _params| async { Ok(()) }).await;

        let result = rx.await.unwrap();
        assert!(matches!(result, BufferResult::Success));
    }

    /// Primary tracker works with the standalone mode for PostgreSQL.
    #[test]
    fn test_pg_primary_tracker_standalone() {
        use primary_tracker::*;

        let tracker = PrimaryTracker::new_standalone();

        // Simulate discovering primary via pg_is_in_recovery()
        let pg_primary = uuid::Uuid::new_v4();
        tracker.set_primary(pg_primary, "pg-primary.local:5432".to_string());
        tracker.confirm_primary();

        assert!(tracker.has_primary());
        assert!(tracker.get_primary().unwrap().is_confirmed);

        // Simulate failover detected
        tracker.clear_primary();
        assert!(!tracker.has_primary());

        // New primary
        let pg_new_primary = uuid::Uuid::new_v4();
        tracker.set_primary(pg_new_primary, "pg-standby.local:5432".to_string());
        tracker.confirm_primary();
        assert_eq!(
            tracker.get_primary_address(),
            Some("pg-standby.local:5432".to_string())
        );
    }

    /// Transaction journal works for PostgreSQL transaction replay.
    #[tokio::test]
    async fn test_pg_transaction_replay() {
        use transaction_journal::*;

        let journal = TransactionJournal::new();
        let tx_id = uuid::Uuid::new_v4();
        let session_id = uuid::Uuid::new_v4();
        let node = NodeId::new();

        // Journal a PostgreSQL transaction
        journal
            .begin_transaction(tx_id, session_id, node, 0)
            .await
            .unwrap();
        journal
            .log_statement(tx_id, "BEGIN".to_string(), vec![], None, None, 1)
            .await
            .unwrap();
        journal
            .log_statement(
                tx_id,
                "INSERT INTO accounts (id, balance) VALUES ($1, $2)".to_string(),
                vec![JournalValue::Int64(1), JournalValue::Float64(100.0)],
                Some(12345),
                Some(1),
                5,
            )
            .await
            .unwrap();
        journal
            .log_statement(
                tx_id,
                "UPDATE accounts SET balance = balance - $1 WHERE id = $2".to_string(),
                vec![JournalValue::Float64(25.0), JournalValue::Int64(1)],
                Some(67890),
                Some(1),
                3,
            )
            .await
            .unwrap();

        let j = journal.get_journal(&tx_id).await.unwrap();
        assert_eq!(j.entries.len(), 3);
        assert!(j.has_mutations);

        // Verify statement types
        assert_eq!(j.entries[0].statement_type, StatementType::Transaction);
        assert_eq!(j.entries[1].statement_type, StatementType::Insert);
        assert_eq!(j.entries[2].statement_type, StatementType::Update);

        // Commit clears journal
        journal.commit_transaction(tx_id).await.unwrap();
        assert!(journal.get_journal(&tx_id).await.is_none());
    }

    /// Session migration works for PostgreSQL session parameters.
    #[tokio::test]
    async fn test_pg_session_migration() {
        use session_migrate::*;

        let migrate = SessionMigrate::new();
        let session_id = uuid::Uuid::new_v4();
        let node = NodeId::new();

        let mut state =
            SessionState::new(session_id, "postgres".to_string(), "mydb".to_string(), node);

        // Set PostgreSQL-specific session parameters
        state.set_parameter("timezone".to_string(), "America/New_York".to_string());
        state.set_parameter("search_path".to_string(), "public, app_schema".to_string());
        state.set_parameter("statement_timeout".to_string(), "30000".to_string());
        state.set_parameter("work_mem".to_string(), "256MB".to_string());

        // Add a prepared statement
        state.add_prepared_statement(PreparedStatementInfo {
            name: "get_user".to_string(),
            query: "SELECT * FROM users WHERE id = $1".to_string(),
            param_types: vec!["integer".to_string()],
            created_at: chrono::Utc::now(),
        });

        migrate.register_session(state).await.unwrap();

        // Generate SET statements for replay on new primary
        let session = migrate.get_session(&session_id).await.unwrap();
        let restore_stmts = session.generate_restore_statements();

        assert!(restore_stmts.iter().any(|s| s.contains("America/New_York")));
        assert!(restore_stmts.iter().any(|s| s.contains("search_path")));
        assert!(restore_stmts
            .iter()
            .any(|s| s.contains("statement_timeout")));
        assert!(restore_stmts.iter().any(|s| s.contains("PREPARE get_user")));
    }

    /// Pipeline supports PostgreSQL extended query protocol pipelining.
    #[allow(deprecated)]
    #[tokio::test]
    async fn test_pg_pipelining() {
        use pipeline::*;

        let pipeline = RequestPipeline::new(PipelineConfig {
            max_depth: 16,
            enabled: true,
            ..Default::default()
        });

        let conn_id = 1;

        // Simulate pipelined Parse/Bind/Execute sequence
        let t1 = pipeline
            .submit(conn_id, b"Parse: SELECT $1::int".to_vec())
            .unwrap();
        let _t2 = pipeline.submit(conn_id, b"Bind: [42]".to_vec()).unwrap();
        let _t3 = pipeline.submit(conn_id, b"Execute".to_vec()).unwrap();

        assert_eq!(pipeline.depth(conn_id), 3);

        // Complete in order (FIFO — matches PG protocol)
        pipeline.complete_next(conn_id, b"ParseComplete".to_vec(), true, None);
        pipeline.complete_next(conn_id, b"BindComplete".to_vec(), true, None);
        pipeline.complete_next(conn_id, b"DataRow: 42".to_vec(), true, None);

        assert_eq!(pipeline.depth(conn_id), 0);

        let r1 = t1.wait().await.unwrap();
        assert!(r1.success);
    }

    /// Batch INSERT works for PostgreSQL bulk inserts.
    #[tokio::test]
    async fn test_pg_batch_insert() {
        use batch::*;

        let config = BatchConfig {
            max_batch_size: 3,
            ..Default::default()
        };
        let batcher = std::sync::Arc::new(InsertBatcher::new(config));

        batcher
            .add(
                "orders".to_string(),
                vec!["id".to_string(), "total".to_string()],
                vec![vec!["1".to_string(), "99.99".to_string()]],
                "INSERT INTO orders (id, total) VALUES (1, 99.99)".to_string(),
            )
            .unwrap();

        assert_eq!(batcher.batch_size("orders"), 1);

        let stats = batcher.stats();
        assert_eq!(stats.inserts_received, 1);
        assert_eq!(stats.rows_received, 1);
    }
}
