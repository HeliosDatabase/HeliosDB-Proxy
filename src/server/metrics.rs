use super::*;

/// Atomic counters for proxy-terminated identity authentication (`[auth]`),
/// shared between PG-wire (`identity_auth`), HTTP/GraphQL/MCP gateways
/// (`use_proxy_auth = true`), and the admin API (`/metrics`, `/metrics/prometheus`, `/api/stats`).
#[derive(Debug, Default)]
pub struct AuthProxyMetrics {
    pub attempts: AtomicU64,
    pub succeeded: AtomicU64,
    pub rejected: AtomicU64,
    pub refused: AtomicU64,
    pub cache_hits: AtomicU64,
    pub provider_unavailable: AtomicU64,
    pub tls_required: AtomicU64,
    pub protocol_errors: AtomicU64,
    pub jwks_refreshes: AtomicU64,
    pub jwks_refresh_failures: AtomicU64,
    pub api_key_reloads: AtomicU64,
    pub api_key_reload_failures: AtomicU64,
}

/// Point-in-time snapshot of [`AuthProxyMetrics`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct AuthProxyMetricsSnapshot {
    pub attempts: u64,
    pub successes: u64,
    pub rejections: u64,
    pub refused: u64,
    pub cache_hits: u64,
    pub provider_errors: u64,
    pub tls_required: u64,
    pub protocol_errors: u64,
    pub jwks_refreshes: u64,
    pub jwks_refresh_failures: u64,
    pub api_key_reloads: u64,
    pub api_key_reload_failures: u64,
}

impl AuthProxyMetrics {
    pub fn snapshot(&self) -> AuthProxyMetricsSnapshot {
        AuthProxyMetricsSnapshot {
            attempts: self.attempts.load(Ordering::Relaxed),
            successes: self.succeeded.load(Ordering::Relaxed),
            rejections: self.rejected.load(Ordering::Relaxed),
            refused: self.refused.load(Ordering::Relaxed),
            cache_hits: self.cache_hits.load(Ordering::Relaxed),
            provider_errors: self.provider_unavailable.load(Ordering::Relaxed),
            tls_required: self.tls_required.load(Ordering::Relaxed),
            protocol_errors: self.protocol_errors.load(Ordering::Relaxed),
            jwks_refreshes: self.jwks_refreshes.load(Ordering::Relaxed),
            jwks_refresh_failures: self.jwks_refresh_failures.load(Ordering::Relaxed),
            api_key_reloads: self.api_key_reloads.load(Ordering::Relaxed),
            api_key_reload_failures: self.api_key_reload_failures.load(Ordering::Relaxed),
        }
    }
}

/// Additional daemon policy counters, attached directly to the admin API.
/// Kept out of the public snapshot struct to preserve its construction API.
pub(crate) struct SessionPolicyCounters {
    pub(crate) copy_input_timeouts: AtomicU64,
    pub(crate) query_cache_context_bypassed: AtomicU64,
    /// Distributed shard-routing `ErrorResponse` frames (`HD001`/`HD002`/`HD003`)
    /// observed on backend connections. Kept off node fault / circuit-breaker counters.
    pub(crate) shard_routing_errors: AtomicU64,
    /// Mirror of `[pool] forward_hdb_params` (`false` by default) so the relay
    /// strips internal `hdb_*` `ParameterStatus` frames on the client boundary.
    pub(crate) forward_hdb_params: std::sync::atomic::AtomicBool,
    /// Observed shard/engine identities (`server_version`, `hdb_*` `ParameterStatus`)
    /// per configured backend node address.
    pub(crate) shard_nodes: dashmap::DashMap<String, crate::server::ShardNodeIdentity>,
    /// Nodes where WAL LSN functions (`pg_current_wal_lsn` / `pg_last_wal_replay_lsn`)
    /// returned an unsupported SQLSTATE (`0A*`/`42*`/`XX000`), suppressed for a TTL.
    pub(crate) lsn_unsupported: crate::catalog::UnsupportedTracker<String>,
    /// Standby nodes where `pg_last_xact_replay_timestamp()` returned an unsupported
    /// SQLSTATE, suppressed for a TTL.
    pub(crate) replay_lag_ts_unsupported: crate::catalog::UnsupportedTracker<String>,
    /// The process stopped accepting connections and is draining (SIGTERM,
    /// SIGINT or a SIGUSR2 handoff): `/health/ready` answers 503.
    pub(crate) draining: std::sync::atomic::AtomicBool,
    /// Sessions the shutdown drain ended with `57P01` once they had nothing
    /// in flight.
    pub(crate) sessions_drained: AtomicU64,
    /// Zero-trust `[auth]` counters shared across PG-wire and HTTP gateways.
    pub(crate) auth: Arc<AuthProxyMetrics>,
    /// Placed reads (node tags, preferred nodes, lag bounds): where they ran.
    pub(crate) placement: super::routing::PlacementCounters,
}

impl Default for SessionPolicyCounters {
    fn default() -> Self {
        let ttl = std::time::Duration::from_secs(300);
        Self {
            copy_input_timeouts: AtomicU64::new(0),
            query_cache_context_bypassed: AtomicU64::new(0),
            shard_routing_errors: AtomicU64::new(0),
            forward_hdb_params: std::sync::atomic::AtomicBool::new(false),
            shard_nodes: dashmap::DashMap::new(),
            lsn_unsupported: crate::catalog::UnsupportedTracker::new(ttl, 1024),
            replay_lag_ts_unsupported: crate::catalog::UnsupportedTracker::new(ttl, 1024),
            draining: std::sync::atomic::AtomicBool::new(false),
            sessions_drained: AtomicU64::new(0),
            auth: Arc::new(AuthProxyMetrics::default()),
            placement: super::routing::PlacementCounters::default(),
        }
    }
}

/// Server metrics
#[derive(Default)]
pub(super) struct ServerMetrics {
    pub(super) policy: Arc<SessionPolicyCounters>,
    /// Total connections accepted
    pub(super) connections_accepted: AtomicU64,
    /// Total connections refused because the `[limits] max_client_connections`
    /// cap was already saturated. The refusal happens after the socket is
    /// accepted and its first startup message classified (so a `CancelRequest`
    /// is never refused), hence a rejected connection IS also counted in
    /// `connections_accepted` — and in `connections_closed` when it ends, so
    /// their difference stays a correct active-session gauge. This counter is
    /// the separate "how often did the cap bite" signal.
    pub(super) connections_rejected: AtomicU64,
    /// Total connections closed
    pub(super) connections_closed: AtomicU64,
    /// Total queries processed
    pub(super) queries_processed: AtomicU64,
    /// Total bytes received from clients
    pub(super) bytes_received: AtomicU64,
    /// Total bytes sent to clients
    pub(super) bytes_sent: AtomicU64,
    /// Failover count
    pub(super) failovers: AtomicU64,
    /// Responses whose capture-for-caching was abandoned because the response
    /// exceeded `[cache] max_cacheable_response_bytes`. Non-zero means reads
    /// are bypassing the response caches on size grounds (the client still
    /// receives every byte) — either the workload returns huge result sets or
    /// the ceiling is set too low.
    pub(super) cache_capture_oversize: AtomicU64,
    /// Cacheable reads neither result cache looked up or stored because they
    /// name a table of `[cache] exclude_tables` / `[[cache.tables]]
    /// exclude = true`.
    pub(super) cache_excluded: AtomicU64,
    /// Cacheable reads no result cache tier looked up or stored because they
    /// may name a system catalog relation (`pg_*`, `information_schema`).
    pub(super) cache_catalog_skipped: AtomicU64,
    /// Cacheable reads no result cache tier looked up or stored because a
    /// comment of theirs holds `AS OF` / `VERSIONS BETWEEN`.
    pub(super) cache_time_travel_skipped: AtomicU64,
    /// Cacheable reads no result cache tier looked up or stored because
    /// their text is backend-ambiguous (`sql_text::UncacheableText`).
    pub(super) cache_ambiguous_skipped: AtomicU64,
    /// Requests refused with 53400 because their rate-limit bucket was at
    /// `[rate_limit] max_concurrent` in-flight requests.
    pub(super) rate_limit_concurrency_refused: Arc<AtomicU64>,
    /// P-03: client admissions that had to wait for a permit at the
    /// `max_client_connections` cap (the bounded H-05 queue bit).
    pub(super) admission_waited: AtomicU64,
    /// P-03: admissions whose bounded wait expired and were refused with 53300.
    /// A subset of `connections_rejected`; the difference is the immediate
    /// refusals.
    pub(super) admission_timeouts: AtomicU64,
    /// H-05: client connections waiting for admission right now, at the
    /// process-wide cap or at their tenant's cap (a gauge).
    pub(super) admission_queue_depth: AtomicU64,
    /// P-03: jittered waits performed by the primary-select recovery loops. A
    /// large burst after a failover is the reconnect wave H-05 bounds.
    pub(super) reconnect_attempts: AtomicU64,
    /// Client startups that found no eligible healthy node and entered the
    /// `[limits] startup_node_wait_ms` wait.
    pub(super) startup_waits: AtomicU64,
    /// Startup waits that expired without an eligible node (the client was
    /// refused with 08006). A subset of `startup_waits`.
    pub(super) startup_wait_timeouts: AtomicU64,
    /// Backend connections the backend refused at `max_connections` (53300)
    /// that were retried after freeing an idle pooled connection.
    pub(super) backend_capacity_waits: AtomicU64,
    /// Clients (or transaction-mode redials) refused with 53300 because the
    /// backend stayed at `max_connections` for the whole `acquire_timeout`.
    pub(super) backend_capacity_refusals: AtomicU64,
    /// Requests served by a standby under `[load_balancer] standby_reads`.
    pub(super) reads_offloaded: AtomicU64,
    /// Sessions moved to another branch database (`[branch] route_enabled`).
    pub(super) branch_moves: AtomicU64,
    /// Backend settings proofs (`SHOW ALL`) taken for result-cache reads.
    pub(super) cache_scope_proofs: AtomicU64,
    /// Result-cache reads that reused a connection's proof within
    /// `[cache] proof_ttl_ms` instead of taking one.
    pub(super) cache_scope_proofs_reused: AtomicU64,
    /// Offloaded reads that went to the primary instead: the standby
    /// connection could not be opened (e.g. it wants a password pass-through
    /// auth does not hold) or could not take the session's settings.
    pub(super) read_mirror_failures: AtomicU64,
    /// TR-07: transactions the recovery journal recorded as committed.
    pub(super) journal_committed: AtomicU64,
    /// TR-07: captured transactions the backend rolled back (or that were
    /// lost with their session) and were dropped from the active journal.
    pub(super) journal_rolled_back: AtomicU64,
    /// TR-07: statements appended to the journal (committed or not).
    pub(super) journal_statements: AtomicU64,
    /// In-session Transaction Replay (`tr_mode`) counters.
    pub(super) tr: TrMetrics,
}

/// In-session Transaction Replay counters (see `TrMode` / `tr_decide`).
#[derive(Default)]
pub(super) struct TrMetrics {
    /// Sessions re-homed onto a replacement backend after a fault.
    pub(super) failovers: AtomicU64,
    /// In-flight statements transparently re-executed on the new backend.
    pub(super) statements_reexecuted: AtomicU64,
    /// Explicit transactions successfully replayed on the new backend.
    pub(super) transactions_replayed: AtomicU64,
    /// Transaction replays that failed (client received SQLSTATE 40001).
    pub(super) replay_failures: AtomicU64,
    /// SQLSTATE 08007 `transaction_resolution_unknown` errors returned.
    pub(super) unknown_outcome_errors: AtomicU64,
    /// Transactions marked non-replayable because they exceeded
    /// `[limits] tr_max_replay_statements` / `tr_max_replay_bytes`.
    pub(super) replay_cap_exceeded: AtomicU64,
    /// Sessions whose `SET` tracking stopped at
    /// `[limits] tr_max_session_set_statements`.
    pub(super) session_set_cap_exceeded: AtomicU64,
    /// Sessions whose settings changed in a way the proxy could not follow
    /// (an extended-protocol SET it could not read).
    pub(super) session_set_untracked: AtomicU64,
    /// Commit-outcome tokens inserted before plain `COMMIT`s (Row 37).
    pub(super) commit_outcome_stamped: AtomicU64,
    /// In-flight `COMMIT` faults resolved as committed via token probe.
    pub(super) commit_outcome_resolved_committed: AtomicU64,
    /// In-flight `COMMIT` faults resolved as rolled back via token probe.
    pub(super) commit_outcome_resolved_aborted: AtomicU64,
    /// Confirmed-rolled-back `COMMIT`s replayed and re-committed.
    pub(super) commit_outcome_replayed: AtomicU64,
}

impl TrMetrics {
    pub(super) fn snapshot(&self) -> TrMetricsSnapshot {
        TrMetricsSnapshot {
            failovers: self.failovers.load(Ordering::Relaxed),
            statements_reexecuted: self.statements_reexecuted.load(Ordering::Relaxed),
            transactions_replayed: self.transactions_replayed.load(Ordering::Relaxed),
            replay_failures: self.replay_failures.load(Ordering::Relaxed),
            unknown_outcome_errors: self.unknown_outcome_errors.load(Ordering::Relaxed),
            replay_cap_exceeded: self.replay_cap_exceeded.load(Ordering::Relaxed),
            session_set_cap_exceeded: self.session_set_cap_exceeded.load(Ordering::Relaxed),
            session_set_untracked: self.session_set_untracked.load(Ordering::Relaxed),
            commit_outcome_stamped: self.commit_outcome_stamped.load(Ordering::Relaxed),
            commit_outcome_resolved_committed: self
                .commit_outcome_resolved_committed
                .load(Ordering::Relaxed),
            commit_outcome_resolved_aborted: self
                .commit_outcome_resolved_aborted
                .load(Ordering::Relaxed),
            commit_outcome_replayed: self.commit_outcome_replayed.load(Ordering::Relaxed),
        }
    }
}

/// Metrics snapshot for external consumption
#[derive(Debug, Clone)]
pub struct ServerMetricsSnapshot {
    pub connections_accepted: u64,
    /// Connections refused at accept time by the `[limits]
    /// max_client_connections` cap. Disjoint from `connections_accepted`.
    pub connections_rejected: u64,
    pub connections_closed: u64,
    pub queries_processed: u64,
    pub bytes_received: u64,
    pub bytes_sent: u64,
    pub failovers: u64,
    /// Cacheable reads whose response outgrew
    /// `[cache] max_cacheable_response_bytes` and were therefore not cached.
    pub cache_capture_oversize: u64,
    /// Cacheable reads kept out of both result caches by
    /// `[cache] exclude_tables`.
    pub cache_excluded: u64,
    /// Cacheable reads kept out of every result cache tier because they may
    /// name a system catalog relation (`pg_*`, `information_schema`).
    pub cache_catalog_skipped: u64,
    /// Cacheable reads kept out of every result cache tier because a comment
    /// holds a time-travel clause (`AS OF`, `VERSIONS BETWEEN`).
    pub cache_time_travel_skipped: u64,
    /// Cacheable reads kept out of every result cache tier because
    /// PostgreSQL and HeliosDB-Nano/Lite may read their text differently.
    pub cache_ambiguous_skipped: u64,
    /// Requests refused (53400) at their rate-limit bucket's `max_concurrent`
    /// in-flight cap.
    pub rate_limit_concurrency_refused: u64,
    /// P-03: admissions that waited on the bounded cap queue (H-05).
    pub admission_waited: u64,
    /// P-03: admissions whose bounded wait expired (subset of rejections).
    pub admission_timeouts: u64,
    /// H-05: client connections waiting for admission right now.
    pub admission_queue_depth: u64,
    /// P-03: jittered waits in the primary-select recovery loops.
    pub reconnect_attempts: u64,
    /// Client startups that waited for an eligible healthy node.
    pub startup_waits: u64,
    /// Startup waits that expired (refused with 08006).
    pub startup_wait_timeouts: u64,
    /// Startup / redial retries after the backend refused at `max_connections`.
    pub backend_capacity_waits: u64,
    /// Refusals passed to the client as 53300 after the capacity wait expired.
    pub backend_capacity_refusals: u64,
    /// Requests served by a standby (read offload).
    pub reads_offloaded: u64,
    /// Sessions moved to another branch database.
    pub branch_moves: u64,
    /// Backend settings proofs taken for result-cache reads.
    pub cache_scope_proofs: u64,
    /// Result-cache reads that reused a recent proof.
    pub cache_scope_proofs_reused: u64,
    /// Offloaded reads that fell back to the primary (standby connection or
    /// settings mirror failed).
    pub read_mirror_failures: u64,
    /// TR-07: transactions the recovery journal recorded as committed.
    pub journal_committed: u64,
    /// TR-07: captured transactions the backend rolled back.
    pub journal_rolled_back: u64,
    /// TR-07: statements appended to the journal.
    pub journal_statements: u64,
    /// In-session Transaction Replay (`tr_mode`) counters.
    pub tr: TrMetricsSnapshot,
}

/// In-session Transaction Replay counters (see `TrMode`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TrMetricsSnapshot {
    /// Sessions re-homed onto a replacement backend after a backend fault.
    pub failovers: u64,
    /// In-flight statements transparently re-executed on the new backend.
    pub statements_reexecuted: u64,
    /// Explicit transactions successfully replayed on the new backend.
    pub transactions_replayed: u64,
    /// Transaction replays that failed (client received SQLSTATE 40001).
    pub replay_failures: u64,
    /// SQLSTATE 08007 `transaction_resolution_unknown` errors returned.
    pub unknown_outcome_errors: u64,
    /// Transactions marked non-replayable by `[limits] tr_max_replay_*`.
    pub replay_cap_exceeded: u64,
    /// Sessions whose `SET` tracking hit `[limits] tr_max_session_set_statements`.
    pub session_set_cap_exceeded: u64,
    /// Sessions whose settings changed in a way the proxy could not follow.
    pub session_set_untracked: u64,
    /// Commit-outcome tokens inserted before plain `COMMIT`s (Row 37).
    pub commit_outcome_stamped: u64,
    /// In-flight `COMMIT` faults resolved as committed via token probe.
    pub commit_outcome_resolved_committed: u64,
    /// In-flight `COMMIT` faults resolved as rolled back via token probe.
    pub commit_outcome_resolved_aborted: u64,
    /// Confirmed-rolled-back `COMMIT`s replayed and re-committed.
    pub commit_outcome_replayed: u64,
}

/// Pool mode statistics snapshot (when pool-modes feature is enabled).
///
/// Deprecated since 3.1: filled from the data-path pool, which does not count
/// completed transactions, statements or lease durations (those fields are 0);
/// `GET /api/stats` and `heliosdb_proxy_pool_*` carry its counters.
#[cfg(feature = "pool-modes")]
#[derive(Debug, Clone)]
pub struct PoolModeStatsSnapshot {
    /// Current pooling mode
    pub mode: String,
    /// Total connections across all pools
    pub total_connections: usize,
    /// Active (leased) connections
    pub active_leases: usize,
    /// Idle connections
    pub idle_connections: usize,
    /// Number of nodes in the pool
    pub node_count: usize,
    /// Total connection acquires
    pub acquires: u64,
    /// Total connection releases
    pub releases: u64,
    /// Failed acquire attempts
    pub acquire_failures: u64,
    /// Acquire timeouts
    pub acquire_timeouts: u64,
    /// Completed transactions (Transaction mode)
    pub transactions_completed: u64,
    /// Total statements executed
    pub statements_executed: u64,
    /// Average lease duration in milliseconds
    pub avg_lease_duration_ms: u64,
}
