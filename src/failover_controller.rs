//! Failover Controller - HeliosProxy
//!
//! Orchestrates failover operations including primary detection,
//! automatic rerouting, and transaction replay coordination.

#[cfg(test)]
use super::NodeRole;
use super::{NodeEndpoint, NodeId, ProxyError, Result};
use crate::backend::{BackendClient, BackendConfig};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, RwLock};

// TR (Transaction Replay) imports
use super::failover_replay::{FailoverReplay, ReplayConfig, ReplayResult};
use super::transaction_journal::TransactionJournal;

/// Failover configuration
///
/// Unified with `[auto_promote]` (and `[fleet]` quorum fencing) when enabled
/// via [`FailoverConfig::from_auto_promote`] and
/// [`FailoverController::from_auto_promote`]. Also usable directly through the
/// library API.
#[derive(Debug, Clone)]
pub struct FailoverConfig {
    /// Time to wait before initiating failover
    pub detection_time: Duration,
    /// Maximum time to wait for failover completion
    pub failover_timeout: Duration,
    /// Automatic failover (vs manual confirmation)
    pub auto_failover: bool,
    /// Prefer synchronous standbys for failover
    pub prefer_sync_standby: bool,
    /// Maximum LSN lag allowed for standby promotion (bytes)
    pub max_lag_bytes: u64,
    /// Retry failed failovers
    pub retry_failed: bool,
    /// Max retry attempts
    pub max_retries: u32,
    /// Maximum number of entries retained in the failover history ring
    /// buffer. Past this cap, the oldest entry is dropped as a new one is
    /// pushed — prevents unbounded growth under repeated health flapping.
    /// Must be > 0; a 0 is clamped up to 1 rather than rejected, since this
    /// struct has no fallible `validate()` of its own.
    pub max_history: usize,
}

/// Default cap on the failover history ring buffer.
pub const DEFAULT_MAX_HISTORY: usize = 100;

impl FailoverConfig {
    /// Build a [`FailoverConfig`] aligned with the daemon's `[auto_promote]` settings.
    pub fn from_auto_promote(ap: &crate::config::AutoPromoteConfig) -> Self {
        Self {
            detection_time: Duration::from_secs(ap.down_after_secs),
            failover_timeout: Duration::from_secs(ap.promote_timeout_secs),
            auto_failover: ap.enabled,
            prefer_sync_standby: ap.prefer_sync_standby,
            max_lag_bytes: ap.max_lag_bytes,
            retry_failed: ap.max_attempts > 1,
            max_retries: ap.max_attempts,
            max_history: DEFAULT_MAX_HISTORY,
        }
    }
}

impl Default for FailoverConfig {
    fn default() -> Self {
        Self {
            detection_time: Duration::from_secs(10),
            failover_timeout: Duration::from_secs(60),
            auto_failover: true,
            prefer_sync_standby: true,
            max_lag_bytes: 16 * 1024 * 1024, // 16MB
            retry_failed: true,
            max_retries: 3,
            max_history: DEFAULT_MAX_HISTORY,
        }
    }
}

/// Failover mode
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailoverMode {
    /// Automatic failover on primary failure
    Automatic,
    /// Manual failover (require confirmation)
    Manual,
    /// Disabled (no failover)
    Disabled,
}

/// Failover state
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailoverState {
    /// Normal operation
    Normal,
    /// Primary failure detected
    PrimaryFailed,
    /// Failover in progress
    InProgress,
    /// Waiting for standby to catch up
    WaitingForSync,
    /// Failover completed
    Completed,
    /// Failover failed
    Failed,
}

/// Failover event
#[derive(Debug, Clone)]
pub enum FailoverEvent {
    /// Primary failure detected
    PrimaryFailed { node_id: NodeId },
    /// Failover started
    FailoverStarted { from: NodeId, to: NodeId },
    /// Waiting for standby sync
    WaitingForSync { standby: NodeId, lag_bytes: u64 },
    /// Standby promoted
    StandbyPromoted { new_primary: NodeId },
    /// Failover completed
    FailoverCompleted { duration_ms: u64 },
    /// Failover failed
    FailoverFailed { reason: String },
    /// Old primary recovered (split-brain prevention)
    OldPrimaryRecovered { node_id: NodeId },
}

/// Failover candidate information
#[derive(Debug, Clone)]
pub struct FailoverCandidate {
    /// Node ID
    pub node_id: NodeId,
    /// Node endpoint
    pub endpoint: NodeEndpoint,
    /// Is synchronous standby
    pub is_sync: bool,
    /// Replication lag (bytes)
    pub lag_bytes: u64,
    /// Priority (lower = better)
    pub priority: u32,
    /// Last heartbeat
    pub last_heartbeat: Option<chrono::DateTime<chrono::Utc>>,
}

/// Failover history entry
#[derive(Debug, Clone)]
pub struct FailoverHistoryEntry {
    /// Failover ID
    pub id: uuid::Uuid,
    /// Start time
    pub started_at: chrono::DateTime<chrono::Utc>,
    /// End time
    pub ended_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Old primary
    pub old_primary: NodeId,
    /// New primary
    pub new_primary: Option<NodeId>,
    /// Result
    pub success: bool,
    /// Error message (if failed)
    pub error: Option<String>,
}

/// Failover Controller
pub struct FailoverController {
    /// Configuration
    config: FailoverConfig,
    /// Current state
    state: Arc<RwLock<FailoverState>>,
    /// Current primary node
    current_primary: Arc<RwLock<Option<NodeId>>>,
    /// Failover candidates (standbys)
    candidates: Arc<RwLock<HashMap<NodeId, FailoverCandidate>>>,
    /// Event channel sender
    event_tx: mpsc::Sender<FailoverEvent>,
    /// Event channel receiver
    event_rx: Option<mpsc::Receiver<FailoverEvent>>,
    /// Failover count
    failover_count: AtomicU64,
    /// Failover history (bounded ring buffer; oldest entries are dropped
    /// past `config.max_history`, which `new()` normalises to be >= 1)
    history: Arc<RwLock<VecDeque<FailoverHistoryEntry>>>,
    /// Optional backend-connection template. Host/port are swapped to
    /// a candidate's endpoint when running `pg_promote()` or polling
    /// `pg_last_wal_replay_lsn()`. When `None`, all backend-talking
    /// paths become no-ops that log and succeed — preserving the
    /// pre-T0-TR4 behaviour for unit tests.
    backend_template: Option<BackendConfig>,
}

impl FailoverController {
    /// Create a new failover controller
    pub fn new(mut config: FailoverConfig) -> Self {
        let (event_tx, event_rx) = mpsc::channel(100);
        // Floor at 1 rather than reject: FailoverConfig has no fallible
        // constructor, so a 0 here (e.g. from a caller that didn't use
        // `..Default::default()`) degrades to "keep only the latest entry"
        // instead of silently disabling the cap. Normalised into `config`
        // itself (rather than kept as a second copy alongside it) so every
        // reader of `self.config.max_history` sees the same floored value.
        config.max_history = config.max_history.max(1);

        Self {
            config,
            state: Arc::new(RwLock::new(FailoverState::Normal)),
            current_primary: Arc::new(RwLock::new(None)),
            candidates: Arc::new(RwLock::new(HashMap::new())),
            event_tx,
            event_rx: Some(event_rx),
            failover_count: AtomicU64::new(0),
            history: Arc::new(RwLock::new(VecDeque::new())),
            backend_template: None,
        }
    }

    /// Build a controller unified with the daemon's `[auto_promote]` config.
    pub fn from_auto_promote(ap: &crate::config::AutoPromoteConfig) -> Self {
        Self::new(FailoverConfig::from_auto_promote(ap))
    }

    /// Mirror the daemon's current candidate topology and lag samples into this
    /// controller so events, candidate state, and history stay unified.
    pub async fn sync_promotion_candidates(&self, nodes: &[crate::auto_promote::PromoNode]) {
        let mut candidates = self.candidates.write().await;
        candidates.clear();
        for node in nodes {
            if !node.enabled || node.role != crate::config::NodeRole::Standby {
                continue;
            }
            let addr = node.address();
            let node_id = crate::journal_capture::node_id_for_backend(&addr);
            candidates.insert(
                node_id,
                FailoverCandidate {
                    node_id,
                    endpoint: NodeEndpoint::new(&node.host, node.port)
                        .with_role(crate::NodeRole::Standby),
                    is_sync: node.synchronous,
                    lag_bytes: node.lag_bytes.unwrap_or(u64::MAX),
                    priority: (i32::MAX as i64 - node.priority as i64).clamp(0, u32::MAX as i64)
                        as u32,
                    last_heartbeat: Some(chrono::Utc::now()),
                },
            );
        }
    }

    /// Record an `[auto_promote]` / `[fleet]` promotion attempt outcome into
    /// this controller's bounded history ring, counters, and event stream.
    pub async fn record_promotion_outcome(
        &self,
        old_primary: &str,
        target: Option<&str>,
        success: bool,
        error: Option<String>,
        duration_ms: u64,
    ) {
        let old_id = crate::journal_capture::node_id_for_backend(old_primary);
        let new_id = target.map(crate::journal_capture::node_id_for_backend);
        let now = chrono::Utc::now();
        {
            let mut history = self.history.write().await;
            history.push_back(FailoverHistoryEntry {
                id: uuid::Uuid::new_v4(),
                started_at: now - chrono::Duration::milliseconds(duration_ms as i64),
                ended_at: Some(now),
                old_primary: old_id,
                new_primary: new_id,
                success,
                error: error.clone(),
            });
            while history.len() > self.config.max_history {
                history.pop_front();
            }
        }
        if success {
            if let Some(new_primary) = new_id {
                *self.current_primary.write().await = Some(new_primary);
                *self.state.write().await = FailoverState::Completed;
                self.failover_count.fetch_add(1, Ordering::SeqCst);
                let _ = self
                    .event_tx
                    .try_send(FailoverEvent::StandbyPromoted { new_primary });
            }
            let _ = self
                .event_tx
                .try_send(FailoverEvent::FailoverCompleted { duration_ms });
        } else {
            *self.state.write().await = FailoverState::Failed;
            let _ = self.event_tx.try_send(FailoverEvent::FailoverFailed {
                reason: error.unwrap_or_else(|| "promotion refused".to_string()),
            });
        }
    }

    /// Attach a backend-connection template so sync-wait and promotion
    /// can actually run SQL against the candidate.
    pub fn with_backend_template(mut self, template: BackendConfig) -> Self {
        self.backend_template = Some(template);
        self
    }

    /// Build a BackendConfig for a specific node's endpoint. Returns
    /// `None` when no template is configured (the no-op / test path).
    fn backend_config_for(&self, endpoint: &NodeEndpoint) -> Option<BackendConfig> {
        self.backend_template.as_ref().map(|t| {
            let mut c = t.clone();
            c.host = endpoint.host.clone();
            c.port = endpoint.port;
            c
        })
    }

    /// Set the current primary
    /// The error for an operation on `node` that needs a connection the
    /// controller cannot open: no backend template, or a node that is not
    /// a registered candidate.
    fn unreachable(node: NodeId, what: &str) -> ProxyError {
        ProxyError::FailoverFailed(format!(
            "cannot {} on node {:?}: no backend connection (attach one with \
             FailoverController::with_backend_template and register the node \
             as a candidate)",
            what, node
        ))
    }

    pub async fn set_primary(&self, node_id: NodeId) {
        *self.current_primary.write().await = Some(node_id);
        tracing::info!("Primary set to {:?}", node_id);
    }

    /// Get the current primary
    pub async fn get_primary(&self) -> Option<NodeId> {
        *self.current_primary.read().await
    }

    /// Register a failover candidate (standby)
    pub async fn register_candidate(&self, candidate: FailoverCandidate) {
        let node_id = candidate.node_id;
        self.candidates.write().await.insert(node_id, candidate);
        tracing::debug!("Registered failover candidate {:?}", node_id);
    }

    /// Remove a failover candidate
    pub async fn remove_candidate(&self, node_id: &NodeId) {
        self.candidates.write().await.remove(node_id);
    }

    /// Update candidate lag
    pub async fn update_candidate_lag(&self, node_id: &NodeId, lag_bytes: u64) {
        if let Some(candidate) = self.candidates.write().await.get_mut(node_id) {
            candidate.lag_bytes = lag_bytes;
            candidate.last_heartbeat = Some(chrono::Utc::now());
        }
    }

    /// Get current state
    pub async fn state(&self) -> FailoverState {
        *self.state.read().await
    }

    /// Handle primary failure
    pub async fn on_primary_failed(&self, node_id: NodeId) -> Result<()> {
        let current_primary = self.current_primary.read().await;
        if *current_primary != Some(node_id) {
            return Ok(()); // Not the current primary
        }
        drop(current_primary);

        *self.state.write().await = FailoverState::PrimaryFailed;

        let _ = self
            .event_tx
            .send(FailoverEvent::PrimaryFailed { node_id })
            .await;

        tracing::warn!("Primary node {:?} failed", node_id);

        if self.config.auto_failover {
            self.initiate_failover().await?;
        }

        Ok(())
    }

    /// Initiate failover to best candidate
    pub async fn initiate_failover(&self) -> Result<()> {
        let old_primary =
            self.current_primary.read().await.ok_or_else(|| {
                ProxyError::FailoverFailed("No primary to failover from".to_string())
            })?;

        // Select best candidate
        let candidate = self.select_best_candidate().await?;
        let new_primary = candidate.node_id;

        *self.state.write().await = FailoverState::InProgress;

        let _ = self
            .event_tx
            .send(FailoverEvent::FailoverStarted {
                from: old_primary,
                to: new_primary,
            })
            .await;

        let start = chrono::Utc::now();

        // Record history entry
        let history_entry = FailoverHistoryEntry {
            id: uuid::Uuid::new_v4(),
            started_at: start,
            ended_at: None,
            old_primary,
            new_primary: Some(new_primary),
            success: false,
            error: None,
        };
        // Captured up front so this specific entry can be closed out by id
        // below — with overlapping failovers, another entry may be pushed
        // (or popped off the front, once at capacity) before this one
        // completes, so `last_mut()` is not safe to use.
        let history_id = history_entry.id;
        {
            let mut history = self.history.write().await;
            history.push_back(history_entry);
            while history.len() > self.config.max_history {
                history.pop_front();
            }
        }

        // Check lag
        if candidate.lag_bytes > self.config.max_lag_bytes {
            *self.state.write().await = FailoverState::WaitingForSync;

            let _ = self
                .event_tx
                .send(FailoverEvent::WaitingForSync {
                    standby: new_primary,
                    lag_bytes: candidate.lag_bytes,
                })
                .await;

            // Wait for sync (with timeout)
            let sync_result = self.wait_for_sync(new_primary).await;
            if let Err(e) = sync_result {
                self.fail_failover(history_id, &e.to_string()).await;
                return Err(e);
            }
        }

        // Promote standby
        if let Err(e) = self.promote_standby(new_primary).await {
            self.fail_failover(history_id, &e.to_string()).await;
            return Err(e);
        }

        // Complete failover
        *self.current_primary.write().await = Some(new_primary);
        *self.state.write().await = FailoverState::Completed;
        self.failover_count.fetch_add(1, Ordering::SeqCst);

        let duration = chrono::Utc::now()
            .signed_duration_since(start)
            .num_milliseconds() as u64;

        // Update history — looked up by id (see comment at push site above).
        self.close_history_entry(history_id, true, None).await;

        let _ = self
            .event_tx
            .send(FailoverEvent::StandbyPromoted { new_primary })
            .await;

        let _ = self
            .event_tx
            .send(FailoverEvent::FailoverCompleted {
                duration_ms: duration,
            })
            .await;

        tracing::info!(
            "Failover completed: {:?} -> {:?} in {}ms",
            old_primary,
            new_primary,
            duration
        );

        // Reset state after a moment
        tokio::spawn({
            let state = self.state.clone();
            async move {
                tokio::time::sleep(Duration::from_secs(1)).await;
                *state.write().await = FailoverState::Normal;
            }
        });

        Ok(())
    }

    /// Select the best failover candidate
    async fn select_best_candidate(&self) -> Result<FailoverCandidate> {
        let candidates = self.candidates.read().await;

        if candidates.is_empty() {
            return Err(ProxyError::FailoverFailed(
                "No failover candidates available".to_string(),
            ));
        }

        // Sort by: sync status, lag, priority
        let mut sorted: Vec<_> = candidates.values().cloned().collect();
        sorted.sort_by(|a, b| {
            // Prefer sync standbys
            if self.config.prefer_sync_standby && a.is_sync != b.is_sync {
                return b.is_sync.cmp(&a.is_sync);
            }
            // Then by lag
            if a.lag_bytes != b.lag_bytes {
                return a.lag_bytes.cmp(&b.lag_bytes);
            }
            // Then by priority
            a.priority.cmp(&b.priority)
        });

        sorted
            .first()
            .cloned()
            .ok_or_else(|| ProxyError::FailoverFailed("No eligible candidates".to_string()))
    }

    /// Wait for a standby to catch up before promotion.
    ///
    /// Polls `pg_last_wal_replay_lsn()` on the candidate at 200 ms
    /// cadence. The same LSN observed across three consecutive polls
    /// (`stable_polls >= 2`, i.e. two repeat observations) is treated
    /// as "caught up as far as it can go" (the primary is presumed
    /// dead, so no new WAL is arriving). Bounded by
    /// `config.failover_timeout`.
    ///
    /// Without a backend template ([`Self::with_backend_template`]) the
    /// standby cannot be reached, so the wait fails: a failover is never
    /// reported as synchronised when nothing was checked.
    async fn wait_for_sync(&self, standby: NodeId) -> Result<()> {
        let endpoint = self
            .candidates
            .read()
            .await
            .get(&standby)
            .map(|c| c.endpoint.clone());
        let cfg = match endpoint.as_ref().and_then(|e| self.backend_config_for(e)) {
            Some(c) => c,
            None => return Err(Self::unreachable(standby, "check its replay position")),
        };

        let overall = self.config.failover_timeout;
        tokio::time::timeout(overall, Self::poll_until_caught_up(cfg))
            .await
            .map_err(|_| ProxyError::Timeout("standby sync timeout".to_string()))??;
        Ok(())
    }

    /// Connect to the candidate and poll `pg_last_wal_replay_lsn()`
    /// until it stabilises across three consecutive 200 ms polls
    /// (two repeat observations of the same LSN).
    async fn poll_until_caught_up(cfg: BackendConfig) -> Result<()> {
        let mut client = BackendClient::connect(&cfg)
            .await
            .map_err(|e| ProxyError::Failover(format!("connect to candidate: {}", e)))?;

        let mut last: Option<String> = None;
        let mut stable_polls = 0u32;
        loop {
            let value = client
                .query_scalar("SELECT pg_last_wal_replay_lsn()::text")
                .await
                .map_err(|e| ProxyError::Failover(format!("wal lsn probe: {}", e)))?;
            let lsn = value
                .into_string()
                .ok_or_else(|| ProxyError::Failover("null WAL replay LSN".into()))?;

            if last.as_ref() == Some(&lsn) {
                stable_polls += 1;
                if stable_polls >= 2 {
                    tracing::info!(lsn = %lsn, "standby caught up");
                    client.close().await;
                    return Ok(());
                }
            } else {
                stable_polls = 0;
                last = Some(lsn);
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// Promote a standby to primary via `pg_promote()`.
    ///
    /// Uses `pg_promote(wait => true, wait_seconds => N)` so the server
    /// waits for promotion to complete before returning. Verifies
    /// post-promotion by re-running `pg_is_in_recovery()` (must now be
    /// `false`) on a fresh connection.
    ///
    /// Without a backend template ([`Self::with_backend_template`]) the
    /// standby cannot be reached, so the promotion fails: nothing is
    /// reported as promoted that was not.
    async fn promote_standby(&self, standby: NodeId) -> Result<()> {
        let endpoint = self
            .candidates
            .read()
            .await
            .get(&standby)
            .map(|c| c.endpoint.clone());
        let cfg = match endpoint.as_ref().and_then(|e| self.backend_config_for(e)) {
            Some(c) => c,
            None => return Err(Self::unreachable(standby, "promote it")),
        };

        let wait_secs = self.config.failover_timeout.as_secs().clamp(10, 300);
        let mut client = BackendClient::connect(&cfg)
            .await
            .map_err(|e| ProxyError::FailoverFailed(format!("connect to promote: {}", e)))?;

        let sql = format!("SELECT pg_promote(true, {})", wait_secs);
        let value = client
            .query_scalar(&sql)
            .await
            .map_err(|e| ProxyError::FailoverFailed(format!("pg_promote: {}", e)))?;
        let promoted = value
            .as_bool("pg_promote")
            .map_err(|e| ProxyError::FailoverFailed(format!("pg_promote result: {}", e)))?
            .unwrap_or(false);
        client.close().await;

        if !promoted {
            return Err(ProxyError::FailoverFailed(
                "pg_promote returned false".to_string(),
            ));
        }

        // Verify on a fresh connection that the node is no longer in recovery.
        let mut verify = BackendClient::connect(&cfg)
            .await
            .map_err(|e| ProxyError::FailoverFailed(format!("connect to verify: {}", e)))?;
        let in_recovery = verify
            .query_scalar("SELECT pg_is_in_recovery()")
            .await
            .map_err(|e| ProxyError::FailoverFailed(format!("verify probe: {}", e)))?;
        verify.close().await;
        let still_standby = in_recovery
            .as_bool("pg_is_in_recovery")
            .map_err(|e| ProxyError::FailoverFailed(format!("verify bool: {}", e)))?
            .unwrap_or(true);
        if still_standby {
            return Err(ProxyError::FailoverFailed(
                "post-promote pg_is_in_recovery still true".to_string(),
            ));
        }

        tracing::info!(node = ?standby, "standby promoted to primary");
        Ok(())
    }

    /// Fail the failover. `id` identifies the history entry to close out —
    /// see the comment at the push site in `initiate_failover`.
    async fn fail_failover(&self, id: uuid::Uuid, reason: &str) {
        *self.state.write().await = FailoverState::Failed;

        self.close_history_entry(id, false, Some(reason.to_string()))
            .await;

        let _ = self
            .event_tx
            .send(FailoverEvent::FailoverFailed {
                reason: reason.to_string(),
            })
            .await;

        tracing::error!("Failover failed: {}", reason);
    }

    /// Handle old primary recovery (split-brain prevention).
    ///
    /// PostgreSQL has no built-in "demote the current primary" command —
    /// re-joining as a standby requires stopping the process and
    /// re-initialising (`pg_rewind` or `pg_basebackup`). This method
    /// therefore cannot fully automate demotion. What it CAN do:
    ///
    /// 1. Connect to the recovered node and verify whether it still
    ///    believes it is the primary (`pg_is_in_recovery() = false`).
    /// 2. Emit `OldPrimaryRecovered` so operators (or an external
    ///    orchestrator like Patroni / pg_auto_failover) can react.
    ///
    /// This is deliberately read-only. Rewriting WAL on a live cluster
    /// without operator oversight is the canonical way to lose data;
    /// the proxy refuses to do it.
    pub async fn on_old_primary_recovered(&self, node_id: NodeId) {
        let _ = self
            .event_tx
            .send(FailoverEvent::OldPrimaryRecovered { node_id })
            .await;
        tracing::warn!(
            "old primary {:?} recovered — must be demoted out-of-band to prevent split-brain",
            node_id
        );

        // Best-effort: if we have an endpoint and template, probe to
        // confirm recovery state and shout extra-loud if it still
        // thinks it's primary.
        let endpoint = self
            .candidates
            .read()
            .await
            .get(&node_id)
            .map(|c| c.endpoint.clone());
        let cfg = match endpoint.as_ref().and_then(|e| self.backend_config_for(e)) {
            Some(c) => c,
            None => return, // no backend template → nothing more to do
        };

        match BackendClient::connect(&cfg).await {
            Ok(mut client) => {
                let in_recovery_result = client.query_scalar("SELECT pg_is_in_recovery()").await;
                client.close().await;
                if let Ok(tv) = in_recovery_result {
                    if let Ok(Some(false)) = tv.as_bool("pg_is_in_recovery") {
                        tracing::error!(
                            "split-brain hazard: node {:?} recovered and still reports primary (pg_is_in_recovery=false). Shut it down or use pg_rewind before reintroducing.",
                            node_id
                        );
                    }
                }
            }
            Err(e) => {
                tracing::debug!(
                    error = %e,
                    "could not connect to recovered node for split-brain probe"
                );
            }
        }
    }

    /// Manual failover to specific node
    pub async fn manual_failover(&self, target: NodeId) -> Result<()> {
        // Verify target is a valid candidate
        let candidates = self.candidates.read().await;
        if !candidates.contains_key(&target) {
            return Err(ProxyError::FailoverFailed(format!(
                "Node {:?} is not a valid failover candidate",
                target
            )));
        }
        drop(candidates);

        // Force failover to specific node
        *self.state.write().await = FailoverState::InProgress;

        let old_primary = self.current_primary.read().await.unwrap_or(NodeId::new());

        let _ = self
            .event_tx
            .send(FailoverEvent::FailoverStarted {
                from: old_primary,
                to: target,
            })
            .await;

        if let Err(e) = self.promote_standby(target).await {
            *self.state.write().await = FailoverState::Failed;
            let _ = self
                .event_tx
                .send(FailoverEvent::FailoverFailed {
                    reason: e.to_string(),
                })
                .await;
            return Err(e);
        }

        *self.current_primary.write().await = Some(target);
        *self.state.write().await = FailoverState::Completed;
        self.failover_count.fetch_add(1, Ordering::SeqCst);

        Ok(())
    }

    /// Get failover count
    pub fn failover_count(&self) -> u64 {
        self.failover_count.load(Ordering::SeqCst)
    }

    /// Close out the history entry with the given id — never "the last
    /// entry", since overlapping failovers can complete out of order and a
    /// full ring buffer can push the entry we started with off the front
    /// before we get back here. A miss (already evicted) is a silent no-op.
    /// O(n) linear scan under the write lock, n = `config.max_history`
    /// (default 100) — fine at that size; couples completion cost to
    /// whatever the cap is, so worth revisiting with an id->index map if a
    /// much larger cap is ever needed.
    async fn close_history_entry(&self, id: uuid::Uuid, success: bool, error: Option<String>) {
        let mut history = self.history.write().await;
        if let Some(entry) = history.iter_mut().find(|e| e.id == id) {
            entry.ended_at = Some(chrono::Utc::now());
            entry.success = success;
            entry.error = error;
        }
    }

    /// Get failover history (oldest first; bounded by `max_history`)
    pub async fn history(&self) -> Vec<FailoverHistoryEntry> {
        self.history.read().await.iter().cloned().collect()
    }

    /// Take the event receiver
    pub fn take_event_receiver(&mut self) -> Option<mpsc::Receiver<FailoverEvent>> {
        self.event_rx.take()
    }

    /// Coordinate transaction replay after failover (TR integration)
    ///
    /// This method orchestrates the replay of in-flight transactions on a new primary
    /// after a failover event. It ensures transaction atomicity by:
    /// 1. Getting all active transactions from the journal that were on the failed node
    /// 2. Waiting for the new primary to catch up to the required LSN
    /// 3. Replaying each transaction's statements on the new primary
    /// 4. Verifying results match the original execution (via checksums)
    pub async fn coordinate_failover_replay(
        &self,
        journal: &TransactionJournal,
        failed_node: NodeId,
        new_primary_endpoint: &NodeEndpoint,
    ) -> Result<CoordinatedReplayResult> {
        let start = std::time::Instant::now();

        tracing::info!(
            "Starting coordinated replay: failed_node={:?}, new_primary={:?}",
            failed_node,
            new_primary_endpoint.id
        );

        // 1. Get all active transactions that were on the failed node
        let affected_txs = journal.get_transactions_for_node(failed_node).await;

        if affected_txs.is_empty() {
            tracing::info!("No active transactions to replay");
            return Ok(CoordinatedReplayResult {
                total_transactions: 0,
                successful_replays: 0,
                failed_replays: 0,
                transaction_results: vec![],
                duration_ms: start.elapsed().as_millis() as u64,
                new_primary: new_primary_endpoint.id,
            });
        }

        tracing::info!("Found {} active transactions to replay", affected_txs.len());

        // 2. Get the maximum LSN we need to wait for
        let max_lsn = affected_txs
            .iter()
            .map(|tx| tx.start_lsn)
            .max()
            .unwrap_or(0);

        // 3. Wait for the new primary to catch up to this LSN
        self.wait_for_lsn_catchup(new_primary_endpoint.id, max_lsn)
            .await?;

        // 4. Create replay manager and replay each transaction
        // It reaches the new primary through this controller's backend
        // template (a replay without one fails every statement).
        let mut replay_manager = FailoverReplay::new(ReplayConfig {
            verify_results: true,
            statement_timeout_ms: 30000,
            retry_on_error: true,
            max_retries: 3,
            skip_read_only: false,
            wait_for_wal_sync: false, // Already waited above
            max_wal_lag_bytes: 0,
        });
        if let Some(template) = &self.backend_template {
            replay_manager = replay_manager.with_backend_template(template.clone());
            replay_manager
                .register_endpoint(new_primary_endpoint.id, new_primary_endpoint.clone())
                .await;
        }

        let mut transaction_results = Vec::new();
        let mut successful_replays = 0;
        let mut failed_replays = 0;

        for tx_journal in affected_txs {
            let tx_id = tx_journal.tx_id;

            tracing::debug!(
                "Replaying transaction {:?} with {} entries",
                tx_id,
                tx_journal.entries.len()
            );

            // Start and execute replay
            match replay_manager
                .start_replay(tx_journal, new_primary_endpoint.id)
                .await
            {
                Ok(_) => match replay_manager.execute_replay(tx_id).await {
                    Ok(result) => {
                        if result.success {
                            successful_replays += 1;
                            tracing::debug!("Transaction {:?} replayed successfully", tx_id);
                        } else {
                            failed_replays += 1;
                            tracing::warn!(
                                "Transaction {:?} replay failed: {:?}",
                                tx_id,
                                result.error
                            );
                        }
                        transaction_results.push(result);
                    }
                    Err(e) => {
                        failed_replays += 1;
                        tracing::error!("Failed to execute replay for {:?}: {}", tx_id, e);
                        transaction_results.push(ReplayResult {
                            tx_id,
                            success: false,
                            statements_replayed: 0,
                            statements_skipped: 0,
                            statements_failed: 0,
                            verification_failures: 0,
                            duration_ms: 0,
                            error: Some(e.to_string()),
                            statement_results: vec![],
                        });
                    }
                },
                Err(e) => {
                    failed_replays += 1;
                    tracing::error!("Failed to start replay for {:?}: {}", tx_id, e);
                    transaction_results.push(ReplayResult {
                        tx_id,
                        success: false,
                        statements_replayed: 0,
                        statements_skipped: 0,
                        statements_failed: 0,
                        verification_failures: 0,
                        duration_ms: 0,
                        error: Some(e.to_string()),
                        statement_results: vec![],
                    });
                }
            }
        }

        let duration_ms = start.elapsed().as_millis() as u64;

        tracing::info!(
            "Coordinated replay completed: {}/{} successful in {}ms",
            successful_replays,
            successful_replays + failed_replays,
            duration_ms
        );

        Ok(CoordinatedReplayResult {
            total_transactions: successful_replays + failed_replays,
            successful_replays,
            failed_replays,
            transaction_results,
            duration_ms,
            new_primary: new_primary_endpoint.id,
        })
    }

    /// Wait for a node to catch up to a specific LSN
    async fn wait_for_lsn_catchup(&self, node: NodeId, target_lsn: u64) -> Result<()> {
        if target_lsn == 0 {
            return Ok(());
        }

        tracing::debug!(
            "Waiting for node {:?} to catch up to LSN {}",
            node,
            target_lsn
        );

        let endpoint = self
            .candidates
            .read()
            .await
            .get(&node)
            .map(|c| c.endpoint.clone());
        let cfg = match endpoint.as_ref().and_then(|e| self.backend_config_for(e)) {
            Some(c) => c,
            None => return Err(Self::unreachable(node, "check its WAL position")),
        };
        let timeout = self.config.failover_timeout;
        tokio::time::timeout(timeout, Self::poll_until_lsn(cfg, target_lsn))
            .await
            .map_err(|_| {
                ProxyError::Timeout(format!(
                    "Timeout waiting for node {:?} to catch up to LSN {}",
                    node, target_lsn
                ))
            })?
    }

    /// Poll the node's WAL position every 100 ms until it reaches
    /// `target_lsn`: the replay position while it is in recovery, its
    /// current WAL position once it is a primary.
    async fn poll_until_lsn(cfg: BackendConfig, target_lsn: u64) -> Result<()> {
        let mut client = BackendClient::connect(&cfg)
            .await
            .map_err(|e| ProxyError::Failover(format!("connect to node: {}", e)))?;
        loop {
            let value = client
                .query_scalar(
                    "SELECT (CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn() \
                     ELSE pg_current_wal_lsn() END)::text",
                )
                .await
                .map_err(|e| ProxyError::Failover(format!("wal position probe: {}", e)))?;
            let text = value
                .into_string()
                .ok_or_else(|| ProxyError::Failover("null WAL position".into()))?;
            let lsn = crate::server::parse_pg_lsn(&text).ok_or_else(|| {
                ProxyError::Failover(format!("unreadable WAL position {:?}", text))
            })?;
            if lsn >= target_lsn {
                tracing::debug!(lsn = %text, target_lsn, "node caught up");
                client.close().await;
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

/// Result of coordinated transaction replay after failover
#[derive(Debug, Clone)]
pub struct CoordinatedReplayResult {
    /// Total number of transactions replayed
    pub total_transactions: usize,
    /// Number of successful replays
    pub successful_replays: usize,
    /// Number of failed replays
    pub failed_replays: usize,
    /// Per-transaction replay results
    pub transaction_results: Vec<ReplayResult>,
    /// Total duration (ms)
    pub duration_ms: u64,
    /// New primary node ID
    pub new_primary: NodeId,
}

impl CoordinatedReplayResult {
    /// Check if all transactions were replayed successfully
    pub fn all_successful(&self) -> bool {
        self.failed_replays == 0
    }

    /// Get the success rate as a percentage
    pub fn success_rate(&self) -> f64 {
        if self.total_transactions == 0 {
            100.0
        } else {
            (self.successful_replays as f64 / self.total_transactions as f64) * 100.0
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_config_default() {
        let config = FailoverConfig::default();
        assert!(config.auto_failover);
        assert!(config.prefer_sync_standby);
        assert_eq!(config.max_retries, 3);
    }

    #[tokio::test]
    async fn test_set_get_primary() {
        let controller = FailoverController::new(FailoverConfig::default());
        let node_id = NodeId::new();

        controller.set_primary(node_id).await;
        assert_eq!(controller.get_primary().await, Some(node_id));
    }

    #[tokio::test]
    async fn test_register_candidate() {
        let controller = FailoverController::new(FailoverConfig::default());
        let node_id = NodeId::new();

        let candidate = FailoverCandidate {
            node_id,
            endpoint: NodeEndpoint::new("localhost", 5432).with_role(NodeRole::Standby),
            is_sync: true,
            lag_bytes: 0,
            priority: 1,
            last_heartbeat: None,
        };

        controller.register_candidate(candidate).await;

        let candidates = controller.candidates.read().await;
        assert!(candidates.contains_key(&node_id));
    }

    #[tokio::test]
    async fn test_state_transitions() {
        let controller = FailoverController::new(FailoverConfig::default());

        assert_eq!(controller.state().await, FailoverState::Normal);

        *controller.state.write().await = FailoverState::PrimaryFailed;
        assert_eq!(controller.state().await, FailoverState::PrimaryFailed);
    }

    #[tokio::test]
    async fn test_select_best_candidate() {
        let controller = FailoverController::new(FailoverConfig::default());

        let sync_node = NodeId::new();
        let async_node = NodeId::new();

        controller
            .register_candidate(FailoverCandidate {
                node_id: async_node,
                endpoint: NodeEndpoint::new("async", 5432),
                is_sync: false,
                lag_bytes: 100,
                priority: 1,
                last_heartbeat: None,
            })
            .await;

        controller
            .register_candidate(FailoverCandidate {
                node_id: sync_node,
                endpoint: NodeEndpoint::new("sync", 5432),
                is_sync: true,
                lag_bytes: 50,
                priority: 2,
                last_heartbeat: None,
            })
            .await;

        let best = controller.select_best_candidate().await.unwrap();
        // Sync standby should be preferred
        assert_eq!(best.node_id, sync_node);
    }

    #[tokio::test]
    async fn test_coordinate_failover_replay_empty() {
        use super::super::transaction_journal::TransactionJournal;

        let controller = FailoverController::new(FailoverConfig::default());
        let journal = TransactionJournal::new();
        let failed_node = NodeId::new();
        let new_primary = NodeEndpoint::new("new-primary", 5432).with_role(NodeRole::Primary);

        // With no transactions, should succeed immediately
        let result = controller
            .coordinate_failover_replay(&journal, failed_node, &new_primary)
            .await
            .unwrap();

        assert_eq!(result.total_transactions, 0);
        assert_eq!(result.successful_replays, 0);
        assert_eq!(result.failed_replays, 0);
        assert!(result.all_successful());
        assert_eq!(result.success_rate(), 100.0);
    }

    #[tokio::test]
    async fn test_coordinate_failover_replay_with_transactions() {
        use super::super::transaction_journal::{JournalValue, TransactionJournal};
        use uuid::Uuid;

        let controller = FailoverController::new(FailoverConfig::default());
        let journal = TransactionJournal::new();
        let failed_node = NodeId::new();
        let new_primary = NodeEndpoint::new("new-primary", 5432).with_role(NodeRole::Primary);

        // Register the new primary as a candidate with zero lag
        controller
            .register_candidate(FailoverCandidate {
                node_id: new_primary.id,
                endpoint: new_primary.clone(),
                is_sync: true,
                lag_bytes: 0,
                priority: 1,
                last_heartbeat: None,
            })
            .await;

        // Create a transaction on the failed node
        let tx_id = Uuid::new_v4();
        let session_id = Uuid::new_v4();
        journal
            .begin_transaction(tx_id, session_id, failed_node, 100)
            .await
            .unwrap();
        journal
            .log_statement(
                tx_id,
                "INSERT INTO users (name) VALUES ('test')".to_string(),
                vec![JournalValue::Text("test".to_string())],
                Some(12345),
                Some(1),
                10,
            )
            .await
            .unwrap();

        // Coordinate replay: without a backend template the controller
        // cannot read the new primary's WAL position, so the replay is
        // refused before anything runs -- never a synthetic success.
        let err = controller
            .coordinate_failover_replay(&journal, failed_node, &new_primary)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("no backend connection"), "{err}");
    }

    #[test]
    fn test_coordinated_replay_result_methods() {
        let result = CoordinatedReplayResult {
            total_transactions: 10,
            successful_replays: 8,
            failed_replays: 2,
            transaction_results: vec![],
            duration_ms: 1000,
            new_primary: NodeId::new(),
        };

        assert!(!result.all_successful());
        assert_eq!(result.success_rate(), 80.0);

        let perfect = CoordinatedReplayResult {
            total_transactions: 5,
            successful_replays: 5,
            failed_replays: 0,
            transaction_results: vec![],
            duration_ms: 500,
            new_primary: NodeId::new(),
        };

        assert!(perfect.all_successful());
        assert_eq!(perfect.success_rate(), 100.0);
    }

    /// `history_max` must bound the ring buffer: pushing well past capacity
    /// keeps only the most recent `max_history` entries, oldest dropped
    /// first (FIFO). Before this fix `history` was an unbounded `Vec`
    /// pushed on every failover attempt and never trimmed.
    #[tokio::test]
    async fn test_history_cap_enforced() {
        let cap = 3usize;
        let mut controller = FailoverController::new(FailoverConfig {
            max_history: cap,
            max_lag_bytes: u64::MAX, // never wait for sync in this test
            ..Default::default()
        });
        // `initiate_failover()` sends 3 events per attempt into a
        // capacity-100 mpsc channel; drain it in the background so this
        // test stays robust if `cap` (and so the attempt count below) is
        // ever raised well past ~33 — an undrained receiver would otherwise
        // make `event_tx.send(..).await` block forever once full.
        let mut event_rx = controller.take_event_receiver().unwrap();
        tokio::spawn(async move { while event_rx.recv().await.is_some() {} });

        let primary = NodeId::new();
        controller.set_primary(primary).await;

        let standby = NodeId::new();
        controller
            .register_candidate(FailoverCandidate {
                node_id: standby,
                endpoint: NodeEndpoint::new("standby", 5432).with_role(NodeRole::Standby),
                is_sync: true,
                lag_bytes: 0,
                priority: 1,
                last_heartbeat: None,
            })
            .await;

        let total_attempts = cap + 5;
        let mut ids_in_order = Vec::with_capacity(total_attempts);
        for _ in 0..total_attempts {
            // No backend template: every attempt fails (and closes its entry).
            controller.initiate_failover().await.unwrap_err();
            // Snapshot the id of whatever was just appended (the newest
            // entry, i.e. the one with the latest `started_at`).
            let history = controller.history().await;
            ids_in_order.push(history.last().unwrap().id);
        }

        let history = controller.history().await;
        assert_eq!(
            history.len(),
            cap,
            "history must be capped at max_history, not grow unbounded"
        );

        // Only the last `cap` ids pushed should still be present — the
        // oldest (total_attempts - cap) were evicted FIFO.
        let expected_surviving = &ids_in_order[total_attempts - cap..];
        let actual_ids: Vec<_> = history.iter().map(|e| e.id).collect();
        assert_eq!(actual_ids, expected_surviving);
        for entry in &history {
            assert!(entry.ended_at.is_some() && !entry.success);
        }
    }

    /// Without a backend template the controller cannot reach a standby:
    /// a failover fails, its history entry is closed as failed, the state
    /// is `Failed`, and the primary is unchanged. Nothing is reported as
    /// promoted that was not.
    #[tokio::test]
    async fn test_failover_without_backend_fails_closed() {
        let mut controller = FailoverController::new(FailoverConfig {
            max_lag_bytes: u64::MAX,
            ..Default::default()
        });
        let mut event_rx = controller.take_event_receiver().unwrap();
        tokio::spawn(async move { while event_rx.recv().await.is_some() {} });
        let primary = NodeId::new();
        controller.set_primary(primary).await;
        let standby = NodeId::new();
        controller
            .register_candidate(FailoverCandidate {
                node_id: standby,
                endpoint: NodeEndpoint::new("standby", 5432).with_role(NodeRole::Standby),
                is_sync: true,
                lag_bytes: 0,
                priority: 1,
                last_heartbeat: None,
            })
            .await;

        let err = controller.initiate_failover().await.unwrap_err();
        assert!(err.to_string().contains("no backend connection"), "{err}");
        assert_eq!(controller.state().await, FailoverState::Failed);
        assert_eq!(controller.get_primary().await, Some(primary));
        assert_eq!(controller.failover_count(), 0);
        let history = controller.history().await;
        assert_eq!(history.len(), 1);
        assert!(!history[0].success && history[0].ended_at.is_some());
        assert!(history[0]
            .error
            .as_deref()
            .is_some_and(|e| e.contains("promote")));

        let err = controller.manual_failover(standby).await.unwrap_err();
        assert!(err.to_string().contains("no backend connection"), "{err}");
        assert_eq!(controller.state().await, FailoverState::Failed);
        assert_eq!(controller.get_primary().await, Some(primary));
    }

    /// With two overlapping failovers in flight, closing one out must not
    /// stamp the other's record. Before this fix, `.last_mut()` always
    /// mutated whatever was physically last in the `Vec` regardless of
    /// which logical failover had actually finished, so the entry started
    /// first could be silently overwritten (or left open forever) by the
    /// second failover's completion.
    #[tokio::test]
    async fn test_interleaved_failovers_close_correct_entries_by_id() {
        let controller = FailoverController::new(FailoverConfig::default());

        let node_x = NodeId::new();
        let node_y = NodeId::new();

        // Simulate two failovers that are simultaneously in flight: both
        // entries pushed (as `initiate_failover` does at the top of the
        // function) before either has completed.
        let entry_first_started = FailoverHistoryEntry {
            id: uuid::Uuid::new_v4(),
            started_at: chrono::Utc::now(),
            ended_at: None,
            old_primary: node_x,
            new_primary: Some(node_y),
            success: false,
            error: None,
        };
        let entry_second_started = FailoverHistoryEntry {
            id: uuid::Uuid::new_v4(),
            started_at: chrono::Utc::now(),
            ended_at: None,
            old_primary: node_y,
            new_primary: Some(node_x),
            success: false,
            error: None,
        };
        let first_id = entry_first_started.id;
        let second_id = entry_second_started.id;

        {
            let mut history = controller.history.write().await;
            history.push_back(entry_first_started);
            history.push_back(entry_second_started);
        }

        // The SECOND-started failover finishes FIRST (success), then the
        // FIRST-started one finishes LAST (failure) — the ordering a plain
        // `.last_mut()` would get wrong, since the entry physically last in
        // the buffer is `second_id` the whole time.
        controller.close_history_entry(second_id, true, None).await;
        controller
            .close_history_entry(first_id, false, Some("standby sync timeout".to_string()))
            .await;

        let history = controller.history().await;
        let first = history.iter().find(|e| e.id == first_id).unwrap();
        let second = history.iter().find(|e| e.id == second_id).unwrap();

        assert!(
            !first.success,
            "the first-started (later-closed) entry must record its own failure"
        );
        assert_eq!(first.error.as_deref(), Some("standby sync timeout"));
        assert!(first.ended_at.is_some());

        assert!(
            second.success,
            "the second-started (earlier-closed) entry must record its own success, \
             not be left untouched or overwritten by the other failover's outcome"
        );
        assert!(second.error.is_none());
        assert!(second.ended_at.is_some());
    }

    /// End-to-end regression: two failovers actually run concurrently
    /// through the public `initiate_failover()` API. Both must complete
    /// with their own history entry fully (and correctly) closed out,
    /// regardless of scheduling order — a real interleaving of the
    /// push-then-later-close sequence that `.last_mut()` could not handle.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_concurrent_initiate_failover_both_entries_closed() {
        let controller = Arc::new(FailoverController::new(FailoverConfig {
            max_lag_bytes: u64::MAX, // skip wait_for_sync so both finish fast
            ..Default::default()
        }));

        let primary = NodeId::new();
        controller.set_primary(primary).await;

        let standby = NodeId::new();
        controller
            .register_candidate(FailoverCandidate {
                node_id: standby,
                endpoint: NodeEndpoint::new("standby", 5432).with_role(NodeRole::Standby),
                is_sync: true,
                lag_bytes: 0,
                priority: 1,
                last_heartbeat: None,
            })
            .await;

        let c1 = controller.clone();
        let c2 = controller.clone();
        let (r1, r2) = tokio::join!(
            tokio::spawn(async move { c1.initiate_failover().await }),
            tokio::spawn(async move { c2.initiate_failover().await }),
        );
        // No backend template: both fail, and each closes its own entry.
        r1.unwrap().unwrap_err();
        r2.unwrap().unwrap_err();

        let history = controller.history().await;
        assert_eq!(
            history.len(),
            2,
            "both attempts must record their own entry"
        );
        for entry in &history {
            assert!(
                entry.ended_at.is_some(),
                "every completed failover's entry must be closed out, not left open \
                 because the wrong entry got mutated"
            );
            assert!(!entry.success, "both concurrent failovers failed here");
        }
        // And the two entries are genuinely distinct records.
        assert_ne!(history[0].id, history[1].id);
    }

    #[tokio::test]
    async fn from_auto_promote_mirrors_candidates_and_records_outcomes() {
        let ap = crate::config::AutoPromoteConfig {
            enabled: true,
            down_after_secs: 15,
            max_lag_bytes: 4096,
            prefer_sync_standby: true,
            ..Default::default()
        };
        let controller = FailoverController::from_auto_promote(&ap);
        controller
            .sync_promotion_candidates(&[crate::auto_promote::PromoNode {
                host: "10.0.0.2".into(),
                port: 5432,
                role: crate::config::NodeRole::Standby,
                enabled: true,
                lag_bytes: Some(128),
                priority: 10,
                synchronous: true,
            }])
            .await;
        controller
            .record_promotion_outcome("10.0.0.1:5432", Some("10.0.0.2:5432"), true, None, 250)
            .await;
        assert_eq!(controller.failover_count(), 1);
        assert_eq!(controller.history().await.len(), 1);
        assert!(controller.get_primary().await.is_some());
    }
}
