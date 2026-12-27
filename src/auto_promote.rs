//! Opt-in automatic standby promotion (`[auto_promote]`).
//!
//! Decision core + actions. The daemon loop that feeds it (primary-absence
//! clock, cooldown, attempt budget) lives in `server/promotion.rs`; everything
//! here is either pure (and unit-tested) or a bounded, single-shot action.
//!
//! Safety model (see [`crate::config::AutoPromoteConfig`]): the promoter acts
//! only when the authoritative topology has had no primary for
//! `down_after_secs` AND a fresh direct probe of every configured node finds
//! no writable primary. It then picks the standby with the highest replay LSN,
//! refuses it when its last-sampled lag is above `max_lag_bytes` (or unknown,
//! unless `allow_unknown_lag`), runs the optional fence hook, promotes, and
//! verifies the target left recovery. Single-proxy only; it can never fence
//! an old primary that is unreachable from here except through `fence_command`.

use crate::backend::{
    tls::default_client_config, BackendClient, BackendConfig, TextValue, TlsMode,
};
use crate::config::{AutoPromoteConfig, NodeRole, PromoteMethod, TopologyConfig};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// Schema version for persisted automatic-promotion vote records.
pub const VOTE_STATE_SCHEMA_VERSION: u32 = 1;
/// Maximum number of resolved outage votes retained for audit visibility.
pub const MAX_RESOLVED_VOTES: usize = 64;
/// Optional environment override for the durable promotion vote file path.
pub const VOTE_STATE_PATH_ENV: &str = "HELIOS_AUTO_PROMOTE_STATE_PATH";

static TMP_FILE_SEQ: AtomicU64 = AtomicU64::new(0);

/// One configured node as the promoter sees it.
#[derive(Debug, Clone)]
pub struct PromoNode {
    pub host: String,
    pub port: u16,
    pub role: NodeRole,
    pub enabled: bool,
    /// Last health-sampled replication lag in bytes (`None` = unknown).
    pub lag_bytes: Option<u64>,
    /// Operator priority override (higher wins among eligible standbys).
    pub priority: i32,
    /// True when marked `synchronous = true` in `[[nodes]]`.
    pub synchronous: bool,
}

impl PromoNode {
    pub fn address(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
}

/// Result of probing one node directly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NodeProbe {
    Unreachable,
    /// `pg_is_in_recovery() = false`: a writable primary.
    Primary,
    /// In recovery; `replay_lsn` is 0 when the backend cannot report it.
    Standby {
        replay_lsn: u64,
    },
}

/// A standby eligible in principle for promotion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    pub index: usize,
    pub replay_lsn: u64,
    pub lag_bytes: Option<u64>,
}

/// Why an attempt did not promote.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", content = "detail", rename_all = "snake_case")]
pub enum Refusal {
    /// A node answered as a writable primary; the topology will find it.
    PrimaryAlive(String),
    NoCandidate,
    LagTooHigh {
        node: String,
        lag_bytes: u64,
    },
    LagUnknown {
        node: String,
    },
    FenceFailed(String),
    PromoteFailed(String),
    VerifyFailed(String),
    /// This outage already committed a durable vote for a different standby.
    AlreadyVoted {
        outage_id: u64,
        target: String,
        requested: String,
    },
    /// This outage already promoted a standby; wait for topology discovery.
    AlreadyPromoted {
        outage_id: u64,
        target: String,
    },
    /// Persisting or loading the durable promotion vote state failed (fail closed).
    VoteStoreError(String),
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Refusal::PrimaryAlive(a) => write!(f, "{a} answers as a writable primary, or runs but could not be asked"),
            Refusal::NoCandidate => write!(f, "no reachable standby to promote"),
            Refusal::LagTooHigh { node, lag_bytes } => {
                write!(f, "best standby {node} lags {lag_bytes} bytes (over max_lag_bytes)")
            }
            Refusal::LagUnknown { node } => write!(
                f,
                "best standby {node} has no lag sample (set [health] user + [lag_routing], or allow_unknown_lag)"
            ),
            Refusal::FenceFailed(e) => write!(f, "fence failed: {e}"),
            Refusal::PromoteFailed(e) => write!(f, "promote failed: {e}"),
            Refusal::VerifyFailed(e) => write!(f, "post-promote verification failed: {e}"),
            Refusal::AlreadyVoted {
                outage_id,
                target,
                requested,
            } => write!(
                f,
                "outage {outage_id} already voted for {target}; refusing {requested}"
            ),
            Refusal::AlreadyPromoted { outage_id, target } => write!(
                f,
                "outage {outage_id} already promoted {target}; refusing duplicate promotion"
            ),
            Refusal::VoteStoreError(e) => write!(f, "promotion vote store error: {e}"),
        }
    }
}

/// Lifecycle of the single durable vote allowed per outage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VoteStatus {
    /// Target chosen and persisted before fencing/promoting; retries may target
    /// only this standby.
    Voted,
    /// Promote action is about to execute (or already dispatched); the old
    /// primary returning must not clear the vote automatically.
    Promoting,
    /// Target left recovery (or was confirmed primary); no further promotion
    /// is permitted for this outage.
    Promoted,
}

/// Durable record of the single standby selected for one primary outage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutageVote {
    pub outage_id: u64,
    pub old_primary: String,
    pub target: String,
    pub status: VoteStatus,
    pub attempts: u32,
}

/// Persisted promotion-vote state surviving proxy restarts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedVoteState {
    pub schema_version: u32,
    pub next_outage_id: u64,
    pub last_leader: Option<String>,
    pub active_outage_id: Option<u64>,
    pub active_old_primary: Option<String>,
    pub active_vote: Option<OutageVote>,
    #[serde(default)]
    pub resolved: Vec<OutageVote>,
}

impl Default for PersistedVoteState {
    fn default() -> Self {
        Self {
            schema_version: VOTE_STATE_SCHEMA_VERSION,
            next_outage_id: 0,
            last_leader: None,
            active_outage_id: None,
            active_old_primary: None,
            active_vote: None,
            resolved: Vec::new(),
        }
    }
}

impl PersistedVoteState {
    /// Verify schema version and internal consistency before trusting a loaded file.
    pub fn validate(&self) -> Result<(), String> {
        if self.schema_version != VOTE_STATE_SCHEMA_VERSION {
            return Err(format!(
                "unsupported vote state schema_version {} (expected {VOTE_STATE_SCHEMA_VERSION})",
                self.schema_version
            ));
        }
        if let Some(id) = self.active_outage_id {
            if id == 0 || id > self.next_outage_id {
                return Err(format!(
                    "invalid active_outage_id {id} (next_outage_id={})",
                    self.next_outage_id
                ));
            }
        }
        if let Some(v) = &self.active_vote {
            if v.outage_id == 0 || v.outage_id > self.next_outage_id {
                return Err(format!(
                    "invalid active_vote outage_id {} (next_outage_id={})",
                    v.outage_id, self.next_outage_id
                ));
            }
            if self.active_outage_id != Some(v.outage_id) {
                return Err(format!(
                    "active_vote outage_id {} does not match active_outage_id {:?}",
                    v.outage_id, self.active_outage_id
                ));
            }
            if v.target.trim().is_empty() {
                return Err("active_vote target is empty".into());
            }
        }
        Ok(())
    }

    /// Feed the authoritative topology leader (`None` when absent). Returns
    /// `true` when the durable state changed.
    pub fn observe_leader(&mut self, leader: Option<&str>, fallback_old_primary: &str) -> bool {
        match leader {
            Some(l) => {
                if let Some(vote) = self.active_vote.clone() {
                    if l == vote.old_primary && vote.status != VoteStatus::Voted {
                        // A flapping old primary must not clear a dispatched or
                        // completed promotion vote for this outage.
                        return false;
                    }
                    self.resolved.push(vote);
                    if self.resolved.len() > MAX_RESOLVED_VOTES {
                        let excess = self.resolved.len() - MAX_RESOLVED_VOTES;
                        self.resolved.drain(0..excess);
                    }
                    self.active_vote = None;
                    self.active_outage_id = None;
                    self.active_old_primary = None;
                    self.last_leader = Some(l.to_string());
                    return true;
                }
                let changed = self.active_outage_id.is_some()
                    || self.active_old_primary.is_some()
                    || self.last_leader.as_deref() != Some(l);
                self.active_outage_id = None;
                self.active_old_primary = None;
                self.last_leader = Some(l.to_string());
                changed
            }
            None => {
                if self.active_outage_id.is_none() {
                    self.next_outage_id = self.next_outage_id.saturating_add(1);
                    self.active_outage_id = Some(self.next_outage_id);
                    let old = self
                        .last_leader
                        .clone()
                        .unwrap_or_else(|| fallback_old_primary.to_string());
                    self.active_old_primary = Some(old);
                    return true;
                }
                false
            }
        }
    }

    /// Reserve (or confirm retry of) the single successor allowed for the active outage.
    pub fn authorize_vote(&mut self, candidate: &str, old_primary: &str) -> Result<u64, Refusal> {
        if candidate.trim().is_empty() {
            return Err(Refusal::NoCandidate);
        }
        if self.active_outage_id.is_none() {
            self.observe_leader(None, old_primary);
        }
        let outage_id = self.active_outage_id.unwrap_or(1);
        if let Some(v) = &mut self.active_vote {
            if v.status == VoteStatus::Promoted {
                return Err(Refusal::AlreadyPromoted {
                    outage_id: v.outage_id,
                    target: v.target.clone(),
                });
            }
            if v.target != candidate {
                return Err(Refusal::AlreadyVoted {
                    outage_id: v.outage_id,
                    target: v.target.clone(),
                    requested: candidate.to_string(),
                });
            }
            v.attempts = v.attempts.saturating_add(1);
            return Ok(v.outage_id);
        }
        let recorded_old = self
            .active_old_primary
            .clone()
            .unwrap_or_else(|| old_primary.to_string());
        self.active_vote = Some(OutageVote {
            outage_id,
            old_primary: recorded_old,
            target: candidate.to_string(),
            status: VoteStatus::Voted,
            attempts: 1,
        });
        Ok(outage_id)
    }

    /// Advance the active vote to [`VoteStatus::Promoting`] right before promotion runs.
    pub fn mark_promoting(&mut self, target: &str) -> Result<(), Refusal> {
        match &mut self.active_vote {
            Some(v) if v.status == VoteStatus::Promoted => Err(Refusal::AlreadyPromoted {
                outage_id: v.outage_id,
                target: v.target.clone(),
            }),
            Some(v) if v.target == target => {
                v.status = VoteStatus::Promoting;
                Ok(())
            }
            Some(v) => Err(Refusal::AlreadyVoted {
                outage_id: v.outage_id,
                target: v.target.clone(),
                requested: target.to_string(),
            }),
            None => Err(Refusal::VoteStoreError(
                "cannot mark promoting without an active vote".into(),
            )),
        }
    }

    /// Advance the active vote to [`VoteStatus::Promoted`] once promotion succeeds.
    pub fn mark_promoted(&mut self, target: &str) -> Result<(), Refusal> {
        match &mut self.active_vote {
            Some(v) if v.target == target => {
                v.status = VoteStatus::Promoted;
                Ok(())
            }
            Some(v) => Err(Refusal::AlreadyVoted {
                outage_id: v.outage_id,
                target: v.target.clone(),
                requested: target.to_string(),
            }),
            None => Err(Refusal::VoteStoreError(
                "cannot mark promoted without an active vote".into(),
            )),
        }
    }

    pub fn active_vote(&self) -> Option<&OutageVote> {
        self.active_vote.as_ref()
    }

    pub fn voted_target(&self) -> Option<&str> {
        self.active_vote.as_ref().map(|v| v.target.as_str())
    }
}

/// Resolve the durable promotion vote state path: an explicit
/// `[auto_promote] state_path` takes precedence; when omitted (or empty),
/// falls back to [`default_vote_state_path`].
pub fn resolve_vote_state_path(
    configured: Option<&std::path::Path>,
    node_addrs: &[String],
) -> PathBuf {
    match configured {
        Some(path) if !path.as_os_str().is_empty() => path.to_path_buf(),
        _ => default_vote_state_path(node_addrs),
    }
}

/// Derive a deterministic per-cluster default path for the durable promotion
/// vote store (`HELIOS_AUTO_PROMOTE_STATE_PATH` overrides it).
pub fn default_vote_state_path(node_addrs: &[String]) -> PathBuf {
    if let Some(explicit) = std::env::var_os(VOTE_STATE_PATH_ENV) {
        if !explicit.is_empty() {
            return PathBuf::from(explicit);
        }
    }
    let mut sorted = node_addrs.to_vec();
    sorted.sort();
    let mut hasher = Sha256::new();
    for addr in &sorted {
        hasher.update(addr.as_bytes());
        hasher.update(b"\n");
    }
    let digest = hasher.finalize();
    let mut key = String::with_capacity(16);
    for b in &digest[..8] {
        key.push_str(&format!("{b:02x}"));
    }
    let base = std::env::var_os("XDG_STATE_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("HOME")
                .filter(|v| !v.is_empty())
                .map(|h| PathBuf::from(h).join(".local").join("state"))
        })
        .unwrap_or_else(|| PathBuf::from(".helios-state"));
    base.join("heliosdb-proxy")
        .join(format!("promote-votes-{key}.json"))
}

/// Atomic file-backed (or in-memory for tests) store for [`PersistedVoteState`].
#[derive(Debug, Clone)]
pub struct PromotionVoteStore {
    path: Option<PathBuf>,
    state: PersistedVoteState,
}

impl PromotionVoteStore {
    /// Non-durable store for isolated unit tests and stateless callers.
    pub fn in_memory() -> Self {
        Self {
            path: None,
            state: PersistedVoteState::default(),
        }
    }

    /// Load an existing vote file or initialize an empty store bound to `path`.
    /// Corrupt, unreadable, or incompatible-schema files return `Err` so the
    /// promoter fails closed instead of risking a duplicate promotion.
    pub fn open(path: impl Into<PathBuf>) -> Result<Self, String> {
        let path = path.into();
        let state = match std::fs::read_to_string(&path) {
            Ok(raw) => {
                let parsed: PersistedVoteState = serde_json::from_str(&raw)
                    .map_err(|e| format!("parse {}: {e}", path.display()))?;
                parsed
                    .validate()
                    .map_err(|e| format!("invalid {}: {e}", path.display()))?;
                parsed
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => PersistedVoteState::default(),
            Err(e) => return Err(format!("read {}: {e}", path.display())),
        };
        Ok(Self {
            path: Some(path),
            state,
        })
    }

    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    pub fn state(&self) -> &PersistedVoteState {
        &self.state
    }

    pub fn active_vote(&self) -> Option<&OutageVote> {
        self.state.active_vote()
    }

    pub fn voted_target(&self) -> Option<&str> {
        self.state.voted_target()
    }

    pub fn active_outage_id(&self) -> Option<u64> {
        self.state.active_outage_id
    }

    fn persist_state(&self, next: &PersistedVoteState) -> Result<(), Refusal> {
        let Some(path) = &self.path else {
            return Ok(());
        };
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        std::fs::create_dir_all(parent)
            .map_err(|e| Refusal::VoteStoreError(format!("mkdir {}: {e}", parent.display())))?;
        let data = serde_json::to_vec_pretty(next)
            .map_err(|e| Refusal::VoteStoreError(format!("serialize vote state: {e}")))?;
        let file_name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("promote-votes.json");
        let seq = TMP_FILE_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp_path = parent.join(format!(".{file_name}.tmp.{}.{seq}", std::process::id()));
        {
            use std::io::Write;
            let mut file = std::fs::File::create(&tmp_path).map_err(|e| {
                Refusal::VoteStoreError(format!("create {}: {e}", tmp_path.display()))
            })?;
            if let Err(e) = file.write_all(&data).and_then(|()| file.sync_all()) {
                let _ = std::fs::remove_file(&tmp_path);
                return Err(Refusal::VoteStoreError(format!(
                    "write/sync {}: {e}",
                    tmp_path.display()
                )));
            }
        }
        if let Err(e) = std::fs::rename(&tmp_path, path) {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(Refusal::VoteStoreError(format!(
                "rename {} -> {}: {e}",
                tmp_path.display(),
                path.display()
            )));
        }
        if let Ok(dir) = std::fs::File::open(parent) {
            let _ = dir.sync_all();
        }
        Ok(())
    }

    pub fn observe_leader(
        &mut self,
        leader: Option<&str>,
        fallback_old_primary: &str,
    ) -> Result<bool, Refusal> {
        let mut next = self.state.clone();
        let changed = next.observe_leader(leader, fallback_old_primary);
        if changed {
            self.persist_state(&next)?;
            self.state = next;
        }
        Ok(changed)
    }

    pub fn authorize_vote(&mut self, candidate: &str, old_primary: &str) -> Result<u64, Refusal> {
        let mut next = self.state.clone();
        let outage_id = next.authorize_vote(candidate, old_primary)?;
        self.persist_state(&next)?;
        self.state = next;
        Ok(outage_id)
    }

    pub fn mark_promoting(&mut self, target: &str) -> Result<(), Refusal> {
        let mut next = self.state.clone();
        next.mark_promoting(target)?;
        self.persist_state(&next)?;
        self.state = next;
        Ok(())
    }

    pub fn mark_promoted(&mut self, target: &str) -> Result<(), Refusal> {
        let mut next = self.state.clone();
        next.mark_promoted(target)?;
        self.persist_state(&next)?;
        self.state = next;
        Ok(())
    }
}

/// Successful promotion.
#[derive(Debug, Clone)]
pub struct Promoted {
    pub target: String,
    pub fenced: bool,
}

/// Tracks how long the primary has been continuously absent.
#[derive(Debug, Default)]
pub struct OutageClock {
    since: Option<std::time::Instant>,
}

impl OutageClock {
    /// Feed one observation; returns how long the primary has been absent
    /// (`None` while present).
    pub fn observe(&mut self, now: std::time::Instant, primary_present: bool) -> Option<Duration> {
        if primary_present {
            self.since = None;
            return None;
        }
        let since = *self.since.get_or_insert(now);
        Some(now.saturating_duration_since(since))
    }
}

/// Choose the best eligible standby candidate (`prefer_sync_standby` -> higher
/// `priority` -> higher `replay_lsn` -> configured order) and apply the lag gate.
pub fn pick_candidate_with_policy(
    nodes: &[PromoNode],
    cands: &[Candidate],
    max_lag_bytes: u64,
    allow_unknown_lag: bool,
    prefer_sync_standby: bool,
) -> Result<Candidate, Refusal> {
    let rank = |c: &Candidate| {
        let n = &nodes[c.index];
        (
            prefer_sync_standby && n.synchronous,
            n.priority,
            c.replay_lsn,
            std::cmp::Reverse(c.index),
        )
    };
    let best = cands
        .iter()
        .max_by(|a, b| rank(a).cmp(&rank(b)))
        .ok_or(Refusal::NoCandidate)?;
    let node = nodes[best.index].address();
    match best.lag_bytes {
        Some(l) if l > max_lag_bytes => Err(Refusal::LagTooHigh { node, lag_bytes: l }),
        None if !allow_unknown_lag => Err(Refusal::LagUnknown { node }),
        _ => Ok(best.clone()),
    }
}

/// Choose the standby with the highest replay LSN (preferring sync standbys and
/// higher operator `priority`, ties: configured order) and apply the lag gate.
pub fn pick_candidate(
    nodes: &[PromoNode],
    cands: &[Candidate],
    max_lag_bytes: u64,
    allow_unknown_lag: bool,
) -> Result<Candidate, Refusal> {
    pick_candidate_with_policy(nodes, cands, max_lag_bytes, allow_unknown_lag, true)
}

/// Snapshot view of one promotion candidate sorted best-first.
pub fn rank_candidates(
    nodes: &[PromoNode],
    prefer_sync_standby: bool,
    max_lag_bytes: u64,
    allow_unknown_lag: bool,
) -> Vec<PromotionCandidateView> {
    let mut ranked: Vec<PromotionCandidateView> = nodes
        .iter()
        .enumerate()
        .filter(|(_, n)| n.enabled && n.role == NodeRole::Standby)
        .map(|(idx, n)| {
            let lag_ok = match n.lag_bytes {
                Some(l) => l <= max_lag_bytes,
                None => allow_unknown_lag,
            };
            PromotionCandidateView {
                address: n.address(),
                priority: n.priority,
                synchronous: n.synchronous,
                lag_bytes: n.lag_bytes,
                eligible: lag_ok,
                index: idx,
            }
        })
        .collect();
    ranked.sort_by(|a, b| {
        (
            b.eligible,
            prefer_sync_standby && b.synchronous,
            b.priority,
            a.lag_bytes.unwrap_or(u64::MAX),
            a.index,
        )
            .cmp(&(
                a.eligible,
                prefer_sync_standby && a.synchronous,
                a.priority,
                b.lag_bytes.unwrap_or(u64::MAX),
                b.index,
            ))
    });
    ranked
}

fn backend_cfg(topo: &TopologyConfig, host: &str, port: u16, timeout: Duration) -> BackendConfig {
    BackendConfig {
        host: host.to_string(),
        port,
        user: topo.user.clone(),
        password: topo.password.clone(),
        database: Some(topo.database.clone()),
        application_name: Some("heliosdb-proxy-promoter".into()),
        tls_mode: TlsMode::Prefer,
        connect_timeout: timeout,
        query_timeout: timeout,
        tls_config: default_client_config(),
    }
}

fn first_text(res: &crate::backend::QueryResult) -> Option<&str> {
    match res.rows.first().and_then(|r| r.first()) {
        Some(TextValue::Text(s)) => Some(s.as_str()),
        _ => None,
    }
}

/// Probe one node directly (not through the health snapshot).
pub async fn probe_node(topo: &TopologyConfig, node: &PromoNode, timeout: Duration) -> NodeProbe {
    probe(topo, node, timeout).await.0
}

/// [`probe_node`], and for an `Unreachable` node whether its server runs all
/// the same: it refused the login (no free connection, a wrong password) or
/// did not answer the query.
async fn probe(topo: &TopologyConfig, node: &PromoNode, timeout: Duration) -> (NodeProbe, bool) {
    let cfg = backend_cfg(topo, &node.host, node.port, timeout);
    let mut refusal = None;
    let connect = BackendClient::connect_noting(&cfg, None, &mut refusal);
    let mut c = match tokio::time::timeout(timeout, connect).await {
        Ok(Ok(c)) => c,
        Ok(Err(crate::backend::BackendError::Auth(_))) => return (NodeProbe::Unreachable, true),
        // 57P01-57P03: it is stopping, crashed or still starting.
        _ => {
            let runs = refusal.is_some_and(|code| !code.starts_with("57P0"));
            return (NodeProbe::Unreachable, runs);
        }
    };
    let rec = tokio::time::timeout(timeout, c.simple_query("SELECT pg_is_in_recovery()::text"))
        .await
        .ok()
        .and_then(|r| r.ok());
    let Some(rec) = rec else {
        c.close().await;
        return (NodeProbe::Unreachable, true);
    };
    let in_recovery = matches!(first_text(&rec), Some("true") | Some("t"));
    if !in_recovery {
        c.close().await;
        return (NodeProbe::Primary, true);
    }
    let lsn = tokio::time::timeout(
        timeout,
        c.simple_query("SELECT pg_last_wal_replay_lsn()::text"),
    )
    .await
    .ok()
    .and_then(|r| r.ok())
    .and_then(|r| first_text(&r).and_then(crate::server::parse_pg_lsn))
    .unwrap_or(0);
    c.close().await;
    (NodeProbe::Standby { replay_lsn: lsn }, true)
}

/// Run a hook argv (no shell) with a bounded runtime and the promote env.
async fn run_hook(
    argv: &[String],
    target: &str,
    old_primary: &str,
    timeout: Duration,
) -> Result<(), String> {
    let mut cmd = tokio::process::Command::new(&argv[0]);
    cmd.args(&argv[1..])
        .env("HELIOS_PROMOTE_TARGET", target)
        .env("HELIOS_PROMOTE_OLD_PRIMARY", old_primary)
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true);
    let out = tokio::time::timeout(timeout, cmd.output())
        .await
        .map_err(|_| format!("`{}` timed out after {:?}", argv[0], timeout))?
        .map_err(|e| format!("`{}`: {e}", argv[0]))?;
    if out.status.success() {
        Ok(())
    } else {
        let tail = String::from_utf8_lossy(&out.stderr);
        Err(format!(
            "`{}` exited {}: {}",
            argv[0],
            out.status,
            tail.trim().chars().take(200).collect::<String>()
        ))
    }
}

async fn do_promote(
    cfg: &AutoPromoteConfig,
    topo: &TopologyConfig,
    target: &PromoNode,
    old_primary: &str,
) -> Result<(), String> {
    let timeout = Duration::from_secs(cfg.promote_timeout_secs);
    let addr = target.address();
    match cfg.method {
        PromoteMethod::PgPromote => {
            let bc = backend_cfg(topo, &target.host, target.port, timeout);
            let mut c = tokio::time::timeout(timeout, BackendClient::connect(&bc))
                .await
                .map_err(|_| "connect timed out".to_string())?
                .map_err(|e| format!("connect: {e}"))?;
            let sql = format!(
                "SELECT pg_promote(true, {})",
                cfg.promote_timeout_secs.max(1)
            );
            let r = tokio::time::timeout(timeout + Duration::from_secs(5), c.simple_query(&sql))
                .await
                .map_err(|_| "pg_promote timed out".to_string())?
                .map_err(|e| format!("pg_promote: {e}"));
            c.close().await;
            let r = r?;
            match first_text(&r) {
                Some("t") | Some("true") => Ok(()),
                other => Err(format!("pg_promote returned {other:?}")),
            }
        }
        PromoteMethod::Command => run_hook(&cfg.promote_command, &addr, old_primary, timeout).await,
        PromoteMethod::Http => {
            let url = cfg.promote_url.as_deref().unwrap_or_default();
            let client = reqwest::Client::builder()
                .timeout(timeout)
                .build()
                .map_err(|e| e.to_string())?;
            let resp = client
                .post(url)
                .json(&serde_json::json!({ "target": addr, "old_primary": old_primary }))
                .send()
                .await
                .map_err(|e| format!("POST {url}: {e}"))?;
            if resp.status().is_success() {
                Ok(())
            } else {
                Err(format!("POST {url}: HTTP {}", resp.status()))
            }
        }
    }
}

/// One full promotion attempt: probe, choose, fence, promote, verify.
///
/// Every configured node is probed. A disabled one gets no traffic from this
/// proxy and is never promoted, but while it runs as a primary other clients
/// may write to it: no standby is promoted beside it.
pub async fn attempt(
    cfg: &AutoPromoteConfig,
    topo: &TopologyConfig,
    nodes: &[PromoNode],
    old_primary: &str,
) -> Result<Promoted, Refusal> {
    let mut store = PromotionVoteStore::in_memory();
    attempt_with_vote_store(cfg, topo, nodes, old_primary, &mut store).await
}

/// Durable promotion attempt guarded by `store`: persists at most one voted
/// target per outage before fencing/promoting, prevents switching to a
/// different standby on retries or restarts, and refuses duplicate promotion
/// once the outage's target has been promoted.
pub async fn attempt_with_vote_store(
    cfg: &AutoPromoteConfig,
    topo: &TopologyConfig,
    nodes: &[PromoNode],
    old_primary: &str,
    store: &mut PromotionVoteStore,
) -> Result<Promoted, Refusal> {
    if let Some(vote) = store.active_vote() {
        if vote.status == VoteStatus::Promoted {
            return Err(Refusal::AlreadyPromoted {
                outage_id: vote.outage_id,
                target: vote.target.clone(),
            });
        }
    }
    let probe_timeout = Duration::from_secs(cfg.promote_timeout_secs.clamp(1, 10));
    let mut cands = Vec::new();
    for (i, n) in nodes.iter().enumerate() {
        let (found, runs) = probe(topo, n, probe_timeout).await;
        match found {
            NodeProbe::Primary => {
                if store.voted_target() == Some(n.address().as_str()) {
                    let _ = store.mark_promoted(&n.address());
                }
                return Err(Refusal::PrimaryAlive(n.address()));
            }
            NodeProbe::Standby { replay_lsn } if n.enabled && n.role == NodeRole::Standby => {
                cands.push(Candidate {
                    index: i,
                    replay_lsn,
                    lag_bytes: n.lag_bytes,
                });
            }
            // A primary that is full, for example, still takes the writes of
            // the sessions it has: a second one would split the data.
            NodeProbe::Unreachable
                if runs && (n.role != NodeRole::Standby || n.address() == old_primary) =>
            {
                return Err(Refusal::PrimaryAlive(n.address()));
            }
            _ => {}
        }
    }
    let best = if let Some(locked_target) = store.voted_target().map(str::to_string) {
        let locked = cands
            .iter()
            .find(|c| nodes[c.index].address() == locked_target)
            .cloned()
            .ok_or_else(|| Refusal::AlreadyVoted {
                outage_id: store.active_outage_id().unwrap_or(0),
                target: locked_target.clone(),
                requested: cands
                    .first()
                    .map(|c| nodes[c.index].address())
                    .unwrap_or_default(),
            })?;
        pick_candidate_with_policy(
            nodes,
            &[locked],
            cfg.max_lag_bytes,
            cfg.allow_unknown_lag,
            cfg.prefer_sync_standby,
        )?
    } else {
        pick_candidate_with_policy(
            nodes,
            &cands,
            cfg.max_lag_bytes,
            cfg.allow_unknown_lag,
            cfg.prefer_sync_standby,
        )?
    };
    let target = &nodes[best.index];
    let addr = target.address();

    // Persist the vote BEFORE running any external fence or promote action.
    store.authorize_vote(&addr, old_primary)?;

    let fenced = !cfg.fence_command.is_empty();
    if fenced {
        run_hook(
            &cfg.fence_command,
            &addr,
            old_primary,
            Duration::from_secs(cfg.fence_timeout_secs),
        )
        .await
        .map_err(Refusal::FenceFailed)?;
    }

    // Persist `Promoting` right before invoking the promotion side effect so a
    // crash/flap afterwards keeps this outage locked to `addr`.
    store.mark_promoting(&addr)?;

    do_promote(cfg, topo, target, old_primary)
        .await
        .map_err(Refusal::PromoteFailed)?;

    // Verify the target really left recovery (bounded by promote_timeout).
    let deadline = tokio::time::Instant::now() + Duration::from_secs(cfg.promote_timeout_secs);
    loop {
        if probe_node(topo, target, probe_timeout).await == NodeProbe::Primary {
            store.mark_promoted(&addr)?;
            return Ok(Promoted {
                target: addr,
                fenced,
            });
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(Refusal::VerifyFailed(format!(
                "{addr} still in recovery after {}s",
                cfg.promote_timeout_secs
            )));
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// One standby candidate's ranking for `GET /api/promotion/candidates`.
#[derive(Debug, Clone, Serialize)]
pub struct PromotionCandidateView {
    pub address: String,
    pub priority: i32,
    pub synchronous: bool,
    pub lag_bytes: Option<u64>,
    pub eligible: bool,
    #[serde(skip_serializing)]
    pub index: usize,
}

/// Bounded promotion history entry for `GET /api/promotion/history`.
#[derive(Debug, Clone, Serialize)]
pub struct PromotionHistoryEntry {
    pub at: chrono::DateTime<chrono::Utc>,
    pub old_primary: String,
    pub target: Option<String>,
    pub outcome: String,
    pub fenced: bool,
}

/// Live promoter state for `GET /api/promotion`.
#[derive(Debug, Clone, Serialize, Default)]
pub struct PromoterStatus {
    pub enabled: bool,
    /// `idle` | `primary_absent` | `promoting` | `cooldown` | `gave_up`
    pub state: String,
    pub primary_absent_secs: u64,
    pub attempts_this_outage: u32,
    pub promotions_total: u64,
    pub last_attempt_at: Option<chrono::DateTime<chrono::Utc>>,
    pub last_target: Option<String>,
    pub last_result: Option<String>,
    #[serde(default)]
    pub candidates: Vec<PromotionCandidateView>,
    #[serde(default)]
    pub history: Vec<PromotionHistoryEntry>,
}

impl PromoterStatus {
    /// Append one promotion outcome to `history`, retaining at most
    /// [`crate::failover_controller::DEFAULT_MAX_HISTORY`] recent entries.
    pub fn record_history(&mut self, entry: PromotionHistoryEntry) {
        self.history.push(entry);
        let cap = crate::failover_controller::DEFAULT_MAX_HISTORY;
        if self.history.len() > cap {
            let excess = self.history.len() - cap;
            self.history.drain(0..excess);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(port: u16, role: NodeRole) -> PromoNode {
        PromoNode {
            host: "h".into(),
            port,
            role,
            enabled: true,
            lag_bytes: Some(0),
            priority: 0,
            synchronous: false,
        }
    }

    fn cand(index: usize, lsn: u64, lag: Option<u64>) -> Candidate {
        Candidate {
            index,
            replay_lsn: lsn,
            lag_bytes: lag,
        }
    }

    #[test]
    fn picks_highest_lsn_ties_to_config_order() {
        let nodes = vec![
            node(1, NodeRole::Standby),
            node(2, NodeRole::Standby),
            node(3, NodeRole::Standby),
        ];
        let c = [
            cand(0, 10, Some(0)),
            cand(1, 50, Some(0)),
            cand(2, 50, Some(0)),
        ];
        assert_eq!(pick_candidate(&nodes, &c, 100, false).unwrap().index, 1);
    }

    #[test]
    fn refuses_when_best_lags_too_much_even_if_worse_is_ok() {
        let nodes = vec![node(1, NodeRole::Standby), node(2, NodeRole::Standby)];
        let c = [cand(0, 10, Some(5)), cand(1, 99, Some(500))];
        assert!(matches!(
            pick_candidate(&nodes, &c, 100, false),
            Err(Refusal::LagTooHigh { lag_bytes: 500, .. })
        ));
    }

    #[test]
    fn unknown_lag_refused_unless_allowed() {
        let nodes = vec![node(1, NodeRole::Standby)];
        let c = [cand(0, 1, None)];
        assert!(matches!(
            pick_candidate(&nodes, &c, 100, false),
            Err(Refusal::LagUnknown { .. })
        ));
        assert!(pick_candidate(&nodes, &c, 100, true).is_ok());
    }

    #[test]
    fn no_candidates_is_refused() {
        assert_eq!(pick_candidate(&[], &[], 1, true), Err(Refusal::NoCandidate));
    }

    #[test]
    fn outage_clock_resets_when_primary_returns() {
        let mut c = OutageClock::default();
        let t0 = std::time::Instant::now();
        assert_eq!(c.observe(t0, false), Some(Duration::ZERO));
        let t1 = t0 + Duration::from_secs(40);
        assert_eq!(c.observe(t1, false), Some(Duration::from_secs(40)));
        assert_eq!(c.observe(t1, true), None);
        let t2 = t1 + Duration::from_secs(1);
        assert_eq!(c.observe(t2, false), Some(Duration::ZERO));
    }

    #[tokio::test]
    async fn hook_success_failure_and_timeout() {
        let t = Duration::from_secs(5);
        assert!(run_hook(&["true".into()], "a:1", "", t).await.is_ok());
        assert!(run_hook(&["false".into()], "a:1", "", t).await.is_err());
        let slow = run_hook(
            &["sleep".into(), "5".into()],
            "a:1",
            "",
            Duration::from_millis(100),
        )
        .await;
        assert!(slow.unwrap_err().contains("timed out"));
    }

    #[tokio::test]
    async fn hook_receives_target_env() {
        let argv = vec![
            "sh".to_string(),
            "-c".to_string(),
            "test \"$HELIOS_PROMOTE_TARGET\" = 10.0.0.2:5432 && test \"$HELIOS_PROMOTE_OLD_PRIMARY\" = old:1"
                .to_string(),
        ];
        assert!(
            run_hook(&argv, "10.0.0.2:5432", "old:1", Duration::from_secs(5))
                .await
                .is_ok()
        );
    }

    /// A server that refuses every login with `code`.
    async fn refusing(code: &'static str) -> u16 {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                tokio::spawn(async move {
                    loop {
                        let len = sock.read_u32().await.ok()? as usize;
                        let mut body = vec![0; len - 4];
                        sock.read_exact(&mut body).await.ok()?;
                        if body[..4] != 80_877_103u32.to_be_bytes() {
                            break;
                        }
                        sock.write_all(b"N").await.ok()?;
                    }
                    let body = format!("SFATAL\0VFATAL\0C{code}\0Mno\0\0");
                    sock.write_u8(b'E').await.ok()?;
                    sock.write_u32(body.len() as u32 + 4).await.ok()?;
                    sock.write_all(body.as_bytes()).await.ok()
                });
            }
        });
        port
    }

    /// A primary that is full still takes the writes of the clients it has:
    /// promoting a standby would make two. One that is starting up does not.
    #[tokio::test]
    async fn a_running_primary_is_not_replaced() {
        for (code, runs) in [("53300", true), ("28P01", true), ("57P03", false)] {
            let mut primary = node(refusing(code).await, NodeRole::Primary);
            primary.host = "127.0.0.1".into();
            let (cfg, topo) = (AutoPromoteConfig::default(), TopologyConfig::default());
            let old = primary.address();
            let refused = attempt(&cfg, &topo, &[primary], &old).await.err();
            let expected = match runs {
                true => Refusal::PrimaryAlive(old),
                false => Refusal::NoCandidate,
            };
            assert_eq!(
                refused.map(|r| r.to_string()),
                Some(expected.to_string()),
                "{code}"
            );
        }
    }

    /// A server that answers `pg_is_in_recovery()` with `recovery`, and how
    /// often it was asked to promote.
    async fn answering(
        recovery: &'static str,
    ) -> (u16, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        fn frame(kind: u8, body: &[u8]) -> Vec<u8> {
            let mut f = vec![kind];
            f.extend_from_slice(&(body.len() as u32 + 4).to_be_bytes());
            f.extend_from_slice(body);
            f
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let promoted = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = promoted.clone();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let count = count.clone();
                tokio::spawn(async move {
                    loop {
                        let len = sock.read_u32().await.ok()? as usize;
                        let mut body = vec![0; len - 4];
                        sock.read_exact(&mut body).await.ok()?;
                        if body[..4] != 80_877_103u32.to_be_bytes() {
                            break;
                        }
                        sock.write_all(b"N").await.ok()?;
                    }
                    let mut hello = frame(b'R', &[0, 0, 0, 0]);
                    hello.extend(frame(b'Z', b"I"));
                    sock.write_all(&hello).await.ok()?;
                    while let Ok(kind) = sock.read_u8().await {
                        let len = sock.read_u32().await.ok()? as usize;
                        let mut body = vec![0; len - 4];
                        sock.read_exact(&mut body).await.ok()?;
                        if kind != b'Q' {
                            continue;
                        }
                        let sql = String::from_utf8_lossy(&body);
                        let cell = if sql.contains("pg_promote") {
                            count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            "true"
                        } else if sql.contains("pg_is_in_recovery") {
                            recovery
                        } else {
                            "0/10"
                        };
                        // One text column named "c", one row.
                        let mut column = b"\0\x01c\0\0\0\0\0\0\0".to_vec();
                        column.extend_from_slice(&25u32.to_be_bytes());
                        column.extend_from_slice(&[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0, 0]);
                        let mut row = vec![0, 1];
                        row.extend_from_slice(&(cell.len() as u32).to_be_bytes());
                        row.extend_from_slice(cell.as_bytes());
                        let mut out = frame(b'T', &column);
                        out.extend(frame(b'D', &row));
                        out.extend(frame(b'C', b"SELECT 1\0"));
                        out.extend(frame(b'Z', b"I"));
                        sock.write_all(&out).await.ok()?;
                    }
                    Some(())
                });
            }
        });
        (port, promoted)
    }

    /// Disabling a primary stops this proxy's traffic, not the server: while
    /// it takes writes, or runs but cannot be asked, no standby is promoted.
    #[tokio::test]
    async fn a_disabled_primary_that_runs_is_not_replaced() {
        let (writable, _) = answering("false").await;
        for port in [writable, refusing("53300").await] {
            let (standby_port, promoted) = answering("true").await;
            let mut primary = node(port, NodeRole::Primary);
            let mut standby = node(standby_port, NodeRole::Standby);
            primary.host = "127.0.0.1".into();
            primary.enabled = false;
            standby.host = "127.0.0.1".into();
            let cfg = AutoPromoteConfig {
                promote_timeout_secs: 1,
                ..AutoPromoteConfig::default()
            };
            let old = primary.address();
            let refused = attempt(&cfg, &TopologyConfig::default(), &[standby, primary], &old)
                .await
                .err();
            assert_eq!(refused, Some(Refusal::PrimaryAlive(old)));
            assert_eq!(promoted.load(std::sync::atomic::Ordering::SeqCst), 0);
        }
    }

    /// A disabled standby is probed, never promoted.
    #[tokio::test]
    async fn a_disabled_standby_is_no_candidate() {
        let (port, promoted) = answering("true").await;
        let mut standby = node(port, NodeRole::Standby);
        standby.host = "127.0.0.1".into();
        standby.enabled = false;
        let cfg = AutoPromoteConfig::default();
        let refused = attempt(&cfg, &TopologyConfig::default(), &[standby], "")
            .await
            .err();
        assert_eq!(refused, Some(Refusal::NoCandidate));
        assert_eq!(promoted.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[test]
    fn config_validation() {
        use crate::config::{ProxyConfig, TopologyProviderKind};
        let mut c = ProxyConfig::default();
        let mk = |host: &str, port: u16, role: NodeRole| {
            let mut n = crate::config::NodeConfig::default();
            n.host = host.into();
            n.port = port;
            n.role = role;
            n.enabled = true;
            n
        };
        c.nodes = vec![mk("p", 1, NodeRole::Primary), mk("s", 2, NodeRole::Standby)];
        // disabled: always fine
        assert!(c.auto_promote.validate(&c).is_ok());
        c.auto_promote.enabled = true;
        // needs the postgres provider
        assert!(c.auto_promote.validate(&c).is_err());
        c.topology.provider = TopologyProviderKind::Postgres;
        assert!(c.auto_promote.validate(&c).is_ok());
        c.auto_promote.method = PromoteMethod::Command;
        assert!(c.auto_promote.validate(&c).is_err());
        c.auto_promote.promote_command = vec!["/bin/true".into()];
        assert!(c.auto_promote.validate(&c).is_ok());
        c.auto_promote.method = PromoteMethod::Http;
        assert!(c.auto_promote.validate(&c).is_err());
        c.auto_promote.promote_url = Some("https://x/promote".into());
        assert!(c.auto_promote.validate(&c).is_ok());
        c.auto_promote.down_after_secs = 0;
        assert!(c.auto_promote.validate(&c).is_err());
    }

    #[test]
    fn toml_section_parses_with_defaults_and_overrides() {
        let d: crate::config::ProxyConfig = toml::from_str("").unwrap_or_default();
        assert!(!d.auto_promote.enabled);
        assert_eq!(d.auto_promote.down_after_secs, 30);
        assert_eq!(d.auto_promote.cooldown_secs, 300);
        let a: AutoPromoteConfig = toml::from_str(
            r#"
enabled = true
down_after_secs = 12
method = "command"
promote_command = ["/usr/local/bin/promote", "--fast"]
fence_command = ["/usr/local/bin/fence"]
allow_unknown_lag = true
"#,
        )
        .unwrap();
        assert!(a.enabled && a.allow_unknown_lag);
        assert_eq!(a.down_after_secs, 12);
        assert_eq!(a.method, PromoteMethod::Command);
        assert_eq!(a.promote_command.len(), 2);
        assert_eq!(a.max_attempts, 3);
    }

    #[test]
    fn vote_state_persists_across_restarts_and_blocks_second_target() {
        let dir = crate::test_tmp::tempdir();
        let path = dir.path().join("votes.json");

        // Initial boot: observe primary p1, then outage #1 begins.
        let mut s1 = PromotionVoteStore::open(&path).unwrap();
        assert!(s1.observe_leader(Some("p1:5432"), "").unwrap());
        assert!(s1.observe_leader(None, "p1:5432").unwrap());
        assert_eq!(s1.active_outage_id(), Some(1));
        assert_eq!(s1.authorize_vote("s1:5432", "p1:5432").unwrap(), 1);
        s1.mark_promoting("s1:5432").unwrap();

        // Simulate proxy restart mid-outage while s1 is still pending verification.
        let mut s2 = PromotionVoteStore::open(&path).unwrap();
        assert_eq!(s2.active_outage_id(), Some(1));
        assert_eq!(s2.voted_target(), Some("s1:5432"));
        assert!(matches!(
            s2.authorize_vote("s2:5432", "p1:5432"),
            Err(Refusal::AlreadyVoted { outage_id: 1, .. })
        ));
        // Old primary flapping back after `Promoting` must NOT clear the vote.
        assert!(!s2.observe_leader(Some("p1:5432"), "p1:5432").unwrap());
        assert_eq!(s2.voted_target(), Some("s1:5432"));

        // Retry of the SAME voted target is allowed and reaches `Promoted`.
        assert_eq!(s2.authorize_vote("s1:5432", "p1:5432").unwrap(), 1);
        s2.mark_promoted("s1:5432").unwrap();

        // Another restart after promotion: outage #1 refuses ALL further promotions.
        let mut s3 = PromotionVoteStore::open(&path).unwrap();
        assert!(matches!(
            s3.authorize_vote("s1:5432", "p1:5432"),
            Err(Refusal::AlreadyPromoted { outage_id: 1, .. })
        ));
        assert!(matches!(
            s3.authorize_vote("s2:5432", "p1:5432"),
            Err(Refusal::AlreadyPromoted { outage_id: 1, .. })
        ));

        // Once topology confirms s1 as leader, outage #1 resolves; a later outage gets id 2.
        assert!(s3.observe_leader(Some("s1:5432"), "p1:5432").unwrap());
        assert!(s3.active_vote().is_none());
        assert_eq!(s3.state().resolved.len(), 1);
        assert!(s3.observe_leader(None, "s1:5432").unwrap());
        assert_eq!(s3.active_outage_id(), Some(2));
        assert_eq!(s3.authorize_vote("s2:5432", "s1:5432").unwrap(), 2);
    }

    #[test]
    fn vote_store_fails_closed_on_corrupt_or_wrong_schema_file() {
        let dir = crate::test_tmp::tempdir();
        let corrupt = dir.path().join("corrupt.json");
        std::fs::write(&corrupt, "{ not valid json").unwrap();
        assert!(PromotionVoteStore::open(&corrupt).is_err());

        let bad_schema = dir.path().join("bad_schema.json");
        let state = PersistedVoteState {
            schema_version: 999,
            ..Default::default()
        };
        std::fs::write(&bad_schema, serde_json::to_vec(&state).unwrap()).unwrap();
        assert!(PromotionVoteStore::open(&bad_schema).is_err());

        let mismatched = dir.path().join("mismatched.json");
        let bad = PersistedVoteState {
            schema_version: VOTE_STATE_SCHEMA_VERSION,
            next_outage_id: 1,
            last_leader: Some("p1:5432".into()),
            active_outage_id: None,
            active_old_primary: None,
            active_vote: Some(OutageVote {
                outage_id: 1,
                old_primary: "p1:5432".into(),
                target: "s1:5432".into(),
                status: VoteStatus::Voted,
                attempts: 1,
            }),
            resolved: Vec::new(),
        };
        std::fs::write(&mismatched, serde_json::to_vec(&bad).unwrap()).unwrap();
        assert!(PromotionVoteStore::open(&mismatched).is_err());
    }

    #[test]
    fn deterministic_promotion_vote_state_machine_never_votes_two_targets_per_outage() {
        use std::collections::HashMap;

        fn next_rand(state: &mut u64) -> u64 {
            *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = *state;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        }

        let steps: usize = std::env::var("PROMOTION_SM_STEPS")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(100_000)
            .clamp(100_000, 1_000_000);

        let nodes = [
            "pg-a:5432",
            "pg-b:5432",
            "pg-c:5432",
            "pg-d:5432",
            "pg-e:5432",
        ];
        let mut rng: u64 = 0x517c_c1b7_2722_0a95;
        let mut state = PersistedVoteState::default();
        state.observe_leader(Some(nodes[0]), "");
        let mut current_leader: Option<usize> = Some(0);
        let mut target_per_outage: HashMap<u64, String> = HashMap::new();
        let mut promoted_outages: HashMap<u64, String> = HashMap::new();
        let mut max_outage_id_seen: u64 = state.next_outage_id;
        let mut restarts = 0usize;
        let mut promotions = 0usize;

        for step in 0..steps {
            let roll = next_rand(&mut rng) % 100;
            match roll {
                // Primary outage begins (or stays absent).
                0..=14 => {
                    let old_idx = current_leader.unwrap_or(0);
                    current_leader = None;
                    state.observe_leader(None, nodes[old_idx]);
                }
                // Old primary flaps or a leader is confirmed by topology.
                15..=26 => {
                    let idx = (next_rand(&mut rng) as usize) % nodes.len();
                    current_leader = Some(idx);
                    state.observe_leader(Some(nodes[idx]), nodes[0]);
                }
                // Attempt to vote/promote a chosen standby (possibly a different
                // one than an earlier attempt in the same outage).
                27..=69 => {
                    let cand_idx = (next_rand(&mut rng) as usize) % nodes.len();
                    let cand = nodes[cand_idx];
                    let old = state
                        .active_old_primary
                        .clone()
                        .unwrap_or_else(|| nodes[0].to_string());
                    match state.authorize_vote(cand, &old) {
                        Ok(outage_id) => {
                            assert!(
                                !promoted_outages.contains_key(&outage_id),
                                "step {step}: promoted outage {outage_id} re-authorized"
                            );
                            if let Some(prev_target) = target_per_outage.get(&outage_id) {
                                assert_eq!(
                                    prev_target, cand,
                                    "step {step}: outage {outage_id} voted two distinct targets: {prev_target} vs {cand}"
                                );
                            } else {
                                target_per_outage.insert(outage_id, cand.to_string());
                            }
                            // Randomly simulate fence failure (stays Voted),
                            // promote dispatch/failure (Promoting), or full promotion.
                            let outcome = next_rand(&mut rng) % 5;
                            if outcome >= 2 {
                                state.mark_promoting(cand).unwrap();
                            }
                            if outcome == 4 {
                                state.mark_promoted(cand).unwrap();
                                if let Some(prev) =
                                    promoted_outages.insert(outage_id, cand.to_string())
                                {
                                    assert_eq!(prev, cand);
                                }
                                promotions += 1;
                            }
                        }
                        Err(Refusal::AlreadyVoted {
                            outage_id,
                            target,
                            requested,
                        }) => {
                            assert_ne!(target, requested);
                            assert_eq!(
                                target_per_outage.get(&outage_id).map(String::as_str),
                                Some(target.as_str())
                            );
                        }
                        Err(Refusal::AlreadyPromoted { outage_id, target }) => {
                            assert_eq!(
                                promoted_outages.get(&outage_id).map(String::as_str),
                                Some(target.as_str())
                            );
                        }
                        Err(other) => panic!("step {step}: unexpected refusal {other}"),
                    }
                }
                // Simulate proxy restart via full JSON round-trip.
                70..=89 => {
                    let wire = serde_json::to_string(&state).unwrap();
                    let reloaded: PersistedVoteState = serde_json::from_str(&wire).unwrap();
                    reloaded.validate().unwrap();
                    assert!(
                        reloaded.next_outage_id >= max_outage_id_seen,
                        "step {step}: outage id regressed"
                    );
                    state = reloaded;
                    restarts += 1;
                }
                // Simulate cooldown expiry while leader remains absent.
                _ => {
                    if current_leader.is_none() {
                        state.observe_leader(None, nodes[0]);
                    }
                }
            }
            state.validate().unwrap();
            assert!(state.next_outage_id >= max_outage_id_seen);
            max_outage_id_seen = state.next_outage_id;
            if let Some(v) = state.active_vote() {
                assert_eq!(
                    target_per_outage.get(&v.outage_id).map(String::as_str),
                    Some(v.target.as_str())
                );
            }
        }
        assert!(restarts > 1_000, "expected frequent restarts: {restarts}");
        assert!(
            promotions > 100,
            "expected substantial promotions: {promotions}"
        );
        assert!(
            !target_per_outage.is_empty(),
            "state machine must exercise outages"
        );
    }

    #[test]
    fn default_vote_state_path_respects_env_and_is_deterministic() {
        let addrs = vec!["10.0.0.2:5432".to_string(), "10.0.0.1:5432".to_string()];
        let reversed = vec!["10.0.0.1:5432".to_string(), "10.0.0.2:5432".to_string()];
        if std::env::var_os(VOTE_STATE_PATH_ENV).is_none() {
            assert_eq!(
                default_vote_state_path(&addrs),
                default_vote_state_path(&reversed)
            );
        }
    }

    #[test]
    fn resolve_vote_state_path_prefers_explicit_path_over_default() {
        let dir = crate::test_tmp::tempdir();
        let custom = dir.path().join("custom-votes.json");
        let addrs = vec!["10.0.0.1:5432".to_string(), "10.0.0.2:5432".to_string()];

        assert_eq!(
            resolve_vote_state_path(Some(custom.as_path()), &addrs),
            custom
        );
        assert_eq!(
            resolve_vote_state_path(None, &addrs),
            default_vote_state_path(&addrs)
        );
        assert_eq!(
            resolve_vote_state_path(Some(std::path::Path::new("")), &addrs),
            default_vote_state_path(&addrs)
        );
    }
}
