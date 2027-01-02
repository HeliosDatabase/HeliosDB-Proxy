//! Multi-proxy fleet coordination (`PX-H01` `[fleet]`):
//!
//! - Constant-time HMAC-SHA256 peer authentication (`X-Helios-Fleet-Timestamp`,
//!   `X-Helios-Fleet-Signature`) with a bounded ±60s replay window.
//! - Majority-quorum promotion claim voting (`/api/fleet/promote_claim`): a
//!   proxy cut off from the majority does not promote. A vote is no fence: it
//!   does not outlast the claim, so it does not replace `fence_command`.
//! - Asynchronous invalidation fan-out (`/api/fleet/invalidate`) for query cache
//!   tables/flushes, EdgeCache, and plugin reloads.
//! - Fleet status inspection (`/api/fleet/status`) carrying canonical config SHA-256.

use crate::config::ProxyConfig;
use crate::routing_snapshot::RoutingView;
use hmac::{Hmac, Mac};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

type HmacSha256 = Hmac<Sha256>;

/// HTTP header carrying UNIX seconds when the peer signed a fleet request.
pub const FLEET_TIMESTAMP_HEADER: &str = "X-Helios-Fleet-Timestamp";
/// HTTP header carrying the lowercase hex HMAC-SHA256 tag over the fleet request.
pub const FLEET_SIGNATURE_HEADER: &str = "X-Helios-Fleet-Signature";
/// Maximum allowed clock skew (seconds) on incoming signed fleet requests.
pub const FLEET_MAX_SKEW_SECS: u64 = 60;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PromoteClaimRequest {
    pub term: u64,
    pub proposer: String,
    pub candidate: String,
    pub old_primary: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PromoteClaimResponse {
    pub granted: bool,
    pub responder: String,
    pub term: u64,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct FleetInvalidatePayload {
    #[serde(default)]
    pub tables: Vec<String>,
    #[serde(default)]
    pub flush_all: bool,
    #[serde(default)]
    pub reload_plugins: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FleetStatusResponse {
    pub enabled: bool,
    pub node_id: String,
    pub config_sha256: String,
    pub draining: bool,
    pub primary: Option<String>,
    pub peers: Vec<String>,
    pub last_voted_term: u64,
    pub quorum_size: usize,
    #[serde(default)]
    pub session_migrate_sessions: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct QuorumOutcome {
    pub granted: bool,
    pub votes_for: usize,
    pub quorum_needed: usize,
    pub total_members: usize,
    pub term: u64,
    pub responders: Vec<PromoteClaimResponse>,
}

#[derive(Default)]
struct VoteState {
    last_voted_term: u64,
}

type NodeHealthProbe = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// Shared fleet coordinator bound into a proxy instance.
pub struct FleetCoordinator {
    config: parking_lot::RwLock<Arc<ProxyConfig>>,
    node_id: String,
    secret: parking_lot::RwLock<Option<String>>,
    peers: parking_lot::RwLock<Vec<String>>,
    fanout_timeout: Duration,
    routing: parking_lot::RwLock<Option<Arc<RoutingView>>>,
    health_probe: parking_lot::RwLock<Option<NodeHealthProbe>>,
    session_migrate: parking_lot::RwLock<Option<Arc<crate::session_migrate::SessionMigrate>>>,
    votes: Mutex<VoteState>,
    term_seq: AtomicU64,
    client: reqwest::Client,
}

impl FleetCoordinator {
    /// Construct a fleet coordinator from `config`.
    pub fn new(config: Arc<ProxyConfig>) -> Self {
        let node_id = config
            .fleet
            .node_id
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("proxy-{}", config.admin_address));
        let secret = config.fleet.resolved_secret();
        let peers = config.fleet.peers.clone();
        let timeout = Duration::from_millis(config.fleet.fanout_timeout_ms.max(100));
        let client = reqwest::Client::builder()
            .timeout(timeout)
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            config: parking_lot::RwLock::new(config),
            node_id,
            secret: parking_lot::RwLock::new(secret),
            peers: parking_lot::RwLock::new(peers),
            fanout_timeout: timeout,
            routing: parking_lot::RwLock::new(None),
            health_probe: parking_lot::RwLock::new(None),
            session_migrate: parking_lot::RwLock::new(None),
            votes: Mutex::new(VoteState::default()),
            term_seq: AtomicU64::new(1),
            client,
        }
    }

    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    pub fn secret(&self) -> Option<String> {
        self.secret.read().clone()
    }

    pub fn peers(&self) -> Vec<String> {
        self.peers.read().clone()
    }

    pub fn attach_runtime(&self, routing: Arc<RoutingView>, health_probe: NodeHealthProbe) {
        *self.routing.write() = Some(routing);
        *self.health_probe.write() = Some(health_probe);
    }

    /// Attach the record of sessions to hand over (`[fleet] session_migrate_enabled = true`).
    pub fn attach_session_migrate(&self, migrate: Arc<crate::session_migrate::SessionMigrate>) {
        *self.session_migrate.write() = Some(migrate);
    }

    /// The attached record of sessions, if enabled.
    pub fn session_migrate(&self) -> Option<Arc<crate::session_migrate::SessionMigrate>> {
        self.session_migrate.read().clone()
    }

    /// The session migrator while `[fleet] enabled` is on: a reload that
    /// switches it off ends the exchange of sessions as well.
    fn active_session_migrate(&self) -> Option<Arc<crate::session_migrate::SessionMigrate>> {
        let enabled = self.config.read().fleet.enabled;
        self.session_migrate().filter(|_| enabled)
    }

    /// Verify and accept an incoming peer session handoff bundle (`POST /api/fleet/session_handoff`).
    pub async fn accept_session_handoff(
        &self,
        bundle: &crate::session_migrate::SessionHandoffBundle,
    ) -> crate::Result<(uuid::Uuid, u64)> {
        let Some(migrate) = self.active_session_migrate() else {
            return Err(crate::ProxyError::SessionMigration(
                "fleet session migration is not enabled on this proxy".to_string(),
            ));
        };
        let (secret, max_age_secs) = {
            let cfg = self.config.read();
            (self.secret(), cfg.fleet.session_migrate_token_ttl_secs)
        };
        let (state, min_lsn) = bundle.open(secret.as_deref(), max_age_secs)?;
        let session_id = state.session_id;
        migrate
            .import_session_with_lsn(state, min_lsn, Duration::from_secs(max_age_secs))
            .await?;
        Ok((session_id, min_lsn))
    }

    /// Push a signed session record to `peer_url` (`POST /api/fleet/session_handoff`).
    /// `Err` says why the peer did not take it.
    async fn push_session_handoff(
        &self,
        peer_url: &str,
        bundle: &crate::session_migrate::SessionHandoffBundle,
    ) -> Result<(), String> {
        let body = serde_json::to_vec(bundle).unwrap_or_default();
        let secret = self.secret();
        let url = format!(
            "{}/api/fleet/session_handoff",
            peer_url.trim_end_matches('/')
        );
        let mut builder = self
            .client
            .post(&url)
            .header("content-type", "application/json")
            .body(body.clone());
        if let Some(s) = secret.as_deref() {
            let (ts, sig) = Self::sign_request(s, "POST", "/api/fleet/session_handoff", &body);
            builder = builder
                .header(FLEET_TIMESTAMP_HEADER, ts)
                .header(FLEET_SIGNATURE_HEADER, sig);
        }
        match tokio::time::timeout(self.fanout_timeout, builder.send()).await {
            Ok(Ok(r)) if r.status().is_success() => Ok(()),
            Ok(Ok(r)) => Err(format!("refused with HTTP {}", r.status().as_u16())),
            Ok(Err(e)) => Err(format!("not reached: {e}")),
            Err(_) => Err("no answer in time".to_string()),
        }
    }

    /// The records of this proxy's sessions as signed bundles, for
    /// [`Self::push_session_handoffs`]. Empty when session handoff is off or
    /// there is no peer to push to.
    pub async fn session_handoffs(
        &self,
        min_lsn: u64,
    ) -> Vec<crate::session_migrate::SessionHandoffBundle> {
        match self.active_session_migrate() {
            Some(migrate) if !self.peers.read().is_empty() => {
                let secret = self.secret();
                migrate.export_all_bundles(min_lsn, secret.as_deref()).await
            }
            _ => Vec::new(),
        }
    }

    /// Best-effort push of `bundles` to every configured `fleet.peers` entry,
    /// all peers at once. A peer that does not answer, or refuses one, is
    /// given up at that bundle. Once `exiting` has resolved, one more `[fleet]
    /// fanout_timeout_ms` is left. Returns how many were accepted.
    pub async fn push_session_handoffs(
        &self,
        bundles: &[crate::session_migrate::SessionHandoffBundle],
        exiting: impl std::future::Future<Output = ()>,
    ) -> usize {
        if bundles.is_empty() {
            return 0;
        }
        let pushed = AtomicUsize::new(0);
        let peers = self.peers();
        let pushes = peers.iter().map(|peer| {
            let pushed = &pushed;
            async move {
                for bundle in bundles {
                    if let Err(reason) = self.push_session_handoff(peer, bundle).await {
                        tracing::warn!(peer = %peer, reason, "session handoff: peer given up");
                        break;
                    }
                    pushed.fetch_add(1, Ordering::Relaxed);
                }
            }
        });
        let all = crate::sharding::write_coord::join_all_futures(pushes.collect());
        let out_of_time = async {
            exiting.await;
            tokio::time::sleep(self.fanout_timeout).await;
        };
        tokio::select! {
            _ = all => {}
            () = out_of_time => {
                tracing::warn!("session handoff: not every session was pushed in time");
            }
        }
        pushed.into_inner()
    }

    /// Refresh live config / peers / secret after an admin reload.
    pub fn update_config(&self, config: Arc<ProxyConfig>) {
        *self.secret.write() = config.fleet.resolved_secret();
        *self.peers.write() = config.fleet.peers.clone();
        *self.config.write() = config;
    }

    pub fn config_sha256(&self) -> String {
        self.config.read().canonical_sha256()
    }

    pub fn status(&self, draining: bool) -> FleetStatusResponse {
        let cfg = self.config.read().clone();
        let peers = self.peers.read().clone();
        let total = 1 + peers.len();
        let quorum_size = (total / 2) + 1;
        let primary = self
            .routing
            .read()
            .as_ref()
            .and_then(|r| r.load().leader.clone())
            .or_else(|| cfg.primary_node().map(|n| n.address().to_string()));
        let last_voted_term = self.votes.lock().last_voted_term;
        let session_migrate_sessions = self
            .session_migrate
            .read()
            .as_ref()
            .map_or(0, |m| m.tracked_sessions_approx());
        FleetStatusResponse {
            enabled: cfg.fleet.enabled,
            node_id: self.node_id.clone(),
            config_sha256: cfg.canonical_sha256(),
            draining,
            primary,
            peers,
            last_voted_term,
            quorum_size,
            session_migrate_sessions,
        }
    }

    /// Compute `(timestamp_secs, lowercase_hex_hmac)` for an outgoing request.
    pub fn sign_request(secret: &str, method: &str, path: &str, body: &[u8]) -> (String, String) {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let ts = now.to_string();
        let sig = Self::compute_hmac(secret, &ts, method, path, body);
        (ts, sig)
    }

    fn compute_hmac(secret: &str, ts: &str, method: &str, path: &str, body: &[u8]) -> String {
        let mut mac =
            HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts arbitrary key len");
        mac.update(ts.as_bytes());
        mac.update(b"\n");
        mac.update(method.as_bytes());
        mac.update(b"\n");
        mac.update(path.as_bytes());
        mac.update(b"\n");
        mac.update(body);
        let bytes = mac.finalize().into_bytes();
        let mut out = String::with_capacity(bytes.len() * 2);
        const HEX: &[u8; 16] = b"0123456789abcdef";
        for &b in &bytes {
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0xf) as usize] as char);
        }
        out
    }

    /// Verify HMAC-SHA256 headers on an incoming fleet HTTP request in constant time.
    pub fn verify_request(
        &self,
        method: &str,
        path: &str,
        body: &[u8],
        headers: &[String],
    ) -> std::result::Result<(), &'static str> {
        let secret = self.secret.read();
        let Some(sec) = secret.as_deref().filter(|s| !s.is_empty()) else {
            return Err("fleet secret not configured");
        };
        let mut ts_hdr = None;
        let mut sig_hdr = None;
        for h in headers {
            if let Some((k, v)) = h.split_once(':') {
                let name = k.trim();
                let val = v.trim();
                if name.eq_ignore_ascii_case(FLEET_TIMESTAMP_HEADER) {
                    ts_hdr = Some(val);
                } else if name.eq_ignore_ascii_case(FLEET_SIGNATURE_HEADER) {
                    sig_hdr = Some(val);
                }
            }
        }
        let ts_str = ts_hdr.ok_or("missing X-Helios-Fleet-Timestamp")?;
        let sig_str = sig_hdr.ok_or("missing X-Helios-Fleet-Signature")?;
        let ts: u64 = ts_str.parse().map_err(|_| "invalid fleet timestamp")?;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        if now.abs_diff(ts) > FLEET_MAX_SKEW_SECS {
            return Err("fleet signature expired outside clock skew window");
        }
        let mut sig_bytes = [0u8; 32];
        if sig_str.len() != 64 {
            return Err("malformed fleet signature");
        }
        for (i, pair) in sig_str.as_bytes().chunks_exact(2).enumerate() {
            let s = std::str::from_utf8(pair).map_err(|_| "malformed fleet signature")?;
            sig_bytes[i] = u8::from_str_radix(s, 16).map_err(|_| "malformed fleet signature")?;
        }
        let mut mac =
            HmacSha256::new_from_slice(sec.as_bytes()).expect("HMAC accepts arbitrary key len");
        mac.update(ts_str.as_bytes());
        mac.update(b"\n");
        mac.update(method.as_bytes());
        mac.update(b"\n");
        mac.update(path.as_bytes());
        mac.update(b"\n");
        mac.update(body);
        mac.verify_slice(&sig_bytes)
            .map_err(|_| "invalid fleet HMAC signature")
    }

    /// Evaluate an incoming peer promotion claim (`POST /api/fleet/promote_claim`).
    pub fn evaluate_promote_claim(&self, req: &PromoteClaimRequest) -> PromoteClaimResponse {
        if !req.old_primary.is_empty() {
            let local_old_healthy = self
                .health_probe
                .read()
                .as_ref()
                .is_some_and(|probe| probe(&req.old_primary));
            if local_old_healthy {
                return PromoteClaimResponse {
                    granted: false,
                    responder: self.node_id.clone(),
                    term: req.term,
                    reason: Some(format!(
                        "{} still healthy on {}",
                        req.old_primary, self.node_id
                    )),
                };
            }
        }
        let mut st = self.votes.lock();
        if req.term <= st.last_voted_term {
            return PromoteClaimResponse {
                granted: false,
                responder: self.node_id.clone(),
                term: st.last_voted_term,
                reason: Some(format!("stale term {} <= {}", req.term, st.last_voted_term)),
            };
        }
        st.last_voted_term = req.term;
        PromoteClaimResponse {
            granted: true,
            responder: self.node_id.clone(),
            term: req.term,
            reason: None,
        }
    }

    /// Collect promotion quorum votes across configured `fleet.peers`.
    pub async fn request_promote_quorum(
        &self,
        candidate: &str,
        old_primary: &str,
    ) -> QuorumOutcome {
        let peers = self.peers();
        let total_members = 1 + peers.len();
        let quorum_needed = (total_members / 2) + 1;
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let seq = self.term_seq.fetch_add(1, Ordering::Relaxed);
        let term = (now_ms << 12) ^ seq;
        {
            let mut st = self.votes.lock();
            if term <= st.last_voted_term {
                return QuorumOutcome {
                    granted: false,
                    votes_for: 0,
                    quorum_needed,
                    total_members,
                    term,
                    responders: Vec::new(),
                };
            }
            st.last_voted_term = term;
        }
        let req = PromoteClaimRequest {
            term,
            proposer: self.node_id.clone(),
            candidate: candidate.to_string(),
            old_primary: old_primary.to_string(),
        };
        let body = serde_json::to_vec(&req).unwrap_or_default();
        let secret = self.secret();

        let mut handles = Vec::with_capacity(peers.len());
        for peer in peers {
            let client = self.client.clone();
            let body = body.clone();
            let sec = secret.clone();
            let timeout = self.fanout_timeout;
            handles.push(tokio::spawn(async move {
                let url = format!("{}/api/fleet/promote_claim", peer.trim_end_matches('/'));
                let mut builder = client
                    .post(&url)
                    .header("content-type", "application/json")
                    .body(body.clone());
                if let Some(s) = sec.as_deref() {
                    let (ts, sig) =
                        Self::sign_request(s, "POST", "/api/fleet/promote_claim", &body);
                    builder = builder
                        .header(FLEET_TIMESTAMP_HEADER, ts)
                        .header(FLEET_SIGNATURE_HEADER, sig);
                }
                match tokio::time::timeout(timeout, builder.send()).await {
                    Ok(Ok(resp)) if resp.status().is_success() => {
                        resp.json::<PromoteClaimResponse>().await.ok()
                    }
                    _ => None,
                }
            }));
        }

        let mut votes_for = 1usize; // self vote
        let mut responders = Vec::new();
        for h in handles {
            if let Ok(Some(r)) = h.await {
                if r.granted {
                    votes_for += 1;
                }
                responders.push(r);
            }
        }
        QuorumOutcome {
            granted: votes_for >= quorum_needed,
            votes_for,
            quorum_needed,
            total_members,
            term,
            responders,
        }
    }

    /// Best-effort bounded invalidation fan-out across configured `fleet.peers`.
    pub async fn fanout_invalidate(&self, payload: &FleetInvalidatePayload) -> Vec<(String, bool)> {
        let peers = self.peers();
        if peers.is_empty() {
            return Vec::new();
        }
        let body = serde_json::to_vec(payload).unwrap_or_default();
        let secret = self.secret();
        let mut tasks = Vec::with_capacity(peers.len());
        for peer in peers {
            let client = self.client.clone();
            let body = body.clone();
            let sec = secret.clone();
            let timeout = self.fanout_timeout;
            tasks.push(tokio::spawn(async move {
                let url = format!("{}/api/fleet/invalidate", peer.trim_end_matches('/'));
                let mut builder = client
                    .post(&url)
                    .header("content-type", "application/json")
                    .body(body.clone());
                if let Some(s) = sec.as_deref() {
                    let (ts, sig) = Self::sign_request(s, "POST", "/api/fleet/invalidate", &body);
                    builder = builder
                        .header(FLEET_TIMESTAMP_HEADER, ts)
                        .header(FLEET_SIGNATURE_HEADER, sig);
                }
                let ok = matches!(
                    tokio::time::timeout(timeout, builder.send()).await,
                    Ok(Ok(r)) if r.status().is_success()
                );
                (peer, ok)
            }));
        }
        let mut results = Vec::with_capacity(tasks.len());
        for t in tasks {
            if let Ok(pair) = t.await {
                results.push(pair);
            }
        }
        results
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hmac_signing_verifies_valid_and_rejects_tampered_requests() {
        let mut cfg = ProxyConfig::default();
        cfg.fleet.enabled = true;
        cfg.fleet.node_id = Some("proxy-a".into());
        cfg.fleet.secret = Some("fleet-test-secret".into());
        let coord = FleetCoordinator::new(Arc::new(cfg));

        let body = br#"{"tables":["items"]}"#;
        let (ts, sig) = FleetCoordinator::sign_request(
            "fleet-test-secret",
            "POST",
            "/api/fleet/invalidate",
            body,
        );
        let headers = vec![
            format!("{FLEET_TIMESTAMP_HEADER}: {ts}"),
            format!("{FLEET_SIGNATURE_HEADER}: {sig}"),
        ];
        assert!(coord
            .verify_request("POST", "/api/fleet/invalidate", body, &headers)
            .is_ok());

        // Tampered body or stale timestamp must fail closed.
        assert!(coord
            .verify_request(
                "POST",
                "/api/fleet/invalidate",
                br#"{"tables":["other"]}"#,
                &headers
            )
            .is_err());
        let old_headers = vec![
            format!("{FLEET_TIMESTAMP_HEADER}: 1000"),
            format!("{FLEET_SIGNATURE_HEADER}: {sig}"),
        ];
        assert!(coord
            .verify_request("POST", "/api/fleet/invalidate", body, &old_headers)
            .is_err());
    }

    #[test]
    fn promote_claim_rejects_stale_terms() {
        let mut cfg = ProxyConfig::default();
        cfg.fleet.enabled = true;
        cfg.fleet.node_id = Some("proxy-b".into());
        cfg.fleet.secret = Some("s".into());
        let coord = FleetCoordinator::new(Arc::new(cfg));

        let first = coord.evaluate_promote_claim(&PromoteClaimRequest {
            term: 10,
            proposer: "proxy-a".into(),
            candidate: "db2:5432".into(),
            old_primary: "db1:5432".into(),
        });
        assert!(first.granted);

        let stale = coord.evaluate_promote_claim(&PromoteClaimRequest {
            term: 10,
            proposer: "proxy-c".into(),
            candidate: "db3:5432".into(),
            old_primary: "db1:5432".into(),
        });
        assert!(!stale.granted);
    }

    #[tokio::test]
    async fn accept_session_handoff_verifies_resume_token_and_stores_session() {
        let mut cfg = ProxyConfig::default();
        cfg.fleet.enabled = true;
        cfg.fleet.secret = Some("handoff-secret".into());
        cfg.fleet.session_migrate_enabled = true;
        cfg.fleet.session_migrate_token_ttl_secs = 300;
        cfg.fleet.peers = vec!["http://127.0.0.1:9".into()];
        let coord = FleetCoordinator::new(Arc::new(cfg.clone()));
        let migrator = Arc::new(crate::session_migrate::SessionMigrate::new());
        coord.attach_session_migrate(migrator.clone());

        let sid = uuid::Uuid::new_v4();
        let state = crate::session_migrate::SessionState::new(
            sid,
            "alice".into(),
            "appdb".into(),
            crate::NodeId::new(),
        );
        let bundle =
            crate::session_migrate::SessionHandoffBundle::seal(state, 0x99, Some("handoff-secret"));
        let (accepted_id, min_lsn) = coord.accept_session_handoff(&bundle).await.unwrap();
        assert_eq!(accepted_id, sid);
        assert_eq!(min_lsn, 0x99);
        assert!(migrator.received_session(&sid).await.is_some());
        assert_eq!(coord.status(false).session_migrate_sessions, 1);

        // Wrong signature must fail closed.
        let bad = crate::session_migrate::SessionHandoffBundle::seal(
            crate::session_migrate::SessionState::new(
                uuid::Uuid::new_v4(),
                "alice".into(),
                "appdb".into(),
                crate::NodeId::new(),
            ),
            0x99,
            Some("wrong"),
        );
        assert!(coord.accept_session_handoff(&bad).await.is_err());

        // A reload that switches the fleet off ends the exchange.
        coord.accept_session_handoff(&bundle).await.unwrap();
        cfg.fleet.enabled = false;
        coord.update_config(Arc::new(cfg));
        assert!(coord.accept_session_handoff(&bundle).await.is_err());
        assert!(coord.session_handoffs(1).await.is_empty());
    }

    /// Pushing sessions runs beside a drain that is bounded in time: peers
    /// are served at the same time, one that does not answer or refuses costs
    /// a single request however many sessions there are, and the push ends
    /// soon after the drain.
    #[tokio::test]
    async fn pushing_sessions_gives_up_on_a_silent_peer() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let bind = || tokio::net::TcpListener::bind("127.0.0.1:0");
        let (silent, answering, refusing) = (
            bind().await.unwrap(),
            bind().await.unwrap(),
            bind().await.unwrap(),
        );
        let mut cfg = ProxyConfig::default();
        cfg.fleet.enabled = true;
        cfg.fleet.session_migrate_enabled = true;
        cfg.fleet.fanout_timeout_ms = 2000;
        cfg.fleet.peers = [&silent, &answering, &refusing]
            .map(|l| format!("http://{}", l.local_addr().unwrap()))
            .to_vec();
        let asked = Arc::new(AtomicUsize::new(0));
        let count = asked.clone();
        tokio::spawn(async move {
            // Accepts connections and never answers.
            let mut held = Vec::new();
            while let Ok((peer, _)) = silent.accept().await {
                count.fetch_add(1, Ordering::Relaxed);
                held.push(peer);
            }
        });
        let refused = Arc::new(AtomicUsize::new(0));
        for (listener, status, count) in [
            (answering, "200 OK", Arc::default()),
            (refusing, "400 Bad Request", refused.clone()),
        ] {
            tokio::spawn(async move {
                while let Ok((mut peer, _)) = listener.accept().await {
                    let count = Arc::clone(&count);
                    tokio::spawn(async move {
                        let mut request = [0u8; 4096];
                        while matches!(peer.read(&mut request).await, Ok(n) if n > 0) {
                            count.fetch_add(1, Ordering::Relaxed);
                            let reply = format!(
                                "HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            );
                            let _ = peer.write_all(reply.as_bytes()).await;
                            let _ = peer.shutdown().await;
                        }
                    });
                }
            });
        }

        let coord = FleetCoordinator::new(Arc::new(cfg));
        assert!(
            coord.session_handoffs(1).await.is_empty(),
            "nothing attached"
        );
        let migrator = Arc::new(crate::session_migrate::SessionMigrate::new());
        coord.attach_session_migrate(migrator.clone());
        for _ in 0..20 {
            migrator
                .register_session(crate::session_migrate::SessionState::new(
                    uuid::Uuid::new_v4(),
                    "alice".into(),
                    "appdb".into(),
                    crate::NodeId::new(),
                ))
                .await
                .unwrap();
        }
        let bundles = coord.session_handoffs(1).await;
        assert_eq!(bundles.len(), 20);
        let pushed = coord
            .push_session_handoffs(&bundles, std::future::pending())
            .await;
        assert_eq!(pushed, 20, "all of them to the peer that answers");
        assert_eq!(refused.load(Ordering::Relaxed), 1, "one refusal is enough");
        assert_eq!(
            asked.load(Ordering::Relaxed),
            1,
            "the silent peer is asked once, not once per session"
        );

        // The drain is over: it stops with what it has.
        let many = vec![bundles[0].clone(); 100_000];
        let started = std::time::Instant::now();
        let pushed = coord.push_session_handoffs(&many, async {}).await;
        assert!(pushed < many.len());
        assert!(started.elapsed() < Duration::from_secs(5));
    }
}
