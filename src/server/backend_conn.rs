use super::*;

/// What a backend's `server_version` contains when it is HeliosDB-Nano or
/// HeliosDB-Lite (compared ASCII case-insensitively).
#[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
const HELIOSDB_VERSION_MARK: &[u8] = b"HeliosDB";

/// How a request that is neither a write nor hint-forced to a node is routed
/// (see [`ProxyServer::choose_target_node`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ReadRoute {
    /// Reads are not offloaded, or the session is inside a transaction: stay
    /// on the session's node (pick a read node only when it has none or it
    /// is unhealthy).
    Stay,
    /// The primary must serve it: go to the session's home node.
    Home,
    /// A standby may serve it.
    Offload,
}

/// Read-routing inputs the client loop hands to the forward paths.
pub(super) struct ReadRouting<'a> {
    /// `[load_balancer]` offloads reads and a standby can serve them.
    pub(super) offload_on: bool,
    /// ...and this session may still read from a standby (not pinned).
    pub(super) may_offload: bool,
    /// Extended protocol: every statement of the batch is a standby-safe
    /// read. The simple path classifies its final SQL itself.
    pub(super) batch_reads: bool,
    /// Extended protocol: the batch is a whole `Sync`-terminated cycle with
    /// no `Flush` part forwarded before it; a split cycle stays home.
    pub(super) batch_whole: bool,
    /// The session's tracked `SET`s, mirrored onto a standby connection
    /// before its next read, and the epoch that names this set.
    pub(super) gucs: &'a [String],
    pub(super) guc_epoch: u64,
    /// `[load_balancer] read_your_writes_ms`.
    pub(super) read_your_writes: Duration,
}

impl ReadRouting<'_> {
    /// No read offload (internal re-execution paths).
    pub(super) const OFF: ReadRouting<'static> = ReadRouting {
        offload_on: false,
        may_offload: false,
        batch_reads: false,
        batch_whole: false,
        gucs: &[],
        guc_epoch: 0,
        read_your_writes: Duration::ZERO,
    };

    /// The route of a request that is not classified as a write and is not
    /// forced to a node. `standby_hint`: a `route=standby` hint, which also
    /// overrides read-your-writes; `standby_safe`: whether the request is a
    /// read a standby may serve. A request the proxy cannot vouch for
    /// (`CALL`, `DO`, `EXECUTE`, a function that may write, …) counts as a
    /// write for read-your-writes.
    pub(super) fn route(
        &self,
        session: &ClientSession,
        standby_hint: bool,
        standby_safe: impl FnOnce() -> bool,
    ) -> ReadRoute {
        if !self.offload_on
            || session
                .in_transaction
                .load(std::sync::atomic::Ordering::Relaxed)
        {
            return ReadRoute::Stay;
        }
        if !self.may_offload {
            return ReadRoute::Home;
        }
        let safe = standby_safe();
        if !safe {
            self.note_write(session);
        }
        let wrote_recently = !self.read_your_writes.is_zero()
            && session
                .last_write
                .lock()
                .is_some_and(|t| t.elapsed() < self.read_your_writes);
        if standby_hint || (safe && !wrote_recently) {
            ReadRoute::Offload
        } else {
            ReadRoute::Home
        }
    }

    /// Causal LSN-aware variant of [`Self::route`] (`D1` / `PX-S02`).
    ///
    /// When `[lag_routing] causal_lsn = true` and `session` carries a causal
    /// LSN watermark (`required_min_lsn` or `query_min_lsn`) with standby LSN
    /// telemetry available (or an explicit client watermark), offloads safe
    /// reads immediately to standbys whose `replay_lsn >= min_lsn` even before
    /// `read_your_writes` elapses; if no standby has caught up,
    /// `choose_target_node` falls back to the primary. When LSNs are unknown,
    /// preserves [`Self::route`]'s exact time-window behavior.
    pub(super) fn route_causal(
        &self,
        session: &ClientSession,
        state: &ServerState,
        config: &ProxyConfig,
        standby_hint: bool,
        standby_safe: impl FnOnce() -> bool,
    ) -> ReadRoute {
        let (min_lsn, explicit_lsn) = ProxyServer::effective_session_min_lsn(session, config);
        if min_lsn > 0 && (explicit_lsn || ProxyServer::any_standby_has_lsn(state, config)) {
            if !self.offload_on
                || session
                    .in_transaction
                    .load(std::sync::atomic::Ordering::Relaxed)
            {
                return ReadRoute::Stay;
            }
            if !self.may_offload {
                return ReadRoute::Home;
            }
            let safe = standby_safe();
            if !safe {
                self.note_write(session);
                ProxyServer::note_write_lsn(session, state, config);
            }
            return if standby_hint || safe {
                ReadRoute::Offload
            } else {
                ReadRoute::Home
            };
        }
        self.route(session, standby_hint, standby_safe)
    }

    /// Note a write (or `SET`, or transaction control) the session sent, for
    /// read-your-writes. Only while reads are offloaded.
    pub(super) fn note_write(&self, session: &ClientSession) {
        if self.offload_on && !self.read_your_writes.is_zero() {
            *session.last_write.lock() = Some(std::time::Instant::now());
        }
    }
}

/// What a forward path (`forward_simple_query`, `forward_extended_batch`)
/// works with besides the request. Passed by value and destructured on entry,
/// so the bodies keep the locals separate parameters gave them.
pub(super) struct ForwardCtx<'a> {
    pub(super) client: &'a mut ClientStream,
    /// The session's per-node backend connections.
    pub(super) conns: &'a mut ConnMap,
    /// The node the request stays on unless routing moves it: the session's
    /// current node, the node holding the unnamed statement a Parse-less batch
    /// binds, or the replacement node on a TR re-execution.
    pub(super) current_node: Option<&'a str>,
    pub(super) reads: &'a ReadRouting<'a>,
    pub(super) session: &'a Arc<ClientSession>,
    pub(super) state: &'a Arc<ServerState>,
    pub(super) config: &'a ProxyConfig,
    /// Filled on a backend fault (failed node, delivery phase); a client-side
    /// error leaves it untouched.
    pub(super) fault: &'a mut Option<BackendFault>,
    /// The request continues a cycle a backend connection already holds open
    /// (a Flush dispatched part of it, or an extended COPY awaits its Sync):
    /// part of a request admitted already, it is neither refused (rate limit,
    /// open circuit) nor answered from a cache, nor routed anywhere but that
    /// connection, any of which would leave the cycle open behind a reply its
    /// backend never gave. `None`: a new request.
    pub(super) continues_cycle: Option<OpenCycle<'a>>,
}

/// The cycle a backend connection holds open, as the request continuing it
/// sees it (see [`ForwardCtx::continues_cycle`]).
#[derive(Debug, Clone, Copy)]
pub(super) struct OpenCycle<'a> {
    /// The node whose connection holds the cycle. The request goes there
    /// whatever routing would pick (read offload, a hint, an unhealthy or
    /// disabled node): that connection's reply, or its failure, settles the
    /// cycle. With that connection gone the request is a fault on it.
    pub(super) node: &'a str,
    /// The request runs statements of its own (an `Execute`, a `Query`): the
    /// rate limiter charges it like any request, but paces it instead of
    /// refusing it (`rate_limit_pace`). A batch that runs none (a bare
    /// `Sync` or `Flush`, a `Close`) is not charged.
    pub(super) runs: bool,
}

impl OpenCycle<'_> {
    /// The connection holding the cycle is gone (its backend died, or the
    /// session dropped it): the request continuing the cycle is a fault on
    /// that node, never sent to a fresh connection that knows nothing of the
    /// cycle. Part of the cycle may already have run there, so its outcome
    /// is unknown.
    pub(super) fn lost(
        &self,
        conns: &ConnMap,
        fault: &mut Option<BackendFault>,
    ) -> Option<ProxyError> {
        if conns.contains_key(self.node) {
            return None;
        }
        let e = ProxyError::Connection(format!(
            "the backend connection holding the open extended-protocol cycle on {} is gone",
            self.node
        ));
        BackendFault::set(fault, self.node, FaultPhase::OutcomeUnknown, &e);
        Some(e)
    }
}

/// Read offload under pass-through auth: the standbys that refused a login
/// the proxy opened without a password, per (user, database) — `pg_hba.conf`
/// decides per user and database, so a refusal says nothing about other
/// logins. Sessions without a backend credential skip a standby that refused
/// their login; a SIGHUP reload forgets every refusal.
///
/// Bounded reason set for standby read-offload refusals (fallback to primary).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(usize)]
pub(crate) enum OffloadRefusalReason {
    AuthRefused = 0,
    ServerFull = 1,
    ProxyCapReached = 2,
    Timeout = 3,
    BackendUnavailable = 4,
    MirrorSettingsRefused = 5,
    MirrorNetworkError = 6,
}

impl OffloadRefusalReason {
    pub(crate) const ALL: [Self; 7] = [
        Self::AuthRefused,
        Self::ServerFull,
        Self::ProxyCapReached,
        Self::Timeout,
        Self::BackendUnavailable,
        Self::MirrorSettingsRefused,
        Self::MirrorNetworkError,
    ];

    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::AuthRefused => "auth_refused",
            Self::ServerFull => "server_full",
            Self::ProxyCapReached => "proxy_cap_reached",
            Self::Timeout => "timeout",
            Self::BackendUnavailable => "backend_unavailable",
            Self::MirrorSettingsRefused => "mirror_settings_refused",
            Self::MirrorNetworkError => "mirror_network_error",
        }
    }

    const fn index(self) -> usize {
        self as usize
    }

    pub(crate) const fn from_open_failure_class(class: crate::FailureClass) -> Self {
        match class {
            crate::FailureClass::LoginRefused => Self::AuthRefused,
            crate::FailureClass::ServerFull => Self::ServerFull,
            crate::FailureClass::ProxyCapRefused => Self::ProxyCapReached,
            crate::FailureClass::TimeoutOrWait => Self::Timeout,
            crate::FailureClass::NodeFault
            | crate::FailureClass::ClientError
            | crate::FailureClass::ReplayStatementRefused
            | crate::FailureClass::SessionConfigRefused => Self::BackendUnavailable,
        }
    }

    pub(crate) const fn from_mirror_failure_class(class: crate::FailureClass) -> Self {
        match class {
            crate::FailureClass::TimeoutOrWait => Self::Timeout,
            crate::FailureClass::NodeFault => Self::MirrorNetworkError,
            crate::FailureClass::ClientError
            | crate::FailureClass::ProxyCapRefused
            | crate::FailureClass::LoginRefused
            | crate::FailureClass::ServerFull
            | crate::FailureClass::ReplayStatementRefused
            | crate::FailureClass::SessionConfigRefused => Self::MirrorSettingsRefused,
        }
    }
}

/// Low-overhead relaxed atomic counters for refused standby read offloads by
/// explicit reason.
#[derive(Debug, Default)]
pub(crate) struct OffloadRefusalCounters {
    counts: [std::sync::atomic::AtomicU64; OffloadRefusalReason::ALL.len()],
}

impl OffloadRefusalCounters {
    pub(crate) fn record(&self, reason: OffloadRefusalReason) {
        self.counts[reason.index()].fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn get(&self, reason: OffloadRefusalReason) -> u64 {
        self.counts[reason.index()].load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn total(&self) -> u64 {
        OffloadRefusalReason::ALL.iter().map(|r| self.get(*r)).sum()
    }

    pub(crate) fn snapshot(&self) -> std::collections::BTreeMap<&'static str, u64> {
        OffloadRefusalReason::ALL
            .iter()
            .map(|r| (r.label(), self.get(*r)))
            .collect()
    }

    pub(crate) fn to_json(&self) -> serde_json::Value {
        let map: serde_json::Map<String, serde_json::Value> = self
            .snapshot()
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.into()))
            .collect();
        serde_json::Value::Object(map)
    }

    pub(crate) fn write_prometheus(&self, out: &mut String) {
        use std::fmt::Write as _;
        let _ = writeln!(
            out,
            "# HELP heliosdb_proxy_standby_offload_refusals_total Offloaded standby reads refused and sent to the primary, by reason"
        );
        let _ = writeln!(
            out,
            "# TYPE heliosdb_proxy_standby_offload_refusals_total counter"
        );
        for reason in OffloadRefusalReason::ALL {
            let _ = writeln!(
                out,
                "heliosdb_proxy_standby_offload_refusals_total{{reason=\"{}\"}} {}",
                reason.label(),
                self.get(reason)
            );
        }
    }
}

/// Also the nodes that lately refused a connection at their
/// `max_connections`: a read that another node can serve does not ask them
/// again for a while.
#[derive(Default)]
pub(super) struct OffloadRefusals {
    /// Set by the first refusal, so routing touches the set (and builds a
    /// session's login) only once some standby has refused one.
    any: std::sync::atomic::AtomicBool,
    refused: dashmap::DashSet<(String, String, String)>,
    full: dashmap::DashMap<String, tokio::time::Instant>,
    /// Monotonic per-reason refusal counters (preserved across `clear()`).
    pub(super) counters: Arc<OffloadRefusalCounters>,
}

impl OffloadRefusals {
    /// `node` refused a connection at its `max_connections`.
    fn note_full(&self, node: &str) {
        self.full
            .insert(node.to_string(), tokio::time::Instant::now());
    }

    /// Whether `node` did so less than `within` ago and has taken none since.
    fn recently_full(&self, node: &str, within: Duration) -> bool {
        self.full.get(node).is_some_and(|at| at.elapsed() < within)
    }

    /// Whether any standby refused any login.
    pub(super) fn any(&self) -> bool {
        self.any.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Remember that `node` refused `login` (user, database); true the
    /// first time.
    pub(super) fn insert(&self, node: &str, login: &(String, String)) -> bool {
        let first = self
            .refused
            .insert((node.to_string(), login.0.clone(), login.1.clone()));
        self.any.store(true, std::sync::atomic::Ordering::Relaxed);
        first
    }

    /// Whether `node` refused `login`.
    pub(super) fn refused(&self, node: &str, login: &(String, String)) -> bool {
        self.any()
            && self
                .refused
                .contains(&(node.to_string(), login.0.clone(), login.1.clone()))
    }

    /// Forget every refusal (the standbys' auth may have changed).
    pub(super) fn clear(&self) {
        self.any.store(false, std::sync::atomic::Ordering::Relaxed);
        self.refused.clear();
        self.full.clear();
    }
}

/// Pre-acquired node and tenant pool slots for [`ProxyServer::dial_backend_with_slots`].
#[derive(Default)]
struct PreAcquiredSlots {
    node_slot: Option<crate::node_slots::Slot>,
    tenant_slot: Option<crate::node_slots::Slot>,
}

/// Session-level GUC multiplexing inputs carried through connection acquisition.
#[cfg(feature = "pool-modes")]
struct MultiplexGucTarget {
    digest: [u8; 32],
    gucs: Option<Arc<[String]>>,
    has_role: bool,
    enabled: bool,
}

#[cfg(feature = "pool-modes")]
impl MultiplexGucTarget {
    fn for_session(session: &ClientSession, config: &ProxyConfig) -> Self {
        if config.pool_mode.multiplex_session_settings {
            let snap = session.guc_snapshot.lock();
            Self {
                digest: snap.guc_digest,
                gucs: Some(snap.gucs.clone()),
                has_role: snap.has_role,
                enabled: snap.valid,
            }
        } else {
            Self {
                digest: [0; 32],
                gucs: None,
                has_role: false,
                enabled: false,
            }
        }
    }
}

/// Context passed into [`ProxyServer::acquire_via_handoff_or_dial`].
#[cfg(feature = "pool-modes")]
struct LeaseAdoptCtx<'a> {
    owner_state: &'a mut crate::pool::ConnectionOwnerState,
    owner: Option<&'a crate::pool::PoolOwnerKey>,
    gucs: &'a MultiplexGucTarget,
    config: &'a ProxyConfig,
}

#[cfg(feature = "pool-modes")]
struct HandoffAcquireCtx<'a> {
    pool: &'a crate::pool::BackendIdlePool,
    key: &'a str,
    target: &'a str,
    lease: crate::pool::LeaseOptions,
    gucs: &'a MultiplexGucTarget,
    owner: Option<&'a crate::pool::PoolOwnerKey>,
    node_capped: bool,
    tenant_capped: bool,
}

#[cfg(feature = "pool-modes")]
pub(super) struct PoolKeyBuf {
    buf: [u8; 256],
    len: usize,
    overflow: Option<String>,
}

#[cfg(feature = "pool-modes")]
impl PoolKeyBuf {
    #[inline]
    pub(super) fn new() -> Self {
        Self {
            buf: [0u8; 256],
            len: 0,
            overflow: None,
        }
    }

    #[inline]
    pub(super) fn push_str(&mut self, s: &str) {
        if let Some(ref mut ov) = self.overflow {
            ov.push_str(s);
            return;
        }
        let bytes = s.as_bytes();
        if self.len + bytes.len() <= self.buf.len() {
            self.buf[self.len..self.len + bytes.len()].copy_from_slice(bytes);
            self.len += bytes.len();
        } else {
            let mut ov = String::with_capacity(self.len + bytes.len());
            // Only valid UTF-8 `&str` chunks are ever appended.
            ov.push_str(
                std::str::from_utf8(&self.buf[..self.len])
                    .expect("PoolKeyBuf contains only UTF-8 slices"),
            );
            ov.push_str(s);
            self.overflow = Some(ov);
        }
    }

    #[inline]
    pub(super) fn as_str(&self) -> &str {
        if let Some(ref ov) = self.overflow {
            ov.as_str()
        } else {
            std::str::from_utf8(&self.buf[..self.len])
                .expect("PoolKeyBuf contains only UTF-8 slices")
        }
    }
}

#[cfg(feature = "pool-modes")]
impl std::fmt::Write for PoolKeyBuf {
    #[inline]
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        self.push_str(s);
        Ok(())
    }
}

/// Context passed into [`ProxyServer::deliver_or_park_conn`].
#[cfg(feature = "pool-modes")]
struct ParkDeliveryCtx<'a> {
    pool: &'a crate::pool::BackendIdlePool,
    key: &'a str,
    node: &'a str,
    settings: crate::pool::ParkedSettings,
    owner_state: crate::pool::ConnectionOwnerState,
}

impl ProxyServer {
    /// Decide which node a request should be routed to, without doing any
    /// I/O. A write goes to the write target (reusing `current_node` when it
    /// is one); a hint-forced request to its node. Any other request follows
    /// `read` (see [`ReadRoute`]); with [`ReadRoute::Stay`] it reuses a
    /// healthy `current_node` (sticky session) as before read offload
    /// existed. Returns the address — the key into the per-session
    /// connection cache — and whether it is an offloaded read on a standby.
    pub(super) async fn choose_target_node(
        is_write: bool,
        forced_target: Option<String>,
        current_node: Option<&str>,
        read: ReadRoute,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> Result<(String, bool)> {
        // With `[sharding]`, every node is a different part of the data and a
        // transaction is open on some of them only: whatever is not placed by
        // the shard map stays there, also while that shard counts as
        // unhealthy and whatever a hint names. Any other shard would answer
        // `COMMIT` without having the transaction.
        if state.sharding.is_some() {
            if let Some(node) = Self::open_tx_shard(session, current_node) {
                return Ok((node, false));
            }
        }

        // After a migration cutover, every request stays on the promoted
        // target — never route back to the former primary.
        if let Some(addr) = state
            .cutover
            .load()
            .as_ref()
            .as_ref()
            .map(|t| t.addr.clone())
        {
            return Ok((addr, false));
        }

        // Read-your-writes: within the window after a write, a read is pinned to
        // the primary (overriding the reuse-of-a-standby path) so the client
        // observes its own writes despite replica lag — unless causal LSN
        // tracking (`PX-S02`) has standby WAL replay telemetry, in which case
        // standby selection filters directly by `replay_lsn >= min_lsn`.
        #[cfg(feature = "lag-routing")]
        if !is_write && forced_target.is_none() && config.lag_routing.enabled {
            let (min_lsn, explicit_lsn) = Self::effective_session_min_lsn(session, config);
            let causal_active =
                min_lsn > 0 && (explicit_lsn || Self::any_standby_has_lsn(state, config));
            if !causal_active {
                let last_write = *session.last_write_at.read().await;
                if Self::ryw_pins_primary(last_write, config.lag_routing.ryw_window_ms) {
                    tracing::debug!(target: "helios::routing", "read-your-writes: pinning read to primary");
                    return Ok((
                        Self::select_primary_with_timeout(session, state, config).await?,
                        false,
                    ));
                }
            }
        }

        if let Some(forced) = forced_target {
            // A node *name* resolves to its address, so `/*helios:node=pg-standby*/`
            // (and a plugin `Node("name")`) can name a node. The callers
            // refuse anything that is not a configured node before this;
            // here it is checked again rather than dialed.
            return Self::resolve_forced_target(config, &forced)
                .map(|address| (address, false))
                .map_err(ProxyError::Routing);
        }

        let healthy = |addr: &str| {
            state
                .health
                .load()
                .get(addr)
                .map(|h| h.healthy)
                .unwrap_or(false)
        };
        if !is_write {
            match read {
                ReadRoute::Stay => {}
                ReadRoute::Offload => {
                    let sync_only =
                        config.load_balancer.standby_reads == crate::config::StandbyReads::Sync;
                    let login = Self::refusable_login(state, session).await;
                    let sticky = session.read_node.lock().clone();
                    if let Some(prev) = sticky {
                        if Self::keep_sticky_standby_for(
                            session,
                            state,
                            config,
                            &prev,
                            sync_only,
                            login.as_ref(),
                        ) {
                            *session.current_node.write().await = Some(prev.clone());
                            return Ok((prev, true));
                        }
                    }
                    if let Some(addr) =
                        Self::pick_standby(session, state, config, sync_only, login.as_ref()).await
                    {
                        if !Self::is_write_target(state, config, &addr) {
                            *session.read_node.lock() = Some(addr.clone());
                            return Ok((addr, true));
                        }
                    }
                    *session.read_node.lock() = None;
                    // No standby qualifies right now: the primary serves it.
                    if let Some(c) = current_node {
                        if healthy(c) && Self::is_write_target(state, config, c) {
                            return Ok((c.to_string(), false));
                        }
                    }
                    if let Some(home) = Self::home_node(state, config) {
                        return Ok((home, false));
                    }
                }
                ReadRoute::Home => {
                    if let Some(c) = current_node {
                        if healthy(c) && Self::is_write_target(state, config, c) {
                            return Ok((c.to_string(), false));
                        }
                    }
                    if let Some(home) = Self::home_node(state, config) {
                        return Ok((home, false));
                    }
                    // No primary right now: behave as without offload, so a
                    // read can still be served by a standby during an outage.
                }
            }
        }

        let need_switch = if let Some(current) = current_node {
            if !healthy(current) {
                true
            } else if is_write {
                !Self::is_write_target(state, config, current)
            } else {
                let (min_lsn, explicit_lsn) = Self::effective_session_min_lsn(session, config);
                if min_lsn > 0 && !Self::is_write_target(state, config, current) {
                    let cluster_has_lsn = Self::any_standby_has_lsn(state, config);
                    let replay = if state.authoritative_topology {
                        state
                            .routing
                            .load()
                            .replicas
                            .iter()
                            .find(|r| r.address == current)
                            .and_then(|r| r.replay_lsn)
                    } else {
                        state.health.load().get(current).and_then(|h| h.replay_lsn)
                    };
                    !Self::standby_satisfies_min_lsn(replay, min_lsn, explicit_lsn, cluster_has_lsn)
                } else {
                    false
                }
            }
        } else {
            true
        };
        if need_switch {
            if is_write {
                Ok((
                    Self::select_primary_with_timeout(session, state, config).await?,
                    false,
                ))
            } else {
                Ok((Self::select_read_node(session, state, config).await?, false))
            }
        } else {
            Ok((current_node.unwrap().to_string(), false))
        }
    }

    /// The (user, database) a session's backend connections log in as.
    async fn login(session: &ClientSession) -> (String, String) {
        let vars = session.variables.read().await;
        let user = vars.get("user").cloned().unwrap_or_default();
        let database = vars
            .get("database")
            .cloned()
            .unwrap_or_else(|| user.clone());
        (user, database)
    }

    /// The login a standby may have refused ([`OffloadRefusals`]): `None`
    /// while no standby has refused any, or when the session holds a backend
    /// credential (it can answer a password request).
    pub(super) async fn refusable_login(
        state: &ServerState,
        session: &ClientSession,
    ) -> Option<(String, String)> {
        if !state.offload_refusals.any() || session.backend_credential.read().await.is_some() {
            return None;
        }
        Some(Self::login(session).await)
    }

    /// Whether the home serves a read whose node could not be opened: any
    /// offloaded read, and one that a tag or a hint `placed` on a standby that
    /// refused this login. That standby is up, so it stays the choice of the
    /// tag, also for a second attempt.
    pub(super) fn read_goes_home(
        offloaded: bool,
        placed: bool,
        target: &str,
        err: &ProxyError,
        state: &ServerState,
        config: &ProxyConfig,
    ) -> bool {
        offloaded
            || (placed
                && Self::classify_proxy_error(err) == crate::FailureClass::LoginRefused
                && !Self::is_write_target(state, config, target))
    }

    /// An offloaded read could not open its standby connection; the caller
    /// serves it from the home instead. A standby that wants a password the
    /// proxy does not hold (pass-through auth) refuses this login for every
    /// session without a credential: remember the refusal so those sessions
    /// stop trying the node, keep this session's reads home, and do not count
    /// it as a backend fault (the node is healthy). A node at its
    /// `max_connections` is healthy too: the session's next read may go to
    /// another standby. Any other failure demotes the node as a failed
    /// connection always does.
    pub(super) async fn offload_refused(
        state: &Arc<ServerState>,
        session: &ClientSession,
        node: &str,
        err: &ProxyError,
    ) {
        state
            .metrics
            .read_mirror_failures
            .fetch_add(1, Ordering::Relaxed);
        let class = Self::classify_proxy_error(err);
        state
            .offload_refusals
            .counters
            .record(OffloadRefusalReason::from_open_failure_class(class));
        if class != crate::FailureClass::LoginRefused {
            if matches!(err, ProxyError::PoolExhausted(_)) {
                *session.read_node.lock() = None;
            }
            Self::record_backend_failure_class(state, node, class, &err.to_string());
            return;
        }
        session
            .reads_pinned
            .store(true, std::sync::atomic::Ordering::Relaxed);
        if session.backend_credential.read().await.is_some() {
            return;
        }
        let login = Self::login(session).await;
        if state.offload_refusals.insert(node, &login) {
            tracing::warn!(
                target: "helios::routing",
                node = %node,
                user = %login.0,
                database = %login.1,
                error = %err,
                "standby refused a login without a password: with pass-through auth, this user's reads of this database stay on the primary for sessions without a backend credential until a SIGHUP reload (use [auth] mode = \"scram\" with an auth_file, or let the standby trust the proxy)"
            );
        }
    }

    /// Read offload: remember where the session's last request that was not
    /// an offloaded read ran — its home, the socket the idle watch covers.
    pub(super) fn note_home(
        home: &mut Option<String>,
        used: Option<&str>,
        session: &ClientSession,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) {
        let Some(node) = used else {
            return;
        };
        let offloaded = session.read_node.lock().as_deref() == Some(node)
            && !Self::is_write_target(state, config, node);
        if !offloaded && home.as_deref() != Some(node) {
            *home = Some(node.to_string());
        }
    }

    /// A standby socket kept for offloaded reads is not watched while the
    /// session idles on its home. Before reusing it, drop it if the backend
    /// closed it or sent anything unsolicited (a FATAL before closing): it
    /// holds nothing the session cannot rebuild, and `ensure_conn` dials anew.
    pub(super) fn drop_if_unusable(conns: &mut ConnMap, target: &str) {
        let Some(bc) = conns.get_mut(target) else {
            return;
        };
        let mut probe = [0u8; 1];
        let idle = bc.response_buf.is_empty()
            && matches!(
                bc.stream.try_read(&mut probe),
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock
            );
        if !idle {
            conns.remove(target);
        }
    }

    /// `target` once took the session's settings by mirroring (a standby the
    /// session read from) and is behind them, while reads are offloaded.
    pub(super) fn mirror_stale(conns: &ConnMap, target: &str, reads: &ReadRouting<'_>) -> bool {
        reads.offload_on
            && conns
                .get(target)
                .is_some_and(|bc| bc.gucs_synced.is_some_and(|e| e != reads.guc_epoch))
    }

    /// Whether the session's open home connection must be re-homed before the
    /// next request: under an authoritative topology, its node is no longer
    /// the write leader (a switchover left the old primary running); under any
    /// non-sharded topology, its node has been marked unhealthy (so
    /// `choose_target_node` would otherwise switch away silently without
    /// entering `tr_handle_fault`, splitting an open transaction onto another
    /// node). Returns that node so the caller treats it like a home lost while
    /// idle and replays or refuses cleanly.
    pub(super) fn home_moved(
        conns: &ConnMap,
        home: Option<&str>,
        state: &ServerState,
        config: &ProxyConfig,
    ) -> Option<String> {
        if state.sharding.is_some() {
            return None;
        }
        let unhealthy = state.any_node_unhealthy.load(Ordering::Acquire);
        if !state.authoritative_topology && !unhealthy {
            return None;
        }
        let home = home.filter(|h| conns.contains_key(*h))?;
        if unhealthy && state.health.load().get(home).is_some_and(|h| !h.healthy) {
            return Some(home.to_string());
        }
        if !state.authoritative_topology {
            return None;
        }
        if config.is_multi_writer() {
            return (!ProxyServer::is_write_target(state, config, home)).then(|| home.to_string());
        }
        let leader = Self::home_node(state, config)?;
        (leader != home).then(|| home.to_string())
    }

    /// A once-mirrored connection now serves as the session's home: from here
    /// on it runs the session's `SET`s itself.
    pub(super) fn mirror_now_home(conns: &mut ConnMap, target: &str) {
        if let Some(bc) = conns.get_mut(target) {
            bc.gucs_synced = None;
            bc.gucs_role = false;
        }
    }

    /// An offloaded read is about to run on the standby connection `target`:
    /// bring that socket's session settings up to the session's tracked
    /// `SET`s (the primary connection ran them itself) unless it already
    /// matches `reads.guc_epoch` — `RESET ALL` first if it carries an older
    /// set, then each tracked `SET`. Only in session pooling: with
    /// transaction or statement pooling every connection is reset between
    /// transactions anyway. `false` when the socket could not be brought up
    /// to date: it is dropped, a backend that refused a `SET` pins the
    /// session's reads to its home, and the caller routes the read home.
    pub(super) async fn mirror_read_gucs(
        client: &mut ClientStream,
        conns: &mut ConnMap,
        target: &str,
        reads: &ReadRouting<'_>,
        session: &ClientSession,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> bool {
        let Some(bc) = conns.get_mut(target) else {
            return false;
        };
        if bc.gucs_synced == Some(reads.guc_epoch)
            || config.pool_mode.mode != crate::config::PoolingMode::Session
        {
            return true;
        }
        if bc.gucs_synced.is_none() && reads.gucs.is_empty() {
            // A fresh connection already has the session's startup settings.
            bc.gucs_synced = Some(reads.guc_epoch);
            return true;
        }
        let wt = state.limits.backend_write_timeout;
        let rt = state.limits.backend_read_timeout;
        let mf = state.limits.max_backend_frame_bytes;
        let reset = bc.gucs_synced.is_some();
        let role = bc.gucs_role;
        let synced = async {
            Self::finish_pending_backend_frames(client, bc, session, state).await?;
            if reset {
                Self::tr_reset_mirrored(&mut bc.stream, role, wt, rt, mf).await?;
            }
            Self::tr_restore_session_state(&mut bc.stream, reads.gucs, wt, rt, mf).await
        }
        .await;
        match synced {
            Ok(_) => {
                // Sent as simple Queries (a `RESET ALL`, or settings on a
                // fresh connection: never nothing).
                bc.unnamed_destroyed();
                bc.gucs_synced = Some(reads.guc_epoch);
                bc.gucs_role = Self::tr_sets_role(reads.gucs);
                #[cfg(feature = "pool-modes")]
                if !reads.gucs.is_empty() {
                    bc.dirty = true;
                }
                true
            }
            Err(e) => {
                tracing::warn!(
                    target: "helios::routing",
                    node = %target,
                    error = %e,
                    "could not mirror the session's settings onto a standby; reading from the primary"
                );
                state
                    .metrics
                    .read_mirror_failures
                    .fetch_add(1, Ordering::Relaxed);
                let class = Self::classify_proxy_error(&e);
                state
                    .offload_refusals
                    .counters
                    .record(OffloadRefusalReason::from_mirror_failure_class(class));
                if class.is_node_fault() {
                    Self::record_backend_failure_class(state, target, class, &e.to_string());
                } else if class != crate::FailureClass::TimeoutOrWait {
                    session
                        .reads_pinned
                        .store(true, std::sync::atomic::Ordering::Relaxed);
                }
                Self::abandon_conn(conns, target, session, state).await;
                false
            }
        }
    }

    /// Make `bc` the session's connection to `node`: from here on a
    /// CancelRequest of the session's client reaches it.
    pub(super) fn hold_conn(
        conns: &mut ConnMap,
        node: &str,
        mut bc: BackendConn,
        session: &ClientSession,
    ) {
        if let (Some(peer), Some(key)) = (bc.peer, bc.backend_key.as_ref()) {
            bc.cancel_hold = Some(session.cancels.hold(peer, key.clone()));
        }
        conns.insert(node.to_string(), bc);
    }

    /// Ensure the per-session cache holds an authenticated backend connection
    /// to `target`, dialing + silently re-authenticating one (with the
    /// client's pass-through credentials) only if absent. The cached
    /// connection is then reused across read/write route switches.
    pub(super) async fn ensure_conn(
        conns: &mut ConnMap,
        target: &str,
        session: &Arc<ClientSession>,
        config: &ProxyConfig,
        state: &Arc<ServerState>,
    ) -> Result<()> {
        Self::open_conn(conns, target, session, config, state, true).await
    }

    /// [`Self::ensure_conn`], where only `wait` waits for a server at its
    /// `max_connections` to have room (`[pool] acquire_timeout_secs`). A read
    /// that the home can serve does not: it gets `PoolExhausted` at once, and
    /// for the next `[health] check_interval_secs` without asking the server.
    ///
    /// Guarantees that any pending owner-change reset (`reset_on_owner_change`)
    /// is flushed before returning so non-relay callers (`sharding_relay`,
    /// `fastpath`, `batch_insert`, `tr`, pipelined sync cycles) never send
    /// `BEGIN` or other statements on an un-reset connection.
    pub(super) async fn open_conn(
        conns: &mut ConnMap,
        target: &str,
        session: &Arc<ClientSession>,
        config: &ProxyConfig,
        state: &Arc<ServerState>,
        wait: bool,
    ) -> Result<()> {
        #[cfg(feature = "pool-modes")]
        if session.reset_on_owner_change() && state.backend_pool.is_some() {
            for attempt in 0..2 {
                Self::open_conn_deferred_reset(conns, target, session, config, state, wait).await?;
                if conns.get(target).is_some_and(|b| b.pending_owner_reset) {
                    let flushed = Box::pin(Self::flush_pending_owner_reset(
                        conns, target, session, config, state,
                    ))
                    .await?;
                    if flushed {
                        return Ok(());
                    }
                    if attempt == 0 {
                        continue;
                    }
                    return Err(ProxyError::Connection(
                        "stale pooled backend connection evicted during owner-change reset".into(),
                    ));
                }
                return Ok(());
            }
        }
        Self::open_conn_deferred_reset(conns, target, session, config, state, wait).await
    }

    #[cfg(feature = "pool-modes")]
    async fn flush_pending_owner_reset(
        conns: &mut ConnMap,
        target: &str,
        _session: &Arc<ClientSession>,
        config: &ProxyConfig,
        state: &Arc<ServerState>,
    ) -> Result<bool> {
        let Some(bc) = conns.get_mut(target) else {
            return Ok(true);
        };
        if !bc.pending_owner_reset {
            return Ok(true);
        }
        let was_unprobed = bc.unprobed;
        let base = config.pool_mode.reset_query.trim();
        let base = if base.is_empty() { "DISCARD ALL" } else { base };
        let role_reset = bc.owner_role_changed || bc.applied_guc_role;
        let res = Self::reset_backend_for_owner(
            &mut bc.stream,
            base,
            role_reset,
            state.limits.backend_write_timeout,
            state.limits.max_backend_frame_bytes,
        )
        .await;
        match res {
            Ok(_) => {
                bc.pending_owner_reset = false;
                bc.owner_role_changed = false;
                bc.dirty = false;
                bc.non_guc_dirty = false;
                bc.session_locks = false;
                bc.unprobed = false;
                bc.applied_guc_digest = [0; 32];
                bc.applied_guc_role = false;
                bc.prepared.clear();
                bc.prepared_sigs_clear();
                bc.stale.clear();
                bc.unnamed_destroyed();
                #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
                {
                    bc.settings_baseline = Self::reset_restores_settings(base);
                }
                Ok(true)
            }
            Err(e) => {
                conns.remove(target);
                if was_unprobed && matches!(e, ProxyError::Network(_) | ProxyError::Connection(_)) {
                    if let Some(pool) = state.backend_pool.as_ref() {
                        pool.note_stale_evicted();
                    }
                    return Ok(false);
                }
                Err(e)
            }
        }
    }

    /// Variant of [`Self::open_conn`] that preserves `bc.pending_owner_reset`
    /// so `relay_simple_query` and `relay_extended_batch` can pipeline the
    /// owner-change reset with the next statement in one round trip.
    pub(super) async fn open_conn_deferred_reset(
        conns: &mut ConnMap,
        target: &str,
        session: &Arc<ClientSession>,
        config: &ProxyConfig,
        state: &Arc<ServerState>,
        wait: bool,
    ) -> Result<()> {
        #[cfg(feature = "pool-modes")]
        {
            if session.reset_on_owner_change() && state.backend_pool.is_some() {
                let already_held = conns.contains_key(target);
                let owner = Self::pool_owner_key_for(session, false).await;
                let mut owner_state =
                    Self::open_conn_with_owner(conns, target, session, config, state, wait, &owner)
                        .await?;
                if !already_held {
                    if let Some(bc) = conns.get_mut(target) {
                        let same_owner = owner_state.last_owner().is_some()
                            && !owner_state.owner_changed(&owner);
                        // Compute `needs_reset_for` BEFORE taking `prepared_state` so
                        // `has_same_owner_reset_state()` sees `non_guc_dirty || session_locks`.
                        bc.pending_owner_reset = owner_state.needs_reset_for(&owner);
                        let ps = owner_state.take_prepared_state();
                        bc.owner_role_changed =
                            owner_state.last_owner().is_some_and(|o| o.has_role_change);
                        if same_owner && !bc.pending_owner_reset {
                            bc.owner_key_hash = Some(BackendConn::owner_key_digest(&owner));
                            if let Some(ps) = ps {
                                bc.prepared.reserve(ps.statements.len());
                                for name in ps.statements.keys() {
                                    bc.prepared.insert(name.clone());
                                }
                                bc.unnamed_sig = ps.unnamed_sig;
                                bc.unnamed_untracked = ps.unnamed_untracked;
                                bc.dirty = ps.dirty || owner_state.is_dirty();
                                bc.non_guc_dirty = ps.non_guc_dirty;
                                bc.owner_role_changed |= ps.role_changed;
                                bc.session_locks = ps.session_locks;
                                bc.set_prepared_sigs(ps.statements);
                            } else {
                                bc.dirty = owner_state.is_dirty();
                            }
                        } else if let Some(ps) = ps {
                            bc.owner_role_changed |= ps.role_changed;
                            if ps.dirty
                                || ps.non_guc_dirty
                                || !ps.statements.is_empty()
                                || ps.unnamed_sig.is_some()
                                || ps.unnamed_untracked
                                || ps.session_locks
                            {
                                bc.pending_owner_reset = true;
                            }
                        }
                    }
                }
                return Ok(());
            }
            Self::open_conn_inner(conns, target, session, config, state, wait, None)
                .await
                .map(|_| ())
        }
        #[cfg(not(feature = "pool-modes"))]
        {
            Self::open_conn_unpooled(conns, target, session, config, state, wait).await
        }
    }

    /// Row 14: Checkout (or direct-handoff / dial) a backend connection for
    /// `owner`, returning the connection's [`crate::pool::ConnectionOwnerState`]
    /// so the caller (`relay.rs`) can skip redundant resets for same-owner
    /// reuse or batch a reset with the next statement when the owner changed.
    #[cfg(feature = "pool-modes")]
    pub(super) async fn open_conn_with_owner(
        conns: &mut ConnMap,
        target: &str,
        session: &Arc<ClientSession>,
        config: &ProxyConfig,
        state: &Arc<ServerState>,
        wait: bool,
        owner: &crate::pool::PoolOwnerKey,
    ) -> Result<crate::pool::ConnectionOwnerState> {
        Self::open_conn_inner(conns, target, session, config, state, wait, Some(owner)).await
    }

    /// Row 18 (Step 2): Lazily check out a backend connection when a deferred
    /// logical session executes a statement that requires a backend.
    #[cfg(feature = "pool-modes")]
    #[allow(dead_code)]
    pub(super) async fn checkout_deferred_conn(
        conns: &mut ConnMap,
        target: &str,
        session: &Arc<ClientSession>,
        config: &ProxyConfig,
        state: &Arc<ServerState>,
        guard: Option<&crate::pool::DeferredSessionGuard>,
        wait: bool,
    ) -> Result<()> {
        if let Some(g) = guard {
            let _ = g.mark_statement_checkout();
        }
        Self::open_conn(conns, target, session, config, state, wait).await
    }

    /// Row 18 (Step 2): Admit a client session logically without holding an
    /// open backend socket until its first statement requires a backend.
    #[cfg(feature = "pool-modes")]
    pub(super) fn admit_deferred_session(
        node: &str,
        state: &ServerState,
    ) -> Option<crate::pool::DeferredSessionGuard> {
        state
            .backend_pool
            .as_ref()
            .map(|pool| pool.admit_deferred_session(node))
    }

    /// Row 18 (Step 2): Cached backend startup `ParameterStatus` pairs for
    /// `node`, captured automatically on the first backend startup.
    #[cfg(feature = "pool-modes")]
    pub(super) fn cached_node_startup_params(
        state: &ServerState,
        node: &str,
    ) -> Option<Arc<Vec<(String, String)>>> {
        state
            .backend_pool
            .as_ref()
            .and_then(|pool| pool.cached_startup_params(node))
    }

    /// Row 14: Build the session's [`crate::pool::PoolOwnerKey`] covering user,
    /// database, effective role, tenant, canonical startup options digest,
    /// applied GUC digest, role-change flag, and optional logical session ID.
    #[cfg(feature = "pool-modes")]
    pub(crate) async fn pool_owner_key_for(
        session: &ClientSession,
        include_session_id: bool,
    ) -> crate::pool::PoolOwnerKey {
        let vars = session.variables.read().await;
        let user = vars.get("user").map(String::as_str).unwrap_or("");
        let database = vars.get("database").map(String::as_str).unwrap_or(user);
        let tenant = session
            .tenant
            .get()
            .map(|p| p.id().to_string())
            .or_else(|| session.tenant_override.lock().clone());
        let (guc_digest, has_role_change, gucs_valid) = {
            let snap = session.guc_snapshot.lock();
            (snap.guc_digest, snap.has_role, snap.valid)
        };
        let session_id = (include_session_id || !gucs_valid).then_some(session.id);
        crate::pool::PoolOwnerKey::from_startup_vars(
            user, database, None, tenant, &vars, session_id,
        )
        .with_guc_state(guc_digest, has_role_change)
    }

    /// Row 14: Return the configured reset SQL when `owner_state` indicates a
    /// dirty connection whose owner changed to `owner`; returns `None` when
    /// the same owner reuses the connection or no reset is pending.
    #[cfg(feature = "pool-modes")]
    #[allow(dead_code)]
    pub(crate) fn owner_change_reset_sql<'a>(
        config: &'a ProxyConfig,
        owner_state: &crate::pool::ConnectionOwnerState,
        owner: &crate::pool::PoolOwnerKey,
    ) -> Option<&'a str> {
        owner_state
            .needs_reset_for(owner)
            .then_some(config.pool_mode.reset_query.as_str())
    }

    #[cfg(not(feature = "pool-modes"))]
    async fn open_conn_unpooled(
        conns: &mut ConnMap,
        target: &str,
        session: &Arc<ClientSession>,
        config: &ProxyConfig,
        state: &Arc<ServerState>,
        wait: bool,
    ) -> Result<()> {
        if let Some(bc) = conns.get(target) {
            if let Some(hold) = bc.cancel_hold.as_ref() {
                hold.settle().await;
            }
            return Ok(());
        }
        let pause = config.health.check_interval();
        if !wait && state.offload_refusals.recently_full(target, pause) {
            return Err(ProxyError::PoolExhausted(format!(
                "backend {} (seen a moment ago)",
                super::auth::FULL_SERVER_MARKER
            )));
        }
        let mut bc = match config.pool_acquire_deadline() {
            None => Self::dial_backend(target, session, config, state, wait).await?,
            Some(deadline) => {
                match tokio::time::timeout(
                    deadline,
                    Self::dial_backend(target, session, config, state, wait),
                )
                .await
                {
                    Ok(dialed) => dialed?,
                    Err(_) => {
                        return Err(ProxyError::PoolExhausted(format!(
                            "no backend connection to {target} within [pool_mode] \
                             acquire_timeout_secs ({} s): {} reached",
                            deadline.as_secs(),
                            crate::node_slots::REFUSAL_MARKER
                        )));
                    }
                }
            }
        };
        if let Some(set) = session.tenant.get().and_then(|p| p.set_on_acquire()) {
            Self::apply_search_path(&mut bc, &set, state).await?;
        }
        Self::hold_conn(conns, target, bc, session);
        Ok(())
    }

    /// Adopt a leased or directly handed-off [`crate::pool::PooledBackendConn`]
    /// into `conns`: applies parked cache-settings proofs, syncs multiplexed
    /// session GUCs if needed, applies `set_on_acquire` search_path, and
    /// registers cancel-request tracking.
    ///
    /// Returns `Ok(true)` once held in `conns`, or `Ok(false)` when an unprobed
    /// lease failed on its first GUC-sync I/O (evicted as stale so the caller
    /// can take another connection).
    /// Context for [`Self::adopt_leased_conn`].
    #[cfg(feature = "pool-modes")]
    async fn adopt_leased_conn(
        conns: &mut ConnMap,
        target: &str,
        conn: crate::pool::PooledBackendConn,
        adopt: &mut LeaseAdoptCtx<'_>,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
    ) -> Result<bool> {
        let probe = adopt.config.pool.test_on_acquire;
        let gucs = adopt.gucs;
        let owner = adopt.owner;
        let owner_state = &mut *adopt.owner_state;
        let config = adopt.config;
        let pool = state
            .backend_pool
            .as_ref()
            .expect("adopt_leased_conn requires backend_pool");
        tracing::debug!(
            target: "helios::pool",
            node = %target,
            "reused pooled backend connection"
        );
        let plan = session.tenant.get();
        if let Some(tenant_pool) = plan.and_then(|p| p.pool()) {
            tenant_pool.note_checkout();
        }
        let parked_digest = conn.settings.guc_digest;
        let parked_role = conn.settings.guc_role;
        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
        let settings = conn.settings;
        let mut bc = BackendConn::leased(conn, !probe);
        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
        Self::adopt_parked_settings(&mut bc, settings, session).await;

        let owner_needs_reset = owner.is_some_and(|ok| owner_state.needs_reset_for(ok));
        let owner_role_changed = owner_state.last_owner().is_some_and(|o| o.has_role_change)
            || owner_state
                .prepared_state()
                .is_some_and(|ps| ps.role_changed);
        let has_target_gucs = gucs.enabled && gucs.gucs.as_deref().is_some_and(|g| !g.is_empty());
        let has_set_on_acquire = plan.and_then(|p| p.set_on_acquire()).is_some();

        if owner_needs_reset && (has_target_gucs || has_set_on_acquire) {
            // Row 14 + multiplex_session_settings / set_on_acquire: run the full
            // owner-change reset (`DISCARD ALL`, with role resets when needed)
            // BEFORE applying `set_on_acquire` search_path or restoring the new
            // owner's session GUCs so a subsequent pipelined `DISCARD ALL`
            // does not wipe them.
            let (wt, rt, mf) = (
                state.limits.backend_write_timeout,
                state.limits.backend_read_timeout,
                state.limits.max_backend_frame_bytes,
            );
            let base = config.pool_mode.reset_query.trim();
            let base = if base.is_empty() { "DISCARD ALL" } else { base };
            let role_reset = owner_role_changed || parked_role;
            let was_unprobed = bc.unprobed;
            let sync_res = async {
                Self::reset_backend_for_owner(&mut bc.stream, base, role_reset, wt, mf).await?;
                if has_target_gucs && !has_set_on_acquire {
                    let list = gucs.gucs.as_deref().expect("checked non-empty");
                    Self::tr_restore_session_state(&mut bc.stream, list, wt, rt, mf).await?;
                }
                Ok::<(), ProxyError>(())
            }
            .await;
            match sync_res {
                Ok(()) => {
                    bc.unnamed_destroyed();
                    bc.unprobed = false;
                    bc.dirty = false;
                    bc.non_guc_dirty = false;
                    bc.session_locks = false;
                    bc.prepared.clear();
                    bc.prepared_sigs_clear();
                    bc.stale.clear();
                    if has_target_gucs && !has_set_on_acquire {
                        bc.applied_guc_digest = gucs.digest;
                        bc.applied_guc_role = gucs.has_role;
                        bc.owner_role_changed = gucs.has_role;
                        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
                        {
                            bc.settings_baseline = gucs.digest == [0; 32];
                        }
                    } else {
                        bc.applied_guc_digest = [0; 32];
                        bc.applied_guc_role = false;
                        bc.owner_role_changed = false;
                        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
                        {
                            bc.settings_baseline = !has_set_on_acquire;
                        }
                    }
                    owner_state.mark_reset_complete(owner.cloned());
                }
                Err(e)
                    if was_unprobed
                        && matches!(e, ProxyError::Network(_) | ProxyError::Connection(_)) =>
                {
                    pool.note_stale_evicted();
                    return Ok(false);
                }
                Err(e) => return Err(e),
            }
        } else if !owner_needs_reset {
            let exact_guc_match =
                parked_digest == gucs.digest && (gucs.digest == [0; 32] || gucs.enabled);
            if !exact_guc_match {
                let (wt, rt, mf) = (
                    state.limits.backend_write_timeout,
                    state.limits.backend_read_timeout,
                    state.limits.max_backend_frame_bytes,
                );
                let was_unprobed = bc.unprobed;
                let guc_sync = async {
                    if parked_digest != [0; 32] {
                        Self::tr_reset_mirrored(&mut bc.stream, parked_role, wt, rt, mf).await?;
                    }
                    if gucs.enabled {
                        if let Some(list) = gucs.gucs.as_deref().filter(|g| !g.is_empty()) {
                            Self::tr_restore_session_state(&mut bc.stream, list, wt, rt, mf)
                                .await?;
                        }
                    }
                    Ok::<(), ProxyError>(())
                }
                .await;
                match guc_sync {
                    Ok(()) => {
                        bc.unnamed_destroyed();
                        bc.unprobed = false;
                        if gucs.enabled {
                            bc.applied_guc_digest = gucs.digest;
                            bc.applied_guc_role = gucs.has_role;
                            #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
                            {
                                bc.settings_baseline = gucs.digest == [0; 32];
                            }
                        } else {
                            bc.applied_guc_digest = [0; 32];
                            bc.applied_guc_role = false;
                        }
                    }
                    Err(e)
                        if was_unprobed
                            && matches!(e, ProxyError::Network(_) | ProxyError::Connection(_)) =>
                    {
                        pool.note_stale_evicted();
                        return Ok(false);
                    }
                    Err(e) => return Err(e),
                }
            }
        }
        // When `owner_needs_reset && !has_target_gucs`, defer the full reset
        // to `relay.rs`, which pipelines `RESET SESSION AUTHORIZATION; RESET ROLE; DISCARD ALL`
        // ahead of the next batch in 1 RTT instead of paying an extra round trip here.

        if let Some(set) = plan.and_then(|p| p.set_on_acquire()) {
            Self::apply_search_path(&mut bc, &set, state).await?;
            if gucs.enabled {
                if let Some(list) = gucs.gucs.as_deref().filter(|g| !g.is_empty()) {
                    let (wt, rt, mf) = (
                        state.limits.backend_write_timeout,
                        state.limits.backend_read_timeout,
                        state.limits.max_backend_frame_bytes,
                    );
                    Self::tr_restore_session_state(&mut bc.stream, list, wt, rt, mf).await?;
                    bc.unnamed_destroyed();
                    bc.applied_guc_digest = gucs.digest;
                    bc.applied_guc_role = gucs.has_role;
                    bc.owner_role_changed |= gucs.has_role;
                }
            }
        }
        Self::hold_conn(conns, target, bc, session);
        Ok(true)
    }

    #[cfg(feature = "pool-modes")]
    async fn finalize_dialed_conn(
        conns: &mut ConnMap,
        target: &str,
        mut bc: BackendConn,
        gucs: &MultiplexGucTarget,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
    ) -> Result<()> {
        if let Some(set) = session.tenant.get().and_then(|p| p.set_on_acquire()) {
            Self::apply_search_path(&mut bc, &set, state).await?;
        }
        if state.backend_pool.is_some() && gucs.enabled {
            if let Some(list) = gucs.gucs.as_deref().filter(|g| !g.is_empty()) {
                let (wt, rt, mf) = (
                    state.limits.backend_write_timeout,
                    state.limits.backend_read_timeout,
                    state.limits.max_backend_frame_bytes,
                );
                Self::tr_restore_session_state(&mut bc.stream, list, wt, rt, mf).await?;
                bc.unnamed_destroyed();
                bc.applied_guc_digest = gucs.digest;
                bc.applied_guc_role = gucs.has_role;
            }
        }
        Self::hold_conn(conns, target, bc, session);
        Ok(())
    }

    #[cfg(feature = "pool-modes")]
    async fn open_conn_inner(
        conns: &mut ConnMap,
        target: &str,
        session: &Arc<ClientSession>,
        config: &ProxyConfig,
        state: &Arc<ServerState>,
        wait: bool,
        owner: Option<&crate::pool::PoolOwnerKey>,
    ) -> Result<crate::pool::ConnectionOwnerState> {
        if let Some(bc) = conns.get(target) {
            if let Some(hold) = bc.cancel_hold.as_ref() {
                hold.settle().await;
            }
            return Ok(owner
                .cloned()
                .map(crate::pool::ConnectionOwnerState::with_owner)
                .unwrap_or_default());
        }

        let gucs = MultiplexGucTarget::for_session(session, config);
        let fresh = session.fresh_dial.load(Ordering::Relaxed)
            && session.fresh_dial.swap(false, Ordering::Relaxed);

        let mut pooled_key: Option<String> = None;
        let probe = config.pool.test_on_acquire;
        let lease = crate::pool::LeaseOptions {
            probe,
            max_lifetime: config.pool_max_lifetime(),
        };

        if let Some(pool) = state.backend_pool.as_ref() {
            if !fresh {
                let key = Self::pool_key_buf_for(target, session).await;
                let key_str = key.as_str();
                loop {
                    let leased = if let Some(owner_key) = owner {
                        pool.checkout_backend_for_owner(
                            key_str,
                            lease,
                            gucs.enabled.then_some(gucs.digest),
                            owner_key,
                        )
                    } else if gucs.enabled {
                        pool.checkout_backend_matching(key_str, lease, gucs.digest)
                            .map(|conn| crate::pool::OwnedBackendLease {
                                conn,
                                owner_state: crate::pool::ConnectionOwnerState::new(),
                            })
                    } else {
                        pool.checkout_backend_with(key_str, lease).map(|conn| {
                            crate::pool::OwnedBackendLease {
                                conn,
                                owner_state: crate::pool::ConnectionOwnerState::new(),
                            }
                        })
                    };
                    let Some(mut leased) = leased else {
                        break;
                    };
                    let mut adopt = LeaseAdoptCtx {
                        owner_state: &mut leased.owner_state,
                        owner,
                        gucs: &gucs,
                        config,
                    };
                    if Self::adopt_leased_conn(
                        conns,
                        target,
                        leased.conn,
                        &mut adopt,
                        session,
                        state,
                    )
                    .await?
                    {
                        return Ok(leased.owner_state);
                    }
                }
                pooled_key = Some(key_str.to_string());
            }
        }

        let pause = config.health.check_interval();
        if !wait && state.offload_refusals.recently_full(target, pause) {
            return Err(ProxyError::PoolExhausted(format!(
                "backend {} (seen a moment ago)",
                super::auth::FULL_SERVER_MARKER
            )));
        }

        let node_capped = state.node_slots.limit(target).is_some();
        let tenant_pool = session.tenant.get().and_then(|p| p.pool());
        let tenant_capped = tenant_pool.is_some_and(|p| p.is_capped());
        let use_handoff = wait
            && !fresh
            && state.backend_pool.is_some()
            && pooled_key.is_some()
            && (node_capped || tenant_capped);

        let acquire_fut = async {
            if use_handoff {
                let pool = state.backend_pool.as_ref().expect("checked is_some");
                let key = pooled_key.as_deref().expect("checked is_some");
                let ctx = HandoffAcquireCtx {
                    pool,
                    key,
                    target,
                    lease,
                    gucs: &gucs,
                    owner,
                    node_capped,
                    tenant_capped,
                };
                Self::acquire_via_handoff_or_dial(conns, &ctx, session, config, state).await
            } else {
                let bc = Self::dial_backend(target, session, config, state, wait).await?;
                Self::finalize_dialed_conn(conns, target, bc, &gucs, session, state).await?;
                Ok(owner
                    .cloned()
                    .map(crate::pool::ConnectionOwnerState::with_owner)
                    .unwrap_or_default())
            }
        };

        match config.pool_acquire_deadline() {
            None => acquire_fut.await,
            Some(deadline) => match tokio::time::timeout(deadline, acquire_fut).await {
                Ok(result) => result,
                Err(_) => {
                    if let Some(pool) = state.backend_pool.as_ref() {
                        pool.note_acquire_timeout();
                    }
                    tracing::warn!(
                        target: "helios::pool",
                        node = %target,
                        timeout_secs = deadline.as_secs(),
                        "no backend connection within [pool_mode] acquire_timeout_secs; refusing the request with 53300"
                    );
                    Err(ProxyError::PoolExhausted(format!(
                        "no backend connection to {target} within [pool_mode] \
                         acquire_timeout_secs ({} s): {} reached",
                        deadline.as_secs(),
                        crate::node_slots::REFUSAL_MARKER
                    )))
                }
            },
        }
    }

    /// Row 15: Acquire a connection on a capped node/tenant via fast warm-up
    /// slot acquisition, Dekker idle re-check, or fair direct-handoff wait
    /// (with fallback to raw slot acquisition if a holder disconnects or errors).
    #[cfg(feature = "pool-modes")]
    async fn acquire_via_handoff_or_dial(
        conns: &mut ConnMap,
        ctx: &HandoffAcquireCtx<'_>,
        session: &Arc<ClientSession>,
        config: &ProxyConfig,
        state: &Arc<ServerState>,
    ) -> Result<crate::pool::ConnectionOwnerState> {
        let HandoffAcquireCtx {
            pool,
            key,
            target,
            lease,
            gucs,
            owner,
            node_capped,
            tenant_capped,
        } = *ctx;
        let plan = session.tenant.get();
        let tenant_pool = plan.and_then(|p| p.pool());
        let tenant_suffix = plan.and_then(|p| p.pool_suffix());
        let max_idle = Self::session_max_idle(session, pool);

        let try_nonblocking_slots =
            || -> Option<(crate::node_slots::Slot, crate::node_slots::Slot)> {
                let t_slot = if let Some(tp) = tenant_pool.filter(|_| tenant_capped) {
                    match tp.try_acquire() {
                        Ok(s) => s,
                        Err(_) => return None,
                    }
                } else {
                    None
                };
                let n_slot = if node_capped {
                    match state.node_slots.try_acquire(target) {
                        Some(s) => s,
                        None => {
                            drop(t_slot);
                            return None;
                        }
                    }
                } else {
                    None
                };
                Some((n_slot, t_slot))
            };

        loop {
            if !pool.has_handoff_waiters(target) {
                if let Some((n_slot, t_slot)) = try_nonblocking_slots() {
                    let bc = Self::dial_backend_with_slots(
                        target,
                        session,
                        config,
                        state,
                        true,
                        PreAcquiredSlots {
                            node_slot: node_capped.then_some(n_slot),
                            tenant_slot: tenant_capped.then_some(t_slot),
                        },
                    )
                    .await?;
                    Self::finalize_dialed_conn(conns, target, bc, gucs, session, state).await?;
                    return Ok(owner
                        .cloned()
                        .map(crate::pool::ConnectionOwnerState::with_owner)
                        .unwrap_or_default());
                }
            }

            let mut ticket = pool.register_handoff_waiter(
                target,
                key.to_string(),
                tenant_suffix.map(str::to_string),
                gucs.enabled.then_some(gucs.digest),
                owner.cloned(),
            );

            let rechecked = if let Some(owner_key) = owner {
                pool.checkout_backend_for_owner(
                    key,
                    lease,
                    gucs.enabled.then_some(gucs.digest),
                    owner_key,
                )
            } else if gucs.enabled {
                pool.checkout_backend_matching(key, lease, gucs.digest)
                    .map(|conn| crate::pool::OwnedBackendLease {
                        conn,
                        owner_state: crate::pool::ConnectionOwnerState::new(),
                    })
            } else {
                pool.checkout_backend_with(key, lease)
                    .map(|conn| crate::pool::OwnedBackendLease {
                        conn,
                        owner_state: crate::pool::ConnectionOwnerState::new(),
                    })
            };
            if let Some(mut leased) = rechecked {
                ticket.cancel_into_pool(pool, max_idle, tenant_suffix);
                let mut adopt = LeaseAdoptCtx {
                    owner_state: &mut leased.owner_state,
                    owner,
                    gucs,
                    config,
                };
                if Self::adopt_leased_conn(conns, target, leased.conn, &mut adopt, session, state)
                    .await?
                {
                    return Ok(leased.owner_state);
                }
                continue;
            }

            #[cfg(test)]
            handoff_test_hook::pause_before_free_idle(key).await;

            let freed = (tenant_capped
                && plan.is_some_and(|p| Self::free_idle_tenant_excluding(state, p, key)))
                || (node_capped && Self::free_idle_backend_excluding(state, target, key));
            if freed {
                if let Some((n_slot, t_slot)) = try_nonblocking_slots() {
                    ticket.cancel_into_pool(pool, max_idle, tenant_suffix);
                    let bc = Self::dial_backend_with_slots(
                        target,
                        session,
                        config,
                        state,
                        true,
                        PreAcquiredSlots {
                            node_slot: node_capped.then_some(n_slot),
                            tenant_slot: tenant_capped.then_some(t_slot),
                        },
                    )
                    .await?;
                    Self::finalize_dialed_conn(conns, target, bc, gucs, session, state).await?;
                    return Ok(owner
                        .cloned()
                        .map(crate::pool::ConnectionOwnerState::with_owner)
                        .unwrap_or_default());
                }
            }

            enum WaitHit {
                Handoff(Option<crate::pool::HandoffOutcome>),
                Fallback {
                    node_slot: Option<crate::node_slots::Slot>,
                    tenant_slot: Option<crate::node_slots::Slot>,
                    waited: Duration,
                },
            }

            let fallback_fut = async {
                if tenant_capped && node_capped {
                    let tp = tenant_pool.expect("tenant_capped implies tenant_pool");
                    let (t_slot, w1) = tp.wait_for_handoff_fallback().await?;
                    let (n_slot, w2) = state.node_slots.wait_for_handoff_fallback(target).await?;
                    Some(WaitHit::Fallback {
                        node_slot: Some(n_slot),
                        tenant_slot: Some(t_slot),
                        waited: w1 + w2,
                    })
                } else if node_capped {
                    let (n_slot, waited) =
                        state.node_slots.wait_for_handoff_fallback(target).await?;
                    Some(WaitHit::Fallback {
                        node_slot: Some(n_slot),
                        tenant_slot: None,
                        waited,
                    })
                } else {
                    let tp = tenant_pool.expect("tenant_capped implies tenant_pool");
                    let (t_slot, waited) = tp.wait_for_handoff_fallback().await?;
                    Some(WaitHit::Fallback {
                        node_slot: None,
                        tenant_slot: Some(t_slot),
                        waited,
                    })
                }
            };

            let waited_hit = tokio::time::timeout(state.limits.backend_slot_wait, async {
                tokio::select! {
                    biased;
                    outcome = ticket.recv() => Some(WaitHit::Handoff(outcome)),
                    fallback = fallback_fut => fallback,
                }
            })
            .await;

            match waited_hit {
                Ok(Some(WaitHit::Handoff(Some(crate::pool::HandoffOutcome::Conn {
                    conn,
                    owner_state,
                    source_worker,
                })))) => {
                    let mut conn = *conn;
                    let mut owner_state = *owner_state;
                    if conn.expired(lease.max_lifetime) {
                        pool.note_lifetime_expired();
                        drop(conn);
                        continue;
                    }
                    let current_worker = crate::runtime::worker_id();
                    if source_worker != current_worker {
                        match conn.stream.into_current_runtime(lease.probe) {
                            Ok(stream) => conn.stream = stream,
                            Err(_) => {
                                pool.note_stale_evicted();
                                continue;
                            }
                        }
                    } else if lease.probe
                        && !crate::pool::BackendIdlePool::is_stream_alive(&mut conn.stream)
                    {
                        pool.note_stale_evicted();
                        drop(conn);
                        continue;
                    }
                    let mut adopt = LeaseAdoptCtx {
                        owner_state: &mut owner_state,
                        owner,
                        gucs,
                        config,
                    };
                    if Self::adopt_leased_conn(conns, target, conn, &mut adopt, session, state)
                        .await?
                    {
                        return Ok(owner_state);
                    }
                }
                Ok(Some(WaitHit::Handoff(Some(crate::pool::HandoffOutcome::YieldedSlot {
                    mut node_slot,
                    mut tenant_slot,
                })))) => {
                    if tenant_capped && tenant_slot.is_none() {
                        if let Some(tp) = tenant_pool {
                            match tp.try_acquire() {
                                Ok(ts) => tenant_slot = ts,
                                Err(_) => {
                                    node_slot = None;
                                }
                            }
                        }
                    }
                    if node_slot.is_some() {
                        state.node_slots.note_opened(target);
                    }
                    let bc = Self::dial_backend_with_slots(
                        target,
                        session,
                        config,
                        state,
                        true,
                        PreAcquiredSlots {
                            node_slot: node_slot.map(Some),
                            tenant_slot: tenant_slot.map(Some),
                        },
                    )
                    .await?;
                    Self::finalize_dialed_conn(conns, target, bc, gucs, session, state).await?;
                    return Ok(owner
                        .cloned()
                        .map(crate::pool::ConnectionOwnerState::with_owner)
                        .unwrap_or_default());
                }
                Ok(Some(WaitHit::Handoff(None))) => {
                    continue;
                }
                Ok(Some(WaitHit::Fallback {
                    node_slot,
                    tenant_slot,
                    waited,
                })) => {
                    state.latency.backend_slot_wait.record(waited);
                    ticket.cancel_into_pool(pool, max_idle, tenant_suffix);
                    let bc = Self::dial_backend_with_slots(
                        target,
                        session,
                        config,
                        state,
                        true,
                        PreAcquiredSlots {
                            node_slot,
                            tenant_slot,
                        },
                    )
                    .await?;
                    Self::finalize_dialed_conn(conns, target, bc, gucs, session, state).await?;
                    return Ok(owner
                        .cloned()
                        .map(crate::pool::ConnectionOwnerState::with_owner)
                        .unwrap_or_default());
                }
                Ok(None) | Err(_) => {
                    ticket.cancel_into_pool(pool, max_idle, tenant_suffix);
                    let msg = if node_capped {
                        state.node_slots.note_slot_refusal(target).to_string()
                    } else if let Some(tp) = tenant_pool {
                        tp.note_slot_refusal()
                    } else {
                        state.node_slots.note_slot_refusal(target).to_string()
                    };
                    return Err(ProxyError::PoolExhausted(msg));
                }
            }
        }
    }

    /// `[multi_tenancy] schema_apply = "set_on_acquire"`: give a connection
    /// the session tenant's `search_path` (`set`, the `SET` statement) before
    /// it serves the session. The connection is reset before it is parked
    /// again, so no other session inherits it.
    pub(super) async fn apply_search_path(
        bc: &mut BackendConn,
        set: &str,
        state: &ServerState,
    ) -> Result<()> {
        Self::tr_run_discard(
            &mut bc.stream,
            set,
            state.limits.backend_write_timeout,
            state.limits.backend_read_timeout,
            state.limits.max_backend_frame_bytes,
            None,
        )
        .await
        .map_err(|e| match e {
            ProxyError::Protocol(m)
            | ProxyError::Classified {
                class: crate::FailureClass::ReplayStatementRefused,
                message: m,
            } => ProxyError::session_config_refused(format!(
                "the tenant's search_path was refused: {m}"
            )),
            e => e,
        })?;
        bc.unnamed_destroyed();
        #[cfg(feature = "pool-modes")]
        {
            bc.dirty = true;
            bc.non_guc_dirty = true;
        }
        Ok(())
    }

    /// The first write of a request (or of the proxy's own exchange ahead
    /// of it) failed on `target`'s connection with `e`, before anything of
    /// the request was delivered. For a connection leased without its
    /// liveness probe (`[pool] test_on_acquire = false`) and never written
    /// to, that is a pooled socket the backend closed while it was parked:
    /// no node fault is recorded and the session is told to redial once
    /// ([`ClientSession::stale_lease`]). Anything else is a backend fault,
    /// recorded as before.
    pub(super) fn send_failed(
        conns: &ConnMap,
        target: &str,
        e: &ProxyError,
        session: &ClientSession,
        state: &Arc<ServerState>,
    ) {
        #[cfg(feature = "pool-modes")]
        if conns.get(target).is_some_and(|bc| bc.unprobed) {
            if let Some(pool) = state.backend_pool.as_ref() {
                pool.note_stale_lease_redial();
            }
            tracing::debug!(
                target: "helios::pool",
                node = %target,
                error = %e,
                "a pooled connection leased without the liveness probe was closed while parked; redialing"
            );
            session.stale_lease.store(true, Ordering::Relaxed);
            return;
        }
        let _ = (conns, session);
        Self::record_backend_failure_class(
            state,
            target,
            Self::classify_proxy_error(e),
            &e.to_string(),
        );
    }

    /// A request failed before delivery on a stale unprobed lease
    /// ([`Self::send_failed`]): `true` once, with the fault cleared and the
    /// next dial made fresh, for the caller to send it again.
    pub(super) fn retry_stale_lease(
        session: &ClientSession,
        fault: &mut Option<BackendFault>,
    ) -> bool {
        #[cfg(feature = "pool-modes")]
        if session.stale_lease.swap(false, Ordering::Relaxed) {
            *fault = None;
            session.fresh_dial.store(true, Ordering::Relaxed);
            return true;
        }
        let _ = (session, fault);
        false
    }

    /// A request found no backend connection within a proxy-side bound (a
    /// node or tenant slot, the reconnect permit, `[pool_mode]
    /// acquire_timeout_secs`, a backend at `max_connections`): it is
    /// answered with 53300 and the session goes on, and nothing of it ran.
    /// `wait_ready`: the request ends with a Sync (or is a simple Query),
    /// so the answer ends with ReadyForQuery. `None` for any other error.
    pub(super) async fn answer_no_connection(
        e: &ProxyError,
        fault: &mut Option<BackendFault>,
        client: &mut ClientStream,
        session: &ClientSession,
        wait_ready: bool,
    ) -> Option<Result<(Option<String>, u64)>> {
        let ProxyError::PoolExhausted(message) = e else {
            return None;
        };
        *fault = None;
        let mut reply = Self::create_error_response(SQLSTATE_TOO_MANY_CONNECTIONS, message);
        if wait_ready {
            reply.extend_from_slice(&Self::create_ready_for_query(
                session.last_rfq_status.load(Ordering::Relaxed),
            ));
        }
        Some(
            client
                .write_all(&reply)
                .await
                .map(|()| (None, reply.len() as u64))
                .map_err(|e| ProxyError::client_error(format!("Client write error: {}", e))),
        )
    }

    /// Open a new authenticated backend connection to `target` for the
    /// session: its tenant's slot, the node's slot, the reconnect permit,
    /// the connect, the startup packet from the session's parameters and the
    /// authentication (with the session's backend credential), retrying a
    /// backend that refuses at `max_connections` until `[pool]
    /// acquire_timeout_secs`, or not at all without `wait`.
    async fn dial_backend(
        target: &str,
        session: &Arc<ClientSession>,
        config: &ProxyConfig,
        state: &Arc<ServerState>,
        wait: bool,
    ) -> Result<BackendConn> {
        Self::dial_backend_with_slots(
            target,
            session,
            config,
            state,
            wait,
            PreAcquiredSlots::default(),
        )
        .await
    }

    async fn dial_backend_with_slots(
        target: &str,
        session: &Arc<ClientSession>,
        config: &ProxyConfig,
        state: &Arc<ServerState>,
        wait: bool,
        pre_slots: PreAcquiredSlots,
    ) -> Result<BackendConn> {
        let params = session.variables.read().await.clone();
        let startup = Self::build_startup_message(&params);
        let user = params.get("user").map(String::as_str).unwrap_or("");
        let credential = session.backend_credential.read().await.clone();
        // W07: a slot under the session tenant's `pool_max_connections`.
        let tenant_slot = match pre_slots.tenant_slot {
            Some(s) => s,
            None => Self::acquire_tenant_pool_slot(session, state).await?,
        };
        // A 53300 refusal (backend at max_connections) is retried after
        // freeing one idle pooled connection to this node, bounded by the
        // pool acquire timeout — see `connect_and_authenticate`.
        // H-05: hold a slot on the node's cap for the connection's life.
        let slot = match pre_slots.node_slot {
            Some(s) => s,
            None => Self::acquire_node_slot(state, target).await?,
        };
        // H-05: at most `max_concurrent_reconnects_per_node` such dials to one
        // node at a time, from TCP connect through authentication.
        let dialing = Self::acquire_reconnect_slot(state, target).await?;
        let mut capacity_deadline = tokio::time::Instant::now();
        if wait {
            capacity_deadline += config.pool.acquire_timeout();
        }
        let seed = session.id.as_u128() as u64;
        let mut attempt: u32 = 0;
        let (backend, hot_standby, backend_key) = loop {
            let mut backend = Self::connect_backend_stream(target, config, state).await?;
            backend
                .write_all(&startup)
                .await
                .map_err(|e| ProxyError::Network(format!("Backend startup error: {}", e)))?;
            match Self::complete_backend_auth(
                &mut backend,
                state.limits.max_pending_bytes,
                user,
                credential.as_deref(),
            )
            .await
            {
                Ok(frames) => {
                    Self::note_backend_startup(state, target, &frames);
                    Self::note_session_backend_startup(session, &frames);
                    break (
                        backend,
                        Self::reports_hot_standby(&frames),
                        Self::backend_cancel_key_data(&frames),
                    );
                }
                Err(ProxyError::PoolExhausted(msg)) => {
                    state.offload_refusals.note_full(target);
                    if !Self::backend_capacity_backoff(
                        state,
                        target,
                        attempt,
                        seed,
                        capacity_deadline,
                    )
                    .await
                    {
                        if wait {
                            state
                                .metrics
                                .backend_capacity_refusals
                                .fetch_add(1, Ordering::Relaxed);
                        }
                        return Err(ProxyError::PoolExhausted(msg));
                    }
                    attempt += 1;
                }
                Err(e) => return Err(e),
            }
        };
        drop(dialing);
        state.offload_refusals.full.remove(target);
        #[cfg(feature = "pool-modes")]
        if state.backend_pool.is_some() {
            tracing::debug!(target: "helios::pool", node = %target, "dialed fresh backend connection (pool miss)");
        }
        tracing::debug!(node = %target, "opened backend connection");
        if let Some(tenant_pool) = session.tenant.get().and_then(|p| p.pool()) {
            tenant_pool.note_dial();
        }
        let mut bc = BackendConn::with_slot(backend, slot);
        bc._tenant_slot = tenant_slot;
        bc.hot_standby = hot_standby;
        bc.backend_key = backend_key;
        Ok(bc)
    }

    /// A slot under the session tenant's `pool_max_connections` (W07) for a
    /// new backend connection: a full tenant first gives up one of its idle
    /// pooled connections, then waits up to `[limits] backend_slot_wait_ms`,
    /// then fails with `PoolExhausted` (53300). `None` for a session of no
    /// tenant, or one without the cap.
    pub(super) async fn acquire_tenant_pool_slot(
        session: &ClientSession,
        state: &ServerState,
    ) -> Result<crate::node_slots::Slot> {
        let Some(plan) = session.tenant.get() else {
            return Ok(None);
        };
        let Some(pool) = plan.pool() else {
            return Ok(None);
        };
        let (permit, waited) = pool
            .acquire(state.limits.backend_slot_wait, || {
                Self::free_idle_tenant(state, plan)
            })
            .await
            .map_err(ProxyError::PoolExhausted)?;
        if let Some(waited) = waited {
            state.latency.backend_slot_wait.record(waited);
        }
        Ok(permit)
    }

    /// Close one idle pooled connection of `plan`'s tenant, for its slot.
    fn free_idle_tenant(state: &ServerState, plan: &crate::tenant_slots::TenantPlan) -> bool {
        #[cfg(feature = "pool-modes")]
        if let (Some(pool), Some(suffix)) = (state.backend_pool.as_ref(), plan.pool_suffix()) {
            return pool.evict_one_idle_for_tenant(suffix);
        }
        let _ = (state, plan);
        false
    }

    #[cfg(feature = "pool-modes")]
    fn free_idle_tenant_excluding(
        state: &ServerState,
        plan: &crate::tenant_slots::TenantPlan,
        exclude_key: &str,
    ) -> bool {
        if let (Some(pool), Some(suffix)) = (state.backend_pool.as_ref(), plan.pool_suffix()) {
            return pool.evict_one_idle_for_tenant_excluding(suffix, exclude_key);
        }
        false
    }

    /// The full `BackendKeyData` (`pid` + v3.0 4-byte or v3.2 variable-length secret)
    /// in a backend's startup frames.
    pub(super) fn backend_cancel_key_data(frames: &[u8]) -> Option<crate::protocol::CancelKeyData> {
        let mut at = 0;
        while let Some(head) = frames.get(at..at + 5) {
            let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
            let body = frames.get(at + 5..at + 1 + len)?;
            if head[0] == b'K' {
                if let Some(parsed) = crate::protocol::CancelKeyData::parse_backend_key_data(body) {
                    return Some(parsed);
                }
            }
            at += 1 + len;
        }
        None
    }

    /// The legacy 4-byte BackendKeyData (process id, secret key) in a backend's
    /// startup frames (as `complete_backend_auth` returns them), if it sent one.
    #[allow(dead_code)]
    pub(super) fn backend_key_data(frames: &[u8]) -> Option<(u32, u32)> {
        Self::backend_cancel_key_data(frames).and_then(|k| k.as_legacy())
    }

    /// Whether the backend behind `bc` may still be running what the proxy
    /// sent it: its socket is not observed closed. A backend that ended its
    /// session (exited, or was killed) closed or reset the socket; one that
    /// is still executing, waiting on a lock, or unreachable without a reset
    /// looks open. Reads at most one byte, so only on a socket being dropped.
    pub(super) fn backend_may_be_running(bc: &mut BackendConn) -> bool {
        let mut probe = [0u8; 1];
        match bc.stream.try_read(&mut probe) {
            Ok(0) => false,
            Ok(_) => true,
            Err(e) => e.kind() == std::io::ErrorKind::WouldBlock,
        }
    }

    /// Drop the session's connection to `node` after a fault on it (or its
    /// client going away) while a request the proxy delivered on it may
    /// still be running there, cancelling that request first.
    ///
    /// Closing the socket alone does not stop it: PostgreSQL notices a
    /// closed client socket only when it next writes to it (or every
    /// `client_connection_check_interval`, off by default), so a statement
    /// silent past `[limits] backend_read_timeout_secs`, one waiting on a
    /// lock, or a `Flush`-dispatched `Execute` whose client vanished, runs on
    /// with its CPU, I/O and locks for its whole duration, outside the
    /// tenant active-query cap whose permit the session then returns
    /// (ac858d61400b). So the backend gets a CancelRequest with the
    /// connection's BackendKeyData ([`Self::cancel_abandoned`]); only a
    /// backend that implements CancelRequest stops the statement
    /// (HeliosDB-Nano ignores one: there it runs to completion). A backend
    /// that already closed or reset the socket, or a connection without a
    /// key, gets none. Callers record the fault first: a cancel this waits
    /// for never delays the node's demotion.
    pub(super) async fn abandon_conn(
        conns: &mut ConnMap,
        node: &str,
        session: &ClientSession,
        state: &ServerState,
    ) {
        if let Some(bc) = conns.remove(node) {
            Self::cancel_abandoned(bc, node, session, state).await;
        }
    }

    /// Drop `node`'s connection after a fault before anything of the
    /// request reached it (`FaultPhase::NotDelivered`): only a cycle the
    /// backend holds open, which the request continues (`open_cycle`: a
    /// `Flush`-dispatched `Execute`, a COPY), can be running there, and is
    /// cancelled ([`Self::abandon_conn`]); otherwise the backend is idle (or
    /// waits for the rest of a frame) and the socket is just closed.
    pub(super) async fn drop_undelivered(
        conns: &mut ConnMap,
        node: &str,
        open_cycle: bool,
        session: &ClientSession,
        state: &ServerState,
    ) {
        if open_cycle {
            Self::abandon_conn(conns, node, session, state).await;
        } else {
            conns.remove(node);
        }
    }

    /// [`Self::abandon_conn`] for a connection already taken out of the
    /// session's map: the CancelRequest, if its backend may still be running
    /// something, then the socket's close (it stays open until the request
    /// was sent, so its backend keeps the process id the key names).
    ///
    /// Awaited, bounded by `[limits] backend_cancel_timeout_ms`, only when
    /// it guards a tenant active-query permit (the session's tenant has an
    /// active-query cap): the permit then returns only after the cancel was
    /// sent. Every other session sends it from a task of its own, so its
    /// fault path (failover, re-execution) or its next message never waits
    /// for a backend host that does not answer, as before the cancel existed.
    pub(super) async fn cancel_abandoned(
        mut bc: BackendConn,
        node: &str,
        session: &ClientSession,
        state: &ServerState,
    ) {
        let Some(key) = bc.backend_key.clone() else {
            return;
        };
        if !Self::backend_may_be_running(&mut bc) {
            return;
        }
        let timeout = state.limits.backend_cancel_timeout;
        if session.tenant_query_capped() {
            Self::cancel_then_close(bc, node, key, timeout).await;
        } else {
            let node = node.to_string();
            tokio::spawn(async move {
                Self::cancel_then_close(bc, &node, key, timeout).await;
            });
        }
    }

    async fn cancel_then_close(
        bc: BackendConn,
        node: &str,
        key: crate::protocol::CancelKeyData,
        timeout: Duration,
    ) {
        let peer = bc.peer.or_else(|| bc.stream.peer_addr().ok());
        let pid = key.pid;
        let sent = match peer {
            Some(peer) => Self::send_cancel_request_v32(peer, &key, timeout).await,
            None => Self::send_cancel_request_v32(node, &key, timeout).await,
        };
        if sent != super::cancel::CancelSent::Failed {
            tracing::info!(
                node = %node,
                peer = ?peer,
                pid,
                "sent a CancelRequest for the request abandoned on a backend connection before closing it"
            );
        }
        drop(bc);
    }

    fn is_heliosdb_lite_node(state: &ServerState, node: &str) -> bool {
        const MARK: &[u8] = b"HeliosDB-Lite";
        state
            .metrics
            .policy
            .shard_nodes
            .get(node)
            .and_then(|entry| {
                entry.server_version.as_deref().map(|v| {
                    v.as_bytes()
                        .windows(MARK.len())
                        .any(|w| w.eq_ignore_ascii_case(MARK))
                })
            })
            .unwrap_or(false)
    }

    /// Issue an explicit `ROLLBACK` before closing a backend connection that
    /// still holds an open transaction on a `HeliosDB-Lite` node. Unlike
    /// PostgreSQL, HeliosDB-Lite 2.0 keeps engine-wide transaction state that
    /// is not automatically rolled back on TCP socket close.
    pub(super) async fn rollback_abandoned_lite_tx(
        conns: &mut ConnMap,
        tr: &TrSession,
        cycle_node: Option<&str>,
        session: &ClientSession,
        state: &ServerState,
    ) {
        if !session.in_transaction.load(Ordering::Relaxed)
            || session.copy_in_progress.load(Ordering::Relaxed)
            || conns.keys().next().is_none()
        {
            return;
        }
        let cycle_open = tr.ext_dispatched || tr.ext_copy_end.is_some();
        let nodes: Vec<String> = conns.keys().cloned().collect();
        let mut wire: Option<BytesMut> = None;
        for node in nodes {
            let Some(mut bc) = conns.remove(&node) else {
                continue;
            };
            if (cycle_open && cycle_node.is_none_or(|c| c == node.as_str()))
                || !bc.response_buf.is_empty()
                || !Self::is_heliosdb_lite_node(state, &node)
            {
                continue;
            }
            let wire_bytes = wire.get_or_insert_with(|| {
                crate::protocol::QueryMessage {
                    query: "ROLLBACK".to_string(),
                }
                .encode()
                .encode()
            });
            if tokio::time::timeout(Duration::from_secs(2), bc.stream.write_all(wire_bytes))
                .await
                .is_ok_and(|r| r.is_ok())
            {
                let mut buf = BytesMut::with_capacity(256);
                let drain = async {
                    loop {
                        let mut consumed = 0usize;
                        let mut ready = false;
                        while let Some(len) = backend_frame_len(
                            &buf[consumed..],
                            state.limits.max_backend_frame_bytes,
                        )? {
                            let total = len + 1;
                            if buf.len() - consumed < total {
                                break;
                            }
                            let mtype = buf[consumed];
                            consumed += total;
                            if mtype == b'Z' {
                                ready = true;
                                break;
                            }
                        }
                        let _ = buf.split_to(consumed);
                        if ready {
                            return Ok::<(), ProxyError>(());
                        }
                        buf.reserve(256);
                        if bc
                            .stream
                            .read_buf(&mut buf)
                            .await
                            .map_err(|e| ProxyError::Network(e.to_string()))?
                            == 0
                        {
                            return Ok(());
                        }
                    }
                };
                let _ = tokio::time::timeout(Duration::from_secs(2), drain).await;
            }
        }
    }

    /// Whether a backend's startup frames (as `complete_backend_auth`
    /// returns them) carry `ParameterStatus in_hot_standby = on`.
    pub(super) fn reports_hot_standby(frames: &[u8]) -> bool {
        let mut at = 0;
        while let Some(head) = frames.get(at..at + 5) {
            let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
            let Some(body) = frames.get(at + 5..at + 1 + len) else {
                return false;
            };
            if head[0] == b'S' && body == b"in_hot_standby\0on\0" {
                return true;
            }
            at += 1 + len;
        }
        false
    }

    fn for_each_param_frame(frames: &[u8], mut f: impl FnMut(&[u8])) {
        let mut at = 0;
        while let Some(head) = frames.get(at..at + 5) {
            let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
            let Some(frame) = frames.get(at..at + 1 + len) else {
                return;
            };
            if head[0] == b'S' {
                f(frame);
            }
            at += 1 + len;
        }
    }

    /// Note every `ParameterStatus` of a backend connection's startup frames
    /// (as `complete_backend_auth` returns them):
    /// [`Self::note_parameter_status`].
    pub(super) fn note_backend_startup(state: &ServerState, node: &str, frames: &[u8]) {
        #[cfg(feature = "pool-modes")]
        let mut cached_params: Option<Vec<(String, String)>> = state
            .backend_pool
            .as_ref()
            .filter(|pool| !pool.has_cached_startup_params(node))
            .map(|_| Vec::new());

        Self::for_each_param_frame(frames, |frame| {
            Self::note_parameter_status(state, node, frame);
            #[cfg(feature = "pool-modes")]
            if let Some(params) = cached_params.as_mut() {
                if !Self::is_hdb_parameter_status(frame) {
                    let mut parts = frame.get(5..).unwrap_or_default().split(|&b| b == 0);
                    if let (Some(name), Some(value)) = (parts.next(), parts.next()) {
                        if let (Ok(k), Ok(v)) =
                            (std::str::from_utf8(name), std::str::from_utf8(value))
                        {
                            params.push((k.to_string(), v.to_string()));
                        }
                    }
                }
            }
        });

        #[cfg(feature = "pool-modes")]
        if let (Some(pool), Some(params)) = (state.backend_pool.as_ref(), cached_params) {
            if !params.is_empty() {
                pool.record_startup_params(node, params);
            }
        }
    }

    /// Capture session-scoped engine/isolation hints from startup `ParameterStatus`
    /// frames (`crdb_version`, `default_transaction_isolation`).
    pub(super) fn note_session_backend_startup(session: &ClientSession, frames: &[u8]) {
        Self::for_each_param_frame(frames, |frame| {
            Self::note_session_parameter_status(session, frame);
        });
    }

    /// Capture session-scoped engine/isolation properties from a `ParameterStatus`
    /// (`'S'`) frame (`crdb_version`, `default_transaction_isolation`).
    pub(super) fn note_session_parameter_status(session: &ClientSession, frame: &[u8]) {
        let mut parts = frame.get(5..).unwrap_or_default().split(|&b| b == 0);
        let (Some(name), Some(value)) = (parts.next(), parts.next()) else {
            return;
        };
        if name.eq_ignore_ascii_case(b"crdb_version") {
            session.cockroach_backend.store(true, Ordering::Relaxed);
        } else if name.eq_ignore_ascii_case(b"default_transaction_isolation") {
            let is_ser = value.eq_ignore_ascii_case(b"serializable");
            let is_rr = value.eq_ignore_ascii_case(b"repeatable read");
            session
                .startup_serializable
                .store(is_ser, Ordering::Relaxed);
            session
                .startup_snapshot_sensitive
                .store(is_ser || is_rr, Ordering::Relaxed);
        }
    }

    /// Note one backend `ParameterStatus` frame (tag and length included) a
    /// connection's startup sent. A `server_version` naming HeliosDB (Nano
    /// sends `16.0 (HeliosDB Nano x.y.z)`, Lite `17.0 (HeliosDB-Lite 2.0)`;
    /// matched ASCII case-insensitively) sets the process-wide sticky flag
    /// before the connection answers any read, so every cached result from
    /// such a backend is keyed accordingly: the result caches key reads by
    /// their text as written (whitespace and comments included) from then on,
    /// and a semantic tier with `[cache] semantic_match = "canonical"`
    /// (PostgreSQL semantics) neither stores nor serves, with one warning per
    /// process naming the key and the node. Entries stored before are
    /// retired.
    /// Return `true` when `frame` is a `ParameterStatus` (`'S'`) frame whose parameter name
    /// starts with `hdb_` (ASCII case-insensitive).
    #[inline]
    pub(super) fn is_hdb_parameter_status(frame: &[u8]) -> bool {
        frame.first() == Some(&b'S')
            && frame
                .get(5..9)
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"hdb_"))
    }

    /// Filter out `hdb_*` `ParameterStatus` frames from a complete-frame buffer when
    /// `forward_hdb_params` is `false`. Borrows zero-copy in the common case where no
    /// filtered frame is present.
    pub(super) fn filter_hdb_parameter_frames(
        frames: &[u8],
        forward_hdb_params: bool,
    ) -> std::borrow::Cow<'_, [u8]> {
        if forward_hdb_params {
            return std::borrow::Cow::Borrowed(frames);
        }
        let mut at = 0usize;
        let mut has_filtered = false;
        while let Some(head) = frames.get(at..at + 5) {
            let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
            let end = at + 1 + len;
            let Some(frame) = frames.get(at..end) else {
                return std::borrow::Cow::Borrowed(frames);
            };
            if Self::is_hdb_parameter_status(frame) {
                has_filtered = true;
                break;
            }
            at = end;
        }
        if !has_filtered {
            return std::borrow::Cow::Borrowed(frames);
        }
        let mut out = Vec::with_capacity(frames.len());
        let mut pos = 0usize;
        while let Some(head) = frames.get(pos..pos + 5) {
            let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
            let end = pos + 1 + len;
            let Some(frame) = frames.get(pos..end) else {
                out.extend_from_slice(&frames[pos..]);
                break;
            };
            if !Self::is_hdb_parameter_status(frame) {
                out.extend_from_slice(frame);
            }
            pos = end;
        }
        std::borrow::Cow::Owned(out)
    }

    pub(super) fn note_parameter_status(state: &ServerState, node: &str, frame: &[u8]) {
        let mut parts = frame.get(5..).unwrap_or_default().split(|&b| b == 0);
        let (Some(name), Some(value)) = (parts.next(), parts.next()) else {
            return;
        };

        // Capture `hdb_*` shard parameters and `server_version` for `/nodes` and `/topology`.
        let is_hdb = name
            .get(..4)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"hdb_"));
        if is_hdb {
            let key = String::from_utf8_lossy(name).into_owned();
            let val = String::from_utf8_lossy(value).into_owned();
            if let Some(sh) = state.sharding.as_ref() {
                sh.map.observe_parameter_status(node, &key, &val);
            }
            let mut entry = state
                .metrics
                .policy
                .shard_nodes
                .entry(node.to_string())
                .or_default();
            if key.eq_ignore_ascii_case("hdb_shard_id") {
                entry.shard_id = Some(val.clone());
            } else if key.eq_ignore_ascii_case("hdb_shard_epoch") {
                entry.shard_epoch = Some(val.clone());
            } else if key.eq_ignore_ascii_case("hdb_node_id") {
                entry.node_id = Some(val.clone());
            }
            entry.hdb_params.insert(key, val);
            return;
        }
        if name == b"server_version" {
            let version = String::from_utf8_lossy(value).into_owned();
            if let Some(sh) = state.sharding.as_ref() {
                sh.map
                    .observe_parameter_status(node, "server_version", &version);
            }
            let should_update = state
                .metrics
                .policy
                .shard_nodes
                .get(node)
                .is_none_or(|e| e.server_version.as_deref() != Some(version.as_str()));
            if should_update {
                state
                    .metrics
                    .policy
                    .shard_nodes
                    .entry(node.to_string())
                    .or_default()
                    .server_version = Some(version);
            }
        }

        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
        {
            if name != b"server_version"
                || !value
                    .windows(HELIOSDB_VERSION_MARK.len())
                    .any(|w| w.eq_ignore_ascii_case(HELIOSDB_VERSION_MARK))
            {
                return;
            }
            #[cfg(feature = "query-cache")]
            if let Some(qc) = state.query_cache.as_ref() {
                qc.note_heliosdb_backend();
            }
            if state
                .heliosdb_backend
                .swap(true, std::sync::atomic::Ordering::AcqRel)
            {
                return;
            }
            let version = String::from_utf8_lossy(value);
            #[cfg(feature = "query-cache")]
            if let Some(qc) = state.query_cache.as_ref() {
                let l3 = &qc.config().l3;
                if l3.enabled && l3.semantic_match == crate::config::SemanticMatch::Canonical {
                    tracing::warn!(
                        node = %node,
                        server_version = %version,
                        "cache.semantic_match = \"canonical\" assumes PostgreSQL semantics, but \
                         backend {node} reports a HeliosDB server_version ({version}), whose \
                         engines re-read the raw statement text: the semantic tier neither \
                         stores nor serves from now on (hinted reads count in \
                         semantic_ineligible); set cache.semantic_match = \"verbatim\""
                    );
                }
            }
            #[cfg(feature = "edge-proxy")]
            state.edge_cache.flush_all();
            tracing::info!(
                node = %node,
                server_version = %version,
                "backend reports a HeliosDB server_version: the result caches key reads by \
                 their text as written (whitespace and comments included) from now on"
            );
        }
    }

    /// Take a slot on `node`'s `max_connections` cap (H-05) before opening a
    /// connection to it: a full node first gives up one idle pooled
    /// connection, then the request waits up to `[limits]
    /// backend_slot_wait_ms`, then fails with `PoolExhausted` (53300).
    pub(super) async fn acquire_node_slot(
        state: &ServerState,
        node: &str,
    ) -> Result<crate::node_slots::Slot> {
        let (slot, waited) = state
            .node_slots
            .acquire(node, state.limits.backend_slot_wait, || {
                Self::free_idle_backend(state, node)
            })
            .await
            .map_err(|e| ProxyError::PoolExhausted(e.to_string()))?;
        if let Some(waited) = waited {
            state.latency.backend_slot_wait.record(waited);
        }
        Ok(slot)
    }

    /// A permit to open a connection to `node` on a session's behalf under
    /// `[limits] max_concurrent_reconnects_per_node` (H-05): waits up to
    /// `backend_slot_wait_ms`, then fails with `PoolExhausted` (53300).
    pub(super) async fn acquire_reconnect_slot(
        state: &ServerState,
        node: &str,
    ) -> Result<Option<tokio::sync::OwnedSemaphorePermit>> {
        let (permit, waited) = state
            .node_slots
            .acquire_reconnect(node, state.limits.backend_slot_wait)
            .await
            .map_err(|e| ProxyError::PoolExhausted(e.to_string()))?;
        if let Some(waited) = waited {
            state.latency.backend_slot_wait.record(waited);
        }
        Ok(permit)
    }

    fn free_idle_backend(state: &ServerState, node: &str) -> bool {
        #[cfg(feature = "pool-modes")]
        if let Some(pool) = state.backend_pool.as_ref() {
            return pool.evict_one_idle_for_node(node);
        }
        let _ = (state, node);
        false
    }

    #[cfg(feature = "pool-modes")]
    fn free_idle_backend_excluding(state: &ServerState, node: &str, exclude_key: &str) -> bool {
        if let Some(pool) = state.backend_pool.as_ref() {
            return pool.evict_one_idle_for_node_excluding(node, exclude_key);
        }
        false
    }

    /// The settings a client asked for in its startup packet, as one number
    /// that depends neither on their order nor on the case of their names;
    /// `None` when it asked for none.
    ///
    /// `DISCARD ALL` and `RESET ALL` restore the values a connection was
    /// *started* with, so they stay with a pooled connection for its life:
    /// `search_path`, `role`, `default_transaction_read_only`, `options`,
    /// `TimeZone`, an application's own `app.*`. Two clients that differ in
    /// any of them must not share one, or a statement runs with the other
    /// client's settings. Every parameter counts except the user and the
    /// database, which the key names, protocol extensions (`_pq_.`), which
    /// are not settings, the causal position (`helios.min_lsn`,
    /// `helios.resume_token`), which only the proxy reads and which differs
    /// from client to client, and `application_name`, which changes no
    /// result: a reused connection reports the name it was opened with.
    ///
    /// PostgreSQL minor releases from before November 2024 lose a `role`
    /// given at startup at `DISCARD ALL`.
    #[cfg(feature = "pool-modes")]
    pub(super) fn startup_settings(vars: &HashMap<String, String>) -> Option<u64> {
        use std::hash::Hasher;
        let mut all: Option<u64> = None;
        for (name, value) in vars {
            let is = |other: &str| name.eq_ignore_ascii_case(other);
            let position = is("helios.min_lsn") || is("helios.resume_token");
            if is("user")
                || is("database")
                || is("application_name")
                || position
                || name.starts_with("_pq_.")
            {
                continue;
            }
            let mut h = std::collections::hash_map::DefaultHasher::new();
            let mut lower = [0u8; 32];
            for part in name.as_bytes().chunks(lower.len()) {
                let lower = &mut lower[..part.len()];
                lower.copy_from_slice(part);
                lower.make_ascii_lowercase();
                h.write(lower);
            }
            // Neither a name nor a value holds a NUL.
            h.write_u8(0);
            h.write(value.as_bytes());
            all = Some(all.unwrap_or(0).wrapping_add(h.finish()));
        }
        all
    }

    /// Build the pool key for the current session's connection identity.
    /// Base identity is `(node, user, database)` — connections are reused only
    /// within an identity, so a borrower always matches the principal the parked
    /// connection was authenticated as. When the client asked for settings at
    /// its startup, their digest ([`Self::startup_settings`]) is folded in, so
    /// the borrower asked for the same ones as the lender. A client that asked
    /// for none keeps the bare `(node,user,db)` key. A tenant with pool
    /// settings of its own (W07) ends its keys with its `\0t=<tenant>` suffix,
    /// so its connections are pooled and capped apart.
    #[cfg(feature = "pool-modes")]
    pub(super) async fn pool_key_for(target: &str, session: &Arc<ClientSession>) -> String {
        Self::pool_key_buf_for(target, session)
            .await
            .as_str()
            .to_string()
    }

    /// Build the pool key into a stack buffer (`<= 256` bytes), avoiding the
    /// `session.variables` read lock and heap allocation on the steady-state
    /// pooled path when `startup_pool_suffix` is cached and the session has not
    /// moved branches.
    #[cfg(feature = "pool-modes")]
    pub(super) fn try_pool_key_sync(target: &str, session: &ClientSession) -> Option<PoolKeyBuf> {
        let mut key = PoolKeyBuf::new();
        if session.branch_home.get().is_none() {
            if let Some(suffix) = session.startup_pool_suffix.get() {
                key.push_str(target);
                key.push_str(suffix);
                if let Some(tenant_suffix) = session.tenant.get().and_then(|p| p.pool_suffix()) {
                    key.push_str(tenant_suffix);
                }
                Self::append_reset_policy_suffix(&mut key, session);
                return Some(key);
            }
        }
        let vars = session.variables.try_read().ok()?;
        Self::fill_pool_key(&mut key, target, &vars, session);
        Some(key)
    }

    #[cfg(feature = "pool-modes")]
    #[inline]
    fn append_reset_policy_suffix(key: &mut PoolKeyBuf, session: &ClientSession) {
        let rp = session.reset_policy_bits();
        if rp != 0 {
            key.push_str(match rp {
                1 => "\0rp=1",
                2 => "\0rp=2",
                _ => "\0rp=3",
            });
        }
    }

    #[cfg(feature = "pool-modes")]
    pub(super) async fn pool_key_buf_for(target: &str, session: &Arc<ClientSession>) -> PoolKeyBuf {
        if let Some(key) = Self::try_pool_key_sync(target, session) {
            return key;
        }
        let mut key = PoolKeyBuf::new();
        let vars = session.variables.read().await;
        Self::fill_pool_key(&mut key, target, &vars, session);
        key
    }

    #[cfg(feature = "pool-modes")]
    fn fill_pool_key(
        key: &mut PoolKeyBuf,
        target: &str,
        vars: &HashMap<String, String>,
        session: &ClientSession,
    ) {
        let user = vars.get("user").map(|s| s.as_str()).unwrap_or("");
        // PostgreSQL defaults the database to the role name when unset.
        let database = vars.get("database").map(|s| s.as_str()).unwrap_or(user);
        key.push_str(target);
        key.push_str("\0");
        key.push_str(user);
        key.push_str("\0");
        key.push_str(database);
        if let Some(settings) = Self::startup_settings(vars) {
            use std::fmt::Write as _;
            let _ = write!(key, "\0{settings:016x}");
        }
        if let Some(suffix) = session.tenant.get().and_then(|p| p.pool_suffix()) {
            key.push_str(suffix);
        }
        Self::append_reset_policy_suffix(key, session);
    }

    /// Synchronous, zero-`.await` warm pool checkout fast path for the default
    /// transaction/statement pooling configuration (`!reset_on_owner_change`,
    /// `!multiplex_session_settings`, no `set_on_acquire`, no parked cache
    /// proof). Returns `false` on miss or any precondition requiring the full
    /// async `open_conn` path.
    #[cfg(feature = "pool-modes")]
    pub(super) fn try_checkout_warm_sync(
        conns: &mut ConnMap,
        target: &str,
        session: &Arc<ClientSession>,
        config: &ProxyConfig,
        state: &Arc<ServerState>,
    ) -> bool {
        if session.reset_on_owner_change()
            || config.pool_mode.multiplex_session_settings
            || session.fresh_dial.load(Ordering::Relaxed)
        {
            return false;
        }
        let Some(pool) = state.backend_pool.as_ref() else {
            return false;
        };
        let plan = session.tenant.get();
        if plan.and_then(|p| p.set_on_acquire()).is_some() {
            return false;
        }
        let Some(key_buf) = Self::try_pool_key_sync(target, session) else {
            return false;
        };
        let key_str = key_buf.as_str();
        let probe = config.pool.test_on_acquire;
        let lease = crate::pool::LeaseOptions {
            probe,
            max_lifetime: config.pool_max_lifetime(),
        };
        let Some(conn) = pool.checkout_backend_with(key_str, lease) else {
            return false;
        };
        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
        let has_cache_proof =
            conn.settings.proof.is_some() || conn.settings.immutable_proof.is_some();
        #[cfg(not(any(feature = "query-cache", feature = "edge-proxy")))]
        let has_cache_proof = false;
        if conn.settings.guc_digest != [0; 32] || has_cache_proof {
            let _ =
                pool.checkin_backend_capped(key_str, conn, Self::session_max_idle(session, pool));
            return false;
        }
        if let Some(tenant_pool) = plan.and_then(|p| p.pool()) {
            tenant_pool.note_checkout();
        }
        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
        let bc = {
            let baseline = conn.settings.baseline;
            let mut bc = BackendConn::leased(conn, !probe);
            bc.settings_baseline = baseline;
            bc
        };
        #[cfg(not(any(feature = "query-cache", feature = "edge-proxy")))]
        let bc = BackendConn::leased(conn, !probe);
        Self::hold_conn(conns, target, bc, session);
        true
    }

    /// The idle cap of the session's pool keys: its tenant's `pool_max_idle`,
    /// else `[pool_mode] max_pool_size`.
    #[cfg(feature = "pool-modes")]
    fn session_max_idle(session: &ClientSession, pool: &crate::pool::BackendIdlePool) -> usize {
        session
            .tenant
            .get()
            .and_then(|p| p.pool_max_idle())
            .unwrap_or_else(|| pool.max_idle_per_key())
    }

    /// Park or directly hand off `bc` under `ctx.key` (Row 15), recording the
    /// identity's [`crate::pool::DialSpec`] when `min_idle` / `min_connections`
    /// is enabled.
    #[cfg(feature = "pool-modes")]
    fn deliver_or_park_sync(
        ctx: ParkDeliveryCtx<'_>,
        bc: BackendConn,
        session: &ClientSession,
        state: &ServerState,
    ) -> crate::pool::backend_pool::DeliveryOutcome {
        let ParkDeliveryCtx {
            pool,
            key,
            node,
            settings,
            owner_state,
        } = ctx;
        let max_idle = Self::session_max_idle(session, pool);
        let tenant_suffix = session.tenant.get().and_then(|p| p.pool_suffix());
        let has_direct_waiter = state.node_slots.has_direct_waiters(node)
            || session
                .tenant
                .get()
                .and_then(|p| p.pool())
                .is_some_and(|p| p.has_direct_waiters());
        let delivery_ctx = crate::pool::handoff::DeliveryContext {
            node,
            key,
            source_worker: crate::runtime::worker_id(),
            conn_tenant_suffix: tenant_suffix,
            has_direct_waiter,
        };
        let outcome = pool.deliver_or_park(
            &delivery_ctx,
            bc.into_pooled(settings),
            owner_state,
            max_idle,
        );
        if outcome == crate::pool::backend_pool::DeliveryOutcome::Parked {
            Self::hand_over_parked(state, pool, node, session);
        }
        outcome
    }

    #[cfg(feature = "pool-modes")]
    async fn deliver_or_park_conn(
        ctx: ParkDeliveryCtx<'_>,
        bc: BackendConn,
        session: &Arc<ClientSession>,
        config: &ProxyConfig,
        state: &ServerState,
    ) -> crate::pool::backend_pool::DeliveryOutcome {
        let max_idle = Self::session_max_idle(session, ctx.pool);
        if config.pool_mode.min_idle > 0 || config.pool.min_connections > 0 {
            let vars = session.variables.read().await;
            ctx.pool.note_use(ctx.key, std::time::Instant::now(), || {
                crate::pool::DialSpec {
                    node: ctx.node.to_string(),
                    startup: Self::build_startup_message(&vars).into(),
                    user: vars.get("user").cloned().unwrap_or_default(),
                    tenant_pool: session.tenant.get().and_then(|p| p.pool().cloned()),
                    max_idle,
                    last_used: std::time::Instant::now(),
                    no_credential: false,
                }
            });
        }
        Self::deliver_or_park_sync(ctx, bc, session, state)
    }

    /// After parking a released connection: a raw waiter (e.g., startup dial
    /// or cross-node tenant waiter) may have started waiting while it was being
    /// reset. Evict one parked connection for such a direct waiter, never
    /// disturbing connections needed by same-node handoff waiters.
    #[cfg(feature = "pool-modes")]
    fn hand_over_parked(
        state: &ServerState,
        pool: &crate::pool::BackendIdlePool,
        node: &str,
        session: &ClientSession,
    ) {
        if state.node_slots.has_direct_waiters(node) && pool.evict_one_idle_for_node(node) {
            pool.note_handed_over();
            return;
        }
        if let Some(plan) = session.tenant.get() {
            if let (Some(tenant_pool), Some(suffix)) = (plan.pool(), plan.pool_suffix()) {
                let cross_node_tenant_wait = pool.has_tenant_waiter_on_other_node(node, suffix);
                if (tenant_pool.has_direct_waiters() || cross_node_tenant_wait)
                    && pool.evict_one_idle_for_tenant(suffix)
                {
                    pool.note_handed_over();
                }
            }
        }
    }

    /// Take over what was known about a leased connection's settings when it
    /// was parked ([`Self::parked_settings`]). A proof carries over only to a
    /// session with the same startup parameters, which its namespace was
    /// computed with; its age still counts against `[cache] proof_ttl_ms`.
    #[cfg(all(
        feature = "pool-modes",
        any(feature = "query-cache", feature = "edge-proxy")
    ))]
    async fn adopt_parked_settings(
        bc: &mut BackendConn,
        settings: crate::pool::ParkedSettings,
        session: &ClientSession,
    ) {
        bc.settings_baseline = settings.baseline;
        if settings.proof.is_none() && settings.immutable_proof.is_none() {
            return;
        }
        let startup = *Self::cache_startup_namespace(session).await;
        if let Some(proof) = settings.proof.filter(|p| p.startup == startup) {
            bc.cache_scope_memo = Some(super::session::CacheScopeMemo {
                namespace: proof.namespace,
                startup,
                at: proof.proven_at,
                parameter_changes: session.parameter_changes.load(Ordering::Relaxed),
            });
        }
        bc.cache_scope_verified = settings.immutable_proof.filter(|p| p.startup == startup);
    }

    /// What is known about a connection's settings once it is parked.
    /// `reset`: `None` when it is parked without a reset (provably clean),
    /// else whether the reset that ran restores the settings it started
    /// with (`DISCARD ALL`, no ParameterStatus in its reply).
    ///
    /// The settings proof is kept only if it still describes the connection
    /// after that: with no reset, any valid proof; after a restoring reset,
    /// one taken while the connection still had its reset settings
    /// ([`BackendConn::settings_baseline`]). The immutable-context proof
    /// holds for the physical connection and is always kept.
    #[cfg(all(
        feature = "pool-modes",
        any(feature = "query-cache", feature = "edge-proxy")
    ))]
    fn parked_settings(
        bc: &BackendConn,
        reset: Option<bool>,
        session: &ClientSession,
    ) -> crate::pool::ParkedSettings {
        let (baseline, keeps_proof) = match reset {
            None => (bc.settings_baseline, true),
            Some(restores) => (restores, restores && bc.settings_baseline),
        };
        let proof = bc
            .cache_scope_memo
            .filter(|memo| {
                keeps_proof
                    && memo.parameter_changes == session.parameter_changes.load(Ordering::Relaxed)
            })
            .map(|memo| crate::pool::SettingsProof {
                namespace: memo.namespace,
                startup: memo.startup,
                proven_at: memo.at,
            });
        let (guc_digest, guc_role) = if reset.is_none() {
            (bc.applied_guc_digest, bc.applied_guc_role)
        } else {
            ([0; 32], false)
        };
        crate::pool::ParkedSettings {
            baseline,
            proof,
            immutable_proof: bc.cache_scope_verified,
            guc_digest,
            guc_role,
        }
    }

    /// Without a result cache nothing is proven about a connection's settings,
    /// except its multiplexed `guc_digest` (`D2`).
    #[cfg(all(
        feature = "pool-modes",
        not(any(feature = "query-cache", feature = "edge-proxy"))
    ))]
    fn parked_settings(
        bc: &BackendConn,
        reset: Option<bool>,
        _session: &ClientSession,
    ) -> crate::pool::ParkedSettings {
        let (guc_digest, guc_role) = if reset.is_none() {
            (bc.applied_guc_digest, bc.applied_guc_role)
        } else {
            ([0; 32], false)
        };
        crate::pool::ParkedSettings {
            guc_digest,
            guc_role,
            ..crate::pool::ParkedSettings::default()
        }
    }

    /// The reset query restores every setting to the value the connection
    /// started with. Only `DISCARD ALL` is recognised (`RESET ALL` leaves
    /// the role and session authorization as they are); any other reset
    /// query leaves the settings unknown, so the next cached read on the
    /// connection proves them again.
    #[cfg(feature = "pool-modes")]
    pub(super) fn reset_restores_settings(reset_sql: &str) -> bool {
        let mut words = reset_sql
            .trim()
            .trim_end_matches(|c: char| c == ';' || c.is_whitespace())
            .split_whitespace();
        matches!(
            (words.next(), words.next(), words.next()),
            (Some(a), Some(b), None)
                if a.eq_ignore_ascii_case("discard") && b.eq_ignore_ascii_case("all")
        )
    }

    /// Reset a backend connection to a clean session state before parking it
    /// for reuse: runs the configured reset query (default `DISCARD ALL`,
    /// which deallocates prepared statements, drops temp tables, resets GUCs
    /// and advisory locks) and drains its response to `ReadyForQuery`. Returns
    /// `Err` if the connection is unhealthy OR the reset itself did not cleanly
    /// succeed — the caller then drops (closes) it instead of parking a
    /// poisoned connection. `Ok(true)`: the reply reported a parameter
    /// (ParameterStatus), so the settings are not those the connection
    /// started with as far as the proxy knows.
    ///
    /// "Cleanly succeeded" means: no `ErrorResponse` frame in the reply AND the
    /// terminating `ReadyForQuery` reported idle (`'I'`, not in/failed
    /// transaction). The previous version returned `Ok` on the first
    /// `ReadyForQuery` regardless, so a failed `DISCARD ALL` (e.g. a copy-abort,
    /// or a custom `reset_query` that errors) would park a connection with its
    /// GUCs / temp tables / prepared statements intact — exactly what pooling
    /// must never do. Frames are walked by raw tag because the wire decoder is
    /// direction-agnostic (`'E'` decodes to the client-side `Execute`), so a
    /// backend `ErrorResponse` cannot be recognised via `msg_type`.
    #[cfg(feature = "pool-modes")]
    async fn drain_reset_reply<S: AsyncReadExt + Unpin>(
        stream: &mut S,
        max_frame_bytes: usize,
    ) -> Result<(Option<[u8; 5]>, u8, bool)> {
        let mut stack = [0u8; 256];
        let mut used = 0usize;
        let mut heap: Option<BytesMut> = None;
        let mut error_sqlstate: Option<[u8; 5]> = None;
        let mut had_error = false;
        let mut reported = false;
        loop {
            let mut consumed = 0usize;
            let mut ready_status: Option<u8> = None;
            {
                let data = match heap.as_deref() {
                    Some(h) => h,
                    None => &stack[..used],
                };
                loop {
                    let rem = &data[consumed..];
                    let Some(len) = backend_frame_len(rem, max_frame_bytes)? else {
                        break;
                    };
                    if rem.len() < len + 1 {
                        break;
                    }
                    let mtype = rem[0];
                    let frame_total = len + 1;
                    if mtype == b'E' {
                        had_error = true;
                        if error_sqlstate.is_none() {
                            if let Some(code) = rem
                                .get(5..frame_total)
                                .and_then(crate::catalog::error_sqlstate)
                            {
                                if let Ok(arr) = <[u8; 5]>::try_from(code) {
                                    error_sqlstate = Some(arr);
                                }
                            }
                        }
                    }
                    reported |= mtype == b'S';
                    consumed += frame_total;
                    if mtype == b'Z' {
                        ready_status = Some(if frame_total >= 6 { rem[5] } else { b'I' });
                        break;
                    }
                }
            }
            if let Some(h) = heap.as_mut() {
                let _ = h.split_to(consumed);
            } else if consumed > 0 {
                stack.copy_within(consumed..used, 0);
                used -= consumed;
            }

            if let Some(status) = ready_status {
                if had_error && error_sqlstate.is_none() {
                    error_sqlstate = Some(*b"?????");
                }
                return Ok((error_sqlstate, status, reported));
            }

            if heap.is_none() && used == stack.len() {
                let mut b = BytesMut::with_capacity(1024);
                b.extend_from_slice(&stack[..used]);
                used = 0;
                heap = Some(b);
            }

            let n = if let Some(h) = heap.as_mut() {
                h.reserve(1024);
                tokio::time::timeout(Duration::from_secs(5), stream.read_buf(h))
                    .await
                    .map_err(|_| ProxyError::Network("reset drain timeout".to_string()))?
                    .map_err(|e| ProxyError::Network(format!("reset drain read error: {}", e)))?
            } else {
                let n =
                    tokio::time::timeout(Duration::from_secs(5), stream.read(&mut stack[used..]))
                        .await
                        .map_err(|_| ProxyError::Network("reset drain timeout".to_string()))?
                        .map_err(|e| {
                            ProxyError::Network(format!("reset drain read error: {}", e))
                        })?;
                used += n;
                n
            };
            if n == 0 {
                return Err(ProxyError::Connection(
                    "backend closed during reset".to_string(),
                ));
            }
        }
    }

    #[cfg(feature = "pool-modes")]
    async fn write_reset_query<S: AsyncWriteExt + Unpin>(
        stream: &mut S,
        sql: &str,
        backend_write_timeout: Duration,
        timeout_msg: &'static str,
        err_prefix: &'static str,
    ) -> Result<()> {
        let mut stack = [0u8; 128];
        let owned;
        let encoded: &[u8] =
            if let Some(len) = sql.len().checked_add(5).filter(|&l| l < stack.len()) {
                stack[0] = b'Q';
                stack[1..5].copy_from_slice(&(len as u32).to_be_bytes());
                stack[5..5 + sql.len()].copy_from_slice(sql.as_bytes());
                stack[5 + sql.len()] = 0;
                &stack[..6 + sql.len()]
            } else {
                owned = crate::protocol::QueryMessage {
                    query: sql.to_string(),
                }
                .encode()
                .encode();
                &owned
            };
        tokio::time::timeout(backend_write_timeout, stream.write_all(encoded))
            .await
            .map_err(|_| ProxyError::Network(timeout_msg.to_string()))?
            .map_err(|e| ProxyError::Network(format!("{err_prefix}: {e}")))
    }

    #[cfg(feature = "pool-modes")]
    /// Reset a backend connection on owner change: when `role_changed` is
    /// `true`, sends `RESET SESSION AUTHORIZATION; RESET ROLE;` as its own
    /// `Query` frame FIRST so `DISCARD ALL` runs outside an implicit
    /// transaction block (PostgreSQL rejects multi-statement `...; DISCARD ALL`
    /// with SQLSTATE `25001`).
    pub(super) async fn reset_backend_for_owner<S: AsyncReadExt + AsyncWriteExt + Unpin>(
        stream: &mut S,
        reset_sql: &str,
        role_changed: bool,
        backend_write_timeout: Duration,
        max_frame_bytes: usize,
    ) -> Result<bool> {
        let mut reported = false;
        if role_changed {
            reported |= Self::reset_backend(
                stream,
                "RESET SESSION AUTHORIZATION; RESET ROLE;",
                backend_write_timeout,
                max_frame_bytes,
            )
            .await?;
        }
        reported |=
            Self::reset_backend(stream, reset_sql, backend_write_timeout, max_frame_bytes).await?;
        Ok(reported)
    }

    #[cfg(feature = "pool-modes")]
    pub(super) async fn reset_backend<S: AsyncReadExt + AsyncWriteExt + Unpin>(
        stream: &mut S,
        reset_sql: &str,
        backend_write_timeout: Duration,
        max_frame_bytes: usize,
    ) -> Result<bool> {
        Self::write_reset_query(
            stream,
            reset_sql,
            backend_write_timeout,
            "reset write timeout",
            "reset write error",
        )
        .await?;

        let (error_sqlstate, status, reported) =
            Self::drain_reset_reply(stream, max_frame_bytes).await?;
        if error_sqlstate.is_none() && status == b'I' {
            return Ok(reported);
        }
        if status == b'I'
            && Self::reset_restores_settings(reset_sql)
            && matches!(
                error_sqlstate.as_ref(),
                Some(b"0A000") | Some(b"42601") | Some(b"XX000")
            )
        {
            tracing::debug!(
                target: "helios::pool",
                "DISCARD ALL unsupported on backend; falling back to RESET ALL; DEALLOCATE ALL"
            );
            Self::write_reset_query(
                stream,
                "RESET ALL; DEALLOCATE ALL",
                backend_write_timeout,
                "reset fallback write timeout",
                "reset fallback write error",
            )
            .await?;
            let (fb_err, fb_status, _fb_reported) =
                Self::drain_reset_reply(stream, max_frame_bytes).await?;
            if fb_err.is_none() && fb_status == b'I' {
                // Report `true` so `parked_settings` treats `ROLE`/`SESSION AUTHORIZATION`
                // as potentially un-restored rather than claiming a `DISCARD ALL` baseline.
                return Ok(true);
            }
            return Err(ProxyError::Connection(format!(
                "reset fallback did not cleanly succeed (error={}, status={})",
                fb_err.is_some(),
                fb_status as char
            )));
        }
        Err(ProxyError::Connection(format!(
            "reset query did not cleanly succeed (error={}, status={})",
            error_sqlstate.is_some(),
            status as char
        )))
    }

    /// Transaction/Statement pooling release point: when the session is at an
    /// idle boundary (`ReadyForQuery` reported not-in-transaction), reset the
    /// just-used connection and park it for reuse by the next same-identity
    /// client. A no-op in Session mode or when the feature is off. Never
    /// releases mid-transaction.
    #[cfg(feature = "pool-modes")]
    #[inline]
    pub(super) async fn release_to_pool_if_idle(
        conns: &mut ConnMap,
        node: Option<&str>,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) {
        if state.backend_pool.is_none()
            || node.is_none()
            || session
                .in_transaction
                .load(std::sync::atomic::Ordering::Relaxed)
            || session
                .copy_in_progress
                .load(std::sync::atomic::Ordering::Relaxed)
        {
            return;
        }
        if session.reset_on_owner_change() {
            Box::pin(async move {
                let mut owner_state = crate::pool::ConnectionOwnerState::new();
                owner_state.mark_owner(Self::pool_owner_key_for(session, false).await);
                Self::release_lease_deferred_reset(
                    conns,
                    node,
                    session,
                    state,
                    config,
                    owner_state,
                )
                .await;
            })
            .await;
            return;
        }
        Self::release_lease(conns, node, session, state, config, false).await;
    }

    /// Row 18 (Step 1): Immediately release a freshly authenticated startup
    /// backend connection into the shared idle pool (or hand off to a waiter,
    /// or shed at `max_pool_size`) right after login completes in Transaction
    /// or Statement pooling mode, returning a lightweight
    /// [`crate::pool::DeferredSessionGuard`] so idle clients hold zero open
    /// backend sockets.
    #[cfg(feature = "pool-modes")]
    pub(super) async fn release_startup_conn_to_pool(
        conns: &mut ConnMap,
        node: &str,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> Option<crate::pool::DeferredSessionGuard> {
        let pool = state.backend_pool.as_ref()?;
        Self::release_lease(conns, Some(node), session, state, config, true).await;
        pool.note_startup_release();
        Some(pool.admit_deferred_session(node))
    }

    /// Row 14: Release a connection under owner-change deferred reset — skips
    /// eager `DISCARD ALL` at release time, records `owner_state` (marking
    /// dirty if session state may have been touched), and hands off directly
    /// to a waiting session (Row 15) or parks it with `owner_state` intact.
    #[cfg(feature = "pool-modes")]
    pub(super) async fn release_lease_deferred_reset(
        conns: &mut ConnMap,
        node: Option<&str>,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
        mut owner_state: crate::pool::ConnectionOwnerState,
    ) {
        let Some(pool) = state.backend_pool.as_ref() else {
            return;
        };
        let Some(node) = node else {
            return;
        };
        if session
            .in_transaction
            .load(std::sync::atomic::Ordering::Relaxed)
            || session
                .copy_in_progress
                .load(std::sync::atomic::Ordering::Relaxed)
        {
            return;
        }
        let Some(mut bc) = conns.remove(node) else {
            return;
        };
        if !bc.response_buf.is_empty()
            || session
                .database_switched
                .load(std::sync::atomic::Ordering::Relaxed)
        {
            return;
        }
        if let Some(max) = config.pool_max_lifetime() {
            if bc.opened_at.elapsed() >= max {
                pool.note_lifetime_expired();
                return;
            }
        }
        let key_buf = Self::pool_key_buf_for(node, session).await;
        let key = key_buf.as_str();
        let tenant_suffix = session.tenant.get().and_then(|p| p.pool_suffix());
        let has_direct_waiter = state.node_slots.has_direct_waiters(node)
            || session
                .tenant
                .get()
                .and_then(|p| p.pool())
                .is_some_and(|p| p.has_direct_waiters());
        match pool.plan_release(node, key, has_direct_waiter) {
            crate::pool::handoff::ReleasePlan::YieldSlotToWaiter => {
                let (node_slot, tenant_slot) = (bc._slot.take(), bc._tenant_slot.take());
                drop(bc);
                let _ = pool.deliver_yielded_slot(node, tenant_suffix, node_slot, tenant_slot);
                pool.note_handed_over();
                return;
            }
            crate::pool::handoff::ReleasePlan::YieldToDirectWaiter => {
                pool.note_handed_over();
                return;
            }
            crate::pool::handoff::ReleasePlan::DirectHandoff
            | crate::pool::handoff::ReleasePlan::Park => {}
        }
        if let Some(hold) = bc.cancel_hold.take() {
            if !hold.leave().await {
                return;
            }
        }
        // Fail-closed: never relabel a socket whose owner-change reset never ran.
        if bc.pending_owner_reset {
            return;
        }
        let holds_nothing = bc.prepared.is_empty()
            && bc.prepared_sigs_is_empty()
            && bc.stale.is_empty()
            && bc.unnamed_sig.is_none()
            && !bc.unnamed_untracked
            && !bc.unnamed_stale.any();
        let owner_has_state = owner_state.last_owner().is_some_and(|o| {
            o.guc_digest != [0; 32] || o.has_role_change || o.session_id.is_some()
        });
        if !holds_nothing
            || bc.dirty
            || bc.non_guc_dirty
            || bc.session_locks
            || bc.applied_guc_digest != [0; 32]
            || owner_has_state
        {
            owner_state.mark_dirty();
        }
        let role_changed = bc.owner_role_changed
            || bc.applied_guc_role
            || owner_state.last_owner().is_some_and(|o| o.has_role_change);
        if !holds_nothing || bc.dirty || bc.non_guc_dirty || bc.session_locks || role_changed {
            let mut statements = bc.take_prepared_sigs();
            for name in &bc.prepared {
                statements.entry(name.clone()).or_default();
            }
            // Any stale name may still exist on the backend with an unknown
            // definition; store an empty sentinel signature so the next owner
            // match closes it before re-parse or bind.
            for name in &bc.stale {
                statements.insert(name.clone(), bytes::Bytes::new());
            }
            owner_state.set_prepared_state(Some(Box::new(crate::pool::PooledPreparedState {
                statements,
                unnamed_sig: bc.unnamed_sig.take(),
                unnamed_untracked: bc.unnamed_untracked,
                non_guc_dirty: bc.non_guc_dirty,
                dirty: bc.dirty,
                role_changed,
                session_locks: bc.session_locks,
            })));
        }
        let (wanted_digest, wanted_role, gucs_valid) =
            if config.pool_mode.multiplex_session_settings {
                let snap = session.guc_snapshot.lock();
                (snap.guc_digest, snap.has_role, snap.valid)
            } else {
                ([0; 32], false, false)
            };
        let mux_match = config.pool_mode.multiplex_session_settings
            && gucs_valid
            && wanted_digest != [0; 32]
            && !bc.non_guc_dirty
            && !bc.session_locks;
        if mux_match {
            bc.applied_guc_digest = wanted_digest;
            bc.applied_guc_role = wanted_role;
        }
        let mut settings = Self::parked_settings(&bc, None, session);
        if mux_match {
            settings.baseline = false;
            settings.guc_digest = wanted_digest;
            settings.guc_role = wanted_role;
        }
        let outcome = Self::deliver_or_park_conn(
            ParkDeliveryCtx {
                pool,
                key,
                node,
                settings,
                owner_state,
            },
            bc,
            session,
            config,
            state,
        )
        .await;
        if matches!(
            outcome,
            crate::pool::backend_pool::DeliveryOutcome::HandedOff
                | crate::pool::backend_pool::DeliveryOutcome::Parked
        ) {
            pool.note_reset_skipped();
        }
    }

    /// [`Self::release_to_pool_if_idle`]. `untouched`: the request that
    /// leased the connection sent it nothing but the result cache's settings
    /// proof (a cache hit), so it is parked without the reset, as it was
    /// parked before: a leased connection was reset or provably clean when
    /// parked, and a fresh one holds its startup state.
    #[cfg(feature = "pool-modes")]
    pub(super) async fn release_lease(
        conns: &mut ConnMap,
        node: Option<&str>,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
        untouched: bool,
    ) {
        let Some(pool) = state.backend_pool.as_ref() else {
            return;
        };
        let Some(node) = node else {
            return;
        };
        // Only release at a clean transaction boundary — never mid-transaction
        // and never mid-COPY (the backend is awaiting CopyData; resetting +
        // parking the socket now aborts the copy and hangs the client).
        if session
            .in_transaction
            .load(std::sync::atomic::Ordering::Relaxed)
            || session
                .copy_in_progress
                .load(std::sync::atomic::Ordering::Relaxed)
        {
            return;
        }
        let Some(mut bc) = conns.remove(node) else {
            return;
        };

        // A buffered response belongs to this socket's previous user. Never
        // park it after discarding a partial frame and lose wire alignment.
        if !bc.response_buf.is_empty() {
            return;
        }

        // A CockroachDB session that ran `USE <db>` switched databases; do not
        // park it back under the original startup database pool key.
        if session
            .database_switched
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return;
        }

        // Past its max lifetime: closed now instead of being reset and
        // parked (it is idle, so nothing of the session is lost).
        if let Some(max) = config.pool_max_lifetime() {
            if bc.opened_at.elapsed() >= max {
                pool.note_lifetime_expired();
                tracing::debug!(target: "helios::pool", node = %node, "closed a backend connection past its max lifetime instead of parking it");
                return;
            }
        }

        let Some(key_buf) = Self::try_pool_key_sync(node, session) else {
            Box::pin(Self::release_lease_slow(
                bc, None, None, node, session, state, config, untouched,
            ))
            .await;
            return;
        };
        let key = key_buf.as_str();
        let tenant_suffix = session.tenant.get().and_then(|p| p.pool_suffix());
        let tenant_pool = session.tenant.get().and_then(|p| p.pool());
        let has_direct_waiter = state.node_slots.has_direct_waiters(node)
            || tenant_pool.is_some_and(|p| p.has_direct_waiters())
            || tenant_suffix.is_some_and(|s| pool.has_tenant_waiter_on_other_node(node, s));

        // Row 15: Check the fair handoff queue BEFORE resetting. Only close the
        // connection immediately if an incompatible waiter must receive the
        // slot for fairness or a raw (startup/Session) waiter needs the slot;
        // if a compatible session is waiting, keep the socket open, clean/reset
        // it, and hand it directly to the waiter with zero redial!
        match pool.plan_release(node, key, has_direct_waiter) {
            crate::pool::handoff::ReleasePlan::YieldSlotToWaiter => {
                let (node_slot, tenant_slot) = (bc._slot.take(), bc._tenant_slot.take());
                drop(bc);
                let _ = pool.deliver_yielded_slot(node, tenant_suffix, node_slot, tenant_slot);
                pool.note_handed_over();
                tracing::debug!(
                    target: "helios::pool",
                    node = %node,
                    "yielded released backend slot directly to incompatible waiting session"
                );
                return;
            }
            crate::pool::handoff::ReleasePlan::YieldToDirectWaiter => {
                pool.note_handed_over();
                tracing::debug!(target: "helios::pool", node = %node, "closed a released backend connection: a session is waiting for its slot");
                return;
            }
            crate::pool::handoff::ReleasePlan::DirectHandoff
            | crate::pool::handoff::ReleasePlan::Park => {}
        }

        // A CancelRequest of this session's client that is still on its way
        // to the backend must not stop the next session's statement (nor the
        // reset below).
        if let Some(hold) = bc.cancel_hold.take() {
            match hold.try_leave_sync() {
                Ok(true) => {}
                Ok(false) => {
                    tracing::debug!(target: "helios::pool", node = %node, "closed a released backend connection: a CancelRequest sent to its backend was not confirmed in time");
                    return;
                }
                Err(pending_hold) => {
                    let key_owned = key.to_string();
                    drop(key_buf);
                    Box::pin(Self::release_lease_slow(
                        bc,
                        Some(key_owned),
                        Some(pending_hold),
                        node,
                        session,
                        state,
                        config,
                        untouched,
                    ))
                    .await;
                    return;
                }
            }
        }

        // Keep the clean zero-`.await` release path free of `PoolKeyBuf` and
        // reset/park futures inside the caller's async state machine.
        let needs_min_idle_note = config.pool_mode.min_idle > 0 || config.pool.min_connections > 0;
        let holds_nothing = bc.prepared.is_empty()
            && bc.stale.is_empty()
            && bc.unnamed_sig.is_none()
            && !bc.unnamed_untracked
            && !bc.unnamed_stale.any();
        let (wanted_digest, wanted_role, gucs_valid) =
            if !untouched && config.pool_mode.multiplex_session_settings {
                let snap = session.guc_snapshot.lock();
                (snap.guc_digest, snap.has_role, snap.valid)
            } else {
                ([0; 32], false, false)
            };
        if !needs_min_idle_note
            && !untouched
            && config.pool_mode.multiplex_session_settings
            && gucs_valid
            && wanted_digest != [0; 32]
            && holds_nothing
            && !bc.non_guc_dirty
            && !bc.session_locks
        {
            bc.applied_guc_digest = wanted_digest;
            bc.applied_guc_role = wanted_role;
            let mut settings = Self::parked_settings(&bc, None, session);
            settings.baseline = false;
            settings.guc_digest = wanted_digest;
            settings.guc_role = wanted_role;
            let outcome = Self::deliver_or_park_sync(
                ParkDeliveryCtx {
                    pool,
                    key,
                    node,
                    settings,
                    owner_state: crate::pool::ConnectionOwnerState::new(),
                },
                bc,
                session,
                state,
            );
            if matches!(
                outcome,
                crate::pool::backend_pool::DeliveryOutcome::HandedOff
                    | crate::pool::backend_pool::DeliveryOutcome::Parked
            ) {
                pool.note_reset_skipped();
                tracing::debug!(
                    target: "helios::pool",
                    node = %node,
                    "released backend connection with session GUC digest intact (reset skipped)"
                );
            }
            return;
        }
        if !needs_min_idle_note
            && holds_nothing
            && (untouched
                || (session.skip_clean_reset() && !bc.dirty && bc.applied_guc_digest == [0; 32]))
        {
            let settings = Self::parked_settings(&bc, None, session);
            let outcome = Self::deliver_or_park_sync(
                ParkDeliveryCtx {
                    pool,
                    key,
                    node,
                    settings,
                    owner_state: crate::pool::ConnectionOwnerState::new(),
                },
                bc,
                session,
                state,
            );
            if matches!(
                outcome,
                crate::pool::backend_pool::DeliveryOutcome::HandedOff
                    | crate::pool::backend_pool::DeliveryOutcome::Parked
            ) {
                pool.note_reset_skipped();
                tracing::debug!(target: "helios::pool", node = %node, "released clean backend connection (reset skipped)");
            }
            return;
        }

        if !needs_min_idle_note {
            drop(key_buf);
            if let Ok(reported) = Self::reset_backend(
                &mut bc.stream,
                &config.pool_mode.reset_query,
                state.limits.backend_write_timeout,
                state.limits.max_backend_frame_bytes,
            )
            .await
            {
                let key_buf = match Self::try_pool_key_sync(node, session) {
                    Some(k) => k,
                    None => Self::pool_key_buf_for(node, session).await,
                };
                let key = key_buf.as_str();
                let restores =
                    !reported && Self::reset_restores_settings(&config.pool_mode.reset_query);
                let settings = Self::parked_settings(&bc, Some(restores), session);
                let outcome = Self::deliver_or_park_sync(
                    ParkDeliveryCtx {
                        pool,
                        key,
                        node,
                        settings,
                        owner_state: crate::pool::ConnectionOwnerState::new(),
                    },
                    bc,
                    session,
                    state,
                );
                if matches!(
                    outcome,
                    crate::pool::backend_pool::DeliveryOutcome::HandedOff
                        | crate::pool::backend_pool::DeliveryOutcome::Parked
                ) {
                    tracing::debug!(target: "helios::pool", node = %node, "released backend connection for reuse");
                }
                return;
            }
            Box::pin(Self::cancel_abandoned(bc, node, session, state)).await;
            return;
        }

        let key_owned = key.to_string();
        drop(key_buf);
        Box::pin(Self::release_lease_slow(
            bc,
            Some(key_owned),
            None,
            node,
            session,
            state,
            config,
            untouched,
        ))
        .await;
    }

    #[cfg(feature = "pool-modes")]
    #[allow(clippy::too_many_arguments)]
    async fn release_lease_slow(
        mut bc: BackendConn,
        precomputed_key: Option<String>,
        pending_hold: Option<super::cancel::CancelHold>,
        node: &str,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
        untouched: bool,
    ) {
        let Some(pool) = state.backend_pool.as_ref() else {
            return;
        };
        let key_owned = match precomputed_key {
            Some(k) => k,
            None => {
                let k = Self::pool_key_for(node, session).await;
                let tenant_suffix = session.tenant.get().and_then(|p| p.pool_suffix());
                let tenant_pool = session.tenant.get().and_then(|p| p.pool());
                let has_direct_waiter = state.node_slots.has_direct_waiters(node)
                    || tenant_pool.is_some_and(|p| p.has_direct_waiters())
                    || tenant_suffix.is_some_and(|s| pool.has_tenant_waiter_on_other_node(node, s));
                match pool.plan_release(node, &k, has_direct_waiter) {
                    crate::pool::handoff::ReleasePlan::YieldSlotToWaiter => {
                        let (node_slot, tenant_slot) = (bc._slot.take(), bc._tenant_slot.take());
                        drop(bc);
                        let _ =
                            pool.deliver_yielded_slot(node, tenant_suffix, node_slot, tenant_slot);
                        pool.note_handed_over();
                        return;
                    }
                    crate::pool::handoff::ReleasePlan::YieldToDirectWaiter => {
                        pool.note_handed_over();
                        return;
                    }
                    crate::pool::handoff::ReleasePlan::DirectHandoff
                    | crate::pool::handoff::ReleasePlan::Park => {}
                }
                k
            }
        };
        let key = key_owned.as_str();
        if let Some(hold) = pending_hold.or_else(|| bc.cancel_hold.take()) {
            if !hold.leave().await {
                tracing::debug!(target: "helios::pool", node = %node, "closed a released backend connection: a CancelRequest sent to its backend was not confirmed in time");
                return;
            }
        }
        let holds_nothing = bc.prepared.is_empty()
            && bc.stale.is_empty()
            && bc.unnamed_sig.is_none()
            && !bc.unnamed_untracked
            && !bc.unnamed_stale.any();
        let (wanted_digest, wanted_role, gucs_valid) =
            if !untouched && config.pool_mode.multiplex_session_settings {
                let snap = session.guc_snapshot.lock();
                (snap.guc_digest, snap.has_role, snap.valid)
            } else {
                ([0; 32], false, false)
            };
        if !untouched
            && config.pool_mode.multiplex_session_settings
            && gucs_valid
            && wanted_digest != [0; 32]
            && holds_nothing
            && !bc.non_guc_dirty
            && !bc.session_locks
        {
            bc.applied_guc_digest = wanted_digest;
            bc.applied_guc_role = wanted_role;
            let mut settings = Self::parked_settings(&bc, None, session);
            settings.baseline = false;
            settings.guc_digest = wanted_digest;
            settings.guc_role = wanted_role;
            let outcome = Self::deliver_or_park_conn(
                ParkDeliveryCtx {
                    pool,
                    key,
                    node,
                    settings,
                    owner_state: crate::pool::ConnectionOwnerState::new(),
                },
                bc,
                session,
                config,
                state,
            )
            .await;
            if matches!(
                outcome,
                crate::pool::backend_pool::DeliveryOutcome::HandedOff
                    | crate::pool::backend_pool::DeliveryOutcome::Parked
            ) {
                pool.note_reset_skipped();
            }
            return;
        }
        if holds_nothing
            && (untouched
                || (session.skip_clean_reset() && !bc.dirty && bc.applied_guc_digest == [0; 32]))
        {
            let settings = Self::parked_settings(&bc, None, session);
            let outcome = Self::deliver_or_park_conn(
                ParkDeliveryCtx {
                    pool,
                    key,
                    node,
                    settings,
                    owner_state: crate::pool::ConnectionOwnerState::new(),
                },
                bc,
                session,
                config,
                state,
            )
            .await;
            if matches!(
                outcome,
                crate::pool::backend_pool::DeliveryOutcome::HandedOff
                    | crate::pool::backend_pool::DeliveryOutcome::Parked
            ) {
                pool.note_reset_skipped();
            }
            return;
        }

        if let Ok(reported) = Self::reset_backend(
            &mut bc.stream,
            &config.pool_mode.reset_query,
            state.limits.backend_write_timeout,
            state.limits.max_backend_frame_bytes,
        )
        .await
        {
            let restores =
                !reported && Self::reset_restores_settings(&config.pool_mode.reset_query);
            let settings = Self::parked_settings(&bc, Some(restores), session);
            let outcome = Self::deliver_or_park_conn(
                ParkDeliveryCtx {
                    pool,
                    key,
                    node,
                    settings,
                    owner_state: crate::pool::ConnectionOwnerState::new(),
                },
                bc,
                session,
                config,
                state,
            )
            .await;
            if matches!(
                outcome,
                crate::pool::backend_pool::DeliveryOutcome::HandedOff
                    | crate::pool::backend_pool::DeliveryOutcome::Parked
            ) {
                tracing::debug!(target: "helios::pool", node = %node, "released backend connection for reuse");
            }
            return;
        }
        // On reset failure the connection is dropped here (closed), the
        // reset cancelled first if it may still be running.
        Self::cancel_abandoned(bc, node, session, state).await;
    }
}

#[cfg(all(test, feature = "pool-modes"))]
mod handoff_test_hook {
    use std::sync::atomic::{AtomicBool, Ordering};

    use parking_lot::Mutex;
    use tokio::sync::oneshot;

    struct Gate {
        key_contains: String,
        reached: oneshot::Sender<()>,
        release: oneshot::Receiver<()>,
    }

    static ARMED: AtomicBool = AtomicBool::new(false);
    static BEFORE_FREE_IDLE: Mutex<Option<Gate>> = Mutex::new(None);

    pub(super) fn arm_before_free_idle(
        key_contains: impl Into<String>,
    ) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (r_tx, r_rx) = oneshot::channel();
        let (g_tx, g_rx) = oneshot::channel();
        *BEFORE_FREE_IDLE.lock() = Some(Gate {
            key_contains: key_contains.into(),
            reached: r_tx,
            release: g_rx,
        });
        ARMED.store(true, Ordering::Release);
        (r_rx, g_tx)
    }

    pub(super) fn clear() {
        *BEFORE_FREE_IDLE.lock() = None;
        ARMED.store(false, Ordering::Release);
    }

    pub(super) async fn pause_before_free_idle(key: &str) {
        if !ARMED.load(Ordering::Acquire) {
            return;
        }
        let gate = {
            let mut guard = BEFORE_FREE_IDLE.lock();
            if guard
                .as_ref()
                .is_some_and(|g| key.contains(g.key_contains.as_str()))
            {
                guard.take()
            } else {
                None
            }
        };
        if let Some(g) = gate {
            let _ = g.reached.send(());
            let _ = g.release.await;
        }
    }
}

#[cfg(all(test, feature = "pool-modes"))]
mod handoff_dekker_race_tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::{BufMut, BytesMut};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::oneshot;

    use super::handoff_test_hook;
    use crate::config::{PoolingMode, ProxyConfig, RuntimeMode, TenantSpec};
    use crate::pool::backend_pool::deliver_test_hook;
    use crate::protocol::{
        CommandComplete, Message, MessageType, ProtocolCodec, QueryMessage, StartupMessage,
        TransactionStatus,
    };
    use crate::server::ProxyServer;

    static HOOK_SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    fn encode_auth_ok_rfq(pid: u32) -> Vec<u8> {
        let mut out = BytesMut::new();
        let mut auth = BytesMut::new();
        auth.put_u32(0);
        out.extend_from_slice(&Message::new(MessageType::AuthRequest, auth).encode());
        let mut key = BytesMut::new();
        key.put_u32(pid);
        key.put_u32(pid.wrapping_mul(17));
        out.extend_from_slice(&Message::new(MessageType::BackendKeyData, key).encode());
        let mut rfq = BytesMut::new();
        rfq.put_u8(TransactionStatus::Idle.to_byte());
        out.extend_from_slice(&Message::new(MessageType::ReadyForQuery, rfq).encode());
        out.to_vec()
    }

    fn encode_simple_reply(tag: &str, status: TransactionStatus) -> Vec<u8> {
        let mut out = BytesMut::new();
        out.extend_from_slice(
            &CommandComplete {
                tag: tag.to_string(),
            }
            .encode()
            .encode(),
        );
        let mut rfq = BytesMut::new();
        rfq.put_u8(status.to_byte());
        out.extend_from_slice(&Message::new(MessageType::ReadyForQuery, rfq).encode());
        out.to_vec()
    }

    struct PeerEntry {
        probe: std::net::TcpStream,
        alive: Arc<std::sync::atomic::AtomicBool>,
    }

    struct ClientActiveGuard {
        active: Arc<AtomicUsize>,
        alive: Arc<std::sync::atomic::AtomicBool>,
    }

    impl Drop for ClientActiveGuard {
        fn drop(&mut self) {
            if self.alive.swap(false, Ordering::AcqRel) {
                self.active.fetch_sub(1, Ordering::AcqRel);
            }
        }
    }

    fn peer_already_closed(probe: &std::net::TcpStream) -> bool {
        let mut b = [0u8; 5];
        match probe.peek(&mut b) {
            Ok(0) => true,
            Ok(n) if n >= 5 && b == [b'X', 0, 0, 0, 4] => true,
            Ok(_) => false,
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => false,
            Err(_) => true,
        }
    }

    async fn spawn_counting_mock_pg(
    ) -> (u16, Arc<AtomicUsize>, Arc<AtomicUsize>, oneshot::Sender<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let dials = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let active = Arc::new(AtomicUsize::new(0));
        let peers: Arc<std::sync::Mutex<Vec<PeerEntry>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let d_bg = Arc::clone(&dials);
        let p_bg = Arc::clone(&peak);
        let a_bg = Arc::clone(&active);
        let peers_bg = Arc::clone(&peers);
        let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
        tokio::spawn(async move {
            let mut pid = 100u32;
            loop {
                tokio::select! {
                    _ = &mut stop_rx => break,
                    acc = listener.accept() => {
                        let Ok((tokio_stream, _)) = acc else { break; };
                        let Ok(std_stream) = tokio_stream.into_std() else { continue; };
                        if std_stream.set_nonblocking(true).is_err() { continue; }
                        let Ok(probe) = std_stream.try_clone() else { continue; };
                        let Ok(mut s) = TcpStream::from_std(std_stream) else { continue; };
                        pid += 1;
                        let my_pid = pid;
                        let dials = Arc::clone(&d_bg);
                        let peak = Arc::clone(&p_bg);
                        let active = Arc::clone(&a_bg);
                        let peers = Arc::clone(&peers_bg);
                        tokio::spawn(async move {
                            let codec = ProtocolCodec::new();
                            let mut buf = BytesMut::with_capacity(1024);
                            let mut tmp = [0u8; 1024];
                            let is_client = loop {
                                match codec.decode_startup(&mut buf) {
                                    Ok(Some(StartupMessage::SSLRequest)) => {
                                        if s.write_all(b"N").await.is_err() { return; }
                                    }
                                    Ok(Some(StartupMessage::Startup { params, .. })) => {
                                        let is_c = params.get("user").map(String::as_str) != Some("healthprobe");
                                        if is_c {
                                            dials.fetch_add(1, Ordering::AcqRel);
                                        }
                                        if s.write_all(&encode_auth_ok_rfq(my_pid)).await.is_err() { return; }
                                        break is_c;
                                    }
                                    Ok(Some(StartupMessage::CancelRequest { .. })) => return,
                                    Ok(None) => {
                                        let Ok(n) = s.read(&mut tmp).await else { return; };
                                        if n == 0 { return; }
                                        buf.extend_from_slice(&tmp[..n]);
                                    }
                                    Err(_) => return,
                                }
                            };
                            let _active_guard = if is_client {
                                let mut list = peers.lock().unwrap();
                                list.retain(|p| {
                                    if !p.alive.load(Ordering::Acquire) {
                                        return false;
                                    }
                                    if peer_already_closed(&p.probe) {
                                        if p.alive.swap(false, Ordering::AcqRel) {
                                            active.fetch_sub(1, Ordering::AcqRel);
                                        }
                                        return false;
                                    }
                                    true
                                });
                                let alive = Arc::new(std::sync::atomic::AtomicBool::new(true));
                                let cur = active.fetch_add(1, Ordering::AcqRel) + 1;
                                peak.fetch_max(cur, Ordering::Relaxed);
                                list.push(PeerEntry {
                                    probe,
                                    alive: Arc::clone(&alive),
                                });
                                Some(ClientActiveGuard {
                                    active: Arc::clone(&active),
                                    alive,
                                })
                            } else {
                                drop(probe);
                                None
                            };
                            let mut status = TransactionStatus::Idle;
                            loop {
                                let msg = loop {
                                    match codec.decode_message(&mut buf) {
                                        Ok(Some(m)) => break m,
                                        Ok(None) => {
                                            let Ok(n) = s.read(&mut tmp).await else { return; };
                                            if n == 0 { return; }
                                            buf.extend_from_slice(&tmp[..n]);
                                        }
                                        Err(_) => return,
                                    }
                                };
                                match msg.msg_type {
                                    MessageType::Terminate => return,
                                    MessageType::Query => {
                                        let sql = QueryMessage::parse(msg.payload)
                                            .map(|q| q.query)
                                            .unwrap_or_default();
                                        let up = sql.trim().to_ascii_uppercase();
                                        let reply = if up == "BEGIN" {
                                            status = TransactionStatus::InTransaction;
                                            encode_simple_reply("BEGIN", status)
                                        } else if up == "COMMIT" {
                                            status = TransactionStatus::Idle;
                                            encode_simple_reply("COMMIT", status)
                                        } else if up.starts_with("DISCARD") {
                                            encode_simple_reply("DISCARD ALL", status)
                                        } else {
                                            encode_simple_reply("SELECT 1", status)
                                        };
                                        if s.write_all(&reply).await.is_err() { return; }
                                    }
                                    _ => {}
                                }
                            }
                        });
                    }
                }
            }
        });
        (port, dials, peak, stop_tx)
    }

    async fn pg_connect(addr: &str, user: &str, db: &str) -> TcpStream {
        let mut s = TcpStream::connect(addr).await.unwrap();
        let mut payload = BytesMut::new();
        payload.put_u32(196_608);
        for (k, v) in [("user", user), ("database", db)] {
            payload.extend_from_slice(k.as_bytes());
            payload.put_u8(0);
            payload.extend_from_slice(v.as_bytes());
            payload.put_u8(0);
        }
        payload.put_u8(0);
        let mut pkt = BytesMut::new();
        pkt.put_u32((payload.len() + 4) as u32);
        pkt.extend_from_slice(&payload);
        s.write_all(&pkt).await.unwrap();
        read_until_rfq(&mut s).await;
        s
    }

    async fn pg_query(s: &mut TcpStream, sql: &str) {
        let mut payload = BytesMut::new();
        payload.extend_from_slice(sql.as_bytes());
        payload.put_u8(0);
        let frame = Message::new(MessageType::Query, payload).encode();
        s.write_all(&frame).await.unwrap();
        read_until_rfq(s).await;
    }

    async fn read_until_rfq(s: &mut TcpStream) {
        let codec = ProtocolCodec::new();
        let mut buf = BytesMut::with_capacity(512);
        let mut tmp = [0u8; 512];
        loop {
            while let Some(m) = codec.decode_message(&mut buf).unwrap() {
                assert_ne!(
                    m.msg_type,
                    MessageType::ErrorResponse,
                    "unexpected backend/proxy error during handoff test: {:?}",
                    String::from_utf8_lossy(&m.payload)
                );
                if m.msg_type == MessageType::ReadyForQuery {
                    return;
                }
            }
            let n = tokio::time::timeout(Duration::from_secs(5), s.read(&mut tmp))
                .await
                .expect("timed out waiting for ReadyForQuery (possible lost waiter / hang)")
                .unwrap();
            assert!(n > 0, "unexpected EOF waiting for ReadyForQuery");
            buf.extend_from_slice(&tmp[..n]);
        }
    }

    async fn wait_listen_addr(admin_addr: &str) -> String {
        let url = format!("http://{admin_addr}/api/runtime");
        let client = reqwest::Client::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while tokio::time::Instant::now() < deadline {
            if let Ok(resp) = client.get(&url).send().await {
                if resp.status().is_success() {
                    if let Ok(v) = resp.json::<serde_json::Value>().await {
                        if let Some(addr) = v["listen_address"].as_str().filter(|s| !s.is_empty()) {
                            return addr.to_string();
                        }
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        panic!("proxy admin {admin_addr} never reported listen_address");
    }

    async fn run_forced_dekker_window(tenant_capped: bool, mode: RuntimeMode) {
        let _serial = HOOK_SERIAL.lock().await;
        deliver_test_hook::clear();
        handoff_test_hook::clear();

        let (pg_port, dials, peak, stop_pg) = spawn_counting_mock_pg().await;
        let admin_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let admin_port = admin_listener.local_addr().unwrap().port();
        drop(admin_listener);
        let admin_addr = format!("127.0.0.1:{admin_port}");
        let mut cfg = ProxyConfig {
            listen_address: "127.0.0.1:0".into(),
            admin_address: admin_addr.clone(),
            tr_enabled: false,
            ..Default::default()
        };
        cfg.runtime.mode = mode;
        if mode == RuntimeMode::ThreadPerCore {
            cfg.runtime.workers = 2;
            cfg.runtime.pin_cores = false;
        }
        cfg.pool_mode.mode = PoolingMode::Transaction;
        cfg.pool_mode.max_pool_size = 1;
        cfg.pool_mode.skip_clean_reset = false;
        cfg.pool_mode.acquire_timeout_secs = 5;
        cfg.limits.backend_slot_wait_ms = 5_000;
        cfg.limits.max_concurrent_reconnects_per_node = 0;
        cfg.health.check_interval_secs = 60;
        if tenant_capped {
            cfg.pool.max_connections = 0;
            cfg.multi_tenancy.enabled = true;
            cfg.multi_tenancy.identify_by = "user".into();
            cfg.multi_tenancy.tenant_settings = vec![TenantSpec {
                id: "acme".into(),
                pool_max_connections: Some(1),
                pool_max_idle: Some(1),
                ..Default::default()
            }];
        } else {
            cfg.pool.max_connections = 1;
        }
        cfg.add_node(&format!("127.0.0.1:{pg_port}"), "primary")
            .unwrap();
        cfg.validate().unwrap();

        let server = Arc::new(ProxyServer::new(cfg).unwrap());
        let srv_bg = Arc::clone(&server);
        let srv_task = tokio::spawn(async move { srv_bg.run().await });
        let listen_addr = wait_listen_addr(&admin_addr).await;

        let user = if tenant_capped { "acme" } else { "alice" };
        let mut c1 = pg_connect(&listen_addr, user, "appdb").await;
        pg_query(&mut c1, "SELECT 1").await;
        let mut c2 = pg_connect(&listen_addr, user, "appdb").await;
        pg_query(&mut c2, "SELECT 1").await;

        // Wait until the single pooled connection is parked idle.
        let pool = server.state.backend_pool.as_ref().unwrap();
        let wdead = tokio::time::Instant::now() + Duration::from_secs(3);
        while pool.idle_count() != 1 {
            assert!(
                tokio::time::Instant::now() < wdead,
                "idle conn never parked"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        // C1 checks out the sole connection and holds it open in a transaction.
        pg_query(&mut c1, "BEGIN").await;
        let dials_before = dials.load(Ordering::Acquire);
        let evictions_before = pool.capacity_evictions();

        // Arm the exact 4-step Dekker interleaving:
        // 1. C1 enters deliver_or_park (!has_waiters) -> pauses BEFORE checkin.
        // 2. C2 enters acquire_via_handoff_or_dial -> registers ticket + rechecked==None -> pauses BEFORE free_idle_*.
        // 3. Release C1 -> parks same-key conn -> pauses AFTER checkin, BEFORE Dekker recheck.
        // 4. Release C2 -> executes free_idle_*_excluding (MUST NOT evict same-key conn!).
        // 5. Verify conn is still parked & capacity_evictions unchanged, then release C1 into Dekker recheck -> direct handoff!
        let hook_key_prefix = format!("127.0.0.1:{pg_port}\0{user}\0");
        let (c1_pre_reached, c1_pre_go) = deliver_test_hook::arm_before_checkin(&hook_key_prefix);
        let (c1_post_reached, c1_post_go) = deliver_test_hook::arm_after_checkin(&hook_key_prefix);
        let (c2_pre_reached, c2_pre_go) = handoff_test_hook::arm_before_free_idle(&hook_key_prefix);

        let c1_task = tokio::spawn(async move {
            pg_query(&mut c1, "COMMIT").await;
            c1
        });
        tokio::task::spawn_blocking(move || {
            c1_pre_reached
                .recv_timeout(Duration::from_secs(3))
                .expect("C1 did not reach before_checkin")
        })
        .await
        .unwrap();

        let c2_task = tokio::spawn(async move {
            pg_query(&mut c2, "SELECT 1").await;
            c2
        });
        tokio::time::timeout(Duration::from_secs(3), c2_pre_reached)
            .await
            .expect("C2 did not reach before_free_idle")
            .unwrap();

        // Step 3: Let C1 park its same-key connection, pausing before Dekker recheck.
        c1_pre_go.send(()).unwrap();
        tokio::task::spawn_blocking(move || {
            c1_post_reached
                .recv_timeout(Duration::from_secs(3))
                .expect("C1 did not reach after_checkin")
        })
        .await
        .unwrap();
        assert_eq!(
            pool.idle_count(),
            1,
            "C1 should have parked the same-key conn"
        );

        // Step 4: Release C2 into free_idle_*_excluding while C1 is still paused before Dekker.
        c2_pre_go.send(()).unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Without the fix, C2's free_idle_* immediately evicts C1's same-key conn and redials!
        let evictions_mid = pool.capacity_evictions();
        let dials_mid = dials.load(Ordering::Acquire);
        let idle_mid = pool.idle_count();

        // Step 5: Always release C1 so tasks shut down cleanly even before asserting.
        c1_post_go.send(()).unwrap();

        let c1 = tokio::time::timeout(Duration::from_secs(5), c1_task)
            .await
            .expect("C1 hung after release")
            .unwrap();
        let c2 = tokio::time::timeout(Duration::from_secs(5), c2_task)
            .await
            .expect("C2 lost waiter / timed out")
            .unwrap();

        let dials_after = dials.load(Ordering::Acquire);
        let evictions_after = pool.capacity_evictions();
        let hdead = tokio::time::Instant::now() + Duration::from_secs(1);
        while pool.handed_over() == 0 && tokio::time::Instant::now() < hdead {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let handed_over = pool.handed_over();

        deliver_test_hook::clear();
        handoff_test_hook::clear();
        drop((c1, c2));
        server.shutdown();
        tokio::time::timeout(Duration::from_secs(5), srv_task)
            .await
            .expect("server shutdown timeout")
            .unwrap()
            .unwrap();
        let _ = stop_pg.send(());

        assert_eq!(
            evictions_mid, evictions_before,
            "same-key idle connection was evicted during Dekker window (tenant_capped={tenant_capped}, mode={mode:?}, idle_mid={idle_mid}, dials_mid={dials_mid}, dials_before={dials_before})"
        );
        assert_eq!(
            dials_after, dials_before,
            "expected 0 new dials across forced Dekker window (tenant_capped={tenant_capped}, mode={mode:?}, before={dials_before}, after={dials_after}, evictions={evictions_after})"
        );
        assert!(
            peak.load(Ordering::Acquire) <= 1,
            "peak backend connections exceeded cap 1: {}",
            peak.load(Ordering::Acquire)
        );
        assert!(
            handed_over > 0,
            "expected direct Dekker handoff delivery (tenant_capped={tenant_capped}, mode={mode:?})"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn forced_dekker_window_node_capped_never_evicts_same_key() {
        run_forced_dekker_window(false, RuntimeMode::WorkStealing).await;
        run_forced_dekker_window(false, RuntimeMode::ThreadPerCore).await;
    }

    #[cfg(feature = "multi-tenancy")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn forced_dekker_window_tenant_capped_never_evicts_same_key() {
        run_forced_dekker_window(true, RuntimeMode::WorkStealing).await;
        run_forced_dekker_window(true, RuntimeMode::ThreadPerCore).await;
    }

    #[tokio::test]
    #[cfg(feature = "pool-modes")]
    async fn pool_key_isolates_distinct_reset_policies() {
        let s_strict = super::ClientSession::new_for_test();
        let s_rooc = super::ClientSession::new_for_test();
        let s_skip = super::ClientSession::new_for_test();
        let s_both = super::ClientSession::new_for_test();

        for s in [&s_strict, &s_rooc, &s_skip, &s_both] {
            let mut vars = s.variables.write().await;
            vars.insert("user".to_string(), "app".to_string());
            vars.insert("database".to_string(), "main".to_string());
            let _ = s.startup_pool_suffix.set("\0app\0main".to_string());
        }

        s_strict.set_reset_policy(false, false);
        s_rooc.set_reset_policy(true, false);
        s_skip.set_reset_policy(false, true);
        s_both.set_reset_policy(true, true);

        let k_strict = ProxyServer::pool_key_for("127.0.0.1:5432", &s_strict).await;
        let k_rooc = ProxyServer::pool_key_for("127.0.0.1:5432", &s_rooc).await;
        let k_skip = ProxyServer::pool_key_for("127.0.0.1:5432", &s_skip).await;
        let k_both = ProxyServer::pool_key_for("127.0.0.1:5432", &s_both).await;

        // Default strict policy preserves the exact legacy pool key (zero overhead).
        assert_eq!(k_strict, "127.0.0.1:5432\0app\0main");
        assert_eq!(k_rooc, "127.0.0.1:5432\0app\0main\0rp=1");
        assert_eq!(k_skip, "127.0.0.1:5432\0app\0main\0rp=2");
        assert_eq!(k_both, "127.0.0.1:5432\0app\0main\0rp=3");

        // Verify slow fill_pool_key path produces byte-identical keys when branch_home is set.
        for (s, expected) in [
            (&s_strict, &k_strict),
            (&s_rooc, &k_rooc),
            (&s_skip, &k_skip),
            (&s_both, &k_both),
        ] {
            let _ = s.branch_home.set("home".to_string());
            let slow = ProxyServer::pool_key_for("127.0.0.1:5432", s).await;
            assert_eq!(&slow, expected);
        }
    }
}
