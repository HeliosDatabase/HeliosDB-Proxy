//! Data-path backend connection pool for Transaction / Statement pooling modes.
//!
//! This is the *raw-stream* pool that actually multiplexes clients onto a
//! bounded set of backend connections — the piece that makes the
//! `pool-modes` feature do real work on the wire. It is deliberately distinct
//! from [`crate::pool::manager::ConnectionPoolManager`], which models pooling
//! over the higher-level `BackendClient` message API; the proxy data path
//! forwards raw PostgreSQL-wire bytes, so it needs a pool of authenticated
//! `TcpStream`s.
//!
//! ## Identity keying (why this is safe)
//!
//! HeliosProxy authenticates backend connections by **passing the client's own
//! credentials through** to PostgreSQL (the client SCRAM handshake is relayed).
//! A parked connection is therefore authenticated as a specific
//! `(user, database)` principal. The pool keys idle connections by
//! `node\0user\0database`, so a connection is only ever handed to a client that
//! connected with the *same* identity — and that client independently
//! authenticated before it could reach the pool. This is exactly PgBouncer's
//! per-(user,db) pooling model; it does not multiplex distinct users onto one
//! backend identity (that would need proxy-terminated auth with a shared
//! backend credential, which is a separate, larger change). A tenant with pool
//! settings of its own (`[[multi_tenancy.tenant_settings]] pool_max_idle` /
//! `pool_max_connections`) adds `\0t=<tenant>` to its keys, so its connections
//! are pooled apart and capped on their own.
//!
//! ## Cleanliness
//!
//! A connection is `DISCARD ALL`-reset by the caller before it is parked
//! (see the release path in `server/backend_conn.rs`), so the next borrower — possibly a
//! *different* client of the same identity — never inherits GUCs, temp tables,
//! prepared statements, or advisory locks. On checkout the connection is
//! liveness-probed (`[pool] test_on_acquire`) so a peer that closed the socket
//! while idle is dropped rather than handed out.
//!
//! ## Lifetime and ahead-of-use connections
//!
//! A connection remembers when it was opened: past `max_lifetime` it is
//! closed instead of being parked, dropped at checkout and reaped
//! ([`BackendIdlePool::reap`]). The reaper keeps the newest `min_idle`
//! connections of each key through the idle TTL; the [`DialSpec`]s recorded
//! at check-in tell it how to open the ones missing (`[pool_mode] min_idle`,
//! `[pool] min_connections`).

use dashmap::DashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::TcpStream;

use super::deferred::{DeferredPoolStats, DeferredSessionGuard, DeferredSessionTracker};
use super::handoff::{
    DeliveryContext, DeliveryResult, HandoffCoordinator, HandoffStats, HandoffTicket, ReleasePlan,
};
use super::owner::{ConnectionOwnerState, PoolOwnerKey};

/// Build the pool key for a `(node, user, database)` triple. NUL-delimited so
/// the three components can never collide across boundaries.
pub fn pool_key(node: &str, user: &str, database: &str) -> String {
    format!("{}\0{}\0{}", node, user, database)
}

/// The BackendKeyData (process id, secret key) the backend behind a
/// connection reported at its startup: what a CancelRequest for a statement
/// running on that connection names. `None` when the backend sent none.
pub type BackendKey = Option<(u32, u32)>;

/// A settings proof taken on a backend connection: the result cache's
/// namespace for it (`[cache]`), computed from the connection's `SHOW ALL`
/// and the startup parameters of the session that proved it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SettingsProof {
    /// The proven namespace.
    pub namespace: [u8; 32],
    /// The startup-parameter digest the namespace was computed with. A
    /// borrower with a different digest proves the connection again.
    pub startup: [u8; 32],
    /// When the proof was taken (the borrower applies its own age limit).
    pub proven_at: Instant,
}

/// What a borrower may take as known about a parked connection's session
/// settings without asking the backend again. The default knows nothing.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ParkedSettings {
    /// The connection holds its reset settings (those it started with):
    /// nothing changed them since it was opened, or a reset that restores
    /// them (`DISCARD ALL`, `RESET ALL`) ran before it was parked.
    pub baseline: bool,
    /// A proof that still describes the connection's settings.
    pub proof: Option<SettingsProof>,
    /// The proof kept under `[cache] backend_context_immutable`, which holds
    /// for the physical connection's life.
    pub immutable_proof: Option<SettingsProof>,
    /// Domain-separated SHA-256 digest of session-level `SET`s currently
    /// applied on this parked connection (`[0; 32]` when at baseline).
    pub guc_digest: [u8; 32],
    /// Whether the applied session-level `SET`s changed `ROLE` or
    /// `SESSION AUTHORIZATION` (which `RESET ALL` does not clear).
    pub guc_role: bool,
}

/// A connection handed to or taken from the pool with what goes with it.
pub struct PooledConn {
    /// The authenticated backend socket.
    pub stream: TcpStream,
    /// The connection's node slot (H-05), kept while it is parked.
    pub slot: crate::node_slots::Slot,
    /// Handed back with the connection, so the borrower can cancel a
    /// statement it abandons on it.
    pub backend_key: BackendKey,
    /// What is known about its settings ([`ParkedSettings`]).
    pub settings: ParkedSettings,
    /// The connection's slot under its tenant's `pool_max_connections`.
    pub tenant_slot: crate::node_slots::Slot,
    /// When the backend connection was opened (its lifetime starts there).
    pub opened_at: Instant,
}

impl PooledConn {
    /// A connection opened just now, with no slot, no key and nothing known
    /// about its settings.
    pub fn fresh(stream: TcpStream) -> Self {
        Self {
            stream,
            slot: None,
            backend_key: None,
            settings: ParkedSettings::default(),
            tenant_slot: None,
            opened_at: Instant::now(),
        }
    }

    /// Whether the connection outlived `max_lifetime` (`None`: no limit).
    pub fn expired(&self, max_lifetime: Option<Duration>) -> bool {
        max_lifetime.is_some_and(|max| self.opened_at.elapsed() >= max)
    }
}

/// TLS-capable pooled backend connection carrying [`crate::backend::Stream`]
/// and variable-length protocol v3.0/v3.2 `BackendKeyData`.
pub struct PooledBackendConn {
    /// The authenticated backend stream (plaintext TCP or rustls TLS).
    pub stream: crate::backend::Stream,
    /// The connection's node slot (H-05), kept while it is parked.
    pub slot: crate::node_slots::Slot,
    /// Handed back with the connection, so the borrower can cancel a
    /// statement it abandons on it.
    pub backend_key: Option<crate::protocol::CancelKeyData>,
    /// The address the connection is open to, which `backend_key` belongs to
    /// (`None`: the borrower asks the socket).
    pub peer: Option<std::net::SocketAddr>,
    /// What is known about its settings ([`ParkedSettings`]).
    pub settings: ParkedSettings,
    /// The connection's slot under its tenant's `pool_max_connections`.
    pub tenant_slot: crate::node_slots::Slot,
    /// When the backend connection was opened (its lifetime starts there).
    pub opened_at: Instant,
}

impl PooledBackendConn {
    /// A connection opened just now over any backend stream.
    pub fn fresh(stream: impl Into<crate::backend::Stream>) -> Self {
        Self {
            stream: stream.into(),
            slot: None,
            backend_key: None,
            peer: None,
            settings: ParkedSettings::default(),
            tenant_slot: None,
            opened_at: Instant::now(),
        }
    }

    /// Whether the connection outlived `max_lifetime` (`None`: no limit).
    pub fn expired(&self, max_lifetime: Option<Duration>) -> bool {
        max_lifetime.is_some_and(|max| self.opened_at.elapsed() >= max)
    }

    fn from_plain(conn: PooledConn) -> Self {
        Self {
            stream: crate::backend::Stream::Plain(conn.stream),
            slot: conn.slot,
            backend_key: conn
                .backend_key
                .map(|(pid, key)| crate::protocol::CancelKeyData::from_legacy(pid, key)),
            peer: None,
            settings: conn.settings,
            tenant_slot: conn.tenant_slot,
            opened_at: conn.opened_at,
        }
    }

    fn into_plain(self) -> Option<PooledConn> {
        match self.stream {
            crate::backend::Stream::Plain(stream) => Some(PooledConn {
                stream,
                slot: self.slot,
                backend_key: self
                    .backend_key
                    .as_ref()
                    .and_then(crate::protocol::CancelKeyData::as_legacy),
                settings: self.settings,
                tenant_slot: self.tenant_slot,
                opened_at: self.opened_at,
            }),
            crate::backend::Stream::Tls(_) => None,
        }
    }
}

/// Checked-out pooled backend connection paired with its Row 14
/// [`ConnectionOwnerState`].
pub struct OwnedBackendLease {
    /// The checked-out backend connection.
    pub conn: PooledBackendConn,
    /// Last-owner / pending-reset tracking state for Row 14.
    pub owner_state: ConnectionOwnerState,
}

impl OwnedBackendLease {
    /// Fail-closed check whether `owner` differs from the connection's last
    /// recorded owner.
    pub fn owner_changed(&self, owner: &PoolOwnerKey) -> bool {
        self.owner_state.owner_changed(owner)
    }

    /// Whether the connection carries un-reset state from a different owner.
    pub fn needs_reset_for(&self, owner: &PoolOwnerKey) -> bool {
        self.owner_state.needs_reset_for(owner)
    }

    /// Record `owner` as the current owner of this connection.
    pub fn mark_owner(&mut self, owner: PoolOwnerKey) {
        self.owner_state.mark_owner(owner);
    }

    /// Mark that the current owner modified session state on this connection.
    pub fn mark_dirty(&mut self) {
        self.owner_state.mark_dirty();
    }

    /// Clear pending owner-change reset state after a reset completes.
    pub fn mark_reset_complete(&mut self, owner: Option<PoolOwnerKey>) {
        self.owner_state.mark_reset_complete(owner);
    }
}

/// Outcome of [`BackendIdlePool::deliver_or_park`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeliveryOutcome {
    /// Delivered live directly to a compatible waiting session (0 dials).
    HandedOff,
    /// Closed socket and yielded its slot to an incompatible/direct waiter.
    YieldedSlot,
    /// Parked cleanly in the idle pool.
    Parked,
    /// Shed because the per-key or global idle cap was reached.
    DroppedOverCapacity,
}

/// Internal checkout criteria passed to [`BackendIdlePool::checkout_parked`]
/// and [`BackendIdlePool::checkout_sharded`].
#[derive(Clone, Copy)]
struct CheckoutFilter<'a> {
    wanted_guc_digest: Option<[u8; 32]>,
    wanted_owner: Option<&'a PoolOwnerKey>,
    plain_only: bool,
    count_reuse: bool,
}

/// One parked connection.
struct Parked {
    conn: PooledBackendConn,
    owner_state: ConnectionOwnerState,
    parked_at: Instant,
}

/// How [`BackendIdlePool::checkout_conn_with`] leases.
#[derive(Debug, Clone, Copy)]
pub struct LeaseOptions {
    /// Probe the connection for liveness before handing it out (`[pool]
    /// test_on_acquire`).
    pub probe: bool,
    /// Connections older than this are closed instead of handed out.
    pub max_lifetime: Option<Duration>,
}

impl LeaseOptions {
    /// Probe every lease; no lifetime limit.
    pub const PROBED: LeaseOptions = LeaseOptions {
        probe: true,
        max_lifetime: None,
    };
}

/// How the idle reaper opens a connection for one pool identity on its own
/// (`[pool_mode] min_idle`, `[pool] min_connections`), recorded when a
/// session parks a connection under that identity.
#[derive(Debug, Clone)]
pub struct DialSpec {
    /// The node, `host:port`.
    pub node: String,
    /// The startup packet the session's connections were opened with.
    pub startup: Arc<[u8]>,
    /// The user the backend authenticates (the proxy answers its challenges
    /// only with a credential of its own, `[auth] auth_file`).
    pub user: String,
    /// The tenant pool whose cap the identity's connections count against.
    pub tenant_pool: Option<Arc<crate::tenant_slots::TenantPool>>,
    /// The identity's idle cap.
    pub max_idle: usize,
    /// When a session last parked a connection of the identity.
    pub last_used: Instant,
    /// The backend asked for a password the proxy does not hold (pass-through
    /// auth): the identity is never opened ahead of use.
    pub no_credential: bool,
}

/// A bounded set of idle, authenticated backend connections, partitioned by
/// connection identity. Cheap to clone-share behind an `Arc`.
pub struct BackendIdlePool {
    /// identity-key -> stack of parked connections (newest last).
    idle: DashMap<String, Vec<Parked>>,
    /// Hard cap on idle connections parked per identity key.
    max_idle_per_key: usize,
    /// Hard cap on idle connections parked across ALL identities — bounds total
    /// file descriptors / memory regardless of how many distinct
    /// `(node,user,db)` identities appear.
    max_total_idle: usize,
    /// Live count of parked connections (kept in step with `idle`) so the
    /// global-cap check and `idle_count()` are O(1) instead of O(keys).
    total_idle: AtomicUsize,
    /// How to open each recently used identity ahead of use; only recorded
    /// while `min_idle` or `min_connections` asks for it. At most
    /// `max_total_idle` entries.
    specs: DashMap<String, DialSpec>,
    /// Checkout hits — a parked connection was reused.
    reuses: AtomicU64,
    /// Connections parked (checked in) successfully.
    parked: AtomicU64,
    /// Check-ins refused because an idle cap (per-key or global) was reached —
    /// the connection is closed by the caller dropping it.
    over_capacity: AtomicU64,
    /// Parked connections dropped at checkout because the peer had closed
    /// them (or left unexpected bytes) while idle.
    stale_evicted: AtomicU64,
    /// Parked connections dropped by the idle reaper for exceeding the TTL.
    reaped: AtomicU64,
    /// Connections parked WITHOUT running the reset query because they were
    /// provably clean: the `skip_clean_reset` conditional-reset optimisation,
    /// or a lease that served only a cache hit.
    resets_skipped: AtomicU64,
    /// Idle connections closed to make room on a backend that refused a new
    /// connection with 53300 (`too_many_connections`).
    capacity_evictions: AtomicU64,
    /// Connections closed for outliving the pool's max lifetime: at release
    /// instead of parking, at checkout, or by the reaper.
    lifetime_expired: AtomicU64,
    /// Requests refused with 53300 because no backend connection could be
    /// opened within `[pool_mode] acquire_timeout_secs`.
    acquire_timeouts: AtomicU64,
    /// Connections leased without the liveness probe (`[pool] test_on_acquire
    /// = false`) that refused their first write, replaced by a fresh dial.
    stale_lease_redials: AtomicU64,
    /// Connections the reaper opened ahead of use (`min_idle`,
    /// `min_connections`).
    topped_up: AtomicU64,
    /// Ahead-of-use dials that failed (connect, authentication).
    topup_failures: AtomicU64,
    /// Released connections closed instead of parked because a session was
    /// waiting for their node's or tenant's slot.
    handed_over: AtomicU64,
    /// The no-credential warning was logged.
    no_credential_warned: std::sync::atomic::AtomicBool,
    /// `[runtime] mode = "thread_per_core"`: one shard per worker, which then
    /// holds every parked connection instead of `idle`
    /// ([`Self::shard_by_worker`]). Never set in the default mode.
    worker_shards: std::sync::OnceLock<Box<super::local_pool::WorkerShards>>,
    /// Row 15: per-node fair cross-identity direct connection handoff queue.
    handoff: Arc<HandoffCoordinator>,
    /// Row 18: lightweight logical session admission & startup parameter cache.
    deferred: Arc<DeferredSessionTracker>,
}

impl BackendIdlePool {
    /// Create a pool that parks at most `max_idle_per_key` connections per
    /// `(node,user,db)` identity and `max_total_idle` across all identities.
    /// A floor of 1 is enforced on each so the pool always retains at least one
    /// reusable connection.
    pub fn new(max_idle_per_key: usize, max_total_idle: usize) -> Self {
        Self {
            idle: DashMap::new(),
            max_idle_per_key: max_idle_per_key.max(1),
            max_total_idle: max_total_idle.max(1),
            total_idle: AtomicUsize::new(0),
            specs: DashMap::new(),
            reuses: AtomicU64::new(0),
            parked: AtomicU64::new(0),
            over_capacity: AtomicU64::new(0),
            stale_evicted: AtomicU64::new(0),
            reaped: AtomicU64::new(0),
            resets_skipped: AtomicU64::new(0),
            capacity_evictions: AtomicU64::new(0),
            lifetime_expired: AtomicU64::new(0),
            acquire_timeouts: AtomicU64::new(0),
            stale_lease_redials: AtomicU64::new(0),
            topped_up: AtomicU64::new(0),
            topup_failures: AtomicU64::new(0),
            handed_over: AtomicU64::new(0),
            no_credential_warned: std::sync::atomic::AtomicBool::new(false),
            worker_shards: std::sync::OnceLock::new(),
            handoff: Arc::new(HandoffCoordinator::new()),
            deferred: Arc::new(DeferredSessionTracker::new()),
        }
    }

    /// The idle cap per identity (`[pool_mode] max_pool_size`, at least 1).
    pub fn max_idle_per_key(&self) -> usize {
        self.max_idle_per_key
    }

    /// Record that a provably-clean connection was parked without a reset.
    pub fn note_reset_skipped(&self) {
        self.resets_skipped.fetch_add(1, Ordering::Relaxed);
    }

    /// Connections parked without a reset because they were provably clean.
    pub fn resets_skipped(&self) -> u64 {
        self.resets_skipped.load(Ordering::Relaxed)
    }

    /// Take a live idle connection for `key`, or `None` if the pool has no
    /// usable one (caller then dials a fresh connection). Dead/stale parked
    /// connections are evicted in passing.
    pub fn checkout(&self, key: &str) -> Option<TcpStream> {
        self.checkout_conn_with(key, LeaseOptions::PROBED)
            .map(|conn| conn.stream)
    }

    /// [`Self::checkout`], also handing back the connection's node slot
    /// (H-05) so it stays held while the connection is in use.
    pub fn checkout_with_slot(&self, key: &str) -> Option<(TcpStream, crate::node_slots::Slot)> {
        self.checkout_conn_with(key, LeaseOptions::PROBED)
            .map(|conn| (conn.stream, conn.slot))
    }

    /// [`Self::checkout_with_slot`], also handing back the BackendKeyData
    /// the connection was parked with ([`Self::checkin_keyed`]).
    pub fn checkout_keyed(
        &self,
        key: &str,
    ) -> Option<(TcpStream, crate::node_slots::Slot, BackendKey)> {
        self.checkout_conn_with(key, LeaseOptions::PROBED)
            .map(|conn| (conn.stream, conn.slot, conn.backend_key))
    }

    /// [`Self::checkout_keyed`], also handing back what is known about the
    /// connection's settings: the newest live connection of `key`, probed
    /// for liveness, with no lifetime limit ([`LeaseOptions::PROBED`]).
    pub fn checkout_conn(&self, key: &str) -> Option<PooledConn> {
        self.checkout_conn_with(key, LeaseOptions::PROBED)
    }

    /// Take the newest parked plain-TCP connection of `key` usable under `opts`.
    pub fn checkout_conn_with(&self, key: &str, opts: LeaseOptions) -> Option<PooledConn> {
        self.checkout_parked(
            key,
            opts,
            CheckoutFilter {
                wanted_guc_digest: None,
                wanted_owner: None,
                plain_only: true,
                count_reuse: true,
            },
        )?
        .conn
        .into_plain()
    }

    /// Like [`Self::checkout_conn_with`], preferring the newest parked
    /// connection of `key` whose [`ParkedSettings::guc_digest`] equals `wanted_guc_digest`.
    pub fn checkout_conn_matching(
        &self,
        key: &str,
        opts: LeaseOptions,
        wanted_guc_digest: [u8; 32],
    ) -> Option<PooledConn> {
        self.checkout_parked(
            key,
            opts,
            CheckoutFilter {
                wanted_guc_digest: Some(wanted_guc_digest),
                wanted_owner: None,
                plain_only: true,
                count_reuse: true,
            },
        )?
        .conn
        .into_plain()
    }

    /// TLS-capable and v3.2-capable counterpart to [`Self::checkout_conn_with`].
    pub fn checkout_backend_with(
        &self,
        key: &str,
        opts: LeaseOptions,
    ) -> Option<PooledBackendConn> {
        self.checkout_parked(
            key,
            opts,
            CheckoutFilter {
                wanted_guc_digest: None,
                wanted_owner: None,
                plain_only: false,
                count_reuse: true,
            },
        )
        .map(|lease| lease.conn)
    }

    /// TLS-capable and v3.2-capable counterpart to [`Self::checkout_conn_matching`].
    pub fn checkout_backend_matching(
        &self,
        key: &str,
        opts: LeaseOptions,
        wanted_guc_digest: [u8; 32],
    ) -> Option<PooledBackendConn> {
        self.checkout_parked(
            key,
            opts,
            CheckoutFilter {
                wanted_guc_digest: Some(wanted_guc_digest),
                wanted_owner: None,
                plain_only: false,
                count_reuse: true,
            },
        )
        .map(|lease| lease.conn)
    }

    /// Row 14 owner-aware checkout: prefers a parked connection of `key` whose
    /// last owner matches `owner` (enabling zero-RTT same-owner reuse), then
    /// `wanted_guc_digest`, then the newest usable parked connection, returning
    /// both the connection and its [`ConnectionOwnerState`].
    pub fn checkout_backend_for_owner(
        &self,
        key: &str,
        opts: LeaseOptions,
        wanted_guc_digest: Option<[u8; 32]>,
        owner: &PoolOwnerKey,
    ) -> Option<OwnedBackendLease> {
        self.checkout_parked(
            key,
            opts,
            CheckoutFilter {
                wanted_guc_digest,
                wanted_owner: Some(owner),
                plain_only: false,
                count_reuse: true,
            },
        )
    }

    /// Park connections in one shard per worker from now on
    /// (`thread_per_core`). Called once, before anything is parked.
    pub(crate) fn shard_by_worker(&self, workers: usize) {
        debug_assert!(self.idle.is_empty(), "connections are already parked");
        self.worker_shards
            .get_or_init(|| Box::new(super::local_pool::WorkerShards::new(workers)));
    }

    /// [`Self::checkout_parked`] with one shard per worker: the current
    /// worker's own connection first, then one another worker parked.
    #[inline(never)]
    fn checkout_sharded(
        &self,
        shards: &super::local_pool::WorkerShards,
        key: &str,
        opts: LeaseOptions,
        filter: CheckoutFilter<'_>,
    ) -> Option<OwnedBackendLease> {
        let worker = crate::runtime::worker_id();
        while let Some(parked) = shards.take(
            worker,
            key,
            filter.wanted_guc_digest,
            filter.wanted_owner,
            filter.plain_only,
        ) {
            self.total_idle.fetch_sub(1, Ordering::Relaxed);
            let mut conn = parked.conn;
            let owner_state = parked.owner_state;
            if conn.expired(opts.max_lifetime) {
                self.lifetime_expired.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            // Probed on the event loop that watched it while it was parked,
            // and once more on its way to another one.
            let alive = !opts.probe || Self::probe_alive(&mut conn.stream);
            let leased = if !alive {
                None
            } else if parked.home == worker {
                Some(OwnedBackendLease { conn, owner_state })
            } else {
                match conn.stream.into_current_runtime(opts.probe) {
                    Ok(stream) => Some(OwnedBackendLease {
                        conn: PooledBackendConn { stream, ..conn },
                        owner_state,
                    }),
                    Err(_) => None,
                }
            };
            if leased.is_some() {
                if filter.count_reuse {
                    self.reuses.fetch_add(1, Ordering::Relaxed);
                }
                return leased;
            }
            self.stale_evicted.fetch_add(1, Ordering::Relaxed);
        }
        None
    }

    fn checkout_parked(
        &self,
        key: &str,
        opts: LeaseOptions,
        filter: CheckoutFilter<'_>,
    ) -> Option<OwnedBackendLease> {
        if let Some(shards) = self.worker_shards.get() {
            return self.checkout_sharded(shards, key, opts, filter);
        }
        let CheckoutFilter {
            wanted_guc_digest,
            wanted_owner,
            plain_only,
            count_reuse,
        } = filter;
        let mut guard = self.idle.get_mut(key)?;
        if let Some(owner) = wanted_owner {
            let mut idx = guard.len();
            while idx > 0 {
                idx -= 1;
                if guard[idx].owner_state.owner_changed(owner)
                    || (plain_only && guard[idx].conn.stream.is_tls())
                {
                    continue;
                }
                let Parked {
                    mut conn,
                    owner_state,
                    ..
                } = guard.remove(idx);
                self.total_idle.fetch_sub(1, Ordering::Relaxed);
                if conn.expired(opts.max_lifetime) {
                    self.lifetime_expired.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                if !opts.probe || Self::probe_alive(&mut conn.stream) {
                    if count_reuse {
                        self.reuses.fetch_add(1, Ordering::Relaxed);
                    }
                    return Some(OwnedBackendLease { conn, owner_state });
                }
                self.stale_evicted.fetch_add(1, Ordering::Relaxed);
            }
        }
        if let Some(wanted) = wanted_guc_digest {
            let mut idx = guard.len();
            while idx > 0 {
                idx -= 1;
                if guard[idx].conn.settings.guc_digest != wanted
                    || (plain_only && guard[idx].conn.stream.is_tls())
                {
                    continue;
                }
                let Parked {
                    mut conn,
                    owner_state,
                    ..
                } = guard.remove(idx);
                self.total_idle.fetch_sub(1, Ordering::Relaxed);
                if conn.expired(opts.max_lifetime) {
                    self.lifetime_expired.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                if !opts.probe || Self::probe_alive(&mut conn.stream) {
                    if count_reuse {
                        self.reuses.fetch_add(1, Ordering::Relaxed);
                    }
                    return Some(OwnedBackendLease { conn, owner_state });
                }
                self.stale_evicted.fetch_add(1, Ordering::Relaxed);
            }
        }
        if plain_only {
            let mut idx = guard.len();
            while idx > 0 {
                idx -= 1;
                if guard[idx].conn.stream.is_tls() {
                    continue;
                }
                let Parked {
                    mut conn,
                    owner_state,
                    ..
                } = guard.remove(idx);
                self.total_idle.fetch_sub(1, Ordering::Relaxed);
                if conn.expired(opts.max_lifetime) {
                    self.lifetime_expired.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                if !opts.probe || Self::probe_alive(&mut conn.stream) {
                    if count_reuse {
                        self.reuses.fetch_add(1, Ordering::Relaxed);
                    }
                    return Some(OwnedBackendLease { conn, owner_state });
                }
                self.stale_evicted.fetch_add(1, Ordering::Relaxed);
            }
            return None;
        }
        while let Some(Parked {
            mut conn,
            owner_state,
            ..
        }) = guard.pop()
        {
            self.total_idle.fetch_sub(1, Ordering::Relaxed);
            if conn.expired(opts.max_lifetime) {
                self.lifetime_expired.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            if !opts.probe || Self::probe_alive(&mut conn.stream) {
                if count_reuse {
                    self.reuses.fetch_add(1, Ordering::Relaxed);
                }
                return Some(OwnedBackendLease { conn, owner_state });
            }
            self.stale_evicted.fetch_add(1, Ordering::Relaxed);
        }
        None
    }

    /// Record that an unprobed pooled connection failed on first use before
    /// delivering client work.
    pub fn note_stale_evicted(&self) {
        self.stale_evicted.fetch_add(1, Ordering::Relaxed);
    }

    /// Park a (freshly reset) connection for reuse under `key`. Returns `false`
    /// when an idle cap (per-key OR global) is already reached — in that case
    /// the connection is dropped (closed) by being moved in and discarded,
    /// shedding excess capacity.
    pub fn checkin(&self, key: &str, stream: TcpStream) -> bool {
        self.checkin_with_slot(key, stream, None)
    }

    /// [`Self::checkin`] keeping the connection's node slot (H-05) parked
    /// with it; a refused check-in drops (releases) the slot with the socket.
    pub fn checkin_with_slot(
        &self,
        key: &str,
        stream: TcpStream,
        slot: crate::node_slots::Slot,
    ) -> bool {
        self.checkin_keyed(key, stream, slot, None)
    }

    /// [`Self::checkin_with_slot`] keeping the connection's BackendKeyData
    /// (`backend_key`) with it, for [`Self::checkout_keyed`] to hand back.
    pub fn checkin_keyed(
        &self,
        key: &str,
        stream: TcpStream,
        slot: crate::node_slots::Slot,
        backend_key: BackendKey,
    ) -> bool {
        self.checkin_conn_capped(
            key,
            PooledConn {
                stream,
                slot,
                backend_key,
                settings: ParkedSettings::default(),
                tenant_slot: None,
                opened_at: Instant::now(),
            },
            self.max_idle_per_key,
        )
    }

    /// [`Self::checkin_keyed`] with what is known about the connection's
    /// settings, at most the pool's per-key idle cap
    /// ([`Self::checkin_conn_capped`] takes another cap).
    pub fn checkin_conn(&self, key: &str, conn: PooledConn) -> bool {
        self.checkin_conn_capped(key, conn, self.max_idle_per_key)
    }

    /// Park `conn` under `key`, with what is known about its settings for
    /// [`Self::checkout_conn_with`] to hand back, at most `max_idle` per key (at
    /// least 1) and `max_total_idle` across all keys. `false` when a cap is
    /// reached: the connection, its slots with it, is dropped (closed).
    pub fn checkin_conn_capped(&self, key: &str, conn: PooledConn, max_idle: usize) -> bool {
        self.checkin_backend_capped(key, PooledBackendConn::from_plain(conn), max_idle)
    }

    /// TLS-capable and v3.2-capable counterpart to [`Self::checkin_conn_capped`].
    pub fn checkin_backend_capped(
        &self,
        key: &str,
        conn: PooledBackendConn,
        max_idle: usize,
    ) -> bool {
        self.checkin_backend_with_owner(key, conn, max_idle, ConnectionOwnerState::new())
    }

    /// Row 14 owner-aware check-in: parks `conn` together with its
    /// [`ConnectionOwnerState`] under `key` (subject to `max_idle` and
    /// `max_total_idle`).
    pub fn checkin_backend_with_owner(
        &self,
        key: &str,
        conn: PooledBackendConn,
        max_idle: usize,
        owner_state: ConnectionOwnerState,
    ) -> bool {
        self.checkin_backend_inner(key, conn, max_idle, owner_state, true)
    }

    fn checkin_backend_inner(
        &self,
        key: &str,
        conn: PooledBackendConn,
        max_idle: usize,
        owner_state: ConnectionOwnerState,
        count_parked: bool,
    ) -> bool {
        if self.total_idle.fetch_add(1, Ordering::Relaxed) >= self.max_total_idle {
            self.total_idle.fetch_sub(1, Ordering::Relaxed);
            self.over_capacity.fetch_add(1, Ordering::Relaxed);
            return false; // `conn` dropped here → socket closed.
        }
        if let Some(shards) = self.worker_shards.get() {
            let parked = shards.park(
                crate::runtime::worker_id(),
                key,
                conn,
                owner_state,
                max_idle,
            );
            if parked {
                if count_parked {
                    self.parked.fetch_add(1, Ordering::Relaxed);
                }
            } else {
                self.total_idle.fetch_sub(1, Ordering::Relaxed);
                self.over_capacity.fetch_add(1, Ordering::Relaxed);
            }
            return parked;
        }
        if let Some(mut entry) = self.idle.get_mut(key) {
            if entry.len() >= max_idle.max(1) {
                // Per-key cap reached — release the global slot we reserved.
                self.total_idle.fetch_sub(1, Ordering::Relaxed);
                self.over_capacity.fetch_add(1, Ordering::Relaxed);
                return false; // `conn` dropped here → socket closed.
            }
            entry.push(Parked {
                conn,
                owner_state,
                parked_at: Instant::now(),
            });
        } else {
            let mut entry = self.idle.entry(key.to_string()).or_default();
            if entry.len() >= max_idle.max(1) {
                // Per-key cap reached — release the global slot we reserved.
                self.total_idle.fetch_sub(1, Ordering::Relaxed);
                self.over_capacity.fetch_add(1, Ordering::Relaxed);
                return false; // `conn` dropped here → socket closed.
            }
            entry.push(Parked {
                conn,
                owner_state,
                parked_at: Instant::now(),
            });
        }
        if count_parked {
            self.parked.fetch_add(1, Ordering::Relaxed);
        }
        true
    }

    // ── Row 15: Fair direct connection handoff ───────────────────────────

    /// Snapshot of Row 15 direct-handoff statistics.
    pub fn handoff_stats(&self) -> HandoffStats {
        self.handoff.stats()
    }

    /// Total live backend connections handed directly from a releasing session
    /// to a waiting session without closing or re-dialing.
    pub fn direct_handoffs(&self) -> u64 {
        self.handoff.stats().direct_handoffs
    }

    /// Tune the cross-identity fairness skip bound (compatible handoffs allowed
    /// past a progressing incompatible FIFO head before yielding a slot).
    pub fn set_handoff_max_skips(&self, max_skips: usize) {
        self.handoff.set_max_skips(max_skips);
    }

    /// Tune how many compatible handoffs may bypass an incompatible FIFO head
    /// waiter whose identity has not released any connection since it queued.
    pub fn set_handoff_zero_progress_skips(&self, skips: usize) {
        self.handoff.set_zero_progress_skips(skips);
    }

    /// Whether any session is queued for direct handoff on `node`.
    pub fn has_handoff_waiters(&self, node: &str) -> bool {
        self.handoff.has_waiters_for_node(node)
    }

    /// Whether any live session of `tenant_suffix` is queued for direct
    /// handoff on a node other than `exclude_node`.
    pub(crate) fn has_tenant_waiter_on_other_node(
        &self,
        exclude_node: &str,
        tenant_suffix: &str,
    ) -> bool {
        self.handoff
            .has_tenant_waiter_on_other_node(exclude_node, tenant_suffix)
    }

    /// Liveness probe exposed for Row 15 handed-off sockets.
    pub(crate) fn is_stream_alive(stream: &mut crate::backend::Stream) -> bool {
        Self::probe_alive(stream)
    }

    pub(crate) fn register_handoff_waiter(
        &self,
        node: &str,
        key: String,
        tenant_suffix: Option<String>,
        wanted_guc_digest: Option<[u8; 32]>,
        owner_key: Option<PoolOwnerKey>,
    ) -> HandoffTicket {
        self.handoff
            .register(node, key, tenant_suffix, wanted_guc_digest, owner_key)
    }

    pub(crate) fn plan_release(
        &self,
        node: &str,
        key: &str,
        has_direct_waiter: bool,
    ) -> ReleasePlan {
        self.handoff.plan_release(node, key, has_direct_waiter)
    }

    pub(crate) fn deliver_yielded_slot(
        &self,
        node: &str,
        conn_tenant_suffix: Option<&str>,
        node_slot: crate::node_slots::Slot,
        tenant_slot: crate::node_slots::Slot,
    ) -> bool {
        self.handoff
            .deliver_yielded_slot(node, conn_tenant_suffix, node_slot, tenant_slot)
    }

    /// Atomically hand off a live released connection to an eligible waiting
    /// session (or yield its slot for fairness) or park it in the idle pool,
    /// closing the Dekker race window against concurrent waiter registration.
    pub(crate) fn deliver_or_park(
        &self,
        ctx: &DeliveryContext<'_>,
        conn: PooledBackendConn,
        owner_state: ConnectionOwnerState,
        max_idle: usize,
    ) -> DeliveryOutcome {
        if !self.handoff.has_waiters_for_node(ctx.node) {
            if ctx.has_direct_waiter {
                drop(conn);
                self.handed_over.fetch_add(1, Ordering::Relaxed);
                return DeliveryOutcome::YieldedSlot;
            }
            #[cfg(test)]
            deliver_test_hook::pause_before_checkin(ctx.key);
            if !self.checkin_backend_with_owner(ctx.key, conn, max_idle, owner_state) {
                return DeliveryOutcome::DroppedOverCapacity;
            }
            #[cfg(test)]
            deliver_test_hook::pause_after_checkin(ctx.key);
        } else {
            match self.handoff.try_deliver_conn(ctx, conn, owner_state) {
                DeliveryResult::HandedOff => {
                    self.reuses.fetch_add(1, Ordering::Relaxed);
                    self.handed_over.fetch_add(1, Ordering::Relaxed);
                    return DeliveryOutcome::HandedOff;
                }
                DeliveryResult::YieldedSlot => {
                    self.handed_over.fetch_add(1, Ordering::Relaxed);
                    return DeliveryOutcome::YieldedSlot;
                }
                DeliveryResult::NotConsumed(conn, owner_state) => {
                    if !self.checkin_backend_with_owner(ctx.key, *conn, max_idle, *owner_state) {
                        return DeliveryOutcome::DroppedOverCapacity;
                    }
                }
            }
        }
        // Store-load barrier paired with `HandoffCoordinator::register`: if a
        // waiter registered concurrently right before we parked, wake it now.
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.handoff.has_waiters_for_node(ctx.node) {
            if let Some(lease) = self.checkout_parked(
                ctx.key,
                LeaseOptions {
                    probe: false,
                    max_lifetime: None,
                },
                CheckoutFilter {
                    wanted_guc_digest: None,
                    wanted_owner: None,
                    plain_only: false,
                    count_reuse: false,
                },
            ) {
                match self
                    .handoff
                    .try_deliver_conn(ctx, lease.conn, lease.owner_state)
                {
                    DeliveryResult::HandedOff => {
                        self.reuses.fetch_add(1, Ordering::Relaxed);
                        self.handed_over.fetch_add(1, Ordering::Relaxed);
                        return DeliveryOutcome::HandedOff;
                    }
                    DeliveryResult::YieldedSlot => {
                        self.handed_over.fetch_add(1, Ordering::Relaxed);
                        return DeliveryOutcome::YieldedSlot;
                    }
                    DeliveryResult::NotConsumed(c, o) => {
                        let _ = self.checkin_backend_inner(ctx.key, *c, max_idle, *o, false);
                    }
                }
            }
        }
        DeliveryOutcome::Parked
    }

    // ── Row 18: Deferred checkout & logical session admission ────────────

    /// Admit a logical client session without holding an open backend socket.
    pub fn admit_deferred_session(&self, node: impl Into<String>) -> DeferredSessionGuard {
        self.deferred.admit(node)
    }

    /// Record that a freshly authenticated startup connection was released back
    /// into the shared idle pool immediately after login (Row 18 Step 1).
    pub fn note_startup_release(&self) {
        self.deferred.note_startup_release();
    }

    /// Snapshot of Row 18 deferred-session accounting.
    pub fn deferred_stats(&self) -> DeferredPoolStats {
        self.deferred.stats()
    }

    /// Cache observed backend startup `ParameterStatus` pairs for `node`
    /// (Row 18 Step 2).
    pub fn record_startup_params(&self, node: &str, params: Vec<(String, String)>) {
        self.deferred.record_startup_params(node, params);
    }

    /// Return cached backend startup `ParameterStatus` pairs for `node`.
    pub fn cached_startup_params(&self, node: &str) -> Option<Arc<Vec<(String, String)>>> {
        self.deferred.cached_startup_params(node)
    }

    /// Cheap check whether `node` already has cached startup parameters.
    pub fn has_cached_startup_params(&self, node: &str) -> bool {
        self.deferred.cached_startup_params(node).is_some()
    }

    /// Close the connections `worker` parked, as that worker exits: their
    /// sockets are registered with its runtime. Returns how many.
    pub(crate) fn drain_worker(&self, worker: usize) -> usize {
        let closed = self
            .worker_shards
            .get()
            .map_or(0, |shards| shards.drain(worker));
        self.total_idle.fetch_sub(closed, Ordering::Relaxed);
        closed
    }

    /// Drop parked connections that have been idle longer than `max_age` so a
    /// connection the backend has (or will) close on its own idle timeout is
    /// not handed out stale, and idle capacity is released back to the OS.
    /// Returns the number reaped. Intended to be called periodically by a
    /// background task.
    pub fn reap_idle(&self, max_age: Duration) -> usize {
        self.reap(Some(max_age), None, 0, None)
    }

    /// The idle reaper's pass: close parked connections idle longer than
    /// `idle_ttl` (`None`: never), except the newest `keep_newest` of each key
    /// (`[pool_mode] min_idle`) and, with `closable`, beyond the number of
    /// idle closes each node may still take (its open connections above
    /// `[pool] min_connections`; a node not listed has no floor); and every
    /// one older than `max_lifetime` (`None`: no limit), kept or not. A key
    /// left without a parked connection is forgotten, so the pool does not
    /// grow with the number of identities it has ever seen.
    /// Returns how many were closed.
    pub fn reap(
        &self,
        idle_ttl: Option<Duration>,
        max_lifetime: Option<Duration>,
        keep_newest: usize,
        mut closable: Option<&mut std::collections::HashMap<String, usize>>,
    ) -> usize {
        if idle_ttl.is_none() && max_lifetime.is_none() {
            self.forget_empty_keys();
            return 0;
        }
        let (mut idle_closed, mut expired) = (0usize, 0usize);
        for mut entry in self.idle.iter_mut() {
            let node = entry
                .key()
                .split('\0')
                .next()
                .unwrap_or_default()
                .to_string();
            let stack = entry.value_mut();
            // Newest last: the last `keep_newest` are the floor.
            let floor_from = stack.len().saturating_sub(keep_newest);
            let mut index = 0usize;
            stack.retain(|p| {
                let kept_by_floor = index >= floor_from;
                index += 1;
                if p.conn.expired(max_lifetime) {
                    expired += 1;
                    return false;
                }
                let idle_expired = idle_ttl.is_some_and(|ttl| p.parked_at.elapsed() >= ttl);
                if !idle_expired || kept_by_floor {
                    return true;
                }
                // The node's floor: close only while it stays above it.
                if let Some(budget) = closable.as_deref_mut().and_then(|c| c.get_mut(&node)) {
                    if *budget == 0 {
                        return true;
                    }
                    *budget -= 1;
                }
                idle_closed += 1;
                false
            });
        }
        self.forget_empty_keys();
        if let Some(shards) = self.worker_shards.get() {
            let (idle, old) = shards.reap(idle_ttl, max_lifetime, keep_newest, closable);
            idle_closed += idle;
            expired += old;
        }
        let closed = idle_closed + expired;
        if closed > 0 {
            self.total_idle.fetch_sub(closed, Ordering::Relaxed);
            self.reaped.fetch_add(idle_closed as u64, Ordering::Relaxed);
            self.lifetime_expired
                .fetch_add(expired as u64, Ordering::Relaxed);
        }
        closed
    }

    /// Remove the keys that hold no parked connection. The map locks a shard
    /// while it looks at it, so a check-in is never lost.
    fn forget_empty_keys(&self) {
        self.idle.retain(|_, stack| !stack.is_empty());
    }

    /// Liveness probe for an idle parked connection: a clean idle backend has
    /// no pending bytes, so a non-blocking read should report `WouldBlock`.
    /// `Ok(0)` means the peer closed; `Ok(n>0)` means unexpected data (protocol
    /// desync) — both are treated as dead.
    fn probe_alive(stream: &mut crate::backend::Stream) -> bool {
        let mut probe = [0u8; 1];
        matches!(
            stream.try_read(&mut probe),
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock
        )
    }

    /// Total idle connections currently parked across all identities (O(1)).
    pub fn idle_count(&self) -> usize {
        self.total_idle.load(Ordering::Relaxed)
    }

    /// Idle connections parked under `key`.
    pub fn idle_count_for(&self, key: &str) -> usize {
        self.idle.get(key).map_or(0, |e| e.len())
            + self
                .worker_shards
                .get()
                .map_or(0, |shards| shards.count_for_key(key))
    }

    /// Idle connections parked for `node`, any identity (O(keys)).
    pub fn idle_count_for_node(&self, node: &str) -> usize {
        let prefix = format!("{node}\0");
        self.idle
            .iter()
            .filter(|e| e.key().starts_with(&prefix))
            .map(|e| e.value().len())
            .sum::<usize>()
            + self
                .worker_shards
                .get()
                .map_or(0, |shards| shards.count_where(|k| k.starts_with(&prefix)))
    }

    /// Global ceiling on parked idle connections.
    pub fn max_total_idle(&self) -> usize {
        self.max_total_idle
    }

    /// Number of parked connections dropped by the idle reaper (TTL).
    pub fn reaped(&self) -> u64 {
        self.reaped.load(Ordering::Relaxed)
    }

    /// Number of checkout hits (connections reused rather than dialed fresh).
    pub fn reuses(&self) -> u64 {
        self.reuses.load(Ordering::Relaxed)
    }

    /// Number of successful check-ins.
    pub fn parked(&self) -> u64 {
        self.parked.load(Ordering::Relaxed)
    }

    /// Number of check-ins refused for exceeding the per-key idle cap.
    pub fn over_capacity(&self) -> u64 {
        self.over_capacity.load(Ordering::Relaxed)
    }

    /// Number of stale connections evicted at checkout.
    pub fn stale_evicted(&self) -> u64 {
        self.stale_evicted.load(Ordering::Relaxed)
    }

    /// Count a connection closed at release for outliving the lifetime.
    pub fn note_lifetime_expired(&self) {
        self.lifetime_expired.fetch_add(1, Ordering::Relaxed);
    }

    /// Connections closed for outliving the max lifetime.
    pub fn lifetime_expired(&self) -> u64 {
        self.lifetime_expired.load(Ordering::Relaxed)
    }

    /// Count a request refused at `[pool_mode] acquire_timeout_secs`.
    pub fn note_acquire_timeout(&self) {
        self.acquire_timeouts.fetch_add(1, Ordering::Relaxed);
    }

    /// Requests refused with 53300 at `[pool_mode] acquire_timeout_secs`.
    pub fn acquire_timeouts(&self) -> u64 {
        self.acquire_timeouts.load(Ordering::Relaxed)
    }

    /// Count an unprobed lease replaced after its first write failed.
    pub fn note_stale_lease_redial(&self) {
        self.stale_lease_redials.fetch_add(1, Ordering::Relaxed);
    }

    /// Unprobed leases replaced by a fresh dial.
    pub fn stale_lease_redials(&self) -> u64 {
        self.stale_lease_redials.load(Ordering::Relaxed)
    }

    /// Count an ahead-of-use dial: parked (`true`) or failed.
    pub fn note_topup(&self, parked: bool) {
        if parked {
            self.topped_up.fetch_add(1, Ordering::Relaxed);
        } else {
            self.topup_failures.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Connections opened ahead of use and parked.
    pub fn topped_up(&self) -> u64 {
        self.topped_up.load(Ordering::Relaxed)
    }

    /// Ahead-of-use dials that failed.
    pub fn topup_failures(&self) -> u64 {
        self.topup_failures.load(Ordering::Relaxed)
    }

    /// Count a released connection closed for a session waiting for its
    /// slot.
    pub fn note_handed_over(&self) {
        self.handed_over.fetch_add(1, Ordering::Relaxed);
    }

    /// Released connections closed so that a waiting session got their
    /// node's or tenant's slot.
    pub fn handed_over(&self) -> u64 {
        self.handed_over.load(Ordering::Relaxed)
    }

    /// `true` the first time only: the warning that an identity cannot be
    /// opened ahead of use (the proxy holds no credential for it) is logged
    /// once per process.
    pub fn first_no_credential_warning(&self) -> bool {
        !self
            .no_credential_warned
            .swap(true, std::sync::atomic::Ordering::Relaxed)
    }

    /// Close the longest-parked idle connection to `node` (any identity), to
    /// hand its backend slot to a new connection the backend just refused with
    /// `53300 too_many_connections`. Parked connections hold backend capacity
    /// that is idle by definition, and a pass-through client cannot borrow one
    /// for its own authentication. Returns `false` when nothing to `node` is
    /// parked.
    pub fn evict_one_idle_for_node(&self, node: &str) -> bool {
        let prefix = format!("{}\0", node);
        self.evict_one_where(|key| key.starts_with(&prefix))
    }

    /// Close the longest-parked idle connection of the tenant whose pool keys
    /// end in `suffix` (`TenantPlan::pool_suffix`), to hand its tenant slot
    /// to a new connection of the tenant. `false` when none is parked.
    pub fn evict_one_idle_for_tenant(&self, suffix: &str) -> bool {
        self.evict_one_where(|key| key.ends_with(suffix))
    }

    /// Like [`Self::evict_one_idle_for_node`], but never evicts an idle
    /// connection of `exclude_key` itself (Row 15 handoff acquisition must
    /// reuse racing same-key idle connections instead of closing and redialing).
    pub(crate) fn evict_one_idle_for_node_excluding(&self, node: &str, exclude_key: &str) -> bool {
        let prefix = format!("{}\0", node);
        self.evict_one_where(|key| key != exclude_key && key.starts_with(&prefix))
    }

    /// Like [`Self::evict_one_idle_for_tenant`], but never evicts an idle
    /// connection of `exclude_key` itself.
    pub(crate) fn evict_one_idle_for_tenant_excluding(
        &self,
        suffix: &str,
        exclude_key: &str,
    ) -> bool {
        self.evict_one_where(|key| key != exclude_key && key.ends_with(suffix))
    }

    fn evict_one_where(&self, matches: impl Fn(&str) -> bool) -> bool {
        for mut entry in self.idle.iter_mut() {
            if !matches(entry.key()) || entry.value().is_empty() {
                continue;
            }
            // Oldest first: index 0 was parked earliest (checkin pushes).
            drop(entry.value_mut().remove(0));
            self.total_idle.fetch_sub(1, Ordering::Relaxed);
            self.capacity_evictions.fetch_add(1, Ordering::Relaxed);
            return true;
        }
        if let Some(shards) = self.worker_shards.get() {
            let start = crate::runtime::worker_id().unwrap_or(0);
            if shards.evict_one_where(start, matches) {
                self.total_idle.fetch_sub(1, Ordering::Relaxed);
                self.capacity_evictions.fetch_add(1, Ordering::Relaxed);
                return true;
            }
        }
        false
    }

    /// Close every idle connection parked for `node` (any identity) and
    /// return how many were closed. Used when `node` stops being the write
    /// leader: its HA manager typically restarts a demoted server, so the
    /// parked sockets are likely dead or about to be.
    pub fn evict_idle_for_node(&self, node: &str) -> usize {
        let prefix = format!("{}\0", node);
        let mut closed = 0;
        for mut entry in self.idle.iter_mut() {
            if entry.key().starts_with(&prefix) {
                closed += entry.value().len();
                entry.value_mut().clear();
            }
        }
        if closed > 0 {
            self.total_idle.fetch_sub(closed, Ordering::Relaxed);
        }
        if let Some(shards) = self.worker_shards.get() {
            let shard_closed = shards.evict_all_where(|key| key.starts_with(&prefix));
            if shard_closed > 0 {
                self.total_idle.fetch_sub(shard_closed, Ordering::Relaxed);
                closed += shard_closed;
            }
        }
        closed
    }

    /// Idle connections closed by [`Self::evict_one_idle_for_node`].
    pub fn capacity_evictions(&self) -> u64 {
        self.capacity_evictions.load(Ordering::Relaxed)
    }

    /// Note that a session parked a connection of `key` now: the reaper may
    /// open the identity ahead of use. `make` builds the spec the first time
    /// (the only time the startup packet is built). A full table first drops
    /// its least recently used spec.
    pub fn note_use(&self, key: &str, now: Instant, make: impl FnOnce() -> DialSpec) {
        if let Some(mut spec) = self.specs.get_mut(key) {
            spec.last_used = now;
            return;
        }
        if self.specs.len() >= self.max_total_idle {
            let oldest = self
                .specs
                .iter()
                .min_by_key(|e| e.value().last_used)
                .map(|e| e.key().clone());
            if let Some(oldest) = oldest {
                self.specs.remove(&oldest);
            }
        }
        let mut spec = make();
        spec.last_used = now;
        self.specs.insert(key.to_string(), spec);
    }

    /// Forget the identities no session used within `ttl` (`None`: keep).
    pub fn expire_specs(&self, ttl: Option<Duration>) {
        if let Some(ttl) = ttl {
            self.specs.retain(|_, spec| spec.last_used.elapsed() < ttl);
        }
    }

    /// The identities the reaper may open ahead of use, with their keys.
    pub fn specs(&self) -> Vec<(String, DialSpec)> {
        self.specs
            .iter()
            .filter(|e| !e.value().no_credential)
            .map(|e| (e.key().clone(), e.value().clone()))
            .collect()
    }

    /// The most recently used identity of `node` that may be opened ahead
    /// of use.
    pub fn latest_spec_for(&self, node: &str) -> Option<(String, DialSpec)> {
        self.specs
            .iter()
            .filter(|e| e.value().node == node && !e.value().no_credential)
            .max_by_key(|e| e.value().last_used)
            .map(|e| (e.key().clone(), e.value().clone()))
    }

    /// The backend asked `key`'s identity for a password the proxy does not
    /// hold: it is not opened ahead of use again.
    pub fn mark_no_credential(&self, key: &str) {
        if let Some(mut spec) = self.specs.get_mut(key) {
            spec.no_credential = true;
        }
    }
}

#[cfg(test)]
pub(crate) mod deliver_test_hook {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc;

    use parking_lot::Mutex;

    struct Gate {
        key_contains: String,
        reached: mpsc::SyncSender<()>,
        release: mpsc::Receiver<()>,
    }

    static ARMED: AtomicBool = AtomicBool::new(false);
    static BEFORE_CHECKIN: Mutex<Option<Gate>> = Mutex::new(None);
    static AFTER_CHECKIN: Mutex<Option<Gate>> = Mutex::new(None);

    pub(crate) fn arm_before_checkin(
        key_contains: impl Into<String>,
    ) -> (mpsc::Receiver<()>, mpsc::SyncSender<()>) {
        let (r_tx, r_rx) = mpsc::sync_channel(1);
        let (g_tx, g_rx) = mpsc::sync_channel(1);
        *BEFORE_CHECKIN.lock() = Some(Gate {
            key_contains: key_contains.into(),
            reached: r_tx,
            release: g_rx,
        });
        ARMED.store(true, Ordering::Release);
        (r_rx, g_tx)
    }

    pub(crate) fn arm_after_checkin(
        key_contains: impl Into<String>,
    ) -> (mpsc::Receiver<()>, mpsc::SyncSender<()>) {
        let (r_tx, r_rx) = mpsc::sync_channel(1);
        let (g_tx, g_rx) = mpsc::sync_channel(1);
        *AFTER_CHECKIN.lock() = Some(Gate {
            key_contains: key_contains.into(),
            reached: r_tx,
            release: g_rx,
        });
        ARMED.store(true, Ordering::Release);
        (r_rx, g_tx)
    }

    pub(crate) fn clear() {
        *BEFORE_CHECKIN.lock() = None;
        *AFTER_CHECKIN.lock() = None;
        ARMED.store(false, Ordering::Release);
    }

    fn pause(slot: &Mutex<Option<Gate>>, key: &str) {
        if !ARMED.load(Ordering::Acquire) {
            return;
        }
        let gate = {
            let mut guard = slot.lock();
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
            let _ = g.release.recv();
        }
    }

    pub(crate) fn pause_before_checkin(key: &str) {
        pause(&BEFORE_CHECKIN, key);
    }

    pub(crate) fn pause_after_checkin(key: &str) {
        pause(&AFTER_CHECKIN, key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use tokio::net::TcpListener;

    /// Open a connected TcpStream pair against a throwaway loopback listener so
    /// tests can exercise the pool's bookkeeping with real (live) sockets.
    async fn live_stream(listener: &TcpListener) -> TcpStream {
        let addr = listener.local_addr().unwrap();
        let connect = TcpStream::connect(addr);
        let accept = listener.accept();
        let (client, _server) = tokio::join!(connect, accept);
        // Keep the server side alive by leaking it into a long-lived holder via
        // the caller; here we just return the client side. The accepted half is
        // dropped, which is fine for liveness tests that re-accept per stream.
        client.unwrap()
    }

    /// Both halves of a loopback connection, so the parked side stays alive.
    async fn live_pair(listener: &TcpListener) -> (TcpStream, TcpStream) {
        let addr = listener.local_addr().unwrap();
        let (client, accepted) = tokio::join!(TcpStream::connect(addr), listener.accept());
        (client.unwrap(), accepted.unwrap().0)
    }

    #[tokio::test]
    async fn capacity_eviction_closes_the_oldest_idle_connection_of_that_node_only() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        // Keep the accepted halves open so parked connections stay alive for
        // the checkout probe below.
        let mut server_halves = Vec::new();
        let pool = BackendIdlePool::new(4, 1000);
        let a1 = pool_key("10.0.0.1:5432", "u1", "d");
        let a2 = pool_key("10.0.0.1:5432", "u2", "d");
        // Same host, different port: must not match the node prefix.
        let b = pool_key("10.0.0.1:54320", "u1", "d");
        let mut park = |key: &str, pair: (TcpStream, TcpStream)| {
            let addr = pair.0.local_addr().unwrap();
            server_halves.push(pair.1);
            assert!(pool.checkin(key, pair.0));
            addr
        };
        let first_addr = park(&a1, live_pair(&listener).await);
        park(&a1, live_pair(&listener).await);
        park(&b, live_pair(&listener).await);
        assert_eq!(pool.idle_count(), 3);

        assert!(pool.evict_one_idle_for_node("10.0.0.1:5432"));
        assert_eq!(pool.idle_count(), 2);
        assert_eq!(pool.capacity_evictions(), 1);
        // The oldest one went; the remaining a1 connection is the newer one.
        let left = pool.checkout(&a1).expect("one a1 connection remains");
        assert_ne!(left.local_addr().unwrap(), first_addr);

        // Nothing parked for the node any more (a2 never had one), b untouched.
        assert!(pool.checkout(&a2).is_none());
        assert!(!pool.evict_one_idle_for_node("10.0.0.1:5432"));
        assert!(!pool.evict_one_idle_for_node("10.9.9.9:5432"));
        assert_eq!(pool.idle_count(), 1);
        assert_eq!(pool.capacity_evictions(), 1);
    }

    #[tokio::test]
    async fn leader_move_eviction_closes_every_idle_connection_of_that_node_only() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut server_halves = Vec::new();
        let pool = BackendIdlePool::new(4, 1000);
        let a1 = pool_key("10.0.0.1:5432", "u1", "d");
        let a2 = pool_key("10.0.0.1:5432", "u2", "d");
        // Same host, different port: must not match the node prefix.
        let b = pool_key("10.0.0.1:54320", "u1", "d");
        for key in [&a1, &a1, &a2, &b] {
            let (client, accepted) = live_pair(&listener).await;
            server_halves.push(accepted);
            assert!(pool.checkin(key, client));
        }
        assert_eq!(pool.idle_count(), 4);

        assert_eq!(pool.evict_idle_for_node("10.0.0.1:5432"), 3);
        assert_eq!(pool.idle_count(), 1);
        assert!(pool.checkout(&a1).is_none());
        assert!(pool.checkout(&a2).is_none());
        assert_eq!(pool.evict_idle_for_node("10.0.0.1:5432"), 0);
        assert!(
            pool.checkout(&b).is_some(),
            "other nodes keep their connections"
        );
        assert_eq!(pool.idle_count(), 0);
        assert_eq!(pool.capacity_evictions(), 0, "a separate counter");
    }

    /// H-05: a parked connection keeps its node slot; checkout hands it back
    /// and a refused check-in releases it with the socket.
    #[tokio::test]
    async fn parked_connections_keep_their_node_slot() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let sem = Arc::new(tokio::sync::Semaphore::new(2));
        let pool = BackendIdlePool::new(1, 1000);
        let key = pool_key("db:5432", "u", "d");
        let (c1, _s1) = live_pair(&listener).await;
        let (c2, _s2) = live_pair(&listener).await;

        assert!(pool.checkin_with_slot(&key, c1, Some(sem.clone().try_acquire_owned().unwrap())));
        assert_eq!(
            sem.available_permits(),
            1,
            "the parked connection holds its slot"
        );
        // Per-key cap 1: refused, and its slot goes with the dropped socket.
        assert!(!pool.checkin_with_slot(&key, c2, Some(sem.clone().try_acquire_owned().unwrap())));
        assert_eq!(sem.available_permits(), 1);

        let (_stream, slot) = pool.checkout_with_slot(&key).expect("parked connection");
        assert!(slot.is_some());
        assert_eq!(sem.available_permits(), 1, "still held while in use");
        drop(slot);
        assert_eq!(sem.available_permits(), 2);
    }

    /// ac858d61400b: a parked connection keeps the BackendKeyData of the
    /// backend behind it, so the session that borrows it next can cancel a
    /// statement it abandons there; one parked without a key has none.
    #[tokio::test]
    async fn parked_connections_keep_their_backend_key() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pool = BackendIdlePool::new(4, 1000);
        let key = pool_key("db:5432", "u", "d");
        let (c1, _s1) = live_pair(&listener).await;
        let (c2, _s2) = live_pair(&listener).await;
        let keyed_addr = c1.local_addr().unwrap();
        assert!(pool.checkin_keyed(&key, c1, None, Some((7, 1007))));
        assert!(pool.checkin_with_slot(&key, c2, None));

        // Newest first: the one parked without a key, then the keyed one.
        let (_, _, none) = pool.checkout_keyed(&key).expect("parked");
        assert_eq!(none, None);
        let (stream, _, backend_key) = pool.checkout_keyed(&key).expect("parked");
        assert_eq!(stream.local_addr().unwrap(), keyed_addr);
        assert_eq!(backend_key, Some((7, 1007)));
        assert!(pool.checkout_keyed(&key).is_none());
    }

    #[tokio::test]
    async fn parked_connections_keep_what_is_known_about_their_settings() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pool = BackendIdlePool::new(4, 1000);
        let key = pool_key("db:5432", "u", "d");
        let (c1, _s1) = live_pair(&listener).await;
        let (c2, _s2) = live_pair(&listener).await;
        let proof = SettingsProof {
            namespace: [1; 32],
            startup: [2; 32],
            proven_at: Instant::now(),
        };
        let settings = ParkedSettings {
            baseline: true,
            proof: Some(proof),
            immutable_proof: None,
            guc_digest: [0; 32],
            guc_role: false,
        };
        assert!(pool.checkin_conn_capped(
            &key,
            PooledConn {
                stream: c1,
                slot: None,
                backend_key: Some((3, 4)),
                settings,
                tenant_slot: None,
                opened_at: Instant::now(),
            },
            8,
        ));
        // The keyed API parks with nothing known.
        assert!(pool.checkin_keyed(&key, c2, None, None));

        let plain = pool
            .checkout_conn_with(&key, LeaseOptions::PROBED)
            .expect("parked");
        assert_eq!(plain.settings, ParkedSettings::default());
        assert!(!plain.settings.baseline);
        let proven = pool
            .checkout_conn_with(&key, LeaseOptions::PROBED)
            .expect("parked");
        assert_eq!(proven.settings, settings);
        assert_eq!(proven.backend_key, Some((3, 4)));
        assert_eq!(pool.idle_count(), 0);
    }

    #[test]
    fn pool_key_is_nul_delimited_and_distinct() {
        assert_eq!(pool_key("n", "u", "d"), "n\0u\0d");
        assert_ne!(pool_key("n", "ud", ""), pool_key("n", "u", "d"));
    }

    #[tokio::test]
    async fn checkin_then_checkout_reuses_same_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pool = BackendIdlePool::new(4, 1000);
        let key = pool_key("127.0.0.1:5432", "bench", "benchdb");

        // Park a live connection, then check it back out.
        let s = live_stream(&listener).await;
        let parked_addr = s.local_addr().unwrap();
        assert!(pool.checkin(&key, s));
        assert_eq!(pool.idle_count(), 1);

        let got = pool
            .checkout(&key)
            .expect("a parked connection is reusable");
        assert_eq!(got.local_addr().unwrap(), parked_addr, "same socket reused");
        assert_eq!(pool.reuses(), 1);
        assert_eq!(pool.idle_count(), 0);

        // Empty pool → miss.
        assert!(pool.checkout(&key).is_none());
    }

    #[tokio::test]
    async fn distinct_identities_do_not_share() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pool = BackendIdlePool::new(4, 1000);
        let alice = pool_key("n", "alice", "db");
        let bob = pool_key("n", "bob", "db");

        pool.checkin(&alice, live_stream(&listener).await);
        // Bob must NOT see alice's connection.
        assert!(pool.checkout(&bob).is_none());
        assert!(pool.checkout(&alice).is_some());
    }

    #[tokio::test]
    async fn per_key_cap_sheds_excess() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pool = BackendIdlePool::new(2, 1000);
        let key = pool_key("n", "u", "d");

        assert!(pool.checkin(&key, live_stream(&listener).await));
        assert!(pool.checkin(&key, live_stream(&listener).await));
        // Third exceeds the cap of 2 → refused (and dropped/closed).
        assert!(!pool.checkin(&key, live_stream(&listener).await));
        assert_eq!(pool.over_capacity(), 1);
        assert_eq!(pool.idle_count(), 2);
    }

    #[tokio::test]
    async fn checkout_evicts_a_closed_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pool = BackendIdlePool::new(4, 1000);
        let key = pool_key("n", "u", "d");

        // Park a connection, then close the server side so the parked socket is
        // dead.
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(addr).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        pool.checkin(&key, client);
        drop(server); // peer closes
                      // Give the close a moment to propagate.
        tokio::task::yield_now().await;
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;

        // Checkout must not hand out the dead connection.
        assert!(pool.checkout(&key).is_none());
        assert_eq!(pool.stale_evicted(), 1);
    }

    #[tokio::test]
    async fn global_cap_sheds_across_distinct_identities() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        // Per-key cap is generous (10) but the GLOBAL cap is 2.
        let pool = BackendIdlePool::new(10, 2);
        // Three different identities, one connection each.
        assert!(pool.checkin(&pool_key("n", "a", "d"), live_stream(&listener).await));
        assert!(pool.checkin(&pool_key("n", "b", "d"), live_stream(&listener).await));
        // Third exceeds the global ceiling even though its per-key bucket is empty.
        assert!(!pool.checkin(&pool_key("n", "c", "d"), live_stream(&listener).await));
        assert_eq!(pool.idle_count(), 2);
        assert_eq!(pool.over_capacity(), 1);
    }

    #[tokio::test]
    async fn reaper_drops_aged_idle_connections() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pool = BackendIdlePool::new(4, 100);
        let key = pool_key("n", "u", "d");
        pool.checkin(&key, live_stream(&listener).await);
        assert_eq!(pool.idle_count(), 1);

        // Nothing reaped while within the TTL.
        assert_eq!(pool.reap_idle(std::time::Duration::from_secs(60)), 0);
        assert_eq!(pool.idle_count(), 1);

        // Let it age, then reap with a tiny TTL.
        tokio::time::sleep(std::time::Duration::from_millis(15)).await;
        assert_eq!(pool.reap_idle(std::time::Duration::from_millis(5)), 1);
        assert_eq!(pool.idle_count(), 0);
        assert_eq!(pool.reaped(), 1);
        // A subsequent checkout misses (it was reaped).
        assert!(pool.checkout(&key).is_none());
    }

    #[tokio::test]
    async fn reaper_forgets_the_keys_without_a_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pool = BackendIdlePool::new(4, 100);
        let mut peers = Vec::new();
        for user in ["a", "b", "c"] {
            let (client, peer) = live_pair(&listener).await;
            pool.checkin(&pool_key("n", user, "d"), client);
            peers.push(peer);
        }
        // Taken out by a client: its key is empty, with or without a TTL.
        assert!(pool.checkout(&pool_key("n", "a", "d")).is_some());
        assert_eq!(pool.reap(None, None, 0, None), 0);
        assert_eq!(pool.idle.len(), 2);

        // Closed by the reaper itself.
        tokio::time::sleep(Duration::from_millis(15)).await;
        assert_eq!(pool.reap_idle(Duration::from_millis(5)), 2);
        assert_eq!(pool.idle.len(), 0);

        // The key is usable again.
        let key = pool_key("n", "a", "d");
        pool.checkin(&key, live_stream(&listener).await);
        assert_eq!(pool.idle_count_for(&key), 1);
    }

    /// A parked connection opened `age` ago.
    fn aged(stream: TcpStream, age: Duration) -> PooledConn {
        PooledConn {
            opened_at: Instant::now() - age,
            ..PooledConn::fresh(stream)
        }
    }

    /// W02 max lifetime: a connection past it is never handed out (closed
    /// at checkout), and the reaper closes it even within the idle TTL and
    /// the min_idle floor; younger ones are untouched.
    #[tokio::test]
    async fn lifetime_closes_old_connections_at_checkout_and_in_the_reaper() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pool = BackendIdlePool::new(8, 100);
        let key = pool_key("n", "u", "d");
        let life = Some(Duration::from_secs(60));
        let (old, _s1) = live_pair(&listener).await;
        let (young, _s2) = live_pair(&listener).await;
        let young_addr = young.local_addr().unwrap();
        assert!(pool.checkin_conn_capped(&key, aged(young, Duration::from_secs(1)), 8));
        // Newest last: the old one is handed out first, and refused.
        assert!(pool.checkin_conn_capped(&key, aged(old, Duration::from_secs(120)), 8));
        let got = pool
            .checkout_conn_with(
                &key,
                LeaseOptions {
                    probe: true,
                    max_lifetime: life,
                },
            )
            .expect("the young one");
        assert_eq!(got.stream.local_addr().unwrap(), young_addr);
        assert_eq!(pool.lifetime_expired(), 1);
        assert_eq!(pool.idle_count(), 0);
        // Without a lifetime the same old connection is fine.
        let (old, _s3) = live_pair(&listener).await;
        assert!(pool.checkin_conn_capped(&key, aged(old, Duration::from_secs(120)), 8));
        assert!(pool
            .checkout_conn_with(&key, LeaseOptions::PROBED)
            .is_some());

        // The reaper: the floor keeps idle connections, not old ones.
        let (old, _s4) = live_pair(&listener).await;
        let (young, _s5) = live_pair(&listener).await;
        assert!(pool.checkin_conn_capped(&key, aged(old, Duration::from_secs(120)), 8));
        assert!(pool.checkin_conn_capped(&key, aged(young, Duration::from_secs(1)), 8));
        assert_eq!(pool.reap(Some(Duration::from_secs(600)), life, 2, None), 1);
        assert_eq!(pool.lifetime_expired(), 2);
        assert_eq!(pool.reaped(), 0, "a lifetime close is not an idle reap");
        assert_eq!(pool.idle_count(), 1);
    }

    /// W02 min_idle: the reaper's idle TTL spares the newest `keep_newest`
    /// connections of each key; with no TTL and no lifetime it closes
    /// nothing.
    #[tokio::test]
    async fn reaper_keeps_the_newest_min_idle_of_each_key() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pool = BackendIdlePool::new(8, 100);
        let (a, b) = (pool_key("n", "a", "d"), pool_key("n", "b", "d"));
        let mut halves = Vec::new();
        for key in [&a, &a, &a, &b] {
            let (c, s) = live_pair(&listener).await;
            halves.push(s);
            assert!(pool.checkin(key, c));
        }
        let newest_a = {
            let (c, s) = live_pair(&listener).await;
            halves.push(s);
            let addr = c.local_addr().unwrap();
            assert!(pool.checkin(&a, c));
            addr
        };
        assert_eq!(pool.reap(None, None, 0, None), 0, "nothing to reap by");
        tokio::time::sleep(Duration::from_millis(15)).await;
        assert_eq!(pool.reap(Some(Duration::from_millis(5)), None, 2, None), 2);
        assert_eq!(pool.idle_count_for(&a), 2);
        assert_eq!(pool.idle_count_for(&b), 1);
        assert_eq!(pool.idle_count_for_node("n"), 3);
        assert_eq!(pool.idle_count_for_node("m"), 0);
        let kept = pool.checkout(&a).unwrap();
        assert_eq!(kept.local_addr().unwrap(), newest_a, "the newest stayed");
        // Without a floor the TTL closes the rest.
        assert_eq!(pool.reap(Some(Duration::from_millis(5)), None, 0, None), 2);
        assert_eq!(pool.idle_count(), 0);
    }

    /// W02 min_connections: with a per-node budget the idle TTL closes a
    /// node's connections only while it stays at its floor; a node not
    /// listed has none.
    #[tokio::test]
    async fn reaper_keeps_each_nodes_min_connections() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pool = BackendIdlePool::new(8, 100);
        let mut halves = Vec::new();
        for key in [
            pool_key("n", "a", "d"),
            pool_key("n", "b", "d"),
            pool_key("n", "b", "d"),
            pool_key("m", "a", "d"),
        ] {
            let (c, s) = live_pair(&listener).await;
            halves.push(s);
            assert!(pool.checkin(&key, c));
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
        // `n` may lose one more connection; `m` has no floor.
        let mut closable = std::collections::HashMap::from([("n".to_string(), 1usize)]);
        let ttl = Some(Duration::from_millis(5));
        assert_eq!(pool.reap(ttl, None, 0, Some(&mut closable)), 2);
        assert_eq!(closable["n"], 0);
        assert_eq!(pool.idle_count_for_node("n"), 2);
        assert_eq!(pool.idle_count_for_node("m"), 0);
        assert_eq!(
            pool.reap(ttl, None, 0, Some(&mut closable)),
            0,
            "at the floor"
        );
        assert_eq!(pool.idle_count(), 2);
        assert_eq!(pool.reaped(), 2);
    }

    /// W02 test_on_acquire = false: a checkout without the probe hands out a
    /// connection whose peer closed while it was parked (the probe would have
    /// dropped it).
    #[tokio::test]
    async fn an_unprobed_checkout_skips_the_liveness_probe() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pool = BackendIdlePool::new(4, 100);
        let key = pool_key("n", "u", "d");
        for probe in [true, false] {
            let (client, server) = live_pair(&listener).await;
            assert!(pool.checkin(&key, client));
            drop(server);
            tokio::time::sleep(Duration::from_millis(20)).await;
            let got = pool.checkout_conn_with(
                &key,
                LeaseOptions {
                    probe,
                    max_lifetime: None,
                },
            );
            assert_eq!(got.is_some(), !probe, "probe = {probe}");
        }
        assert_eq!(pool.stale_evicted(), 1);
    }

    /// A per-key idle cap below the global one (a tenant's `pool_max_idle`),
    /// and the eviction of one idle connection of a tenant by its key
    /// suffix.
    #[tokio::test]
    async fn per_key_idle_caps_and_tenant_eviction() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pool = BackendIdlePool::new(10, 100);
        let tenant = format!("{}\0t=acme", pool_key("n", "u", "d"));
        let other = pool_key("n", "u", "d");
        let mut halves = Vec::new();
        for expect in [true, true, false] {
            let (c, s) = live_pair(&listener).await;
            halves.push(s);
            assert_eq!(
                pool.checkin_conn_capped(&tenant, PooledConn::fresh(c), 2),
                expect
            );
        }
        let (c, s) = live_pair(&listener).await;
        halves.push(s);
        assert!(pool.checkin_conn_capped(&other, PooledConn::fresh(c), 10));
        assert_eq!(pool.over_capacity(), 1);
        assert!(pool.evict_one_idle_for_tenant("\0t=acme"));
        assert_eq!(pool.idle_count_for(&tenant), 1);
        assert_eq!(pool.idle_count_for(&other), 1, "other keys untouched");
        assert!(pool.evict_one_idle_for_tenant("\0t=acme"));
        assert!(!pool.evict_one_idle_for_tenant("\0t=acme"));
        assert!(!pool.evict_one_idle_for_tenant("\0t=globex"));
    }

    fn spec(node: &str) -> DialSpec {
        DialSpec {
            node: node.to_string(),
            startup: Arc::from(&b"startup"[..]),
            user: "u".to_string(),
            tenant_pool: None,
            max_idle: 4,
            last_used: Instant::now(),
            no_credential: false,
        }
    }

    /// The top-up specs: recorded once per key (later uses only refresh
    /// it), the newest per node found, expired after the TTL, never offered
    /// once marked as needing a credential, and bounded by the global idle
    /// cap.
    #[test]
    fn dial_specs_are_recorded_once_refreshed_and_expired() {
        let pool = BackendIdlePool::new(4, 2);
        let t0 = Instant::now() - Duration::from_secs(10);
        let mut built = 0;
        pool.note_use("a", t0, || {
            built += 1;
            spec("n1")
        });
        pool.note_use("a", Instant::now(), || {
            built += 1;
            spec("n1")
        });
        assert_eq!(built, 1, "the startup packet is built once");
        pool.note_use("b", t0, || spec("n1"));
        assert_eq!(pool.latest_spec_for("n1").unwrap().0, "a");
        assert!(pool.latest_spec_for("n2").is_none());
        // The table is full (2 = max_total_idle): the least recent goes.
        pool.note_use("c", Instant::now(), || spec("n2"));
        let mut keys: Vec<String> = pool.specs().into_iter().map(|(k, _)| k).collect();
        keys.sort();
        assert_eq!(keys, ["a", "c"]);
        pool.mark_no_credential("a");
        assert!(pool.latest_spec_for("n1").is_none());
        assert_eq!(pool.specs().len(), 1);
        pool.note_use("old", t0, || spec("n3"));
        pool.expire_specs(Some(Duration::from_secs(5)));
        assert!(pool.latest_spec_for("n3").is_none());
        assert!(pool.latest_spec_for("n2").is_some());
        pool.expire_specs(None);
        assert!(pool.latest_spec_for("n2").is_some());
    }

    #[tokio::test]
    async fn tpc_worker_shard_evicts_across_workers_and_frees_node_slot() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let sem = Arc::new(tokio::sync::Semaphore::new(2));
        let pool = BackendIdlePool::new(8, 1000);
        pool.shard_by_worker(4);
        let key_a = pool_key("10.0.0.1:5432", "u", "d");
        let key_b = pool_key("10.0.0.2:5432", "u", "d");
        let mut server_halves = Vec::new();

        {
            let _w0 = crate::runtime::enter_worker_context(0, 4);
            let (c1, s1) = live_pair(&listener).await;
            let (c2, s2) = live_pair(&listener).await;
            server_halves.push(s1);
            server_halves.push(s2);
            assert!(pool.checkin_with_slot(
                &key_a,
                c1,
                Some(sem.clone().try_acquire_owned().unwrap())
            ));
            assert!(pool.checkin_with_slot(&key_b, c2, None));
        }

        assert_eq!(pool.idle_count(), 2);
        assert_eq!(pool.idle_count_for(&key_a), 1);
        assert_eq!(pool.idle_count_for_node("10.0.0.1:5432"), 1);
        assert_eq!(sem.available_permits(), 1);

        // Worker 1 can evict a parked slot from Worker 0 when NodeSlots fills.
        {
            let _w1 = crate::runtime::enter_worker_context(1, 4);
            assert!(pool.evict_one_idle_for_node("10.0.0.1:5432"));
        }

        assert_eq!(pool.idle_count(), 1);
        assert_eq!(pool.idle_count_for_node("10.0.0.1:5432"), 0);
        assert_eq!(pool.capacity_evictions(), 1);
        assert_eq!(sem.available_permits(), 2);

        // Off-worker calls (e.g., health failover) also evict across shards.
        assert_eq!(pool.evict_idle_for_node("10.0.0.2:5432"), 1);
        assert_eq!(pool.idle_count(), 0);
    }

    #[tokio::test]
    async fn evict_one_idle_excluding_skips_same_key_unsharded_and_sharded() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut server_halves = Vec::new();
        for sharded in [false, true] {
            let pool = BackendIdlePool::new(8, 1000);
            if sharded {
                pool.shard_by_worker(4);
            }
            let key_a = format!("{}\0t=acme", pool_key("10.0.0.1:5432", "alice", "appdb"));
            let key_b = format!("{}\0t=acme", pool_key("10.0.0.1:5432", "bob", "appdb"));
            let key_c = format!("{}\0t=other", pool_key("10.0.0.1:5432", "carol", "appdb"));

            let (c1, s1) = live_pair(&listener).await;
            let (c2, s2) = live_pair(&listener).await;
            let (c3, s3) = live_pair(&listener).await;
            server_halves.extend([s1, s2, s3]);

            if sharded {
                let _w0 = crate::runtime::enter_worker_context(0, 4);
                assert!(pool.checkin(&key_a, c1));
            } else {
                assert!(pool.checkin(&key_a, c1));
            }
            assert!(!pool.evict_one_idle_for_node_excluding("10.0.0.1:5432", &key_a));
            assert!(!pool.evict_one_idle_for_tenant_excluding("\0t=acme", &key_a));
            assert_eq!(pool.idle_count_for(&key_a), 1);

            if sharded {
                let _w1 = crate::runtime::enter_worker_context(1, 4);
                assert!(pool.checkin(&key_b, c2));
                assert!(pool.checkin(&key_c, c3));
            } else {
                assert!(pool.checkin(&key_b, c2));
                assert!(pool.checkin(&key_c, c3));
            }
            assert!(pool.evict_one_idle_for_tenant_excluding("\0t=acme", &key_a));
            assert_eq!(pool.idle_count_for(&key_a), 1);
            assert_eq!(pool.idle_count_for(&key_b), 0);
            assert_eq!(pool.idle_count_for(&key_c), 1);

            assert!(pool.evict_one_idle_for_node_excluding("10.0.0.1:5432", &key_a));
            assert_eq!(pool.idle_count_for(&key_a), 1);
            assert_eq!(pool.idle_count_for(&key_c), 0);

            assert!(!pool.evict_one_idle_for_node_excluding("10.0.0.1:5432", &key_a));
            assert_eq!(pool.idle_count(), 1);
        }
    }

    /// What a worker of a four-worker `thread_per_core` server does with the
    /// pool, on a thread and an event loop of its own as there.
    fn on_worker<T: Send>(id: usize, work: impl FnOnce() -> T + Send) -> T {
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                let _entered = rt.enter();
                let _worker = crate::runtime::enter_worker_context(id, 4);
                work()
            });
            worker.join().unwrap()
        })
    }

    /// A connected pair whose client half belongs to the current event loop,
    /// and the server half as a plain socket the test keeps.
    fn sharded_conn(listener: &std::net::TcpListener) -> (TcpStream, std::net::TcpStream) {
        let client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        client.set_nonblocking(true).unwrap();
        let (server, _) = listener.accept().unwrap();
        // A test whose client half never writes fails instead of waiting.
        server
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        (TcpStream::from_std(client).unwrap(), server)
    }

    /// A worker without an idle connection of the identity leases the one
    /// another worker parked, and it works on the borrower's event loop. A
    /// connection the proxy cannot open again (pass-through authentication)
    /// must not be out of reach of the clients of other workers.
    #[test]
    fn a_worker_leases_what_another_worker_parked() {
        use std::io::{Read, Write};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let pool = BackendIdlePool::new(8, 100);
        pool.shard_by_worker(4);
        let key = pool_key("n", "u", "d");

        let home = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut server = {
            let _entered = home.enter();
            let _worker = crate::runtime::enter_worker_context(3, 4);
            let (client, server) = sharded_conn(&listener);
            assert!(pool.checkin(&key, client));
            server
        };

        std::thread::scope(|scope| {
            let borrower = scope.spawn(|| {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(async {
                    let _worker = crate::runtime::enter_worker_context(1, 4);
                    let mut conn = pool.checkout(&key).expect("parked by worker 3");
                    assert!(pool.checkout(&key).is_none(), "handed out once");
                    // The home loop is not running: it cannot be what wakes this.
                    conn.write_all(b"ping").await.unwrap();
                    let mut reply = [0u8; 4];
                    conn.read_exact(&mut reply).await.unwrap();
                    reply
                })
            });
            let mut request = [0u8; 4];
            server.read_exact(&mut request).unwrap();
            assert_eq!(&request, b"ping");
            server.write_all(b"pong").unwrap();
            assert_eq!(&borrower.join().unwrap(), b"pong");
        });
        assert_eq!(pool.idle_count(), 0);
        assert_eq!(pool.reuses(), 1);
    }

    /// The idle cap of an identity is one for the pool, not one per worker,
    /// and a worker leases its own newest connection first.
    #[test]
    fn the_idle_cap_counts_the_connections_of_all_workers() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let pool = BackendIdlePool::new(3, 100);
        pool.shard_by_worker(4);
        let key = pool_key("n", "u", "d");
        let mut servers = Vec::new();
        let mut parked = Vec::new();
        for worker in [0, 1, 2, 3, 0] {
            let (kept, local, server) = on_worker(worker, || {
                let (client, server) = sharded_conn(&listener);
                let local = client.local_addr().unwrap();
                (pool.checkin(&key, client), local, server)
            });
            servers.push(server);
            parked.push((worker, kept, local));
        }
        let kept: Vec<bool> = parked.iter().map(|(_, kept, _)| *kept).collect();
        assert_eq!(kept, [true, true, true, false, false]);
        assert_eq!(pool.idle_count(), 3);
        assert_eq!(pool.idle_count_for(&key), 3);

        // Every worker parks by turns; each is given its own back first.
        let own = on_worker(2, || pool.checkout(&key).unwrap().local_addr().unwrap());
        assert_eq!(own, parked[2].2);
        assert_eq!(pool.idle_count_for(&key), 2);
        // A place is free again, whichever worker wants it.
        let again = on_worker(3, || {
            let (client, server) = sharded_conn(&listener);
            (pool.checkin(&key, client), server)
        });
        assert!(again.0);
        assert_eq!(pool.idle_count_for(&key), 3);
    }

    /// The idle reaper's rules hold over all shards together: the newest
    /// `keep_newest` of an identity stay wherever they are parked, and a node
    /// loses connections only down to its floor.
    #[test]
    fn the_reaper_applies_its_floors_over_all_workers() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let pool = BackendIdlePool::new(8, 100);
        pool.shard_by_worker(4);
        let key = pool_key("n", "u", "d");
        let mut servers = Vec::new();
        for worker in 0..4 {
            servers.push(on_worker(worker, || {
                let (client, server) = sharded_conn(&listener);
                assert!(pool.checkin(&key, client));
                server
            }));
        }
        std::thread::sleep(Duration::from_millis(15));
        let ttl = Some(Duration::from_millis(5));
        assert_eq!(pool.reap(ttl, None, 2, None), 2, "keeps the newest two");
        assert_eq!(pool.idle_count_for(&key), 2);

        let mut closable = std::collections::HashMap::from([("n".to_string(), 1usize)]);
        assert_eq!(pool.reap(ttl, None, 0, Some(&mut closable)), 1);
        assert_eq!(
            pool.reap(ttl, None, 0, Some(&mut closable)),
            0,
            "at the floor"
        );
        assert_eq!(pool.idle_count_for_node("n"), 1);
        // The lifetime limit closes it nevertheless.
        assert_eq!(pool.reap(None, Some(Duration::from_millis(1)), 1, None), 1);
        assert_eq!(pool.idle_count(), 0);
        assert_eq!(pool.reaped(), 3);
        assert_eq!(pool.lifetime_expired(), 1);
    }

    /// A connection the peer closed while another worker had it parked is
    /// dropped, not moved to the borrower and handed out: also when that
    /// worker is busy and its event loop does not know of the close yet.
    #[test]
    fn a_dead_connection_of_another_worker_is_not_handed_out() {
        for home_turns in [true, false] {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let pool = BackendIdlePool::new(8, 100);
            pool.shard_by_worker(4);
            let key = pool_key("n", "u", "d");
            let home = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let server = home.block_on(async {
                let _worker = crate::runtime::enter_worker_context(0, 4);
                let (client, server) = sharded_conn(&listener);
                assert!(pool.checkin(&key, client));
                server
            });
            drop(server);
            if home_turns {
                home.block_on(async { tokio::time::sleep(Duration::from_millis(20)).await });
            }
            assert!(
                on_worker(1, || pool.checkout(&key).is_none()),
                "{home_turns}"
            );
            assert_eq!(pool.stale_evicted(), 1);
            assert_eq!(pool.idle_count(), 0);
            assert_eq!(pool.idle_count_for(&key), 0);
        }
    }

    /// With multiplexed settings the connection that already has the
    /// session's settings is leased, also when another worker parked it; only
    /// when no worker has one does the session get another connection.
    #[test]
    fn matching_settings_are_looked_for_in_every_shard() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let pool = BackendIdlePool::new(8, 100);
        pool.shard_by_worker(4);
        let key = pool_key("n", "u", "d");
        let _servers: Vec<_> = [(0, 1), (2, 2)]
            .into_iter()
            .map(|(worker, digest)| {
                on_worker(worker, || {
                    let (stream, server) = sharded_conn(&listener);
                    let conn = PooledConn {
                        stream,
                        slot: None,
                        backend_key: None,
                        settings: ParkedSettings {
                            guc_digest: [digest; 32],
                            ..ParkedSettings::default()
                        },
                        tenant_slot: None,
                        opened_at: Instant::now(),
                    };
                    assert!(pool.checkin_conn_capped(&key, conn, 8));
                    server
                })
            })
            .collect();
        let lease = |digest: u8| {
            on_worker(0, || {
                pool.checkout_backend_matching(&key, LeaseOptions::PROBED, [digest; 32])
                    .map(|conn| conn.settings.guc_digest[0])
            })
        };
        assert_eq!(lease(2), Some(2), "not the worker's own");
        assert_eq!(lease(3), Some(1), "none matches");
        assert_eq!(lease(1), None);
    }

    /// A worker that exits closes what it parked, and only that.
    #[test]
    fn an_exiting_worker_closes_only_its_own_connections() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let pool = BackendIdlePool::new(8, 100);
        pool.shard_by_worker(4);
        let key = pool_key("n", "u", "d");
        let _servers: Vec<_> = [0, 0, 1]
            .into_iter()
            .map(|worker| {
                on_worker(worker, || {
                    let (client, server) = sharded_conn(&listener);
                    assert!(pool.checkin(&key, client));
                    server
                })
            })
            .collect();
        assert_eq!(pool.drain_worker(0), 2);
        assert_eq!(pool.idle_count(), 1);
        assert_eq!(pool.idle_count_for(&key), 1);
        assert_eq!(pool.drain_worker(0), 0);
    }
}
