use super::*;

/// Cached journal source identity and backend [`crate::NodeId`], refreshed
/// only when startup identity inputs are invalidated or the current node changes.
pub(super) struct CachedJournalIdentity {
    pub(super) source: crate::transaction_journal::SourceIdentity,
    pub(super) node_id: crate::NodeId,
}

impl Default for CachedJournalIdentity {
    fn default() -> Self {
        Self {
            source: crate::transaction_journal::SourceIdentity::default(),
            node_id: crate::journal_capture::node_id_for_backend(""),
        }
    }
}

/// Client session
pub struct ClientSession {
    /// Session ID
    pub id: Uuid,
    /// Client address
    pub client_addr: SocketAddr,
    /// `client_addr.ip()` rendered once at session creation. Formatting an
    /// `IpAddr` allocates; the analytics path needed it on EVERY query.
    pub client_ip_str: String,
    /// `id` rendered once at session creation. Formatting a `Uuid` allocates
    /// and hex-encodes 16 bytes; same reason as `client_ip_str`.
    pub session_id_str: String,
    /// Current backend node
    pub current_node: RwLock<Option<String>>,
    /// Fast, lock-free "in a transaction" flag — the single per-query hot-path
    /// read/write of transaction state. Written from the ReadyForQuery status
    /// byte at each response boundary; read by pool-release, read-node
    /// selection, and cache-eligibility checks. This is authoritative on the
    /// data path; `tx_state` (below) retains the richer structure for TR/replay
    /// consumers but is no longer touched per query, so the relay pays no
    /// `RwLock` acquisition just to test in-transaction.
    pub in_transaction: std::sync::atomic::AtomicBool,
    /// Set while the session is mid-COPY (the backend sent CopyInResponse /
    /// CopyBothResponse and is awaiting CopyData from the client). A COPY is
    /// NOT a clean transaction boundary even though no ReadyForQuery has been
    /// seen yet, so Transaction/Statement pool release must be suppressed while
    /// it is set — otherwise the connection would be reset (`DISCARD ALL`) and
    /// parked in the middle of a copy, aborting it and hanging the client.
    /// Cleared once the COPY drains to ReadyForQuery, and at any
    /// ReadyForQuery the backend relays (one that ended copy-in at a message
    /// other than CopyData/CopyDone/CopyFail: `note_copy_left`).
    pub copy_in_progress: std::sync::atomic::AtomicBool,
    /// Status byte of the most recent `ReadyForQuery` relayed to the client
    /// (`b'I'` idle, `b'T'` in transaction, `b'E'` failed transaction).
    /// Written alongside `in_transaction`; read by the in-session TR
    /// bookkeeping to detect the Idle→InTx transition and a failed
    /// transaction (which is never replayable).
    pub last_rfq_status: std::sync::atomic::AtomicU8,
    /// Whether the most recent fully-relayed response carried an
    /// `ErrorResponse` frame. Lets the TR bookkeeping skip recording a
    /// `SET` that the backend rejected.
    pub last_response_error: std::sync::atomic::AtomicBool,
    /// The current request's statements that completed (CommandComplete,
    /// EmptyQueryResponse, PortalSuspended) across every response relayed
    /// for it, Flush output included; whether any of those carried an
    /// ErrorResponse; and whether the tally is whole (no fault interrupted
    /// the request). Settings tracking places a failure with it. Reset when a
    /// request starts and when it ends.
    pub cycle_completions: std::sync::atomic::AtomicU32,
    pub cycle_errored: std::sync::atomic::AtomicBool,
    pub cycle_counted: std::sync::atomic::AtomicBool,
    /// TR-06 observation digest of the most recent fully-relayed response
    /// (RowDescription/DataRow/CommandComplete/EmptyQueryResponse frames),
    /// `0` = none computed. Hashed only while inside an explicit transaction
    /// under a recording `tr_mode`, so the autocommit hot path pays nothing.
    pub last_response_digest: std::sync::atomic::AtomicU64,
    /// The most recent response has no verifiable observation (it exceeded
    /// `tr_max_observation_bytes`, or a transaction is open whose `BEGIN` it
    /// did not show), so its transaction must not be replayed.
    pub last_response_unverifiable: std::sync::atomic::AtomicBool,
    /// TR-06: the results shown so far of a request that has not ended (the
    /// output of its Flushes). The response that ends it continues this.
    pub(super) early_observation: std::sync::Mutex<Option<super::tr_policy::Observation>>,
    /// Set by the forward path when the statement it just sent was
    /// transformed on the way to the backend (query-rewrite rule fired,
    /// tenant filter injected): the client text the TR bookkeeping records is
    /// then NOT what executed, so the enclosing transaction must not be
    /// blindly replayed. Consumed (swapped to false) by the recorder.
    pub tr_replay_tainted: std::sync::atomic::AtomicBool,
    /// Secret the proxy may use to authenticate its OWN backend connections
    /// for this session (SCRAM-SHA-256 / MD5 / cleartext challenges on a
    /// redial, route switch or in-session failover). Populated only when the
    /// proxy is the auth boundary (`[auth] mode = "scram"`) and the user's
    /// `auth_file` entry is plaintext. `None` in pass-through mode: the
    /// proxy never sees the client's password there, so a fresh connection
    /// can only be opened to a backend that does not challenge (trust).
    pub backend_credential: RwLock<Option<String>>,
    /// Tables written earlier in the CURRENT explicit transaction, so the
    /// query cache can re-invalidate them when the backend reports the commit
    /// (C-02): a reader may refill an entry between the write statement's
    /// response and the commit, and only a commit-time pass closes that
    /// window. Driven by the journal capture's ops on both protocols; cleared
    /// on rollback and at session end.
    #[cfg(feature = "query-cache")]
    pub(crate) tx_cache_stage: std::sync::Mutex<TxCacheStage>,
    /// The simple-query string in flight may run a statement the journal
    /// capture does not see (a `;` in its backend-ambiguous rest,
    /// `sql_text::ambiguous_rest`): the next `ReadyForQuery` invalidates every
    /// cached result before it reaches the client (C-02), and inside a
    /// transaction the commit does again.
    #[cfg(feature = "query-cache")]
    pub(crate) cache_unseen_write: std::sync::atomic::AtomicBool,
    /// Fail-closed result-cache eligibility mirror (fast lock-free read of
    /// [`Self::lease_cache`]'s non-transaction taint state).
    #[cfg(feature = "query-cache")]
    pub(crate) cache_ineligible: std::sync::atomic::AtomicBool,
    /// Per-lease result-cache eligibility and verified-scope state (`Row 17`).
    #[cfg(feature = "query-cache")]
    pub(crate) lease_cache: parking_lot::Mutex<SessionLeaseCache>,
    /// Set when the statement in flight is a `RESET ALL`/`DISCARD ALL`/
    /// `RESET ROLE`/`COMMIT`/`ROLLBACK` whose clearing effect on
    /// [`Self::lease_cache`] applies only if the backend succeeds.
    #[cfg(feature = "query-cache")]
    pub(crate) lease_pending_clear: std::sync::atomic::AtomicBool,
    /// ParameterStatus messages relayed to this session so far: a reused
    /// settings proof ([`CacheScopeMemo`]) is valid only while none arrived.
    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    pub(crate) parameter_changes: std::sync::atomic::AtomicU64,
    /// Complete startup identity, initialized once before the first lookup.
    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    pub(crate) cache_startup_namespace: std::sync::OnceLock<[u8; 32]>,
    /// Kinds of state ([`super::session_bound`]) the session holds on its
    /// backend connection, refreshed before each request: a branch move
    /// (which gives the session a connection to another database) is refused
    /// while any is held.
    pub(crate) branch_blockers: std::sync::atomic::AtomicU8,
    /// The database the session started on, recorded at its first branch
    /// move: `branch=` with no name moves it back there, and a Nano branch
    /// is named after its base.
    pub(crate) branch_home: std::sync::OnceLock<String>,
    /// Last effective scope used by this client's raw-SQL L1 cache.
    #[cfg(feature = "query-cache")]
    pub(crate) cache_effective_namespace: std::sync::Mutex<Option<[u8; 32]>>,
    /// Journal metadata already relayed by a Flush or COPY yield; never rows.
    pub(crate) journal_response_prefix:
        std::sync::Mutex<Option<(crate::journal_capture::ResponseOutcome, usize)>>,
    pub(crate) journal_response_pending: std::sync::atomic::AtomicBool,
    /// TR-07 recovery-journal capture: the per-session state machine that
    /// turns registered statements + observed backend responses into
    /// committed transactions (`journal_capture`). Locked briefly on the
    /// forward path (register) and at each response boundary (observe).
    pub journal: std::sync::Mutex<crate::journal_capture::SessionCapture>,
    /// Set by the forward path when the current cycle registered a statement
    /// whose outcome the relay must collect (writes / COPY / control). Reads
    /// never arm it, so an autocommit read pays no capture work in the relay.
    pub journal_armed: std::sync::atomic::AtomicBool,
    /// Whether `journal` may hold per-cycle state (`pending`, `execs`, or
    /// raw-prepared tracking) requiring `begin_cycle()` before the next cycle.
    pub(super) journal_cycle_dirty: std::sync::atomic::AtomicBool,
    /// Mirror of "the capture is inside an explicit transaction": with it
    /// clear and the response idle, the relay skips the capture mutex.
    pub journal_open: std::sync::atomic::AtomicBool,
    /// Rich transaction state (tx id, statement log, savepoints) for
    /// Transaction-Replay/library consumers. Only touched on the per-query
    /// path while the session is inside an explicit transaction AND
    /// `tr_mode` is `select`/`transaction` (the statement log is the replay
    /// source for in-session failover) — see `in_transaction` above.
    pub tx_state: RwLock<TransactionState>,
    /// Session variables
    pub variables: RwLock<HashMap<String, String>>,
    /// Cached `\0<user>\0<database>[\0<settings:016x>]` suffix computed once
    /// at startup so warm pooled checkouts and releases avoid locking
    /// `variables` or allocating a pool-key `String`. Valid whenever
    /// `branch_home.get().is_none()`.
    #[cfg(feature = "pool-modes")]
    pub(crate) startup_pool_suffix: std::sync::OnceLock<String>,
    /// Effective per-session `[pool_mode]` reset policy bits resolved once at
    /// startup (and refreshed on branch moves): `bit 0` = `reset_on_owner_change`,
    /// `bit 1` = `skip_clean_reset`. Defaults to `0` (fail-closed: unconditional
    /// `DISCARD ALL`).
    #[cfg(feature = "pool-modes")]
    pub(crate) reset_policy: std::sync::atomic::AtomicU8,
    /// Created at
    pub created_at: chrono::DateTime<chrono::Utc>,
    /// TR mode for this session
    pub tr_mode: TrMode,
    /// Wall-clock instant of this session's most recent write, for
    /// read-your-writes routing: reads within the configured window after a
    /// write are pinned to the primary so the client observes its own writes
    /// despite replica lag.
    #[cfg(feature = "lag-routing")]
    pub last_write_at: RwLock<Option<std::time::Instant>>,
    /// Client ID for pool-modes lease tracking
    #[cfg(feature = "pool-modes")]
    pub pool_client_id: ClientId,
    /// Identity returned by an `Authenticate` plugin, if any. Downstream
    /// plugins (masking, residency routing, cost governor) read this to
    /// gate per-user policy. `None` when no plugin ran or every plugin
    /// deferred to the default auth flow.
    #[cfg(feature = "wasm-plugins")]
    pub plugin_identity: RwLock<Option<Identity>>,
    /// What every plugin hook call of this session carries in its
    /// `hook_context` (identity, database, branch, attributes), built once
    /// after authentication ([`ProxyServer::plugin_session_context`]).
    #[cfg(feature = "wasm-plugins")]
    pub plugin_context: std::sync::OnceLock<crate::plugins::HookContext>,
    /// Sticky edge-cache ineligibility: set once the session executes any
    /// statement that alters execution context (SET/SET ROLE/search_path,
    /// temp tables, ...). The shared edge cache keys on (fingerprint,
    /// params, db/user, startup vars) — it cannot see session-local GUC
    /// state, so a session that mutates it must never read from or store
    /// into the shared cache again (cross-session wrong-rows otherwise).
    #[cfg(feature = "edge-proxy")]
    pub edge_ineligible: std::sync::atomic::AtomicBool,
    /// Tables of an in-flight `COPY ... FROM` awaiting its CopyDone drain.
    /// COPY rows become visible at drain time, so the edge invalidation is
    /// deferred until then (never held across an await).
    #[cfg(feature = "edge-proxy")]
    pub pending_edge_copy_tables: std::sync::Mutex<Option<Vec<String>>>,
    /// Rate-limit bucket key for this session, resolved once and reused.
    /// The keying dimension (`[rate_limit] key_by`) is fixed for the life of a
    /// connection, and so are the startup parameters it reads (`user`,
    /// `database`), so the gate no longer rebuilds the key — nor takes the
    /// `variables` lock, nor re-renders the metrics key string — per query.
    /// Populated lazily on the first gated query, once the startup parameters
    /// are present; see `ProxyServer::rate_limit_key`.
    #[cfg(feature = "rate-limiting")]
    pub rate_limit_key: std::sync::OnceLock<crate::rate_limit::CachedLimiterKey>,
    /// The in-flight slot (`[rate_limit] max_concurrent`) of the request this
    /// session is running. Taken at the request boundary by
    /// `ProxyServer::rate_limit_check`; returned when the client loop finds
    /// the session idle again (its request's ReadyForQuery relayed, or none
    /// in flight), and when the session ends.
    #[cfg(feature = "rate-limiting")]
    pub(crate) rate_permit: parking_lot::Mutex<Option<crate::rate_limit::BucketPermit>>,
    /// Whether `rate_permit` holds a permit. Only the task serving the
    /// session stores and takes the permit, so the per-request release reads
    /// this flag and leaves the lock alone when there is nothing to give back
    /// (always, without `[rate_limit] max_concurrent`).
    #[cfg(feature = "rate-limiting")]
    pub(crate) rate_permit_held: std::sync::atomic::AtomicBool,
    /// The journal's source identity of this session, resolved once and
    /// reused by every journaled cycle. User, database, tenant and client
    /// address are fixed after startup; only `backend` follows the session's
    /// current node, and `ProxyServer::journal_source_with_node` refreshes it
    /// (and the cached `NodeId`) in place.
    pub(super) journal_identity: parking_lot::Mutex<CachedJournalIdentity>,
    /// Bumped whenever an input of `journal_identity` other than the current
    /// node changes ([`ClientSession::invalidate_journal_identity`]).
    pub(super) journal_identity_generation: std::sync::atomic::AtomicU64,
    /// The generation `journal_identity` was resolved at; 0 before the first.
    pub(super) journal_identity_resolved: std::sync::atomic::AtomicU64,
    /// The node slot (H-05) of the backend connection opened during startup,
    /// handed to that connection's `BackendConn` once the session starts.
    pub(crate) startup_slot: parking_lot::Mutex<crate::node_slots::Slot>,
    /// W07: the known tenant the startup packet named, pinned at admission:
    /// its isolation, pool and caps apply for the session's life, whatever
    /// its startup parameters are rewritten to. Unset for a session of no
    /// known tenant (and without `[multi_tenancy] enabled`).
    pub(crate) tenant: std::sync::OnceLock<Arc<crate::tenant_slots::TenantPlan>>,
    /// W07: the startup connection's slot under its tenant's
    /// `pool_max_connections`, taken at admission and handed to that
    /// connection's `BackendConn` once the session starts.
    pub(crate) startup_tenant_slot: parking_lot::Mutex<crate::node_slots::Slot>,
    /// Post-auth per-tenant client-cap permit (`max_clients_per_tenant`) held for session lifetime.
    pub(crate) tenant_client_slot: parking_lot::Mutex<Option<tokio::sync::OwnedSemaphorePermit>>,
    /// Verified principal when `[auth]` is an identity mode (`jwt`, `oauth`, `api_key`, `ldap`, `cert`).
    #[cfg(feature = "auth-proxy")]
    pub(crate) auth_identity: std::sync::OnceLock<Arc<crate::auth::Identity>>,
    /// W02: a connection leased from the pool without its liveness probe
    /// (`[pool] test_on_acquire = false`) refused the first write of a
    /// request, which therefore reached no backend: the forward path dials
    /// a fresh connection and sends the request once more.
    #[cfg(feature = "pool-modes")]
    pub(crate) stale_lease: std::sync::atomic::AtomicBool,
    /// W02: the next connection this session opens is dialed fresh, never
    /// leased from the pool (set for the one retry after a stale lease).
    #[cfg(feature = "pool-modes")]
    pub(crate) fresh_dial: std::sync::atomic::AtomicBool,
    /// W02 (`[pool_mode] prepared_statement_mode = "track"`): the statements
    /// the session prepared with SQL `PREPARE`, prepared again on a pooled
    /// connection that lacks one before a statement uses it.
    pub(crate) sql_prepared: parking_lot::Mutex<super::sql_prepared::SqlPrepared>,
    /// `sql_prepared` holds a statement: lets the request path skip it
    /// without the lock.
    pub(crate) sql_prepared_live: std::sync::atomic::AtomicBool,
    /// The session's reads stay on its home node (the primary) from now on:
    /// it created state that only that connection holds (temp tables,
    /// cursors, SQL `PREPARE`, `LISTEN`, untracked GUC changes), or mirroring
    /// its tracked `SET`s onto a standby failed. Only consulted while
    /// `[load_balancer]` offloads reads.
    pub(crate) reads_pinned: std::sync::atomic::AtomicBool,
    /// The standby the session's offloaded reads last ran on. Reads keep
    /// using it while it stays eligible, so one session does not read from
    /// standbys at different replay positions in turn.
    pub(crate) read_node: parking_lot::Mutex<Option<String>>,
    /// When the session last sent a write (or `SET`, or transaction end)
    /// while reads are offloaded: `[load_balancer] read_your_writes_ms`
    /// keeps its reads on the primary for that long afterwards.
    pub(crate) last_write: parking_lot::Mutex<Option<std::time::Instant>>,
    /// ac858d61400b: the session's tenant request budgets, set once at
    /// admission and only for a tenant with one. Its Drop returns the replay
    /// bytes still charged.
    pub(crate) tenant_charge: std::sync::OnceLock<crate::tenant_slots::TenantCharge>,
    /// The BackendKeyData (pid, secret) relayed to this client at startup, so
    /// a CancelRequest can end a wait at its tenant's active-query cap. Set
    /// together with `TenantSlots::session_key_relayed`; the `SessionGuard`
    /// ends that at the session's end. It is also the startup backend
    /// connection's own (`BackendConn::backend_key`).
    pub(crate) cancel_key: std::sync::OnceLock<crate::protocol::CancelKeyData>,
    /// The backend connections the session holds, which a CancelRequest
    /// naming `cancel_key` goes to.
    pub(super) cancels: Arc<super::cancel::SessionCancels>,
    /// The waker of the task serving this session while it waits for its
    /// client at a point where a shutdown drain may end it ([`DrainSignal`]).
    pub(super) drain_waker: parking_lot::Mutex<Option<std::task::Waker>>,
    /// `[batch]` (W05-3): whether the simple `Query` being forwarded was sent
    /// at an idle boundary with known session settings and leads with `INSERT`.
    /// Consumed by the relay so a re-execution after a fault is never coalesced.
    pub(crate) batch_eligible: std::sync::atomic::AtomicBool,
    /// `D1` (`PX-S02`): minimum causal WAL LSN / commit watermark this session
    /// requires before reading from a standby (`0` = none).
    pub required_min_lsn: AtomicU64,
    /// `D1` (`PX-S02`): whether `required_min_lsn` was explicitly set by the
    /// client (`SET helios.min_lsn` or startup parameter), requiring standbys
    /// to prove their `replay_lsn`.
    pub(crate) explicit_min_lsn: std::sync::atomic::AtomicBool,
    /// `D1` (`PX-S02`): per-request causal LSN watermark parsed from a
    /// `/*helios:min_lsn=...*/` SQL hint (`0` = none).
    pub(crate) query_min_lsn: AtomicU64,
    /// `D2` & `[batch]`: snapshot of committed session-level `SET`s tracked by
    /// `TrSession` (256-bit digest, replay list, role flag, validity).
    pub(super) guc_snapshot: parking_lot::Mutex<SessionGucSnapshot>,
    /// True when the backend reported `crdb_version` (CockroachDB), which executes
    /// `SERIALIZABLE` reads natively on every node without hot-standby rejection.
    pub(crate) cockroach_backend: std::sync::atomic::AtomicBool,
    /// True when backend startup `ParameterStatus` reported `default_transaction_isolation = 'serializable'`.
    pub(crate) startup_serializable: std::sync::atomic::AtomicBool,
    /// True when backend startup `ParameterStatus` reported `default_transaction_isolation`
    /// above `READ COMMITTED` (`serializable` or `repeatable read`).
    pub(crate) startup_snapshot_sensitive: std::sync::atomic::AtomicBool,
    /// True after a CockroachDB `USE <db>` database switch; keeps reads pinned and
    /// prevents returning the socket under its original startup database pool key.
    pub(crate) database_switched: std::sync::atomic::AtomicBool,
    /// Explicit per-session shard override (`SET helios.shard = '<id|all>'`, `PX-W09`).
    pub shard_override: parking_lot::Mutex<Option<String>>,
    /// Explicit per-session tenant override (`SET helios.tenant = '<tenant>'`, `PX-W09`).
    pub tenant_override: parking_lot::Mutex<Option<String>>,
    /// Buffered client `COPY FROM STDIN` stream awaiting shard split (`PX-W09` `S3`).
    pub(crate) pending_sharded_copy: parking_lot::Mutex<Option<PendingShardedCopy>>,
    /// The current explicit transaction's sharding state (`PX-W09` `S3`): its
    /// participant shards, where the reference-broadcast GUC was issued, and
    /// what a joining shard runs first. One lock for all three, so they are
    /// read and reset together ([`ShardedTxState`]).
    pub(crate) sharded_tx: parking_lot::Mutex<ShardedTxState>,
    /// The Flush batch just answered left no cycle open: the proxy ended it as
    /// if a Sync had followed (`[sharding]` only). Taken at the batch boundary.
    pub(crate) flush_settled: std::sync::atomic::AtomicBool,
    /// Packed SQLSTATE of the first `ErrorResponse` relayed since
    /// `ProxyServer::response_note_start` (`0` = none).
    #[cfg(any(feature = "query-analytics", feature = "circuit-breaker"))]
    pub(super) response_error_code: std::sync::atomic::AtomicU64,
    /// Rows reported by `CommandComplete` frames relayed since
    /// `ProxyServer::response_note_start`.
    #[cfg(feature = "query-analytics")]
    pub(super) response_rows: std::sync::atomic::AtomicU64,
    /// Per-session OADS state (taint watermark, active proposal, lease, trace, schema version).
    /// Lazily initialized only when `[oads] enabled = true` so disabled sessions
    /// incur zero heap allocation.
    #[cfg(feature = "oads")]
    pub(super) oads_session: std::sync::OnceLock<Arc<crate::oads::OadsSessionState>>,
}

#[cfg(feature = "oads")]
impl ClientSession {
    /// Lazily initialize and return the per-session OADS state.
    #[inline]
    pub fn oads_session(&self) -> &Arc<crate::oads::OadsSessionState> {
        self.oads_session.get_or_init(|| {
            Arc::new(crate::oads::OadsSessionState::new(
                self.session_id_str.clone(),
                self.client_ip_str.clone(),
            ))
        })
    }

    /// Return the per-session OADS state only if already initialized.
    #[inline]
    pub fn oads_session_if_init(&self) -> Option<&Arc<crate::oads::OadsSessionState>> {
        self.oads_session.get()
    }
}

/// The sharding state of a session's current explicit transaction
/// (`PX-W09` `S3`), held behind the single [`ClientSession::sharded_tx`] lock.
#[derive(Debug, Default)]
pub(crate) struct ShardedTxState {
    /// The shards the transaction is open on, with what it did on each.
    pub(crate) participants: Vec<(String, super::sharding_relay::ShardUse)>,
    /// Shard addresses where `SET LOCAL hdb.reference_broadcast = 'on'` has
    /// been issued in the transaction.
    pub(crate) ref_guc: std::collections::HashSet<String>,
    /// What a shard that joins the transaction runs first: its `BEGIN` with
    /// its modes, and its savepoint statements so far.
    pub(crate) begin: String,
}

impl ShardedTxState {
    /// The transaction ended: forget its shards and reference-broadcast GUCs.
    /// `begin` is reset by the next statement outside a transaction.
    pub(crate) fn clear(&mut self) {
        self.participants.clear();
        self.ref_guc.clear();
    }

    /// [`Self::clear`] when the session is idle (`!in_tx`) and the
    /// transaction had participants.
    pub(crate) fn clear_if_idle(&mut self, in_tx: bool) {
        if !in_tx && !self.participants.is_empty() {
            self.clear();
        }
    }
}

/// Pending client-supplied `COPY ... FROM STDIN` buffered for shard splitting (`PX-W09` `S3`).
#[derive(Clone, Debug)]
pub(crate) struct PendingShardedCopy {
    pub table: String,
    pub columns: Vec<String>,
    pub delimiter: char,
    pub has_header: bool,
    pub buf: Vec<u8>,
}

/// Per-session wrapper around [`crate::cache::LeaseCacheState`] (`Row 17`),
/// binding the verified backend scope proof to the target node and
/// `ParameterStatus` generation at which it was taken.
#[cfg(feature = "query-cache")]
#[derive(Debug, Default)]
pub(crate) struct SessionLeaseCache {
    pub(crate) state: crate::cache::LeaseCacheState,
    pub(crate) verified_node: Option<String>,
    pub(crate) verified_param_changes: u64,
    pub(crate) pending_clear: Option<crate::cache::LeaseEffect>,
}

/// Snapshot of a client session's committed session-level `SET`s (`TrSession::gucs`),
/// shared lock-free in the steady state with `[pool_mode] multiplex_session_settings`
/// (`D2`) and `[batch]` (`PX-W05`).
#[derive(Clone, Debug)]
pub(super) struct SessionGucSnapshot {
    /// Domain-separated SHA-256 digest of `gucs` (`[0; 32]` iff `gucs` is empty).
    #[cfg(any(feature = "pool-modes", feature = "query-cache"))]
    pub(super) guc_digest: [u8; 32],
    /// Committed session-level `SET` SQL strings in replay order.
    pub(super) gucs: Arc<[String]>,
    /// Whether any entry in `gucs` changes `ROLE` or `SESSION AUTHORIZATION`.
    #[cfg(feature = "pool-modes")]
    pub(super) has_role: bool,
    /// True when `tr.track_gucs && !tr.gucs_unknown && !tr.guc_cap_hit`.
    pub(super) valid: bool,
}

impl Default for SessionGucSnapshot {
    fn default() -> Self {
        Self {
            #[cfg(any(feature = "pool-modes", feature = "query-cache"))]
            guc_digest: [0; 32],
            gucs: Arc::from(&[][..]),
            #[cfg(feature = "pool-modes")]
            has_role: false,
            valid: true,
        }
    }
}

#[cfg(any(feature = "pool-modes", feature = "query-cache"))]
impl SessionGucSnapshot {
    /// Compute the domain-separated 256-bit digest of `gucs` (`[0; 32]` iff empty).
    pub(super) fn digest_of(gucs: &[String]) -> [u8; 32] {
        if gucs.is_empty() {
            return [0; 32];
        }
        use sha2::{Digest, Sha256};
        let mut h = Sha256::new();
        h.update(b"helios::d2::session_gucs::v1\0");
        h.update((gucs.len() as u64).to_le_bytes());
        for g in gucs {
            h.update((g.len() as u64).to_le_bytes());
            h.update(g.as_bytes());
        }
        let mut out: [u8; 32] = h.finalize().into();
        if out == [0; 32] {
            out[0] = 1;
        }
        out
    }
}

impl ClientSession {
    /// Give back the in-flight slot the session's request holds, if any.
    #[cfg(feature = "rate-limiting")]
    pub(crate) fn release_rate_permit(&self) {
        use std::sync::atomic::Ordering::Relaxed;
        if !self.rate_permit_held.load(Relaxed) {
            return;
        }
        let permit = self.rate_permit.lock().take();
        self.rate_permit_held.store(false, Relaxed);
        drop(permit);
    }

    /// Hold `permit` until the session's request ends.
    #[cfg(feature = "rate-limiting")]
    pub(crate) fn hold_rate_permit(&self, permit: crate::rate_limit::BucketPermit) {
        *self.rate_permit.lock() = Some(permit);
        self.rate_permit_held
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Whether the session's request holds an in-flight slot.
    #[cfg(feature = "rate-limiting")]
    pub(crate) fn holds_rate_permit(&self) -> bool {
        self.rate_permit_held
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The whole sharded-transaction state, under its one lock. The guard
    /// must not be held across an await.
    #[cfg(any(feature = "pool-modes", test))]
    #[inline]
    pub(crate) fn sharded_tx(&self) -> parking_lot::MutexGuard<'_, ShardedTxState> {
        self.sharded_tx.lock()
    }

    /// The current transaction's participant shards (locks `sharded_tx`).
    #[inline]
    pub(crate) fn sharded_tx_participants(
        &self,
    ) -> parking_lot::MappedMutexGuard<'_, Vec<(String, super::sharding_relay::ShardUse)>> {
        parking_lot::MutexGuard::map(self.sharded_tx.lock(), |s| &mut s.participants)
    }

    /// The shards the reference-broadcast GUC was issued on in the current
    /// transaction (locks `sharded_tx`).
    #[inline]
    pub(crate) fn sharded_tx_ref_guc(
        &self,
    ) -> parking_lot::MappedMutexGuard<'_, std::collections::HashSet<String>> {
        parking_lot::MutexGuard::map(self.sharded_tx.lock(), |s| &mut s.ref_guc)
    }

    /// What a shard joining the current transaction runs first (locks
    /// `sharded_tx`).
    #[inline]
    pub(crate) fn sharded_tx_begin(&self) -> parking_lot::MappedMutexGuard<'_, String> {
        parking_lot::MutexGuard::map(self.sharded_tx.lock(), |s| &mut s.begin)
    }

    /// Forget the transaction's shards and reference-broadcast GUCs at once.
    #[inline]
    pub(crate) fn sharded_tx_clear(&self) {
        self.sharded_tx.lock().clear();
    }

    /// [`Self::sharded_tx_clear`] when the session is idle and the
    /// transaction had participants, under one lock acquisition.
    #[inline]
    pub(crate) fn sharded_tx_clear_if_idle(&self, in_tx: bool) {
        if !in_tx {
            self.sharded_tx.lock().clear_if_idle(in_tx);
        }
    }

    /// Mirror [`crate::cache::LeaseCacheState`]'s non-transaction taint state
    /// into [`Self::cache_ineligible`] for lock-free hot-path checks.
    #[cfg(feature = "query-cache")]
    fn sync_cache_ineligible_locked(&self, state: &crate::cache::LeaseCacheState) {
        let tainted = state
            .ineligibility_reason()
            .is_some_and(|r| r != crate::cache::IneligibilityReason::InTransaction);
        self.cache_ineligible.store(tainted, Ordering::Relaxed);
    }

    /// Explicitly taint the active lease and drop any cached verified scope.
    #[cfg(feature = "query-cache")]
    pub(crate) fn taint_lease_cache(&self, reason: crate::cache::IneligibilityReason) {
        let mut lease = self.lease_cache.lock();
        lease.state.taint(reason);
        lease.verified_node = None;
        self.sync_cache_ineligible_locked(&lease.state);
    }

    /// Drop any cached backend-less verified scope without tainting the lease.
    #[cfg(feature = "query-cache")]
    pub(crate) fn clear_lease_verified_scope(&self) {
        let mut lease = self.lease_cache.lock();
        lease.state.clear_verified_scope();
        lease.verified_node = None;
    }

    /// Reset per-lease eligibility after a pooled connection reset/check-in.
    #[cfg(all(feature = "query-cache", any(feature = "pool-modes", test)))]
    pub(crate) fn on_lease_pool_reset(&self) {
        let mut lease = self.lease_cache.lock();
        lease.state.on_pool_reset();
        lease.verified_node = None;
        lease.pending_clear = None;
        self.lease_pending_clear.store(false, Ordering::Relaxed);
        self.sync_cache_ineligible_locked(&lease.state);
    }

    /// Reset per-lease eligibility when the active lease was tainted and its
    /// backend socket was just returned/reset to the pool.
    #[cfg(all(feature = "query-cache", feature = "pool-modes"))]
    pub(crate) fn on_lease_pool_reset_if_tainted(&self) {
        if self.cache_ineligible.load(Ordering::Relaxed) {
            self.on_lease_pool_reset();
        }
    }

    /// Observe `sql` before forwarding to update per-lease cache eligibility.
    ///
    /// Tainting and transaction-opening effects apply immediately (fail-closed).
    /// Clearing effects (`RESET ALL`, `DISCARD ALL`, `RESET ROLE`, `COMMIT`,
    /// `ROLLBACK`) drop any cached verified scope immediately and are queued
    /// to take effect only if the backend succeeds ([`Self::finish_lease_pending_clear`]).
    #[cfg(feature = "query-cache")]
    pub(crate) fn note_lease_statement_before(&self, sql: &str) {
        use crate::cache::{classify_lease_statement, IneligibilityReason, LeaseEffect};
        let effect = classify_lease_statement(sql);
        match effect {
            LeaseEffect::ReadOnlyClean | LeaseEffect::MetadataRead => {
                if !ProxyServer::cache_context_may_change(sql) {
                    return;
                }
                self.taint_lease_cache(IneligibilityReason::UnverifiedFunction);
            }
            LeaseEffect::ResetSession | LeaseEffect::ResetRole | LeaseEffect::EndTx => {
                let mut lease = self.lease_cache.lock();
                lease.state.clear_verified_scope();
                lease.verified_node = None;
                lease.pending_clear = Some(effect);
                self.lease_pending_clear.store(true, Ordering::Relaxed);
            }
            LeaseEffect::BeginTx | LeaseEffect::SetLocal | LeaseEffect::Taint(_) => {
                let mut lease = self.lease_cache.lock();
                lease.state.record_statement(sql);
                lease.verified_node = None;
                self.sync_cache_ineligible_locked(&lease.state);
            }
        }
    }

    /// Complete a queued clearing transition (`RESET ALL`/`DISCARD ALL`/
    /// `RESET ROLE`/`COMMIT`/`ROLLBACK`) once the statement settles.
    ///
    /// Single `Relaxed` atomic load on the hot path when no clearing statement
    /// ran. A failed statement (`!succeeded`) discards the pending clear
    /// without removing any lease taint.
    #[cfg(feature = "query-cache")]
    pub(crate) fn finish_lease_pending_clear(&self, succeeded: bool) {
        if !self.lease_pending_clear.load(Ordering::Relaxed) {
            return;
        }
        let mut lease = self.lease_cache.lock();
        self.lease_pending_clear.store(false, Ordering::Relaxed);
        let Some(effect) = lease.pending_clear.take() else {
            return;
        };
        if !succeeded {
            return;
        }
        let apply_sql = match effect {
            crate::cache::LeaseEffect::ResetSession => "RESET ALL",
            crate::cache::LeaseEffect::ResetRole => "RESET ROLE",
            crate::cache::LeaseEffect::EndTx => {
                if self.in_transaction.load(Ordering::Relaxed) {
                    return;
                }
                "COMMIT"
            }
            _ => return,
        };
        lease.state.record_statement(apply_sql);
        lease.verified_node = None;
        self.sync_cache_ineligible_locked(&lease.state);
    }

    /// Build the [`crate::cache::RoleScope`] describing this session's active
    /// database, identity, effective role, tenant, and GUC digest.
    #[cfg(feature = "query-cache")]
    pub(crate) async fn role_scope(&self) -> crate::cache::RoleScope {
        let (database, startup_user, configured_tenant) = {
            let vars = self.variables.read().await;
            (
                vars.get("database").cloned().unwrap_or_default(),
                vars.get("user").cloned().unwrap_or_default(),
                vars.get("tenant_id").cloned(),
            )
        };
        let session_user = self
            .verified_user_id()
            .map(str::to_owned)
            .unwrap_or(startup_user);
        let tenant = self
            .tenant_budget()
            .map(|b| b.tenant().to_owned())
            .or_else(|| self.tenant.get().map(|p| p.id().to_owned()))
            .or(configured_tenant);
        let (guc_digest, effective_role) = {
            let snap = self.guc_snapshot.lock();
            let role = snap
                .gucs
                .iter()
                .rev()
                .find_map(|sql| {
                    ProxyServer::journal_guc_setting(sql).and_then(|(k, v)| {
                        matches!(k.as_str(), "role" | "session_authorization").then_some(v)
                    })
                })
                .unwrap_or_else(|| session_user.clone());
            (snap.guc_digest, role)
        };
        crate::cache::RoleScope::new(database, session_user, effective_role, tenant, guc_digest)
    }

    /// Record a verified backend settings scope for `node` and `role` so
    /// subsequent eligible prepared reads may be served without a backend
    /// round trip.
    #[cfg(feature = "query-cache")]
    pub(crate) fn record_lease_verified_scope(
        &self,
        scope: [u8; 32],
        node: &str,
        role: &crate::cache::RoleScope,
        immutable: bool,
        now: std::time::Instant,
    ) {
        let mut lease = self.lease_cache.lock();
        if !lease.state.is_eligible() {
            return;
        }
        lease
            .state
            .record_verified_scope(scope, role, immutable, now);
        lease.verified_node = Some(node.to_string());
        lease.verified_param_changes = self.parameter_changes.load(Ordering::Relaxed);
    }

    /// Return the proven backend scope iff this session may serve a prepared
    /// cache hit for `(role, node)` with 0 backend round trips.
    #[cfg(feature = "query-cache")]
    pub(crate) fn can_serve_backendless(
        &self,
        role: &crate::cache::RoleScope,
        node: &str,
        proof_ttl: Duration,
        now: std::time::Instant,
    ) -> Option<[u8; 32]> {
        let lease = self.lease_cache.lock();
        if lease.verified_node.as_deref() != Some(node)
            || lease.verified_param_changes != self.parameter_changes.load(Ordering::Relaxed)
        {
            return None;
        }
        lease.state.can_serve_backendless(role, proof_ttl, now)
    }

    /// The session's startup variables or tenant changed: the next journaled
    /// cycle resolves the journal source identity again.
    pub(crate) fn invalidate_journal_identity(&self) {
        self.journal_identity_generation
            .fetch_add(1, std::sync::atomic::Ordering::Release);
    }

    /// The session's tenant request budgets, if its tenant has any.
    pub(crate) fn tenant_budget(&self) -> Option<&crate::tenant_slots::TenantBudget> {
        self.tenant_charge
            .get()
            .map(crate::tenant_slots::TenantCharge::budget)
    }

    /// Whether the session's tenant has an active-query cap, so the session
    /// holds one of its permits while a request runs.
    pub(crate) fn tenant_query_capped(&self) -> bool {
        self.tenant_budget()
            .is_some_and(crate::tenant_slots::TenantBudget::has_query_cap)
    }

    /// The session's charge, only when its tenant has a replay-byte budget.
    fn tenant_replay(&self) -> Option<&crate::tenant_slots::TenantCharge> {
        self.tenant_charge
            .get()
            .filter(|c| c.budget().has_replay_budget())
    }

    /// The replay bytes of `ts` charged to the tenant: a `select`-mode
    /// transaction with writes is never replayed, so it is charged nothing.
    fn tenant_chargeable(&self, ts: &TransactionState, bytes: usize) -> usize {
        if self.tr_mode == TrMode::Select && ts.has_writes {
            0
        } else {
            bytes
        }
    }

    /// Charge the tenant up to `retained` replay bytes for `ts`; `false`
    /// when that would take the tenant over its budget.
    pub(crate) fn tenant_replay_reserve(&self, ts: &TransactionState, retained: usize) -> bool {
        self.tenant_replay()
            .is_none_or(|c| c.replay_reserve(self.tenant_chargeable(ts, retained)))
    }

    /// Whether `projected` replay bytes for `ts` would fit the tenant's
    /// budget (a check only: the Flush projection); a `false` is counted as
    /// a tenant refusal. `writes_unrecorded` tells whether the part not yet
    /// recorded (the Flush chunks the Sync will record) may write. It may
    /// scan the open cycle, so it is asked last: only when the projection
    /// does not fit, in `select` mode, for a transaction with no recorded
    /// write. One that writes is charged nothing there, so such a projection
    /// fits (and is no refusal).
    pub(crate) fn tenant_replay_fits(
        &self,
        ts: &TransactionState,
        projected: usize,
        writes_unrecorded: impl FnOnce() -> bool,
    ) -> bool {
        let Some(c) = self.tenant_replay() else {
            return true;
        };
        if c.replay_room(self.tenant_chargeable(ts, projected))
            || (self.tr_mode == TrMode::Select && !ts.has_writes && writes_unrecorded())
        {
            return true;
        }
        c.note_replay_refusal();
        false
    }

    /// Set the tenant charge to the chargeable `ts.replay_bytes`.
    pub(crate) fn tenant_replay_settle(&self, ts: &TransactionState) {
        if let Some(c) = self.tenant_replay() {
            c.replay_settle(self.tenant_chargeable(ts, ts.replay_bytes));
        }
    }

    /// Return every replay byte the session holds to its tenant.
    pub(crate) fn tenant_replay_release(&self) {
        if let Some(c) = self.tenant_replay() {
            c.replay_settle(0);
        }
    }

    /// Verified principal (`user_id`) from `[auth]` identity modes, if any.
    pub(crate) fn verified_user_id(&self) -> Option<&str> {
        #[cfg(feature = "auth-proxy")]
        {
            self.auth_identity.get().map(|i| i.user_id.as_str())
        }
        #[cfg(not(feature = "auth-proxy"))]
        {
            None
        }
    }

    /// Resolve this session's tenant/user attribution string without per-query
    /// heap allocation or `variables` `RwLock` contention:
    /// 1. If a `[multi_tenancy]` [`TenantPlan`](crate::tenant_slots::TenantPlan)
    ///    was pinned at admission, borrow `plan.id()` directly.
    /// 2. Otherwise consult a 64-entry direct-mapped thread-local cache keyed
    ///    by `(session.id, journal_identity_generation)`.
    /// 3. On cache miss, read `variables.try_read()` (`tenant_id` -> `user` ->
    ///    `client_ip_str`) and memoize `Arc<str>` once `variables` are populated.
    pub(super) fn with_anomaly_tenant<R>(&self, f: impl FnOnce(&str) -> R) -> R {
        if let Some(plan) = self.tenant.get() {
            return f(plan.id());
        }
        if let Some(verified) = self.verified_user_id() {
            if let Ok(vars) = self.variables.try_read() {
                if let Some(tid) = vars.get("tenant_id") {
                    return f(tid);
                }
            }
            return f(verified);
        }
        const SLOTS: usize = 64;
        type Slot = (u128, u64, Option<Arc<str>>);
        thread_local! {
            static TENANT_MEMO: std::cell::RefCell<[Slot; SLOTS]> =
                std::cell::RefCell::new(std::array::from_fn(|_| (0, 0, None)));
        }
        let sid = self.id.as_u128();
        let gen = self
            .journal_identity_generation
            .load(std::sync::atomic::Ordering::Acquire);
        let idx = ((sid as usize) ^ ((sid >> 64) as usize)) & (SLOTS - 1);
        if gen > 0 {
            let cached = TENANT_MEMO.with(|cell| {
                cell.try_borrow().ok().and_then(|table| {
                    let (cached_sid, cached_gen, ref val) = table[idx];
                    if cached_sid == sid && cached_gen == gen {
                        val.clone()
                    } else {
                        None
                    }
                })
            });
            if let Some(t) = cached {
                return f(&t);
            }
        }
        if let Ok(vars) = self.variables.try_read() {
            if let Some(val) = vars.get("tenant_id").or_else(|| vars.get("user")) {
                if gen > 0 {
                    let arc: Arc<str> = Arc::from(val.as_str());
                    TENANT_MEMO.with(|cell| {
                        if let Ok(mut table) = cell.try_borrow_mut() {
                            table[idx] = (sid, gen, Some(Arc::clone(&arc)));
                        }
                    });
                    return f(&arc);
                }
                return f(val);
            }
        }
        f(&self.client_ip_str)
    }

    #[cfg(feature = "pool-modes")]
    pub(crate) const RESET_POLICY_OWNER_CHANGE: u8 = 1 << 0;
    #[cfg(feature = "pool-modes")]
    pub(crate) const RESET_POLICY_SKIP_CLEAN: u8 = 1 << 1;

    /// Raw effective per-session `[pool_mode]` reset policy bitmask (`0..=3`).
    #[cfg(feature = "pool-modes")]
    #[inline]
    pub(crate) fn reset_policy_bits(&self) -> u8 {
        self.reset_policy.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Whether `reset_on_owner_change` is active for this session.
    #[cfg(feature = "pool-modes")]
    #[inline]
    pub(crate) fn reset_on_owner_change(&self) -> bool {
        (self.reset_policy_bits() & Self::RESET_POLICY_OWNER_CHANGE) != 0
    }

    /// Whether `skip_clean_reset` is active for this session.
    #[cfg(feature = "pool-modes")]
    #[inline]
    pub(crate) fn skip_clean_reset(&self) -> bool {
        (self.reset_policy_bits() & Self::RESET_POLICY_SKIP_CLEAN) != 0
    }

    /// Store the effective per-session `[pool_mode]` reset policy.
    #[cfg(feature = "pool-modes")]
    pub(crate) fn set_reset_policy(&self, reset_on_owner_change: bool, skip_clean_reset: bool) {
        let mut bits = 0u8;
        if reset_on_owner_change {
            bits |= Self::RESET_POLICY_OWNER_CHANGE;
        }
        if skip_clean_reset {
            bits |= Self::RESET_POLICY_SKIP_CLEAN;
        }
        self.reset_policy
            .store(bits, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(super) fn new_for_test() -> Arc<Self> {
        let id = Uuid::new_v4();
        let client_addr: SocketAddr = "127.0.0.1:50000".parse().unwrap();
        Arc::new(Self {
            id,
            client_addr,
            client_ip_str: client_addr.ip().to_string(),
            session_id_str: id.to_string(),
            current_node: RwLock::new(None),
            in_transaction: std::sync::atomic::AtomicBool::new(false),
            copy_in_progress: std::sync::atomic::AtomicBool::new(false),
            last_rfq_status: std::sync::atomic::AtomicU8::new(b'I'),
            last_response_error: std::sync::atomic::AtomicBool::new(false),
            cycle_completions: std::sync::atomic::AtomicU32::new(0),
            cycle_errored: std::sync::atomic::AtomicBool::new(false),
            cycle_counted: std::sync::atomic::AtomicBool::new(true),
            last_response_digest: std::sync::atomic::AtomicU64::new(0),
            last_response_unverifiable: std::sync::atomic::AtomicBool::new(false),
            early_observation: std::sync::Mutex::new(None),
            tr_replay_tainted: std::sync::atomic::AtomicBool::new(false),
            backend_credential: RwLock::new(None),
            #[cfg(feature = "query-cache")]
            tx_cache_stage: std::sync::Mutex::new(TxCacheStage::default()),
            #[cfg(feature = "query-cache")]
            cache_unseen_write: std::sync::atomic::AtomicBool::new(false),
            journal_response_prefix: std::sync::Mutex::new(None),
            journal_response_pending: std::sync::atomic::AtomicBool::new(false),
            journal: std::sync::Mutex::new(crate::journal_capture::SessionCapture::new(65536)),
            journal_armed: std::sync::atomic::AtomicBool::new(false),
            journal_cycle_dirty: std::sync::atomic::AtomicBool::new(false),
            journal_open: std::sync::atomic::AtomicBool::new(false),
            tx_state: RwLock::new(TransactionState::default()),
            variables: RwLock::new(HashMap::new()),
            #[cfg(feature = "pool-modes")]
            startup_pool_suffix: std::sync::OnceLock::new(),
            #[cfg(feature = "pool-modes")]
            reset_policy: std::sync::atomic::AtomicU8::new(0),
            created_at: chrono::Utc::now(),
            tr_mode: TrMode::Session,
            #[cfg(feature = "lag-routing")]
            last_write_at: RwLock::new(None),
            #[cfg(feature = "pool-modes")]
            pool_client_id: ClientId::new(),
            #[cfg(feature = "wasm-plugins")]
            plugin_identity: RwLock::new(None),
            #[cfg(feature = "wasm-plugins")]
            plugin_context: std::sync::OnceLock::new(),
            #[cfg(feature = "query-cache")]
            cache_ineligible: std::sync::atomic::AtomicBool::new(false),
            #[cfg(feature = "query-cache")]
            lease_cache: Default::default(),
            #[cfg(feature = "query-cache")]
            lease_pending_clear: std::sync::atomic::AtomicBool::new(false),
            #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
            parameter_changes: std::sync::atomic::AtomicU64::new(0),
            #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
            cache_startup_namespace: std::sync::OnceLock::new(),
            branch_blockers: std::sync::atomic::AtomicU8::new(0),
            branch_home: std::sync::OnceLock::new(),
            #[cfg(feature = "query-cache")]
            cache_effective_namespace: std::sync::Mutex::new(None),
            #[cfg(feature = "edge-proxy")]
            edge_ineligible: std::sync::atomic::AtomicBool::new(false),
            #[cfg(feature = "edge-proxy")]
            pending_edge_copy_tables: std::sync::Mutex::new(None),
            #[cfg(feature = "rate-limiting")]
            rate_limit_key: std::sync::OnceLock::new(),
            #[cfg(feature = "rate-limiting")]
            rate_permit: parking_lot::Mutex::new(None),
            #[cfg(feature = "rate-limiting")]
            rate_permit_held: std::sync::atomic::AtomicBool::new(false),
            journal_identity: parking_lot::Mutex::new(Default::default()),
            journal_identity_generation: std::sync::atomic::AtomicU64::new(1),
            journal_identity_resolved: std::sync::atomic::AtomicU64::new(0),
            startup_slot: parking_lot::Mutex::new(None),
            tenant: std::sync::OnceLock::new(),
            startup_tenant_slot: parking_lot::Mutex::new(None),
            tenant_client_slot: parking_lot::Mutex::new(None),
            #[cfg(feature = "auth-proxy")]
            auth_identity: std::sync::OnceLock::new(),
            #[cfg(feature = "pool-modes")]
            stale_lease: std::sync::atomic::AtomicBool::new(false),
            #[cfg(feature = "pool-modes")]
            fresh_dial: std::sync::atomic::AtomicBool::new(false),
            sql_prepared: parking_lot::Mutex::new(Default::default()),
            sql_prepared_live: std::sync::atomic::AtomicBool::new(false),
            reads_pinned: std::sync::atomic::AtomicBool::new(false),
            read_node: parking_lot::Mutex::new(None),
            last_write: parking_lot::Mutex::new(None),
            tenant_charge: std::sync::OnceLock::new(),
            cancel_key: std::sync::OnceLock::new(),
            cancels: Default::default(),
            drain_waker: parking_lot::Mutex::new(None),
            batch_eligible: std::sync::atomic::AtomicBool::new(false),
            required_min_lsn: AtomicU64::new(0),
            explicit_min_lsn: std::sync::atomic::AtomicBool::new(false),
            query_min_lsn: AtomicU64::new(0),
            guc_snapshot: parking_lot::Mutex::new(SessionGucSnapshot::default()),
            cockroach_backend: std::sync::atomic::AtomicBool::new(false),
            startup_serializable: std::sync::atomic::AtomicBool::new(false),
            startup_snapshot_sensitive: std::sync::atomic::AtomicBool::new(false),
            database_switched: std::sync::atomic::AtomicBool::new(false),
            shard_override: parking_lot::Mutex::new(None),
            tenant_override: parking_lot::Mutex::new(None),
            pending_sharded_copy: parking_lot::Mutex::new(None),
            sharded_tx: parking_lot::Mutex::new(ShardedTxState::default()),
            flush_settled: std::sync::atomic::AtomicBool::new(false),
            #[cfg(any(feature = "query-analytics", feature = "circuit-breaker"))]
            response_error_code: std::sync::atomic::AtomicU64::new(0),
            #[cfg(feature = "query-analytics")]
            response_rows: std::sync::atomic::AtomicU64::new(0),
            #[cfg(feature = "oads")]
            oads_session: std::sync::OnceLock::new(),
        })
    }
}

/// Transaction state
#[derive(Debug, Clone, Default)]
pub struct TransactionState {
    /// Whether in a transaction
    pub in_transaction: bool,
    /// Transaction ID
    pub tx_id: Option<Uuid>,
    /// Statements executed in current transaction, in wire order, starting
    /// with the statement that opened it (the `BEGIN`). This is the source
    /// for `tr_mode = "transaction"` replay after an in-session failover.
    pub statements: Vec<StatementLog>,
    /// Read-only transaction — no recorded statement was classified as a
    /// write (`!has_writes`).
    pub read_only: bool,
    /// Savepoints
    pub savepoints: Vec<String>,
    /// Bytes retained in `statements` (SQL text + raw extended frames),
    /// checked against `[limits] tr_max_replay_bytes`.
    pub replay_bytes: usize,
    /// Any recorded statement was a write (or an opaque statement that may
    /// write). Read-only transactions may be replayed in `select` mode.
    pub has_writes: bool,
    /// The transaction can no longer be replayed: it exceeded a replay cap,
    /// entered the failed state, contained a COPY, or a statement was
    /// transformed on the way to the backend (query-rewrite / tenant filter)
    /// so its recorded client text is not what executed. `transaction` mode
    /// degrades to `session` behaviour for it.
    pub non_replayable: bool,
    /// `non_replayable` because the transaction outgrew `[limits]
    /// tr_max_replay_statements` / `tr_max_replay_bytes`, or its tenant's
    /// `[multi_tenancy]` replay-byte budget (P-03 refusal reason).
    pub replay_cap_exceeded: bool,
}

/// Logged statement for TR replay
#[derive(Debug, Clone)]
pub struct StatementLog {
    /// Statement SQL. For an extended-protocol batch this is the routing SQL
    /// (its first `Parse`, or the referenced named statement's text) and the
    /// replayable form lives in `extended`.
    pub sql: String,
    /// Parameters
    pub params: Vec<String>,
    /// Result checksum
    pub result_checksum: Option<u64>,
    /// Execution time
    pub executed_at: chrono::DateTime<chrono::Utc>,
    /// Raw extended-protocol form (`None` for a simple-protocol `Query`).
    pub extended: Option<ExtendedBatchLog>,
}

/// Raw extended-protocol frames recorded for one Sync-terminated cycle so it
/// can be re-sent verbatim to a replacement backend.
#[derive(Debug, Clone)]
pub struct ExtendedBatchLog {
    /// Every frame forwarded for the cycle (all Flush-terminated batches plus
    /// the terminating Sync batch), in wire order.
    pub frames: bytes::Bytes,
    /// The unnamed `Parse` held aside by the unnamed-Parse promotion, if the
    /// cycle had one — always re-sent first on a fresh connection.
    pub unnamed_parse: Option<bytes::Bytes>,
    /// Named statements the cycle's own `Parse`s define.
    pub defines: Vec<String>,
    /// Named statements the cycle references (Bind / Describe-S) — re-prepared
    /// from the session registry if the replacement connection lacks them.
    pub refs: Vec<String>,
    /// TR-08: statements EARLIER cycles prepared that this cycle uses, with
    /// the `Parse` the backend had acknowledged for each when the cycle ran.
    /// Replay redefines them (Close + Parse) before re-sending the cycle, so a
    /// later redefinition of the name in the session cannot leak into it.
    pub outside: Vec<(String, bytes::Bytes)>,
}

/// The backend connections a session holds, by node address.
pub(super) type ConnMap = NodeMap<BackendConn>;

/// A map from node address to `V` for the few entries one session has: its
/// home connection and, with read offload or a moved home, one or two more.
/// The relay looks a connection up several times per statement, so a lookup
/// is a scan that compares addresses, with no hashing; the entries have no
/// order a caller may rely on.
pub(super) struct NodeMap<V> {
    entries: Vec<(String, V)>,
}

impl<V> Default for NodeMap<V> {
    fn default() -> Self {
        Self {
            entries: Vec::new(),
        }
    }
}

impl<V> NodeMap<V> {
    #[inline]
    fn position(&self, node: &str) -> Option<usize> {
        self.entries.iter().position(|(addr, _)| addr == node)
    }

    #[inline]
    pub(super) fn contains_key<K: AsRef<str> + ?Sized>(&self, node: &K) -> bool {
        self.position(node.as_ref()).is_some()
    }

    #[inline]
    pub(super) fn get<K: AsRef<str> + ?Sized>(&self, node: &K) -> Option<&V> {
        let node = node.as_ref();
        self.entries
            .iter()
            .find(|(addr, _)| addr == node)
            .map(|(_, value)| value)
    }

    #[inline]
    pub(super) fn get_mut<K: AsRef<str> + ?Sized>(&mut self, node: &K) -> Option<&mut V> {
        let node = node.as_ref();
        self.entries
            .iter_mut()
            .find(|(addr, _)| addr == node)
            .map(|(_, value)| value)
    }

    /// Store `value` for `node`; the value it replaces, if any.
    pub(super) fn insert(&mut self, node: String, value: V) -> Option<V> {
        match self.position(&node) {
            Some(at) => Some(std::mem::replace(&mut self.entries[at].1, value)),
            None => {
                self.entries.push((node, value));
                None
            }
        }
    }

    pub(super) fn remove<K: AsRef<str> + ?Sized>(&mut self, node: &K) -> Option<V> {
        let at = self.position(node.as_ref())?;
        Some(self.entries.swap_remove(at).1)
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    #[cfg(feature = "pool-modes")]
    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(super) fn keys(&self) -> impl Iterator<Item = &String> {
        self.entries.iter().map(|(addr, _)| addr)
    }

    pub(super) fn values(&self) -> impl Iterator<Item = &V> {
        self.entries.iter().map(|(_, value)| value)
    }

    pub(super) fn values_mut(&mut self) -> impl Iterator<Item = &mut V> {
        self.entries.iter_mut().map(|(_, value)| value)
    }

    pub(super) fn iter_mut(&mut self) -> impl Iterator<Item = (&String, &mut V)> {
        self.entries.iter_mut().map(|(addr, value)| (&*addr, value))
    }
}

/// `map[node]`, panicking when the node has no entry, as a `HashMap` does.
impl<V, K: AsRef<str> + ?Sized> std::ops::Index<&K> for NodeMap<V> {
    type Output = V;

    fn index(&self, node: &K) -> &V {
        self.get(node).expect("no entry for the node")
    }
}

impl<V> FromIterator<(String, V)> for NodeMap<V> {
    fn from_iter<I: IntoIterator<Item = (String, V)>>(iter: I) -> Self {
        let mut map = Self::default();
        for (node, value) in iter {
            map.insert(node, value);
        }
        map
    }
}

/// A cached per-session backend connection plus the set of *named* prepared
/// statements known to be live on **this** socket.
///
/// Tying the prepared-statement set to the socket (rather than to the node
/// address) is what makes prepared statements survive a backend switch: when a
/// connection is dropped and redialed, or when a session is routed to a
/// different node, the fresh `BackendConn` starts with an empty set, so the
/// proxy transparently re-issues the original `Parse` for any named statement
/// the target connection is missing before forwarding a `Bind`/`Describe` that
/// references it (Batch F.4). The session keeps the canonical `Parse` bytes in
/// a separate registry; this set is just "what does *this* socket already
/// know".
///
/// A `Close` reaches only the connection its batch is routed to, so another
/// cached connection of the session can still hold the closed definition. Such
/// names move from `prepared` to `stale` and are closed on that socket before
/// a later batch uses or redefines them (F2).
pub(super) struct BackendConn {
    /// A cleanly drained backend that cannot provide the settings proof.
    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    pub(super) cache_scope_unsupported: bool,
    /// Reused only under the explicit immutable-backend-context contract
    /// (for the physical connection's life, so it is parked with it).
    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    pub(super) cache_scope_verified: Option<crate::pool::SettingsProof>,
    /// The last settings proof of this connection, reused for later reads
    /// within `[cache] proof_ttl_ms` while nothing but proven cacheable reads
    /// ran on it ([`Self::forget_cache_scope`]).
    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    pub(super) cache_scope_memo: Option<CacheScopeMemo>,
    /// The connection still holds its reset settings: it was opened for
    /// this session, or leased from the pool parked with them
    /// (`ParkedSettings::baseline`), and nothing that may change settings
    /// ran on it since. A proof taken while this holds describes the
    /// settings `DISCARD ALL` restores, so it survives that reset when the
    /// connection is parked (`ProxyServer::parked_settings`).
    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    pub(super) settings_baseline: bool,
    /// Explicit proof for synthetic protocol fixtures; absent from production.
    #[cfg(all(test, any(feature = "query-cache", feature = "edge-proxy")))]
    pub(super) cache_scope_test_override: Option<[u8; 32]>,
    pub(super) stream: crate::backend::Stream,
    /// Unpublished backend frame tail, owned by this socket across Flush,
    /// idle watch and Sync. Dropped with the socket, never moved to another node.
    pub(super) response_buf: BytesMut,
    pub(super) prepared: HashSet<String>,
    /// Named statements the session closed through another connection that
    /// this socket may still hold. Never also in `prepared`.
    pub(super) stale: HashSet<String>,
    /// The session's tracked-`SET` epoch this socket was last brought up to
    /// date with (offloaded reads mirror the primary's session GUCs onto a
    /// standby connection). `None`: never synchronised.
    pub(super) gucs_synced: Option<u64>,
    /// The mirrored set this socket took changed the role or the session
    /// authorization, which `RESET ALL` leaves in place: resetting the socket
    /// then also needs `RESET SESSION AUTHORIZATION` and `RESET ROLE`.
    pub(super) gucs_role: bool,
    /// Signature (query text + parameter-type OIDs) of the *unnamed* prepared
    /// statement currently established on this socket, if any. When the client
    /// re-sends an identical unnamed `Parse`, the proxy can skip forwarding it
    /// (the backend's unnamed statement already holds that SQL) and synthesize
    /// the `ParseComplete` locally — the unnamed-Parse promotion (Batch H).
    pub(super) unnamed_sig: Option<bytes::Bytes>,
    /// The socket may hold an unnamed statement of the client's that
    /// `unnamed_sig` does not describe (the promotion is off, or its `Parse`
    /// did not open its batch): the proxy could not re-establish it, so
    /// nothing that destroys the unnamed statement (the result cache's
    /// settings probe, a simple Query of the proxy's own) may run ahead of a
    /// batch of the client's that does not replace it.
    pub(super) unnamed_untracked: bool,
    /// The unnamed statement and portal this socket may still hold although
    /// the session's were destroyed without it (see [`UnnamedStale`]). Never
    /// set on a fresh or pooled connection.
    pub(super) unnamed_stale: UnnamedStale,
    /// Whether a simple-query statement forwarded on this socket may have left
    /// session-level state behind (a `SET`, temp table, `LISTEN`, advisory
    /// lock, …). Used only by the conditional-reset optimisation
    /// (`pool_mode.skip_clean_reset`): a connection is eligible to be parked
    /// WITHOUT running the reset query only when it is provably clean —
    /// `!dirty && prepared.is_empty() && unnamed_sig.is_none()`. Set
    /// conservatively (any statement not provably session-neutral sets it), so
    /// the worst outcome of a misclassification is an unnecessary reset, never
    /// leaked state. A batch that closed a named statement sets it too: the
    /// `Close` may have been skipped after an error in the batch. Always
    /// `false` on a fresh/reused connection.
    #[cfg(feature = "pool-modes")]
    pub(super) dirty: bool,
    /// Whether a statement ran on this socket that may have left non-GUC
    /// session state behind (temp tables, advisory locks, cursors, `LISTEN`,
    /// `set_config`, `SetOnAcquire`, untracked unnamed parse, etc.), requiring
    /// `DISCARD ALL` even under `[pool_mode] multiplex_session_settings`.
    #[cfg(feature = "pool-modes")]
    pub(super) non_guc_dirty: bool,
    /// The `guc_digest` (`ParkedSettings::guc_digest`) currently applied on
    /// this socket, preserved across untouched cache-hit leases.
    #[cfg(feature = "pool-modes")]
    pub(super) applied_guc_digest: [u8; 32],
    /// Whether `applied_guc_digest` changed `ROLE` or `SESSION AUTHORIZATION`.
    #[cfg(feature = "pool-modes")]
    pub(super) applied_guc_role: bool,
    /// Domain-separated SHA-256 digest of the last owner identity
    /// `(user, database, role, tenant, GUC digest, role_changed)` that ran on
    /// this socket (Row 14). `None` on a fresh socket.
    #[cfg(feature = "pool-modes")]
    pub(super) owner_key_hash: Option<[u8; 32]>,
    /// Whether the previous owner changed `ROLE` or `SESSION AUTHORIZATION`,
    /// requiring `RESET SESSION AUTHORIZATION; RESET ROLE;` ahead of
    /// `reset_query` when the owner changes (Row 14).
    #[cfg(feature = "pool-modes")]
    pub(super) owner_role_changed: bool,
    /// Deferred owner-change reset pending ahead of the next batch on this
    /// socket (Row 14): pipelined in the same write as the next extended batch.
    #[cfg(feature = "pool-modes")]
    pub(super) pending_owner_reset: bool,
    /// The server reported `in_hot_standby = on` when this socket started
    /// (PostgreSQL 14+): it was a standby then, and writes on it fail until a
    /// promotion completes. `false` when not reported (other PG-wire
    /// backends, pooled sockets).
    pub(super) hot_standby: bool,
    /// ac858d61400b: a statement that takes a session-level advisory lock
    /// ran on this socket (`takes_session_lock`, see `note_session_locks`), and no
    /// `pg_advisory_unlock_all()` or `DISCARD ALL` has succeeded on it since.
    /// PostgreSQL keeps such locks after ReadyForQuery 'I', so under session
    /// pooling a capped session keeps its tenant's active-query permit while
    /// any of its cached sockets is marked. The locks end with the backend
    /// session, so the mark goes with the socket: a connection that is lost,
    /// or dropped for a replacement, no longer pins the permit. Read only for
    /// capped tenants under session pooling; `false` on a fresh or pooled
    /// connection.
    pub(super) session_locks: bool,
    /// The BackendKeyData (process id, secret key) the backend behind this
    /// socket reported at its startup (the session's startup connection, a
    /// fresh dial, or one leased from the pool, which keeps it while the
    /// socket is parked). The proxy cancels with it what it abandons on the
    /// socket while the backend may still be running it (`abandon_conn`).
    /// `None` when the backend sent none.
    pub(super) backend_key: Option<crate::protocol::CancelKeyData>,
    /// The address the socket is open to, which `backend_key` belongs to.
    pub(super) peer: Option<SocketAddr>,
    /// The socket's place among the connections its session's CancelRequests
    /// go to, taken when the session takes it (`ProxyServer::hold_conn`).
    pub(super) cancel_hold: Option<super::cancel::CancelHold>,
    /// This socket's slot on its node's `max_connections` cap (H-05), which
    /// also counts the node's open connections. Held for its `Drop`:
    /// released when the socket is dropped, or moved into the idle pool with
    /// it (`pool-modes`).
    pub(super) _slot: crate::node_slots::Slot,
    /// This socket's slot under its tenant's `pool_max_connections` (W07);
    /// `None` for a tenant without one. Held and moved like `_slot`.
    pub(super) _tenant_slot: crate::node_slots::Slot,
    /// When the backend connection was opened: `[pool] / [pool_mode]
    /// max_lifetime_secs` count from here (a pooled connection keeps it).
    #[cfg_attr(not(feature = "pool-modes"), allow(dead_code))]
    pub(super) opened_at: std::time::Instant,
    /// Leased from the idle pool without the liveness probe (`[pool]
    /// test_on_acquire = false`), and no request written on it yet: a first
    /// write it refuses reached no backend (`ProxyServer::send_failed`).
    pub(super) unprobed: bool,
    /// Server-side prepared statement signatures (`name -> Parse payload after name\0`)
    /// tracked when `[pool_mode] reset_on_owner_change = true` (Row 14). Boxed
    /// behind `Option` so default connections pay zero heap allocation and keep
    /// `BackendConn` compact.
    #[cfg(feature = "pool-modes")]
    pub(super) prepared_sigs: Option<Box<PreparedSigs>>,
    /// The SQL `PREPARE`d statements (folded names) this socket holds, as
    /// far as the proxy saw (`[pool_mode] prepared_statement_mode =
    /// "track"`).
    pub(super) sql_prepared: HashSet<String>,
}

/// Heap-boxed wrapper for tracked server-side prepared-statement signatures
/// (`name -> Parse payload after name\0`), keeping `BackendConn` inline size
/// down to an `Option<Box<_>>` pointer when `reset_on_owner_change = false`.
#[cfg(feature = "pool-modes")]
#[derive(Default)]
pub(super) struct PreparedSigs(HashMap<String, bytes::Bytes>);

impl BackendConn {
    pub(super) fn new(stream: impl Into<crate::backend::Stream>) -> Self {
        let stream = stream.into();
        let peer = stream.peer_addr().ok();
        Self {
            peer,
            ..Self::opened(stream, std::time::Instant::now())
        }
    }

    /// A connection to a backend opened at `opened_at`.
    fn opened(stream: impl Into<crate::backend::Stream>, opened_at: std::time::Instant) -> Self {
        Self {
            #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
            cache_scope_unsupported: false,
            #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
            cache_scope_verified: None,
            #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
            cache_scope_memo: None,
            #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
            settings_baseline: true,
            #[cfg(all(test, any(feature = "query-cache", feature = "edge-proxy")))]
            cache_scope_test_override: None,
            stream: stream.into(),
            response_buf: BytesMut::new(),
            prepared: HashSet::new(),
            stale: HashSet::new(),
            gucs_synced: None,
            gucs_role: false,
            unnamed_sig: None,
            unnamed_untracked: false,
            unnamed_stale: UnnamedStale::default(),
            #[cfg(feature = "pool-modes")]
            dirty: false,
            #[cfg(feature = "pool-modes")]
            non_guc_dirty: false,
            #[cfg(feature = "pool-modes")]
            applied_guc_digest: [0; 32],
            #[cfg(feature = "pool-modes")]
            applied_guc_role: false,
            #[cfg(feature = "pool-modes")]
            owner_key_hash: None,
            #[cfg(feature = "pool-modes")]
            owner_role_changed: false,
            #[cfg(feature = "pool-modes")]
            pending_owner_reset: false,
            hot_standby: false,
            session_locks: false,
            backend_key: None,
            peer: None,
            cancel_hold: None,
            _slot: None,
            _tenant_slot: None,
            opened_at,
            unprobed: false,
            #[cfg(feature = "pool-modes")]
            prepared_sigs: None,
            sql_prepared: HashSet::new(),
        }
    }

    /// A connection that holds a node slot (H-05).
    pub(super) fn with_slot(
        stream: impl Into<crate::backend::Stream>,
        slot: crate::node_slots::Slot,
    ) -> Self {
        Self {
            _slot: slot,
            ..Self::new(stream)
        }
    }

    /// A connection leased from the idle pool: it keeps its slots, its
    /// BackendKeyData and when it was opened. `unprobed`: leased without
    /// the liveness probe.
    #[cfg(feature = "pool-modes")]
    pub(super) fn leased(conn: crate::pool::PooledBackendConn, unprobed: bool) -> Self {
        Self {
            _slot: conn.slot,
            _tenant_slot: conn.tenant_slot,
            backend_key: conn.backend_key,
            peer: conn.peer.or_else(|| conn.stream.peer_addr().ok()),
            applied_guc_digest: conn.settings.guc_digest,
            applied_guc_role: conn.settings.guc_role,
            unprobed,
            ..Self::opened(conn.stream, conn.opened_at)
        }
    }

    /// The pool's form of this connection, to park it.
    #[cfg(feature = "pool-modes")]
    pub(super) fn into_pooled(
        self,
        settings: crate::pool::ParkedSettings,
    ) -> crate::pool::PooledBackendConn {
        crate::pool::PooledBackendConn {
            stream: self.stream,
            slot: self._slot,
            tenant_slot: self._tenant_slot,
            backend_key: self.backend_key,
            peer: self.peer,
            settings,
            opened_at: self.opened_at,
        }
    }

    /// Compute the domain-separated owner identity digest for Row 14
    /// (`[pool_mode] reset_on_owner_change`). Any change in user, database,
    /// effective role, tenant, session GUC state, or role-change flag produces
    /// a distinct 256-bit digest so state never leaks across identities.
    #[cfg(all(test, feature = "pool-modes"))]
    pub(crate) fn compute_owner_identity_digest(
        user: &str,
        database: &str,
        role: Option<&str>,
        tenant: Option<&str>,
        guc_digest: [u8; 32],
        has_role_change: bool,
    ) -> [u8; 32] {
        use sha2::{Digest, Sha256};
        let mut hasher = Sha256::new();
        hasher.update(b"helios.pool.owner.v1\0");
        for part in [user, database, role.unwrap_or(""), tenant.unwrap_or("")] {
            hasher.update((part.len() as u32).to_be_bytes());
            hasher.update(part.as_bytes());
        }
        hasher.update(guc_digest);
        hasher.update([u8::from(has_role_change)]);
        hasher.finalize().into()
    }

    /// Compute the domain-separated digest for a full Row 14 [`crate::pool::PoolOwnerKey`]
    /// including user, database, role, tenant, canonical startup options digest,
    /// applied GUC digest, and role-change flag.
    #[cfg(feature = "pool-modes")]
    pub(crate) fn owner_key_digest(owner: &crate::pool::PoolOwnerKey) -> [u8; 32] {
        use sha2::{Digest, Sha256};
        let mut hasher = Sha256::new();
        hasher.update(b"helios.pool.owner.v2\0");
        for part in [
            owner.user.as_str(),
            owner.database.as_str(),
            owner.role.as_deref().unwrap_or(""),
            owner.tenant.as_deref().unwrap_or(""),
        ] {
            hasher.update((part.len() as u32).to_be_bytes());
            hasher.update(part.as_bytes());
        }
        hasher.update(owner.startup_options_digest);
        hasher.update(owner.guc_digest);
        hasher.update([u8::from(owner.has_role_change)]);
        match owner.session_id {
            Some(sid) => {
                hasher.update([1u8]);
                hasher.update(sid.as_bytes());
            }
            None => hasher.update([0u8]),
        }
        hasher.finalize().into()
    }

    /// Look up a tracked server-side prepared-statement signature by name.
    #[cfg(feature = "pool-modes")]
    pub(super) fn prepared_sigs_get(&self, name: &str) -> Option<&bytes::Bytes> {
        self.prepared_sigs.as_deref().and_then(|m| m.0.get(name))
    }

    #[cfg(feature = "pool-modes")]
    pub(super) fn prepared_sigs_contains(&self, name: &str) -> bool {
        self.prepared_sigs
            .as_deref()
            .is_some_and(|m| m.0.contains_key(name))
    }

    #[cfg(feature = "pool-modes")]
    pub(super) fn prepared_sigs_insert(&mut self, name: String, sig: bytes::Bytes) {
        self.prepared_sigs
            .get_or_insert_with(Default::default)
            .0
            .insert(name, sig);
    }

    #[cfg(feature = "pool-modes")]
    pub(super) fn prepared_sigs_remove(&mut self, name: &str) -> Option<bytes::Bytes> {
        self.prepared_sigs
            .as_deref_mut()
            .and_then(|m| m.0.remove(name))
    }

    #[cfg(feature = "pool-modes")]
    pub(super) fn prepared_sigs_clear(&mut self) {
        if let Some(m) = self.prepared_sigs.as_deref_mut() {
            m.0.clear();
        }
    }

    #[cfg(feature = "pool-modes")]
    pub(super) fn prepared_sigs_is_empty(&self) -> bool {
        self.prepared_sigs.as_deref().is_none_or(|m| m.0.is_empty())
    }

    #[cfg(feature = "pool-modes")]
    pub(super) fn set_prepared_sigs(&mut self, map: HashMap<String, bytes::Bytes>) {
        self.prepared_sigs = if map.is_empty() {
            None
        } else {
            Some(Box::new(PreparedSigs(map)))
        };
    }

    #[cfg(feature = "pool-modes")]
    pub(super) fn take_prepared_sigs(&mut self) -> HashMap<String, bytes::Bytes> {
        self.prepared_sigs.take().map(|m| m.0).unwrap_or_default()
    }

    #[cfg(feature = "pool-modes")]
    pub(super) fn prepared_sigs_mut(&mut self) -> &mut HashMap<String, bytes::Bytes> {
        &mut self.prepared_sigs.get_or_insert_with(Default::default).0
    }

    /// Encode the wire `Query` frame(s) that reset session state on an owner
    /// change. When `role_changed` is `true`, emits **two** separate `Query`
    /// frames (`RESET SESSION AUTHORIZATION; RESET ROLE;` then `<reset_query>`)
    /// because PostgreSQL treats a single multi-statement `Query` as an
    /// implicit transaction block and rejects `DISCARD ALL` inside it with
    /// SQLSTATE `25001`.
    #[cfg(feature = "pool-modes")]
    pub(crate) fn build_owner_reset_wire(reset_query: &str, role_changed: bool) -> Vec<u8> {
        fn push_query(out: &mut Vec<u8>, sql: &str) {
            let len = (4 + sql.len() + 1) as u32;
            out.push(b'Q');
            out.extend_from_slice(&len.to_be_bytes());
            out.extend_from_slice(sql.as_bytes());
            out.push(0);
        }
        let base = if reset_query.trim().is_empty() {
            "DISCARD ALL"
        } else {
            reset_query.trim()
        };
        let mut wire = Vec::with_capacity(if role_changed {
            52 + base.len()
        } else {
            6 + base.len()
        });
        if role_changed {
            push_query(&mut wire, "RESET SESSION AUTHORIZATION; RESET ROLE;");
        }
        push_query(&mut wire, base);
        wire
    }

    /// Count the number of PG wire `Query` frames emitted by
    /// [`Self::build_owner_reset_wire`].
    #[cfg(feature = "pool-modes")]
    pub(crate) fn count_owner_reset_frames(wire: &[u8]) -> usize {
        let mut pos = 0usize;
        let mut count = 0usize;
        while pos + 5 <= wire.len() {
            let len =
                u32::from_be_bytes([wire[pos + 1], wire[pos + 2], wire[pos + 3], wire[pos + 4]])
                    as usize;
            if len < 4 || pos + 1 + len > wire.len() {
                break;
            }
            if wire[pos] == b'Q' {
                count += 1;
            }
            pos += 1 + len;
        }
        count
    }

    /// Decide whether switching this connection to `new_owner_hash` requires a
    /// pipelined reset frame (Row 14): same owner on a clean socket skips the
    /// reset; any owner change or pending reset emits a reset frame. Do NOT
    /// reset mid-lease solely because `self.non_guc_dirty || self.session_locks`
    /// became `true` during the current client's active transaction — pool
    /// checkout (`ConnectionOwnerState::needs_reset_for`) sets
    /// `self.pending_owner_reset` for the next borrower.
    #[cfg(feature = "pool-modes")]
    pub(crate) fn plan_owner_transition(
        &mut self,
        new_owner_hash: [u8; 32],
        new_owner_role_changed: bool,
        reset_query: &str,
    ) -> Option<Vec<u8>> {
        let same_owner = self.owner_key_hash == Some(new_owner_hash);
        let fresh_clean = self.owner_key_hash.is_none()
            && !self.pending_owner_reset
            && !self.dirty
            && !self.non_guc_dirty
            && !self.session_locks;
        let needs_reset = self.pending_owner_reset || (!fresh_clean && !same_owner);
        if needs_reset {
            let role_reset = self.owner_role_changed || self.applied_guc_role;
            let wire = Self::build_owner_reset_wire(reset_query, role_reset);
            self.owner_key_hash = Some(new_owner_hash);
            self.owner_role_changed = new_owner_role_changed;
            self.pending_owner_reset = false;
            self.dirty = false;
            self.non_guc_dirty = false;
            self.session_locks = false;
            self.prepared.clear();
            self.prepared_sigs_clear();
            self.stale.clear();
            self.unnamed_sig = None;
            self.unnamed_untracked = false;
            self.unnamed_stale = UnnamedStale::default();
            Some(wire)
        } else {
            self.owner_key_hash = Some(new_owner_hash);
            self.owner_role_changed |= new_owner_role_changed;
            None
        }
    }

    /// A simple Query reached this socket (the client's, or one the proxy
    /// runs itself: mirrored or restored settings, a replayed statement):
    /// the backend destroyed its unnamed statement and portal.
    pub(super) fn unnamed_destroyed(&mut self) {
        self.unnamed_sig = None;
        self.unnamed_untracked = false;
        self.unnamed_stale = UnnamedStale::default();
        // A simple Query reached the socket: it may have changed settings.
        self.forget_cache_scope();
    }

    /// A simple Query of the sharded paths reached this socket. What it left
    /// there is not tracked, so the socket is reset before it is parked.
    pub(super) fn ran_sharded(&mut self) {
        self.unnamed_destroyed();
        #[cfg(feature = "pool-modes")]
        {
            self.dirty = true;
            self.non_guc_dirty = true;
        }
    }

    /// Something other than a proven cacheable read reached the socket (a
    /// statement that may change its settings): the next cached read proves
    /// them again.
    pub(super) fn forget_cache_scope(&mut self) {
        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
        {
            self.cache_scope_memo = None;
            self.settings_baseline = false;
        }
    }

    /// A statement that leaves the settings as they were (the settings proof
    /// itself, a proven cacheable read) reached the socket through a path
    /// that calls [`Self::unnamed_destroyed`]: keep what was known about the
    /// settings before it.
    pub(super) fn unnamed_destroyed_keeping_settings(&mut self) {
        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
        let kept = (self.cache_scope_memo.take(), self.settings_baseline);
        self.unnamed_destroyed();
        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
        {
            (self.cache_scope_memo, self.settings_baseline) = kept;
        }
    }
}

/// A settings proof kept for reuse ([`BackendConn::cache_scope_memo`]).
#[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
#[derive(Debug, Clone, Copy)]
pub(super) struct CacheScopeMemo {
    /// The proven namespace.
    pub(super) namespace: [u8; 32],
    /// The session startup digest it was computed with: a pooled
    /// connection's proof carries over only to a borrower with the same one.
    pub(super) startup: [u8; 32],
    /// When it was proven.
    pub(super) at: std::time::Instant,
    /// The session's ParameterStatus count then
    /// ([`ClientSession::parameter_changes`]): any ParameterStatus since
    /// retires the memo.
    pub(super) parameter_changes: u64,
}

/// Which unnamed objects a backend socket may still hold after the session's
/// were destroyed without it. PostgreSQL destroys the unnamed statement at
/// every simple `Query` and every unnamed `Parse` before it runs or parses
/// anything, so even one that fails leaves none, and the unnamed portal at
/// every simple `Query` (it outlives its cycle only inside a transaction
/// block). A request the proxy refuses or answers without that socket (the
/// rate limiter, an open circuit, the tenant's active-query cap or a cancel
/// of its wait, a cache or plugin answer, the aborted-transaction emulation),
/// or a Query another of the session's sockets runs, leaves the older ones
/// in place there: a later Bind or Describe of the unnamed statement, or an
/// Execute of the unnamed portal, with no Parse or Bind of its own would run
/// them where PostgreSQL answers 26000 or 34000. They are closed before a
/// batch could use them (`forward_extended_batch`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct UnnamedStale {
    pub(super) statement: bool,
    pub(super) portal: bool,
}

impl UnnamedStale {
    /// What an unnamed `Parse` destroys.
    pub(super) const STATEMENT: Self = Self {
        statement: true,
        portal: false,
    };

    /// What a simple `Query` destroys, the session in a transaction block
    /// (`in_block`) or not.
    pub(super) fn query(in_block: bool) -> Self {
        Self {
            statement: true,
            portal: in_block,
        }
    }

    pub(super) fn any(self) -> bool {
        self.statement || self.portal
    }
}

/// RAII teardown for one client connection. Its `Drop` deregisters the session
/// from `state.sessions`, bumps the connections-closed metric, and reclaims the
/// session's L1 query cache — running on a normal return AND on a panic unwind,
/// so a panic in negotiation/startup/the query loop can never leak the session
/// entry (which would inflate the active-session gauge and stall graceful
/// drains). All operations are synchronous, so they are valid inside `Drop`.
pub(super) struct SessionGuard {
    pub(super) state: Arc<ServerState>,
    pub(super) session_id: Uuid,
    /// Owned client-connection permit taken by admission control once the
    /// connection's first startup message is classified (`None` when
    /// `[limits] max_client_connections = 0`, i.e. no cap, or for a
    /// `CancelRequest`, which never consumes one). Held here purely so that
    /// dropping the guard returns the slot — on a normal return AND on a panic
    /// unwind, which a release at the end of `handle_client` would miss.
    pub(super) _client_slot: Option<tokio::sync::OwnedSemaphorePermit>,
    /// H-05: the session's slot under its tenant's client cap, released the
    /// same way (`None` when the tenant has no cap or is not known).
    pub(super) _tenant_slot: Option<tokio::sync::OwnedSemaphorePermit>,
}

impl Drop for SessionGuard {
    fn drop(&mut self) {
        if let Some((_, session)) = self.state.sessions.remove(&self.session_id) {
            // Release any post-auth per-tenant client slot immediately on teardown.
            let _ = session.tenant_client_slot.lock().take();
            // The BackendKeyData relayed to it no longer names this session
            // for a CancelRequest that may end a tenant active-query wait.
            if let Some(key) = session.cancel_key.get() {
                self.state.tenant_slots.session_key_ended_v32(key);
            }
        }
        if let Some(migrate) = self.state.session_migrate.as_ref() {
            migrate.forget_session(&self.session_id);
        }
        self.state
            .metrics
            .connections_closed
            .fetch_add(1, Ordering::Relaxed);
        if crate::runtime::is_tpc_worker() {
            super::worker_local::flush_to(&self.state.metrics);
        }
        // Reclaim the per-connection L1 query cache (keyed by the session's
        // first u64); without this an abandoned cache leaks under churn.
        #[cfg(feature = "query-cache")]
        if let Some(ref qc) = self.state.query_cache {
            qc.remove_l1_cache(self.session_id.as_u64_pair().0);
        }
    }
}

/// Resolves once the server has begun its shutdown drain
/// ([`ServerState::draining`], set by `ProxyServer::begin_drain` on SIGTERM
/// or SIGINT). A session awaits it next to its client read only while it
/// waits at a point where ending it loses nothing (no transaction, cycle,
/// COPY or partly received request), so a drain closes idle sessions at once
/// instead of waiting for their clients to leave.
///
/// The session's task waker is left in [`ClientSession::drain_waker`];
/// `begin_drain` sets the flag first and wakes it afterwards, and the flag is
/// read again here after the waker is stored, so a drain that begins between
/// the two is never missed.
pub(super) struct DrainSignal<'a> {
    pub(super) state: &'a ServerState,
    pub(super) session: &'a ClientSession,
}

impl std::future::Future for DrainSignal<'_> {
    type Output = ();

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<()> {
        use std::sync::atomic::Ordering;
        if self.state.draining.load(Ordering::Relaxed) {
            return std::task::Poll::Ready(());
        }
        {
            let mut slot = self.session.drain_waker.lock();
            if !slot.as_ref().is_some_and(|w| w.will_wake(cx.waker())) {
                *slot = Some(cx.waker().clone());
            }
        }
        if self.state.draining.load(Ordering::SeqCst) {
            std::task::Poll::Ready(())
        } else {
            std::task::Poll::Pending
        }
    }
}

#[cfg(test)]
mod sharded_tx_tests {
    use super::super::sharding_relay::ShardUse;
    use super::*;

    #[test]
    fn sharded_tx_state_shares_one_lock_and_clears_together() {
        let session = ClientSession::new_for_test();
        session
            .sharded_tx_participants()
            .push(("a:5432".into(), ShardUse::Read));
        session.sharded_tx_ref_guc().insert("a:5432".into());
        session.sharded_tx_begin().push_str("BEGIN");
        {
            let tx = session.sharded_tx();
            assert_eq!(tx.participants.len(), 1);
            assert!(tx.ref_guc.contains("a:5432"));
            assert_eq!(tx.begin, "BEGIN");
            // One lock: a field accessor cannot be taken while the state is held.
            assert!(session.sharded_tx.try_lock().is_none());
        }

        // Inside a transaction nothing is cleared.
        session.sharded_tx_clear_if_idle(true);
        assert_eq!(session.sharded_tx_participants().len(), 1);

        // Idle: participants and reference GUCs go together (no nested lock).
        session.sharded_tx_clear_if_idle(false);
        {
            let tx = session.sharded_tx();
            assert!(tx.participants.is_empty());
            assert!(tx.ref_guc.is_empty());
            assert_eq!(tx.begin, "BEGIN", "begin is reset by the next statement");
        }

        // Idle without participants leaves the reference GUCs alone.
        session.sharded_tx_ref_guc().insert("b:5432".into());
        session.sharded_tx_clear_if_idle(false);
        assert!(session.sharded_tx_ref_guc().contains("b:5432"));

        session
            .sharded_tx_participants()
            .push(("b:5432".into(), ShardUse::Wrote));
        session.sharded_tx_clear();
        let tx = session.sharded_tx();
        assert!(tx.participants.is_empty() && tx.ref_guc.is_empty());
    }
}
