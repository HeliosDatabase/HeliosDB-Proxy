//! Session owner identity and owner-change reset tracking for pooled backend
//! connections (Row 14).
//!
//! When a pooled connection is reused in Transaction or Statement pooling mode,
//! tracking the exact last session owner allows the caller to:
//!
//! - Skip redundant `DISCARD ALL` / `RESET ALL` round-trips when the same
//!   owner reuses a connection it already owns cleanly.
//! - Fail-closed detect *any* owner change across user, database, effective
//!   role, tenant, startup options, applied session GUC digest, or logical
//!   session ID so the next statement batches a reset before execution with
//!   zero cross-owner state leakage.

use std::collections::HashMap;

use sha2::{Digest, Sha256};
use uuid::Uuid;

/// Complete logical session owner identity for a pooled backend connection.
///
/// Equality is exact across every field so no cross-owner false negative is
/// possible across user, database, role, tenant, startup options, applied
/// session GUCs, or (when set) logical client session boundaries.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PoolOwnerKey {
    /// Authenticated backend user name (exact, case-sensitive).
    pub user: String,
    /// Target database name (exact, case-sensitive).
    pub database: String,
    /// Effective active role (`SET ROLE`, startup `role`, or mapped auth role),
    /// if explicitly present.
    pub role: Option<String>,
    /// Logical tenant identifier (`TenantPlan::id()` or startup tenant), if any.
    pub tenant: Option<String>,
    /// Domain-separated SHA-256 digest of canonicalized startup parameters
    /// (`search_path`, `options`, `TimeZone`, `default_transaction_read_only`,
    /// `role`, `app.*`, etc.). `[0; 32]` when no semantic startup parameters
    /// were supplied.
    pub startup_options_digest: [u8; 32],
    /// Domain-separated SHA-256 digest of applied session-level `SET` GUCs
    /// (`[0; 32]` when at baseline).
    pub guc_digest: [u8; 32],
    /// Whether session-level settings changed `ROLE` or
    /// `SESSION AUTHORIZATION` (which `RESET ALL` alone does not clear).
    pub has_role_change: bool,
    /// Optional per-client-session UUID isolating session-private backend state
    /// (temp tables, cursors, advisory locks, unnamed statements) between
    /// distinct client sessions sharing the same principal.
    pub session_id: Option<Uuid>,
}

impl PoolOwnerKey {
    /// Build a [`PoolOwnerKey`] from explicit principal fields and raw startup
    /// parameters (at baseline GUC state; chain [`Self::with_guc_state`] when
    /// session-level `SET`s are multiplexed).
    ///
    /// If `role` is `None` and `startup_vars` contains a `role` parameter
    /// (matched ASCII case-insensitively), that value is captured in `role` in
    /// addition to being folded into `startup_options_digest`.
    pub fn from_startup_vars(
        user: impl Into<String>,
        database: impl Into<String>,
        role: Option<String>,
        tenant: Option<String>,
        startup_vars: &HashMap<String, String>,
        session_id: Option<Uuid>,
    ) -> Self {
        let resolved_role = role.or_else(|| {
            startup_vars
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case("role"))
                .map(|(_, v)| v.clone())
        });
        let startup_options_digest = Self::startup_options_digest(startup_vars);
        Self {
            user: user.into(),
            database: database.into(),
            role: resolved_role,
            tenant,
            startup_options_digest,
            guc_digest: [0u8; 32],
            has_role_change: false,
            session_id,
        }
    }

    /// Attach session-level GUC state (`guc_digest` and `has_role_change`) to
    /// this owner key.
    pub fn with_guc_state(mut self, guc_digest: [u8; 32], has_role_change: bool) -> Self {
        self.guc_digest = guc_digest;
        self.has_role_change = has_role_change;
        self
    }

    /// Compute a collision-resistant, order-independent SHA-256 digest of all
    /// semantic startup parameters in `startup_vars`.
    ///
    /// Excluded parameters (matching `ProxyServer::startup_settings`):
    /// - `user` and `database` (represented directly as struct fields)
    /// - `application_name` (cosmetic, affects no query result)
    /// - `_pq_.*` (wire protocol extensions, not session GUCs)
    /// - `helios.min_lsn` and `helios.resume_token` (proxy-only causal markers)
    ///
    /// Returns `[0; 32]` when no semantic startup parameters are present.
    pub fn startup_options_digest(startup_vars: &HashMap<String, String>) -> [u8; 32] {
        let mut entries: Vec<(String, &str)> = startup_vars
            .iter()
            .filter_map(|(name, value)| {
                let is = |other: &str| name.eq_ignore_ascii_case(other);
                if is("user")
                    || is("database")
                    || is("application_name")
                    || is("helios.min_lsn")
                    || is("helios.resume_token")
                    || name.starts_with("_pq_.")
                {
                    return None;
                }
                Some((name.to_ascii_lowercase(), value.as_str()))
            })
            .collect();

        if entries.is_empty() {
            return [0u8; 32];
        }

        entries.sort_unstable();

        let mut hasher = Sha256::new();
        hasher.update(b"helios::pool::owner::startup_options::v1\0");
        hasher.update((entries.len() as u64).to_le_bytes());
        for (name, value) in entries {
            hasher.update((name.len() as u64).to_le_bytes());
            hasher.update(name.as_bytes());
            hasher.update((value.len() as u64).to_le_bytes());
            hasher.update(value.as_bytes());
        }
        let mut digest: [u8; 32] = hasher.finalize().into();
        // Reserve `[0; 32]` exclusively for the empty startup-options set.
        if digest == [0u8; 32] {
            digest[0] = 1;
        }
        digest
    }

    /// Returns `true` when two keys share the exact same authentication and
    /// configuration principal (everything except `session_id`).
    pub fn principal_matches(&self, other: &Self) -> bool {
        self.user == other.user
            && self.database == other.database
            && self.role == other.role
            && self.tenant == other.tenant
            && self.startup_options_digest == other.startup_options_digest
            && self.guc_digest == other.guc_digest
            && self.has_role_change == other.has_role_change
    }
}

/// Per-connection server-side state persisted across pool park and direct
/// handoff when `[pool_mode] reset_on_owner_change = true` (Row 14).
///
/// Stored behind `Option<Box<...>>` on [`ConnectionOwnerState`] so the default
/// pool path pays zero heap allocation while keeping
/// `size_of::<ConnectionOwnerState>() <= 24`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PooledPreparedState {
    /// Named server-side prepared statements alive on the backend socket:
    /// `name -> canonical Parse signature bytes (sql\0 + param count + param OIDs)`.
    /// An empty signature means the statement name may exist on the backend
    /// with an unknown definition (must be closed before re-parse or bind).
    pub statements: HashMap<String, bytes::Bytes>,
    /// Unnamed statement signature currently alive on the backend socket, if known.
    pub unnamed_sig: Option<bytes::Bytes>,
    /// Whether the backend may hold an unnamed statement whose signature is untracked.
    pub unnamed_untracked: bool,
    /// Whether the connection carries dirty non-GUC session state (temp tables,
    /// cursors, locks, `LISTEN`, untracked unnamed statement, etc.).
    pub non_guc_dirty: bool,
    /// Whether the connection carries any dirty session state.
    pub dirty: bool,
    /// Whether the previous owner changed `ROLE` or `SESSION AUTHORIZATION`.
    pub role_changed: bool,
    /// Whether session-level advisory locks may be held on the socket.
    pub session_locks: bool,
}

/// Per-connection owner tracking state stored on pooled entries and live
/// backend connections for owner-change reset decisions (Row 14).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConnectionOwnerState {
    last_owner: Option<Box<PoolOwnerKey>>,
    /// Server-side prepared statement map and dirty metadata persisted across
    /// pool park/handoff when `[pool_mode] reset_on_owner_change = true`.
    prepared: Option<Box<PooledPreparedState>>,
    /// True when the last owner may have left session-scoped state on the
    /// backend connection that has not yet been cleared by `DISCARD ALL` /
    /// `RESET ALL`.
    reset_pending_on_owner_change: bool,
}

impl ConnectionOwnerState {
    /// Clean state with no recorded owner yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// Clean state initialized with `owner` (for example, a freshly dialed or
    /// freshly reset connection).
    pub fn with_owner(owner: PoolOwnerKey) -> Self {
        Self {
            last_owner: Some(Box::new(owner)),
            prepared: None,
            reset_pending_on_owner_change: false,
        }
    }

    /// The last recorded session owner, if known.
    pub fn last_owner(&self) -> Option<&PoolOwnerKey> {
        self.last_owner.as_deref()
    }

    /// Inspect persisted server-side prepared-statement state, if any.
    pub fn prepared_state(&self) -> Option<&PooledPreparedState> {
        self.prepared.as_deref()
    }

    /// Store or clear persisted server-side prepared-statement state.
    pub fn set_prepared_state(&mut self, prepared: Option<Box<PooledPreparedState>>) {
        self.prepared = prepared;
    }

    /// Take ownership of persisted server-side prepared-statement state.
    pub fn take_prepared_state(&mut self) -> Option<Box<PooledPreparedState>> {
        self.prepared.take()
    }

    /// Fail-closed check whether `owner` differs from the connection's last
    /// recorded owner.
    ///
    /// Returns `true` when no owner has been recorded yet (`None`) OR when any
    /// field of [`PoolOwnerKey`] differs.
    pub fn owner_changed(&self, owner: &PoolOwnerKey) -> bool {
        self.last_owner.as_deref() != Some(owner)
    }

    /// Returns `true` when persisted server-side state indicates non-GUC
    /// session mutations (`CREATE TEMP TABLE`, `LISTEN`, `WITH HOLD` cursors,
    /// SQL `PREPARE`, direct `set_config(..., false)`, untracked `SET`s),
    /// session-level advisory locks, or a live unnamed prepared statement that
    /// must be cleared by a full reset even when the next borrower shares the
    /// exact same [`PoolOwnerKey`].
    pub fn has_same_owner_reset_state(&self) -> bool {
        self.prepared.as_deref().is_some_and(|ps| {
            ps.non_guc_dirty || ps.session_locks || ps.unnamed_sig.is_some() || ps.unnamed_untracked
        })
    }

    /// Returns `true` when the connection must execute (or batch) a reset
    /// before running statements for `owner`: either because the previous
    /// lease left non-GUC session state or session advisory locks (fail-closed
    /// even for the same owner), OR because the connection carries un-reset
    /// session state and `owner` differs from the owner that produced it.
    pub fn needs_reset_for(&self, owner: &PoolOwnerKey) -> bool {
        self.has_same_owner_reset_state()
            || (self.reset_pending_on_owner_change && self.owner_changed(owner))
    }

    /// Whether un-reset session state is currently pending on this connection.
    pub fn is_dirty(&self) -> bool {
        self.reset_pending_on_owner_change
    }

    /// Record `owner` as the current owner of this connection.
    pub fn mark_owner(&mut self, owner: PoolOwnerKey) {
        self.last_owner = Some(Box::new(owner));
    }

    /// Mark that the current owner may have modified session state that must be
    /// reset if a different owner subsequently leases this connection.
    pub fn mark_dirty(&mut self) {
        self.reset_pending_on_owner_change = true;
    }

    /// Record that a full reset (`DISCARD ALL` / fallback reset) succeeded on
    /// this connection, clearing the pending-reset flag, persisted prepared
    /// statement map, and optionally binding the new `owner`.
    pub fn mark_reset_complete(&mut self, owner: Option<PoolOwnerKey>) {
        self.reset_pending_on_owner_change = false;
        self.prepared = None;
        self.last_owner = owner.map(Box::new);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_vars() -> HashMap<String, String> {
        HashMap::from([
            ("user".to_string(), "alice".to_string()),
            ("database".to_string(), "appdb".to_string()),
            ("TimeZone".to_string(), "UTC".to_string()),
            ("options".to_string(), "-c search_path=public".to_string()),
        ])
    }

    fn base_owner(session_id: Option<Uuid>) -> PoolOwnerKey {
        PoolOwnerKey::from_startup_vars(
            "alice",
            "appdb",
            Some("writer".to_string()),
            Some("acme".to_string()),
            &base_vars(),
            session_id,
        )
    }

    #[test]
    fn unknown_owner_fails_closed() {
        let state = ConnectionOwnerState::new();
        let owner = base_owner(None);
        assert!(state.owner_changed(&owner));
        assert!(!state.needs_reset_for(&owner));

        let mut dirty_unknown = ConnectionOwnerState::new();
        dirty_unknown.mark_dirty();
        assert!(dirty_unknown.needs_reset_for(&owner));
    }

    #[test]
    fn same_owner_reuse_skips_reset_even_when_dirty() {
        let sid = Uuid::from_u128(42);
        let owner = base_owner(Some(sid));
        let mut state = ConnectionOwnerState::with_owner(owner.clone());
        state.mark_dirty();

        assert!(!state.owner_changed(&owner));
        assert!(!state.needs_reset_for(&owner));
        assert!(state.is_dirty());
    }

    #[test]
    fn same_owner_resets_when_non_guc_dirty_or_session_locks() {
        let owner = base_owner(None);

        // Clean prepared-statement signatures and `dirty == true` alone stay reusable.
        let mut stmt_only = ConnectionOwnerState::with_owner(owner.clone());
        stmt_only.mark_dirty();
        let mut stmts = HashMap::new();
        stmts.insert("P_0".to_string(), bytes::Bytes::from_static(b"SELECT 1\0"));
        stmt_only.set_prepared_state(Some(Box::new(PooledPreparedState {
            statements: stmts,
            dirty: true,
            non_guc_dirty: false,
            session_locks: false,
            ..Default::default()
        })));
        assert!(!stmt_only.has_same_owner_reset_state());
        assert!(!stmt_only.needs_reset_for(&owner));

        // `non_guc_dirty` forces a fail-closed reset even for the exact same owner.
        let mut non_guc = ConnectionOwnerState::with_owner(owner.clone());
        non_guc.set_prepared_state(Some(Box::new(PooledPreparedState {
            non_guc_dirty: true,
            ..Default::default()
        })));
        assert!(non_guc.has_same_owner_reset_state());
        assert!(non_guc.needs_reset_for(&owner));

        // `session_locks` forces a fail-closed reset even for the exact same owner.
        let mut locks = ConnectionOwnerState::with_owner(owner.clone());
        locks.set_prepared_state(Some(Box::new(PooledPreparedState {
            session_locks: true,
            ..Default::default()
        })));
        assert!(locks.has_same_owner_reset_state());
        assert!(locks.needs_reset_for(&owner));

        // Clearing via `mark_reset_complete` clears the guard.
        locks.mark_reset_complete(Some(owner.clone()));
        assert!(!locks.has_same_owner_reset_state());
        assert!(!locks.needs_reset_for(&owner));

        // Tracked or untracked unnamed statements also force a fail-closed reset
        // even for the exact same owner, while named `statements` alone do not.
        let mut unnamed_tracked = ConnectionOwnerState::with_owner(owner.clone());
        unnamed_tracked.set_prepared_state(Some(Box::new(PooledPreparedState {
            unnamed_sig: Some(bytes::Bytes::from_static(b"sig")),
            ..Default::default()
        })));
        assert!(unnamed_tracked.has_same_owner_reset_state());
        assert!(unnamed_tracked.needs_reset_for(&owner));

        let mut unnamed_untracked = ConnectionOwnerState::with_owner(owner.clone());
        unnamed_untracked.set_prepared_state(Some(Box::new(PooledPreparedState {
            unnamed_untracked: true,
            ..Default::default()
        })));
        assert!(unnamed_untracked.has_same_owner_reset_state());
        assert!(unnamed_untracked.needs_reset_for(&owner));
    }

    #[test]
    fn zero_false_negatives_across_user_database_role_tenant_and_options() {
        let sid = Uuid::from_u128(100);
        let original = base_owner(Some(sid));
        let mut state = ConnectionOwnerState::with_owner(original.clone());
        state.mark_dirty();

        // 1. User change (including boundary-shift concatenation trap)
        let mut diff_user = original.clone();
        diff_user.user = "bob".to_string();
        assert!(state.owner_changed(&diff_user));
        assert!(state.needs_reset_for(&diff_user));

        let split_a = PoolOwnerKey::from_startup_vars("ab", "c", None, None, &HashMap::new(), None);
        let split_b = PoolOwnerKey::from_startup_vars("a", "bc", None, None, &HashMap::new(), None);
        assert!(ConnectionOwnerState::with_owner(split_a).owner_changed(&split_b));

        // 2. Database change (case-sensitive)
        let mut diff_db = original.clone();
        diff_db.database = "AppDB".to_string();
        assert!(state.owner_changed(&diff_db));
        assert!(state.needs_reset_for(&diff_db));

        // 3. Role change (`Some` -> `Some`, `Some` -> `None`, startup `role`)
        let mut diff_role = original.clone();
        diff_role.role = Some("reader".to_string());
        assert!(state.owner_changed(&diff_role));
        assert!(state.needs_reset_for(&diff_role));

        let mut no_role = original.clone();
        no_role.role = None;
        assert!(state.owner_changed(&no_role));
        assert!(state.needs_reset_for(&no_role));

        let mut startup_role_vars = base_vars();
        startup_role_vars.insert("ROLE".to_string(), "auditor".to_string());
        let startup_role_owner = PoolOwnerKey::from_startup_vars(
            "alice",
            "appdb",
            None,
            Some("acme".to_string()),
            &startup_role_vars,
            Some(sid),
        );
        assert_eq!(startup_role_owner.role.as_deref(), Some("auditor"));
        assert!(state.owner_changed(&startup_role_owner));

        // 4. Tenant change (`Some` -> `Some`, `Some` -> `None`)
        let mut diff_tenant = original.clone();
        diff_tenant.tenant = Some("globex".to_string());
        assert!(state.owner_changed(&diff_tenant));
        assert!(state.needs_reset_for(&diff_tenant));

        let mut no_tenant = original.clone();
        no_tenant.tenant = None;
        assert!(state.owner_changed(&no_tenant));
        assert!(state.needs_reset_for(&no_tenant));

        // 5. Startup options changes (value edit, added key, removed key)
        let mut diff_tz_vars = base_vars();
        diff_tz_vars.insert("TimeZone".to_string(), "America/New_York".to_string());
        let diff_tz = PoolOwnerKey::from_startup_vars(
            "alice",
            "appdb",
            Some("writer".to_string()),
            Some("acme".to_string()),
            &diff_tz_vars,
            Some(sid),
        );
        assert!(state.owner_changed(&diff_tz));
        assert!(state.needs_reset_for(&diff_tz));

        let mut extra_opt_vars = base_vars();
        extra_opt_vars.insert("work_mem".to_string(), "64MB".to_string());
        let extra_opt = PoolOwnerKey::from_startup_vars(
            "alice",
            "appdb",
            Some("writer".to_string()),
            Some("acme".to_string()),
            &extra_opt_vars,
            Some(sid),
        );
        assert!(state.owner_changed(&extra_opt));
        assert!(state.needs_reset_for(&extra_opt));

        let mut diff_cli_opts = base_vars();
        diff_cli_opts.insert("options".to_string(), "-c search_path=tenant_b".to_string());
        let diff_opts = PoolOwnerKey::from_startup_vars(
            "alice",
            "appdb",
            Some("writer".to_string()),
            Some("acme".to_string()),
            &diff_cli_opts,
            Some(sid),
        );
        assert!(state.owner_changed(&diff_opts));

        let no_opts = PoolOwnerKey::from_startup_vars(
            "alice",
            "appdb",
            Some("writer".to_string()),
            Some("acme".to_string()),
            &HashMap::new(),
            Some(sid),
        );
        assert_eq!(no_opts.startup_options_digest, [0u8; 32]);
        assert!(state.owner_changed(&no_opts));

        // 6. GUC digest and role-change flag
        let diff_guc = original.clone().with_guc_state([7u8; 32], false);
        assert!(state.owner_changed(&diff_guc));
        assert!(state.needs_reset_for(&diff_guc));

        let diff_role_flag = original.clone().with_guc_state([0u8; 32], true);
        assert!(state.owner_changed(&diff_role_flag));
        assert!(state.needs_reset_for(&diff_role_flag));

        // 7. Distinct logical session IDs for same principal
        let other_sid = base_owner(Some(Uuid::from_u128(101)));
        assert!(original.principal_matches(&other_sid));
        assert!(state.owner_changed(&other_sid));
        assert!(state.needs_reset_for(&other_sid));

        // After reset completes for the new owner, dirty flag clears and owner updates.
        state.mark_reset_complete(Some(other_sid.clone()));
        assert!(!state.is_dirty());
        assert!(!state.owner_changed(&other_sid));
        assert!(!state.needs_reset_for(&other_sid));
        assert!(state.owner_changed(&original));
    }

    #[test]
    fn startup_options_digest_is_case_and_order_independent_and_excludes_non_semantic_keys() {
        let mut vars_a = HashMap::new();
        vars_a.insert("user".to_string(), "alice".to_string());
        vars_a.insert("database".to_string(), "app".to_string());
        vars_a.insert("application_name".to_string(), "svc-a".to_string());
        vars_a.insert("helios.min_lsn".to_string(), "0/100".to_string());
        vars_a.insert("helios.resume_token".to_string(), "tok-a".to_string());
        vars_a.insert("_pq_.report_suffix".to_string(), "on".to_string());
        vars_a.insert("TimeZone".to_string(), "UTC".to_string());
        vars_a.insert("search_path".to_string(), "s1,public".to_string());

        let mut vars_b = HashMap::new();
        vars_b.insert("user".to_string(), "bob".to_string());
        vars_b.insert("database".to_string(), "other".to_string());
        vars_b.insert("application_name".to_string(), "svc-b".to_string());
        vars_b.insert("helios.min_lsn".to_string(), "0/999".to_string());
        vars_b.insert("helios.resume_token".to_string(), "tok-b".to_string());
        vars_b.insert("_pq_.other".to_string(), "off".to_string());
        vars_b.insert("SEARCH_PATH".to_string(), "s1,public".to_string());
        vars_b.insert("timezone".to_string(), "UTC".to_string());

        assert_eq!(
            PoolOwnerKey::startup_options_digest(&vars_a),
            PoolOwnerKey::startup_options_digest(&vars_b)
        );
        assert_ne!(PoolOwnerKey::startup_options_digest(&vars_a), [0u8; 32]);
    }
}
