//! Per-lease result-cache eligibility and backend-less hit gating (Row 17, `SDK-77`).
//!
//! Previously, a session that executed a `SET`, `TEMP TABLE`, `PREPARE`, or
//! function-call-shaped read set a sticky `cache_ineligible` boolean on the
//! `ClientSession` that lasted for the rest of the connection's lifetime even
//! after the transaction ended or the backend connection was reset/returned to
//! the pool.
//!
//! [`LeaseCacheState`] scopes eligibility to the active **backend lease**
//! instead:
//! - Transaction-local effects (`BEGIN`..`COMMIT`/`ROLLBACK`, `SET LOCAL`) are
//!   transient and clear when the transaction completes.
//! - Lease-scoped effects (`SET` GUCs, `SET ROLE`, temp tables, unverified
//!   functions, writes) taint **only the current lease**; `RESET ALL` /
//!   `DISCARD ALL` or acquiring a fresh lease restores eligibility cleanly.
//! - [`RoleScope`] hashes `(database, session_user, effective_role, tenant,
//!   guc_digest)` so [`LeaseCacheState::can_serve_backendless`] never serves a
//!   cached result across roles, tenants, or RLS contexts.

use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};

/// Why the current backend lease cannot consult or populate a shared result cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IneligibilityReason {
    /// Inside an explicit transaction block (`BEGIN`..`COMMIT`/`ROLLBACK`).
    InTransaction,
    /// Transaction-local `SET LOCAL` active until the enclosing transaction ends.
    SetLocalActive,
    /// Lease-scoped session GUC mutation (`SET search_path`, `SET timezone`, ...).
    SessionStateMutation,
    /// Role or authorization change (`SET ROLE`, `SET SESSION AUTHORIZATION`).
    RoleChange,
    /// Unverified function call or `EXPLAIN ANALYZE` that executes under session context.
    UnverifiedFunction,
    /// Temporary relation creation or reference (`CREATE TEMP ...`, `pg_temp`).
    TempObject,
    /// Server-side cursor or session-scoped prepared statement state.
    PreparedCursor,
    /// Generic context-control or unsupported statement.
    ContextControl,
    /// Mutating statement (`INSERT`, `UPDATE`, `DELETE`, DDL, ...).
    WriteStatement,
}

/// Effect of one SQL statement on the current lease's cache eligibility.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseEffect {
    /// Plain read-only statement that neither mutates state nor changes scope.
    ReadOnlyClean,
    /// Read-only session inspection (`SHOW ...`) that does not alter scope.
    MetadataRead,
    /// Starts an explicit transaction block (`BEGIN`, `START TRANSACTION`).
    BeginTx,
    /// Ends an explicit transaction block (`COMMIT`, `ROLLBACK`, `END`).
    EndTx,
    /// Transaction-local GUC change (`SET LOCAL ...`).
    SetLocal,
    /// Full session reset (`RESET ALL`, `DISCARD ALL`).
    ResetSession,
    /// Resets role/session authorization only (`RESET ROLE`, `RESET SESSION AUTHORIZATION`).
    ResetRole,
    /// Taints the current lease for `reason`.
    Taint(IneligibilityReason),
}

/// Effective identity/RLS scope bound to a verified backend lease.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoleScope {
    pub database: String,
    pub session_user: String,
    pub effective_role: String,
    pub tenant: Option<String>,
    pub guc_digest: [u8; 32],
}

impl RoleScope {
    /// Construct a role scope with baseline `guc_digest`.
    pub fn new(
        database: impl Into<String>,
        session_user: impl Into<String>,
        effective_role: impl Into<String>,
        tenant: Option<String>,
        guc_digest: [u8; 32],
    ) -> Self {
        Self {
            database: database.into(),
            session_user: session_user.into(),
            effective_role: effective_role.into(),
            tenant,
            guc_digest,
        }
    }

    /// Domain-separated SHA-256 digest isolating database, session user,
    /// effective RLS role, tenant, and applied session GUCs.
    pub fn digest(&self) -> [u8; 32] {
        let mut h = Sha256::new();
        h.update(b"helios-lease-role-scope-v1");
        for part in [
            self.database.as_bytes(),
            self.session_user.as_bytes(),
            self.effective_role.as_bytes(),
        ] {
            h.update((part.len() as u64).to_be_bytes());
            h.update(part);
        }
        match self.tenant.as_deref() {
            Some(t) => {
                h.update([1u8]);
                h.update((t.len() as u64).to_be_bytes());
                h.update(t.as_bytes());
            }
            None => h.update([0u8]),
        }
        h.update(self.guc_digest);
        h.finalize().into()
    }
}

/// Per-lease cache eligibility and verified-scope state.
#[derive(Debug, Clone)]
pub struct LeaseCacheState {
    lease_epoch: u64,
    in_transaction: bool,
    set_local_active: bool,
    dirty_reason: Option<IneligibilityReason>,
    verified_scope: Option<[u8; 32]>,
    verified_role_digest: Option<[u8; 32]>,
    verified_at: Option<Instant>,
    context_immutable: bool,
}

impl Default for LeaseCacheState {
    fn default() -> Self {
        Self::new()
    }
}

impl LeaseCacheState {
    /// Start on clean lease epoch 0 with no verified backend scope yet.
    pub fn new() -> Self {
        Self {
            lease_epoch: 0,
            in_transaction: false,
            set_local_active: false,
            dirty_reason: None,
            verified_scope: None,
            verified_role_digest: None,
            verified_at: None,
            context_immutable: false,
        }
    }

    /// Current monotonically increasing lease epoch.
    pub fn lease_epoch(&self) -> u64 {
        self.lease_epoch
    }

    /// Transition to a new backend lease, restoring clean eligibility while
    /// dropping any prior lease's verified scope proof.
    pub fn begin_lease(&mut self, epoch: u64) {
        self.lease_epoch = epoch;
        self.in_transaction = false;
        self.set_local_active = false;
        self.dirty_reason = None;
        self.clear_verified_scope();
    }

    /// Reset eligibility after pool check-in/reset (`DISCARD ALL` or fresh socket).
    pub fn on_pool_reset(&mut self) {
        let next = self.lease_epoch.wrapping_add(1);
        self.begin_lease(next);
    }

    /// Drop the cached verified backend scope proof without tainting the lease.
    pub fn clear_verified_scope(&mut self) {
        self.verified_scope = None;
        self.verified_role_digest = None;
        self.verified_at = None;
        self.context_immutable = false;
    }

    /// Reason the active lease is currently ineligible, if any.
    pub fn ineligibility_reason(&self) -> Option<IneligibilityReason> {
        if self.in_transaction {
            Some(IneligibilityReason::InTransaction)
        } else if let Some(reason) = self.dirty_reason {
            Some(reason)
        } else if self.set_local_active {
            Some(IneligibilityReason::SetLocalActive)
        } else {
            None
        }
    }

    /// Whether the active lease may currently consult/populate a shared result cache.
    pub fn is_eligible(&self) -> bool {
        self.ineligibility_reason().is_none()
    }

    /// Explicitly taint the active lease only (cleared on next lease/reset).
    pub fn taint(&mut self, reason: IneligibilityReason) {
        if matches!(reason, IneligibilityReason::InTransaction) {
            self.in_transaction = true;
        } else {
            self.dirty_reason = Some(reason);
        }
        self.clear_verified_scope();
    }

    /// Record a verified backend scope proof for the active lease and `role`.
    pub fn record_verified_scope(
        &mut self,
        scope: [u8; 32],
        role: &RoleScope,
        immutable: bool,
        now: Instant,
    ) {
        self.verified_scope = Some(scope);
        self.verified_role_digest = Some(role.digest());
        self.verified_at = Some(now);
        self.context_immutable = immutable;
    }

    /// Observe a SQL statement executed on the active lease and update eligibility.
    pub fn record_statement(&mut self, sql: &str) -> LeaseEffect {
        let effect = classify_lease_statement(sql);
        match effect {
            LeaseEffect::ReadOnlyClean | LeaseEffect::MetadataRead => {}
            LeaseEffect::BeginTx => {
                self.in_transaction = true;
                self.clear_verified_scope();
            }
            LeaseEffect::EndTx => {
                self.in_transaction = false;
                // Transaction-local GUCs revert on COMMIT/ROLLBACK; lease-level
                // mutations (SET, SET ROLE, TEMP TABLE) stay tainted until reset.
                self.set_local_active = false;
                if self.dirty_reason == Some(IneligibilityReason::SetLocalActive) {
                    self.dirty_reason = None;
                }
            }
            LeaseEffect::SetLocal => {
                if self.in_transaction {
                    self.set_local_active = true;
                }
                self.clear_verified_scope();
            }
            LeaseEffect::ResetSession => {
                self.in_transaction = false;
                self.set_local_active = false;
                self.dirty_reason = None;
                self.clear_verified_scope();
            }
            LeaseEffect::ResetRole => {
                if self.dirty_reason == Some(IneligibilityReason::RoleChange) {
                    self.dirty_reason = None;
                }
                self.clear_verified_scope();
            }
            LeaseEffect::Taint(reason) => {
                if reason == IneligibilityReason::InTransaction {
                    self.in_transaction = true;
                } else {
                    self.dirty_reason = Some(reason);
                }
                self.clear_verified_scope();
            }
        }
        effect
    }

    /// Return the proven backend namespace iff a cache hit can safely be served
    /// **without acquiring or querying a backend connection** for `role`.
    pub fn can_serve_backendless(
        &self,
        role: &RoleScope,
        proof_ttl: Duration,
        now: Instant,
    ) -> Option<[u8; 32]> {
        if !self.is_eligible() {
            return None;
        }
        let expected = role.digest();
        if self.verified_role_digest != Some(expected) {
            return None;
        }
        let fresh = self.context_immutable
            || self
                .verified_at
                .is_some_and(|at| now.saturating_duration_since(at) <= proof_ttl);
        if !fresh {
            return None;
        }
        self.verified_scope
    }
}

/// Classify a SQL statement's effect on the current backend lease.
pub fn classify_lease_statement(sql: &str) -> LeaseEffect {
    let stripped = crate::sql_lex::strip_comments(sql);
    let trimmed = stripped.trim().trim_end_matches(';').trim();
    if trimmed.is_empty() {
        return LeaseEffect::ReadOnlyClean;
    }

    // Multi-statement simple query batches are conservatively tainted.
    if trimmed.contains(';') {
        return LeaseEffect::Taint(IneligibilityReason::ContextControl);
    }

    // Plain `EXPLAIN` only plans and does not execute or mutate session state;
    // `EXPLAIN ANALYZE` / `EXPLAIN (... ANALYZE ...)` executes its statement
    // (unless explicitly disabled via `ANALYZE false|off|0`) and taints.
    match crate::sql_lex::explain(sql) {
        crate::sql_lex::Explain::NoPrefix => {}
        crate::sql_lex::Explain::Plan => return LeaseEffect::MetadataRead,
        crate::sql_lex::Explain::Analyze(_) | crate::sql_lex::Explain::Unknown => {
            return LeaseEffect::Taint(IneligibilityReason::UnverifiedFunction);
        }
    }

    let mut words = trimmed.split_whitespace();
    let first = words.next().unwrap_or("").to_ascii_uppercase();
    let second = words.next().map(str::to_ascii_uppercase);
    let third = words.next().map(str::to_ascii_uppercase);

    match first.as_str() {
        "BEGIN" | "START" => LeaseEffect::BeginTx,
        "COMMIT" | "END" => LeaseEffect::EndTx,
        "ROLLBACK" => {
            if second.as_deref() == Some("TO") {
                LeaseEffect::Taint(IneligibilityReason::InTransaction)
            } else {
                LeaseEffect::EndTx
            }
        }
        "SAVEPOINT" | "RELEASE" => LeaseEffect::Taint(IneligibilityReason::InTransaction),
        "SET" => match second.as_deref() {
            Some("LOCAL") => LeaseEffect::SetLocal,
            Some("ROLE") => LeaseEffect::Taint(IneligibilityReason::RoleChange),
            Some("SESSION") if third.as_deref() == Some("AUTHORIZATION") => {
                LeaseEffect::Taint(IneligibilityReason::RoleChange)
            }
            _ => LeaseEffect::Taint(IneligibilityReason::SessionStateMutation),
        },
        "RESET" => match second.as_deref() {
            Some("ALL") => LeaseEffect::ResetSession,
            Some("ROLE") => LeaseEffect::ResetRole,
            Some("SESSION") if third.as_deref() == Some("AUTHORIZATION") => LeaseEffect::ResetRole,
            _ => LeaseEffect::Taint(IneligibilityReason::SessionStateMutation),
        },
        "DISCARD" => {
            if second.as_deref() == Some("ALL") {
                LeaseEffect::ResetSession
            } else {
                LeaseEffect::Taint(IneligibilityReason::SessionStateMutation)
            }
        }
        "SHOW" => LeaseEffect::MetadataRead,
        "PREPARE" | "EXECUTE" | "DEALLOCATE" | "DECLARE" | "FETCH" | "MOVE" | "CLOSE" => {
            LeaseEffect::Taint(IneligibilityReason::PreparedCursor)
        }
        "CREATE" => {
            if matches!(second.as_deref(), Some("TEMP" | "TEMPORARY")) {
                LeaseEffect::Taint(IneligibilityReason::TempObject)
            } else {
                LeaseEffect::Taint(IneligibilityReason::WriteStatement)
            }
        }
        "INSERT" | "UPDATE" | "DELETE" | "MERGE" | "TRUNCATE" | "ALTER" | "DROP" | "GRANT"
        | "REVOKE" | "VACUUM" | "ANALYZE" | "COPY" | "LISTEN" | "UNLISTEN" | "NOTIFY" | "LOCK" => {
            LeaseEffect::Taint(IneligibilityReason::WriteStatement)
        }
        "EXPLAIN" => LeaseEffect::Taint(IneligibilityReason::UnverifiedFunction),
        "SELECT" | "VALUES" | "TABLE" => {
            let lower = trimmed.to_ascii_lowercase();
            if lower.contains("pg_temp") {
                LeaseEffect::Taint(IneligibilityReason::TempObject)
            } else if lower.contains("nextval(")
                || lower.contains("setval(")
                || lower.contains("pg_advisory_")
                || lower.contains("set_config(")
            {
                LeaseEffect::Taint(IneligibilityReason::SessionStateMutation)
            } else if lower.contains("now(")
                || lower.contains("random(")
                || lower.contains("clock_timestamp(")
                || lower.contains("current_timestamp")
                || lower.contains("current_user")
                || lower.contains("session_user")
            {
                LeaseEffect::Taint(IneligibilityReason::UnverifiedFunction)
            } else {
                LeaseEffect::ReadOnlyClean
            }
        }
        _ => LeaseEffect::Taint(IneligibilityReason::ContextControl),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::{CacheConfig, CacheContext, CacheLookup, QueryCache};
    use bytes::Bytes;

    fn role(user: &str, effective: &str, tenant: Option<&str>) -> RoleScope {
        RoleScope::new(
            "app",
            user,
            effective,
            tenant.map(str::to_string),
            [0u8; 32],
        )
    }

    /// Covers all 11 ordinary session patterns so leases never stay permanently
    /// poisoned across resets, clean transactions, or subsequent pool checkouts.
    #[test]
    fn eleven_ordinary_session_patterns_preserve_and_restore_eligibility() {
        let now = Instant::now();
        let ttl = Duration::from_secs(30);
        let r = role("app_user", "app_user", Some("acme"));
        let scope = [0xAA; 32];

        // 1. Plain SELECT stays eligible and supports backend-less hit after scope proof.
        let mut s = LeaseCacheState::new();
        assert_eq!(
            s.record_statement("SELECT id FROM orders WHERE id = 1"),
            LeaseEffect::ReadOnlyClean
        );
        assert!(s.is_eligible());
        s.record_verified_scope(scope, &r, false, now);
        assert_eq!(s.can_serve_backendless(&r, ttl, now), Some(scope));

        // 2. Repeated read after ROLLBACK of a clean tx stays eligible.
        s.record_statement("BEGIN");
        assert!(!s.is_eligible());
        s.record_statement("SELECT id FROM orders WHERE id = 2");
        s.record_statement("ROLLBACK");
        assert!(s.is_eligible());

        // 3. Read after COMMIT of a clean tx stays eligible.
        s.record_statement("BEGIN");
        s.record_statement("SELECT id FROM orders WHERE id = 3");
        s.record_statement("COMMIT");
        assert!(s.is_eligible());

        // 4. SET LOCAL inside tx reverts on COMMIT -> eligible again.
        s.record_statement("BEGIN");
        assert_eq!(
            s.record_statement("SET LOCAL statement_timeout = '5s'"),
            LeaseEffect::SetLocal
        );
        assert!(!s.is_eligible());
        s.record_statement("COMMIT");
        assert!(s.is_eligible());

        // 5. Session SET taints current lease; RESET ALL restores eligibility.
        assert_eq!(
            s.record_statement("SET search_path = reporting, public"),
            LeaseEffect::Taint(IneligibilityReason::SessionStateMutation)
        );
        assert!(!s.is_eligible());
        assert_eq!(s.can_serve_backendless(&r, ttl, now), None);
        s.record_statement("RESET ALL");
        assert!(s.is_eligible());

        // 6. DISCARD ALL clears taint (even temp tables) and bumps clean state.
        s.record_statement("CREATE TEMP TABLE scratch (id int)");
        assert_eq!(
            s.ineligibility_reason(),
            Some(IneligibilityReason::TempObject)
        );
        s.record_statement("DISCARD ALL");
        assert!(s.is_eligible());

        // 7. SHOW metadata read stays eligible.
        assert_eq!(
            s.record_statement("SHOW standard_conforming_strings"),
            LeaseEffect::MetadataRead
        );
        assert!(s.is_eligible());

        // 8. Temp-table-tainted lease recovers on next pooled lease (`begin_lease`).
        s.record_statement("CREATE TEMPORARY TABLE tmp_ids (id int)");
        assert!(!s.is_eligible());
        s.begin_lease(2);
        assert_eq!(s.lease_epoch(), 2);
        assert!(s.is_eligible());

        // 9. Opt-in hint comment read stays clean and backend-less eligible once proven.
        assert_eq!(
            s.record_statement("/*helios:cache=on*/ SELECT id FROM orders WHERE id = 9"),
            LeaseEffect::ReadOnlyClean
        );
        s.record_verified_scope(scope, &r, true, now);
        assert_eq!(
            s.can_serve_backendless(&r, Duration::ZERO, now + Duration::from_secs(3600)),
            Some(scope),
            "immutable context remains valid past proof_ttl"
        );

        // 10. Savepoint inside tx remains ineligible until final COMMIT/ROLLBACK.
        s.record_statement("BEGIN");
        s.record_statement("SAVEPOINT sp1");
        s.record_statement("ROLLBACK TO sp1");
        assert!(!s.is_eligible());
        s.record_statement("COMMIT");
        assert!(s.is_eligible());

        // 11. Volatile/unverified function taints current lease only; pool reset clears it.
        assert_eq!(
            s.record_statement("SELECT now()"),
            LeaseEffect::Taint(IneligibilityReason::UnverifiedFunction)
        );
        assert!(!s.is_eligible());
        s.on_pool_reset();
        assert_eq!(s.lease_epoch(), 3);
        assert!(s.is_eligible());
        assert_eq!(
            s.can_serve_backendless(&r, ttl, now),
            None,
            "fresh lease must re-prove scope before serving backend-less"
        );
    }

    /// `SDK-77`: two RLS roles sharing the same physical session/user and SQL
    /// text must never share cached entries or backend-less hits.
    #[tokio::test]
    async fn two_role_rls_isolation_prevents_cross_role_cache_leak() {
        let cfg = CacheConfig {
            enabled: true,
            ..Default::default()
        };
        let cache = QueryCache::new(cfg);

        let sql = "SELECT secret FROM tenant_rows ORDER BY id";
        let now = Instant::now();
        let ttl = Duration::from_secs(60);

        let role_a = role("pool_user", "rls_role_a", Some("tenant_a"));
        let role_b = role("pool_user", "rls_role_b", Some("tenant_b"));
        let ns_a = role_a.digest();
        let ns_b = role_b.digest();
        assert_ne!(ns_a, ns_b);

        let ctx = CacheContext {
            database: "app".into(),
            user: Some("pool_user".into()),
            branch: None,
            connection_id: Some(7),
        };

        let mut lease = LeaseCacheState::new();
        lease.record_statement("SET ROLE rls_role_a");
        assert!(!lease.is_eligible(), "SET ROLE taints current lease");
        lease.record_statement("RESET ROLE");
        assert!(lease.is_eligible());

        lease.record_verified_scope(ns_a, &role_a, false, now);
        cache
            .put_scoped(
                sql,
                &ctx,
                &ns_a,
                Bytes::from_static(b"rows-for-role-a"),
                1,
                Duration::from_millis(1),
            )
            .await;

        assert_eq!(lease.can_serve_backendless(&role_a, ttl, now), Some(ns_a));
        assert_eq!(
            lease.can_serve_backendless(&role_b, ttl, now),
            None,
            "role_b must never reuse role_a's backend-less proof"
        );

        let (hit_a, _) = cache.get_scoped(sql, None, &ctx, &ns_a).await;
        assert!(
            matches!(hit_a, CacheLookup::Hit { ref result, .. } if result.data == Bytes::from_static(b"rows-for-role-a"))
        );

        let (miss_b, _) = cache.get_scoped(sql, None, &ctx, &ns_b).await;
        assert!(
            matches!(miss_b, CacheLookup::Miss),
            "role_b must NEVER observe role_a's RLS-scoped cached rows"
        );

        // Expired proof disables backend-less hit until re-proven.
        assert_eq!(
            lease.can_serve_backendless(
                &role_a,
                Duration::from_millis(10),
                now + Duration::from_secs(1)
            ),
            None
        );
    }

    #[test]
    fn explain_without_analyze_is_metadata_read_while_analyze_taints() {
        for plan_only in [
            "EXPLAIN UPDATE kv SET v = 2 WHERE id = 1",
            "EXPLAIN SELECT * FROM kv",
            "EXPLAIN VERBOSE DELETE FROM kv WHERE id = 1",
            "EXPLAIN (COSTS OFF) UPDATE kv SET v = 2 WHERE id = 1",
            "EXPLAIN(COSTS OFF, FORMAT JSON) UPDATE kv SET v = 2 WHERE id = 1",
            "EXPLAIN (ANALYZE false) UPDATE kv SET v = 2 WHERE id = 1",
            "EXPLAIN (ANALYZE off, COSTS OFF) UPDATE kv SET v = 2 WHERE id = 1",
            "EXPLAIN (ANALYSE 0) UPDATE kv SET v = 2 WHERE id = 1",
            "/* comment */ explain update kv set v = 2 where id = 1;",
        ] {
            assert_eq!(
                classify_lease_statement(plan_only),
                LeaseEffect::MetadataRead,
                "plan-only EXPLAIN must not taint lease: {plan_only}"
            );
            let mut lease = LeaseCacheState::new();
            lease.record_statement(plan_only);
            assert!(
                lease.is_eligible(),
                "lease must stay eligible after plan-only EXPLAIN: {plan_only}"
            );
        }

        for executing in [
            "EXPLAIN ANALYZE UPDATE kv SET v = 2 WHERE id = 1",
            "explain analyse update kv set v = 2 where id = 1",
            "EXPLAIN VERBOSE ANALYZE SELECT * FROM kv",
            "EXPLAIN (ANALYZE, COSTS OFF) UPDATE kv SET v = 2 WHERE id = 1",
            "EXPLAIN(ANALYZE) SELECT 1",
            "EXPLAIN (ANALYZE true) UPDATE kv SET v = 2 WHERE id = 1",
            "EXPLAIN (ANALYZE on) UPDATE kv SET v = 2 WHERE id = 1",
            "EXPLAIN (ANALYZE 1) UPDATE kv SET v = 2 WHERE id = 1",
            "EXPLAIN (ANALYZE false, ANALYZE true) UPDATE kv SET v = 2 WHERE id = 1",
            "EXPLAIN (ANALYZE",
            "EXPLAIN ANALYZE",
        ] {
            assert_eq!(
                classify_lease_statement(executing),
                LeaseEffect::Taint(IneligibilityReason::UnverifiedFunction),
                "executing or malformed EXPLAIN must taint lease: {executing}"
            );
            let mut lease = LeaseCacheState::new();
            lease.record_statement(executing);
            assert!(
                !lease.is_eligible(),
                "lease must be tainted after EXPLAIN ANALYZE: {executing}"
            );
        }

        assert_eq!(
            classify_lease_statement("EXPLAIN SELECT 1; UPDATE kv SET v = 2"),
            LeaseEffect::Taint(IneligibilityReason::ContextControl),
            "multi-statement EXPLAIN batch must stay tainted"
        );
    }
}
