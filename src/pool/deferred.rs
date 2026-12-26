//! Deferred backend connection checkout and logical session admission (Row 18).
//!
//! Allows clients to complete login and sit idle in Transaction / Statement
//! pooling mode without pinning an open backend socket until a statement
//! actually requires a backend connection. Supports both:
//!
//! - **Step 1**: Immediately releasing a freshly authenticated startup backend
//!   connection into the shared idle pool (bounded by `max_pool_size`) right
//!   after startup completes.
//! - **Step 2**: Proxy-terminated authentication that admits a logical session
//!   with zero backend dials at login time, replying with cached backend
//!   startup `ParameterStatus` frames and checking out a pooled backend socket
//!   lazily on the first statement.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use dashmap::DashMap;

/// Snapshot of deferred-session admission and lazy-checkout accounting.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct DeferredPoolStats {
    /// Currently open logical client sessions admitted without holding a
    /// dedicated backend socket while idle.
    pub logical_sessions: usize,
    /// Peak concurrent logical sessions observed since startup.
    pub peak_logical_sessions: usize,
    /// Total sessions admitted via deferred login or immediate startup release.
    pub deferred_logins_total: u64,
    /// Total first-statement lazy backend checkouts performed by deferred
    /// sessions.
    pub lazy_checkouts_total: u64,
    /// Total startup backend connections immediately released into the shared
    /// pool at login completion (Row 18 Step 1).
    pub startup_releases_total: u64,
}

/// Shared tracker embedded in [`super::BackendIdlePool`] for Row 18 accounting
/// and per-node startup `ParameterStatus` caching.
#[derive(Default)]
pub struct DeferredSessionTracker {
    logical_sessions: AtomicUsize,
    peak_logical_sessions: AtomicUsize,
    deferred_logins_total: AtomicU64,
    lazy_checkouts_total: AtomicU64,
    startup_releases_total: AtomicU64,
    startup_params: DashMap<String, Arc<Vec<(String, String)>>>,
}

impl DeferredSessionTracker {
    pub fn new() -> Self {
        Self::default()
    }

    /// Admit a logical client session for `node` without reserving any backend
    /// socket or node-slot permit.
    pub fn admit(self: &Arc<Self>, node: impl Into<String>) -> DeferredSessionGuard {
        let active = self.logical_sessions.fetch_add(1, Ordering::AcqRel) + 1;
        self.peak_logical_sessions
            .fetch_max(active, Ordering::Relaxed);
        self.deferred_logins_total.fetch_add(1, Ordering::Relaxed);
        DeferredSessionGuard {
            tracker: Arc::clone(self),
            node: node.into(),
            checked_out_once: AtomicBool::new(false),
        }
    }

    /// Record that a freshly authenticated startup connection was released back
    /// into the shared idle pool (Row 18 Step 1).
    pub fn note_startup_release(&self) {
        self.startup_releases_total.fetch_add(1, Ordering::Relaxed);
    }

    /// Cache observed startup `ParameterStatus` `(name, value)` pairs for
    /// `node` so Step 2 deferred logins can answer clients accurately without
    /// dialing a backend at login time.
    pub fn record_startup_params(&self, node: &str, params: Vec<(String, String)>) {
        if params.is_empty() {
            return;
        }
        self.startup_params
            .insert(node.to_string(), Arc::new(params));
    }

    /// Return cached startup `ParameterStatus` pairs for `node`, if any backend
    /// startup has been observed for it.
    pub fn cached_startup_params(&self, node: &str) -> Option<Arc<Vec<(String, String)>>> {
        self.startup_params.get(node).map(|v| Arc::clone(&v))
    }

    /// Snapshot of deferred-session counters.
    pub fn stats(&self) -> DeferredPoolStats {
        DeferredPoolStats {
            logical_sessions: self.logical_sessions.load(Ordering::Acquire),
            peak_logical_sessions: self.peak_logical_sessions.load(Ordering::Relaxed),
            deferred_logins_total: self.deferred_logins_total.load(Ordering::Relaxed),
            lazy_checkouts_total: self.lazy_checkouts_total.load(Ordering::Relaxed),
            startup_releases_total: self.startup_releases_total.load(Ordering::Relaxed),
        }
    }
}

/// Lightweight RAII guard for one logically admitted client session (Row 18).
///
/// Holds no TCP socket and no node/tenant slot permit while the session sits
/// idle; decrements the logical session count on `Drop` (including unwinds).
pub struct DeferredSessionGuard {
    tracker: Arc<DeferredSessionTracker>,
    node: String,
    checked_out_once: AtomicBool,
}

impl DeferredSessionGuard {
    /// Logical home node assigned at admission.
    pub fn node(&self) -> &str {
        &self.node
    }

    /// Mark that this session has performed a backend checkout for a statement.
    /// Returns `true` on the first statement checkout (recording it in
    /// [`DeferredPoolStats::lazy_checkouts_total`]), and `false` thereafter.
    pub fn mark_statement_checkout(&self) -> bool {
        if !self.checked_out_once.swap(true, Ordering::AcqRel) {
            self.tracker
                .lazy_checkouts_total
                .fetch_add(1, Ordering::Relaxed);
            true
        } else {
            false
        }
    }

    /// Whether this session has performed at least one statement backend
    /// checkout since admission.
    pub fn has_checked_out(&self) -> bool {
        self.checked_out_once.load(Ordering::Acquire)
    }
}

impl Drop for DeferredSessionGuard {
    fn drop(&mut self) {
        let prev = self.tracker.logical_sessions.fetch_sub(1, Ordering::AcqRel);
        debug_assert!(prev > 0, "deferred logical session count underflow");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn thousand_idle_deferred_sessions_track_cleanly_and_release_on_drop() {
        let tracker = Arc::new(DeferredSessionTracker::new());
        let mut guards = Vec::with_capacity(1_000);
        for _ in 0..1_000 {
            guards.push(tracker.admit("127.0.0.1:5432"));
        }
        let s = tracker.stats();
        assert_eq!(s.logical_sessions, 1_000);
        assert_eq!(s.peak_logical_sessions, 1_000);
        assert_eq!(s.deferred_logins_total, 1_000);
        assert_eq!(s.lazy_checkouts_total, 0);

        // First statement checkout increments once per session.
        assert!(guards[0].mark_statement_checkout());
        assert!(!guards[0].mark_statement_checkout());
        assert!(guards[0].has_checked_out());
        assert!(!guards[1].has_checked_out());
        assert_eq!(tracker.stats().lazy_checkouts_total, 1);

        // Drop all 1,000 guards -> back to zero with peak preserved.
        drop(guards);
        let after = tracker.stats();
        assert_eq!(after.logical_sessions, 0);
        assert_eq!(after.peak_logical_sessions, 1_000);
        assert_eq!(after.deferred_logins_total, 1_000);
    }

    #[test]
    fn startup_params_cache_round_trips() {
        let tracker = DeferredSessionTracker::new();
        assert!(tracker.cached_startup_params("db:5432").is_none());
        tracker.record_startup_params(
            "db:5432",
            vec![
                ("server_version".into(), "18.4".into()),
                ("client_encoding".into(), "UTF8".into()),
            ],
        );
        let cached = tracker.cached_startup_params("db:5432").unwrap();
        assert_eq!(cached.len(), 2);
        assert_eq!(cached[0], ("server_version".into(), "18.4".into()));
    }
}
