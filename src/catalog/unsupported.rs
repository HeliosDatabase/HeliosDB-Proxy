//! Shared classification and deduplicated TTL state for backends without
//! PostgreSQL system catalogs (e.g. HeliosDB-Nano or synthetic wire engines).

use dashmap::DashMap;
use std::hash::Hash;
use std::time::{Duration, Instant};

/// Reason a backend cannot satisfy PostgreSQL catalog introspection or
/// catalog-backed dependency resolution.
#[cfg(any(
    feature = "query-cache",
    feature = "edge-proxy",
    feature = "schema-routing",
    feature = "graphql-gateway"
))]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("backend catalog unsupported: {reason}")]
pub struct UnsupportedBackend {
    /// Human-readable diagnostic (SQLSTATE or column-shape mismatch).
    pub reason: String,
}

#[cfg(any(
    feature = "query-cache",
    feature = "edge-proxy",
    feature = "schema-routing",
    feature = "graphql-gateway"
))]
impl UnsupportedBackend {
    /// Construct an [`UnsupportedBackend`] with `reason`.
    pub fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }
}

/// Failure returned by out-of-band catalog snapshot or dependency queries.
#[cfg(any(
    feature = "query-cache",
    feature = "edge-proxy",
    feature = "schema-routing",
    feature = "graphql-gateway"
))]
#[derive(Debug, thiserror::Error)]
pub enum CatalogError {
    /// The backend does not implement PostgreSQL's system catalogs or returned
    /// a canned non-matching column shape.
    #[error(transparent)]
    Unsupported(#[from] UnsupportedBackend),
    /// Transport, timeout, or transient backend execution failure.
    #[error("catalog query failed: {0}")]
    Backend(#[from] crate::backend::BackendError),
    /// A catalog row had a missing or unparseable value.
    #[cfg(any(feature = "schema-routing", feature = "graphql-gateway"))]
    #[error("unexpected catalog row: {0}")]
    Shape(String),
}

#[cfg(all(test, any(feature = "schema-routing", feature = "graphql-gateway")))]
impl CatalogError {
    /// Whether the failure classifies the backend as lacking PostgreSQL catalog support.
    pub fn is_unsupported(&self) -> bool {
        matches!(self, Self::Unsupported(_))
    }
}

#[cfg(any(
    feature = "query-cache",
    feature = "edge-proxy",
    feature = "schema-routing",
    feature = "graphql-gateway"
))]
pub(crate) fn classify_backend_error(
    client: &crate::backend::BackendClient,
    err: crate::backend::BackendError,
) -> CatalogError {
    if let Some(code) = client.last_error_sqlstate() {
        if is_unsupported_sqlstate(code.as_bytes()) {
            return CatalogError::Unsupported(UnsupportedBackend::new(format!(
                "SQLSTATE {code}: {err}"
            )));
        }
    }
    CatalogError::Backend(err)
}

/// Whether a 5-byte PostgreSQL SQLSTATE means the backend cannot run a catalog
/// query regardless of retries:
/// - `0A*`: `feature_not_supported`
/// - `42*`: `syntax_error_or_access_rule_violation` (`undefined_table` `42P01`,
///   `undefined_function` `42883`, `undefined_object` `42704`, insufficient
///   catalog privilege `42501`, etc.)
/// - `XX000`: `internal_error` (returned by engines that parse a catalog query
///   but cannot plan PostgreSQL system relations).
/// - `00000`: emitted inside `ErrorResponse` by non-PG engines (e.g. QuestDB) that
///   hardcode zero SQLSTATE on SQL/function errors; PostgreSQL never sends `00000`
///   inside an `ErrorResponse`.
///
/// Transient errors (`57014` cancellation, `53*` resource exhaustion, `08*`
/// connection failure, `40001` serialization failure) return `false`.
pub fn is_unsupported_sqlstate(code: &[u8]) -> bool {
    code.len() == 5
        && (code == b"00000"
            || code.starts_with(b"0A")
            || code.starts_with(b"42")
            || code == b"XX000")
}

/// Extract the 5-byte ASCII `[A-Z0-9]` SQLSTATE (`'C'` field) from a PostgreSQL
/// `ErrorResponse` message body (`{ tag: u8, cstring }*`, `0` terminator).
pub fn error_sqlstate(fields: &[u8]) -> Option<&[u8]> {
    let mut i = 0;
    while let Some(&field) = fields.get(i) {
        if field == 0 {
            return None;
        }
        i += 1;
        let end = i + fields.get(i..)?.iter().position(|&b| b == 0)?;
        if field == b'C' {
            let code = &fields[i..end];
            return (code.len() == 5
                && code
                    .iter()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit()))
            .then_some(code);
        }
        i = end + 1;
    }
    None
}

#[derive(Debug, Clone)]
struct UnsupportedEntry {
    reason: String,
    epoch: u64,
    expires_at: Instant,
    warned: bool,
}

/// Concurrent, bounded, TTL-cached tracker of unsupported backend scopes or
/// nodes with single-warning deduplication.
///
/// Once a key is recorded as unsupported, [`Self::record`] returns `true` only
/// on the first detection for that key, keeping `warned = true` across TTL
/// expirations so periodic background or post-TTL retries on non-PostgreSQL
/// engines (e.g. HeliosDB-Nano) never emit repeated `WARN` logs.
#[derive(Debug)]
pub struct UnsupportedTracker<K: Eq + Hash + Clone> {
    entries: DashMap<K, UnsupportedEntry>,
    ttl: Duration,
    max_entries: usize,
}

impl<K: Eq + Hash + Clone> UnsupportedTracker<K> {
    /// Create a tracker caching unsupported state for `ttl` across at most
    /// `max_entries` distinct keys.
    pub fn new(ttl: Duration, max_entries: usize) -> Self {
        Self {
            entries: DashMap::new(),
            ttl,
            max_entries: max_entries.max(1),
        }
    }

    /// Whether `key` currently has an active unsupported entry for `epoch` at `now`.
    pub fn is_unsupported(&self, key: &K, epoch: u64, now: Instant) -> bool {
        self.entries
            .get(key)
            .is_some_and(|e| e.epoch == epoch && now < e.expires_at)
    }

    /// Active unsupported reason for `key` if still valid at `(epoch, now)`.
    #[cfg(any(test, feature = "schema-routing"))]
    pub fn reason(&self, key: &K, epoch: u64, now: Instant) -> Option<String> {
        self.entries
            .get(key)
            .filter(|e| e.epoch == epoch && now < e.expires_at)
            .map(|e| e.reason.clone())
    }

    /// Record `key` as unsupported for `self.ttl` starting at `now` under `epoch`.
    ///
    /// Returns `true` if and only if the caller should log a warning (the very
    /// first time `key` was observed unsupported since creation or [`Self::clear_key`]).
    pub fn record(&self, key: K, epoch: u64, now: Instant, reason: impl Into<String>) -> bool {
        let reason = reason.into();
        let expires_at = now + self.ttl;
        if let Some(mut existing) = self.entries.get_mut(&key) {
            let first_warn = !existing.warned;
            existing.reason = reason;
            existing.epoch = epoch;
            existing.expires_at = expires_at;
            existing.warned = true;
            return first_warn;
        }
        if self.entries.len() >= self.max_entries {
            self.evict_one(now);
        }
        match self.entries.entry(key) {
            dashmap::mapref::entry::Entry::Occupied(mut occupied) => {
                let entry = occupied.get_mut();
                let first_warn = !entry.warned;
                entry.reason = reason;
                entry.epoch = epoch;
                entry.expires_at = expires_at;
                entry.warned = true;
                first_warn
            }
            dashmap::mapref::entry::Entry::Vacant(vacant) => {
                vacant.insert(UnsupportedEntry {
                    reason,
                    epoch,
                    expires_at,
                    warned: true,
                });
                true
            }
        }
    }

    /// Clear `key` when a subsequent probe succeeds on that scope/node.
    #[cfg(any(
        test,
        feature = "query-cache",
        feature = "edge-proxy",
        feature = "schema-routing",
        feature = "graphql-gateway"
    ))]
    pub fn clear_key(&self, key: &K) {
        self.entries.remove(key);
    }

    fn evict_one(&self, now: Instant) {
        let expired = self
            .entries
            .iter()
            .find(|r| now >= r.value().expires_at)
            .map(|r| r.key().clone());
        if let Some(victim) = expired {
            self.entries.remove(&victim);
            return;
        }
        let any_key = self.entries.iter().next().map(|r| r.key().clone());
        if let Some(victim) = any_key {
            self.entries.remove(&victim);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sqlstate_classification_distinguishes_unsupported_from_transient() {
        for code in [
            &b"00000"[..],
            b"0A000",
            b"42P01",
            b"42883",
            b"42501",
            b"XX000",
        ] {
            assert!(
                is_unsupported_sqlstate(code),
                "expected unsupported: {:?}",
                std::str::from_utf8(code)
            );
        }
        for code in [&b"57014"[..], b"53300", b"08006", b"40001", b"42", b""] {
            assert!(
                !is_unsupported_sqlstate(code),
                "expected transient/invalid: {:?}",
                std::str::from_utf8(code)
            );
        }
    }

    #[test]
    fn extracts_sqlstate_from_error_response_payload() {
        let payload = b"SERROR\0VERROR\0C42P01\0Mrelation \"pg_rewrite\" does not exist\0\0";
        assert_eq!(error_sqlstate(payload), Some(&b"42P01"[..]));
        assert_eq!(error_sqlstate(b"SERROR\0Cbad\0\0"), None);
        assert_eq!(error_sqlstate(b"\0"), None);
    }

    #[test]
    fn tracker_deduplicates_warnings_across_races_ttl_and_epochs() {
        let tracker = UnsupportedTracker::new(Duration::from_secs(60), 4);
        let t0 = Instant::now();

        assert!(!tracker.is_unsupported(&"node-a", 1, t0));
        assert!(tracker.record("node-a", 1, t0, "SQLSTATE 42P01"));
        assert!(tracker.is_unsupported(&"node-a", 1, t0 + Duration::from_secs(59)));
        assert_eq!(
            tracker.reason(&"node-a", 1, t0).as_deref(),
            Some("SQLSTATE 42P01")
        );

        // Concurrent miss in same TTL window: must not warn again.
        assert!(!tracker.record("node-a", 1, t0 + Duration::from_secs(1), "SQLSTATE 42P01"));

        // Past TTL: no longer cached, and re-recording refreshes TTL without warning again.
        let t_expired = t0 + Duration::from_secs(61);
        assert!(!tracker.is_unsupported(&"node-a", 1, t_expired));
        assert!(!tracker.record("node-a", 1, t_expired, "SQLSTATE 42P01"));
        assert!(tracker.is_unsupported(&"node-a", 1, t_expired + Duration::from_secs(10)));

        // Epoch bump retires the decision, and re-recording still suppresses duplicate warn.
        assert!(!tracker.is_unsupported(&"node-a", 2, t_expired + Duration::from_secs(10)));
        assert!(!tracker.record("node-a", 2, t_expired + Duration::from_secs(10), "42P01"));
        assert!(tracker.is_unsupported(&"node-a", 2, t_expired + Duration::from_secs(20)));

        // Explicit clear_key resets warning state if the backend later gains catalog support.
        tracker.clear_key(&"node-a");
        assert!(tracker.record("node-a", 2, t_expired + Duration::from_secs(25), "42P01"));
    }
}
