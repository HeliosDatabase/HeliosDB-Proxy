//! Bounded, SHA-256-keyed credential verification cache.
//!
//! Used by [`super::AuthenticationHandler`] (for API-key and LDAP lookups) and
//! by [`super::OAuthClient`] (for RFC 7662 token introspection). Never stores
//! raw bearer tokens, API keys, or passwords in memory: every cache key is a
//! domain-separated SHA-256 digest (`[u8; 32]`), every entry carries an
//! explicit monotonic deadline clamped to the credential's own expiry (`exp`),
//! and expired or oldest entries are evicted when `max_entries` is reached.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use sha2::{Digest, Sha256};

/// Domain-separated SHA-256 cache key (`SHA-256(len(domain) || domain || 0x00 || secret)`).
pub fn credential_digest(domain: &[u8], parts: &[&[u8]]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update((domain.len() as u64).to_be_bytes());
    hasher.update(domain);
    for part in parts {
        hasher.update([0u8]);
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part);
    }
    hasher.finalize().into()
}

struct Entry<V> {
    value: V,
    expires_at: Instant,
    inserted_seq: u64,
}

struct Inner<V> {
    entries: HashMap<[u8; 32], Entry<V>>,
    seq: u64,
}

/// Thread-safe bounded TTL cache keyed by `[u8; 32]` digests.
pub struct BoundedCache<V> {
    max_entries: usize,
    inner: Mutex<Inner<V>>,
}

impl<V: Clone> BoundedCache<V> {
    pub fn new(max_entries: usize) -> Self {
        Self {
            max_entries,
            inner: Mutex::new(Inner {
                entries: HashMap::new(),
                seq: 0,
            }),
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.max_entries > 0
    }

    pub fn get(&self, key: &[u8; 32]) -> Option<V> {
        if self.max_entries == 0 {
            return None;
        }
        let now = Instant::now();
        let mut guard = self.inner.lock();
        if let Some(entry) = guard.entries.get(key) {
            if now < entry.expires_at {
                return Some(entry.value.clone());
            }
            guard.entries.remove(key);
        }
        None
    }

    pub fn insert(&self, key: [u8; 32], value: V, ttl: Duration) {
        if self.max_entries == 0 || ttl.is_zero() {
            return;
        }
        let now = Instant::now();
        let Some(expires_at) = now.checked_add(ttl) else {
            return;
        };
        let mut guard = self.inner.lock();
        if guard.entries.len() >= self.max_entries && !guard.entries.contains_key(&key) {
            guard.entries.retain(|_, e| now < e.expires_at);
            if guard.entries.len() >= self.max_entries {
                if let Some((&oldest_key, _)) =
                    guard.entries.iter().min_by_key(|(_, e)| e.inserted_seq)
                {
                    guard.entries.remove(&oldest_key);
                }
            }
        }
        guard.seq = guard.seq.wrapping_add(1);
        let seq = guard.seq;
        guard.entries.insert(
            key,
            Entry {
                value,
                expires_at,
                inserted_seq: seq,
            },
        );
    }

    pub fn clear(&self) {
        self.inner.lock().entries.clear();
    }

    pub fn len(&self) -> usize {
        let now = Instant::now();
        let mut guard = self.inner.lock();
        guard.entries.retain(|_, e| now < e.expires_at);
        guard.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Clamp `configured_ttl` to the remaining lifetime before `exp_unix_secs`.
/// Returns `Duration::ZERO` when `exp_unix_secs` is already at or in the past.
pub fn clamp_ttl_to_exp(configured_ttl: Duration, exp_unix_secs: Option<i64>) -> Duration {
    if configured_ttl.is_zero() {
        return Duration::ZERO;
    }
    let Some(exp) = exp_unix_secs else {
        return configured_ttl;
    };
    let now = chrono::Utc::now().timestamp();
    if exp <= now {
        return Duration::ZERO;
    }
    let remaining = Duration::from_secs((exp - now) as u64);
    configured_ttl.min(remaining)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn digest_is_domain_and_boundary_separated() {
        let a = credential_digest(b"jwt", &[b"ab", b"c"]);
        let b = credential_digest(b"jwt", &[b"a", b"bc"]);
        let c = credential_digest(b"oauth", &[b"ab", b"c"]);
        assert_ne!(a, b);
        assert_ne!(a, c);
    }

    #[test]
    fn bounded_cache_evicts_oldest_and_respects_zero_capacity() {
        let disabled = BoundedCache::<u32>::new(0);
        let k0 = credential_digest(b"t", &[b"0"]);
        disabled.insert(k0, 1, Duration::from_secs(60));
        assert_eq!(disabled.get(&k0), None);

        let cache = BoundedCache::<u32>::new(2);
        let k1 = credential_digest(b"t", &[b"1"]);
        let k2 = credential_digest(b"t", &[b"2"]);
        let k3 = credential_digest(b"t", &[b"3"]);
        cache.insert(k1, 10, Duration::from_secs(60));
        cache.insert(k2, 20, Duration::from_secs(60));
        cache.insert(k3, 30, Duration::from_secs(60));
        assert_eq!(cache.get(&k1), None);
        assert_eq!(cache.get(&k2), Some(20));
        assert_eq!(cache.get(&k3), Some(30));
    }

    #[test]
    fn clamp_ttl_never_outlives_exp() {
        let now = chrono::Utc::now().timestamp();
        assert_eq!(
            clamp_ttl_to_exp(Duration::from_secs(300), Some(now - 1)),
            Duration::ZERO
        );
        let clamped = clamp_ttl_to_exp(Duration::from_secs(300), Some(now + 5));
        assert!(clamped <= Duration::from_secs(5));
    }
}
