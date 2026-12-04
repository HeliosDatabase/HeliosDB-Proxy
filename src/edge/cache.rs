//! Per-edge query result cache.
//!
//! Keyed by `(fingerprint, params_hash, database, user)`. The tenant
//! identity (database/user) is carried **verbatim** in the key — a
//! 64-bit `params_hash` collision alone can never alias two tenants'
//! entries (mirrors the query-cache `CacheKey`).
//!
//! Internals: one `parking_lot::Mutex` over the LRU map plus a
//! `table -> keys` reverse index — `get`/`insert` are O(1), and a
//! table-targeted `invalidate` touches only the keys registered under
//! the written tables (O(matching entries), not O(all entries)). Only
//! an *empty* table set (an unparseable write) falls back to the full
//! scan. The lock is never held across an await (every method is sync).
//!
//! ## Version domains
//!
//! Entry `version` stamps and invalidation `up_to_version` bounds must
//! come from the SAME clock or sweeps are meaningless:
//!
//! - **Home role**: one local counter (`next_version`) stamps read
//!   misses and mints write versions — a single domain.
//! - **Edge role**: writes are versioned by the HOME, so edge entries
//!   are stamped with the **last observed home version**
//!   (`observed_home_version`), never with local mints. Any read that
//!   began before a home write therefore carries a stamp `<` that
//!   write's version and is always swept by its invalidation.
//!
//! Store races are closed per role: the home re-checks the
//! `invalidated_hwm` under the map lock (`insert_if_fresh`), the edge
//! re-checks the invalidation epoch under the map lock
//! (`insert_if_epoch`) — both piggyback on `invalidate()` bumping its
//! atomics *before* taking the map lock, so either the store observes
//! the bump and skips, or the sweep runs after the insert and drops it.
//!
//! ## Home epochs
//!
//! The home's version clock is per-process; a home restart resets it.
//! Every `InvalidationEvent` (and the subscribe-time hello frame)
//! carries the home's per-boot `epoch`; when the edge observes an
//! epoch change (`on_home_epoch`) it flushes everything and resets its
//! observed-home clock, so post-restart invalidations sweep correctly
//! instead of silently no-op'ing against pre-restart stamps.

use bytes::Bytes;
use lru::LruCache;
use parking_lot::{Mutex, MutexGuard};
use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;

use serde::Serialize;

/// One cached query result.
#[derive(Debug, Clone)]
pub struct CacheEntry {
    /// Logical version in the invalidation clock's domain (home role:
    /// local mint; edge role: last observed home version). An
    /// invalidation drops every entry whose version <=
    /// invalidation.version.
    pub version: u64,
    /// Pre-encoded PostgreSQL wire-protocol response bytes ready
    /// to write back to the client. `Bytes` so the store path shares
    /// one refcounted buffer with the query-cache instead of copying.
    pub response_bytes: Bytes,
    /// Tables the query touched, used by the home for invalidation
    /// fan-out — empty when the home didn't supply them.
    pub tables: Vec<String>,
    /// Wall-clock entry expiry.
    pub expires_at: Instant,
}

#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct EdgeCacheStats {
    pub hits: u64,
    pub misses: u64,
    pub inserts: u64,
    pub invalidations_received: u64,
    pub entries_evicted: u64,
    pub current_entries: usize,
    /// Entries refused because their response body exceeded
    /// `[cache] max_cacheable_response_bytes`.
    pub oversize_rejected: u64,
    /// Invalidation-gap flushes (C-03): the edge dropped its whole cache on a
    /// (re)connect because invalidations may have been missed while the stream
    /// was down. A non-zero counter is expected after any home restart or
    /// network blip; a rising one means the subscription is flapping.
    pub gap_flushes: u64,
}

/// LRU + version + TTL cache. Cheap to clone via Arc.
#[derive(Clone)]
pub struct EdgeCache {
    inner: Arc<EdgeCacheInner>,
}

/// Map + reverse index, guarded by ONE mutex so they can never drift.
struct MapState {
    lru: LruCache<CacheKey, Arc<CacheEntry>>,
    /// table -> keys of live entries referencing it. Maintained on
    /// every insert/pop/eviction, so `invalidate(tables)` visits only
    /// candidate keys instead of scanning the whole LRU.
    by_table: HashMap<String, HashSet<CacheKey>>,
    /// Aggregate retained payload bytes (C-01): response bodies plus a
    /// fixed per-entry overhead for the key and index links.
    total_bytes: usize,
}

/// Bytes one entry charges against the aggregate budget (C-01): the
/// shared response buffer plus a fixed overhead for the key and index.
fn entry_charge(entry: &CacheEntry) -> usize {
    entry.response_bytes.len().saturating_add(128)
}

impl MapState {
    fn index_add(&mut self, key: &CacheKey, tables: &[String]) {
        for t in tables {
            self.by_table
                .entry(t.clone())
                .or_default()
                .insert(key.clone());
        }
    }

    fn index_remove(&mut self, key: &CacheKey, tables: &[String]) {
        for t in tables {
            if let Some(set) = self.by_table.get_mut(t) {
                set.remove(key);
                if set.is_empty() {
                    self.by_table.remove(t);
                }
            }
        }
    }

    /// Pop `key` and unindex it. Returns the removed entry.
    fn pop(&mut self, key: &CacheKey) -> Option<Arc<CacheEntry>> {
        let entry = self.lru.pop(key)?;
        self.total_bytes = self.total_bytes.saturating_sub(entry_charge(&entry));
        let tables = entry.tables.clone();
        self.index_remove(key, &tables);
        Some(entry)
    }
}

struct EdgeCacheInner {
    /// Striped locks over independent LRU shards (`16` shards in production so
    /// concurrent hits scale cleanly without single-mutex contention; `1`
    /// shard for tiny test capacities that assert exact global eviction).
    shards: Box<[Mutex<MapState>]>,
    /// Per-shard retained-byte cap (C-01). `usize::MAX` = disabled.
    shard_max_bytes: usize,
    next_version: AtomicU64,
    /// Highest home version observed (edge role) — SSE invalidations
    /// and the hello frame feed it. Edge-role reads are stamped with
    /// this value so home invalidations (which are strictly greater)
    /// always sweep them.
    observed_home: AtomicU64,
    /// The home's per-boot epoch as last seen by this edge (0 =
    /// unknown / never seen). A change means the home restarted and
    /// its version clock reset — flush everything.
    home_epoch: AtomicU64,
    /// This process's own per-boot epoch (home role: carried in every
    /// broadcast so edges can detect a restart). Never 0.
    epoch: u64,
    /// Highest `up_to_version` seen by `invalidate()`. Home-role reads
    /// stamped at or below this must not be cached — a write
    /// invalidated their tables while they were in flight.
    invalidated_hwm: AtomicU64,
    hits: AtomicU64,
    misses: AtomicU64,
    inserts: AtomicU64,
    /// Also serves as the store-race "epoch": bumped BEFORE any shard
    /// lock is taken by `invalidate`/`flush_all`, and re-checked under
    /// the target shard lock by `insert_if_epoch`.
    invalidations: AtomicU64,
    evictions: AtomicU64,
    oversize_rejected: AtomicU64,
    /// Per-entry body ceiling (`[cache] max_cacheable_response_bytes`).
    /// `max_entries` bounds the entry COUNT only, so without this one
    /// giant entry blows the whole memory budget on its own. A SIGHUP reload
    /// moves it with the capture ceiling ([`EdgeCache::set_max_entry_bytes`]).
    max_entry_bytes: AtomicUsize,
    /// Count of gap flushes (C-03).
    gap_flushes: AtomicU64,
    /// Whole-cache wildcard invalidations (empty-table `invalidate`,
    /// `flush_all`, `flush`): part of `cache_deps` epoch stamping.
    wildcards: AtomicU64,
}

/// Cache key. `database`/`user` are verbatim tenant identity — two
/// tenants can never alias through a `params_hash` collision.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CacheKey {
    pub fingerprint: String,
    pub params_hash: String,
    pub database: String,
    pub user: String,
}

impl CacheKey {
    /// Tenant-less constructor kept for tests/tools; production call
    /// sites populate `database`/`user` explicitly.
    pub fn new(fingerprint: impl Into<String>, params_hash: impl Into<String>) -> Self {
        Self {
            fingerprint: fingerprint.into(),
            params_hash: params_hash.into(),
            database: String::new(),
            user: String::new(),
        }
    }
}

/// Per-boot epoch: unique across restarts of the same host with
/// overwhelming probability (nanos since UNIX epoch XOR rotated pid),
/// and never the 0 legacy sentinel.
fn mint_process_epoch() -> u64 {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let pid = (std::process::id() as u64).rotate_left(48);
    (nanos ^ pid).max(1)
}

/// Fast FNV-1a stripe selector across the cache shards.
#[inline]
fn key_shard_index(key: &CacheKey, num_shards: usize) -> usize {
    if num_shards == 1 {
        return 0;
    }
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for part in [
        key.fingerprint.as_bytes(),
        key.params_hash.as_bytes(),
        key.database.as_bytes(),
        key.user.as_bytes(),
    ] {
        for &b in part {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
        h ^= 0xff;
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    // Mix upper bits into the low 4 bits before masking by `num_shards` (power of 2).
    ((h ^ (h >> 32)) as usize) & (num_shards - 1)
}

impl EdgeCache {
    /// Entry-count bound only; no per-entry byte ceiling. Kept for
    /// tests/tools — production wiring uses [`EdgeCache::with_limits`].
    pub fn new(max_entries: usize) -> Self {
        Self::with_budget(max_entries, usize::MAX, usize::MAX)
    }

    /// Entry-count bound plus a per-entry body ceiling
    /// (`[cache] max_cacheable_response_bytes`).
    pub fn with_limits(max_entries: usize, max_entry_bytes: usize) -> Self {
        Self::with_budget(max_entries, max_entry_bytes, usize::MAX)
    }

    /// Entry-count bound, per-entry ceiling and an aggregate retained-byte
    /// budget (C-01). The budget is enforced on insert by evicting LRU
    /// entries until the retained payload fits; `usize::MAX` disables it.
    pub fn with_budget(max_entries: usize, max_entry_bytes: usize, max_total_bytes: usize) -> Self {
        assert!(max_entries > 0, "max_entries must be > 0");
        let num_shards = if max_entries >= 32
            && (max_total_bytes == usize::MAX || max_total_bytes >= 32 * 1024)
        {
            16
        } else {
            1
        };
        let cap_per_shard = NonZeroUsize::new((max_entries / num_shards).max(1)).unwrap();
        let shard_max_bytes = if max_total_bytes == usize::MAX {
            usize::MAX
        } else {
            (max_total_bytes / num_shards).max(1)
        };
        let shards = (0..num_shards)
            .map(|_| {
                Mutex::new(MapState {
                    lru: LruCache::new(cap_per_shard),
                    by_table: HashMap::new(),
                    total_bytes: 0,
                })
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            inner: Arc::new(EdgeCacheInner {
                shards,
                shard_max_bytes,
                next_version: AtomicU64::new(1),
                observed_home: AtomicU64::new(0),
                home_epoch: AtomicU64::new(0),
                epoch: mint_process_epoch(),
                invalidated_hwm: AtomicU64::new(0),
                hits: AtomicU64::new(0),
                misses: AtomicU64::new(0),
                inserts: AtomicU64::new(0),
                invalidations: AtomicU64::new(0),
                evictions: AtomicU64::new(0),
                oversize_rejected: AtomicU64::new(0),
                max_entry_bytes: AtomicUsize::new(max_entry_bytes),
                gap_flushes: AtomicU64::new(0),
                wildcards: AtomicU64::new(0),
            }),
        }
    }

    /// Lock the stripe owning `key` (`parking_lot::Mutex` never poisons and avoids
    /// futex overhead on uncontended hits).
    #[inline]
    fn lock_key(&self, key: &CacheKey) -> MutexGuard<'_, MapState> {
        let idx = key_shard_index(key, self.inner.shards.len());
        self.inner.shards[idx].lock()
    }

    /// Move the per-entry body ceiling (`[cache]
    /// max_cacheable_response_bytes` after a SIGHUP reload, which the relay's
    /// capture follows at once): later stores are checked against it, while
    /// entries already stored stay until they expire, are evicted or are
    /// invalidated.
    pub fn set_max_entry_bytes(&self, max_entry_bytes: usize) {
        self.inner
            .max_entry_bytes
            .store(max_entry_bytes, Ordering::Relaxed);
    }

    /// This process's per-boot epoch (home role: stamped into every
    /// broadcast invalidation + the subscribe hello frame).
    pub fn epoch(&self) -> u64 {
        self.inner.epoch
    }

    /// Mint a fresh logical version (home role: stamps read misses and
    /// write invalidations from one local clock).
    pub fn next_version(&self) -> u64 {
        self.inner.next_version.fetch_add(1, Ordering::Relaxed)
    }

    /// Current value of the local version counter, without minting.
    /// Strictly greater than every version this process has stamped.
    pub fn current_version(&self) -> u64 {
        self.inner.next_version.load(Ordering::Relaxed)
    }

    /// Record a version observed from the home (edge role: SSE
    /// invalidations + the hello frame carry the home's clock). Edge
    /// reads are stamped with `observed_home_version()`, i.e. *at* the
    /// last home version — any later home write mints a strictly
    /// greater version, so its `<=` sweep always catches them.
    pub fn observe_home_version(&self, v: u64) {
        self.inner.observed_home.fetch_max(v, Ordering::Relaxed);
        self.inner
            .next_version
            .fetch_max(v.saturating_add(1), Ordering::Relaxed);
    }

    /// Last home version observed (0 until the first event/hello).
    /// The edge-role read stamp.
    pub fn observed_home_version(&self) -> u64 {
        self.inner.observed_home.load(Ordering::Relaxed)
    }

    /// Handle the home's per-boot epoch carried by an event. Returns
    /// the number of entries flushed. `0` (legacy/absent) is ignored.
    /// First sighting just records the epoch; a CHANGE means the home
    /// restarted with a reset version clock — every cached stamp is
    /// from an incomparable clock, so flush everything and reset the
    /// observed-home clock (the same event's `observe_home_version`
    /// re-syncs it).
    pub fn on_home_epoch(&self, epoch: u64) -> usize {
        if epoch == 0 {
            return 0;
        }
        let prev = self.inner.home_epoch.swap(epoch, Ordering::Relaxed);
        if prev == 0 || prev == epoch {
            return 0;
        }
        self.inner.observed_home.store(0, Ordering::Relaxed);
        self.flush_all()
    }

    /// Drop every entry. Bumps the invalidation counter BEFORE taking
    /// the map lock so in-flight epoch-gated stores are rejected (same
    /// ordering contract as `invalidate`). Returns the count dropped.
    pub fn flush_all(&self) -> usize {
        self.inner.invalidations.fetch_add(1, Ordering::Relaxed);
        self.inner.wildcards.fetch_add(1, Ordering::Relaxed);
        let mut n = 0usize;
        for shard in &self.inner.shards {
            let mut map = shard.lock();
            n += map.lru.len();
            map.lru.clear();
            map.by_table.clear();
            map.total_bytes = 0;
        }
        if n > 0 {
            self.inner.gap_flushes.fetch_add(1, Ordering::Relaxed);
        }
        n
    }

    /// Whether a home-role read stamped with `version` is still safe
    /// to cache. False once an invalidation with `up_to_version >=
    /// version` has been applied — the read may predate the write that
    /// triggered it. (Cheap unlocked fast-path; the authoritative
    /// re-check is `insert_if_fresh`.)
    pub fn should_cache(&self, version: u64) -> bool {
        version > self.inner.invalidated_hwm.load(Ordering::Relaxed)
    }

    /// Monotonic count of invalidation events applied. Edge-role reads
    /// snapshot it before forwarding; `insert_if_epoch` re-checks it
    /// under the map lock, so a store whose flight overlapped ANY
    /// invalidation is skipped (table-agnostic and conservative — the
    /// next identical read simply re-stores).
    pub fn invalidation_epoch(&self) -> u64 {
        self.inner.invalidations.load(Ordering::Relaxed)
    }

    /// Look up a cache entry. Returns None on miss or expired TTL.
    /// Bumps the LRU on hit (O(1)); increments hit/miss counters
    /// either way. Expired entries are removed lazily here.
    pub fn get(&self, key: &CacheKey) -> Option<Arc<CacheEntry>> {
        let now = Instant::now();
        let mut map = self.lock_key(key);
        match map.lru.get(key) {
            Some(e) if e.expires_at > now => {
                let out = Arc::clone(e);
                drop(map);
                self.inner.hits.fetch_add(1, Ordering::Relaxed);
                Some(out)
            }
            Some(_) => {
                // Lazy expiry: evict on read so we don't bloat memory
                // with stale entries even when nothing else touches
                // them. Counted as a miss, not an eviction.
                map.pop(key);
                drop(map);
                self.inner.misses.fetch_add(1, Ordering::Relaxed);
                None
            }
            None => {
                drop(map);
                self.inner.misses.fetch_add(1, Ordering::Relaxed);
                None
            }
        }
    }

    /// Insert / overwrite an entry. The LRU victim is auto-evicted
    /// when at capacity (O(1)). Prefer the race-checked variants on
    /// production store paths.
    pub fn insert(&self, key: CacheKey, entry: CacheEntry) {
        let mut map = self.lock_key(&key);
        self.insert_locked(&mut map, key, entry);
    }

    /// Reject (and count) an entry whose body exceeds the per-entry
    /// ceiling. Checked on every store path — the capture-side cap in
    /// the data path is the first line of defence; this is the one that
    /// holds for any other caller.
    fn oversize(&self, entry: &CacheEntry) -> bool {
        if entry.response_bytes.len() > self.inner.max_entry_bytes.load(Ordering::Relaxed) {
            self.inner.oversize_rejected.fetch_add(1, Ordering::Relaxed);
            true
        } else {
            false
        }
    }

    /// Home-role store: re-checks the invalidation high-water mark
    /// UNDER the map lock, closing the TOCTOU between an unlocked
    /// `should_cache` and the push (a concurrent `invalidate` bumps
    /// the hwm before taking this same lock, so either we see the bump
    /// here and skip, or our insert lands first and its sweep drops
    /// the entry). Returns whether the entry was stored.
    pub fn insert_if_fresh(&self, key: CacheKey, entry: CacheEntry) -> bool {
        if self.oversize(&entry) {
            return false;
        }
        let mut map = self.lock_key(&key);
        if entry.version <= self.inner.invalidated_hwm.load(Ordering::Relaxed) {
            return false;
        }
        self.insert_locked(&mut map, key, entry);
        true
    }

    /// Edge-role store: entry stamps live in the home's clock, so the
    /// hwm gate is inert (stamps == hwm right after every event).
    /// Instead the store is valid only if NO invalidation was applied
    /// since `epoch` was snapshotted (before the read was forwarded).
    /// Checked under the map lock — same ordering proof as
    /// `insert_if_fresh` (invalidate bumps the counter before locking).
    /// Returns whether the entry was stored.
    pub fn insert_if_epoch(&self, key: CacheKey, entry: CacheEntry, epoch: u64) -> bool {
        if self.oversize(&entry) {
            return false;
        }
        let mut map = self.lock_key(&key);
        if self.inner.invalidations.load(Ordering::Relaxed) != epoch {
            return false;
        }
        self.insert_locked(&mut map, key, entry);
        true
    }

    fn insert_locked(&self, map: &mut MapState, key: CacheKey, entry: CacheEntry) {
        if self.oversize(&entry) {
            return;
        }
        let tables = entry.tables.clone();
        // `push` returns the displaced pair: the old value when the
        // key was already present (an update, not an eviction), or
        // the LRU victim when capacity forced one out.
        let updating = map.lru.contains(&key);
        map.index_add(&key, &tables);
        let charge = entry_charge(&entry);
        let displaced = map.lru.push(key, Arc::new(entry));
        map.total_bytes = map.total_bytes.saturating_add(charge);
        if let Some((_old_key, old_entry)) = &displaced {
            map.total_bytes = map.total_bytes.saturating_sub(entry_charge(old_entry));
        }
        // C-01: aggregate budget — evict LRU entries until the retained
        // payload fits (a single over-budget entry is evicted too).
        while map.total_bytes > self.inner.shard_max_bytes {
            let victim = map.lru.pop_lru();
            match victim {
                Some((_k, v)) => {
                    map.total_bytes = map.total_bytes.saturating_sub(entry_charge(&v));
                    self.inner.evictions.fetch_add(1, Ordering::Relaxed);
                }
                None => break,
            }
        }
        if let Some((old_key, old_entry)) = &displaced {
            if updating {
                // Same-key overwrite: drop index links the new entry
                // no longer has (index_add above re-added the shared
                // ones).
                let stale: Vec<String> = old_entry
                    .tables
                    .iter()
                    .filter(|t| !tables.contains(t))
                    .cloned()
                    .collect();
                map.index_remove(old_key, &stale);
            } else {
                let victim_tables = old_entry.tables.clone();
                map.index_remove(old_key, &victim_tables);
            }
        }
        self.inner.inserts.fetch_add(1, Ordering::Relaxed);
        if displaced.is_some() && !updating {
            self.inner.evictions.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Remove every entry referencing ANY of `tables` (or everything if
    /// `tables` is empty) whose version `<= up_to_version`.
    /// Bumps the invalidation epoch BEFORE acquiring the map lock so any
    /// concurrent `insert_if_fresh`/`insert_if_epoch` sees the new epoch.
    pub fn invalidate(&self, up_to_version: u64, tables: &[String]) -> usize {
        self.inner.invalidations.fetch_add(1, Ordering::Relaxed);
        if tables.is_empty() {
            self.inner.wildcards.fetch_add(1, Ordering::Relaxed);
        }
        self.inner
            .invalidated_hwm
            .fetch_max(up_to_version, Ordering::Relaxed);
        let mut dropped = 0usize;
        for shard in &self.inner.shards {
            let mut map = shard.lock();
            let drop_keys: Vec<CacheKey> = if tables.is_empty() {
                map.lru
                    .iter()
                    .filter(|(_, e)| e.version <= up_to_version)
                    .map(|(k, _)| k.clone())
                    .collect()
            } else {
                let mut keys: HashSet<CacheKey> = HashSet::new();
                for t in tables {
                    if let Some(set) = map.by_table.get(t) {
                        for k in set {
                            keys.insert(k.clone());
                        }
                    }
                }
                keys.into_iter()
                    .filter(|k| {
                        map.lru
                            .peek(k)
                            .map(|e| e.version <= up_to_version)
                            .unwrap_or(false)
                    })
                    .collect()
            };
            for k in &drop_keys {
                map.pop(k);
            }
            dropped += drop_keys.len();
        }
        dropped
    }

    /// Drop every entry WITHOUT raising the invalidation high-water mark
    /// (C-03). Called on every edge (re)connect: invalidations emitted while
    /// the stream was down may have been missed, so the only safe starting
    /// state is a cold cache. Returns the number of entries dropped.
    pub fn flush(&self) -> usize {
        self.inner.wildcards.fetch_add(1, Ordering::Relaxed);
        let mut dropped = 0usize;
        for shard in &self.inner.shards {
            let mut map = shard.lock();
            dropped += map.lru.len();
            map.lru.clear();
            map.by_table.clear();
            map.total_bytes = 0;
        }
        if dropped > 0 {
            self.inner.gap_flushes.fetch_add(1, Ordering::Relaxed);
        }
        dropped
    }

    /// Monotonic count of whole-cache invalidations (`invalidate` with an empty
    /// table set, [`Self::flush_all`], [`Self::flush`]).
    pub fn wildcard_invalidations(&self) -> u64 {
        self.inner.wildcards.load(Ordering::Relaxed)
    }

    /// Aggregate retained payload bytes, including per-entry overhead (C-01).
    pub fn retained_bytes(&self) -> usize {
        self.inner.shards.iter().map(|s| s.lock().total_bytes).sum()
    }

    pub fn stats(&self) -> EdgeCacheStats {
        let current_entries: usize = self.inner.shards.iter().map(|s| s.lock().lru.len()).sum();
        EdgeCacheStats {
            hits: self.inner.hits.load(Ordering::Relaxed),
            misses: self.inner.misses.load(Ordering::Relaxed),
            inserts: self.inner.inserts.load(Ordering::Relaxed),
            invalidations_received: self.inner.invalidations.load(Ordering::Relaxed),
            entries_evicted: self.inner.evictions.load(Ordering::Relaxed),
            current_entries,
            oversize_rejected: self.inner.oversize_rejected.load(Ordering::Relaxed),
            gap_flushes: self.inner.gap_flushes.load(Ordering::Relaxed),
        }
    }

    /// Test-only: deterministic insert with explicit version + TTL.
    pub fn insert_with(&self, key: CacheKey, entry: CacheEntry) {
        self.insert(key, entry);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn entry(version: u64, body: &[u8], tables: &[&str], ttl: Duration) -> CacheEntry {
        CacheEntry {
            version,
            response_bytes: Bytes::copy_from_slice(body),
            tables: tables.iter().map(|s| s.to_string()).collect(),
            expires_at: Instant::now() + ttl,
        }
    }

    /// C-01: aggregate byte budget evicts LRU entries; accounting is exact
    /// across insert, replacement and invalidation.
    #[test]
    fn aggregate_byte_budget_evicts_and_accounts_exactly() {
        let per = 100usize + 128; // body + fixed overhead
        let c = EdgeCache::with_budget(10, usize::MAX, per * 2);
        let k1 = CacheKey::new("fp1", "p1");
        let k2 = CacheKey::new("fp2", "p2");
        let k3 = CacheKey::new("fp3", "p3");
        let e = |v: u64| entry(v, &[b'x'; 100], &["users"], Duration::from_secs(60));

        c.insert(k1.clone(), e(1));
        c.insert(k2.clone(), e(2));
        assert_eq!(c.retained_bytes(), per * 2);
        assert_eq!(c.stats().entries_evicted, 0);

        // Third entry forces the aggregate budget: LRU (k1) is evicted.
        c.insert(k3.clone(), e(3));
        assert_eq!(c.retained_bytes(), per * 2, "budget enforced exactly");
        assert_eq!(c.stats().entries_evicted, 1, "one LRU eviction");
        assert!(c.get(&k1).is_none(), "LRU victim gone");
        assert!(c.get(&k3).is_some(), "new entry retained");

        // Same-key replacement must not double-charge.
        c.insert(k3.clone(), e(4));
        assert_eq!(c.retained_bytes(), per * 2);

        // Invalidation reclaims the retained bytes exactly.
        c.invalidate(10, &[]);
        assert_eq!(c.retained_bytes(), 0);
    }

    /// C-03: a gap flush drops everything, reclaims the byte budget and does
    /// not poison later inserts.
    #[test]
    fn gap_flush_reclaims_and_does_not_poison_inserts() {
        let c = EdgeCache::new(10);
        let k = CacheKey::new("fp1", "p1");
        c.insert(
            k.clone(),
            entry(1, b"row", &["users"], Duration::from_secs(60)),
        );
        assert!(c.retained_bytes() > 0);
        assert_eq!(c.flush_all(), 1, "one entry dropped");
        assert_eq!(c.retained_bytes(), 0, "byte budget reclaimed");
        assert_eq!(c.stats().gap_flushes, 1);
        // A fresh entry still inserts (the flush did not raise the hwm).
        c.insert(
            k.clone(),
            entry(2, b"row2", &["users"], Duration::from_secs(60)),
        );
        assert!(c.get(&k).is_some());
    }

    #[test]
    fn insert_then_get_returns_value() {
        let c = EdgeCache::new(10);
        let k = CacheKey::new("fp1", "p1");
        c.insert(
            k.clone(),
            entry(1, b"row", &["users"], Duration::from_secs(60)),
        );
        let got = c.get(&k).expect("hit");
        assert_eq!(&got.response_bytes[..], b"row");
    }

    #[test]
    fn miss_returns_none() {
        let c = EdgeCache::new(10);
        assert!(c.get(&CacheKey::new("fp1", "p1")).is_none());
        assert_eq!(c.stats().misses, 1);
    }

    #[test]
    fn key_isolates_database_and_user_verbatim() {
        // F13: tenant identity is part of key EQUALITY, not just the
        // hash — a params_hash collision alone can never alias tenants.
        let c = EdgeCache::new(10);
        let a = CacheKey {
            fingerprint: "FP".into(),
            params_hash: "SAMEHASH".into(),
            database: "tenant_a".into(),
            user: "alice".into(),
        };
        let b = CacheKey {
            database: "tenant_b".into(),
            ..a.clone()
        };
        let u = CacheKey {
            user: "bob".into(),
            ..a.clone()
        };
        assert_ne!(a, b);
        assert_ne!(a, u);
        c.insert(
            a.clone(),
            entry(1, b"a-rows", &["t"], Duration::from_secs(60)),
        );
        assert!(c.get(&b).is_none(), "other database must not alias");
        assert!(c.get(&u).is_none(), "other user must not alias");
        assert!(c.get(&a).is_some());
    }

    #[test]
    fn expired_entry_is_dropped_on_read() {
        let c = EdgeCache::new(10);
        let k = CacheKey::new("fp1", "p1");
        // Insert with a 0-duration TTL — already expired.
        let mut e = entry(1, b"x", &[], Duration::from_secs(0));
        e.expires_at = Instant::now() - Duration::from_millis(1);
        c.insert(k.clone(), e);
        assert!(c.get(&k).is_none());
        let s = c.stats();
        assert_eq!(s.current_entries, 0);
        assert_eq!(s.misses, 1, "expired read counts as a miss");
        assert_eq!(s.entries_evicted, 0, "TTL expiry is not an LRU eviction");
    }

    #[test]
    fn lru_evicts_oldest_when_over_capacity() {
        let c = EdgeCache::new(3);
        for i in 0..5 {
            let k = CacheKey::new(format!("fp{}", i), "p");
            c.insert(k, entry(i, b"x", &[], Duration::from_secs(60)));
        }
        // Capacity 3, inserted 5 → 2 evictions.
        assert_eq!(c.stats().entries_evicted, 2);
        assert_eq!(c.stats().current_entries, 3);
        // The two oldest (fp0, fp1) should be gone.
        assert!(c.get(&CacheKey::new("fp0", "p")).is_none());
        assert!(c.get(&CacheKey::new("fp1", "p")).is_none());
        assert!(c.get(&CacheKey::new("fp4", "p")).is_some());
    }

    #[test]
    fn lru_promotes_recently_read_entries() {
        let c = EdgeCache::new(3);
        for i in 0..3 {
            let k = CacheKey::new(format!("fp{}", i), "p");
            c.insert(k, entry(i, b"x", &[], Duration::from_secs(60)));
        }
        // Read fp0 — promotes it to most-recently-used.
        let _ = c.get(&CacheKey::new("fp0", "p"));
        // Insert one more, should evict fp1 (now the oldest).
        c.insert(
            CacheKey::new("fp3", "p"),
            entry(3, b"x", &[], Duration::from_secs(60)),
        );
        assert!(c.get(&CacheKey::new("fp0", "p")).is_some());
        assert!(c.get(&CacheKey::new("fp1", "p")).is_none());
        assert!(c.get(&CacheKey::new("fp2", "p")).is_some());
        assert!(c.get(&CacheKey::new("fp3", "p")).is_some());
    }

    #[test]
    fn eviction_counter_respects_lru_order_at_capacity() {
        // Insert A, B at cap 2; touch A; insert C → B (LRU) evicted.
        let c = EdgeCache::new(2);
        c.insert(
            CacheKey::new("a", "p"),
            entry(1, b"a", &[], Duration::from_secs(60)),
        );
        c.insert(
            CacheKey::new("b", "p"),
            entry(2, b"b", &[], Duration::from_secs(60)),
        );
        assert_eq!(c.stats().entries_evicted, 0);
        assert!(c.get(&CacheKey::new("a", "p")).is_some());
        c.insert(
            CacheKey::new("c", "p"),
            entry(3, b"c", &[], Duration::from_secs(60)),
        );
        let s = c.stats();
        assert_eq!(s.entries_evicted, 1);
        assert_eq!(s.current_entries, 2);
        assert!(c.get(&CacheKey::new("b", "p")).is_none(), "b was the LRU");
        assert!(c.get(&CacheKey::new("a", "p")).is_some());
        assert!(c.get(&CacheKey::new("c", "p")).is_some());
    }

    #[test]
    fn overwrite_same_key_is_not_an_eviction() {
        let c = EdgeCache::new(2);
        let k = CacheKey::new("a", "p");
        c.insert(k.clone(), entry(1, b"v1", &[], Duration::from_secs(60)));
        c.insert(k.clone(), entry(2, b"v2", &[], Duration::from_secs(60)));
        let s = c.stats();
        assert_eq!(s.entries_evicted, 0);
        assert_eq!(s.inserts, 2);
        assert_eq!(&c.get(&k).expect("hit").response_bytes[..], b"v2");
    }

    #[test]
    fn invalidate_drops_old_versions_only() {
        let c = EdgeCache::new(10);
        c.insert(
            CacheKey::new("fp1", "p"),
            entry(5, b"v5", &["users"], Duration::from_secs(60)),
        );
        c.insert(
            CacheKey::new("fp2", "p"),
            entry(10, b"v10", &["users"], Duration::from_secs(60)),
        );
        let dropped = c.invalidate(7, &["users".to_string()]);
        assert_eq!(dropped, 1);
        assert!(c.get(&CacheKey::new("fp1", "p")).is_none());
        assert!(c.get(&CacheKey::new("fp2", "p")).is_some());
    }

    #[test]
    fn invalidate_filters_by_tables() {
        let c = EdgeCache::new(10);
        c.insert(
            CacheKey::new("fp1", "p"),
            entry(5, b"x", &["users"], Duration::from_secs(60)),
        );
        c.insert(
            CacheKey::new("fp2", "p"),
            entry(5, b"y", &["orders"], Duration::from_secs(60)),
        );
        let dropped = c.invalidate(100, &["users".to_string()]);
        assert_eq!(dropped, 1);
        assert!(c.get(&CacheKey::new("fp1", "p")).is_none());
        assert!(c.get(&CacheKey::new("fp2", "p")).is_some());
    }

    #[test]
    fn invalidate_matches_any_of_the_entry_tables() {
        // Reverse-index sweep must catch an entry via its SECOND table.
        let c = EdgeCache::new(10);
        c.insert(
            CacheKey::new("fp1", "p"),
            entry(5, b"x", &["users", "orders"], Duration::from_secs(60)),
        );
        let dropped = c.invalidate(100, &["orders".to_string()]);
        assert_eq!(dropped, 1);
        assert!(c.get(&CacheKey::new("fp1", "p")).is_none());
    }

    #[test]
    fn table_index_survives_eviction_and_overwrite() {
        // Evicted / overwritten entries must leave no stale index links
        // (a stale link would inflate later sweeps or leak memory).
        let c = EdgeCache::new(2);
        c.insert(
            CacheKey::new("a", "p"),
            entry(1, b"a", &["users"], Duration::from_secs(60)),
        );
        // Overwrite a with a different table set.
        c.insert(
            CacheKey::new("a", "p"),
            entry(2, b"a2", &["orders"], Duration::from_secs(60)),
        );
        // Fill + force eviction of `a` (LRU).
        c.insert(
            CacheKey::new("b", "p"),
            entry(3, b"b", &["users"], Duration::from_secs(60)),
        );
        c.insert(
            CacheKey::new("c", "p"),
            entry(4, b"c", &["users"], Duration::from_secs(60)),
        );
        // `a` (orders) was evicted; sweeping orders must drop nothing.
        assert_eq!(c.invalidate(100, &["orders".to_string()]), 0);
        // Sweeping the stale pre-overwrite table of `a` (users) drops
        // only the live users entries (b, c).
        assert_eq!(c.invalidate(100, &["users".to_string()]), 2);
        assert_eq!(c.stats().current_entries, 0);
    }

    #[test]
    fn invalidate_with_no_tables_drops_everything_within_version() {
        let c = EdgeCache::new(10);
        c.insert(
            CacheKey::new("fp1", "p"),
            entry(5, b"x", &["users"], Duration::from_secs(60)),
        );
        c.insert(
            CacheKey::new("fp2", "p"),
            entry(10, b"y", &["orders"], Duration::from_secs(60)),
        );
        let dropped = c.invalidate(7, &[]);
        assert_eq!(dropped, 1, "fp1 (v5) should be dropped, fp2 (v10) kept");
        assert!(c.get(&CacheKey::new("fp2", "p")).is_some());
    }

    #[test]
    fn next_version_is_monotonic() {
        let c = EdgeCache::new(10);
        let v1 = c.next_version();
        let v2 = c.next_version();
        let v3 = c.next_version();
        assert!(v1 < v2 && v2 < v3);
        assert_eq!(v1, 1, "version counter starts at 1");
    }

    #[test]
    fn should_cache_gated_by_invalidation_hwm() {
        let c = EdgeCache::new(10);
        // Nothing invalidated yet — every positive version is cacheable.
        assert!(c.should_cache(1));
        let _ = c.invalidate(7, &["users".to_string()]);
        assert!(!c.should_cache(7), "version == hwm must not be cached");
        assert!(!c.should_cache(3), "version < hwm must not be cached");
        assert!(c.should_cache(8), "version > hwm is cacheable");
        // The hwm only ratchets up: a lower invalidation doesn't lower it.
        let _ = c.invalidate(2, &[]);
        assert!(!c.should_cache(7));
        assert!(c.should_cache(8));
    }

    #[test]
    fn insert_if_fresh_rejects_read_invalidated_in_flight() {
        // F18 repro: gate check passes, a full invalidation completes,
        // THEN the insert runs — the locked re-check must reject it.
        let c = EdgeCache::new(10);
        let read_version = c.next_version();
        assert!(c.should_cache(read_version)); // unlocked fast-path passes
        let w = c.next_version();
        let _ = c.invalidate(w, &["users".to_string()]); // completes fully
        let stored = c.insert_if_fresh(
            CacheKey::new("fp", "p"),
            entry(read_version, b"stale", &["users"], Duration::from_secs(60)),
        );
        assert!(!stored, "stale store must be rejected under the lock");
        assert!(c.get(&CacheKey::new("fp", "p")).is_none());
        // A read stamped after the invalidation stores fine.
        let fresh = c.next_version();
        assert!(c.insert_if_fresh(
            CacheKey::new("fp", "p"),
            entry(fresh, b"fresh", &["users"], Duration::from_secs(60)),
        ));
    }

    #[test]
    fn insert_if_epoch_rejects_after_any_invalidation() {
        // F1 edge-role store gate: snapshot before forwarding, reject
        // when any invalidation (or flush) landed in between.
        let c = EdgeCache::new(10);
        let epoch = c.invalidation_epoch();
        let _ = c.invalidate(5, &["users".to_string()]);
        let stored = c.insert_if_epoch(
            CacheKey::new("fp", "p"),
            entry(0, b"stale", &["users"], Duration::from_secs(60)),
            epoch,
        );
        assert!(!stored);
        // Caching resumes with a fresh snapshot.
        let epoch2 = c.invalidation_epoch();
        assert!(c.insert_if_epoch(
            CacheKey::new("fp", "p"),
            entry(
                c.observed_home_version(),
                b"fresh",
                &["users"],
                Duration::from_secs(60)
            ),
            epoch2,
        ));
        assert!(c.get(&CacheKey::new("fp", "p")).is_some());
    }

    #[test]
    fn edge_stamps_in_home_domain_are_swept_by_next_home_write() {
        // F1 repro (old scheme cached entries ABOVE the home clock, so
        // the next home invalidation swept nothing): entries stamped
        // with the observed home version must be dropped by the next
        // home write's `<=` sweep.
        let c = EdgeCache::new(10);
        c.observe_home_version(5);
        let stamp = c.observed_home_version();
        assert_eq!(stamp, 5);
        c.insert(
            CacheKey::new("fp", "p"),
            entry(stamp, b"rows", &["users"], Duration::from_secs(60)),
        );
        // Home's next write mints 6 and sweeps <= 6.
        assert_eq!(c.invalidate(6, &["users".to_string()]), 1);
        assert!(c.get(&CacheKey::new("fp", "p")).is_none());
    }

    #[test]
    fn fresh_boot_edge_entries_swept_by_first_invalidation() {
        // Before any home contact observed_home is 0; the first real
        // invalidation must still sweep those entries.
        let c = EdgeCache::new(10);
        assert_eq!(c.observed_home_version(), 0);
        c.insert(
            CacheKey::new("fp", "p"),
            entry(0, b"rows", &["users"], Duration::from_secs(60)),
        );
        assert_eq!(c.invalidate(1, &["users".to_string()]), 1);
    }

    #[test]
    fn observe_home_version_advances_counter() {
        let c = EdgeCache::new(10);
        c.observe_home_version(100);
        assert_eq!(c.observed_home_version(), 100);
        assert!(c.next_version() > 100);
        // Observing an older version never moves the clocks backwards.
        c.observe_home_version(5);
        assert_eq!(c.observed_home_version(), 100);
        assert!(c.next_version() > 100);
    }

    #[test]
    fn home_epoch_change_flushes_and_resets_observed_home() {
        // F9: a home restart resets its version clock. The epoch change
        // must flush everything (old stamps are incomparable) and reset
        // the observed-home clock so re-sync starts clean.
        let c = EdgeCache::new(10);
        assert_eq!(c.on_home_epoch(1111), 0, "first sighting records only");
        c.observe_home_version(1_000_000);
        c.insert(
            CacheKey::new("fp", "p"),
            entry(1_000_000, b"old", &["users"], Duration::from_secs(60)),
        );
        // Same epoch again: nothing happens.
        assert_eq!(c.on_home_epoch(1111), 0);
        assert!(c.get(&CacheKey::new("fp", "p")).is_some());
        // Restarted home (new epoch): flush + reset.
        assert_eq!(c.on_home_epoch(2222), 1);
        assert!(c.get(&CacheKey::new("fp", "p")).is_none());
        assert_eq!(c.observed_home_version(), 0);
        // Legacy events (epoch 0) never trigger a flush.
        c.insert(
            CacheKey::new("fp2", "p"),
            entry(1, b"x", &[], Duration::from_secs(60)),
        );
        assert_eq!(c.on_home_epoch(0), 0);
        assert!(c.get(&CacheKey::new("fp2", "p")).is_some());
    }

    #[test]
    fn process_epoch_is_stable_and_nonzero() {
        let c = EdgeCache::new(2);
        assert_ne!(c.epoch(), 0);
        assert_eq!(c.epoch(), c.epoch());
    }

    #[test]
    fn stats_track_hits_and_misses() {
        let c = EdgeCache::new(10);
        let k = CacheKey::new("fp1", "p");
        c.insert(k.clone(), entry(1, b"x", &[], Duration::from_secs(60)));
        let _ = c.get(&k);
        let _ = c.get(&k);
        let _ = c.get(&CacheKey::new("missing", "p"));
        let s = c.stats();
        assert_eq!(s.hits, 2);
        assert_eq!(s.misses, 1);
        assert_eq!(s.inserts, 1);
    }

    #[test]
    fn invalidate_bumps_received_counter() {
        let c = EdgeCache::new(10);
        let _ = c.invalidate(1, &[]);
        let _ = c.invalidate(2, &["users".to_string()]);
        assert_eq!(c.stats().invalidations_received, 2);
    }

    /// O1: `max_entries` bounds the entry COUNT only — one giant entry blows
    /// the whole budget on its own. Every store path must refuse a body larger
    /// than `[cache] max_cacheable_response_bytes` and count the refusal.
    #[test]
    fn oversize_entries_are_never_inserted() {
        let c = EdgeCache::with_limits(10, 16);
        let small = entry(1, b"tiny", &["users"], Duration::from_secs(60));
        let big = entry(1, &[b'x'; 17], &["users"], Duration::from_secs(60));

        // Plain insert.
        c.insert(CacheKey::new("big", "p"), big.clone());
        assert!(c.get(&CacheKey::new("big", "p")).is_none());
        // Home-role race-checked insert.
        assert!(!c.insert_if_fresh(CacheKey::new("big2", "p"), big.clone()));
        assert!(c.get(&CacheKey::new("big2", "p")).is_none());
        // Edge-role race-checked insert.
        let epoch = c.invalidation_epoch();
        assert!(!c.insert_if_epoch(CacheKey::new("big3", "p"), big, epoch));
        assert!(c.get(&CacheKey::new("big3", "p")).is_none());

        // Exactly-at-the-cap entries still store (the bound is inclusive).
        let at_cap = entry(1, &[b'y'; 16], &["users"], Duration::from_secs(60));
        c.insert(CacheKey::new("atcap", "p"), at_cap);
        assert!(c.get(&CacheKey::new("atcap", "p")).is_some());
        c.insert(CacheKey::new("small", "p"), small);
        assert!(c.get(&CacheKey::new("small", "p")).is_some());

        let s = c.stats();
        assert_eq!(s.oversize_rejected, 3, "one per refused store path");
        assert_eq!(s.inserts, 2, "only the two in-budget entries landed");
        assert_eq!(s.current_entries, 2);

        // The count-only constructor keeps the pre-fix (unbounded) behaviour
        // for tools/tests that do not wire the cap.
        let unbounded = EdgeCache::new(10);
        unbounded.insert(
            CacheKey::new("big", "p"),
            entry(1, &[b'x'; 4096], &[], Duration::from_secs(60)),
        );
        assert!(unbounded.get(&CacheKey::new("big", "p")).is_some());
        assert_eq!(unbounded.stats().oversize_rejected, 0);
    }

    /// A SIGHUP that changes `[cache] max_cacheable_response_bytes` moves the
    /// capture ceiling at once; the per-entry ceiling follows, so a capture
    /// within the new one is stored instead of refused as oversize.
    #[test]
    fn the_entry_ceiling_moves_with_a_reload() {
        let c = EdgeCache::with_limits(10, 16);
        let body = entry(1, &[b'x'; 24], &["users"], Duration::from_secs(60));
        assert!(!c.insert_if_fresh(CacheKey::new("a", "p"), body.clone()));
        c.set_max_entry_bytes(32);
        assert!(c.insert_if_fresh(CacheKey::new("a", "p"), body.clone()));
        assert!(c.get(&CacheKey::new("a", "p")).is_some());
        // Lowered again: later stores are refused, the stored one stays.
        c.set_max_entry_bytes(16);
        assert!(!c.insert_if_fresh(CacheKey::new("b", "p"), body));
        assert!(c.get(&CacheKey::new("a", "p")).is_some());
        assert_eq!(c.stats().oversize_rejected, 2);
    }

    #[test]
    fn concurrent_get_insert_invalidate() {
        // Smoke-test the single lock under contention: no deadlock,
        // no panic, and the map stays within capacity.
        let c = EdgeCache::new(64);
        let mut handles = Vec::new();
        for t in 0..4u64 {
            let c = c.clone();
            handles.push(std::thread::spawn(move || {
                for i in 0..500u64 {
                    let k = CacheKey::new(format!("fp{}", (t * 500 + i) % 100), "p");
                    if i % 7 == 0 {
                        let v = c.next_version();
                        let _ = c.invalidate(v, &["users".to_string()]);
                    } else if i % 3 == 0 {
                        let v = c.next_version();
                        c.insert(k, entry(v, b"x", &["users"], Duration::from_secs(60)));
                    } else {
                        let _ = c.get(&k);
                    }
                }
            }));
        }
        for h in handles {
            h.join().expect("worker panicked");
        }
        assert!(c.stats().current_entries <= 64);
    }

    #[test]
    fn panics_on_zero_capacity() {
        let res = std::panic::catch_unwind(|| EdgeCache::new(0));
        assert!(res.is_err());
    }
}
