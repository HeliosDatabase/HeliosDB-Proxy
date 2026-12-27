//! L3 Distributed Cache — local tier backed by the authenticated invalidation stream.
//!
//! The legacy unauthenticated TCP peer cache mesh (GET / PUT / PING / raw
//! INVALIDATE over an unauthenticated port) has been replaced by
//! [`crate::distribcache::invalidation_stream::InvalidationStream`], which
//! authenticates every invalidation frame with HMAC-SHA256, enforces
//! timestamp, nonce, and sequence replay protection, and guarantees zero stale
//! rows on reconnect via sequence catch-up or full cache generation bumps.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use dashmap::DashMap;
use tokio::net::TcpListener;

use super::{CacheEntry, TierStats};
use crate::distribcache::invalidation_stream::{
    InvalidationStream, InvalidationStreamConfig, InvalidationStreamStats,
};
use crate::distribcache::QueryFingerprint;

pub use crate::distribcache::invalidation_stream::PeerOpReport;

/// Outcome of [`DistributedCache::insert`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReplicationReport {
    /// Whether this node stored the entry locally.
    pub stored_locally: bool,
    /// Per-peer outcome (empty: entries stay local; only authenticated
    /// invalidations cross the network).
    pub peers: PeerOpReport,
}

impl ReplicationReport {
    /// Whether the entry was stored locally.
    pub fn stored_anywhere(&self) -> bool {
        self.stored_locally || !self.peers.acknowledged.is_empty()
    }
}

type InvalidateTableCb = Arc<dyn Fn(&str) + Send + Sync>;
type InvalidateAllCb = Arc<dyn Fn() + Send + Sync>;

/// Local L3 cache tier paired with an authenticated [`InvalidationStream`].
pub struct DistributedCache {
    local: DashMap<u64, CacheEntry>,
    stream: Arc<InvalidationStream>,
    hits: AtomicU64,
    misses: AtomicU64,
    replication_failures: AtomicU64,
    on_invalidate_table: parking_lot::RwLock<Option<InvalidateTableCb>>,
    on_invalidate_all: parking_lot::RwLock<Option<InvalidateAllCb>>,
}

impl DistributedCache {
    /// Create a local L3 store with configured peer invalidation endpoints.
    ///
    /// Without calling [`Self::with_secret`] or [`Self::new_authenticated`],
    /// the underlying [`InvalidationStream`] has no HMAC secret and fails
    /// closed for both inbound listening and outbound peer delivery.
    pub fn new(_replication_factor: u32, peer_addrs: Vec<SocketAddr>) -> Self {
        Self::from_stream_config(InvalidationStreamConfig {
            peers: peer_addrs,
            ..Default::default()
        })
    }

    /// Create an L3 cache tier with an HMAC-SHA256 authenticated invalidation
    /// stream.
    pub fn new_authenticated(
        peer_addrs: Vec<SocketAddr>,
        secret: impl Into<String>,
        node_id: Option<String>,
    ) -> Self {
        let mut cfg = InvalidationStreamConfig {
            peers: peer_addrs,
            secret: Some(secret.into()),
            ..Default::default()
        };
        if let Some(id) = node_id {
            cfg.node_id = id;
        }
        Self::from_stream_config(cfg)
    }

    /// Build from an explicit [`InvalidationStreamConfig`].
    pub fn from_stream_config(config: InvalidationStreamConfig) -> Self {
        let stream = Arc::new(InvalidationStream::new(config));
        Self {
            local: DashMap::new(),
            stream,
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            replication_failures: AtomicU64::new(0),
            on_invalidate_table: parking_lot::RwLock::new(None),
            on_invalidate_all: parking_lot::RwLock::new(None),
        }
    }

    /// Access the underlying authenticated [`InvalidationStream`].
    pub fn invalidation_stream(&self) -> &Arc<InvalidationStream> {
        &self.stream
    }

    /// Configure or rotate the shared HMAC-SHA256 invalidation secret.
    pub fn set_secret(&self, secret: Option<String>) {
        self.stream.set_secret(secret);
    }

    /// Register a local hook fired when an authenticated inbound frame
    /// invalidates a table.
    pub fn set_on_invalidate_table(&self, hook: Arc<dyn Fn(&str) + Send + Sync>) {
        *self.on_invalidate_table.write() = Some(Arc::clone(&hook));
        self.stream
            .set_on_invalidate_tables(Arc::new(move |tables| {
                for table in tables {
                    hook(table);
                }
            }));
    }

    /// Register a local hook fired when an authenticated inbound frame,
    /// sequence gap, or epoch change triggers a full cache generation bump.
    pub fn set_on_invalidate_all(&self, hook: Arc<dyn Fn() + Send + Sync>) {
        *self.on_invalidate_all.write() = Some(Arc::clone(&hook));
        self.stream.set_on_invalidate_all(hook);
    }

    /// Look up an entry locally (no remote unauthenticated GET traffic).
    pub async fn get(&self, fingerprint: &QueryFingerprint) -> Option<CacheEntry> {
        let key = self.fingerprint_to_hash(fingerprint);
        if let Some(entry) = self.local.get(&key) {
            if !entry.is_expired() {
                self.hits.fetch_add(1, Ordering::Relaxed);
                return Some(entry.clone());
            }
            drop(entry);
            self.local.remove(&key);
        }
        self.misses.fetch_add(1, Ordering::Relaxed);
        None
    }

    /// Store an entry locally. Cached rows are never pushed over an
    /// unauthenticated peer mesh; peers stay coherent via authenticated
    /// invalidation streams.
    pub async fn insert(
        &self,
        fingerprint: QueryFingerprint,
        entry: CacheEntry,
    ) -> ReplicationReport {
        let key = self.fingerprint_to_hash(&fingerprint);
        self.local.insert(key, entry);
        ReplicationReport {
            stored_locally: true,
            peers: PeerOpReport::default(),
        }
    }

    /// Number of replication failures (always 0 now that cache payloads stay
    /// local and only invalidations cross the network).
    pub fn replication_failures(&self) -> u64 {
        self.replication_failures.load(Ordering::Relaxed)
    }

    /// Peer invalidations that failed authentication or delivery.
    pub fn invalidation_failures(&self) -> u64 {
        self.stream.stats().delivery_failures
    }

    /// Snapshot of authenticated invalidation stream statistics.
    pub fn stream_stats(&self) -> InvalidationStreamStats {
        self.stream.stats()
    }

    /// Add a peer to the authenticated invalidation fan-out set.
    pub fn add_peer(&self, addr: SocketAddr) {
        self.stream.add_peer(addr);
    }

    /// Remove a peer from the authenticated invalidation fan-out set.
    pub fn remove_peer(&self, addr: &SocketAddr) {
        self.stream.remove_peer(addr);
    }

    /// Invalidate a single entry locally and stream its referenced tables'
    /// invalidations to peers.
    pub async fn invalidate(&self, fingerprint: &QueryFingerprint) -> PeerOpReport {
        let key = self.fingerprint_to_hash(fingerprint);
        let removed_tables = self
            .local
            .remove(&key)
            .map(|(_, e)| e.tables)
            .unwrap_or_default();
        let tables = if !fingerprint.tables.is_empty() {
            fingerprint.tables.clone()
        } else {
            removed_tables
        };
        if tables.is_empty() {
            self.stream.broadcast_all().await
        } else {
            self.stream.broadcast_tables(&tables).await
        }
    }

    /// Invalidate every local entry touching `table` and stream the
    /// authenticated table invalidation to all peers.
    pub async fn invalidate_table(&self, table: &str) -> PeerOpReport {
        self.remove_local_table(table);
        self.stream.broadcast_tables(&[table.to_string()]).await
    }

    /// Clear all local entries and stream an authenticated full-reset
    /// invalidation to all peers.
    pub async fn invalidate_all(&self) -> PeerOpReport {
        self.local.clear();
        self.stream.broadcast_all().await
    }

    /// Remove local entries that reference `table`.
    fn remove_local_table(&self, table: &str) -> u32 {
        let before = self.local.len();
        self.local
            .retain(|_, entry| !entry.tables.iter().any(|t| t.eq_ignore_ascii_case(table)));
        before.saturating_sub(self.local.len()) as u32
    }

    fn fingerprint_to_hash(&self, fingerprint: &QueryFingerprint) -> u64 {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let mut hasher = DefaultHasher::new();
        fingerprint.template.hash(&mut hasher);
        if let Some(param) = fingerprint.param_hash {
            param.hash(&mut hasher);
        }
        hasher.finish()
    }

    /// Local tier statistics.
    pub fn stats(&self) -> TierStats {
        let local_size: usize = self.local.iter().map(|e| e.value().size()).sum();
        let peers = self.stream.peer_count() as u32 + 1;

        TierStats {
            size_bytes: local_size as u64,
            max_size_bytes: 0,
            entry_count: self.local.len() as u64,
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            evictions: 0,
            compression_ratio: None,
            peer_count: Some(peers),
            healthy_peers: Some(peers),
        }
    }

    /// Configured peer invalidation endpoints.
    pub fn peer_addrs(&self) -> Vec<SocketAddr> {
        self.stream.peer_addrs()
    }

    /// Copy valid local entries to another cache (for branch merging).
    pub fn copy_valid_entries_to(&self, target: &DistributedCache) {
        for entry in self.local.iter() {
            if !entry.value().is_expired() {
                target.local.insert(*entry.key(), entry.value().clone());
            }
        }
    }

    /// Bind and serve the authenticated invalidation stream on `addr`.
    pub async fn serve(self: Arc<Self>, addr: SocketAddr) -> std::io::Result<()> {
        self.install_local_eviction_hooks();
        Arc::clone(&self.stream).serve(addr).await
    }

    /// Serve the authenticated invalidation stream on an already-bound
    /// listener. Fails closed for all inbound connections when no secret is
    /// configured.
    pub async fn serve_on(self: Arc<Self>, listener: TcpListener) {
        self.install_local_eviction_hooks();
        Arc::clone(&self.stream).serve_on(listener).await;
    }

    fn install_local_eviction_hooks(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        self.stream
            .set_on_invalidate_tables(Arc::new(move |tables| {
                if let Some(this) = weak.upgrade() {
                    for table in tables {
                        this.remove_local_table(table);
                        if let Some(hook) = this.on_invalidate_table.read().as_ref() {
                            hook(table);
                        }
                    }
                }
            }));
        let weak_all = Arc::downgrade(self);
        self.stream.set_on_invalidate_all(Arc::new(move || {
            if let Some(this) = weak_all.upgrade() {
                this.local.clear();
                if let Some(hook) = this.on_invalidate_all.read().as_ref() {
                    hook();
                }
            }
        }));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn local_insert_get_and_invalidate() {
        let cache = DistributedCache::new(1, Vec::new());
        let fp = QueryFingerprint::from_query("SELECT * FROM users");
        let entry = CacheEntry::new(vec![1, 2, 3], vec!["users".to_string()], 1)
            .with_ttl(Duration::from_secs(300));

        let report = cache.insert(fp.clone(), entry).await;
        assert!(report.stored_locally);
        assert!(report.peers.is_complete());

        let result = cache.get(&fp).await;
        assert_eq!(result.unwrap().data, vec![1, 2, 3]);

        cache.invalidate_table("users").await;
        assert!(cache.get(&fp).await.is_none());
    }

    #[tokio::test]
    async fn authenticated_table_invalidation_reaches_live_peer() {
        let secret = "test-shared-hmac-secret";
        let peer = Arc::new(DistributedCache::new_authenticated(
            Vec::new(),
            secret,
            Some("peer-b".into()),
        ));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(Arc::clone(&peer).serve_on(listener));

        let users = QueryFingerprint::from_query("SELECT * FROM users");
        let orders = QueryFingerprint::from_query("SELECT * FROM orders");
        peer.insert(
            users.clone(),
            CacheEntry::new(vec![1], vec!["users".to_string()], 1),
        )
        .await;
        peer.insert(
            orders.clone(),
            CacheEntry::new(vec![2], vec!["orders".to_string()], 1),
        )
        .await;

        let sender = DistributedCache::new_authenticated(vec![addr], secret, Some("peer-a".into()));
        let report = sender.invalidate_table("USERS").await;
        assert!(report.is_complete(), "{report:?}");
        assert_eq!(report.acknowledged, vec![addr]);
        assert!(peer.get(&users).await.is_none());
        assert!(peer.get(&orders).await.is_some());

        srv.abort();
    }

    #[tokio::test]
    async fn unauthenticated_peer_invalidation_fails_closed() {
        let peer = Arc::new(DistributedCache::new(1, Vec::new()));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(Arc::clone(&peer).serve_on(listener));

        let sender = DistributedCache::new(1, vec![addr]);
        let report = sender.invalidate_table("users").await;
        assert!(!report.is_complete());
        assert_eq!(sender.invalidation_failures(), 1);
        srv.abort();
    }
}
