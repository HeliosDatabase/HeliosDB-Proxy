//! Rate Limit Metrics
//!
//! Metrics collection and statistics for rate limiting decisions.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use dashmap::DashMap;

use super::limiter::{LimiterKey, RateLimitResult};

/// What became of one request at the limiter, the `decision` label of
/// `heliosdb_proxy_rate_limit_decisions_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecisionKind {
    /// Admitted at once.
    Allowed,
    /// Admitted after waiting its turn in the bucket's queue.
    Queued,
    /// Admitted after throttle delays.
    Throttled,
    /// Admitted over the limit with a warning (`ExceededAction::Warn`).
    Warned,
    /// Refused: over the limit, its queue full, or no token within the
    /// longest wait.
    Refused,
    /// A message continuing an admitted request that waited for its token
    /// (never refused).
    Paced,
    /// Cancelled by its client (a CancelRequest) while it waited for its
    /// token: neither admitted nor refused.
    Cancelled,
}

impl DecisionKind {
    /// Every kind, in label order.
    pub const ALL: [DecisionKind; 7] = [
        DecisionKind::Allowed,
        DecisionKind::Queued,
        DecisionKind::Throttled,
        DecisionKind::Warned,
        DecisionKind::Refused,
        DecisionKind::Paced,
        DecisionKind::Cancelled,
    ];

    /// The metric label.
    pub fn label(self) -> &'static str {
        match self {
            DecisionKind::Allowed => "allowed",
            DecisionKind::Queued => "queued",
            DecisionKind::Throttled => "throttled",
            DecisionKind::Warned => "warned",
            DecisionKind::Refused => "refused",
            DecisionKind::Paced => "paced",
            DecisionKind::Cancelled => "cancelled",
        }
    }

    fn of(result: &RateLimitResult) -> Self {
        match result {
            RateLimitResult::Allowed => DecisionKind::Allowed,
            RateLimitResult::Queued(_) => DecisionKind::Queued,
            RateLimitResult::Throttled(_) => DecisionKind::Throttled,
            RateLimitResult::Warned(_) => DecisionKind::Warned,
            RateLimitResult::Denied(_) => DecisionKind::Refused,
        }
    }

    /// Whether the request went on to run (`None`: cancelled, neither).
    fn admitted(self) -> Option<bool> {
        match self {
            DecisionKind::Refused => Some(false),
            DecisionKind::Cancelled => None,
            _ => Some(true),
        }
    }
}

/// Decision times in power-of-two microsecond buckets (bucket `i` holds
/// times below `2^i` us, the last one everything longer): a lock-free
/// record on the per-request path, where a shared vector of samples used
/// to take a global write lock per decision.
const TIMING_BUCKETS: usize = 24;

/// Rate limit metrics collector
pub struct RateLimitMetrics {
    /// Total requests checked
    total_requests: AtomicU64,

    /// Requests allowed
    allowed: AtomicU64,

    /// Requests queued
    queued: AtomicU64,

    /// Requests throttled
    throttled: AtomicU64,

    /// Requests warned
    warned: AtomicU64,

    /// Requests denied
    denied: AtomicU64,

    /// Continuation messages paced (waited for their token)
    paced: AtomicU64,

    /// Requests cancelled while they waited for a token
    cancelled: AtomicU64,

    /// Per-key statistics, indexed by the key's rendered `Display` form.
    /// Keyed by `Arc<str>` (not `String`) so the per-query path can hand over
    /// the caller's already-rendered key or `&str`: a hit borrows `&str` with
    /// zero allocation.
    key_stats: DashMap<Arc<str>, KeyStats>,

    /// Decision times, power-of-two microsecond buckets.
    timing_buckets: [AtomicU64; TIMING_BUCKETS],

    /// Sum of decision times in microseconds.
    timing_sum_us: AtomicU64,

    /// Start time
    started_at: Instant,
}

impl RateLimitMetrics {
    /// Create new metrics collector
    pub fn new() -> Self {
        Self {
            total_requests: AtomicU64::new(0),
            allowed: AtomicU64::new(0),
            queued: AtomicU64::new(0),
            throttled: AtomicU64::new(0),
            warned: AtomicU64::new(0),
            denied: AtomicU64::new(0),
            paced: AtomicU64::new(0),
            cancelled: AtomicU64::new(0),
            key_stats: DashMap::new(),
            timing_buckets: Default::default(),
            timing_sum_us: AtomicU64::new(0),
            started_at: Instant::now(),
        }
    }

    /// Record a rate limit decision, rendering the key's `Display` form.
    pub fn record_decision(&self, key: &LimiterKey, result: &RateLimitResult, elapsed: Duration) {
        let key_str = key.to_string();
        self.record_kind_str(&key_str, DecisionKind::of(result), elapsed);
    }

    /// Record a rate limit decision for a key whose `Display` form was
    /// rendered once (see `CachedLimiterKey`).
    pub fn record_decision_keyed(
        &self,
        key: &Arc<str>,
        result: &RateLimitResult,
        elapsed: Duration,
    ) {
        self.record_kind(key, DecisionKind::of(result), elapsed);
    }

    /// Record a decision of `kind` for the key rendered as `key`; `elapsed`
    /// is the time the decision took (not a wait).
    pub fn record_kind(&self, key: &Arc<str>, kind: DecisionKind, elapsed: Duration) {
        self.record_totals(kind);
        self.touch_key_stats(key, || Arc::clone(key), kind);
        self.record_timing(elapsed);
    }

    /// Record a decision of `kind` for a borrowed `&str` key without
    /// allocating an `Arc<str>` on existing-key hits.
    pub fn record_kind_str(&self, key: &str, kind: DecisionKind, elapsed: Duration) {
        self.record_totals(kind);
        self.touch_key_stats(key, || Arc::from(key), kind);
        self.record_timing(elapsed);
    }

    /// Bump the aggregate counters for a decision.
    fn record_totals(&self, kind: DecisionKind) {
        self.total_requests.fetch_add(1, Ordering::Relaxed);
        self.counter(kind).fetch_add(1, Ordering::Relaxed);
    }

    fn counter(&self, kind: DecisionKind) -> &AtomicU64 {
        match kind {
            DecisionKind::Allowed => &self.allowed,
            DecisionKind::Queued => &self.queued,
            DecisionKind::Throttled => &self.throttled,
            DecisionKind::Warned => &self.warned,
            DecisionKind::Refused => &self.denied,
            DecisionKind::Paced => &self.paced,
            DecisionKind::Cancelled => &self.cancelled,
        }
    }

    /// Decisions of `kind` so far.
    pub fn decisions(&self, kind: DecisionKind) -> u64 {
        self.counter(kind).load(Ordering::Relaxed)
    }

    /// Record a decision against the per-key stats. The owned key is only
    /// materialized when the entry has to be created.
    fn touch_key_stats(&self, key: &str, owned: impl FnOnce() -> Arc<str>, kind: DecisionKind) {
        if let Some(stats) = self.key_stats.get(key) {
            stats.record(kind);
            return;
        }

        self.key_stats
            .entry(owned())
            .and_modify(|stats| stats.record(kind))
            .or_insert_with(|| {
                let stats = KeyStats::new();
                stats.record(kind);
                stats
            });
    }

    /// Record a decision time: one relaxed add into its power-of-two
    /// bucket and one into the sum.
    fn record_timing(&self, elapsed: Duration) {
        let us = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
        let bucket = ((u64::BITS - us.leading_zeros()) as usize).min(TIMING_BUCKETS - 1);
        self.timing_buckets[bucket].fetch_add(1, Ordering::Relaxed);
        self.timing_sum_us.fetch_add(us, Ordering::Relaxed);
    }

    /// The upper bound (us) of the bucket holding the `q` quantile of `total`
    /// samples (0 without samples).
    fn timing_quantile(counts: &[u64; TIMING_BUCKETS], total: u64, q: f64) -> u64 {
        if total == 0 {
            return 0;
        }
        let rank = ((total as f64) * q).ceil().max(1.0) as u64;
        let mut seen = 0;
        for (i, n) in counts.iter().enumerate() {
            seen += n;
            if seen >= rank {
                return if i == 0 { 0 } else { 1u64 << i };
            }
        }
        1u64 << (TIMING_BUCKETS - 1)
    }

    /// Reset stats for a key
    pub fn reset_key(&self, key: &LimiterKey) {
        let key_str = key.to_string();
        self.key_stats.remove(key_str.as_str());
    }

    /// Drop the statistics of the key rendered as `key` (its state was
    /// evicted as idle).
    pub fn forget_key(&self, key: &str) {
        self.key_stats.remove(key);
    }

    /// The statistics of the key rendered as `key`, if it has any.
    pub fn get_stats_for(&self, key: &str) -> Option<KeyStatsSnapshot> {
        self.key_stats.get(key).map(|stats| stats.snapshot())
    }

    /// Keys with statistics.
    pub fn tracked_keys(&self) -> usize {
        self.key_stats.len()
    }

    /// Get current statistics snapshot
    pub fn get_stats(&self) -> RateLimitStats {
        let total = self.total_requests.load(Ordering::Relaxed);
        let allowed = self.allowed.load(Ordering::Relaxed);
        let queued = self.queued.load(Ordering::Relaxed);
        let throttled = self.throttled.load(Ordering::Relaxed);
        let warned = self.warned.load(Ordering::Relaxed);
        let denied = self.denied.load(Ordering::Relaxed);
        let paced = self.paced.load(Ordering::Relaxed);
        let cancelled = self.cancelled.load(Ordering::Relaxed);

        let counts: [u64; TIMING_BUCKETS] =
            std::array::from_fn(|i| self.timing_buckets[i].load(Ordering::Relaxed));
        let samples: u64 = counts.iter().sum();
        let avg_time_us = self
            .timing_sum_us
            .load(Ordering::Relaxed)
            .checked_div(samples)
            .unwrap_or(0);
        let p50_time_us = Self::timing_quantile(&counts, samples, 0.50);
        let p99_time_us = Self::timing_quantile(&counts, samples, 0.99);

        let key_stats: HashMap<_, _> = self
            .key_stats
            .iter()
            .map(|entry| (entry.key().to_string(), entry.value().snapshot()))
            .collect();

        RateLimitStats {
            total_requests: total,
            allowed,
            queued,
            throttled,
            warned,
            denied,
            paced,
            cancelled,
            avg_decision_time_us: avg_time_us,
            p50_decision_time_us: p50_time_us,
            p99_decision_time_us: p99_time_us,
            key_stats,
            uptime_secs: self.started_at.elapsed().as_secs(),
        }
    }

    /// Get total requests
    pub fn total_requests(&self) -> u64 {
        self.total_requests.load(Ordering::Relaxed)
    }

    /// Get allowed count (immediate admissions plus paced continuations,
    /// preserving the `v3.1.0` contract; use [`Self::decisions`] for per-kind
    /// breakdown).
    pub fn allowed(&self) -> u64 {
        self.allowed.load(Ordering::Relaxed) + self.paced.load(Ordering::Relaxed)
    }

    /// Get denied count
    pub fn denied(&self) -> u64 {
        self.denied.load(Ordering::Relaxed)
    }

    /// Get denial rate (0.0 - 1.0)
    pub fn denial_rate(&self) -> f64 {
        let total = self.total_requests.load(Ordering::Relaxed);
        let denied = self.denied.load(Ordering::Relaxed);

        if total == 0 {
            0.0
        } else {
            denied as f64 / total as f64
        }
    }

    /// Get uptime
    pub fn uptime(&self) -> Duration {
        self.started_at.elapsed()
    }

    /// Reset all metrics
    pub fn reset(&self) {
        self.total_requests.store(0, Ordering::Relaxed);
        self.allowed.store(0, Ordering::Relaxed);
        self.queued.store(0, Ordering::Relaxed);
        self.throttled.store(0, Ordering::Relaxed);
        self.warned.store(0, Ordering::Relaxed);
        self.denied.store(0, Ordering::Relaxed);
        self.paced.store(0, Ordering::Relaxed);
        self.cancelled.store(0, Ordering::Relaxed);
        self.key_stats.clear();
        self.timing_buckets
            .iter()
            .for_each(|b| b.store(0, Ordering::Relaxed));
        self.timing_sum_us.store(0, Ordering::Relaxed);
    }
}

impl Default for RateLimitMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for RateLimitMetrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RateLimitMetrics")
            .field(
                "total_requests",
                &self.total_requests.load(Ordering::Relaxed),
            )
            .field("denied", &self.denied.load(Ordering::Relaxed))
            .field("key_count", &self.key_stats.len())
            .finish()
    }
}

/// Per-key statistics
pub struct KeyStats {
    total: AtomicU64,
    allowed: AtomicU64,
    denied: AtomicU64,
    last_request_ns: AtomicU64,
    epoch: Instant,
}

impl KeyStats {
    fn new() -> Self {
        Self {
            total: AtomicU64::new(0),
            allowed: AtomicU64::new(0),
            denied: AtomicU64::new(0),
            last_request_ns: AtomicU64::new(0),
            epoch: Instant::now(),
        }
    }

    fn record(&self, kind: DecisionKind) {
        self.total.fetch_add(1, Ordering::Relaxed);

        match kind.admitted() {
            Some(true) => {
                self.allowed.fetch_add(1, Ordering::Relaxed);
            }
            Some(false) => {
                self.denied.fetch_add(1, Ordering::Relaxed);
            }
            None => {}
        }

        self.last_request_ns
            .store(self.epoch.elapsed().as_nanos() as u64, Ordering::Relaxed);
    }

    fn snapshot(&self) -> KeyStatsSnapshot {
        let last_ns = self.last_request_ns.load(Ordering::Relaxed);
        let last_request = (last_ns > 0).then(|| {
            self.epoch
                .elapsed()
                .saturating_sub(Duration::from_nanos(last_ns))
        });

        KeyStatsSnapshot {
            total: self.total.load(Ordering::Relaxed),
            allowed: self.allowed.load(Ordering::Relaxed),
            denied: self.denied.load(Ordering::Relaxed),
            last_request_age: last_request,
        }
    }
}

/// Snapshot of per-key statistics
#[derive(Debug, Clone, Default)]
pub struct KeyStatsSnapshot {
    /// Total requests
    pub total: u64,

    /// Allowed requests
    pub allowed: u64,

    /// Denied requests
    pub denied: u64,

    /// Age of last request (time since)
    pub last_request_age: Option<Duration>,
}

impl KeyStatsSnapshot {
    /// Get denial rate for this key
    pub fn denial_rate(&self) -> f64 {
        if self.total == 0 {
            0.0
        } else {
            self.denied as f64 / self.total as f64
        }
    }

    /// Get allow rate for this key
    pub fn allow_rate(&self) -> f64 {
        if self.total == 0 {
            0.0
        } else {
            self.allowed as f64 / self.total as f64
        }
    }
}

/// Overall rate limit statistics snapshot
#[derive(Debug, Clone, Default)]
pub struct RateLimitStats {
    /// Total requests checked
    pub total_requests: u64,

    /// Requests allowed
    pub allowed: u64,

    /// Requests queued
    pub queued: u64,

    /// Requests throttled
    pub throttled: u64,

    /// Requests warned
    pub warned: u64,

    /// Requests denied
    pub denied: u64,

    /// Continuation messages paced
    pub paced: u64,

    /// Requests cancelled while they waited for a token
    pub cancelled: u64,

    /// Average decision time (microseconds)
    pub avg_decision_time_us: u64,

    /// P50 decision time (microseconds)
    pub p50_decision_time_us: u64,

    /// P99 decision time (microseconds)
    pub p99_decision_time_us: u64,

    /// Per-key statistics
    pub key_stats: HashMap<String, KeyStatsSnapshot>,

    /// Uptime in seconds
    pub uptime_secs: u64,
}

impl RateLimitStats {
    /// Get overall denial rate
    pub fn denial_rate(&self) -> f64 {
        if self.total_requests == 0 {
            0.0
        } else {
            self.denied as f64 / self.total_requests as f64
        }
    }

    /// Get overall allow rate
    pub fn allow_rate(&self) -> f64 {
        if self.total_requests == 0 {
            0.0
        } else {
            self.allowed as f64 / self.total_requests as f64
        }
    }

    /// Get requests per second
    pub fn requests_per_second(&self) -> f64 {
        if self.uptime_secs == 0 {
            0.0
        } else {
            self.total_requests as f64 / self.uptime_secs as f64
        }
    }

    /// Get keys with highest denial rate
    pub fn top_denied_keys(&self, n: usize) -> Vec<(&String, &KeyStatsSnapshot)> {
        let mut entries: Vec<_> = self.key_stats.iter().collect();
        entries.sort_by(|a, b| {
            b.1.denial_rate()
                .partial_cmp(&a.1.denial_rate())
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        entries.truncate(n);
        entries
    }

    /// Get keys with most requests
    pub fn top_request_keys(&self, n: usize) -> Vec<(&String, &KeyStatsSnapshot)> {
        let mut entries: Vec<_> = self.key_stats.iter().collect();
        entries.sort_by_key(|b| std::cmp::Reverse(b.1.total));
        entries.truncate(n);
        entries
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_metrics_creation() {
        let metrics = RateLimitMetrics::new();
        let stats = metrics.get_stats();

        assert_eq!(stats.total_requests, 0);
        assert_eq!(stats.denied, 0);
    }

    #[test]
    fn test_record_allowed() {
        let metrics = RateLimitMetrics::new();
        let key = LimiterKey::User("test".to_string());

        metrics.record_decision(&key, &RateLimitResult::Allowed, Duration::from_micros(10));

        let stats = metrics.get_stats();
        assert_eq!(stats.total_requests, 1);
        assert_eq!(stats.allowed, 1);
        assert_eq!(stats.denied, 0);
    }

    #[test]
    fn test_record_denied() {
        let metrics = RateLimitMetrics::new();
        let key = LimiterKey::User("test".to_string());

        let error = super::super::limiter::RateLimitExceeded {
            key: key.clone(),
            limit_type: super::super::limiter::LimitType::TokenBucket,
            current: 0,
            limit: 100,
            retry_after: Duration::from_secs(1),
            message: "test".to_string(),
        };

        metrics.record_decision(
            &key,
            &RateLimitResult::Denied(error),
            Duration::from_micros(10),
        );

        let stats = metrics.get_stats();
        assert_eq!(stats.total_requests, 1);
        assert_eq!(stats.denied, 1);
    }

    #[test]
    fn test_record_queued_throttled_warned() {
        let metrics = RateLimitMetrics::new();
        let key = LimiterKey::User("test".to_string());

        metrics.record_decision(
            &key,
            &RateLimitResult::Queued(Duration::from_secs(1)),
            Duration::from_micros(10),
        );
        metrics.record_decision(
            &key,
            &RateLimitResult::Throttled(Duration::from_secs(1)),
            Duration::from_micros(10),
        );
        metrics.record_decision(
            &key,
            &RateLimitResult::Warned("test".to_string()),
            Duration::from_micros(10),
        );

        let stats = metrics.get_stats();
        assert_eq!(stats.total_requests, 3);
        assert_eq!(stats.queued, 1);
        assert_eq!(stats.throttled, 1);
        assert_eq!(stats.warned, 1);
    }

    #[test]
    fn test_per_key_stats() {
        let metrics = RateLimitMetrics::new();
        let key1 = LimiterKey::User("user1".to_string());
        let key2 = LimiterKey::User("user2".to_string());

        metrics.record_decision(&key1, &RateLimitResult::Allowed, Duration::from_micros(10));
        metrics.record_decision(&key1, &RateLimitResult::Allowed, Duration::from_micros(10));
        metrics.record_decision(&key2, &RateLimitResult::Allowed, Duration::from_micros(10));

        let stats = metrics.get_stats();
        assert_eq!(stats.key_stats.len(), 2);

        let user1_stats = stats.key_stats.get("user:user1").unwrap();
        assert_eq!(user1_stats.total, 2);
    }

    #[test]
    fn test_denial_rate() {
        let metrics = RateLimitMetrics::new();
        let key = LimiterKey::User("test".to_string());

        for _ in 0..3 {
            metrics.record_decision(&key, &RateLimitResult::Allowed, Duration::from_micros(10));
        }

        let error = super::super::limiter::RateLimitExceeded {
            key: key.clone(),
            limit_type: super::super::limiter::LimitType::TokenBucket,
            current: 0,
            limit: 100,
            retry_after: Duration::from_secs(1),
            message: "test".to_string(),
        };

        for _ in 0..2 {
            metrics.record_decision(
                &key,
                &RateLimitResult::Denied(error.clone()),
                Duration::from_micros(10),
            );
        }

        let rate = metrics.denial_rate();
        assert!((rate - 0.4).abs() < 0.01);
    }

    #[test]
    fn test_timing_stats() {
        let metrics = RateLimitMetrics::new();
        let key = LimiterKey::User("test".to_string());

        for i in 1..=100 {
            metrics.record_decision(
                &key,
                &RateLimitResult::Allowed,
                Duration::from_micros(i * 10),
            );
        }

        let stats = metrics.get_stats();
        assert!(stats.avg_decision_time_us > 0);
        assert!(stats.p50_decision_time_us > 0);
        assert!(stats.p99_decision_time_us >= stats.p50_decision_time_us);
    }

    #[test]
    fn test_reset() {
        let metrics = RateLimitMetrics::new();
        let key = LimiterKey::User("test".to_string());

        metrics.record_decision(&key, &RateLimitResult::Allowed, Duration::from_micros(10));

        assert!(metrics.total_requests() > 0);

        metrics.reset();

        assert_eq!(metrics.total_requests(), 0);
        assert_eq!(metrics.denied(), 0);
    }

    #[test]
    fn test_reset_key() {
        let metrics = RateLimitMetrics::new();
        let key1 = LimiterKey::User("user1".to_string());
        let key2 = LimiterKey::User("user2".to_string());

        metrics.record_decision(&key1, &RateLimitResult::Allowed, Duration::from_micros(10));
        metrics.record_decision(&key2, &RateLimitResult::Allowed, Duration::from_micros(10));

        assert_eq!(metrics.get_stats().key_stats.len(), 2);

        metrics.reset_key(&key1);

        let stats = metrics.get_stats();
        assert_eq!(stats.key_stats.len(), 1);
        assert!(!stats.key_stats.contains_key("user:user1"));
        assert!(stats.key_stats.contains_key("user:user2"));
    }

    #[test]
    fn test_record_decision_keyed_matches_formatted_path() {
        let metrics = RateLimitMetrics::new();
        let key = LimiterKey::User("cached".to_string());
        let rendered: Arc<str> = Arc::from(key.to_string().as_str());

        metrics.record_decision(&key, &RateLimitResult::Allowed, Duration::from_micros(10));
        metrics.record_decision_keyed(
            &rendered,
            &RateLimitResult::Allowed,
            Duration::from_micros(10),
        );
        metrics.record_decision_keyed(
            &rendered,
            &RateLimitResult::Warned("w".to_string()),
            Duration::from_micros(10),
        );

        let stats = metrics.get_stats();
        assert_eq!(stats.total_requests, 3);
        assert_eq!(stats.allowed, 2);
        assert_eq!(stats.warned, 1);
        assert_eq!(stats.key_stats.len(), 1);

        let per_key = stats.key_stats.get("user:cached").unwrap();
        assert_eq!(per_key.total, 3);
        assert_eq!(per_key.allowed, 3);
        assert_eq!(per_key.denied, 0);
    }

    #[test]
    fn test_reset_key_clears_keyed_entry() {
        let metrics = RateLimitMetrics::new();
        let key = LimiterKey::Database("shop".to_string());
        let rendered: Arc<str> = Arc::from(key.to_string().as_str());

        metrics.record_decision_keyed(
            &rendered,
            &RateLimitResult::Allowed,
            Duration::from_micros(10),
        );
        assert!(metrics.get_stats().key_stats.contains_key("db:shop"));

        metrics.reset_key(&key);
        assert!(!metrics.get_stats().key_stats.contains_key("db:shop"));
    }

    #[test]
    fn test_stats_methods() {
        let stats = RateLimitStats {
            total_requests: 100,
            allowed: 80,
            queued: 5,
            throttled: 5,
            warned: 5,
            denied: 5,
            paced: 0,
            cancelled: 0,
            avg_decision_time_us: 50,
            p50_decision_time_us: 45,
            p99_decision_time_us: 100,
            key_stats: HashMap::new(),
            uptime_secs: 10,
        };

        assert!((stats.denial_rate() - 0.05).abs() < 0.01);
        assert!((stats.allow_rate() - 0.80).abs() < 0.01);
        assert!((stats.requests_per_second() - 10.0).abs() < 0.1);
    }

    #[test]
    fn test_top_keys() {
        let mut key_stats = HashMap::new();

        key_stats.insert(
            "user:high".to_string(),
            KeyStatsSnapshot {
                total: 100,
                allowed: 50,
                denied: 50,
                last_request_age: None,
            },
        );

        key_stats.insert(
            "user:low".to_string(),
            KeyStatsSnapshot {
                total: 100,
                allowed: 90,
                denied: 10,
                last_request_age: None,
            },
        );

        key_stats.insert(
            "user:most".to_string(),
            KeyStatsSnapshot {
                total: 1000,
                allowed: 900,
                denied: 100,
                last_request_age: None,
            },
        );

        let stats = RateLimitStats {
            total_requests: 1200,
            allowed: 1040,
            queued: 0,
            throttled: 0,
            warned: 0,
            denied: 160,
            paced: 0,
            cancelled: 0,
            avg_decision_time_us: 50,
            p50_decision_time_us: 45,
            p99_decision_time_us: 100,
            key_stats,
            uptime_secs: 60,
        };

        let top_denied = stats.top_denied_keys(1);
        assert_eq!(top_denied[0].0, "user:high");

        let top_requests = stats.top_request_keys(1);
        assert_eq!(top_requests[0].0, "user:most");
    }

    #[test]
    fn test_key_stats_snapshot_rates() {
        let snapshot = KeyStatsSnapshot {
            total: 100,
            allowed: 80,
            denied: 20,
            last_request_age: Some(Duration::from_secs(5)),
        };

        assert!((snapshot.denial_rate() - 0.2).abs() < 0.01);
        assert!((snapshot.allow_rate() - 0.8).abs() < 0.01);
    }
}
