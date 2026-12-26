//! Pattern Detection
//!
//! Detect problematic query patterns like N+1 queries and query bursts.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use dashmap::DashMap;
use parking_lot::{Mutex, RwLock};

use super::config::PatternConfig;
use super::fingerprinter::QueryFingerprint;
use super::statistics::QueryExecution;

/// Pattern alert types
#[derive(Debug, Clone)]
pub enum PatternAlert {
    /// N+1 query detected
    NplusOne(NplusOnePattern),
    /// Query burst detected
    Burst(QueryBurst),
}

/// The kind of a pattern alert (the `kind` label of
/// `heliosdb_proxy_analytics_pattern_alerts_total`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum PatternKind {
    /// N+1 query pattern
    NplusOne,
    /// Query burst
    Burst,
}

impl PatternKind {
    /// Every kind, in label order.
    pub const ALL: [PatternKind; 2] = [PatternKind::NplusOne, PatternKind::Burst];

    /// The label / `?kind=` value.
    pub fn label(self) -> &'static str {
        match self {
            PatternKind::NplusOne => "n_plus_one",
            PatternKind::Burst => "burst",
        }
    }

    /// The kind a `?kind=` value names.
    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|k| k.label() == value)
    }
}

impl PatternAlert {
    /// The alert's kind.
    pub fn kind(&self) -> PatternKind {
        match self {
            PatternAlert::NplusOne(_) => PatternKind::NplusOne,
            PatternAlert::Burst(_) => PatternKind::Burst,
        }
    }

    /// Get severity level (1-5)
    pub fn severity(&self) -> u8 {
        match self {
            PatternAlert::NplusOne(p) => {
                if p.repeat_count > 100 {
                    5
                } else if p.repeat_count > 50 {
                    4
                } else if p.repeat_count > 20 {
                    3
                } else if p.repeat_count > 10 {
                    2
                } else {
                    1
                }
            }
            PatternAlert::Burst(b) => {
                if b.query_count > 500 {
                    5
                } else if b.query_count > 200 {
                    4
                } else if b.query_count > 100 {
                    3
                } else if b.query_count > 50 {
                    2
                } else {
                    1
                }
            }
        }
    }

    /// Get description
    pub fn description(&self) -> String {
        match self {
            PatternAlert::NplusOne(p) => {
                format!(
                    "N+1 query pattern: {} repeated {} times in session {}",
                    truncate(&p.fingerprint, 50),
                    p.repeat_count,
                    p.session_id
                )
            }
            PatternAlert::Burst(b) => {
                format!(
                    "Query burst: {} queries in {:?} from session {}",
                    b.query_count, b.window, b.session_id
                )
            }
        }
    }
}

/// N+1 query pattern
#[derive(Debug, Clone, Default)]
pub struct NplusOnePattern {
    /// Session that exhibited the pattern
    pub session_id: String,

    /// Fingerprint of the repeated query
    pub fingerprint: String,

    /// Fingerprint hash
    pub fingerprint_hash: u64,

    /// Most repetitions seen within one window
    pub repeat_count: usize,

    /// Time window in which repetitions occurred
    pub window: Duration,

    /// When the pattern was first detected (nanos since the Unix epoch)
    pub first_seen_nanos: u64,

    /// When it was last detected (nanos since the Unix epoch)
    pub last_seen_nanos: u64,

    /// Tables involved
    pub tables: Vec<String>,

    /// Executions that found the pattern going on (the first included)
    pub occurrences: u64,
}

/// Query burst (many queries in short window)
#[derive(Debug, Clone, Default)]
pub struct QueryBurst {
    /// Session that exhibited the burst
    pub session_id: String,

    /// Most queries seen within one window
    pub query_count: usize,

    /// Detection window
    pub window: Duration,

    /// Start of the window the burst was first detected in (nanos since the
    /// Unix epoch)
    pub start_nanos: u64,

    /// When it was last detected (nanos since the Unix epoch)
    pub end_nanos: u64,

    /// Top fingerprints in burst
    pub top_fingerprints: Vec<(u64, usize)>,

    /// Executions that found the burst going on (the first included)
    pub occurrences: u64,
}

/// Session query history
struct SessionHistory {
    /// Recent query timestamps
    query_times: VecDeque<Instant>,

    /// Recent fingerprint hashes
    recent_fingerprints: VecDeque<(u64, Instant, String, Vec<String>)>,

    /// Last activity time
    last_activity: Instant,

    /// Session ID
    session_id: String,
}

impl SessionHistory {
    fn new(session_id: String) -> Self {
        Self {
            query_times: VecDeque::new(),
            recent_fingerprints: VecDeque::new(),
            last_activity: Instant::now(),
            session_id,
        }
    }

    fn record_query(&mut self, fingerprint: &QueryFingerprint, max_history: usize) -> Instant {
        let now = Instant::now();
        self.last_activity = now;

        // Record timestamp
        self.query_times.push_back(now);
        while self.query_times.len() > max_history {
            self.query_times.pop_front();
        }

        // Record fingerprint
        self.recent_fingerprints.push_back((
            fingerprint.hash,
            now,
            fingerprint.normalized.clone(),
            fingerprint.tables.clone(),
        ));
        while self.recent_fingerprints.len() > max_history {
            self.recent_fingerprints.pop_front();
        }
        now
    }

    fn count_in_window(&self, window: Duration, now: Instant) -> usize {
        // `Instant - Duration` panics on underflow, and the monotonic clock
        // can start near zero (e.g. shortly after host boot). When the window
        // predates the process start, every recorded query falls inside it.
        match now.checked_sub(window) {
            Some(cutoff) => self.query_times.iter().filter(|t| **t > cutoff).count(),
            None => self.query_times.len(),
        }
    }

    fn count_fingerprint_in_window(&self, hash: u64, window: Duration, now: Instant) -> usize {
        // See count_in_window: near host boot the window predates process
        // start, so every matching fingerprint counts as in-window.
        match now.checked_sub(window) {
            Some(cutoff) => self
                .recent_fingerprints
                .iter()
                .filter(|(h, t, _, _)| *h == hash && *t > cutoff)
                .count(),
            None => self
                .recent_fingerprints
                .iter()
                .filter(|(h, _, _, _)| *h == hash)
                .count(),
        }
    }

    fn get_repeated_fingerprints(
        &self,
        threshold: usize,
    ) -> Vec<(u64, usize, String, Vec<String>)> {
        let mut counts: std::collections::HashMap<u64, (usize, String, Vec<String>)> =
            std::collections::HashMap::new();

        for (hash, _, normalized, tables) in &self.recent_fingerprints {
            let entry = counts
                .entry(*hash)
                .or_insert((0, normalized.clone(), tables.clone()));
            entry.0 += 1;
        }

        counts
            .into_iter()
            .filter(|(_, (count, _, _))| *count >= threshold)
            .map(|(hash, (count, normalized, tables))| (hash, count, normalized, tables))
            .collect()
    }
}

/// What identifies one alert: its kind, its session and (N+1) its
/// statement shape. A pattern that goes on updates its alert.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct AlertKey {
    kind: PatternKind,
    session_id: String,
    fingerprint_hash: u64,
}

/// The kept alerts, each with the sequence number of its last update; the
/// least recently updated is dropped first past `max_alerts`.
#[derive(Default)]
struct AlertStore {
    by_key: HashMap<AlertKey, (u64, PatternAlert)>,
    by_seq: BTreeMap<u64, AlertKey>,
    next_seq: u64,
}

impl AlertStore {
    /// Update the alert under `key` with `update`, or add `create()`.
    /// Returns whether it was new.
    fn upsert(
        &mut self,
        key: AlertKey,
        max_alerts: usize,
        update: impl FnOnce(&mut PatternAlert),
        create: impl FnOnce() -> PatternAlert,
    ) -> bool {
        self.next_seq += 1;
        let seq = self.next_seq;
        if let Some((old_seq, alert)) = self.by_key.get_mut(&key) {
            self.by_seq.remove(old_seq);
            *old_seq = seq;
            update(alert);
            self.by_seq.insert(seq, key);
            return false;
        }
        self.trim_to(max_alerts.max(1).saturating_sub(1));
        self.by_seq.insert(seq, key.clone());
        self.by_key.insert(key, (seq, create()));
        true
    }

    fn trim_to(&mut self, cap: usize) {
        while self.by_key.len() > cap {
            let Some((_, oldest)) = self.by_seq.pop_first() else {
                break;
            };
            self.by_key.remove(&oldest);
        }
    }

    /// The alerts, most recently updated first.
    fn ordered(&self) -> Vec<PatternAlert> {
        self.by_seq
            .iter()
            .rev()
            .filter_map(|(_, key)| self.by_key.get(key).map(|(_, a)| a.clone()))
            .collect()
    }
}

/// Pattern detector
pub struct PatternDetector {
    /// Live configuration (swapped atomically on SIGHUP reload)
    config: ArcSwap<PatternConfig>,

    /// Per-session history
    sessions: DashMap<String, SessionHistory>,

    /// Detected alerts, one per pattern
    alerts: Mutex<AlertStore>,

    /// Distinct alerts created, per kind
    alert_counts: [AtomicU64; 2],

    /// Last cleanup time
    last_cleanup: RwLock<Instant>,
}

impl PatternDetector {
    /// Create new pattern detector
    pub fn new(config: PatternConfig) -> Self {
        Self {
            config: ArcSwap::from_pointee(config),
            sessions: DashMap::new(),
            alerts: Mutex::new(AlertStore::default()),
            alert_counts: Default::default(),
            last_cleanup: RwLock::new(Instant::now()),
        }
    }

    /// Reconfigure pattern thresholds, windows, and alert bounds in place.
    pub fn update_config(&self, config: PatternConfig) {
        let max_alerts = config.max_alerts.max(1);
        self.config.store(Arc::new(config));
        self.alerts.lock().trim_to(max_alerts);
    }

    /// Record a query execution
    pub fn record_query(
        &self,
        session_id: &str,
        _execution: &QueryExecution,
        fingerprint: &QueryFingerprint,
    ) {
        let config = self.config.load();
        if !config.n_plus_one_detection && !config.burst_detection {
            return;
        }
        // Periodic cleanup
        self.maybe_cleanup(&config);

        // Get or create session history. The `entry` API needs an owned key,
        // so going straight to it allocated a `String` copy of the session id
        // on EVERY query even though the entry almost always already exists;
        // probe with the borrowed id first and only pay for the key on the
        // (once-per-session) miss.
        let mut session = match self.sessions.get_mut(session_id) {
            Some(existing) => existing,
            None => self
                .sessions
                .entry(session_id.to_string())
                .or_insert_with(|| SessionHistory::new(session_id.to_string())),
        };

        // Record the query once and reuse the timestamp across checks.
        let now = session.record_query(fingerprint, config.session_history_size);

        // Check for N+1 pattern
        if config.n_plus_one_detection {
            self.check_n_plus_one(&config, &session, fingerprint, now);
        }

        // Check for burst pattern
        if config.burst_detection {
            self.check_burst(&config, &session, now);
        }
    }

    /// Check for N+1 query pattern: the statement shape ran
    /// `n_plus_one_threshold` times or more within `n_plus_one_window`.
    fn check_n_plus_one(
        &self,
        config: &PatternConfig,
        session: &SessionHistory,
        fingerprint: &QueryFingerprint,
        now_instant: Instant,
    ) {
        let window = config.n_plus_one_window;
        let count = session.count_fingerprint_in_window(fingerprint.hash, window, now_instant);

        if count >= config.n_plus_one_threshold {
            let now = now_nanos();
            let key = AlertKey {
                kind: PatternKind::NplusOne,
                session_id: session.session_id.clone(),
                fingerprint_hash: fingerprint.hash,
            };
            self.add_alert(
                key,
                config.max_alerts,
                |alert| {
                    if let PatternAlert::NplusOne(p) = alert {
                        p.repeat_count = p.repeat_count.max(count);
                        p.last_seen_nanos = now;
                        p.occurrences += 1;
                    }
                },
                || {
                    PatternAlert::NplusOne(NplusOnePattern {
                        session_id: session.session_id.clone(),
                        fingerprint: fingerprint.normalized.clone(),
                        fingerprint_hash: fingerprint.hash,
                        repeat_count: count,
                        window,
                        first_seen_nanos: now,
                        last_seen_nanos: now,
                        tables: fingerprint.tables.clone(),
                        occurrences: 1,
                    })
                },
            );
        }
    }

    /// Check for query burst
    fn check_burst(&self, config: &PatternConfig, session: &SessionHistory, now_instant: Instant) {
        let count = session.count_in_window(config.burst_window, now_instant);

        if count >= config.burst_threshold {
            // Get top fingerprints in the burst
            let repeated = session.get_repeated_fingerprints(3);
            let top_fingerprints: Vec<_> = repeated
                .iter()
                .take(5)
                .map(|(hash, count, _, _)| (*hash, *count))
                .collect();
            let now = now_nanos();
            let window = config.burst_window;
            let key = AlertKey {
                kind: PatternKind::Burst,
                session_id: session.session_id.clone(),
                fingerprint_hash: 0,
            };
            let update_top = top_fingerprints.clone();
            self.add_alert(
                key,
                config.max_alerts,
                |alert| {
                    if let PatternAlert::Burst(b) = alert {
                        b.query_count = b.query_count.max(count);
                        b.end_nanos = now;
                        b.top_fingerprints = update_top;
                        b.occurrences += 1;
                    }
                },
                || {
                    PatternAlert::Burst(QueryBurst {
                        session_id: session.session_id.clone(),
                        query_count: count,
                        window,
                        // saturating_sub avoids u64 underflow if the wall
                        // clock is near epoch / the window is enormous; 0 =
                        // "window opened at epoch 0", which retains all
                        // recent entries as intended.
                        start_nanos: now.saturating_sub(window.as_nanos() as u64),
                        end_nanos: now,
                        top_fingerprints,
                        occurrences: 1,
                    })
                },
            );
        }
    }

    /// Update the alert of `key`, or add a new one (counted per kind).
    fn add_alert(
        &self,
        key: AlertKey,
        max_alerts: usize,
        update: impl FnOnce(&mut PatternAlert),
        create: impl FnOnce() -> PatternAlert,
    ) {
        let kind = key.kind;
        let created = self.alerts.lock().upsert(key, max_alerts, update, create);
        if created {
            self.alert_counts[kind as usize].fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Get the alerts kept, one per pattern, most recently seen first.
    pub fn get_alerts(&self) -> Vec<PatternAlert> {
        self.alerts.lock().ordered()
    }

    /// Get alerts by type
    pub fn get_n_plus_one_alerts(&self) -> Vec<NplusOnePattern> {
        self.get_alerts()
            .into_iter()
            .filter_map(|a| match a {
                PatternAlert::NplusOne(p) => Some(p),
                _ => None,
            })
            .collect()
    }

    /// Get burst alerts
    pub fn get_burst_alerts(&self) -> Vec<QueryBurst> {
        self.get_alerts()
            .into_iter()
            .filter_map(|a| match a {
                PatternAlert::Burst(b) => Some(b),
                _ => None,
            })
            .collect()
    }

    /// Distinct alerts created since start (all kinds)
    pub fn alert_count(&self) -> u64 {
        PatternKind::ALL
            .iter()
            .map(|k| self.alerts_created(*k))
            .sum()
    }

    /// Distinct alerts of `kind` created since start.
    pub fn alerts_created(&self, kind: PatternKind) -> u64 {
        self.alert_counts[kind as usize].load(Ordering::Relaxed)
    }

    /// Clear alerts
    pub fn clear_alerts(&self) {
        *self.alerts.lock() = AlertStore::default();
    }

    /// Cleanup inactive sessions
    fn maybe_cleanup(&self, config: &PatternConfig) {
        let now = Instant::now();
        if now.duration_since(*self.last_cleanup.read()) < config.session_timeout {
            return;
        }
        let mut last_cleanup = self.last_cleanup.write();

        // Sessions idle past their timeout are dropped at most once per
        // timeout (an idle session cannot hold a pattern for longer).
        if now.duration_since(*last_cleanup) < config.session_timeout {
            return;
        }
        *last_cleanup = now;
        drop(last_cleanup);

        // Remove inactive sessions
        let timeout = config.session_timeout;
        self.sessions
            .retain(|_, session| now.duration_since(session.last_activity) < timeout);

        // Enforce max sessions
        while self.sessions.len() > config.max_sessions {
            // Remove oldest session
            let oldest = self
                .sessions
                .iter()
                .min_by_key(|s| s.last_activity)
                .map(|s| s.key().clone());

            if let Some(key) = oldest {
                self.sessions.remove(&key);
            } else {
                break;
            }
        }
    }

    /// Get session count
    pub fn session_count(&self) -> usize {
        self.sessions.len()
    }

    /// Reset detector
    pub fn reset(&self) {
        self.sessions.clear();
        self.clear_alerts();
        for count in &self.alert_counts {
            count.store(0, Ordering::Relaxed);
        }
    }
}

fn now_nanos() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::SystemTime::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

fn truncate(s: &str, max: usize) -> String {
    super::slow_log::truncate_text(s, max)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analytics::fingerprinter::QueryFingerprinter;

    #[test]
    fn test_pattern_detector_new() {
        let config = PatternConfig::default();
        let detector = PatternDetector::new(config);
        assert_eq!(detector.session_count(), 0);
        assert_eq!(detector.alert_count(), 0);
    }

    #[test]
    fn test_n_plus_one_detection() {
        let config = PatternConfig {
            n_plus_one_threshold: 3,
            burst_detection: false,
            ..Default::default()
        };

        let detector = PatternDetector::new(config);
        let fp = QueryFingerprinter::new();

        let session_id = "session-1";

        // Record same query multiple times
        for i in 0..5 {
            let query = format!("SELECT * FROM users WHERE id = {}", i);
            let fingerprint = fp.fingerprint(&query);
            let execution =
                super::super::statistics::QueryExecution::new(query, Duration::from_millis(5));
            detector.record_query(session_id, &execution, &fingerprint);
        }

        // Should have detected N+1 pattern
        let alerts = detector.get_n_plus_one_alerts();
        assert!(!alerts.is_empty(), "Should detect N+1 pattern");
    }

    #[test]
    fn test_burst_detection() {
        let config = PatternConfig {
            burst_threshold: 5,
            burst_window: Duration::from_secs(1),
            n_plus_one_detection: false,
            ..Default::default()
        };

        let detector = PatternDetector::new(config);
        let fp = QueryFingerprinter::new();

        let session_id = "session-1";

        // Record many queries quickly
        for i in 0..10 {
            let query = format!("SELECT * FROM table_{}", i);
            let fingerprint = fp.fingerprint(&query);
            let execution =
                super::super::statistics::QueryExecution::new(query, Duration::from_millis(1));
            detector.record_query(session_id, &execution, &fingerprint);
        }

        // Should have detected burst
        let alerts = detector.get_burst_alerts();
        assert!(!alerts.is_empty(), "Should detect burst pattern");
    }

    #[test]
    fn test_alert_severity() {
        let pattern = NplusOnePattern {
            session_id: "session-1".to_string(),
            fingerprint: "select * from users where id = ?".to_string(),
            fingerprint_hash: 12345,
            repeat_count: 25,
            window: Duration::from_secs(5),
            first_seen_nanos: 0,
            last_seen_nanos: 0,
            tables: vec!["users".to_string()],
            occurrences: 1,
        };

        let alert = PatternAlert::NplusOne(pattern);
        assert_eq!(alert.severity(), 3);
    }

    #[test]
    fn test_session_cleanup() {
        let config = PatternConfig {
            session_timeout: Duration::from_millis(25),
            ..Default::default()
        };

        let detector = PatternDetector::new(config);
        let fp = QueryFingerprinter::new();

        // Record query in session
        let fingerprint = fp.fingerprint("SELECT 1");
        let execution =
            super::super::statistics::QueryExecution::new("SELECT 1", Duration::from_millis(1));
        detector.record_query("session-1", &execution, &fingerprint);

        assert_eq!(detector.session_count(), 1);

        // Wait for timeout
        std::thread::sleep(Duration::from_millis(40));

        // Record in new session to trigger cleanup
        detector.record_query("session-2", &execution, &fingerprint);
        assert_eq!(detector.session_count(), 1);
    }

    #[test]
    fn test_reset() {
        let config = PatternConfig::default();
        let detector = PatternDetector::new(config);
        let fp = QueryFingerprinter::new();

        let fingerprint = fp.fingerprint("SELECT 1");
        let execution =
            super::super::statistics::QueryExecution::new("SELECT 1", Duration::from_millis(1));
        detector.record_query("session-1", &execution, &fingerprint);

        detector.reset();

        assert_eq!(detector.session_count(), 0);
        assert_eq!(detector.alert_count(), 0);
    }

    #[test]
    fn test_alert_description() {
        let pattern = NplusOnePattern {
            session_id: "sess-123".to_string(),
            fingerprint: "select * from users where id = ?".to_string(),
            fingerprint_hash: 12345,
            repeat_count: 10,
            window: Duration::from_secs(5),
            first_seen_nanos: 0,
            last_seen_nanos: 0,
            tables: vec!["users".to_string()],
            occurrences: 1,
        };

        let alert = PatternAlert::NplusOne(pattern);
        let desc = alert.description();

        assert!(desc.contains("N+1"));
        assert!(desc.contains("10 times"));
        assert!(desc.contains("sess-123"));
    }

    /// A pattern that goes on is one alert, updated: its count and last
    /// seen move, its first seen stays. Distinct patterns are distinct
    /// alerts, counted per kind, and the oldest go past `max_alerts`.
    #[test]
    fn alerts_are_deduplicated_per_pattern() {
        let detector = PatternDetector::new(PatternConfig {
            n_plus_one_threshold: 3,
            burst_detection: false,
            max_alerts: 2,
            ..Default::default()
        });
        let fp = QueryFingerprinter::new();
        for i in 0..10 {
            let query = format!("SELECT * FROM users WHERE id = {i}");
            let execution = QueryExecution::new(query.clone(), Duration::from_millis(1));
            detector.record_query("s1", &execution, &fp.fingerprint(&query));
            std::thread::sleep(Duration::from_millis(1));
        }
        let alerts = detector.get_n_plus_one_alerts();
        assert_eq!(alerts.len(), 1, "one alert for one pattern");
        let alert = &alerts[0];
        assert_eq!(alert.repeat_count, 10);
        assert_eq!(alert.occurrences, 8, "the 3rd to the 10th execution");
        assert!(alert.last_seen_nanos > alert.first_seen_nanos);
        assert_eq!(detector.alerts_created(PatternKind::NplusOne), 1);

        // Two more patterns: the least recently seen alert goes.
        for session in ["s2", "s3"] {
            for i in 0..3 {
                let query = format!("SELECT * FROM orders WHERE id = {i}");
                let execution = QueryExecution::new(query.clone(), Duration::from_millis(1));
                detector.record_query(session, &execution, &fp.fingerprint(&query));
            }
        }
        let kept: Vec<String> = detector
            .get_n_plus_one_alerts()
            .into_iter()
            .map(|a| a.session_id)
            .collect();
        assert_eq!(kept, ["s3", "s2"]);
        assert_eq!(detector.alerts_created(PatternKind::NplusOne), 3);
        assert_eq!(detector.alert_count(), 3);
    }

    /// The N+1 window is configurable: repeats spread wider than it are no
    /// pattern.
    #[test]
    fn the_n_plus_one_window_is_configurable() {
        let detector = PatternDetector::new(PatternConfig {
            n_plus_one_threshold: 2,
            n_plus_one_window: Duration::from_millis(20),
            burst_detection: false,
            ..Default::default()
        });
        let fp = QueryFingerprinter::new();
        let fingerprint = fp.fingerprint("SELECT 1");
        let execution = QueryExecution::new("SELECT 1", Duration::from_millis(1));
        detector.record_query("s", &execution, &fingerprint);
        std::thread::sleep(Duration::from_millis(40));
        detector.record_query("s", &execution, &fingerprint);
        assert!(detector.get_alerts().is_empty());
        detector.record_query("s", &execution, &fingerprint);
        assert_eq!(detector.get_alerts().len(), 1);
        assert_eq!(detector.get_alerts()[0].kind(), PatternKind::NplusOne);
    }

    /// A description cuts a long statement at a character boundary.
    #[test]
    fn descriptions_truncate_at_character_boundaries() {
        let pattern = NplusOnePattern {
            session_id: "s".to_string(),
            fingerprint: format!("select '{}'", "é".repeat(40)),
            fingerprint_hash: 1,
            repeat_count: 5,
            window: Duration::from_secs(5),
            first_seen_nanos: 0,
            last_seen_nanos: 0,
            tables: vec![],
            occurrences: 1,
        };
        assert!(PatternAlert::NplusOne(pattern)
            .description()
            .contains("..."));
    }

    #[test]
    fn window_larger_than_uptime_does_not_panic() {
        let huge = Duration::from_secs(u64::MAX);

        let fp = QueryFingerprinter::new();
        let fingerprint = fp.fingerprint("SELECT * FROM users WHERE id = 1");
        let mut history = SessionHistory::new("s".to_string());
        for _ in 0..3 {
            history.record_query(&fingerprint, 100);
        }
        assert_eq!(history.count_in_window(huge, Instant::now()), 3);
        assert_eq!(
            history.count_fingerprint_in_window(fingerprint.hash, huge, Instant::now()),
            3
        );

        let config = PatternConfig {
            burst_window: huge,
            burst_threshold: 3,
            n_plus_one_detection: false,
            ..Default::default()
        };
        let detector = PatternDetector::new(config);
        let execution =
            super::super::statistics::QueryExecution::new("SELECT 1", Duration::from_millis(1));
        for _ in 0..5 {
            let f = fp.fingerprint("SELECT 1");
            detector.record_query("s", &execution, &f);
        }
        assert!(!detector.get_burst_alerts().is_empty());
    }

    #[test]
    fn disabled_pattern_detection_skips_session_history() {
        let detector = PatternDetector::new(PatternConfig {
            n_plus_one_detection: false,
            burst_detection: false,
            ..Default::default()
        });
        let fp = QueryFingerprinter::new().fingerprint("SELECT 1");
        let exec = QueryExecution::new("SELECT 1", Duration::from_millis(1));
        detector.record_query("sess-noop", &exec, &fp);
        assert_eq!(detector.session_count(), 0);
        assert_eq!(detector.alert_count(), 0);
    }
}
