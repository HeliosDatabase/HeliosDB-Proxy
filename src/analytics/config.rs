//! Analytics Configuration
//!
//! Configuration for query analytics, slow query log, and pattern detection.

use std::path::PathBuf;
use std::time::Duration;

/// Default capacity of the analytics ingest queue. Mirrors the
/// `[analytics] queue_capacity` default in `proxy.toml`.
pub const DEFAULT_ANALYTICS_QUEUE_CAPACITY: usize = 8192;

/// Analytics configuration
#[derive(Debug, Clone)]
pub struct AnalyticsConfig {
    /// Enable analytics
    pub enabled: bool,

    /// Normalize queries (replace literals with placeholders)
    pub normalize_queries: bool,

    /// Track parameter values (privacy consideration)
    pub track_parameters: bool,

    /// Statistics retention duration
    pub retention: Duration,

    /// Maximum fingerprints to track
    pub max_fingerprints: usize,

    /// Bound on the memoized raw-SQL -> fingerprint cache. Repeat statements
    /// skip all regex normalization. `0` disables memoization.
    /// Wired to `[analytics] fingerprint_cache_size` in `proxy.toml`.
    pub fingerprint_cache_size: usize,

    /// Largest statement (in bytes) that may be memoized. The memo key is the
    /// raw SQL, so this is what bounds the memo in BYTES rather than only in
    /// entries: a longer statement is still fingerprinted, just not cached.
    /// Wired to `[analytics] fingerprint_cache_max_sql_bytes` in `proxy.toml`.
    pub fingerprint_cache_max_sql_bytes: usize,

    /// Capacity of the bounded queue between the connection tasks and the
    /// single background analytics consumer. An execution arriving when the
    /// queue is full is DROPPED (and counted in
    /// `QueryAnalytics::dropped_total`) rather than blocking the query relay.
    /// Wired to `[analytics] queue_capacity` in `proxy.toml`.
    pub queue_capacity: usize,

    /// Slow query configuration
    pub slow_query: SlowQueryConfig,

    /// Pattern detection configuration
    pub patterns: PatternConfig,

    /// Sampling configuration
    pub sampling: SamplingConfig,

    /// Keep the statement text as sent (literals included) in the slow-query
    /// log; `false`: only its normalized form, which holds no literal.
    pub expose_query_text: bool,

    /// Deprecated alert configuration retained for 3.x SemVer compatibility.
    #[deprecated(
        since = "3.2.0",
        note = "unused; configure pattern alerts via `AnalyticsConfig::patterns` instead"
    )]
    #[allow(deprecated)]
    pub alerts: AlertConfig,
}

impl Default for AnalyticsConfig {
    #[allow(deprecated)]
    fn default() -> Self {
        Self {
            enabled: true,
            normalize_queries: true,
            track_parameters: false,
            retention: Duration::from_secs(7 * 24 * 3600), // 7 days
            max_fingerprints: 10000,
            fingerprint_cache_size: super::fingerprinter::DEFAULT_FINGERPRINT_CACHE_SIZE,
            fingerprint_cache_max_sql_bytes:
                super::fingerprinter::DEFAULT_FINGERPRINT_CACHE_MAX_SQL_BYTES,
            queue_capacity: DEFAULT_ANALYTICS_QUEUE_CAPACITY,
            slow_query: SlowQueryConfig::default(),
            patterns: PatternConfig::default(),
            sampling: SamplingConfig::default(),
            expose_query_text: false,
            alerts: AlertConfig::default(),
        }
    }
}

/// Builder for AnalyticsConfig
#[derive(Debug, Default)]
pub struct AnalyticsConfigBuilder {
    config: AnalyticsConfig,
}

impl AnalyticsConfigBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn enabled(mut self, enabled: bool) -> Self {
        self.config.enabled = enabled;
        self
    }

    pub fn normalize_queries(mut self, normalize: bool) -> Self {
        self.config.normalize_queries = normalize;
        self
    }

    pub fn track_parameters(mut self, track: bool) -> Self {
        self.config.track_parameters = track;
        self
    }

    pub fn retention_days(mut self, days: u64) -> Self {
        self.config.retention = Duration::from_secs(days * 24 * 3600);
        self
    }

    pub fn max_fingerprints(mut self, max: usize) -> Self {
        self.config.max_fingerprints = max;
        self
    }

    pub fn fingerprint_cache_size(mut self, size: usize) -> Self {
        self.config.fingerprint_cache_size = size;
        self
    }

    pub fn fingerprint_cache_max_sql_bytes(mut self, bytes: usize) -> Self {
        self.config.fingerprint_cache_max_sql_bytes = bytes;
        self
    }

    pub fn queue_capacity(mut self, capacity: usize) -> Self {
        self.config.queue_capacity = capacity;
        self
    }

    pub fn slow_query(mut self, config: SlowQueryConfig) -> Self {
        self.config.slow_query = config;
        self
    }

    pub fn patterns(mut self, config: PatternConfig) -> Self {
        self.config.patterns = config;
        self
    }

    pub fn sampling(mut self, config: SamplingConfig) -> Self {
        self.config.sampling = config;
        self
    }

    pub fn expose_query_text(mut self, expose: bool) -> Self {
        self.config.expose_query_text = expose;
        self
    }

    #[deprecated(
        since = "3.2.0",
        note = "unused; configure pattern alerts via `AnalyticsConfigBuilder::patterns` instead"
    )]
    #[allow(deprecated)]
    pub fn alerts(mut self, config: AlertConfig) -> Self {
        self.config.alerts = config;
        self
    }

    pub fn build(self) -> AnalyticsConfig {
        self.config
    }
}

impl AnalyticsConfig {
    pub fn builder() -> AnalyticsConfigBuilder {
        AnalyticsConfigBuilder::new()
    }
}

/// Slow query log configuration
#[derive(Debug, Clone)]
pub struct SlowQueryConfig {
    /// Enable slow query logging
    pub enabled: bool,

    /// Threshold duration for slow queries
    pub threshold: Duration,

    /// Log file path (None for in-memory only)
    pub log_file: Option<PathBuf>,

    /// Deprecated flag retained for 3.x SemVer compatibility; parameter values
    /// are never written to the slow-query log.
    #[deprecated(
        since = "3.2.0",
        note = "unused; parameter values are never written to the slow-query log"
    )]
    pub log_parameters: bool,

    /// Maximum query length to log, in bytes (cut at a character boundary)
    pub max_query_length: usize,

    /// Maximum recent entries to keep in memory
    pub max_recent_entries: usize,
}

impl Default for SlowQueryConfig {
    #[allow(deprecated)]
    fn default() -> Self {
        Self {
            enabled: true,
            threshold: Duration::from_secs(1),
            log_file: None,
            log_parameters: false,
            max_query_length: 4096,
            max_recent_entries: 1000,
        }
    }
}

impl SlowQueryConfig {
    pub fn with_enabled(mut self, enabled: bool) -> Self {
        self.enabled = enabled;
        self
    }

    pub fn with_threshold_ms(mut self, ms: u64) -> Self {
        self.threshold = Duration::from_millis(ms);
        self
    }

    pub fn with_threshold_secs(mut self, secs: u64) -> Self {
        self.threshold = Duration::from_secs(secs);
        self
    }

    pub fn with_log_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.log_file = Some(path.into());
        self
    }

    pub fn with_max_query_length(mut self, max: usize) -> Self {
        self.max_query_length = max;
        self
    }

    pub fn with_max_recent(mut self, max: usize) -> Self {
        self.max_recent_entries = max;
        self
    }
}

/// Pattern detection configuration
#[derive(Debug, Clone)]
pub struct PatternConfig {
    /// Enable N+1 query detection
    pub n_plus_one_detection: bool,

    /// Threshold for N+1 detection (min repeated queries)
    pub n_plus_one_threshold: usize,

    /// The window the repeats are counted in
    pub n_plus_one_window: Duration,

    /// Enable burst detection
    pub burst_detection: bool,

    /// Threshold for burst detection (queries per window)
    pub burst_threshold: usize,

    /// Burst detection window
    pub burst_window: Duration,

    /// Session query history size
    pub session_history_size: usize,

    /// Session timeout (cleanup inactive sessions)
    pub session_timeout: Duration,

    /// Maximum sessions to track
    pub max_sessions: usize,

    /// Maximum alerts kept (the least recently seen goes first)
    pub max_alerts: usize,
}

impl Default for PatternConfig {
    fn default() -> Self {
        Self {
            n_plus_one_detection: true,
            n_plus_one_threshold: 5,
            n_plus_one_window: Duration::from_secs(5),
            max_alerts: 1000,
            burst_detection: true,
            burst_threshold: 50,
            burst_window: Duration::from_millis(100),
            session_history_size: 100,
            session_timeout: Duration::from_secs(300),
            max_sessions: 10000,
        }
    }
}

impl PatternConfig {
    pub fn with_n_plus_one_threshold(mut self, threshold: usize) -> Self {
        self.n_plus_one_threshold = threshold;
        self
    }

    pub fn with_burst_detection(mut self, enabled: bool) -> Self {
        self.burst_detection = enabled;
        self
    }

    pub fn with_n_plus_one_window(mut self, window: Duration) -> Self {
        self.n_plus_one_window = window;
        self
    }

    pub fn with_burst_threshold(mut self, threshold: usize) -> Self {
        self.burst_threshold = threshold;
        self
    }

    pub fn with_max_alerts(mut self, max: usize) -> Self {
        self.max_alerts = max;
        self
    }

    pub fn disable_patterns(mut self) -> Self {
        self.n_plus_one_detection = false;
        self.burst_detection = false;
        self
    }
}

/// Sampling configuration
#[derive(Debug, Clone)]
pub struct SamplingConfig {
    /// Enable sampling
    pub enabled: bool,

    /// Sample rate (0.0 - 1.0)
    pub rate: f64,

    /// Always sample slow queries
    pub always_sample_slow: bool,

    /// Always sample errors
    pub always_sample_errors: bool,
}

impl Default for SamplingConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            rate: 1.0,
            always_sample_slow: true,
            always_sample_errors: true,
        }
    }
}

impl SamplingConfig {
    pub fn with_rate(mut self, rate: f64) -> Self {
        self.rate = rate.clamp(0.0, 1.0);
        self.enabled = rate < 1.0;
        self
    }

    pub fn with_always_sample_slow(mut self, always: bool) -> Self {
        self.always_sample_slow = always;
        self
    }

    pub fn with_always_sample_errors(mut self, always: bool) -> Self {
        self.always_sample_errors = always;
        self
    }
}

/// Deprecated alert configuration retained for 3.x SemVer compatibility.
#[deprecated(
    since = "3.2.0",
    note = "unused; configure pattern alerts via `PatternConfig` instead"
)]
#[derive(Debug, Clone)]
pub struct AlertConfig {
    /// Slow query alert threshold
    pub slow_query_threshold: Duration,

    /// Error rate threshold (0.0 - 1.0)
    pub error_rate_threshold: f64,

    /// N+1 detection alert
    pub alert_on_n_plus_one: bool,

    /// Burst detection alert
    pub alert_on_burst: bool,

    /// Webhook URL for alerts
    pub webhook_url: Option<String>,
}

#[allow(deprecated)]
impl Default for AlertConfig {
    fn default() -> Self {
        Self {
            slow_query_threshold: Duration::from_secs(5),
            error_rate_threshold: 0.05,
            alert_on_n_plus_one: true,
            alert_on_burst: true,
            webhook_url: None,
        }
    }
}

#[allow(deprecated)]
impl AlertConfig {
    pub fn with_webhook(mut self, url: impl Into<String>) -> Self {
        self.webhook_url = Some(url.into());
        self
    }

    pub fn with_slow_threshold_secs(mut self, secs: u64) -> Self {
        self.slow_query_threshold = Duration::from_secs(secs);
        self
    }

    pub fn with_error_rate(mut self, rate: f64) -> Self {
        self.error_rate_threshold = rate.clamp(0.0, 1.0);
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_config() {
        let config = AnalyticsConfig::default();
        assert!(config.enabled);
        assert!(config.normalize_queries);
        assert!(!config.track_parameters);
        assert!(!config.expose_query_text);
        assert_eq!(config.max_fingerprints, 10000);
        assert_eq!(config.fingerprint_cache_size, 10000);
        assert_eq!(config.fingerprint_cache_max_sql_bytes, 4096);
        assert_eq!(config.queue_capacity, 8192);
    }

    /// The two async/memoization knobs must be settable through the builder,
    /// so `proxy.toml` can tune them without touching the defaults.
    #[test]
    fn test_builder_queue_and_cache_knobs() {
        let config = AnalyticsConfig::builder()
            .fingerprint_cache_size(64)
            .fingerprint_cache_max_sql_bytes(128)
            .queue_capacity(16)
            .expose_query_text(true)
            .build();

        assert_eq!(config.fingerprint_cache_size, 64);
        assert_eq!(config.fingerprint_cache_max_sql_bytes, 128);
        assert_eq!(config.queue_capacity, 16);
        assert!(config.expose_query_text);
    }

    #[test]
    fn test_builder() {
        let config = AnalyticsConfig::builder()
            .enabled(true)
            .max_fingerprints(5000)
            .retention_days(14)
            .build();

        assert!(config.enabled);
        assert_eq!(config.max_fingerprints, 5000);
        assert_eq!(config.retention, Duration::from_secs(14 * 24 * 3600));
    }

    #[test]
    fn test_slow_query_config() {
        let config = SlowQueryConfig::default()
            .with_threshold_ms(500)
            .with_max_recent(2000);

        assert_eq!(config.threshold, Duration::from_millis(500));
        assert_eq!(config.max_recent_entries, 2000);
    }

    #[test]
    fn test_pattern_config() {
        let config = PatternConfig::default()
            .with_n_plus_one_threshold(10)
            .with_n_plus_one_window(Duration::from_secs(2))
            .with_burst_threshold(100)
            .with_max_alerts(250);

        assert_eq!(config.n_plus_one_threshold, 10);
        assert_eq!(config.n_plus_one_window, Duration::from_secs(2));
        assert_eq!(config.burst_threshold, 100);
        assert_eq!(config.max_alerts, 250);
    }

    #[test]
    fn test_sampling_config() {
        let config = SamplingConfig::default().with_rate(0.1);
        assert!(config.enabled);
        assert!((config.rate - 0.1).abs() < 0.001);
    }

    #[test]
    #[allow(deprecated)]
    fn deprecated_alert_config_and_log_parameters_remain_compatible() {
        let alert = AlertConfig::default()
            .with_webhook("https://example.invalid/hook")
            .with_slow_threshold_secs(10)
            .with_error_rate(0.2);
        let sq = SlowQueryConfig {
            log_parameters: true,
            ..Default::default()
        };
        let cfg = AnalyticsConfig::builder()
            .slow_query(sq)
            .alerts(alert)
            .build();
        assert!(cfg.slow_query.log_parameters);
        assert_eq!(cfg.alerts.slow_query_threshold, Duration::from_secs(10));
    }
}
