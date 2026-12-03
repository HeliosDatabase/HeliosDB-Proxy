//! Rate Limit Configuration
//!
//! Configuration types and builders for rate limiting.

use std::collections::HashMap;
use std::time::Duration;

use super::cost_estimator::{CostHints, CostWeights};
use super::limiter::LimiterKey;

/// Priority levels for queries (library `check_with_priority` API).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub enum PriorityLevel {
    /// Low priority - accept more throttling
    Low = 0,
    /// Normal priority (default)
    #[default]
    Normal = 1,
    /// High priority - bypass some limits
    High = 2,
    /// Critical priority - minimal throttling
    Critical = 3,
}

impl std::fmt::Display for PriorityLevel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PriorityLevel::Low => write!(f, "low"),
            PriorityLevel::Normal => write!(f, "normal"),
            PriorityLevel::High => write!(f, "high"),
            PriorityLevel::Critical => write!(f, "critical"),
        }
    }
}

impl std::str::FromStr for PriorityLevel {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "low" => Ok(PriorityLevel::Low),
            "normal" | "default" => Ok(PriorityLevel::Normal),
            "high" => Ok(PriorityLevel::High),
            "critical" | "urgent" => Ok(PriorityLevel::Critical),
            _ => Err(format!("Unknown priority level: {}", s)),
        }
    }
}

/// Five-level session priority for `[rate_limit] priority_by_user` and client
/// `helios.priority` hints (`Background < Low < Normal < High < Critical`).
///
/// Ordered so `requested.min(configured)` strictly restricts client hints to
/// lowering a session's priority.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub enum SessionPriority {
    /// Background batch work (`2.0x` cost by default).
    Background = 0,
    /// Low priority (`1.5x` cost by default).
    Low = 1,
    /// Normal priority (`1.0x` cost by default).
    #[default]
    Normal = 2,
    /// High priority (`0.75x` cost by default).
    High = 3,
    /// Critical priority (`0.5x` cost by default).
    Critical = 4,
}

impl SessionPriority {
    /// Parse a priority name (`background`, `low`, `normal`, `high`, `critical`).
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "background" => Some(Self::Background),
            "low" => Some(Self::Low),
            "normal" | "default" => Some(Self::Normal),
            "high" => Some(Self::High),
            "critical" | "urgent" => Some(Self::Critical),
            _ => None,
        }
    }

    /// Canonical lowercase label.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Background => "background",
            Self::Low => "low",
            Self::Normal => "normal",
            Self::High => "high",
            Self::Critical => "critical",
        }
    }

    pub(crate) fn from_index(idx: u64) -> Self {
        match idx {
            0 => Self::Background,
            1 => Self::Low,
            3 => Self::High,
            4 => Self::Critical,
            _ => Self::Normal,
        }
    }
}

impl From<PriorityLevel> for SessionPriority {
    fn from(level: PriorityLevel) -> Self {
        match level {
            PriorityLevel::Low => Self::Low,
            PriorityLevel::Normal => Self::Normal,
            PriorityLevel::High => Self::High,
            PriorityLevel::Critical => Self::Critical,
        }
    }
}

impl std::fmt::Display for SessionPriority {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for SessionPriority {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s).ok_or_else(|| format!("Unknown session priority: {s}"))
    }
}

/// Cost scaling factors per [`SessionPriority`] (`[rate_limit.priority]`).
///
/// A query with estimated cost `C` charges `C * factor` tokens (tracked in
/// milli-tokens): `Critical = 0.5x`, `High = 0.75x`, `Normal = 1.0x`,
/// `Low = 1.5x`, `Background = 2.0x`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PriorityCostMultipliers {
    pub critical: f32,
    pub high: f32,
    pub normal: f32,
    pub low: f32,
    pub background: f32,
}

impl Default for PriorityCostMultipliers {
    fn default() -> Self {
        Self {
            critical: 0.5,
            high: 0.75,
            normal: 1.0,
            low: 1.5,
            background: 2.0,
        }
    }
}

impl PriorityCostMultipliers {
    /// Cost multiplier for `level`.
    pub fn factor(&self, level: SessionPriority) -> f32 {
        match level {
            SessionPriority::Critical => self.critical,
            SessionPriority::High => self.high,
            SessionPriority::Normal => self.normal,
            SessionPriority::Low => self.low,
            SessionPriority::Background => self.background,
        }
    }
}

/// Action to take when rate limit is exceeded
#[derive(Debug, Clone, PartialEq, Default)]
pub enum ExceededAction {
    /// Return error immediately
    #[default]
    Reject,

    /// Queue and wait (up to max_wait)
    Queue { max_wait: Duration },

    /// Throttle by delaying response
    Throttle { delay: Duration },

    /// Log warning but allow
    Warn,
}

impl std::fmt::Display for ExceededAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ExceededAction::Reject => write!(f, "reject"),
            ExceededAction::Queue { max_wait } => write!(f, "queue({}ms)", max_wait.as_millis()),
            ExceededAction::Throttle { delay } => write!(f, "throttle({}ms)", delay.as_millis()),
            ExceededAction::Warn => write!(f, "warn"),
        }
    }
}

impl std::str::FromStr for ExceededAction {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let lower = s.to_lowercase();
        if lower == "reject" {
            Ok(ExceededAction::Reject)
        } else if lower == "warn" {
            Ok(ExceededAction::Warn)
        } else if lower.starts_with("queue") {
            let ms = parse_duration_from_str(&lower).unwrap_or(5000);
            Ok(ExceededAction::Queue {
                max_wait: Duration::from_millis(ms),
            })
        } else if lower.starts_with("throttle") {
            let ms = parse_duration_from_str(&lower).unwrap_or(100);
            Ok(ExceededAction::Throttle {
                delay: Duration::from_millis(ms),
            })
        } else {
            Err(format!("Unknown exceeded action: {}", s))
        }
    }
}

fn parse_duration_from_str(s: &str) -> Option<u64> {
    let start = s.find('(')?;
    let end = s.find(')')?;
    let duration_str = &s[start + 1..end];

    if let Some(s) = duration_str.strip_suffix("ms") {
        s.parse().ok()
    } else if let Some(s) = duration_str.strip_suffix('s') {
        s.parse::<u64>().ok().map(|s| s * 1000)
    } else {
        duration_str.parse().ok()
    }
}

/// Per-key limit override
#[derive(Debug, Clone)]
pub struct LimitOverride {
    /// Queries per second
    pub qps: Option<u32>,

    /// Burst capacity
    pub burst: Option<u32>,

    /// Maximum concurrent queries
    pub max_concurrent: Option<u32>,

    /// Custom action when exceeded
    pub exceeded_action: Option<ExceededAction>,

    /// Override duration (None = permanent)
    pub duration: Option<Duration>,

    /// When override was created
    pub created_at: std::time::Instant,
}

impl LimitOverride {
    /// Create a new limit override
    pub fn new() -> Self {
        Self {
            qps: None,
            burst: None,
            max_concurrent: None,
            exceeded_action: None,
            duration: None,
            created_at: std::time::Instant::now(),
        }
    }

    /// Set QPS limit
    pub fn with_qps(mut self, qps: u32) -> Self {
        self.qps = Some(qps);
        self
    }

    /// Set burst capacity
    pub fn with_burst(mut self, burst: u32) -> Self {
        self.burst = Some(burst);
        self
    }

    /// Set max concurrent
    pub fn with_max_concurrent(mut self, max: u32) -> Self {
        self.max_concurrent = Some(max);
        self
    }

    /// Set exceeded action
    pub fn with_action(mut self, action: ExceededAction) -> Self {
        self.exceeded_action = Some(action);
        self
    }

    /// Set duration
    pub fn with_duration(mut self, duration: Duration) -> Self {
        self.duration = Some(duration);
        self
    }

    /// Check if override has expired
    pub fn is_expired(&self) -> bool {
        if let Some(duration) = self.duration {
            self.created_at.elapsed() > duration
        } else {
            false
        }
    }
}

impl Default for LimitOverride {
    fn default() -> Self {
        Self::new()
    }
}

/// Keys with a state of their own unless stated otherwise. Mirrors the
/// `[rate_limit] max_buckets` default in `proxy.toml`.
pub const DEFAULT_MAX_BUCKETS: usize = 100_000;

/// The default library `PriorityLevel` QPS multipliers: low 0.5, normal 1,
/// high 2, critical 10.
pub fn default_priority_multipliers() -> HashMap<PriorityLevel, f32> {
    let mut priority_multipliers = HashMap::new();
    priority_multipliers.insert(PriorityLevel::Low, 0.5);
    priority_multipliers.insert(PriorityLevel::Normal, 1.0);
    priority_multipliers.insert(PriorityLevel::High, 2.0);
    priority_multipliers.insert(PriorityLevel::Critical, 10.0);
    priority_multipliers
}

/// Main rate limit configuration
#[derive(Debug, Clone)]
pub struct RateLimitConfig {
    /// Whether rate limiting is enabled
    pub enabled: bool,

    /// Default queries per second
    pub default_qps: u32,

    /// Default burst capacity
    pub default_burst: u32,

    /// Default max concurrent queries of the library concurrency limiter
    /// ([`super::RateLimiter::check_concurrency`]).
    pub default_concurrency: u32,

    /// Requests a rate-limit bucket may have in flight at once (`[rate_limit]
    /// max_concurrent`). A request over the cap is refused (53400) instead of
    /// queued. `0` = not enforced. A key's override may set its own.
    pub max_in_flight: u32,

    /// Action when limit exceeded
    pub exceeded_action: ExceededAction,

    /// Whether to include Retry-After header (legacy; HTTP gateways always
    /// emit `Retry-After` on 429 responses).
    #[deprecated(
        since = "3.2.0",
        note = "HTTP gateways always include Retry-After on 429 responses"
    )]
    pub retry_after: bool,

    /// Per-key overrides
    pub overrides: HashMap<LimiterKey, LimitOverride>,

    /// Enable per-user limits (superseded by `[rate_limit] key_by = \"user\"`).
    #[deprecated(
        since = "3.2.0",
        note = "Bucket keying is controlled by `[rate_limit] key_by`"
    )]
    pub user_limits_enabled: bool,

    /// Enable per-database limits (superseded by `[rate_limit] key_by = \"database\"`).
    #[deprecated(
        since = "3.2.0",
        note = "Bucket keying is controlled by `[rate_limit] key_by`"
    )]
    pub database_limits_enabled: bool,

    /// Enable per-client-IP limits (superseded by `[rate_limit] key_by = \"client_ip\"`).
    #[deprecated(
        since = "3.2.0",
        note = "Bucket keying is controlled by `[rate_limit] key_by`"
    )]
    pub client_ip_limits_enabled: bool,

    /// Enable per-query-pattern limits.
    #[deprecated(
        since = "3.2.0",
        note = "Use `[rate_limit] cost_estimation = true` and `[rate_limit.costs]` instead"
    )]
    pub pattern_limits_enabled: bool,

    /// Longest a request waits for a token (`on_limit = "queue" | "throttle"`).
    pub queue_max_wait: Duration,
    /// Requests of one bucket that may wait for a token at once.
    pub queue_size: u32,

    /// Replication throttle threshold (superseded by `[lag_routing]`).
    #[deprecated(
        since = "3.2.0",
        note = "Configure replica lag routing under `[lag_routing]` instead"
    )]
    pub replication_throttle_threshold: Option<Duration>,

    /// Cleanup interval for expired entries, and for evicting the state of
    /// idle keys ([`super::RateLimiter::evict_idle`]).
    pub cleanup_interval: Duration,

    /// An optional second limit beside the token bucket: at most
    /// `window_max_requests` requests per key within any `window_size`.
    /// `0` = no window (the token bucket alone enforces `default_qps`).
    pub window_size: Duration,
    pub window_max_requests: u32,
    /// Sub-window counters the window is kept in (its precision is
    /// `window_size / window_sub_windows`).
    pub window_sub_windows: u32,

    /// Most keys with a state of their own; requests of other keys share one
    /// overflow bucket (default limits) until idle keys are evicted.
    /// `0` = no bound.
    pub max_buckets: usize,

    /// Priority QPS multipliers used by `effective_qps` / `check_with_priority`.
    pub priority_multipliers: HashMap<PriorityLevel, f32>,

    /// Per-user session priority (`[rate_limit] priority_by_user`); clients
    /// may only lower their own via `helios.priority`.
    pub priority_by_user: HashMap<String, SessionPriority>,

    /// Cost multipliers per [`SessionPriority`] (`Critical=0.5x`, `High=0.75x`,
    /// `Normal=1.0x`, `Low=1.5x`, `Background=2.0x`).
    pub priority_cost_multipliers: PriorityCostMultipliers,

    /// Cost estimation enabled: a request is charged its estimated cost
    /// instead of one token.
    pub cost_estimation_enabled: bool,

    /// What a `/*cost=N*/` or `/*helios:cost=N*/` comment does to an estimate.
    pub cost_hints: CostHints,

    /// Most tokens one request is charged (`0` = the bucket's burst). The
    /// charge never exceeds the burst, so a full bucket admits any request.
    pub max_cost: u32,

    /// The weights of the cost estimate.
    pub cost_weights: CostWeights,
}

impl Default for RateLimitConfig {
    #[allow(deprecated)]
    fn default() -> Self {
        Self {
            enabled: true,
            default_qps: 1000,
            default_burst: 2000,
            default_concurrency: 100,
            max_in_flight: 0,
            exceeded_action: ExceededAction::Reject,
            retry_after: true,
            overrides: HashMap::new(),
            user_limits_enabled: true,
            database_limits_enabled: true,
            client_ip_limits_enabled: true,
            pattern_limits_enabled: false,
            queue_max_wait: Duration::from_secs(5),
            queue_size: 1000,
            replication_throttle_threshold: Some(Duration::from_secs(5)),
            cleanup_interval: Duration::from_secs(60),
            window_size: Duration::from_secs(60),
            window_max_requests: 0,
            window_sub_windows: super::sliding_window::DEFAULT_SUB_WINDOWS,
            max_buckets: DEFAULT_MAX_BUCKETS,
            priority_multipliers: default_priority_multipliers(),
            priority_by_user: HashMap::new(),
            priority_cost_multipliers: PriorityCostMultipliers::default(),
            cost_estimation_enabled: false,
            cost_hints: CostHints::Ignore,
            max_cost: 0,
            cost_weights: CostWeights::default(),
        }
    }
}

impl RateLimitConfig {
    /// Create a new configuration with defaults
    pub fn new() -> Self {
        Self::default()
    }

    /// Create a builder for configuration
    pub fn builder() -> RateLimitConfigBuilder {
        RateLimitConfigBuilder::new()
    }

    /// Get effective QPS for a key, considering overrides
    pub fn effective_qps(&self, key: &LimiterKey, priority: PriorityLevel) -> u32 {
        let base_qps = self
            .overrides
            .get(key)
            .and_then(|o| o.qps)
            .unwrap_or(self.default_qps);

        let multiplier = self
            .priority_multipliers
            .get(&priority)
            .copied()
            .unwrap_or(1.0);

        (base_qps as f32 * multiplier) as u32
    }

    /// Get effective burst for a key
    pub fn effective_burst(&self, key: &LimiterKey, priority: PriorityLevel) -> u32 {
        let base_burst = self
            .overrides
            .get(key)
            .and_then(|o| o.burst)
            .unwrap_or(self.default_burst);

        let multiplier = self
            .priority_multipliers
            .get(&priority)
            .copied()
            .unwrap_or(1.0);

        (base_burst as f32 * multiplier) as u32
    }

    /// Get effective max concurrent for a key
    pub fn effective_concurrency(&self, key: &LimiterKey, priority: PriorityLevel) -> u32 {
        let base = self
            .overrides
            .get(key)
            .and_then(|o| o.max_concurrent)
            .unwrap_or(self.default_concurrency);

        let multiplier = self
            .priority_multipliers
            .get(&priority)
            .copied()
            .unwrap_or(1.0);

        (base as f32 * multiplier) as u32
    }

    /// The sustained rate of `key`'s bucket: its override's, else
    /// `default_qps`.
    pub fn bucket_qps(&self, key: &LimiterKey) -> u32 {
        self.overrides
            .get(key)
            .and_then(|o| o.qps)
            .unwrap_or(self.default_qps)
    }

    /// The burst capacity of `key`'s bucket: its override's, else
    /// `default_burst`.
    pub fn bucket_burst(&self, key: &LimiterKey) -> u32 {
        self.overrides
            .get(key)
            .and_then(|o| o.burst)
            .unwrap_or(self.default_burst)
    }

    /// The in-flight cap of `key`'s bucket (`0` = none): its override's
    /// `max_concurrent`, else `max_in_flight`.
    pub fn in_flight_cap(&self, key: &LimiterKey) -> u32 {
        self.overrides
            .get(key)
            .and_then(|o| o.max_concurrent)
            .unwrap_or(self.max_in_flight)
    }

    /// Whether any bucket has an in-flight cap.
    pub fn in_flight_enforced(&self) -> bool {
        self.max_in_flight > 0 || self.overrides.values().any(|o| o.max_concurrent.is_some())
    }

    /// The QPS multiplier of `level` (1 when it has none).
    pub fn priority_multiplier(&self, level: PriorityLevel) -> f32 {
        self.priority_multipliers
            .get(&level)
            .copied()
            .unwrap_or(1.0)
    }

    /// Get action for a key
    pub fn action_for_key(&self, key: &LimiterKey) -> ExceededAction {
        self.overrides
            .get(key)
            .and_then(|o| o.exceeded_action.clone())
            .unwrap_or_else(|| self.exceeded_action.clone())
    }

    /// Add an override for a key
    pub fn add_override(&mut self, key: LimiterKey, override_: LimitOverride) {
        self.overrides.insert(key, override_);
    }

    /// Remove an override
    pub fn remove_override(&mut self, key: &LimiterKey) -> Option<LimitOverride> {
        self.overrides.remove(key)
    }

    /// Clean up expired overrides
    pub fn cleanup_expired(&mut self) {
        self.overrides.retain(|_, v| !v.is_expired());
    }
}

/// Builder for RateLimitConfig
pub struct RateLimitConfigBuilder {
    config: RateLimitConfig,
}

impl RateLimitConfigBuilder {
    pub fn new() -> Self {
        Self {
            config: RateLimitConfig::default(),
        }
    }

    pub fn enabled(mut self, enabled: bool) -> Self {
        self.config.enabled = enabled;
        self
    }

    pub fn default_qps(mut self, qps: u32) -> Self {
        self.config.default_qps = qps;
        self
    }

    pub fn default_burst(mut self, burst: u32) -> Self {
        self.config.default_burst = burst;
        self
    }

    pub fn default_concurrency(mut self, concurrency: u32) -> Self {
        self.config.default_concurrency = concurrency;
        self
    }

    /// Cap each bucket's in-flight requests (`0` = not enforced).
    pub fn max_in_flight(mut self, max: u32) -> Self {
        self.config.max_in_flight = max;
        self
    }

    pub fn exceeded_action(mut self, action: ExceededAction) -> Self {
        self.config.exceeded_action = action;
        self
    }

    #[deprecated(
        since = "3.2.0",
        note = "HTTP gateways always include Retry-After on 429 responses"
    )]
    #[allow(deprecated)]
    pub fn retry_after(mut self, enabled: bool) -> Self {
        self.config.retry_after = enabled;
        self
    }

    #[deprecated(
        since = "3.2.0",
        note = "Bucket keying is controlled by `[rate_limit] key_by`"
    )]
    #[allow(deprecated)]
    pub fn user_limits(mut self, enabled: bool) -> Self {
        self.config.user_limits_enabled = enabled;
        self
    }

    #[deprecated(
        since = "3.2.0",
        note = "Bucket keying is controlled by `[rate_limit] key_by`"
    )]
    #[allow(deprecated)]
    pub fn database_limits(mut self, enabled: bool) -> Self {
        self.config.database_limits_enabled = enabled;
        self
    }

    #[deprecated(
        since = "3.2.0",
        note = "Bucket keying is controlled by `[rate_limit] key_by`"
    )]
    #[allow(deprecated)]
    pub fn client_ip_limits(mut self, enabled: bool) -> Self {
        self.config.client_ip_limits_enabled = enabled;
        self
    }

    #[deprecated(
        since = "3.2.0",
        note = "Use cost_estimation(true) and cost_weights(...) instead"
    )]
    #[allow(deprecated)]
    pub fn pattern_limits(mut self, enabled: bool) -> Self {
        self.config.pattern_limits_enabled = enabled;
        self
    }

    #[deprecated(
        since = "3.2.0",
        note = "Configure replica lag routing under `[lag_routing]` instead"
    )]
    #[allow(deprecated)]
    pub fn replication_throttle_threshold(mut self, threshold: Option<Duration>) -> Self {
        self.config.replication_throttle_threshold = threshold;
        self
    }

    pub fn queue_max_wait(mut self, duration: Duration) -> Self {
        self.config.queue_max_wait = duration;
        self
    }

    pub fn queue_size(mut self, size: u32) -> Self {
        self.config.queue_size = size;
        self
    }

    pub fn cost_estimation(mut self, enabled: bool) -> Self {
        self.config.cost_estimation_enabled = enabled;
        self
    }

    pub fn cost_hints(mut self, hints: CostHints) -> Self {
        self.config.cost_hints = hints;
        self
    }

    pub fn max_cost(mut self, max: u32) -> Self {
        self.config.max_cost = max;
        self
    }

    pub fn cost_weights(mut self, weights: CostWeights) -> Self {
        self.config.cost_weights = weights;
        self
    }

    pub fn max_buckets(mut self, max: usize) -> Self {
        self.config.max_buckets = max;
        self
    }

    pub fn window(mut self, size: Duration, max_requests: u32) -> Self {
        self.config.window_size = size;
        self.config.window_max_requests = max_requests;
        self
    }

    pub fn window_sub_windows(mut self, sub_windows: u32) -> Self {
        self.config.window_sub_windows = sub_windows;
        self
    }

    pub fn priority_for_user(mut self, user: impl Into<String>, level: SessionPriority) -> Self {
        self.config.priority_by_user.insert(user.into(), level);
        self
    }

    pub fn priority_cost_multipliers(mut self, multipliers: PriorityCostMultipliers) -> Self {
        self.config.priority_cost_multipliers = multipliers;
        self
    }

    pub fn add_override(mut self, key: LimiterKey, override_: LimitOverride) -> Self {
        self.config.overrides.insert(key, override_);
        self
    }

    pub fn build(self) -> RateLimitConfig {
        self.config
    }
}

impl Default for RateLimitConfigBuilder {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_priority_level_parsing() {
        assert_eq!("low".parse::<PriorityLevel>().unwrap(), PriorityLevel::Low);
        assert_eq!(
            "normal".parse::<PriorityLevel>().unwrap(),
            PriorityLevel::Normal
        );
        assert_eq!(
            "high".parse::<PriorityLevel>().unwrap(),
            PriorityLevel::High
        );
        assert_eq!(
            "critical".parse::<PriorityLevel>().unwrap(),
            PriorityLevel::Critical
        );
        assert!("invalid".parse::<PriorityLevel>().is_err());

        assert_eq!(
            SessionPriority::parse("background"),
            Some(SessionPriority::Background)
        );
        assert!(SessionPriority::Background < SessionPriority::Low);
        assert!(SessionPriority::Low < SessionPriority::Normal);
        assert!(SessionPriority::Normal < SessionPriority::High);
        assert!(SessionPriority::High < SessionPriority::Critical);
    }

    #[test]
    fn test_exceeded_action_parsing() {
        assert_eq!(
            "reject".parse::<ExceededAction>().unwrap(),
            ExceededAction::Reject
        );
        assert_eq!(
            "warn".parse::<ExceededAction>().unwrap(),
            ExceededAction::Warn
        );

        match "queue(5s)".parse::<ExceededAction>().unwrap() {
            ExceededAction::Queue { max_wait } => {
                assert_eq!(max_wait, Duration::from_secs(5));
            }
            _ => panic!("Expected Queue action"),
        }

        match "throttle(100ms)".parse::<ExceededAction>().unwrap() {
            ExceededAction::Throttle { delay } => {
                assert_eq!(delay, Duration::from_millis(100));
            }
            _ => panic!("Expected Throttle action"),
        }
    }

    #[test]
    fn test_limit_override_expiration() {
        let override_ = LimitOverride::new()
            .with_qps(100)
            .with_duration(Duration::from_millis(10));

        assert!(!override_.is_expired());

        std::thread::sleep(Duration::from_millis(20));
        assert!(override_.is_expired());
    }

    #[test]
    fn test_effective_qps_with_priority() {
        let config = RateLimitConfig::builder().default_qps(100).build();

        let key = LimiterKey::User("test".to_string());

        assert_eq!(config.effective_qps(&key, PriorityLevel::Low), 50);
        assert_eq!(config.effective_qps(&key, PriorityLevel::Normal), 100);
        assert_eq!(config.effective_qps(&key, PriorityLevel::High), 200);
        assert_eq!(config.effective_qps(&key, PriorityLevel::Critical), 1000);
    }

    #[test]
    #[allow(deprecated)]
    fn test_config_builder() {
        let config = RateLimitConfig::builder()
            .enabled(true)
            .default_qps(500)
            .default_burst(1000)
            .default_concurrency(50)
            .exceeded_action(ExceededAction::Warn)
            .user_limits(false)
            .max_buckets(7)
            .build();

        assert!(config.enabled);
        assert_eq!(config.default_qps, 500);
        assert_eq!(config.default_burst, 1000);
        assert_eq!(config.default_concurrency, 50);
        assert_eq!(config.exceeded_action, ExceededAction::Warn);
        assert!(!config.user_limits_enabled);
        assert_eq!(config.max_buckets, 7);
    }

    #[test]
    fn test_override_cleanup() {
        let mut config = RateLimitConfig::default();

        let short_lived = LimitOverride::new()
            .with_qps(100)
            .with_duration(Duration::from_millis(10));

        let permanent = LimitOverride::new().with_qps(200);

        config.add_override(LimiterKey::User("short".to_string()), short_lived);
        config.add_override(LimiterKey::User("perm".to_string()), permanent);

        assert_eq!(config.overrides.len(), 2);

        std::thread::sleep(Duration::from_millis(20));
        config.cleanup_expired();

        assert_eq!(config.overrides.len(), 1);
        assert!(config
            .overrides
            .contains_key(&LimiterKey::User("perm".to_string())));
    }
}
