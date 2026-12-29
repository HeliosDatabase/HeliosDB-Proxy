//! Plugin Metrics
//!
//! Metrics collection and reporting for the plugin system.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use dashmap::DashMap;

use super::HookType;

/// Plugin metrics collector
pub struct PluginMetrics {
    /// Per-plugin statistics. DashMap so concurrent hook calls for
    /// different plugins land on different shards instead of serializing
    /// on one global write lock.
    plugin_stats: DashMap<String, PluginStatsInner>,

    /// Global counters
    global: GlobalMetrics,

    /// Hook latency histograms (sharded per hook type).
    hook_latencies: DashMap<HookType, LatencyHistogram>,

    /// Creation time
    created_at: Instant,
}

impl PluginMetrics {
    /// Create a new metrics collector
    pub fn new() -> Self {
        Self {
            plugin_stats: DashMap::new(),
            global: GlobalMetrics::new(),
            hook_latencies: DashMap::new(),
            created_at: Instant::now(),
        }
    }

    /// Record a hook call
    pub fn record_hook_call(
        &self,
        plugin_name: &str,
        hook: HookType,
        latency: Duration,
        success: bool,
    ) {
        // Update global counters
        self.global.total_calls.fetch_add(1, Ordering::Relaxed);
        if !success {
            self.global.total_errors.fetch_add(1, Ordering::Relaxed);
        }

        // Update plugin-specific stats without allocating the key on steady-state hits.
        if let Some(mut entry) = self.plugin_stats.get_mut(plugin_name) {
            entry.record(hook, latency, success);
        } else {
            self.plugin_stats
                .entry(plugin_name.to_string())
                .or_insert_with(PluginStatsInner::new)
                .record(hook, latency, success);
        }

        // Update hook latency histogram
        {
            let mut histogram = self
                .hook_latencies
                .entry(hook)
                .or_insert_with(LatencyHistogram::new);
            histogram.record(latency);
        }
    }

    /// Record a plugin load
    pub fn record_plugin_load(&self, plugin_name: &str) {
        self.global.plugins_loaded.fetch_add(1, Ordering::Relaxed);

        let mut entry = self
            .plugin_stats
            .entry(plugin_name.to_string())
            .or_insert_with(PluginStatsInner::new);
        entry.loaded_at = Some(Instant::now());
    }

    /// Record a plugin unload
    pub fn record_plugin_unload(&self, plugin_name: &str) {
        self.global.plugins_unloaded.fetch_add(1, Ordering::Relaxed);

        if let Some(mut entry) = self.plugin_stats.get_mut(plugin_name) {
            entry.unloaded_at = Some(Instant::now());
        }
    }

    /// Record a plugin error
    pub fn record_plugin_error(&self, plugin_name: &str, _error: &str) {
        self.global.total_errors.fetch_add(1, Ordering::Relaxed);

        let mut entry = self
            .plugin_stats
            .entry(plugin_name.to_string())
            .or_insert_with(PluginStatsInner::new);
        entry.error_count += 1;
    }

    /// Get plugin statistics
    pub fn get_plugin_stats(&self, plugin_name: &str) -> PluginStats {
        self.plugin_stats
            .get(plugin_name)
            .map(|s| s.to_public())
            .unwrap_or_default()
    }

    /// Get all plugin statistics
    pub fn get_all_stats(&self) -> HashMap<String, PluginStats> {
        self.plugin_stats
            .iter()
            .map(|e| (e.key().clone(), e.value().to_public()))
            .collect()
    }

    /// Get total calls
    pub fn total_calls(&self) -> u64 {
        self.global.total_calls.load(Ordering::Relaxed)
    }

    /// Get total errors
    pub fn total_errors(&self) -> u64 {
        self.global.total_errors.load(Ordering::Relaxed)
    }

    /// Get average latency across all plugins
    pub fn avg_latency(&self) -> Duration {
        let mut total_latency = Duration::ZERO;
        let mut total_calls = 0u64;

        for s in self.plugin_stats.iter() {
            total_latency += s.total_latency;
            total_calls += s.total_calls;
        }

        if total_calls == 0 {
            Duration::ZERO
        } else {
            total_latency / total_calls as u32
        }
    }

    /// Get hook latency
    pub fn get_hook_latency(&self, hook: HookType) -> HookLatency {
        self.hook_latencies
            .get(&hook)
            .map(|h| h.to_latency())
            .unwrap_or_default()
    }

    /// Get uptime
    pub fn uptime(&self) -> Duration {
        self.created_at.elapsed()
    }

    /// Reset all metrics
    pub fn reset(&self) {
        self.global.total_calls.store(0, Ordering::Relaxed);
        self.global.total_errors.store(0, Ordering::Relaxed);
        self.plugin_stats.clear();
        self.hook_latencies.clear();
    }
}

impl Default for PluginMetrics {
    fn default() -> Self {
        Self::new()
    }
}

/// Global metrics
struct GlobalMetrics {
    total_calls: AtomicU64,
    total_errors: AtomicU64,
    plugins_loaded: AtomicU64,
    plugins_unloaded: AtomicU64,
}

impl GlobalMetrics {
    fn new() -> Self {
        Self {
            total_calls: AtomicU64::new(0),
            total_errors: AtomicU64::new(0),
            plugins_loaded: AtomicU64::new(0),
            plugins_unloaded: AtomicU64::new(0),
        }
    }
}

/// Internal plugin statistics
struct PluginStatsInner {
    total_calls: u64,
    successful_calls: u64,
    failed_calls: u64,
    error_count: u64,
    total_latency: Duration,
    min_latency: Duration,
    max_latency: Duration,
    hook_stats: HashMap<HookType, HookStatsInner>,
    loaded_at: Option<Instant>,
    unloaded_at: Option<Instant>,
}

impl PluginStatsInner {
    fn new() -> Self {
        Self {
            total_calls: 0,
            successful_calls: 0,
            failed_calls: 0,
            error_count: 0,
            total_latency: Duration::ZERO,
            min_latency: Duration::ZERO,
            max_latency: Duration::ZERO,
            hook_stats: HashMap::new(),
            loaded_at: None,
            unloaded_at: None,
        }
    }

    fn record(&mut self, hook: HookType, latency: Duration, success: bool) {
        self.total_calls += 1;
        if success {
            self.successful_calls += 1;
        } else {
            self.failed_calls += 1;
        }
        self.total_latency += latency;

        if latency > self.max_latency {
            self.max_latency = latency;
        }
        if self.min_latency == Duration::ZERO || latency < self.min_latency {
            self.min_latency = latency;
        }

        let hook_entry = self
            .hook_stats
            .entry(hook)
            .or_insert_with(HookStatsInner::new);
        hook_entry.calls += 1;
        hook_entry.latency += latency;
        if !success {
            hook_entry.errors += 1;
        }
    }

    fn to_public(&self) -> PluginStats {
        PluginStats {
            total_calls: self.total_calls,
            successful_calls: self.successful_calls,
            failed_calls: self.failed_calls,
            error_count: self.error_count,
            avg_latency: if self.total_calls > 0 {
                self.total_latency / self.total_calls as u32
            } else {
                Duration::ZERO
            },
            min_latency: self.min_latency,
            max_latency: self.max_latency,
            uptime: self.loaded_at.map(|t| t.elapsed()),
        }
    }
}

/// Internal hook statistics
struct HookStatsInner {
    calls: u64,
    errors: u64,
    latency: Duration,
}

impl HookStatsInner {
    fn new() -> Self {
        Self {
            calls: 0,
            errors: 0,
            latency: Duration::ZERO,
        }
    }
}

/// Public plugin statistics
#[derive(Debug, Clone, Default)]
pub struct PluginStats {
    /// Total calls
    pub total_calls: u64,

    /// Successful calls
    pub successful_calls: u64,

    /// Failed calls
    pub failed_calls: u64,

    /// Error count
    pub error_count: u64,

    /// Average latency
    pub avg_latency: Duration,

    /// Minimum latency
    pub min_latency: Duration,

    /// Maximum latency
    pub max_latency: Duration,

    /// Plugin uptime
    pub uptime: Option<Duration>,
}

impl PluginStats {
    /// Get success rate
    pub fn success_rate(&self) -> f64 {
        if self.total_calls == 0 {
            1.0
        } else {
            self.successful_calls as f64 / self.total_calls as f64
        }
    }
}

/// Hook latency statistics
#[derive(Debug, Clone, Default)]
pub struct HookLatency {
    /// Total calls
    pub count: u64,

    /// Average latency
    pub avg: Duration,

    /// P50 latency
    pub p50: Duration,

    /// P90 latency
    pub p90: Duration,

    /// P99 latency
    pub p99: Duration,

    /// Maximum latency
    pub max: Duration,
}

/// Sub-bucket precision bits for [`LatencyHistogram`] (16 linear sub-buckets
/// per power-of-two nanosecond band, ~6.25% max relative error).
const HIST_SUB_BITS: u32 = 4;
const HIST_SUB_COUNT: usize = 1 << HIST_SUB_BITS;
const HIST_SUB_MASK: u64 = (HIST_SUB_COUNT as u64) - 1;
/// Exact coverage across the full `u64` nanosecond range:
/// band 0 covers `0..16`, bands `1..=60` cover `16..=u64::MAX`.
const HIST_NUM_BUCKETS: usize = (64 - HIST_SUB_BITS as usize + 1) * HIST_SUB_COUNT;

/// Fixed-size O(1) log-linear latency histogram (zero per-call allocation or sorting).
struct LatencyHistogram {
    buckets: Box<[u64; HIST_NUM_BUCKETS]>,
    count: u64,
    max: Duration,
    sum_ns: u128,
}

impl LatencyHistogram {
    fn new() -> Self {
        Self {
            buckets: Box::new([0u64; HIST_NUM_BUCKETS]),
            count: 0,
            max: Duration::ZERO,
            sum_ns: 0,
        }
    }

    #[inline]
    fn bucket_index(ns: u64) -> usize {
        if ns < HIST_SUB_COUNT as u64 {
            return ns as usize;
        }
        let exp = 63 - ns.leading_zeros();
        let group = (exp - HIST_SUB_BITS) + 1;
        let sub = (ns >> (exp - HIST_SUB_BITS)) & HIST_SUB_MASK;
        let idx = ((group as usize) << HIST_SUB_BITS) + sub as usize;
        idx.min(HIST_NUM_BUCKETS - 1)
    }

    #[inline]
    fn bucket_upper_bound_ns(idx: usize) -> u64 {
        if idx < HIST_SUB_COUNT {
            return idx as u64;
        }
        let group = idx >> HIST_SUB_BITS;
        let sub = (idx & (HIST_SUB_COUNT - 1)) as u64;
        let shift = (group - 1) as u32;
        let base = (HIST_SUB_COUNT as u64 + sub) << shift;
        base.saturating_add((1u64 << shift) - 1)
    }

    #[inline]
    fn record(&mut self, latency: Duration) {
        let ns = latency.as_nanos().min(u64::MAX as u128) as u64;
        let idx = Self::bucket_index(ns);
        self.buckets[idx] = self.buckets[idx].saturating_add(1);
        self.count = self.count.saturating_add(1);
        self.sum_ns = self.sum_ns.saturating_add(latency.as_nanos());
        if latency > self.max {
            self.max = latency;
        }
    }

    fn percentile(&self, p: f64) -> Duration {
        if self.count == 0 {
            return Duration::ZERO;
        }
        let target = ((self.count as f64) * p / 100.0).ceil().max(1.0) as u64;
        let max_ns = self.max.as_nanos().min(u64::MAX as u128) as u64;
        let mut cumulative = 0u64;
        for (idx, &bucket_count) in self.buckets.iter().enumerate() {
            if bucket_count == 0 {
                continue;
            }
            cumulative = cumulative.saturating_add(bucket_count);
            if cumulative >= target {
                return Duration::from_nanos(Self::bucket_upper_bound_ns(idx).min(max_ns));
            }
        }
        self.max
    }

    fn to_latency(&self) -> HookLatency {
        let avg = if self.count == 0 {
            Duration::ZERO
        } else {
            Duration::from_nanos((self.sum_ns / u128::from(self.count)).min(u64::MAX as u128) as u64)
        };
        HookLatency {
            count: self.count,
            avg,
            p50: self.percentile(50.0),
            p90: self.percentile(90.0),
            p99: self.percentile(99.0),
            max: self.max,
        }
    }
}

/// Metrics exporter for Prometheus format
pub struct MetricsExporter {
    metrics: std::sync::Arc<PluginMetrics>,
    prefix: String,
}

impl MetricsExporter {
    /// Create a new exporter
    pub fn new(metrics: std::sync::Arc<PluginMetrics>, prefix: &str) -> Self {
        Self {
            metrics,
            prefix: prefix.to_string(),
        }
    }

    /// Export metrics in Prometheus format
    pub fn export(&self) -> String {
        let mut output = String::new();

        // Global metrics
        output.push_str(&format!(
            "# HELP {}_total_calls Total hook calls\n",
            self.prefix
        ));
        output.push_str(&format!("# TYPE {}_total_calls counter\n", self.prefix));
        output.push_str(&format!(
            "{}_total_calls {}\n",
            self.prefix,
            self.metrics.total_calls()
        ));

        output.push_str(&format!(
            "# HELP {}_total_errors Total errors\n",
            self.prefix
        ));
        output.push_str(&format!("# TYPE {}_total_errors counter\n", self.prefix));
        output.push_str(&format!(
            "{}_total_errors {}\n",
            self.prefix,
            self.metrics.total_errors()
        ));

        // Per-plugin metrics
        let all_stats = self.metrics.get_all_stats();
        for (name, stats) in all_stats {
            let name_label = name.replace('-', "_");

            output.push_str(&format!(
                "{}_plugin_calls{{plugin=\"{}\"}} {}\n",
                self.prefix, name_label, stats.total_calls
            ));

            output.push_str(&format!(
                "{}_plugin_errors{{plugin=\"{}\"}} {}\n",
                self.prefix, name_label, stats.error_count
            ));

            output.push_str(&format!(
                "{}_plugin_latency_avg_us{{plugin=\"{}\"}} {}\n",
                self.prefix,
                name_label,
                stats.avg_latency.as_micros()
            ));
        }

        output
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_plugin_metrics_new() {
        let metrics = PluginMetrics::new();
        assert_eq!(metrics.total_calls(), 0);
        assert_eq!(metrics.total_errors(), 0);
    }

    #[test]
    fn test_record_hook_call() {
        let metrics = PluginMetrics::new();

        metrics.record_hook_call(
            "test-plugin",
            HookType::PreQuery,
            Duration::from_micros(50),
            true,
        );

        assert_eq!(metrics.total_calls(), 1);
        assert_eq!(metrics.total_errors(), 0);

        let stats = metrics.get_plugin_stats("test-plugin");
        assert_eq!(stats.total_calls, 1);
        assert_eq!(stats.successful_calls, 1);
    }

    #[test]
    fn test_record_hook_call_error() {
        let metrics = PluginMetrics::new();

        metrics.record_hook_call(
            "test-plugin",
            HookType::PreQuery,
            Duration::from_micros(50),
            false,
        );

        assert_eq!(metrics.total_calls(), 1);
        assert_eq!(metrics.total_errors(), 1);

        let stats = metrics.get_plugin_stats("test-plugin");
        assert_eq!(stats.failed_calls, 1);
    }

    #[test]
    fn test_plugin_stats_success_rate() {
        let stats = PluginStats {
            total_calls: 100,
            successful_calls: 90,
            failed_calls: 10,
            ..Default::default()
        };

        assert!((stats.success_rate() - 0.9).abs() < 0.001);
    }

    #[test]
    fn test_plugin_stats_default() {
        let stats = PluginStats::default();
        assert_eq!(stats.total_calls, 0);
        assert_eq!(stats.success_rate(), 1.0);
    }

    #[test]
    fn test_latency_histogram() {
        let mut histogram = LatencyHistogram::new();

        for i in 1..=100 {
            histogram.record(Duration::from_micros(i));
        }

        let latency = histogram.to_latency();
        assert_eq!(latency.count, 100);
        assert!(latency.p50 >= Duration::from_micros(50));
        assert!(latency.p99 >= Duration::from_micros(99));
    }

    #[test]
    fn test_get_hook_latency() {
        let metrics = PluginMetrics::new();

        for i in 1..=10 {
            metrics.record_hook_call(
                "test",
                HookType::PreQuery,
                Duration::from_micros(i * 10),
                true,
            );
        }

        let latency = metrics.get_hook_latency(HookType::PreQuery);
        assert_eq!(latency.count, 10);
        assert!(latency.avg > Duration::ZERO);
    }

    #[test]
    fn test_avg_latency() {
        let metrics = PluginMetrics::new();

        metrics.record_hook_call("p1", HookType::PreQuery, Duration::from_micros(100), true);
        metrics.record_hook_call("p1", HookType::PreQuery, Duration::from_micros(200), true);

        let avg = metrics.avg_latency();
        assert_eq!(avg, Duration::from_micros(150));
    }

    #[test]
    fn test_reset() {
        let metrics = PluginMetrics::new();

        metrics.record_hook_call("test", HookType::PreQuery, Duration::from_micros(50), true);
        assert_eq!(metrics.total_calls(), 1);

        metrics.reset();
        assert_eq!(metrics.total_calls(), 0);
    }

    #[test]
    fn test_metrics_exporter() {
        let metrics = std::sync::Arc::new(PluginMetrics::new());

        metrics.record_hook_call("test", HookType::PreQuery, Duration::from_micros(50), true);

        let exporter = MetricsExporter::new(metrics, "helios_plugin");
        let output = exporter.export();

        assert!(output.contains("helios_plugin_total_calls"));
        assert!(output.contains("helios_plugin_plugin_calls"));
    }

    #[test]
    fn test_record_plugin_load_unload() {
        let metrics = PluginMetrics::new();

        metrics.record_plugin_load("test-plugin");

        let stats = metrics.get_plugin_stats("test-plugin");
        assert!(stats.uptime.is_some());

        metrics.record_plugin_unload("test-plugin");
    }

    #[test]
    fn latency_histogram_bucket_boundaries() {
        for ns in [0u64, 1, 15, 16, 31, 32, 1024, 1_000_000, u64::MAX] {
            let idx = LatencyHistogram::bucket_index(ns);
            assert!(idx < HIST_NUM_BUCKETS, "ns={ns} idx={idx}");
            let upper = LatencyHistogram::bucket_upper_bound_ns(idx);
            assert!(upper >= ns, "ns={ns} upper={upper}");
        }
    }

    #[test]
    fn latency_histogram_constant_cost_at_14k_vs_1k() {
        const WINDOW: u64 = 1_000;
        const WINDOWS: usize = 9;

        let metrics = PluginMetrics::new();
        // Warm up entry creation so every timed window measures steady-state updates.
        metrics.record_hook_call("p", HookType::PreQuery, Duration::from_micros(5), true);
        let (initial_ptr, initial_state_bytes, initial_buckets_bytes) = {
            let h = metrics
                .hook_latencies
                .get(&HookType::PreQuery)
                .expect("histogram entry created");
            assert_eq!(h.buckets.len(), HIST_NUM_BUCKETS);
            (
                h.buckets.as_ptr(),
                std::mem::size_of_val(&*h),
                std::mem::size_of_val(h.buckets.as_ref()),
            )
        };

        // Take the minimum of multiple 1k-call windows so a single OS preemption
        // spike on a shared CI runner cannot cause a false failure.
        let mut early_min_per_call = f64::INFINITY;
        for w in 0..WINDOWS {
            let t0 = Instant::now();
            for i in 0..WINDOW {
                metrics.record_hook_call(
                    "p",
                    HookType::PreQuery,
                    Duration::from_micros(((w as u64 * WINDOW + i) % 200) + 1),
                    true,
                );
            }
            early_min_per_call =
                early_min_per_call.min(t0.elapsed().as_nanos() as f64 / WINDOW as f64);
        }

        // Advance from 1 + WINDOWS * WINDOW (9,001) to 14,000 recorded calls.
        let recorded = 1 + (WINDOWS as u64 * WINDOW);
        for i in recorded..14_000u64 {
            metrics.record_hook_call(
                "p",
                HookType::PreQuery,
                Duration::from_micros((i % 200) + 1),
                true,
            );
        }
        {
            let h = metrics
                .hook_latencies
                .get(&HookType::PreQuery)
                .expect("histogram entry present at 14k");
            assert_eq!(h.count, 14_000);
            assert_eq!(h.buckets.len(), HIST_NUM_BUCKETS);
            assert_eq!(
                h.buckets.as_ptr(),
                initial_ptr,
                "histogram backing buffer reallocated between 1k and 14k calls"
            );
            assert_eq!(std::mem::size_of_val(&*h), initial_state_bytes);
            assert_eq!(
                std::mem::size_of_val(h.buckets.as_ref()),
                initial_buckets_bytes
            );
            assert_eq!(h.buckets.iter().sum::<u64>(), 14_000);
        }
        assert_eq!(metrics.plugin_stats.len(), 1);
        assert_eq!(metrics.hook_latencies.len(), 1);

        let mut late_min_per_call = f64::INFINITY;
        for w in 0..WINDOWS {
            let t1 = Instant::now();
            for i in 0..WINDOW {
                metrics.record_hook_call(
                    "p",
                    HookType::PreQuery,
                    Duration::from_micros(((w as u64 * WINDOW + i) % 200) + 1),
                    true,
                );
            }
            late_min_per_call =
                late_min_per_call.min(t1.elapsed().as_nanos() as f64 / WINDOW as f64);
        }

        let expected_total = 14_000 + (WINDOWS as u64 * WINDOW);
        {
            let h = metrics
                .hook_latencies
                .get(&HookType::PreQuery)
                .expect("histogram entry present after late windows");
            assert_eq!(h.count, expected_total);
            assert_eq!(h.buckets.len(), HIST_NUM_BUCKETS);
            assert_eq!(h.buckets.as_ptr(), initial_ptr);
            assert_eq!(h.buckets.iter().sum::<u64>(), expected_total);
        }
        let h = metrics.get_hook_latency(HookType::PreQuery);
        assert_eq!(h.count, expected_total);
        assert!(h.p50 <= h.p90 && h.p90 <= h.p99 && h.p99 <= h.max);
        assert!(
            late_min_per_call <= early_min_per_call * 4.0 + 2_000.0,
            "expected O(1) per-call cost: early_min={early_min_per_call:.1}ns late_min={late_min_per_call:.1}ns"
        );
    }
}
