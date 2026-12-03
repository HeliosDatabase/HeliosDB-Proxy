//! Circuit Breaker Implementation
//!
//! Core circuit breaker logic implementing the Closed -> Open -> Half-Open -> Closed
//! state machine for protecting against cascading failures.

use std::sync::atomic::{AtomicU32, AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::{Mutex, RwLock};

use super::adaptive::{AdaptiveStats, AdaptiveThreshold};
use super::config::{AdaptiveSettings, CircuitBreakerConfig};
use super::sliding_counter::{SlidingWindowCounter, DEFAULT_MAX_EVENTS};
use super::state::{CircuitBreakerListener, CircuitEvent, CircuitState, TransitionReason};

/// Error returned when circuit is open
#[derive(Debug, Clone)]
pub struct CircuitOpen {
    pub node_id: String,
    pub retry_after: Duration,
    pub failure_count: u32,
    pub last_error: Option<String>,
}

impl CircuitOpen {
    pub fn new(node_id: impl Into<String>, retry_after: Duration) -> Self {
        Self {
            node_id: node_id.into(),
            retry_after,
            failure_count: 0,
            last_error: None,
        }
    }

    pub fn with_failure_count(mut self, count: u32) -> Self {
        self.failure_count = count;
        self
    }

    pub fn with_last_error(mut self, error: impl Into<String>) -> Self {
        self.last_error = Some(error.into());
        self
    }

    pub fn to_llm_message(&self) -> String {
        format!(
            r#"{{"error":"circuit_breaker_open","node":"{}","retry_after_ms":{},"failure_count":{},"message":"Backend node is temporarily unavailable. Please retry after {} milliseconds."}}"#,
            self.node_id,
            self.retry_after.as_millis(),
            self.failure_count,
            self.retry_after.as_millis()
        )
    }
}

impl std::fmt::Display for CircuitOpen {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Circuit open for node '{}', retry after {:?}",
            self.node_id, self.retry_after
        )
    }
}

impl std::error::Error for CircuitOpen {}

/// Guard returned from allow_request() that tracks request success/failure
pub struct RequestGuard {
    breaker: Arc<CircuitBreakerInner>,
    is_probe: bool,
    start_time: Instant,
    completed: bool,
}

impl RequestGuard {
    fn new(breaker: Arc<CircuitBreakerInner>) -> Self {
        Self {
            breaker,
            is_probe: false,
            start_time: Instant::now(),
            completed: false,
        }
    }

    fn new_probe(breaker: Arc<CircuitBreakerInner>) -> Self {
        breaker.active_probes.fetch_add(1, Ordering::SeqCst);
        Self {
            breaker,
            is_probe: true,
            start_time: Instant::now(),
            completed: false,
        }
    }

    pub fn success(mut self) {
        self.completed = true;
        let duration = self.start_time.elapsed();

        if self.is_probe {
            self.breaker.active_probes.fetch_sub(1, Ordering::SeqCst);
            self.breaker.notify_probe_result(true, duration);
        }

        self.breaker.record_success_internal();
    }

    pub fn failure(mut self, error: &str) {
        self.completed = true;
        let duration = self.start_time.elapsed();

        if self.is_probe {
            self.breaker.active_probes.fetch_sub(1, Ordering::SeqCst);
            self.breaker.notify_probe_result(false, duration);
        }

        self.breaker.record_failure_internal(error);
    }

    pub fn elapsed(&self) -> Duration {
        self.start_time.elapsed()
    }

    pub fn is_probe(&self) -> bool {
        self.is_probe
    }
}

impl Drop for RequestGuard {
    fn drop(&mut self) {
        if !self.completed {
            if self.is_probe {
                self.breaker.active_probes.fetch_sub(1, Ordering::SeqCst);
            }
            self.breaker.record_failure_internal("request abandoned");
        }
    }
}

const HALF_OPEN_RETRY_AFTER: Duration = Duration::from_millis(100);

/// What [`CircuitBreaker::admit`] decided.
#[derive(Debug)]
pub enum Admission {
    /// The circuit is closed.
    Allowed,
    /// The circuit is half-open: this request is one of its probes.
    Probe(ProbePermit),
    /// Refused: the circuit is open, or every probe slot is taken.
    Rejected { retry_after: Duration },
}

/// One of a half-open circuit's probe slots, freed when dropped.
pub struct ProbePermit {
    breaker: Arc<CircuitBreakerInner>,
}

impl std::fmt::Debug for ProbePermit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProbePermit")
            .field("node", &self.breaker.node_id)
            .finish()
    }
}

impl Drop for ProbePermit {
    fn drop(&mut self) {
        self.breaker.active_probes.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Cap on periods retained in adaptive history.
const MAX_ADAPTIVE_PERIODS: u64 = 100_000;

struct AdaptiveTracker {
    threshold: AdaptiveThreshold,
    settings: AdaptiveSettings,
    base: u32,
    period: Duration,
    period_start: Instant,
    period_failures: u32,
    max_periods: u64,
}

impl AdaptiveTracker {
    fn new(config: &CircuitBreakerConfig) -> Self {
        let period = config.failure_window.max(Duration::from_millis(1));
        let max_periods = u64::try_from(
            config
                .adaptive
                .window
                .as_nanos()
                .div_ceil(period.as_nanos())
                .max(1),
        )
        .unwrap_or(MAX_ADAPTIVE_PERIODS)
        .min(MAX_ADAPTIVE_PERIODS);
        Self {
            threshold: AdaptiveThreshold::with_settings(
                config.failure_threshold,
                config.adaptive.window,
                (adaptive_floor(config), config.adaptive.max_threshold),
                config.adaptive.sigma,
                config.adaptive.min_samples,
                usize::try_from(max_periods.saturating_add(1)).unwrap_or(usize::MAX),
            ),
            settings: config.adaptive.clone(),
            base: config.failure_threshold,
            period,
            period_start: Instant::now(),
            period_failures: 0,
            max_periods,
        }
    }

    fn built_from(&self, config: &CircuitBreakerConfig) -> bool {
        self.settings == config.adaptive
            && self.base == config.failure_threshold
            && self.period == config.failure_window.max(Duration::from_millis(1))
    }

    fn roll(&mut self, now: Instant) {
        let elapsed = now.saturating_duration_since(self.period_start);
        if elapsed < self.period {
            return;
        }
        let periods =
            u64::try_from(elapsed.as_nanos() / self.period.as_nanos()).unwrap_or(u64::MAX);
        self.threshold.record_failures(self.period_failures);
        for _ in 0..(periods - 1).min(self.max_periods) {
            self.threshold.record_failures(0);
        }
        self.period_failures = 0;
        let into_period = Duration::from_nanos(
            u64::try_from(elapsed.as_nanos() % self.period.as_nanos()).unwrap_or(0),
        );
        self.period_start = now - into_period;
    }

    fn note_failure(&mut self, now: Instant) -> u32 {
        self.roll(now);
        self.period_failures = self.period_failures.saturating_add(1);
        self.threshold.compute_threshold()
    }

    fn stats(&mut self, now: Instant) -> AdaptiveStats {
        self.roll(now);
        self.threshold.get_stats()
    }
}

fn adaptive_floor(config: &CircuitBreakerConfig) -> u32 {
    match config.adaptive.min_threshold {
        0 => config.failure_threshold,
        n => n,
    }
}

fn failure_counter_cap(config: &CircuitBreakerConfig) -> usize {
    let highest = if config.adaptive_enabled {
        config.failure_threshold.max(config.adaptive.max_threshold)
    } else {
        config.failure_threshold
    };
    (highest as usize).max(DEFAULT_MAX_EVENTS)
}

struct CircuitBreakerInner {
    node_id: String,
    state: AtomicU8,
    failure_counter: SlidingWindowCounter,
    success_counter: AtomicU32,
    opened_at: AtomicU64,
    start_time: Instant,
    active_probes: AtomicU32,
    last_error: RwLock<Option<String>>,
    config: RwLock<CircuitBreakerConfig>,
    listeners: RwLock<Vec<Arc<dyn CircuitBreakerListener>>>,
    history: RwLock<Vec<super::state::StateTransition>>,
    open_count: AtomicU64,
    total_failures: AtomicU64,
    total_successes: AtomicU64,
    fast_fails: AtomicU64,
    adaptive: Mutex<Option<AdaptiveTracker>>,
}

impl CircuitBreakerInner {
    fn get_state(&self) -> CircuitState {
        CircuitState::from_u8(self.state.load(Ordering::SeqCst)).unwrap_or(CircuitState::Closed)
    }

    fn now_nanos(&self) -> u64 {
        self.start_time.elapsed().as_nanos() as u64
    }

    fn should_try_half_open(&self) -> bool {
        let config = self.config.read();
        let opened_at = self.opened_at.load(Ordering::SeqCst);
        let elapsed_nanos = self.now_nanos().saturating_sub(opened_at);
        let elapsed = Duration::from_nanos(elapsed_nanos);
        elapsed >= config.cooldown
    }

    fn time_until_half_open(&self) -> Duration {
        let config = self.config.read();
        let opened_at = self.opened_at.load(Ordering::SeqCst);
        let elapsed_nanos = self.now_nanos().saturating_sub(opened_at);
        let elapsed = Duration::from_nanos(elapsed_nanos);
        config.cooldown.saturating_sub(elapsed)
    }

    fn can_probe(&self) -> bool {
        let config = self.config.read();
        self.active_probes.load(Ordering::SeqCst) < config.half_open_max_probes
    }

    fn transition_to_open(&self, reason: TransitionReason) {
        let prev = self.state.swap(CircuitState::Open as u8, Ordering::SeqCst);
        if prev != CircuitState::Open as u8 {
            self.opened_at.store(self.now_nanos(), Ordering::SeqCst);
            self.open_count.fetch_add(1, Ordering::SeqCst);

            let from = CircuitState::from_u8(prev).unwrap_or(CircuitState::Closed);
            self.record_transition(from, CircuitState::Open, reason.clone());

            self.notify_opened(reason);
        }
    }

    fn open_to_half_open(&self) -> bool {
        if self
            .state
            .compare_exchange(
                CircuitState::Open as u8,
                CircuitState::HalfOpen as u8,
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .is_err()
        {
            return false;
        }
        self.success_counter.store(0, Ordering::SeqCst);
        let reason = TransitionReason::CooldownElapsed {
            cooldown: self.config.read().cooldown,
        };
        self.record_transition(CircuitState::Open, CircuitState::HalfOpen, reason);
        self.notify_half_opened();
        true
    }

    fn claim_probe(self: &Arc<Self>) -> Option<ProbePermit> {
        let max = self.config.read().half_open_max_probes;
        let mut active = self.active_probes.load(Ordering::SeqCst);
        loop {
            if active >= max {
                return None;
            }
            match self.active_probes.compare_exchange(
                active,
                active + 1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => {
                    return Some(ProbePermit {
                        breaker: Arc::clone(self),
                    })
                }
                Err(now) => active = now,
            }
        }
    }

    fn transition_to_half_open(&self) {
        let prev_state = self.get_state();
        self.state
            .store(CircuitState::HalfOpen as u8, Ordering::SeqCst);
        self.success_counter.store(0, Ordering::SeqCst);

        let config = self.config.read();
        let reason = TransitionReason::CooldownElapsed {
            cooldown: config.cooldown,
        };

        self.record_transition(prev_state, CircuitState::HalfOpen, reason);
        self.notify_half_opened();
    }

    fn transition_to_closed(&self, reason: TransitionReason) {
        let prev_state = self.get_state();
        self.state
            .store(CircuitState::Closed as u8, Ordering::SeqCst);
        self.failure_counter.reset();

        self.record_transition(prev_state, CircuitState::Closed, reason.clone());
        self.notify_closed(reason);
    }

    fn record_success_internal(&self) {
        self.total_successes.fetch_add(1, Ordering::SeqCst);

        match self.get_state() {
            CircuitState::Closed => {}
            CircuitState::HalfOpen => {
                let threshold = self.config.read().half_open_success_threshold;
                let count = self.success_counter.fetch_add(1, Ordering::SeqCst) + 1;
                if count >= threshold {
                    self.transition_to_closed(TransitionReason::ProbeSucceeded {
                        success_count: count,
                        threshold,
                    });
                }
            }
            CircuitState::Open => {}
        }
    }

    fn record_failure_internal(&self, error: &str) {
        self.total_failures.fetch_add(1, Ordering::SeqCst);
        *self.last_error.write() = Some(error.to_string());

        match self.get_state() {
            CircuitState::Closed => {
                let count = self.failure_counter.increment();
                let threshold = self.trip_threshold_on_failure();

                self.notify_failure_recorded(error, count);

                if count >= threshold {
                    self.transition_to_open(TransitionReason::FailureThresholdExceeded {
                        failure_count: count,
                        threshold,
                    });
                }
            }
            CircuitState::HalfOpen => {
                self.transition_to_open(TransitionReason::ProbeFailed {
                    error: error.to_string(),
                });
            }
            CircuitState::Open => {
                self.opened_at.store(self.now_nanos(), Ordering::SeqCst);
            }
        }
    }

    fn trip_threshold_on_failure(&self) -> u32 {
        if let Some(tracker) = self.adaptive.lock().as_mut() {
            return tracker.note_failure(Instant::now()).max(1);
        }
        self.config.read().failure_threshold
    }

    fn trip_threshold(&self) -> u32 {
        if let Some(tracker) = self.adaptive.lock().as_mut() {
            tracker.roll(Instant::now());
            return tracker.threshold.compute_threshold().max(1);
        }
        self.config.read().failure_threshold
    }

    fn record_transition(&self, from: CircuitState, to: CircuitState, reason: TransitionReason) {
        let transition = super::state::StateTransition::new(from, to, reason);
        let mut history = self.history.write();
        history.push(transition);
        if history.len() > 100 {
            history.remove(0);
        }
    }

    fn notify_opened(&self, reason: TransitionReason) {
        let event = CircuitEvent::Opened {
            node_id: self.node_id.clone(),
            reason,
            failure_count: self.failure_counter.count(),
        };
        self.notify_listeners(event);
    }

    fn notify_half_opened(&self) {
        let config = self.config.read();
        let event = CircuitEvent::HalfOpened {
            node_id: self.node_id.clone(),
            cooldown_elapsed: config.cooldown,
        };
        drop(config);
        self.notify_listeners(event);
    }

    fn notify_closed(&self, reason: TransitionReason) {
        let opened_at = self.opened_at.load(Ordering::SeqCst);
        let recovery_nanos = self.now_nanos().saturating_sub(opened_at);

        let event = CircuitEvent::Closed {
            node_id: self.node_id.clone(),
            reason,
            recovery_time: Duration::from_nanos(recovery_nanos),
        };
        self.notify_listeners(event);
    }

    fn notify_failure_recorded(&self, error: &str, count: u32) {
        let event = CircuitEvent::FailureRecorded {
            node_id: self.node_id.clone(),
            error: error.to_string(),
            failure_count: count,
        };
        self.notify_listeners(event);
    }

    fn notify_probe_result(&self, success: bool, duration: Duration) {
        let event = CircuitEvent::ProbeResult {
            node_id: self.node_id.clone(),
            success,
            duration,
        };
        self.notify_listeners(event);
    }

    fn notify_listeners(&self, event: CircuitEvent) {
        let listeners = self.listeners.read();
        for listener in listeners.iter() {
            listener.on_event(event.clone());
        }
    }
}

/// Circuit Breaker
#[derive(Clone)]
pub struct CircuitBreaker {
    inner: Arc<CircuitBreakerInner>,
}

impl CircuitBreaker {
    /// Create a new circuit breaker
    pub fn new(node_id: impl Into<String>, config: CircuitBreakerConfig) -> Self {
        let failure_window = config.failure_window;
        let adaptive = config
            .adaptive_enabled
            .then(|| AdaptiveTracker::new(&config));
        Self {
            inner: Arc::new(CircuitBreakerInner {
                node_id: node_id.into(),
                state: AtomicU8::new(CircuitState::Closed as u8),
                failure_counter: SlidingWindowCounter::with_max_events(
                    failure_window,
                    failure_counter_cap(&config),
                ),
                success_counter: AtomicU32::new(0),
                opened_at: AtomicU64::new(0),
                start_time: Instant::now(),
                active_probes: AtomicU32::new(0),
                last_error: RwLock::new(None),
                config: RwLock::new(config),
                listeners: RwLock::new(Vec::new()),
                history: RwLock::new(Vec::new()),
                open_count: AtomicU64::new(0),
                total_failures: AtomicU64::new(0),
                total_successes: AtomicU64::new(0),
                fast_fails: AtomicU64::new(0),
                adaptive: Mutex::new(adaptive),
            }),
        }
    }

    /// Get the node ID this circuit protects
    pub fn node_id(&self) -> &str {
        &self.inner.node_id
    }

    /// Get current circuit state
    pub fn get_state(&self) -> CircuitState {
        self.inner.get_state()
    }

    /// Admit one request whose outcome the caller records itself.
    pub fn admit(&self) -> Admission {
        match self.inner.get_state() {
            CircuitState::Closed => return Admission::Allowed,
            CircuitState::Open => {
                if !self.inner.should_try_half_open() {
                    return self.fast_fail(self.inner.time_until_half_open());
                }
                self.inner.open_to_half_open();
            }
            CircuitState::HalfOpen => {}
        }
        match self.inner.get_state() {
            CircuitState::Closed => Admission::Allowed,
            CircuitState::Open => self.fast_fail(self.inner.time_until_half_open()),
            CircuitState::HalfOpen => match self.inner.claim_probe() {
                Some(permit) => Admission::Probe(permit),
                None => self.fast_fail(HALF_OPEN_RETRY_AFTER),
            },
        }
    }

    fn fast_fail(&self, retry_after: Duration) -> Admission {
        self.inner.fast_fails.fetch_add(1, Ordering::Relaxed);
        Admission::Rejected { retry_after }
    }

    /// Whether [`CircuitBreaker::admit`] would admit a request now.
    pub fn admits_now(&self) -> bool {
        match self.inner.get_state() {
            CircuitState::Closed => true,
            CircuitState::Open => self.inner.should_try_half_open(),
            CircuitState::HalfOpen => self.inner.can_probe(),
        }
    }

    /// Try to get permission for a request
    pub fn allow_request(&self) -> Result<RequestGuard, CircuitOpen> {
        match self.inner.get_state() {
            CircuitState::Closed => Ok(RequestGuard::new(Arc::clone(&self.inner))),
            CircuitState::Open => {
                if self.inner.should_try_half_open() {
                    self.inner.transition_to_half_open();
                    Ok(RequestGuard::new_probe(Arc::clone(&self.inner)))
                } else {
                    Err(
                        CircuitOpen::new(&self.inner.node_id, self.inner.time_until_half_open())
                            .with_failure_count(self.inner.failure_counter.count())
                            .with_last_error(
                                self.inner.last_error.read().clone().unwrap_or_default(),
                            ),
                    )
                }
            }
            CircuitState::HalfOpen => {
                if self.inner.can_probe() {
                    Ok(RequestGuard::new_probe(Arc::clone(&self.inner)))
                } else {
                    Err(CircuitOpen::new(&self.inner.node_id, HALF_OPEN_RETRY_AFTER)
                        .with_failure_count(self.inner.failure_counter.count()))
                }
            }
        }
    }

    /// Record a success
    pub fn record_success(&self) {
        self.inner.record_success_internal();
    }

    /// Record a failure directly
    pub fn record_failure_direct(&self) {
        self.inner.record_failure_internal("direct failure");
    }

    /// Record a failure with error message directly
    pub fn record_failure(&self, error: &str) {
        self.inner.record_failure_internal(error);
    }

    /// Force circuit to open state
    pub fn force_open(&self, admin: Option<&str>) {
        self.inner
            .transition_to_open(TransitionReason::ManualForce {
                admin: admin.map(String::from),
            });
    }

    /// Force circuit to closed state
    pub fn force_close(&self, admin: Option<&str>) {
        self.inner
            .transition_to_closed(TransitionReason::ManualForce {
                admin: admin.map(String::from),
            });
    }

    /// Reset circuit breaker (close and clear counters)
    pub fn reset(&self) {
        self.inner.failure_counter.reset();
        self.inner.success_counter.store(0, Ordering::SeqCst);
        self.inner.transition_to_closed(TransitionReason::Reset);
    }

    /// Update configuration live (SIGHUP).
    pub fn update_config(&self, config: CircuitBreakerConfig) {
        self.inner
            .failure_counter
            .reconfigure(config.failure_window, failure_counter_cap(&config));
        {
            let mut adaptive = self.inner.adaptive.lock();
            match (&*adaptive, config.adaptive_enabled) {
                (Some(t), true) if t.built_from(&config) => {}
                (_, true) => *adaptive = Some(AdaptiveTracker::new(&config)),
                (_, false) => *adaptive = None,
            }
        }
        *self.inner.config.write() = config;
    }

    /// Whether a backend error with `sqlstate` counts as a failure of this
    /// node (`trip_on_sqlstates`).
    pub fn trips_on(&self, sqlstate: &str) -> bool {
        self.inner
            .config
            .read()
            .trip_on_sqlstates
            .contains(sqlstate)
    }

    /// Requests refused while open, or with every probe slot taken.
    pub fn fast_fail_count(&self) -> u64 {
        self.inner.fast_fails.load(Ordering::Relaxed)
    }

    /// Probes in flight (half-open).
    pub fn active_probes(&self) -> u32 {
        self.inner.active_probes.load(Ordering::SeqCst)
    }

    /// Successful probes since the circuit turned half-open.
    pub fn half_open_successes(&self) -> u32 {
        self.inner.success_counter.load(Ordering::SeqCst)
    }

    /// The failure threshold in force.
    pub fn trip_threshold(&self) -> u32 {
        self.inner.trip_threshold()
    }

    /// The adaptive threshold's statistics (`None` without
    /// `adaptive_enabled`).
    pub fn adaptive_stats(&self) -> Option<AdaptiveStats> {
        self.inner
            .adaptive
            .lock()
            .as_mut()
            .map(|t| t.stats(Instant::now()))
    }

    /// Get current configuration
    pub fn config(&self) -> CircuitBreakerConfig {
        self.inner.config.read().clone()
    }

    /// Add event listener
    pub fn add_listener(&self, listener: Arc<dyn CircuitBreakerListener>) {
        self.inner.listeners.write().push(listener);
    }

    /// Get current failure count
    pub fn failure_count(&self) -> u32 {
        self.inner.failure_counter.count()
    }

    /// Get total times circuit has opened
    pub fn open_count(&self) -> u64 {
        self.inner.open_count.load(Ordering::SeqCst)
    }

    /// Get total failures recorded
    pub fn total_failures(&self) -> u64 {
        self.inner.total_failures.load(Ordering::SeqCst)
    }

    /// Get total successes recorded
    pub fn total_successes(&self) -> u64 {
        self.inner.total_successes.load(Ordering::SeqCst)
    }

    /// Get last error message
    pub fn last_error(&self) -> Option<String> {
        self.inner.last_error.read().clone()
    }

    /// Get time until circuit may transition to half-open (if open)
    pub fn time_until_half_open(&self) -> Option<Duration> {
        if self.get_state() == CircuitState::Open {
            Some(self.inner.time_until_half_open())
        } else {
            None
        }
    }

    /// Get transition history
    pub fn get_history(&self) -> Vec<super::state::StateTransition> {
        self.inner.history.read().clone()
    }
}

impl std::fmt::Debug for CircuitBreaker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CircuitBreaker")
            .field("node_id", &self.inner.node_id)
            .field("state", &self.get_state())
            .field("failure_count", &self.failure_count())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_circuit_breaker_new() {
        let config = CircuitBreakerConfig::default();
        let breaker = CircuitBreaker::new("test-node", config);

        assert_eq!(breaker.node_id(), "test-node");
        assert_eq!(breaker.get_state(), CircuitState::Closed);
        assert_eq!(breaker.failure_count(), 0);
    }

    #[test]
    fn test_circuit_breaker_allow_request_closed() {
        let config = CircuitBreakerConfig::default();
        let breaker = CircuitBreaker::new("test-node", config);

        let guard = breaker.allow_request().expect("should allow");
        assert!(!guard.is_probe());
        guard.success();

        assert_eq!(breaker.total_successes(), 1);
    }

    #[test]
    fn test_circuit_breaker_open_on_failures() {
        let config = CircuitBreakerConfig::builder().failure_threshold(3).build();
        let breaker = CircuitBreaker::new("test-node", config);

        breaker.record_failure("error 1");
        breaker.record_failure("error 2");
        assert_eq!(breaker.get_state(), CircuitState::Closed);

        breaker.record_failure("error 3");
        assert_eq!(breaker.get_state(), CircuitState::Open);
    }

    #[test]
    fn admit_half_opens_after_the_cooldown_and_bounds_its_probes() {
        let config = CircuitBreakerConfig {
            failure_threshold: 1,
            cooldown: Duration::from_millis(50),
            half_open_success_threshold: 2,
            half_open_max_probes: 2,
            ..CircuitBreakerConfig::default()
        };
        let breaker = CircuitBreaker::new("n", config);
        assert!(matches!(breaker.admit(), Admission::Allowed));
        breaker.record_failure("down");
        assert_eq!(breaker.get_state(), CircuitState::Open);
        assert!(!breaker.admits_now());
        assert!(matches!(breaker.admit(), Admission::Rejected { .. }));

        std::thread::sleep(Duration::from_millis(60));
        assert!(breaker.admits_now());
        let Admission::Probe(first) = breaker.admit() else {
            panic!("a probe after the cooldown");
        };
        assert_eq!(breaker.get_state(), CircuitState::HalfOpen);
        let Admission::Probe(second) = breaker.admit() else {
            panic!("a second probe");
        };
        assert!(matches!(breaker.admit(), Admission::Rejected { .. }));
        drop(second);
        assert_eq!(breaker.get_state(), CircuitState::HalfOpen);
        let Admission::Probe(third) = breaker.admit() else {
            panic!("the freed slot");
        };
        breaker.record_success();
        drop(first);
        breaker.record_success();
        drop(third);
        assert_eq!(breaker.get_state(), CircuitState::Closed);
        assert!(matches!(breaker.admit(), Admission::Allowed));

        breaker.record_failure("down again");
        std::thread::sleep(Duration::from_millis(60));
        let Admission::Probe(probe) = breaker.admit() else {
            panic!("a probe");
        };
        breaker.record_failure("still down");
        drop(probe);
        assert_eq!(breaker.get_state(), CircuitState::Open);
        assert!(matches!(breaker.admit(), Admission::Rejected { .. }));
    }

    #[test]
    fn failures_count_in_a_sliding_window_and_successes_do_not_reset_it() {
        let config = CircuitBreakerConfig {
            failure_threshold: 3,
            failure_window: Duration::from_millis(80),
            ..CircuitBreakerConfig::default()
        };
        let breaker = CircuitBreaker::new("n", config);
        breaker.record_failure("a");
        breaker.record_success();
        breaker.record_failure("b");
        breaker.record_success();
        assert_eq!(breaker.failure_count(), 2);
        breaker.record_failure("c");
        assert_eq!(breaker.get_state(), CircuitState::Open);

        let breaker = CircuitBreaker::new(
            "m",
            CircuitBreakerConfig {
                failure_threshold: 3,
                failure_window: Duration::from_millis(80),
                ..CircuitBreakerConfig::default()
            },
        );
        breaker.record_failure("a");
        breaker.record_failure("b");
        std::thread::sleep(Duration::from_millis(100));
        breaker.record_failure("c");
        assert_eq!(breaker.failure_count(), 1);
        assert_eq!(breaker.get_state(), CircuitState::Closed);
    }

    #[test]
    fn closes_after_success_threshold_successes() {
        let breaker = CircuitBreaker::new(
            "n",
            CircuitBreakerConfig {
                failure_threshold: 1,
                cooldown: Duration::from_millis(20),
                half_open_success_threshold: 3,
                half_open_max_probes: 1,
                ..CircuitBreakerConfig::default()
            },
        );
        breaker.record_failure("down");
        assert!(matches!(breaker.admit(), Admission::Rejected { .. }));
        assert_eq!(breaker.fast_fail_count(), 1);
        std::thread::sleep(Duration::from_millis(30));
        for i in 1..=3 {
            let Admission::Probe(probe) = breaker.admit() else {
                panic!("probe {i}");
            };
            assert_eq!(breaker.active_probes(), 1);
            breaker.record_success();
            drop(probe);
            let expected = if i < 3 {
                CircuitState::HalfOpen
            } else {
                CircuitState::Closed
            };
            assert_eq!(breaker.get_state(), expected);
        }
        assert_eq!(breaker.open_count(), 1);
    }

    #[test]
    fn the_adaptive_threshold_trips_above_the_learned_level() {
        let config = CircuitBreakerConfig {
            failure_threshold: 5,
            failure_window: Duration::from_secs(1),
            adaptive_enabled: true,
            adaptive: AdaptiveSettings {
                window: Duration::from_secs(3600),
                min_threshold: 0,
                max_threshold: 50,
                sigma: 3.0,
                min_samples: 4,
            },
            ..CircuitBreakerConfig::default()
        };
        let end_period = |b: &CircuitBreaker| {
            b.inner.failure_counter.reset();
            let mut adaptive = b.inner.adaptive.lock();
            let t = adaptive.as_mut().unwrap();
            t.period_start = t.period_start.checked_sub(t.period).unwrap();
        };
        let noisy = CircuitBreaker::new("noisy", config.clone());
        assert_eq!(noisy.trip_threshold(), 5);
        for n in [0, 4, 0, 4] {
            for _ in 0..n {
                noisy.record_failure("noise");
            }
            assert_eq!(noisy.get_state(), CircuitState::Closed);
            end_period(&noisy);
        }
        assert_eq!(noisy.trip_threshold(), 9);
        let stats = noisy.adaptive_stats().unwrap();
        assert_eq!(stats.sample_count, 4);
        for _ in 0..8 {
            noisy.record_failure("burst");
        }
        assert_eq!(noisy.get_state(), CircuitState::Closed);
        noisy.record_failure("burst");
        assert_eq!(noisy.get_state(), CircuitState::Open);

        let quiet = CircuitBreaker::new("quiet", config.clone());
        for _ in 0..4 {
            end_period(&quiet);
            assert_eq!(quiet.trip_threshold(), 5);
        }
        assert_eq!(quiet.adaptive_stats().unwrap().sample_count, 4);
        quiet.update_config(CircuitBreakerConfig {
            adaptive_enabled: false,
            failure_threshold: 2,
            ..config
        });
        assert!(quiet.adaptive_stats().is_none());
        assert_eq!(quiet.trip_threshold(), 2);
    }

    #[test]
    fn a_high_threshold_is_reachable() {
        let breaker = CircuitBreaker::new(
            "n",
            CircuitBreakerConfig {
                failure_threshold: 1500,
                ..CircuitBreakerConfig::default()
            },
        );
        for _ in 0..1499 {
            breaker.record_failure("x");
        }
        assert_eq!(breaker.get_state(), CircuitState::Closed);
        breaker.record_failure("x");
        assert_eq!(breaker.get_state(), CircuitState::Open);
    }

    #[test]
    fn test_circuit_open_error() {
        let err = CircuitOpen::new("node-1", Duration::from_secs(10))
            .with_failure_count(5)
            .with_last_error("connection timeout");

        assert_eq!(err.node_id, "node-1");
        assert_eq!(err.failure_count, 5);
        assert_eq!(err.last_error, Some("connection timeout".to_string()));

        let msg = err.to_llm_message();
        assert!(msg.contains("circuit_breaker_open"));
        assert!(msg.contains("node-1"));
    }

    #[test]
    fn test_force_open_close() {
        let config = CircuitBreakerConfig::default();
        let breaker = CircuitBreaker::new("test-node", config);

        breaker.force_open(Some("admin"));
        assert_eq!(breaker.get_state(), CircuitState::Open);

        breaker.force_close(Some("admin"));
        assert_eq!(breaker.get_state(), CircuitState::Closed);
    }

    #[test]
    fn test_reset() {
        let config = CircuitBreakerConfig::builder().failure_threshold(2).build();
        let breaker = CircuitBreaker::new("test-node", config);

        breaker.record_failure("error 1");
        breaker.record_failure("error 2");
        assert_eq!(breaker.get_state(), CircuitState::Open);

        breaker.reset();
        assert_eq!(breaker.get_state(), CircuitState::Closed);
        assert_eq!(breaker.failure_count(), 0);
    }
}
