//! Sliding Window Rate Limiter
//!
//! Limits the events of a rolling time period (e.g. "100 queries per
//! minute"). The window is kept as a ring of `sub_windows` equal sub-window
//! counters, not as one timestamp per event: its memory is one counter per
//! sub-window whatever the limit (a limit of 60 000 per minute used to cost
//! up to 470 KiB of timestamps per key). An event leaves the window together
//! with its sub-window, so the window covers the events of the last
//! `sub_windows` sub-windows, the current (partial) one included: it is
//! exact to one sub-window (`window_size / sub_windows`), and errs on the
//! strict side (an event is counted up to one sub-window longer, never
//! shorter).

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

/// Sub-windows a window is divided into unless stated otherwise. Mirrors the
/// `[rate_limit] window_sub_windows` default in `proxy.toml`.
pub const DEFAULT_SUB_WINDOWS: u32 = 60;

/// The counters of one window, guarded together.
#[derive(Debug, Clone)]
struct Ring {
    /// Window duration.
    window_size: Duration,
    /// Sub-windows (counters) the window is divided into, >= 1.
    sub_windows: u32,
    /// Length of one sub-window in nanoseconds, >= 1.
    slot_nanos: u64,
    /// Maximum events allowed in the window.
    max_events: u32,
    /// Events per sub-window, indexed by absolute sub-window number modulo
    /// `sub_windows`. Empty until the first event is recorded, so a window
    /// that never sees one costs nothing.
    counts: Box<[u32]>,
    /// Absolute number (since the epoch) of the newest sub-window.
    head: u64,
    /// Sum of `counts`.
    total: u64,
}

impl Ring {
    fn new(window_size: Duration, sub_windows: u32, max_events: u32) -> Self {
        let sub_windows = sub_windows.max(1);
        Self {
            window_size,
            sub_windows,
            slot_nanos: slot_nanos(window_size, sub_windows),
            max_events,
            counts: Box::default(),
            head: 0,
            total: 0,
        }
    }

    /// The absolute sub-window `now_nanos` falls in.
    fn slot_of(&self, now_nanos: u64) -> u64 {
        now_nanos / self.slot_nanos
    }

    /// Move the newest sub-window to `slot`, emptying the sub-windows that
    /// left the window on the way (at most every one of them).
    fn advance(&mut self, slot: u64) {
        if slot <= self.head {
            return;
        }
        let n = u64::from(self.sub_windows);
        if self.counts.is_empty() || slot - self.head >= n {
            self.counts.iter_mut().for_each(|c| *c = 0);
            self.total = 0;
        } else {
            for s in self.head + 1..=slot {
                let i = (s % n) as usize;
                self.total -= u64::from(self.counts[i]);
                self.counts[i] = 0;
            }
        }
        self.head = slot;
    }

    /// Time from `now_nanos` until `need` events have left the window: the
    /// oldest sub-windows leave first, each when the window no longer
    /// covers it. `None` when the window holds fewer than `need`.
    fn time_until_freed(&self, need: u64, now_nanos: u64) -> Option<Duration> {
        if need == 0 {
            return Some(Duration::ZERO);
        }
        let n = u64::from(self.sub_windows);
        let oldest = (self.head + 1).saturating_sub(n);
        let mut freed = 0u64;
        for slot in oldest..=self.head {
            if self.counts.is_empty() {
                break;
            }
            freed += u64::from(self.counts[(slot % n) as usize]);
            if freed >= need {
                let leaves_at = (slot + n).saturating_mul(self.slot_nanos);
                return Some(Duration::from_nanos(leaves_at.saturating_sub(now_nanos)));
            }
        }
        None
    }
}

fn slot_nanos(window_size: Duration, sub_windows: u32) -> u64 {
    let window = u64::try_from(window_size.as_nanos()).unwrap_or(u64::MAX);
    (window / u64::from(sub_windows.max(1))).max(1)
}

/// Sliding window rate limiter
///
/// Tracks the events of a rolling time window in sub-window counters,
/// allowing rate limiting over time periods like "100 queries per minute"
/// in fixed memory.
#[derive(Debug)]
pub struct SlidingWindow {
    /// The window's counters and settings.
    ring: Mutex<Ring>,

    /// Epoch for time calculations
    epoch: Instant,

    /// Total events processed (for metrics)
    total_events: AtomicU64,

    /// Events rejected (for metrics)
    rejected_events: AtomicU64,
}

impl SlidingWindow {
    /// Create a new sliding window of [`DEFAULT_SUB_WINDOWS`] sub-windows.
    ///
    /// # Arguments
    /// * `window_size` - Duration of the sliding window
    /// * `max_events` - Maximum events allowed within the window
    pub fn new(window_size: Duration, max_events: u32) -> Self {
        Self::with_sub_windows(window_size, max_events, DEFAULT_SUB_WINDOWS)
    }

    /// Create a sliding window divided into `sub_windows` counters (at least
    /// one): the window is exact to `window_size / sub_windows`.
    pub fn with_sub_windows(window_size: Duration, max_events: u32, sub_windows: u32) -> Self {
        Self {
            ring: Mutex::new(Ring::new(window_size, sub_windows, max_events)),
            epoch: Instant::now(),
            total_events: AtomicU64::new(0),
            rejected_events: AtomicU64::new(0),
        }
    }

    /// Create a sliding window for events per second
    pub fn per_second(max_events: u32) -> Self {
        Self::new(Duration::from_secs(1), max_events)
    }

    /// Create a sliding window for events per minute
    pub fn per_minute(max_events: u32) -> Self {
        Self::new(Duration::from_secs(60), max_events)
    }

    /// Create a sliding window for events per hour
    pub fn per_hour(max_events: u32) -> Self {
        Self::new(Duration::from_secs(3600), max_events)
    }

    fn now_nanos(&self) -> u64 {
        u64::try_from(self.epoch.elapsed().as_nanos()).unwrap_or(u64::MAX)
    }

    /// Whether no event is inside the window any more: such a window is the
    /// same as a fresh one.
    pub fn is_idle(&self) -> bool {
        let now = self.now_nanos();
        let mut ring = self.ring.lock();
        let slot = ring.slot_of(now);
        ring.advance(slot);
        ring.total == 0
    }

    /// Try to record an event
    ///
    /// Returns Ok(()) if event was recorded, Err with wait time if limit exceeded.
    pub fn try_record(&self) -> Result<(), SlidingWindowExceeded> {
        self.try_record_n(1)
    }

    /// Try to record multiple events
    pub fn try_record_n(&self, count: u32) -> Result<(), SlidingWindowExceeded> {
        let now = self.now_nanos();
        let mut ring = self.ring.lock();
        let slot = ring.slot_of(now);
        ring.advance(slot);

        let current = ring.total;
        let max = u64::from(ring.max_events);
        if current + u64::from(count) > max {
            self.rejected_events
                .fetch_add(u64::from(count), Ordering::Relaxed);
            let need = current + u64::from(count) - max;
            let retry_after = if u64::from(count) > max {
                ring.window_size
            } else {
                ring.time_until_freed(need, now).unwrap_or(ring.window_size)
            };
            return Err(SlidingWindowExceeded {
                retry_after,
                current_count: u32::try_from(current).unwrap_or(u32::MAX),
                max_count: ring.max_events,
                window_size: ring.window_size,
            });
        }

        if ring.counts.is_empty() {
            ring.counts = vec![0; ring.sub_windows as usize].into_boxed_slice();
        }
        let i = (slot % u64::from(ring.sub_windows)) as usize;
        ring.counts[i] = ring.counts[i].saturating_add(count);
        ring.total += u64::from(count);
        drop(ring);

        self.total_events
            .fetch_add(u64::from(count), Ordering::Relaxed);
        Ok(())
    }

    /// Take back `count` events recorded in the current sub-window (a
    /// request recorded here that another limit then refused).
    pub fn unrecord_n(&self, count: u32) {
        let now = self.now_nanos();
        let mut ring = self.ring.lock();
        let slot = ring.slot_of(now);
        if ring.counts.is_empty() || slot != ring.head {
            return;
        }
        let i = (slot % u64::from(ring.sub_windows)) as usize;
        let taken = ring.counts[i].min(count);
        ring.counts[i] -= taken;
        ring.total -= u64::from(taken);
        drop(ring);
        self.total_events
            .fetch_sub(u64::from(taken), Ordering::Relaxed);
    }

    /// Record an event, blocking until allowed (with timeout)
    pub fn record_blocking(&self, timeout: Duration) -> Result<(), SlidingWindowExceeded> {
        let deadline = Instant::now() + timeout;

        loop {
            match self.try_record() {
                Ok(()) => return Ok(()),
                Err(exceeded) => {
                    let now = Instant::now();
                    if now >= deadline {
                        return Err(exceeded);
                    }

                    let wait = exceeded.retry_after.min(deadline - now);
                    std::thread::sleep(wait);
                }
            }
        }
    }

    /// Get current event count in window
    pub fn current_count(&self) -> u32 {
        let now = self.now_nanos();
        let mut ring = self.ring.lock();
        let slot = ring.slot_of(now);
        ring.advance(slot);
        u32::try_from(ring.total).unwrap_or(u32::MAX)
    }

    /// Get remaining capacity
    pub fn remaining_capacity(&self) -> u32 {
        self.max_events().saturating_sub(self.current_count())
    }

    /// Get window size
    pub fn window_size(&self) -> Duration {
        self.ring.lock().window_size
    }

    /// Sub-windows the window is divided into.
    pub fn sub_windows(&self) -> u32 {
        self.ring.lock().sub_windows
    }

    /// Get max events
    pub fn max_events(&self) -> u32 {
        self.ring.lock().max_events
    }

    /// Get utilization ratio (0.0 - 1.0)
    pub fn utilization(&self) -> f64 {
        let max = self.max_events();
        if max == 0 {
            return 0.0;
        }
        self.current_count() as f64 / max as f64
    }

    /// Get total events processed
    pub fn total_events(&self) -> u64 {
        self.total_events.load(Ordering::Relaxed)
    }

    /// Get total events rejected
    pub fn rejected_events(&self) -> u64 {
        self.rejected_events.load(Ordering::Relaxed)
    }

    /// Get rejection rate (0.0 - 1.0)
    pub fn rejection_rate(&self) -> f64 {
        let total = self.total_events();
        let rejected = self.rejected_events();
        let attempted = total + rejected;

        if attempted == 0 {
            0.0
        } else {
            rejected as f64 / attempted as f64
        }
    }

    /// Reset the sliding window
    pub fn reset(&self) {
        {
            let mut ring = self.ring.lock();
            ring.counts.iter_mut().for_each(|c| *c = 0);
            ring.total = 0;
        }
        self.total_events.store(0, Ordering::Relaxed);
        self.rejected_events.store(0, Ordering::Relaxed);
    }

    /// Get event rate (events per second)
    pub fn current_rate(&self) -> f64 {
        let count = self.current_count();
        count as f64 / self.window_size().as_secs_f64()
    }

    /// Estimate time until an event can be recorded
    pub fn time_until_available(&self) -> Duration {
        let now = self.now_nanos();
        let mut ring = self.ring.lock();
        let slot = ring.slot_of(now);
        ring.advance(slot);
        let max = u64::from(ring.max_events);
        if ring.total < max {
            return Duration::ZERO;
        }
        ring.time_until_freed(ring.total + 1 - max, now)
            .unwrap_or(ring.window_size)
    }

    /// Update max events (for dynamic limits). Events already in the window
    /// stay counted.
    pub fn set_max_events(&mut self, max_events: u32) {
        self.ring.lock().max_events = max_events;
    }

    /// Update window size (for dynamic limits). See [`Self::reconfigure`].
    pub fn set_window_size(&mut self, window_size: Duration) {
        let (max, subs) = {
            let ring = self.ring.lock();
            (ring.max_events, ring.sub_windows)
        };
        self.reconfigure(window_size, subs, max);
    }

    /// Apply a new window length, sub-window count and limit. A change of
    /// the sub-window layout cannot map the old counters onto the new ones:
    /// the events still in the window are then kept as if they had all
    /// happened now, so they stay counted for a whole new window (never
    /// admitting more than either limit allows).
    pub fn reconfigure(&self, window_size: Duration, sub_windows: u32, max_events: u32) {
        let now = self.now_nanos();
        let mut ring = self.ring.lock();
        let sub_windows = sub_windows.max(1);
        if ring.window_size == window_size && ring.sub_windows == sub_windows {
            ring.max_events = max_events;
            return;
        }
        let slot = ring.slot_of(now);
        ring.advance(slot);
        let carried = ring.total;
        let mut next = Ring::new(window_size, sub_windows, max_events);
        let slot = next.slot_of(now);
        next.head = slot;
        if carried > 0 {
            next.counts = vec![0; sub_windows as usize].into_boxed_slice();
            next.counts[(slot % u64::from(sub_windows)) as usize] =
                u32::try_from(carried).unwrap_or(u32::MAX);
            next.total = carried;
        }
        *ring = next;
    }
}

impl Clone for SlidingWindow {
    fn clone(&self) -> Self {
        Self {
            ring: Mutex::new(self.ring.lock().clone()),
            epoch: self.epoch,
            total_events: AtomicU64::new(self.total_events.load(Ordering::Relaxed)),
            rejected_events: AtomicU64::new(self.rejected_events.load(Ordering::Relaxed)),
        }
    }
}

/// Error returned when sliding window limit is exceeded
#[derive(Debug, Clone)]
pub struct SlidingWindowExceeded {
    /// Time until an event slot opens up
    pub retry_after: Duration,

    /// Current event count in window
    pub current_count: u32,

    /// Maximum events allowed
    pub max_count: u32,

    /// Window size
    pub window_size: Duration,
}

impl std::fmt::Display for SlidingWindowExceeded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Sliding window exceeded: {}/{} events in {:?}, retry after {}ms",
            self.current_count,
            self.max_count,
            self.window_size,
            self.retry_after.as_millis()
        )
    }
}

impl std::error::Error for SlidingWindowExceeded {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_window_creation() {
        let window = SlidingWindow::new(Duration::from_secs(60), 100);
        assert_eq!(window.window_size(), Duration::from_secs(60));
        assert_eq!(window.max_events(), 100);
        assert_eq!(window.current_count(), 0);
        assert_eq!(window.sub_windows(), DEFAULT_SUB_WINDOWS);
    }

    #[test]
    fn test_per_second() {
        let window = SlidingWindow::per_second(10);
        assert_eq!(window.window_size(), Duration::from_secs(1));
        assert_eq!(window.max_events(), 10);
    }

    #[test]
    fn test_per_minute() {
        let window = SlidingWindow::per_minute(100);
        assert_eq!(window.window_size(), Duration::from_secs(60));
        assert_eq!(window.max_events(), 100);
    }

    #[test]
    fn test_record_success() {
        let window = SlidingWindow::new(Duration::from_secs(60), 10);

        for i in 0..10 {
            assert!(window.try_record().is_ok(), "Failed on event {}", i);
        }

        assert_eq!(window.current_count(), 10);
    }

    #[test]
    fn test_record_exceeded() {
        let window = SlidingWindow::new(Duration::from_secs(60), 5);

        for _ in 0..5 {
            assert!(window.try_record().is_ok());
        }

        let result = window.try_record();
        assert!(result.is_err());

        let err = result.unwrap_err();
        assert_eq!(err.current_count, 5);
        assert_eq!(err.max_count, 5);
    }

    #[test]
    fn test_record_n() {
        let window = SlidingWindow::new(Duration::from_secs(60), 10);

        assert!(window.try_record_n(5).is_ok());
        assert_eq!(window.current_count(), 5);

        assert!(window.try_record_n(5).is_ok());
        assert_eq!(window.current_count(), 10);

        // Should fail - would exceed
        assert!(window.try_record_n(1).is_err());
    }

    #[test]
    fn test_event_expiration() {
        let window = SlidingWindow::new(Duration::from_millis(50), 5);

        // Fill window
        for _ in 0..5 {
            assert!(window.try_record().is_ok());
        }
        assert_eq!(window.current_count(), 5);

        // Should be full
        assert!(window.try_record().is_err());

        // Wait for events to expire
        std::thread::sleep(Duration::from_millis(60));

        // Should be able to record again
        assert!(window.try_record().is_ok());
        assert!(window.current_count() <= 2);
    }

    #[test]
    fn test_remaining_capacity() {
        let window = SlidingWindow::new(Duration::from_secs(60), 10);

        assert_eq!(window.remaining_capacity(), 10);

        assert!(window.try_record_n(3).is_ok());
        assert_eq!(window.remaining_capacity(), 7);

        assert!(window.try_record_n(7).is_ok());
        assert_eq!(window.remaining_capacity(), 0);
    }

    #[test]
    fn test_utilization() {
        let window = SlidingWindow::new(Duration::from_secs(60), 10);

        assert!((window.utilization() - 0.0).abs() < 0.01);

        assert!(window.try_record_n(5).is_ok());
        assert!((window.utilization() - 0.5).abs() < 0.01);

        assert!(window.try_record_n(5).is_ok());
        assert!((window.utilization() - 1.0).abs() < 0.01);
    }

    #[test]
    fn test_total_and_rejected() {
        let window = SlidingWindow::new(Duration::from_secs(60), 3);

        assert!(window.try_record().is_ok());
        assert!(window.try_record().is_ok());
        assert!(window.try_record().is_ok());
        assert!(window.try_record().is_err());
        assert!(window.try_record().is_err());

        assert_eq!(window.total_events(), 3);
        assert_eq!(window.rejected_events(), 2);
    }

    #[test]
    fn test_rejection_rate() {
        let window = SlidingWindow::new(Duration::from_secs(60), 2);

        assert!(window.try_record().is_ok());
        assert!(window.try_record().is_ok());
        assert!(window.try_record().is_err());
        assert!(window.try_record().is_err());

        assert!((window.rejection_rate() - 0.5).abs() < 0.01);
    }

    #[test]
    fn test_reset() {
        let window = SlidingWindow::new(Duration::from_secs(60), 10);

        assert!(window.try_record_n(5).is_ok());
        assert_eq!(window.current_count(), 5);

        window.reset();

        assert_eq!(window.current_count(), 0);
        assert_eq!(window.total_events(), 0);
        assert_eq!(window.rejected_events(), 0);
    }

    #[test]
    fn test_current_rate() {
        let window = SlidingWindow::new(Duration::from_secs(10), 100);

        assert!(window.try_record_n(50).is_ok());

        let rate = window.current_rate();
        assert!((rate - 5.0).abs() < 0.1);
    }

    #[test]
    fn test_time_until_available() {
        let window = SlidingWindow::new(Duration::from_millis(100), 1);

        assert_eq!(window.time_until_available(), Duration::ZERO);

        assert!(window.try_record().is_ok());

        let wait = window.time_until_available();
        assert!(wait.as_millis() > 0);
        assert!(wait.as_millis() <= 100);
    }

    #[test]
    fn test_clone() {
        let window1 = SlidingWindow::new(Duration::from_secs(60), 10);
        assert!(window1.try_record_n(5).is_ok());

        let window2 = window1.clone();
        assert_eq!(window2.current_count(), 5);
        assert_eq!(window2.max_events(), 10);
    }

    #[test]
    fn test_concurrent_access() {
        use std::sync::Arc;
        use std::thread;

        let window = Arc::new(SlidingWindow::new(Duration::from_secs(60), 100));
        let mut handles = vec![];

        for _ in 0..10 {
            let window = Arc::clone(&window);
            handles.push(thread::spawn(move || {
                for _ in 0..20 {
                    let _ = window.try_record();
                }
            }));
        }

        for handle in handles {
            handle.join().unwrap();
        }

        assert_eq!(window.current_count(), 100);
        assert_eq!(window.rejected_events(), 100);
    }

    #[test]
    fn test_record_blocking() {
        let window = SlidingWindow::new(Duration::from_millis(20), 1);

        assert!(window.try_record().is_ok());

        let result = window.record_blocking(Duration::from_millis(50));
        assert!(result.is_ok());
    }

    #[test]
    fn test_record_blocking_timeout() {
        let window = SlidingWindow::new(Duration::from_secs(60), 1);

        assert!(window.try_record().is_ok());

        let result = window.record_blocking(Duration::from_millis(10));
        assert!(result.is_err());
    }

    /// The window's memory is its sub-window counters, whatever its limit:
    /// 60 000 events of a one-minute window cost 60 counters, not 60 000
    /// timestamps, and an unused window allocates nothing.
    #[test]
    fn memory_is_one_counter_per_sub_window() {
        let window = SlidingWindow::new(Duration::from_secs(60), 60_000);
        assert!(window.ring.lock().counts.is_empty(), "nothing before use");
        for _ in 0..60_000 {
            window.try_record().unwrap();
        }
        assert!(window.try_record().is_err());
        let ring = window.ring.lock();
        assert_eq!(ring.counts.len(), DEFAULT_SUB_WINDOWS as usize);
        assert_eq!(ring.total, 60_000);
    }

    /// Events leave with their sub-window: with four sub-windows of 50 ms,
    /// an event stays counted until the window no longer covers its
    /// sub-window, and the retry time names that moment.
    #[test]
    fn events_leave_with_their_sub_window() {
        let window = SlidingWindow::with_sub_windows(Duration::from_millis(200), 2, 4);
        window.try_record().unwrap();
        std::thread::sleep(Duration::from_millis(60));
        window.try_record().unwrap();
        let refused = window.try_record().unwrap_err();
        assert_eq!(refused.current_count, 2);
        assert!(refused.retry_after <= Duration::from_millis(150));
        std::thread::sleep(refused.retry_after + Duration::from_millis(5));
        window.try_record().expect("the oldest sub-window left");
        assert_eq!(window.current_count(), 2);
    }

    /// Taking back an event frees its place at once.
    #[test]
    fn unrecord_takes_back_the_newest_events() {
        let window = SlidingWindow::new(Duration::from_secs(60), 2);
        window.try_record_n(2).unwrap();
        assert!(window.try_record().is_err());
        window.unrecord_n(1);
        assert_eq!(window.current_count(), 1);
        window.try_record().unwrap();
    }

    /// A new layout keeps the events of the window counted (strict side),
    /// and a new limit applies at once.
    #[test]
    fn reconfigure_keeps_the_events_and_applies_the_limit() {
        let mut window = SlidingWindow::new(Duration::from_secs(60), 10);
        window.try_record_n(4).unwrap();
        window.reconfigure(Duration::from_secs(30), 10, 5);
        assert_eq!(window.window_size(), Duration::from_secs(30));
        assert_eq!(window.sub_windows(), 10);
        assert_eq!(window.current_count(), 4);
        window.try_record().unwrap();
        assert!(window.try_record().is_err(), "the new limit of 5 applies");
        window.set_max_events(7);
        window.try_record_n(2).unwrap();
    }
}
