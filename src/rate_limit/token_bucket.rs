//! Token Bucket Rate Limiter
//!
//! Implements the token bucket algorithm for rate limiting.
//! Allows burst traffic while enforcing sustained rate limits.

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

/// Fixed-point scale of the token count: a bucket counts thousandths of a
/// token, so a request may be charged a fraction of one (a high-priority
/// request is charged less than a normal one).
pub const MILLI: u64 = 1000;

/// Token bucket rate limiter
///
/// The token bucket allows for burst traffic up to the bucket capacity,
/// while enforcing a sustained rate over time. Capacity and rate can be
/// changed while the bucket is in use ([`TokenBucket::reconfigure`]).
#[derive(Debug)]
pub struct TokenBucket {
    /// Maximum tokens (burst capacity)
    capacity: AtomicU32,

    /// Current token count (stored as fixed-point: tokens * [`MILLI`])
    tokens: AtomicU64,

    /// Refill rate (tokens per second), the bits of an `f64`.
    refill_rate: AtomicU64,

    /// Last refill timestamp (nanoseconds since epoch)
    last_refill: AtomicU64,

    /// Epoch for time calculations
    epoch: Instant,

    /// Lock for atomic operations across multiple fields
    refill_lock: Mutex<()>,
}

impl TokenBucket {
    /// Create a new token bucket
    ///
    /// # Arguments
    /// * `capacity` - Maximum tokens (burst capacity)
    /// * `refill_rate` - Tokens added per second
    pub fn new(capacity: u32, refill_rate: f64) -> Self {
        let epoch = Instant::now();
        Self {
            capacity: AtomicU32::new(capacity),
            tokens: AtomicU64::new(u64::from(capacity) * MILLI), // Start full
            refill_rate: AtomicU64::new(refill_rate.to_bits()),
            last_refill: AtomicU64::new(0),
            epoch,
            refill_lock: Mutex::new(()),
        }
    }

    /// Create a token bucket from QPS configuration
    pub fn from_qps(qps: u32, burst: u32) -> Self {
        Self::new(burst, qps as f64)
    }

    /// Try to acquire tokens
    ///
    /// Returns Ok(()) if tokens were acquired, Err with retry info if not.
    pub fn try_acquire(&self, tokens: u32) -> Result<(), TokenBucketExceeded> {
        self.try_acquire_milli(u64::from(tokens) * MILLI)
    }

    /// Try to acquire `milli` thousandths of a token.
    pub fn try_acquire_milli(&self, milli: u64) -> Result<(), TokenBucketExceeded> {
        self.refill();

        let mut current = self.tokens.load(Ordering::Acquire);

        loop {
            if current >= milli {
                match self.tokens.compare_exchange_weak(
                    current,
                    current - milli,
                    Ordering::Release,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => return Ok(()),
                    Err(updated) => current = updated,
                }
            } else {
                return Err(TokenBucketExceeded {
                    retry_after: self.time_until_available_milli(milli),
                    current_tokens: (current / MILLI) as u32,
                    requested_tokens: u32::try_from(milli.div_ceil(MILLI)).unwrap_or(u32::MAX),
                });
            }
        }
    }

    /// Acquire tokens, blocking until available (with timeout)
    pub fn acquire_blocking(
        &self,
        tokens: u32,
        timeout: Duration,
    ) -> Result<(), TokenBucketExceeded> {
        let deadline = Instant::now() + timeout;

        loop {
            match self.try_acquire(tokens) {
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

    /// Return tokens to the bucket (e.g., if operation was cancelled)
    pub fn return_tokens(&self, tokens: u32) {
        self.return_milli(u64::from(tokens) * MILLI);
    }

    /// Return `milli` thousandths of a token (never above the capacity).
    pub fn return_milli(&self, milli: u64) {
        let max = u64::from(self.capacity()) * MILLI;

        let mut current = self.tokens.load(Ordering::Acquire);
        loop {
            let new_value = (current + milli).min(max);
            match self.tokens.compare_exchange_weak(
                current,
                new_value,
                Ordering::Release,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(updated) => current = updated,
            }
        }
    }

    fn now_nanos(&self) -> u64 {
        u64::try_from(self.epoch.elapsed().as_nanos()).unwrap_or(u64::MAX)
    }

    /// Refill tokens based on elapsed time
    fn refill(&self) {
        let _lock = self.refill_lock.lock();
        self.refill_locked();
    }

    /// [`Self::refill`] with `refill_lock` held.
    fn refill_locked(&self) {
        let now_nanos = self.now_nanos();
        let last = self.last_refill.load(Ordering::Acquire);

        if now_nanos <= last {
            return;
        }

        let elapsed_secs = (now_nanos - last) as f64 / 1_000_000_000.0;
        let new_tokens = (elapsed_secs * self.refill_rate() * MILLI as f64) as u64;

        if new_tokens > 0 {
            let max = u64::from(self.capacity()) * MILLI;

            // Add the refill with a compare-exchange loop, never a plain
            // store: `refill_lock` serializes refills against each other, but
            // it does NOT exclude a concurrent `try_acquire` decrement. A
            // load/store read-modify-write here would silently overwrite any
            // decrement that landed in between, handing back tokens that were
            // already spent and letting the bucket admit more than its
            // configured rate.
            let mut current = self.tokens.load(Ordering::Acquire);
            loop {
                let updated = (current + new_tokens).min(max);
                match self.tokens.compare_exchange_weak(
                    current,
                    updated,
                    Ordering::Release,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => break,
                    Err(observed) => current = observed,
                }
            }

            self.last_refill.store(now_nanos, Ordering::Release);
        }
    }

    /// Calculate time until `milli` thousandths of a token are available
    fn time_until_available_milli(&self, milli: u64) -> Duration {
        let current = self.tokens.load(Ordering::Relaxed);
        let needed = milli.saturating_sub(current);

        if needed == 0 {
            return Duration::ZERO;
        }
        let rate = self.refill_rate();
        if rate <= 0.0 || !rate.is_finite() {
            return Duration::MAX;
        }
        Duration::from_secs_f64(needed as f64 / MILLI as f64 / rate)
    }

    /// Get current token count
    pub fn current_tokens(&self) -> u32 {
        self.refill();
        (self.tokens.load(Ordering::Relaxed) / MILLI) as u32
    }

    /// Current token count in thousandths of a token.
    pub fn current_milli(&self) -> u64 {
        self.refill();
        self.tokens.load(Ordering::Relaxed)
    }

    /// Get capacity
    pub fn capacity(&self) -> u32 {
        self.capacity.load(Ordering::Relaxed)
    }

    /// Get refill rate (tokens per second)
    pub fn refill_rate(&self) -> f64 {
        f64::from_bits(self.refill_rate.load(Ordering::Relaxed))
    }

    /// Check if bucket is empty
    pub fn is_empty(&self) -> bool {
        self.current_tokens() == 0
    }

    /// Check if bucket is full
    pub fn is_full(&self) -> bool {
        self.current_milli() >= u64::from(self.capacity()) * MILLI
    }

    /// Get fill percentage (0.0 - 1.0)
    pub fn fill_ratio(&self) -> f64 {
        let capacity = self.capacity();
        if capacity == 0 {
            return 0.0;
        }
        self.current_tokens() as f64 / capacity as f64
    }

    /// Reset bucket to full capacity
    pub fn reset(&self) {
        self.tokens
            .store(u64::from(self.capacity()) * MILLI, Ordering::Release);
        self.last_refill.store(self.now_nanos(), Ordering::Release);
    }

    /// Apply a new capacity and refill rate to a bucket in use. Tokens
    /// accrued so far are credited at the old rate first; tokens above a
    /// lowered capacity are dropped, and a raised capacity fills up at the
    /// new rate (no tokens are handed out by the change itself).
    pub fn reconfigure(&self, capacity: u32, refill_rate: f64) {
        let _lock = self.refill_lock.lock();
        self.refill_locked();
        self.refill_rate
            .store(refill_rate.to_bits(), Ordering::Relaxed);
        self.capacity.store(capacity, Ordering::Relaxed);
        let max = u64::from(capacity) * MILLI;
        let mut current = self.tokens.load(Ordering::Acquire);
        while current > max {
            match self.tokens.compare_exchange_weak(
                current,
                max,
                Ordering::Release,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(observed) => current = observed,
            }
        }
    }

    /// Update capacity (for dynamic limits)
    pub fn set_capacity(&mut self, capacity: u32) {
        self.reconfigure(capacity, self.refill_rate());
    }

    /// Update refill rate (for dynamic limits)
    pub fn set_refill_rate(&mut self, rate: f64) {
        self.reconfigure(self.capacity(), rate);
    }
}

impl Clone for TokenBucket {
    fn clone(&self) -> Self {
        Self {
            capacity: AtomicU32::new(self.capacity()),
            tokens: AtomicU64::new(self.tokens.load(Ordering::Relaxed)),
            refill_rate: AtomicU64::new(self.refill_rate.load(Ordering::Relaxed)),
            last_refill: AtomicU64::new(self.last_refill.load(Ordering::Relaxed)),
            epoch: self.epoch,
            refill_lock: Mutex::new(()),
        }
    }
}

/// Error returned when token bucket is exceeded
#[derive(Debug, Clone)]
pub struct TokenBucketExceeded {
    /// Time until requested tokens are available
    pub retry_after: Duration,

    /// Current tokens in bucket
    pub current_tokens: u32,

    /// Tokens that were requested
    pub requested_tokens: u32,
}

impl std::fmt::Display for TokenBucketExceeded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Token bucket exceeded: {} available, {} requested, retry after {}ms",
            self.current_tokens,
            self.requested_tokens,
            self.retry_after.as_millis()
        )
    }
}

impl std::error::Error for TokenBucketExceeded {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_bucket_creation() {
        let bucket = TokenBucket::new(100, 10.0);
        assert_eq!(bucket.capacity(), 100);
        assert_eq!(bucket.current_tokens(), 100);
        assert!(bucket.is_full());
    }

    #[test]
    fn test_from_qps() {
        let bucket = TokenBucket::from_qps(100, 200);
        assert_eq!(bucket.capacity(), 200);
        assert_eq!(bucket.refill_rate(), 100.0);
    }

    #[test]
    fn test_acquire_success() {
        let bucket = TokenBucket::new(100, 10.0);

        assert!(bucket.try_acquire(50).is_ok());
        assert_eq!(bucket.current_tokens(), 50);

        assert!(bucket.try_acquire(50).is_ok());
        assert_eq!(bucket.current_tokens(), 0);
    }

    #[test]
    fn test_acquire_failure() {
        let bucket = TokenBucket::new(10, 1.0);

        // Acquire all tokens
        assert!(bucket.try_acquire(10).is_ok());

        // Should fail now
        let result = bucket.try_acquire(1);
        assert!(result.is_err());

        let err = result.unwrap_err();
        assert_eq!(err.current_tokens, 0);
        assert_eq!(err.requested_tokens, 1);
    }

    #[test]
    fn test_refill() {
        let bucket = TokenBucket::new(100, 100.0); // 100 tokens/sec

        // Drain bucket
        assert!(bucket.try_acquire(100).is_ok());
        assert_eq!(bucket.current_tokens(), 0);

        // Wait for refill
        std::thread::sleep(Duration::from_millis(50));

        // Should have some tokens now (approximately 5)
        let tokens = bucket.current_tokens();
        assert!(tokens > 0);
        assert!(tokens <= 10); // Allow some variance
    }

    #[test]
    fn test_return_tokens() {
        let bucket = TokenBucket::new(100, 10.0);

        assert!(bucket.try_acquire(50).is_ok());
        assert_eq!(bucket.current_tokens(), 50);

        bucket.return_tokens(30);
        assert_eq!(bucket.current_tokens(), 80);

        // Returning more than capacity should cap at capacity
        bucket.return_tokens(50);
        assert_eq!(bucket.current_tokens(), 100);
    }

    #[test]
    fn test_reset() {
        let bucket = TokenBucket::new(100, 10.0);

        assert!(bucket.try_acquire(100).is_ok());
        assert!(bucket.is_empty());

        bucket.reset();
        assert!(bucket.is_full());
    }

    #[test]
    fn test_fill_ratio() {
        let bucket = TokenBucket::new(100, 10.0);

        assert!((bucket.fill_ratio() - 1.0).abs() < 0.01);

        assert!(bucket.try_acquire(50).is_ok());
        assert!((bucket.fill_ratio() - 0.5).abs() < 0.01);

        assert!(bucket.try_acquire(50).is_ok());
        assert!((bucket.fill_ratio() - 0.0).abs() < 0.01);
    }

    #[test]
    fn test_time_until_available() {
        let bucket = TokenBucket::new(100, 10.0); // 10 tokens/sec

        // Drain bucket
        assert!(bucket.try_acquire(100).is_ok());

        // Try to get 10 tokens - should need ~1 second
        let result = bucket.try_acquire(10);
        assert!(result.is_err());

        let err = result.unwrap_err();
        // Should be approximately 1 second (within 100ms tolerance)
        assert!(err.retry_after.as_millis() >= 900);
        assert!(err.retry_after.as_millis() <= 1100);
    }

    #[test]
    fn test_acquire_blocking() {
        let bucket = TokenBucket::new(10, 100.0); // 100 tokens/sec

        // Drain bucket
        assert!(bucket.try_acquire(10).is_ok());

        // Should succeed within timeout
        let result = bucket.acquire_blocking(5, Duration::from_millis(100));
        assert!(result.is_ok());
    }

    #[test]
    fn test_acquire_blocking_timeout() {
        let bucket = TokenBucket::new(10, 1.0); // 1 token/sec

        // Drain bucket
        assert!(bucket.try_acquire(10).is_ok());

        // Should timeout (need 10 seconds, only wait 10ms)
        let result = bucket.acquire_blocking(10, Duration::from_millis(10));
        assert!(result.is_err());
    }

    #[test]
    fn test_concurrent_access() {
        use std::sync::Arc;
        use std::thread;

        let bucket = Arc::new(TokenBucket::new(1000, 1000.0));
        let mut handles = vec![];

        // Spawn 10 threads, each trying to acquire 50 tokens
        for _ in 0..10 {
            let bucket = Arc::clone(&bucket);
            handles.push(thread::spawn(move || {
                for _ in 0..10 {
                    let _ = bucket.try_acquire(5);
                }
            }));
        }

        for handle in handles {
            handle.join().unwrap();
        }

        // Tokens should be reduced (exact value depends on timing)
        assert!(bucket.current_tokens() < 1000);
    }

    /// Regression test for the O4 review finding: `refill` must fold new
    /// tokens in with a compare-exchange loop, not a load/store.
    #[test]
    fn test_concurrent_acquire_never_exceeds_capacity_plus_refill() {
        use std::sync::Arc;
        use std::thread;

        const THREADS: usize = 8;
        const CAPACITY: u32 = 100_000;
        const REFILL_PER_SEC: f64 = 10.0;
        let test_duration = Duration::from_millis(200);

        let start = Instant::now();
        let bucket = Arc::new(TokenBucket::new(CAPACITY, REFILL_PER_SEC));
        let granted = Arc::new(AtomicU64::new(0));

        let mut handles = Vec::with_capacity(THREADS);
        for _ in 0..THREADS {
            let bucket = Arc::clone(&bucket);
            let granted = Arc::clone(&granted);
            handles.push(thread::spawn(move || {
                while start.elapsed() < test_duration {
                    if bucket.try_acquire(1).is_ok() {
                        granted.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }));
        }
        for handle in handles {
            handle.join().unwrap();
        }

        let elapsed = start.elapsed();
        let max_refill = (elapsed.as_secs_f64() * REFILL_PER_SEC).ceil() as u64;
        let bound = CAPACITY as u64 + max_refill;
        let total = granted.load(Ordering::Relaxed);

        assert!(
            total <= bound,
            "granted {total} tokens from a bucket with capacity {CAPACITY} refilling at \
             {REFILL_PER_SEC}/s over {elapsed:?} (hard bound {bound}) — refill is losing \
             concurrent decrements and manufacturing tokens"
        );
    }

    #[test]
    fn test_clone() {
        let bucket1 = TokenBucket::new(100, 10.0);
        assert!(bucket1.try_acquire(50).is_ok());

        let bucket2 = bucket1.clone();
        assert_eq!(bucket2.capacity(), 100);
        assert_eq!(bucket2.current_tokens(), 50);
    }

    /// A live bucket takes a new rate and capacity: a lowered capacity
    /// drops the tokens above it, a raised rate refills faster.
    #[test]
    fn reconfigure_resizes_a_bucket_in_use() {
        let mut bucket = TokenBucket::new(100, 1.0);
        assert!(bucket.try_acquire(10).is_ok());
        bucket.reconfigure(20, 100.0);
        assert_eq!(bucket.capacity(), 20);
        assert_eq!(bucket.current_tokens(), 20, "clamped to the new capacity");
        assert!(bucket.try_acquire(20).is_ok());
        assert!(bucket.try_acquire(1).is_err());
        std::thread::sleep(Duration::from_millis(50));
        assert!(bucket.current_tokens() >= 3, "refills at the new rate");
        bucket.set_capacity(5);
        assert_eq!(bucket.current_tokens(), 5);
        bucket.set_refill_rate(2.0);
        assert_eq!(bucket.refill_rate(), 2.0);
    }

    /// Fractions of a token: four quarter-token requests spend one token.
    #[test]
    fn milli_tokens_charge_fractions() {
        let bucket = TokenBucket::new(1, 0.001);
        for _ in 0..4 {
            assert!(bucket.try_acquire_milli(250).is_ok());
        }
        let refused = bucket.try_acquire_milli(250).unwrap_err();
        assert_eq!(refused.requested_tokens, 1);
        assert!(refused.retry_after > Duration::from_secs(1));
        bucket.return_milli(500);
        assert_eq!(bucket.current_milli() / 250, 2);
    }
}
