//! Lock-free TinyLFU frequency sketch and Doorkeeper admission filter (`PX-P08` / `C-09`).
//!
//! Tracks approximate access frequencies with a 4-row 4-bit Count-Min Sketch
//! fronted by a 1-bit Doorkeeper filter, all stored in flat `AtomicU64` arrays
//! with periodic halving on window overflow so workloads shift cleanly without
//! blocking cache readers or writers.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

const ROWS: usize = 4;
const COUNTERS_PER_WORD: usize = 16; // 16 x 4-bit counters per u64
const HALVE_MASK: u64 = 0x7777_7777_7777_7777;

const ROW_SEEDS: [u64; ROWS] = [
    0x9E37_79B9_7F4A_7C15,
    0xBF58_476D_1CE4_E5B9,
    0x94D0_49BB_1331_11EB,
    0x517C_C1B7_2722_0A95,
];

/// Lock-free TinyLFU frequency estimator backed by a 4-bit Count-Min Sketch
/// and 1-bit Doorkeeper.
#[derive(Debug)]
pub struct TinyLfuSketch {
    /// Width per row in 4-bit counters (always a power of two >= 256 and a multiple of 64).
    width: usize,
    words_per_row: usize,
    table: Box<[AtomicU64]>,
    doorkeeper: Box<[AtomicU64]>,
    accesses: AtomicUsize,
    sample_window: usize,
    halving: AtomicBool,
}

impl TinyLfuSketch {
    /// Build a sketch whose 4 rows together hold at least `counters` 4-bit slots.
    pub fn new(counters: usize) -> Self {
        let per_row = (counters / ROWS).max(256).next_power_of_two();
        let words_per_row = per_row / COUNTERS_PER_WORD;
        let dk_words = per_row / 64;
        let table = (0..ROWS * words_per_row)
            .map(|_| AtomicU64::new(0))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        let doorkeeper = (0..dk_words)
            .map(|_| AtomicU64::new(0))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            width: per_row,
            words_per_row,
            table,
            doorkeeper,
            accesses: AtomicUsize::new(0),
            sample_window: per_row.saturating_mul(8),
            halving: AtomicBool::new(false),
        }
    }

    #[inline]
    fn bucket(&self, hash: u64, row: usize) -> usize {
        let mixed = mix64(hash ^ ROW_SEEDS[row]);
        (mixed as usize) & (self.width - 1)
    }

    #[inline]
    fn row_read(&self, hash: u64, row: usize) -> u8 {
        let idx = self.bucket(hash, row);
        let word_idx = row * self.words_per_row + (idx >> 4);
        let shift = (idx & 15) * 4;
        ((self.table[word_idx].load(Ordering::Relaxed) >> shift) & 0xF) as u8
    }

    #[inline]
    fn row_increment(&self, hash: u64, row: usize) {
        let idx = self.bucket(hash, row);
        let word_idx = row * self.words_per_row + (idx >> 4);
        let shift = (idx & 15) * 4;
        let mask = 0xFu64 << shift;
        let slot = &self.table[word_idx];
        let mut cur_word = slot.load(Ordering::Relaxed);
        loop {
            let cur = (cur_word >> shift) & 0xF;
            if cur >= 0xF {
                break;
            }
            let next = (cur_word & !mask) | ((cur + 1) << shift);
            match slot.compare_exchange_weak(cur_word, next, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => break,
                Err(actual) => cur_word = actual,
            }
        }
    }

    #[inline]
    fn doorkeeper_contains(&self, hash: u64) -> bool {
        let idx = (mix64(hash) as usize) & (self.width - 1);
        let word = idx >> 6;
        let bit = 1u64 << (idx & 63);
        (self.doorkeeper[word].load(Ordering::Relaxed) & bit) != 0
    }

    #[inline]
    fn doorkeeper_insert(&self, hash: u64) -> bool {
        let idx = (mix64(hash) as usize) & (self.width - 1);
        let word = idx >> 6;
        let bit = 1u64 << (idx & 63);
        let prev = self.doorkeeper[word].fetch_or(bit, Ordering::Relaxed);
        (prev & bit) == 0
    }

    /// Record one access for `hash`. First sightings set only the Doorkeeper bit;
    /// subsequent sightings increment all 4 CMS counters (saturating at 15).
    pub fn record(&self, hash: u64) {
        if self.doorkeeper_insert(hash) {
            self.maybe_halve();
            return;
        }
        for row in 0..ROWS {
            self.row_increment(hash, row);
        }
        self.maybe_halve();
    }

    /// Estimated frequency (`0..=16`, capped cleanly).
    pub fn estimate(&self, hash: u64) -> u8 {
        let mut min_count = u8::MAX;
        for row in 0..ROWS {
            min_count = min_count.min(self.row_read(hash, row));
        }
        let dk = u8::from(self.doorkeeper_contains(hash));
        min_count.saturating_add(dk)
    }

    /// Whether `candidate` should be admitted over `victim` (`true` when `candidate`
    /// is at least as frequent as `victim`, or when no victim is supplied).
    pub fn admit(&self, candidate: u64, victim: Option<u64>) -> bool {
        match victim {
            None => true,
            Some(v) => self.estimate(candidate) >= self.estimate(v),
        }
    }

    fn maybe_halve(&self) {
        let count = self
            .accesses
            .fetch_add(1, Ordering::Relaxed)
            .wrapping_add(1);
        if count < self.sample_window {
            return;
        }
        if self
            .halving
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
            .is_err()
        {
            return;
        }
        self.accesses.store(0, Ordering::Relaxed);
        for word in &self.table {
            let mut cur = word.load(Ordering::Relaxed);
            loop {
                let next = (cur >> 1) & HALVE_MASK;
                match word.compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed) {
                    Ok(_) => break,
                    Err(actual) => cur = actual,
                }
            }
        }
        for word in &self.doorkeeper {
            word.store(0, Ordering::Relaxed);
        }
        self.halving.store(false, Ordering::Release);
    }
}

#[inline]
fn mix64(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn doorkeeper_filters_one_hit_wonders_and_admits_hot_keys() {
        let sketch = TinyLfuSketch::new(1024);
        let hot = 0x1111_2222_3333_4444u64;
        let victim = 0x9999_8888_7777_6666u64;
        let cold = 0x5555_6666_7777_8888u64;

        for _ in 0..8 {
            sketch.record(hot);
        }
        for _ in 0..4 {
            sketch.record(victim);
        }
        sketch.record(cold);

        assert!(sketch.estimate(hot) >= 7);
        assert!(sketch.estimate(victim) >= 3);
        assert_eq!(sketch.estimate(cold), 1);

        assert!(sketch.admit(hot, Some(victim)));
        assert!(!sketch.admit(cold, Some(victim)));
        assert!(sketch.admit(cold, None));
    }

    #[test]
    fn periodic_halving_decays_counts_over_window() {
        let sketch = TinyLfuSketch::new(1024);
        let hot = 0xABCD_EF01_2345_6789u64;
        for _ in 0..16 {
            sketch.record(hot);
        }
        let before = sketch.estimate(hot);
        assert!(before >= 12);

        // Drive past `sample_window = 2048` on unrelated keys so `hot` decays.
        for i in 1..=2100u64 {
            sketch.record(i.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        }
        let after = sketch.estimate(hot);
        assert!(after < before, "expected decay from {before}, got {after}");
    }
}
