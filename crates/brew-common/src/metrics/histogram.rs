//! Two-significant-digit HDR layout adapted from BrewDB at 63db6a1a.
//! The first 256 values have exact slots. Each subsequent power of two
//! contributes 128 slots of twice the previous width.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};

use crate::{BrewError, BrewResult};

const HALF: u64 = 128;
const SHIFT: u32 = HALF.trailing_zeros();

fn slot(value: u64) -> usize {
    let bucket = u64::from(63 - (value | (HALF * 2 - 1)).leading_zeros() - SHIFT);
    (bucket * HALF + (value >> bucket)) as usize
}

fn lowest(index: usize) -> u64 {
    let index = index as u64;
    let bucket = (index / HALF).saturating_sub(1);
    (index - bucket * HALF) << bucket
}

fn highest(index: usize) -> u64 {
    let bucket = (index as u64 / HALF).saturating_sub(1);
    lowest(index) | ((1 << bucket) - 1)
}

#[derive(Debug)]
struct Shared {
    limit: u64,
    counts: Box<[AtomicU64]>,
    min: AtomicU64,
    max: AtomicU64,
    clamped: AtomicU64,
    // The low word's fetch_add determines which writer carries into high.
    sum_low: AtomicU64,
    sum_high: AtomicU64,
    overflowed: AtomicBool,
}

/// Cloneable, shared histogram of unsigned values in the caller's unit.
/// Recording never allocates or acquires a lock. Use a snapshot for reporting.
#[derive(Clone, Debug)]
pub struct Histogram(Arc<Shared>);

impl Histogram {
    /// Inclusive limit. A zero limit keeps only zero. Even u64::MAX uses
    /// at most 7,424 slots, allocated once here.
    pub fn new(limit: u64) -> Self {
        let len = (slot(limit) + 1).max(256).next_multiple_of(HALF as usize);
        Self(Arc::new(Shared {
            limit,
            counts: (0..len).map(|_| AtomicU64::new(0)).collect(),
            min: AtomicU64::new(u64::MAX),
            max: AtomicU64::new(0),
            clamped: AtomicU64::new(0),
            sum_low: AtomicU64::new(0),
            sum_high: AtomicU64::new(0),
            overflowed: AtomicBool::new(false),
        }))
    }

    pub fn limit(&self) -> u64 {
        self.0.limit
    }

    pub fn record(&self, value: u64) {
        self.record_n(value, 1);
    }

    /// Record n copies. All statistics use the clipped value. Values above
    /// the limit also increment the clamped sample count.
    pub fn record_n(&self, value: u64, n: u64) {
        if n == 0 {
            return;
        }
        let h = &self.0;
        let value = if value > h.limit {
            add(&h.clamped, n, &h.overflowed);
            h.limit
        } else {
            value
        };
        if value < h.min.load(Relaxed) {
            h.min.fetch_min(value, Relaxed);
        }
        if value > h.max.load(Relaxed) {
            h.max.fetch_max(value, Relaxed);
        }
        let delta = u128::from(value) * u128::from(n);
        let low = delta as u64;
        let prev = h.sum_low.fetch_add(low, Relaxed);
        let high = (delta >> 64) as u64 + u64::from(prev > u64::MAX - low);
        if high != 0 {
            add(&h.sum_high, high, &h.overflowed);
        }
        add(&h.counts[slot(value)], n, &h.overflowed);
    }

    /// Relaxed reads across cells. While recording, extrema, clamping and the
    /// two sum words can reflect different instants. Count always comes from
    /// the copied buckets. After joining writers all statistics are exact
    /// within their representation, except for HDR quantization of quantiles.
    pub fn snapshot(&self) -> HistogramSnapshot {
        let h = &self.0;
        let counts: Box<[u64]> = h.counts.iter().map(|c| c.load(Relaxed)).collect();
        let total: u128 = counts.iter().map(|&n| u128::from(n)).sum();
        let overflowed = h.overflowed.load(Relaxed) || total > u128::from(u64::MAX);
        let sum =
            (u128::from(h.sum_high.load(Relaxed)) << 64) | u128::from(h.sum_low.load(Relaxed));
        HistogramSnapshot {
            limit: h.limit,
            counts,
            total: total.min(u128::from(u64::MAX)) as u64,
            min: h.min.load(Relaxed),
            max: h.max.load(Relaxed),
            clamped: h.clamped.load(Relaxed),
            sum,
            overflowed,
        }
    }
}

fn add(cell: &AtomicU64, delta: u64, overflowed: &AtomicBool) {
    let old = cell
        .fetch_update(Relaxed, Relaxed, |v| Some(v.saturating_add(delta)))
        .unwrap();
    if old > u64::MAX - delta {
        overflowed.store(true, Relaxed);
    }
}

/// A detached distribution. Counts saturate at u64::MAX. When overflowed,
/// sum saturates to u128::MAX and mean and ranks are no longer meaningful.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistogramSnapshot {
    limit: u64,
    counts: Box<[u64]>,
    total: u64,
    min: u64,
    max: u64,
    clamped: u64,
    sum: u128,
    overflowed: bool,
}

impl HistogramSnapshot {
    pub fn limit(&self) -> u64 {
        self.limit
    }
    pub fn count(&self) -> u64 {
        self.total
    }
    pub fn clamped(&self) -> u64 {
        self.clamped
    }
    pub fn overflowed(&self) -> bool {
        self.overflowed
    }
    pub fn min(&self) -> u64 {
        if self.total == 0 { 0 } else { self.min }
    }
    pub fn max(&self) -> u64 {
        if self.total == 0 { 0 } else { self.max }
    }
    pub fn sum(&self) -> u128 {
        if self.overflowed { u128::MAX } else { self.sum }
    }

    pub fn mean(&self) -> f64 {
        if self.total == 0 {
            0.0
        } else {
            self.sum() as f64 / self.total as f64
        }
    }

    /// Nearest rank, reported at the slot's inclusive upper edge capped at
    /// the observed maximum. Empty input returns zero. NaN selects the minimum.
    pub fn quantile(&self, q: f64) -> u64 {
        if self.total == 0 || q.is_nan() || q <= 0.0 {
            return self.min();
        }
        if q >= 1.0 {
            return self.max();
        }
        let wanted = ((q * self.total as f64).ceil() as u64).clamp(1, self.total);
        let mut seen = 0u64;
        for (index, &count) in self.counts.iter().enumerate() {
            seen = seen.saturating_add(count);
            if seen >= wanted {
                return highest(index).min(self.max).max(self.min);
            }
        }
        self.max()
    }

    /// Nonempty slots in ascending order as (low, high, count). Both ends
    /// are inclusive. Counts are per slot, not cumulative.
    pub fn buckets(&self) -> impl Iterator<Item = (u64, u64, u64)> + '_ {
        self.counts
            .iter()
            .enumerate()
            .filter(|(_, count)| **count > 0)
            .map(|(index, &count)| (lowest(index), highest(index).min(self.limit), count))
    }

    /// Add another independent sample set. Different clipping limits are
    /// incompatible, even when they happen to allocate the same slot count.
    pub fn merge(&mut self, other: &Self) -> BrewResult<()> {
        if self.limit != other.limit {
            return Err(BrewError::invalid_input("incompatible histogram limits"));
        }
        self.overflowed |= other.overflowed || self.total.checked_add(other.total).is_none();
        self.total = self.total.saturating_add(other.total);
        self.clamped = self.clamped.saturating_add(other.clamped);
        self.sum = self.sum.saturating_add(other.sum);
        self.min = self.min.min(other.min);
        self.max = self.max.max(other.max);
        for (a, &b) in self.counts.iter_mut().zip(&other.counts) {
            *a = a.saturating_add(b);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{Histogram, highest, lowest, slot};

    const LIMIT: u64 = 100_000_000_000;

    #[test]
    fn layout_tiles_the_entire_unsigned_domain() {
        assert_eq!(Histogram::new(LIMIT).0.counts.len(), 3968);
        assert_eq!(Histogram::new(u64::MAX).0.counts.len(), 7424);
        for index in 0..=slot(u64::MAX) {
            let lo = lowest(index);
            let hi = highest(index);
            assert_eq!(slot(lo), index);
            assert_eq!(slot(hi), index);
            if index > 0 {
                assert_eq!(lo, highest(index - 1) + 1);
            }
            if lo < 256 {
                assert_eq!(lo, hi);
            }
            assert!((hi - lo) * 100 <= lo);
        }
        assert_eq!(highest(slot(u64::MAX)), u64::MAX);
    }

    #[test]
    fn empty_clipped_and_weighted_samples() {
        let h = Histogram::new(LIMIT);
        h.record_n(u64::MAX, 0);
        let empty = h.snapshot();
        assert_eq!((empty.min(), empty.max(), empty.quantile(0.99)), (0, 0, 0));
        assert_eq!(empty.mean(), 0.0);
        assert_eq!(empty.buckets().count(), 0);
        h.record(5);
        h.record_n(7 * LIMIT, 3);
        let s = h.snapshot();
        assert_eq!(s.count(), 4);
        assert_eq!(s.clamped(), 3);
        assert_eq!(s.sum(), 5 + 3 * LIMIT as u128);
        assert_eq!(s.quantile(0.99), LIMIT);
        assert_eq!(s.quantile(f64::NAN), 5);
        assert_eq!(s.buckets().last().unwrap().1, LIMIT);
        assert_eq!(empty.count(), 0);
        let zero = Histogram::new(0);
        zero.record(1);
        zero.record(0);
        let s = zero.snapshot();
        assert_eq!(s.buckets().collect::<Vec<_>>(), [(0, 0, 2)]);
        assert_eq!(s.clamped(), 1);
    }

    #[test]
    fn quantiles_and_merge_match_a_single_writer() {
        let a = Histogram::new(LIMIT);
        let b = Histogram::new(LIMIT);
        let both = Histogram::new(LIMIT);
        for v in 1..=100_000 {
            both.record(v * 1000);
            if v % 3 == 0 {
                a.record(v * 1000);
            } else {
                b.record(v * 1000);
            }
        }
        let mut s = a.snapshot();
        s.merge(&b.snapshot()).unwrap();
        assert_eq!(s, both.snapshot());
        assert!(s.merge(&Histogram::new(LIMIT - 1).snapshot()).is_err());
        assert_eq!(s, both.snapshot());
        for (q, exact) in [
            (0.5, 50_000_000),
            (0.9, 90_000_000),
            (0.99, 99_000_000),
            (0.999, 99_900_000),
        ] {
            assert!((exact..=exact + exact / 100).contains(&s.quantile(q)));
        }
        assert_eq!((s.quantile(0.0), s.quantile(1.0)), (1000, 100_000_000));
        assert_eq!(s.mean(), 50_000_500.0);
    }

    #[test]
    fn weighted_sum_and_count_do_not_wrap() {
        let h = Histogram::new(u64::MAX);
        h.record_n(u64::MAX, u64::MAX - 1);
        h.record(u64::MAX);
        let mut s = h.snapshot();
        assert_eq!(s.sum(), u128::from(u64::MAX).pow(2));
        assert!(!s.overflowed());
        assert_eq!(s.quantile(1.0), u64::MAX);
        s.merge(&s.clone()).unwrap();
        assert!(s.overflowed());
        assert_eq!(s.count(), u64::MAX);
        h.record(0);
        assert!(h.snapshot().overflowed());
        h.record(u64::MAX);
        let s = h.snapshot();
        assert_eq!(s.buckets().last().unwrap().2, u64::MAX);
        assert_eq!(s.sum(), u128::MAX);
    }

    #[test]
    fn concurrent_samples_count_their_own_buckets() {
        let h = Histogram::new(u64::MAX);
        std::thread::scope(|scope| {
            for i in 0..8 {
                let h = h.clone();
                scope.spawn(move || {
                    for _ in 0..10000 {
                        h.record_n(u64::MAX - i, 2);
                    }
                });
            }
            for _ in 0..64 {
                let s = h.snapshot();
                assert_eq!(s.count(), s.buckets().map(|b| b.2).sum::<u64>());
            }
        });
        let s = h.snapshot();
        assert_eq!(s.count(), 160_000);
        assert_eq!(s.sum(), (8 * u128::from(u64::MAX) - 28) * 20_000);
        assert_eq!((s.min(), s.max()), (u64::MAX - 7, u64::MAX));
    }
}
