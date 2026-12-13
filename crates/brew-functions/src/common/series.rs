//! Shared count and output algorithms for integer and calendar series.
use brew_common::{Error, Result};
pub const MAX_SERIES: usize = u32::MAX as usize;
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Stepping {
    /// Every step the same number of microseconds, so a position is worked out and not kept.
    Even {
        /// The moment at position zero.
        start: i64,
        /// Microseconds between one moment and the next.
        step: i64,
        /// How many moments there are.
        count: usize,
    },
    /// A step with months in it, walked on the calendar and kept.
    Listed(Vec<i64>),
}

impl Stepping {
    /// How many moments there are.
    #[must_use]
    pub fn len(&self) -> usize {
        match self {
            Self::Even { count, .. } => *count,
            Self::Listed(stamps) => stamps.len(),
        }
    }

    /// Whether there are none.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Append a contiguous part of a series to a physical BIGINT or timestamp column.
    ///
    /// # Panics
    /// The caller must supply a range within the series.
    #[inline]
    pub fn append_range(&self, range: std::ops::Range<usize>, values: &mut Vec<i64>) {
        debug_assert!(range.start <= range.end && range.end <= self.len());
        match self {
            Self::Even { step, .. } => {
                let mut at = self.at(range.start);
                values.reserve(range.len());
                for _ in range {
                    values.push(at);
                    at = at.wrapping_add(*step);
                }
            }
            Self::Listed(stamps) => values.extend_from_slice(&stamps[range]),
        }
    }

    /// The moment at a position, which is below [`Self::len`].
    #[must_use]
    pub fn at(&self, position: usize) -> i64 {
        match self {
            Self::Even { start, step, .. } => {
                // The table form can span the full signed domain. Keep the low bits of
                // the product so a negative start can offset a distance larger than i64::MAX.
                let steps = position as i64;
                start.wrapping_add(steps.wrapping_mul(*step))
            }
            Self::Listed(stamps) => stamps[position],
        }
    }
}

pub fn series_length(start: i64, stop: i64, step: i64, inclusive: bool) -> Result<usize> {
    if step == 0 || (start > stop && step > 0) || (start < stop && step < 0) {
        return Ok(0);
    }
    let apart = stop.abs_diff(start);
    let by = step.unsigned_abs();
    // A step of one is nearly every series written, and it needs no division at all.
    let (whole, over) =
        if by == 1 { (apart, false) } else { (apart / by, !apart.is_multiple_of(by)) };
    let count = u128::from(whole) + u128::from(inclusive || over);
    usize::try_from(count).ok().filter(|&count| count <= MAX_SERIES).ok_or_else(too_long)
}

pub fn step_stamps(
    inclusive: bool,
    start: i64,
    end: i64,
    (months, days, micros): (i32, i32, i64),
    out: &mut Vec<i64>,
    shift: impl Fn(i64, i64, i64, i128) -> Result<i64>,
) -> Result<usize> {
    let forward = months > 0 || days > 0 || micros > 0;
    let backward = months < 0 || days < 0 || micros < 0;
    if forward && backward {
        return Err(Error::invalid_input(
            "Interval with mix of negative/positive entries not supported",
        ));
    }
    // The two infinities are the two ends of the `i64`, less one at the bottom as upstream has it.
    if [start, end].iter().any(|&stamp| stamp == i64::MAX || stamp == -i64::MAX) {
        return Err(Error::invalid_input("Interval infinite bounds not supported"));
    }
    let from = out.len();
    if !forward && !backward {
        return Ok(0);
    }
    // Without months every step is the same number of microseconds, so the series is counted and
    // written the way an integer one is, and every moment in it is between the start and the end.
    let whole = i128::from(days) * i128::from(86_400_000_000i64) + i128::from(micros);
    if let (0, Ok(step)) = (months, i64::try_from(whole)) {
        let count = series_length(start, end, step, inclusive)?;
        let steps = i64::try_from(count).map_err(|_| too_long())?;
        out.reserve(count);
        out.extend((0..steps).map(|at| start.wrapping_add(at.wrapping_mul(step))));
        return Ok(count);
    }
    let (months, days, micros) = (i64::from(months), i64::from(days), i128::from(micros));
    let mut at = start;
    loop {
        let past = if forward { at > end } else { at < end };
        if past || (at == end && !inclusive) {
            return Ok(out.len() - from);
        }
        if out.len() - from == MAX_SERIES {
            return Err(too_long());
        }
        let next = shift(at, months, days, micros)?;
        out.push(at);
        at = next;
    }
}

pub fn moment_steps(
    inclusive: bool,
    start: i64,
    end: i64,
    interval: (i32, i32, i64),
    shift: impl Fn(i64, i64, i64, i128) -> Result<i64>,
) -> Result<Stepping> {
    let (months, days, micros) = interval;
    let whole = i128::from(days) * i128::from(86_400_000_000i64) + i128::from(micros);
    if let (0, Ok(step)) = (months, i64::try_from(whole)) {
        return Ok(Stepping::Even {
            start,
            step,
            count: series_length(start, end, step, inclusive)?,
        });
    }
    let mut stamps = Vec::new();
    step_stamps(inclusive, start, end, interval, &mut stamps, shift)?;
    Ok(Stepping::Listed(stamps))
}

pub fn too_long() -> Error {
    Error::invalid_input("Lists larger than 2^32 elements are not supported")
}
