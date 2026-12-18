//! Fixed-width aggregate buffers. The caller owns the reservation for the
//! vectors that move together. Replacements briefly own both allocations.
use brew_common::{Error, Reservation, Result};

pub(super) fn bytes<T>(values: &Vec<T>) -> u64 {
    (values.capacity() * size_of::<T>()) as u64
}

pub(super) fn with_capacity<T>(capacity: usize, held: &mut Reservation) -> Result<Vec<T>> {
    if capacity == 0 {
        return Ok(Vec::new());
    }
    let requested = capacity
        .checked_mul(size_of::<T>())
        .filter(|&size| size <= isize::MAX as usize)
        .ok_or_else(|| Error::out_of_memory("aggregate buffer too large"))?
        as u64;
    held.grow(requested)?;
    let mut values = Vec::new();
    if values.try_reserve_exact(capacity).is_err() {
        held.shrink(requested);
        return Err(Error::out_of_memory("could not allocate aggregate buffer"));
    }
    let extra = bytes(&values) - requested;
    if extra != 0
        && let Err(error) = held.grow(extra)
    {
        drop(values);
        held.shrink(requested);
        return Err(error);
    }
    Ok(values)
}

/// Retain the old buffer until allocation and calibration have succeeded.
pub(super) fn set_capacity<T>(
    values: &mut Vec<T>,
    capacity: usize,
    held: &mut Reservation,
) -> Result<()> {
    assert!(capacity >= values.len());
    let old = bytes(values);
    let mut next = with_capacity(capacity, held)?;
    next.append(values);
    *values = next;
    if old != 0 {
        held.shrink(old);
    }
    Ok(())
}

#[inline]
pub(super) fn push<T>(values: &mut Vec<T>, value: T, held: &mut Reservation) -> Result<()> {
    if values.len() == values.capacity() {
        set_capacity(values, values.len().saturating_mul(2).max(4), held)?;
    }
    values.push(value);
    Ok(())
}
