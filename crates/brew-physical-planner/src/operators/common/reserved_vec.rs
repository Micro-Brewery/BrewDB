//! Fixed-width operator buffers. The caller owns the reservation for the
//! vectors that move together. Replacements briefly own both allocations.
pub(crate) use brew_common::memory::reserved_vec as with_capacity;
use brew_common::{Reservation, Result};

pub(crate) fn bytes<T>(values: &Vec<T>) -> u64 {
    (values.capacity() * size_of::<T>()) as u64
}

/// Retain the old buffer until allocation and calibration have succeeded.
pub(crate) fn set_capacity<T>(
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
pub(crate) fn push<T>(values: &mut Vec<T>, value: T, held: &mut Reservation) -> Result<()> {
    if values.len() == values.capacity() {
        set_capacity(values, values.len().saturating_mul(2).max(4), held)?;
    }
    values.push(value);
    Ok(())
}
