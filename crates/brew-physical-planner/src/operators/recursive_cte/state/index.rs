use crate::operators::common::{key, reserved_vec};
use brew_common::{Memory, Reservation, Result, Value};

/// Linear probing with the output itself as key storage. Row numbers survive
/// growth of the outer vector. At most half the slots are occupied.
#[derive(Debug)]
pub(super) struct RowIndex {
    slots: Vec<usize>,
    held: Reservation,
}

impl RowIndex {
    pub(super) fn new(memory: &Memory) -> Self {
        Self { slots: Vec::new(), held: memory.reservation() }
    }

    /// Empty key columns mean full-row comparison for ordinary UNION.
    /// Only the caller decides whether a hit is skipped or updated.
    pub(super) fn entry(
        &mut self,
        out: &[Vec<Value>],
        row: &[Value],
        columns: &[usize],
    ) -> Result<&mut usize> {
        if !self.slots.is_empty() {
            let slot = Self::find(&self.slots, out, row, columns);
            if self.slots[slot] != usize::MAX || out.len() < self.slots.len() / 2 {
                return Ok(&mut self.slots[slot]);
            }
        }
        let len = (self.slots.len() * 2).max(8);
        let mut slots = reserved_vec::with_capacity(len, &mut self.held)?;
        slots.resize(len, usize::MAX);
        for (index, existing) in out.iter().enumerate() {
            let at = Self::find(&slots, out, existing, columns);
            slots[at] = index;
        }
        let at = Self::find(&slots, out, row, columns);
        let old = reserved_vec::bytes(&self.slots);
        self.slots = slots;
        self.held.shrink(old);
        Ok(&mut self.slots[at])
    }

    fn find(slots: &[usize], out: &[Vec<Value>], row: &[Value], columns: &[usize]) -> usize {
        let mask = slots.len() - 1;
        let hash = if columns.is_empty() {
            key::digest(row)
        } else {
            key::digest(columns.iter().map(|&i| &row[i]))
        };
        let matches = |other: &[Value]| {
            if columns.is_empty() {
                key::same_row(other, row)
            } else {
                columns.iter().all(|&i| key::same(&other[i], &row[i]))
            }
        };
        let mut at = hash as usize & mask;
        while slots[at] != usize::MAX && !matches(&out[slots[at]]) {
            at = (at + 1) & mask;
        }
        at
    }
}
