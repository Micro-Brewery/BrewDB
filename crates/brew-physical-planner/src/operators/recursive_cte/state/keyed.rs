//! A keyed round owns the table and its entire input under one row reservation.
//! Moving a row into the table or saving its previous payload needs no second
//! charge. The index and aggregate buffers die before final output packing.

use super::{
    Fold, RecursiveCteSink,
    index::RowIndex,
    union::{UnionRows, UnionSink, row_bytes},
};
use crate::operators::Buffered;
use crate::operators::common::{key, reserved_vec, rows};
use brew_common::{Reservation, Result, Value};
use brew_functions::aggregate::Accumulator;
use brew_pipeline::Lease;
use brew_vector::VECTOR_SIZE;
use std::sync::Arc;

struct Keyed {
    rows: Vec<Vec<Value>>,
    index: RowIndex,
    /// A fold can target a column subsequently named as a key. In that case
    /// its answer would change the lookup key, so keep the original projection.
    keys: Option<Vec<Vec<Value>>>,
    /// Reset only for keys touched this round.
    touched: Vec<bool>,
    /// Contiguous groups of folds in row order. This reservation covers the
    /// buffers, not dynamic storage internal to individual accumulators.
    states: Vec<Accumulator>,
    held: Reservation,
}

impl RecursiveCteSink<'_> {
    pub(super) fn keyed(&self, threads: &Lease<'_>) -> Result<UnionRows> {
        let memory = &self.round.memory;
        let mut table = Keyed {
            rows: Vec::new(),
            index: RowIndex::new(memory),
            keys: self.folds.iter().any(|f| self.key.contains(&f.into)).then(Vec::new),
            touched: Vec::new(),
            states: Vec::new(),
            held: memory.reservation(),
        };
        let mut input = self.anchor.take(memory)?;
        let mut last = false;
        loop {
            self.round.cancel.check()?;
            let delta = self.apply(&mut table, input.out, &mut input.held)?;
            if last || (!self.round.once && delta.is_empty()?) {
                return Ok(UnionRows::all(table.rows, input.held));
            }
            let bindings = self.bindings(delta, &table.rows)?;
            let gather = Arc::new(UnionSink::gather(input.held));
            let result = self.round.driver.run(bindings, gather.clone(), threads);
            input = gather.take(memory)?;
            result?;
            last = self.round.once;
        }
    }

    /// ALL reads the original input columns, before any replacements or
    /// aggregate results. DISTINCT reads only the changed final rows.
    /// A term that references neither binding runs once without reading a delta.
    fn apply(
        &self,
        table: &mut Keyed,
        input: Vec<Vec<Value>>,
        held: &mut Reservation,
    ) -> Result<Buffered> {
        let all = if self.all && !self.round.once {
            Some(self.snapshot(&self.working, &input)?)
        } else {
            None
        };
        let compare = !self.all && !self.round.once;
        let track = compare || !self.folds.is_empty();
        let mut scratch = self.round.memory.reservation();
        let mut changes = Vec::new();
        let slots = reserved_vec::bytes(&input);
        let width = self.working.len();
        for (i, mut row) in input.into_iter().enumerate() {
            if i % VECTOR_SIZE == 0 {
                self.round.cancel.check()?;
            }
            let slot = table.slot(&row, &self.key)?;
            let new = slot == table.rows.len();
            if new {
                table.add_group(track, &self.folds)?;
            }
            if !self.folds.is_empty() {
                table.fold(slot, &self.folds, &row[width..])?;
                // Truncation leaves the inline Value slots allocated.
                let released = row[width..].iter().map(rows::owned).sum();
                row.truncate(width);
                held.shrink(released);
            }
            let first = track && !std::mem::replace(&mut table.touched[slot], true);
            let before = if new {
                reserved_vec::push(&mut table.rows, row, held)?;
                None
            } else {
                // Keep the first key representation (e.g. -0.0). The incoming
                // allocation now holds the displaced values for comparison.
                for (column, value) in row.iter_mut().enumerate() {
                    // A folded key's original value is in table.keys. Its
                    // previous *answer* still participates in delta comparison.
                    if !self.key.contains(&column) || self.folds.iter().any(|f| f.into == column) {
                        std::mem::swap(&mut table.rows[slot][column], value);
                    }
                }
                if first && compare {
                    Some(row)
                } else {
                    release(row, held);
                    None
                }
            };
            if first {
                reserved_vec::push(&mut changes, (slot, before), &mut scratch)?;
            }
        }
        held.shrink(slots);

        for (i, &(slot, _)) in changes.iter().enumerate() {
            if i % VECTOR_SIZE == 0 {
                self.round.cancel.check()?;
            }
            table.touched[slot] = false;
            for (i, fold) in self.folds.iter().enumerate() {
                let answer = table.states[slot * self.folds.len() + i].finish()?;
                let old = &mut table.rows[slot][fold.into];
                held.grow(rows::owned(&answer))?;
                let released = rows::owned(old);
                *old = answer;
                held.shrink(released);
            }
        }
        let mut selected = self.round.memory.reservation();
        let mut changed = Vec::new();
        for (slot, before) in changes {
            let row = table.rows[slot].as_slice();
            if compare && before.as_ref().is_none_or(|old| !key::same_row(row, old)) {
                reserved_vec::push(&mut changed, row, &mut selected)?;
            }
            if let Some(old) = before {
                release(old, held);
            }
        }
        drop(scratch);
        match all {
            Some(snapshot) => Ok(snapshot),
            None => self.snapshot(&self.working, &changed),
        }
    }
}

impl Keyed {
    fn slot(&mut self, row: &[Value], columns: &[usize]) -> Result<usize> {
        let entry = if let Some(keys) = &mut self.keys {
            let key: Vec<_> = columns.iter().map(|&i| row[i].clone()).collect();
            let entry = self.index.entry(keys, &key, &[])?;
            if *entry == usize::MAX {
                self.held.grow(row_bytes(&key))?;
                reserved_vec::push(keys, key, &mut self.held)?;
            }
            entry
        } else {
            self.index.entry(&self.rows, row, columns)?
        };
        if *entry == usize::MAX {
            *entry = self.rows.len();
        }
        Ok(*entry)
    }

    fn add_group(&mut self, track: bool, folds: &[Fold]) -> Result<()> {
        if track {
            reserved_vec::push(&mut self.touched, false, &mut self.held)?;
        }
        for fold in folds {
            let state = Accumulator::new(&fold.name, &fold.returns)?;
            reserved_vec::push(&mut self.states, state, &mut self.held)?;
        }
        Ok(())
    }

    fn fold(&mut self, slot: usize, folds: &[Fold], mut args: &[Value]) -> Result<()> {
        let start = slot * folds.len();
        for (fold, state) in folds.iter().zip(&mut self.states[start..]) {
            state.update(&args[..fold.args])?;
            args = &args[fold.args..];
        }
        Ok(())
    }
}

fn release(row: Vec<Value>, held: &mut Reservation) {
    let bytes = row_bytes(&row);
    drop(row);
    held.shrink(bytes);
}
