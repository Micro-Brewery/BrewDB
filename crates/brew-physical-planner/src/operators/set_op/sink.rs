//! The right pipeline finishes first. Both inputs keep their rows and reservations together
//! until the set operation consumes them. A key owns a gathered row, including its payload.
//! Only the hash buckets and the finished chunks need separate reservations.

use std::collections::hash_map::Entry;
use std::sync::{Arc, Mutex};

use brew_common::{Error, Memory, Reservation, Result, Value};
use brew_expr::BoundSchema;
use brew_logical_planner::SetOpKind;
use brew_pipeline::{Lease, Progress, Sink};
use brew_vector::Chunk;

use crate::operators::Buffered;
use crate::operators::common::gather::{self, Gathering};
use crate::operators::common::key::{Key, RowMap};
use crate::operators::common::{reserved_vec, rows};

/// The row vectors keep their payload charge even when moved into a hash table.
#[derive(Debug, Default)]
struct GatheredRows {
    rows: Vec<Vec<Value>>,
    charged: Vec<Reservation>,
}

impl GatheredRows {
    /// Gathering charges the outer vector to its first reservation. Append transfers
    /// only the payload charges from the other input, after dropping its empty vector.
    fn append(&mut self, mut other: Self) -> Result<()> {
        if self.rows.is_empty() {
            *self = other;
        } else if !other.rows.is_empty() {
            let len = self.rows.len() + other.rows.len();
            if len > self.rows.capacity() {
                reserved_vec::set_capacity(&mut self.rows, len, &mut self.charged[0])?;
            }
            let slots = reserved_vec::bytes(&other.rows);
            self.rows.append(&mut other.rows);
            drop(other.rows);
            other.charged[0].shrink(slots);
            self.charged.append(&mut other.charged);
        }
        Ok(())
    }

    /// Give back discarded payloads, keeping the outer vector's capacity charged.
    fn discard(charged: &mut [Reservation], mut bytes: u64) {
        for charge in charged.iter_mut().rev() {
            if bytes == 0 {
                break;
            }
            let released = charge.bytes().min(bytes);
            charge.shrink(released);
            bytes -= released;
        }
        debug_assert_eq!(bytes, 0);
    }

    /// Move each first occurrence into the table with its output position, then put the
    /// original rows back in that order. Equal keys need not have identical representations.
    fn deduplicate(&mut self, memory: &Memory) -> Result<()> {
        let mut buckets = memory.reservation();
        let mut positions = RowMap::default();
        let mut discarded = 0;
        for row in &mut self.rows {
            let position = positions.len();
            if position == positions.capacity() && discarded != 0 {
                Self::discard(&mut self.charged, std::mem::take(&mut discarded));
            }
            let cost = rows::heap(row);
            match entry(&mut positions, Key(std::mem::take(row)), &mut buckets)? {
                Entry::Vacant(slot) => {
                    slot.insert(position);
                }
                Entry::Occupied(_) => discarded += cost,
            }
        }
        self.rows.truncate(positions.len());
        for (key, position) in positions {
            self.rows[position] = key.0;
        }
        Self::discard(&mut self.charged, discarded);
        Ok(())
    }

    fn filter(
        &mut self,
        mut right: Self,
        kind: SetOpKind,
        all: bool,
        memory: &Memory,
    ) -> Result<()> {
        if self.rows.is_empty() || right.rows.is_empty() && kind == SetOpKind::Except {
            return Ok(());
        }
        let mut buckets = memory.reservation();
        let mut counts = RowMap::default();
        let mut discarded = 0;
        let slots = reserved_vec::bytes(&right.rows);
        for row in std::mem::take(&mut right.rows) {
            if counts.len() == counts.capacity() && discarded != 0 {
                Self::discard(&mut right.charged, std::mem::take(&mut discarded));
            }
            let cost = rows::heap(&row);
            match entry(&mut counts, Key(row), &mut buckets)? {
                Entry::Vacant(slot) => {
                    slot.insert(1);
                }
                Entry::Occupied(mut slot) => {
                    discarded += cost;
                    if all {
                        *slot.get_mut() += 1;
                    }
                }
            }
        }
        Self::discard(&mut right.charged, discarded + slots);

        // ALL pairs each right copy with the next equal left row. INTERSECT DISTINCT
        // pairs only the first. EXCEPT DISTINCT excludes every occurrence of a right key.
        let mut discarded = 0;
        self.rows.retain_mut(|row| {
            let key = Key(std::mem::take(row));
            let matched = counts.get_mut(&key).is_some_and(|remaining| {
                if *remaining == 0 {
                    return false;
                }
                if all || kind == SetOpKind::Intersect {
                    *remaining -= 1;
                }
                true
            });
            if matched == (kind == SetOpKind::Intersect) {
                *row = key.0;
                true
            } else {
                discarded += rows::heap(&key.0);
                false
            }
        });
        Self::discard(&mut self.charged, discarded);
        Ok(())
    }
}

/// Reserve the replacement while the old table is still live, using the same bucket
/// and control-byte accounting as DISTINCT. A hit in a full table needs no growth.
fn entry<'a>(
    table: &'a mut RowMap<usize>,
    key: Key,
    buckets: &mut Reservation,
) -> Result<Entry<'a, Key, usize>> {
    if table.len() == table.capacity() && !table.contains_key(&key) {
        let width = size_of::<(Key, usize)>() as u64 + 1;
        let next = rows::buckets(table.len() + 1).max(4).next_power_of_two();
        let old = buckets.bytes();
        buckets.grow(next * width)?;
        table
            .try_reserve(1)
            .map_err(|_| Error::out_of_memory("could not grow set operation table"))?;
        buckets.shrink(old);
        let actual = rows::buckets(table.capacity()) * width;
        if actual > buckets.bytes() {
            buckets.grow(actual - buckets.bytes())?;
        } else {
            buckets.shrink(buckets.bytes() - actual);
        }
    }
    Ok(table.entry(key))
}

/// A serial gather whose consumer takes both the rows and their reservations.
/// The ordinary Gather keeps the reservations in the producer until it drops.
#[derive(Debug)]
pub(super) struct SetOpInput {
    memory: Memory,
    input: Mutex<GatheredRows>,
}

impl SetOpInput {
    pub(super) fn new(memory: &Memory) -> Self {
        Self { memory: memory.clone(), input: Mutex::default() }
    }

    fn take(&self) -> Result<GatheredRows> {
        Ok(std::mem::take(&mut *self.input.lock().map_err(poisoned)?))
    }
}

impl Sink for SetOpInput {
    type Local = Gathering;

    fn local(&self) -> Gathering {
        gather::gathering(&self.memory)
    }

    fn parallel(&self) -> bool {
        false
    }

    fn sink(&self, chunk: &Chunk, local: &mut Gathering) -> Result<Progress> {
        gather::take(chunk, local)?;
        Ok(Progress::More)
    }

    fn combine(&self, local: Gathering) -> Result<()> {
        let (rows, charged) = gather::into_parts(local);
        self.input.lock().map_err(poisoned)?.append(GatheredRows { rows, charged: vec![charged] })
    }

    fn abort(&self, _error: &Error) {
        drop(self.take());
    }

    fn finalize(&self, _threads: &Lease<'_>) -> Result<()> {
        Ok(())
    }
}

#[derive(Debug)]
pub(super) struct SetOpSink {
    kind: SetOpKind,
    all: bool,
    schema: BoundSchema,
    right: Arc<SetOpInput>,
    left: SetOpInput,
    out: Buffered,
}

impl SetOpSink {
    pub(super) fn new(
        left: &BoundSchema,
        right: Arc<SetOpInput>,
        kind: SetOpKind,
        all: bool,
        index: u32,
    ) -> (Self, Buffered) {
        let out = Buffered::new();
        let setop = Self {
            kind,
            all,
            schema: BoundSchema::numbered(left.fields().to_vec(), index),
            left: SetOpInput::new(&right.memory),
            right,
            out: out.clone(),
        };
        (setop, out)
    }

    pub(super) fn schema(&self) -> &BoundSchema {
        &self.schema
    }
}

impl Sink for SetOpSink {
    type Local = Gathering;

    fn local(&self) -> Gathering {
        self.left.local()
    }

    fn parallel(&self) -> bool {
        false
    }

    fn sink(&self, chunk: &Chunk, local: &mut Gathering) -> Result<Progress> {
        self.left.sink(chunk, local)
    }

    fn combine(&self, local: Gathering) -> Result<()> {
        self.left.combine(local)
    }

    fn abort(&self, error: &Error) {
        self.left.abort(error);
        self.right.abort(error);
    }

    fn finalize(&self, _threads: &Lease<'_>) -> Result<()> {
        let memory = &self.left.memory;
        let mut left = self.left.take()?;
        let right = self.right.take()?;
        match self.kind {
            SetOpKind::Union => left.append(right)?,
            SetOpKind::Except | SetOpKind::Intersect => {
                left.filter(right, self.kind, self.all, memory)?
            }
        }
        if !self.all && self.kind != SetOpKind::Intersect {
            left.deduplicate(memory)?;
        }
        let mut held = memory.reservation();
        let chunks = rows::chunks(&self.schema.types(), &left.rows, &mut held)?;
        self.out.charge(vec![held])?;
        self.out.fill(chunks)
    }
}

fn poisoned<T>(_: T) -> Error {
    Error::internal("a thread panicked while holding the rows a set operation gathered")
}

#[cfg(test)]
mod tests {
    use super::*;
    use brew_common::memory::MemoryControl;
    use brew_common::{Cancel, ErrorCode, Field, LogicalType};
    use brew_pipeline::{Pipeline, PipelineId, run_serial};
    use brew_vector::{VECTOR_SIZE, Vector};

    fn sink(memory: &Memory, kind: SetOpKind, all: bool) -> (SetOpSink, Buffered) {
        let schema = BoundSchema::numbered(vec![Field::new("i", LogicalType::Integer)], 0);
        SetOpSink::new(&schema, Arc::new(SetOpInput::new(memory)), kind, all, 1)
    }

    fn push(input: &impl Sink<Local = Gathering>, values: &[i32]) -> Result<()> {
        let values: Vec<_> = values.iter().copied().map(Value::Integer).collect();
        let column = Vector::from_values(LogicalType::Integer, &values)?;
        let mut local = input.local();
        input.sink(&Chunk::new(vec![column])?, &mut local)?;
        input.combine(local)
    }

    #[test]
    fn distinct_keeps_the_first_row_and_releases_the_actual_duplicate() -> Result<()> {
        let memory = Memory::unlimited();
        let mut duplicate = String::with_capacity(4096);
        duplicate.push_str("same");
        let rows = vec![
            vec![Value::Double(-0.0), Value::Varchar("same".into())],
            vec![Value::Double(f64::NAN), Value::Null],
            vec![Value::Double(0.0), Value::Varchar(duplicate)],
            vec![Value::Double(f64::NAN), Value::Null],
        ];
        let first = rows[0].as_ptr();
        let second = rows[1].as_ptr();
        let slots = reserved_vec::bytes(&rows);
        let bytes = slots + rows.iter().map(|row| rows::heap(row)).sum::<u64>();
        let mut input = GatheredRows { rows, charged: vec![memory.reserve(bytes)?] };
        input.deduplicate(&memory)?;
        assert_eq!(input.rows.len(), 2);
        assert_eq!(input.rows[0].as_ptr(), first);
        assert_eq!(input.rows[1].as_ptr(), second);
        assert_eq!(memory.used(), slots + rows::heap(&input.rows[0]) + rows::heap(&input.rows[1]));
        Ok(())
    }

    #[test]
    fn a_full_table_only_reserves_on_a_miss() -> Result<()> {
        let memory = MemoryControl::new(None, None);
        let mut buckets = memory.reservation();
        let mut counts = RowMap::default();
        let key = |i| Key(vec![Value::Integer(i)]);
        entry(&mut counts, key(0), &mut buckets)?.or_insert(1);
        let capacity = counts.capacity();
        for i in 1..capacity {
            entry(&mut counts, key(i as i32), &mut buckets)?.or_insert(1);
        }
        assert_eq!(memory.used(), rows::buckets(capacity) * (size_of::<(Key, usize)>() as u64 + 1));
        memory.set_limit(Some(memory.used()));
        *entry(&mut counts, key(0), &mut buckets)?.or_insert(0) += 1;
        assert_eq!(counts.capacity(), capacity);
        assert_eq!(counts[&key(0)], 2);
        assert_eq!(
            entry(&mut counts, key(-1), &mut buckets).unwrap_err().code(),
            ErrorCode::OutOfMemory
        );
        assert_eq!(counts.len(), capacity);
        Ok(())
    }

    #[test]
    fn failed_growth_drops_both_inputs_before_the_sinks_drop() -> Result<()> {
        let memory = MemoryControl::new(None, None);
        for (kind, all) in [
            (SetOpKind::Except, true),
            (SetOpKind::Intersect, false),
            (SetOpKind::Union, true),
            (SetOpKind::Union, false),
        ] {
            let (op, out) = sink(&memory, kind, all);
            push(&op, &[1, 2, 3, 4])?;
            push(&*op.right, &[1, 2, 3, 4])?;
            memory.set_limit(Some(memory.used()));
            assert_eq!(op.finalize(&Lease::alone()).unwrap_err().code(), ErrorCode::OutOfMemory);
            assert!(out.is_empty()?);
            assert_eq!(memory.used(), 0);
            memory.set_limit(None);
        }
        Ok(())
    }

    #[test]
    fn failed_second_output_chunk_leaves_nothing_published_or_charged() -> Result<()> {
        let memory = MemoryControl::new(None, None);
        let (op, out) = sink(&memory, SetOpKind::Union, true);
        let batch = vec![1; VECTOR_SIZE];
        push(&op, &batch)?;
        push(&op, &[2])?;
        let first =
            Vector::from_values(LogicalType::Integer, &vec![Value::Integer(1); VECTOR_SIZE])?;
        let limit = memory.used() + Chunk::new(vec![first])?.footprint() as u64;
        // The input vector replacement also had a peak. Isolate chunk packing here.
        memory.forget_peak();
        memory.set_limit(Some(limit));
        assert_eq!(op.finalize(&Lease::alone()).unwrap_err().code(), ErrorCode::OutOfMemory);
        assert_eq!(memory.peak(), limit);
        assert!(out.is_empty()?);
        assert_eq!(memory.used(), 0);
        Ok(())
    }

    #[test]
    fn cancellation_after_build_releases_the_inputs() -> Result<()> {
        let memory = Memory::unlimited();
        let (op, out) = sink(&memory, SetOpKind::Except, true);
        push(&*op.right, &[2, 2])?;
        push(&op, &[1, 2])?;
        assert!(memory.used() > 0);
        let cancel = Cancel::new();
        cancel.cancel();
        let pipeline = Pipeline::new(PipelineId(0), Arc::new(Buffered::new()), Arc::new(op));
        assert_eq!(run_serial(&pipeline, &cancel).unwrap_err().code(), ErrorCode::Interrupt);
        assert!(out.is_empty()?);
        assert_eq!(memory.used(), 0);
        Ok(())
    }

    #[test]
    fn only_output_chunks_remain_charged_after_each_execution() -> Result<()> {
        let memory = Memory::unlimited();
        for _ in 0..3 {
            let (op, out) = sink(&memory, SetOpKind::Intersect, true);
            push(&*op.right, &[2, 2])?;
            push(&op, &[1, 2])?;
            push(&op, &[2, 2])?;
            op.finalize(&Lease::alone())?;
            let (chunks, held) = out.take()?;
            assert_eq!(chunks[0].len(), 2);
            assert_eq!(memory.used(), chunks[0].footprint() as u64);
            drop((chunks, held));
            assert_eq!(memory.used(), 0);
        }
        Ok(())
    }
}
