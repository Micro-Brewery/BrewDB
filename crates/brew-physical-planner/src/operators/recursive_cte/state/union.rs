//! Ordinary UNION appends to one list across rounds and can deduplicate or
//! stop at a cap. USING KEY gathers every row of one term in a fresh list.
//! Only the keyed table subsequently applies replacements and folds.

use super::{index::RowIndex, pack, poisoned};
use crate::operators::common::{reserved_vec, rows};
use brew_common::{Cancel, LogicalType, Memory, Reservation, Result, Value};
use brew_pipeline::{Lease, Progress, Sink};
use brew_vector::{Chunk, VECTOR_SIZE};
use std::sync::Mutex;

/// A serial sink shared by the anchor and each invocation of the recursive term.
/// The driver runs with the lock released, after both input bindings are packed.
#[derive(Debug)]
pub(super) struct UnionSink {
    pub(super) rows: Mutex<UnionRows>,
    pub(super) wanted: Option<usize>,
}

#[derive(Debug)]
pub(super) struct UnionRows {
    pub(super) out: Vec<Vec<Value>>,
    pub(super) held: Reservation,
    seen: Option<RowIndex>,
}

impl UnionSink {
    pub(super) fn new(memory: &Memory, all: bool, wanted: Option<usize>) -> Self {
        Self { rows: Mutex::new(UnionRows::new(memory, all)), wanted }
    }

    /// A keyed round carries its table reservation into the next gather.
    pub(super) fn gather(held: Reservation) -> Self {
        Self { rows: Mutex::new(UnionRows::all(Vec::new(), held)), wanted: None }
    }

    pub(super) fn take(&self, memory: &Memory) -> Result<UnionRows> {
        let mut rows = self.rows.lock().map_err(poisoned)?;
        let empty = UnionRows::new(memory, rows.seen.is_none());
        Ok(std::mem::replace(&mut *rows, empty))
    }
}

impl Sink for UnionSink {
    type Local = ();

    fn local(&self) {}

    fn parallel(&self) -> bool {
        false
    }

    fn sink(&self, chunk: &Chunk, (): &mut ()) -> Result<Progress> {
        let mut rows = self.rows.lock().map_err(poisoned)?;
        // row at a time: the list owns each SQL row once, in first occurrence order.
        for index in 0..chunk.len() {
            if self.wanted.is_some_and(|limit| rows.out.len() >= limit) {
                break;
            }
            rows.push(chunk.row(index).collect())?;
        }
        Ok(Progress::More)
    }

    fn combine(&self, (): ()) -> Result<()> {
        Ok(())
    }

    fn finalize(&self, _: &Lease<'_>) -> Result<()> {
        Ok(())
    }
}

impl UnionRows {
    fn new(memory: &Memory, all: bool) -> Self {
        Self {
            out: Vec::new(),
            held: memory.reservation(),
            seen: (!all).then(|| RowIndex::new(memory)),
        }
    }

    pub(super) fn all(out: Vec<Vec<Value>>, held: Reservation) -> Self {
        Self { out, held, seen: None }
    }

    fn push(&mut self, row: Vec<Value>) -> Result<()> {
        let slot = if let Some(seen) = &mut self.seen {
            let slot = seen.entry(&self.out, &row, &[])?;
            if *slot != usize::MAX {
                return Ok(());
            }
            Some(slot)
        } else {
            None
        };
        let bytes = row_bytes(&row);
        self.held.grow(bytes)?;
        if let Err(error) = reserved_vec::push(&mut self.out, row, &mut self.held) {
            self.held.shrink(bytes);
            return Err(error);
        }
        if let Some(slot) = slot {
            *slot = self.out.len() - 1;
        }
        Ok(())
    }

    /// Release the index before packing, and the row payloads a batch at a time.
    /// The outer vector still owns its slots until the entire conversion finishes.
    pub(super) fn finish(
        mut self,
        types: &[LogicalType],
        cancel: &Cancel,
        held: &mut Reservation,
    ) -> Result<Vec<Chunk>> {
        drop(self.seen);
        let mut chunks = reserved_vec::with_capacity(self.out.len().div_ceil(VECTOR_SIZE), held)?;
        for batch in self.out.chunks_mut(VECTOR_SIZE) {
            cancel.check()?;
            chunks.push(pack(types, batch, held)?);
            let mut released = 0;
            for row in batch {
                released += row_bytes(row);
                drop(std::mem::take(row));
            }
            self.held.shrink(released);
        }
        Ok(chunks)
    }
}

pub(super) fn row_bytes(row: &Vec<Value>) -> u64 {
    rows::heap(row) + ((row.capacity() - row.len()) * size_of::<Value>()) as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use brew_common::ErrorCode;
    use brew_common::memory::MemoryControl;

    #[test]
    fn a_refused_output_growth_leaves_the_prior_rows_charged_once() -> Result<()> {
        let memory = MemoryControl::new(None, None);
        let mut rows = UnionRows::new(&memory, true);
        for _ in 0..4 {
            rows.push(vec![Value::Null])?;
        }
        let before = memory.used();
        let mut extra = Vec::with_capacity(8);
        extra.push(Value::Null);
        let bytes = row_bytes(&extra);
        memory.set_limit(Some(before + bytes));
        assert_eq!(rows.push(extra).unwrap_err().code(), ErrorCode::OutOfMemory);
        assert_eq!(memory.used(), before);
        assert_eq!(rows.out.len(), 4);
        drop(rows);
        assert_eq!(memory.used(), 0);
        Ok(())
    }

    #[test]
    fn distinct_preserves_first_rows_and_only_grows_on_a_miss() -> Result<()> {
        let memory = MemoryControl::new(None, None);
        let mut rows = UnionRows::new(&memory, false);
        let first = vec![Value::Double(-0.0)];
        let address = first.as_ptr();
        rows.push(first)?;
        rows.push(vec![Value::Double(f64::NAN)])?;
        rows.push(vec![Value::Null])?;
        rows.push(vec![Value::Double(1.0)])?;
        let full = memory.used();
        memory.set_limit(Some(full));
        rows.push(vec![Value::Double(0.0)])?;
        rows.push(vec![Value::Double(f64::NAN)])?;
        rows.push(vec![Value::Null])?;
        assert_eq!(rows.out.len(), 4);
        assert_eq!(rows.push(vec![Value::Double(2.0)]).unwrap_err().code(), ErrorCode::OutOfMemory);
        assert_eq!(memory.used(), full);
        memory.set_limit(None);
        for i in 1..1024 {
            rows.push(vec![Value::Double(f64::from(i))])?;
            rows.push(vec![Value::Double(f64::from(i))])?;
        }
        assert_eq!(rows.out.len(), 1026);
        assert_eq!(rows.out[0].as_ptr(), address);
        assert!(matches!(rows.out[0][0], Value::Double(x) if x.is_sign_negative()));
        drop(rows);
        assert_eq!(memory.used(), 0);
        Ok(())
    }
}
