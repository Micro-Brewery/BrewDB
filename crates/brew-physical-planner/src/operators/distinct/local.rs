//! Emit the first occurrence immediately. Clearing a full worker table
//! may send a key again, even in this chunk. Only FinalDistinct can decide
//! uniqueness across these flushes and across producers.
use crate::operators::common::{
    key::{Key, RowSet, fill},
    reserved_vec, rows,
};
use brew_common::{Cancel, Error, LogicalType, Memory, Reservation, Result};
use brew_pipeline::{Progress, Stream};
use brew_vector::{Chunk, Selection};
use std::num::NonZeroUsize;

#[derive(Debug)]
pub(super) struct LocalDistinct {
    pub(super) limit: NonZeroUsize,
    pub(super) memory: Memory,
    pub(super) cancel: Cancel,
}

pub(super) struct Local {
    seen: RowSet,
    keys: Reservation,
    table: Reservation,
}

impl Stream for LocalDistinct {
    type Local = Local;

    fn local(&self) -> Local {
        Local {
            seen: RowSet::default(),
            keys: self.memory.reservation(),
            table: self.memory.reservation(),
        }
    }

    fn push(&self, chunk: &mut Chunk, local: &mut Local) -> Result<Progress> {
        self.cancel.check()?;
        if chunk.kept().is_some()
            || chunk.width() != 1
            || chunk.column(0)?.logical_type() != &LogicalType::BigInt
        {
            return Err(Error::internal("unexpected LocalDistinct batch layout"));
        }
        let mut scratch = self.memory.reservation();
        let mut indices = Vec::new();
        let mut key = Key::default();
        for row in 0..chunk.len() {
            fill(&mut key, chunk.columns(), row)?;
            if local.seen.contains(&key) {
                continue;
            }
            local.keys.grow(rows::heap(&key.0))?;
            local.seen.insert(key.clone());
            let capacity = rows::buckets(local.seen.capacity()) * (size_of::<Key>() as u64 + 1);
            if capacity > local.table.bytes() {
                local.table.grow(capacity - local.table.bytes())?;
            }
            reserved_vec::push(&mut indices, row as u32, &mut scratch)?;
            if local.seen.len() == self.limit.get() {
                // Keep the buckets (and their charge), release the key payloads.
                local.seen.clear();
                local.keys.release();
            }
        }
        if indices.len() != chunk.len() {
            let input = std::mem::replace(chunk, Chunk::empty(&[]));
            *chunk = input.select(&Selection::from_indices(indices))?;
        }
        Ok(Progress::More)
    }
}
