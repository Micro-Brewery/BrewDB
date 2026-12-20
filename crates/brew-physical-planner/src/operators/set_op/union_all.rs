//! Build the right input first. Prepared VALUES can share the driving
//! pipeline with the consumer. Other probes publish only after both drains.

use std::sync::{Arc, Mutex};

use brew_common::{Error, LogicalType, Memory, Reservation, Result, Value};
use brew_expr::BoundSchema;
use brew_pipeline::{Lease, Progress, Sink, Stream};
use brew_vector::{Chunk, Form, VECTOR_SIZE, Vector, picked};

use crate::OperatorStates;
use crate::operators::Buffered;
use crate::operators::common::{BinaryStates, gather, reserved_vec, rows};

#[derive(Debug)]
enum Batch {
    Owned(Chunk, Reservation),
    Rows(Vec<Vec<Value>>, Reservation),
}

#[derive(Debug)]
struct UnionAll {
    types: Arc<[LogicalType]>,
    memory: Memory,
    batches: Mutex<Vec<Batch>>,
    // Only a blocking left sink fills the shared source.
    finish: Option<(Arc<UnionAll>, Buffered)>,
}

fn build(schema: &BoundSchema, memory: &Memory) -> Arc<UnionAll> {
    Arc::new(UnionAll {
        types: schema.types().into(),
        memory: memory.clone(),
        batches: Mutex::default(),
        finish: None,
    })
}

pub(super) fn prepare(schema: BoundSchema, memory: &Memory) -> BinaryStates<'static> {
    let right = build(&schema, memory);
    let out = Buffered::new();
    let left = UnionAll {
        types: right.types.clone(),
        memory: memory.clone(),
        batches: Mutex::default(),
        finish: Some((right.clone(), out.clone())),
    };
    BinaryStates {
        build: right,
        build_name: "Gather",
        schema,
        probe: OperatorStates::breaker(Arc::new(left), Arc::new(out)),
    }
}

pub(super) fn stream(schema: BoundSchema, memory: &Memory) -> BinaryStates<'static> {
    let right = build(&schema, memory);
    BinaryStates {
        build: right.clone(),
        build_name: "Gather",
        schema,
        probe: OperatorStates::stream(Arc::new(UnionAllStream(right))),
    }
}

/// One left morsel. A resume stays in the same instance, including its
/// LIMIT and sink locals. Stopping after the left drops the pending batch.
#[derive(Debug)]
struct UnionAllStream(Arc<UnionAll>);

impl Stream for UnionAllStream {
    type Local = Option<(Chunk, Reservation)>;

    fn local(&self) -> Self::Local {
        None
    }

    fn parallel(&self) -> bool {
        false
    }

    fn push(&self, chunk: &mut Chunk, pending: &mut Self::Local) -> Result<Progress> {
        let build = &self.0;
        if let Some((right, _held)) = pending.take() {
            *chunk = right;
            return Ok(Progress::More);
        }
        let mut batches = build.take()?;
        let Some(right) = batches.pop() else { return Ok(Progress::More) };
        if !batches.is_empty() {
            return Err(Error::internal("unexpected second UNION ALL build batch"));
        }
        if chunk.len() == VECTOR_SIZE {
            *pending = Some(right.into_chunk(&build.types, &build.memory)?);
            return Ok(Progress::Again);
        }
        // A filter before LIMIT must still evaluate the entire old batch.
        // The left chunk is in flight only and is never retained by the stream.
        let len = chunk.len() + right.len();
        if len > VECTOR_SIZE {
            return Err(Error::internal("unaligned UNION ALL stream exceeds one chunk"));
        }
        let mut scratch = build.memory.reservation();
        let mut picks = reserved_vec::with_capacity(len, &mut scratch)?;
        picks.extend((0..chunk.len()).map(|row| (0, row as u32)));
        picks.extend((0..right.len()).map(|row| (1, row as u32)));
        let left =
            Batch::Owned(std::mem::replace(chunk, Chunk::empty(&[])), build.memory.reservation());
        *chunk = assemble(&build.types, &[left, right], &picks)?;
        Ok(Progress::More)
    }
}

impl UnionAll {
    fn take(&self) -> Result<Vec<Batch>> {
        Ok(std::mem::take(&mut *self.batches.lock().map_err(poisoned)?))
    }

    // Shared pages and in-memory views own their pins. Storage-backed text
    // also reports StringView, but must be read before the producer goes
    // away. Indirections can hide storage or dictionary-wide code promises.
    fn can_keep(&self, chunk: &Chunk) -> bool {
        chunk.kept().is_none()
            && chunk.width() == self.types.len()
            && chunk.columns().iter().zip(self.types.iter()).all(|(column, ty)| {
                column.logical_type() == ty
                    && (matches!(column.form(), Form::Flat | Form::Sequence)
                        || column.constant_value().is_some_and(|v| v.is_null() || v.is_of(ty))
                        || column.shared_views().is_some())
            })
    }
}

impl Sink for UnionAll {
    type Local = Vec<Batch>;

    fn local(&self) -> Self::Local {
        Vec::new()
    }

    fn parallel(&self) -> bool {
        false
    }

    fn sink(&self, chunk: &Chunk, local: &mut Self::Local) -> Result<Progress> {
        if !chunk.is_empty() {
            let mut rows = gather::gathering(&self.memory);
            gather::take(chunk, &mut rows)?;
            let (values, held) = gather::into_parts(rows);
            local.push(Batch::Rows(values, held));
        }
        Ok(Progress::More)
    }

    fn sink_taking(&self, chunk: &mut Chunk, local: &mut Self::Local) -> Result<Progress> {
        if chunk.is_empty() || !self.can_keep(chunk) {
            return self.sink(chunk, local);
        }
        let held = self.memory.reserve(chunk.footprint() as u64)?;
        local.push(Batch::Owned(std::mem::replace(chunk, Chunk::empty(&[])), held));
        Ok(Progress::More)
    }

    fn combine(&self, local: Self::Local) -> Result<()> {
        self.batches.lock().map_err(poisoned)?.extend(local);
        Ok(())
    }

    fn abort(&self, _: &Error) {
        drop(self.take());
        if let Some((right, _)) = &self.finish {
            drop(right.take());
        }
    }

    fn finalize(&self, _: &Lease<'_>) -> Result<()> {
        let Some((right, out)) = &self.finish else { return Ok(()) };
        let mut batches = self.take()?;
        batches.append(&mut right.take()?);
        let mut remaining = batches.iter().map(Batch::len).sum::<usize>();
        let mut chunks = Vec::with_capacity(remaining.div_ceil(VECTOR_SIZE));
        let mut held = Vec::with_capacity(chunks.capacity());
        let mut input = batches.into_iter();
        let mut offset = 0;
        while let Some(batch) = input.as_slice().first() {
            let len = remaining.min(VECTOR_SIZE);
            remaining -= len;
            if offset == 0 && batch.len() == len {
                let (chunk, charge) = input
                    .next()
                    .expect("the batch just inspected")
                    .into_chunk(&self.types, &self.memory)?;
                chunks.push(chunk);
                held.push(charge);
                continue;
            }
            // LIMIT can stop after evaluating a filter on a whole batch.
            // Reproduce rows::chunks boundaries even across the two inputs.
            let mut scratch = self.memory.reservation();
            let mut picks = reserved_vec::with_capacity(len, &mut scratch)?;
            let mut consumed = 0;
            for (at, batch) in input.as_slice().iter().enumerate() {
                let end = batch.len().min(offset + len - picks.len());
                picks.extend((offset..end).map(|row| (at as u32, row as u32)));
                offset = end;
                if end == batch.len() {
                    consumed += 1;
                    offset = 0;
                }
                if picks.len() == len {
                    break;
                }
            }
            let used = consumed + usize::from(offset != 0);
            let chunk = assemble(&self.types, &input.as_slice()[..used], &picks)?;
            held.push(self.memory.reserve(chunk.footprint() as u64)?);
            chunks.push(chunk);
            for _ in 0..consumed {
                input.next();
            }
        }
        out.charge(held)?;
        out.fill(chunks)
    }
}

impl Batch {
    fn len(&self) -> usize {
        match self {
            Self::Owned(chunk, _) => chunk.len(),
            Self::Rows(rows, _) => rows.len(),
        }
    }

    fn into_chunk(self, types: &[LogicalType], memory: &Memory) -> Result<(Chunk, Reservation)> {
        match self {
            Self::Owned(chunk, held) => Ok((chunk, held)),
            Self::Rows(rows, _held) => {
                let chunk = rows::pack(types, &rows)?;
                let charge = memory.reserve(chunk.footprint() as u64)?;
                Ok((chunk, charge))
            }
        }
    }
}

/// Only unaligned output needs copying. Gather flat columns straight into
/// their final buffers. Other columns use the same conversion as rows::pack.
fn assemble(types: &[LogicalType], batches: &[Batch], picks: &[(u32, u32)]) -> Result<Chunk> {
    let mut columns = Vec::with_capacity(types.len());
    for (position, ty) in types.iter().enumerate() {
        let sources: Option<Vec<_>> = batches
            .iter()
            .map(|batch| match batch {
                Batch::Owned(chunk, _) => Some(&chunk.columns()[position]),
                Batch::Rows(..) => None,
            })
            .collect();
        if let Some(sources) = sources
            && let Some(column) = picked(ty, &sources, picks)?
        {
            columns.push(column);
            continue;
        }
        let values = picks
            .iter()
            .map(|&(batch, row)| match &batches[batch as usize] {
                Batch::Owned(chunk, _) => chunk.value_at(row as usize, position),
                Batch::Rows(rows, _) => {
                    rows[row as usize].get(position).cloned().unwrap_or(Value::Null)
                }
            })
            .collect::<Vec<_>>();
        columns.push(Vector::from_values(ty.clone(), &values)?);
    }
    Chunk::with_rows(columns, picks.len())
}

fn poisoned<T>(_: T) -> Error {
    Error::internal("a thread panicked while holding UNION ALL input")
}

#[cfg(test)]
mod tests;
