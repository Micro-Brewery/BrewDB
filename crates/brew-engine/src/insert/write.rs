//! The order and failure semantics of appending a complete statement.
use super::InsertOperation;
use brew_common::{Error, Memory, Reservation, Result, Value};
use brew_storage::engine::{
    LocalTableWriter, TableStorage, TableWriter, TxnContext, WriteContext, WriteWorkers,
};
use brew_vector::Chunk;
use std::sync::{Arc, Mutex};

/// Complete input, taken exactly once after the driver releases its lease.
#[derive(Debug)]
pub(crate) struct InsertBatch {
    /// Evaluated rows in delivery order.
    pub chunks: Vec<Chunk>,
    held: Reservation,
    pending: Option<PendingWriter>,
    rows: usize,
}

impl InsertBatch {
    /// Retain the rows selected by ON CONFLICT before applying ordinary constraints.
    ///
    /// # Errors
    /// An external writer cannot revisit input it has already received.
    pub(crate) fn select(&mut self, chunks: Vec<Chunk>) -> Result<()> {
        if self.pending.is_some() {
            return Err(Error::internal("cannot select writer input twice"));
        }
        self.rows = chunks.iter().map(Chunk::len).sum();
        self.chunks = chunks;
        Ok(())
    }
}

/// One worker at a time delivers rows in order. It hands off the batch
/// after the final push, so the transaction never holds a lock per input chunk.
#[derive(Debug)]
pub(super) struct Ordered {
    defer: bool,
    result: Mutex<Option<InsertBatch>>,
}

impl Ordered {
    pub(super) fn new(
        memory: &Memory,
        external: Option<(Arc<dyn TableStorage>, TxnContext)>,
        defer: bool,
    ) -> Arc<Self> {
        let batch = InsertBatch {
            chunks: Vec::new(),
            held: memory.reservation(),
            rows: 0,
            pending: external.map(|(storage, txn)| PendingWriter::Lazy(storage, txn)),
        };
        Arc::new(Self { defer, result: Mutex::new(Some(batch)) })
    }

    pub(super) fn take(
        self: &Arc<Self>,
        global: &brew_physical_planner::InsertGlobalState,
    ) -> Result<InsertBatch> {
        global.take(&(self.clone() as Arc<dyn WriteWorkers>))?;
        self.result
            .lock()
            .map_err(|_| Error::internal("poisoned Insert batch"))?
            .take()
            .ok_or_else(|| Error::internal("missing Insert batch"))
    }
}

#[derive(Debug)]
struct OrderedWorker {
    owner: Arc<Ordered>,
    batch: Option<InsertBatch>,
}

impl WriteWorkers for Ordered {
    fn local(self: Arc<Self>) -> Box<dyn LocalTableWriter> {
        // Drain runs after combine. Continue the same batch and writer so
        // unmatched outer-join rows are part of the same atomic mutation.
        let batch = self.result.lock().ok().and_then(|mut slot| slot.take());
        Box::new(OrderedWorker { owner: self, batch })
    }
}

impl LocalTableWriter for OrderedWorker {
    fn push(&mut self, chunk: Chunk) -> Result<()> {
        let batch = self
            .batch
            .as_mut()
            .ok_or_else(|| Error::internal("ordered Insert worker already active"))?;
        batch.rows += chunk.len();
        if !self.owner.defer
            && let Some(writer) = &mut batch.pending
        {
            return writer.push(chunk);
        }
        batch.held.grow(chunk.footprint() as u64)?;
        batch.chunks.push(chunk.into_pages());
        Ok(())
    }

    fn finish(self: Box<Self>) -> Result<()> {
        let mut result =
            self.owner.result.lock().map_err(|_| Error::internal("poisoned Insert batch"))?;
        if result.is_some() || self.batch.is_none() {
            return Err(Error::internal("unexpected second ordered Insert worker"));
        }
        *result = self.batch;
        Ok(())
    }
}

/// One atomic row-store mutation. Only owned column batches can outlive
/// the call. A prepared single row can be consumed without materialization.
#[derive(Debug)]
pub(crate) enum TableAppend<'a> {
    /// The sealed output of the sink.
    Chunks(Vec<Chunk>),
    /// An embedding client already has a slice of correctly typed rows.
    Rows(&'a [Vec<Value>]),
    /// A prepared statement's directly bound row.
    Single(&'a [Value]),
}

impl TableAppend<'_> {
    /// Apply all rows in a single storage call after the transaction has admitted them.
    ///
    /// # Errors
    /// Propagates constraint violations and storage failures.
    pub(super) fn apply(
        self,
        storage: &mut dyn brew_storage::RowStorageMut,
        workers: usize,
    ) -> Result<()> {
        match self {
            Self::Chunks(chunks) => storage.append_all(chunks, workers),
            Self::Rows(rows) => storage.append_rows(rows),
            Self::Single(row) => storage.append_row(row),
        }
    }
}

/// Result of the physical write, before statement-level returning and commit.
#[derive(Debug)]
pub(crate) struct InsertOutcome {
    /// Affected rows.
    pub count: usize,
    /// Rows needed by RETURNING or a transition table.
    pub written: Vec<Chunk>,
}

/// How the transaction coordinator records newly inserted rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InsertEffect {
    /// Ordinary appends have individual key claims and WAL records.
    Append,
    /// ON CONFLICT has classified the rows against its snapshot. The enclosing
    /// operation records a single opaque change and detects conflicts at commit.
    Upsert,
}

/// Input to the transaction phase. Prepared rows can remain borrowed for its duration.
#[derive(Debug)]
pub(crate) enum InsertInput<'a> {
    /// The plan has evaluated the input, including any generated columns.
    Batches(InsertBatch),
    /// Rows retained after applying the conflict action.
    Selected(InsertBatch),
    /// Aligned, borrowed rows passing the same admission checks as direct binding.
    Typed(&'a [Vec<Value>]),
    /// Direct binding admits only row storage without CHECK, FK or generated columns.
    Rows(&'a [&'a [Value]]),
}

impl InsertInput<'_> {
    fn borrowed(
        env: &mut InsertOperation<'_>,
        capture: bool,
        rows: TableAppend<'_>,
        count: usize,
    ) -> Result<InsertOutcome> {
        if capture {
            return Err(Error::internal("borrowed Insert rows require direct projection"));
        }
        env.stage(rows, InsertEffect::Append)?;
        Ok(InsertOutcome { count, written: Vec::new() })
    }

    /// Apply a sealed batch after all source borrows have ended.
    ///
    /// # Errors
    /// Constraint or storage failures are terminal. A writer consumed by finish
    /// owns cleanup of a failed publication.
    pub(crate) fn write(
        self,
        env: &mut InsertOperation<'_>,
        capture: bool,
    ) -> Result<InsertOutcome> {
        let (batch, effect) = match self {
            Self::Rows([row]) => {
                return Self::borrowed(env, capture, TableAppend::Single(row), 1);
            }
            Self::Rows(rows) => {
                let owned = rows.iter().map(|r| r.to_vec()).collect::<Vec<_>>();
                return Self::borrowed(env, capture, TableAppend::Rows(&owned), rows.len());
            }
            Self::Typed(rows) => {
                return Self::borrowed(env, capture, TableAppend::Rows(rows), rows.len());
            }
            Self::Batches(batch) => (batch, InsertEffect::Append),
            Self::Selected(batch) => (batch, InsertEffect::Upsert),
        };
        let mut pending = batch.pending;
        let chunks = batch.chunks;
        let count = batch.rows;
        if count == 0 {
            env.project(&[])?;
            return Ok(InsertOutcome { count, written: Vec::new() });
        }
        let written = if capture { chunks.clone() } else { Vec::new() };
        if !chunks.is_empty() {
            env.check(&chunks)?;
            env.foreign_keys(&chunks)?;
        }
        if let Some(ref mut writer) = pending {
            for chunk in chunks {
                writer.push(chunk)?;
            }
            env.project(&written)?;
            writer.publish(&env.write_context(count as u64))?;
            env.written()?;
        } else {
            if effect == InsertEffect::Append {
                env.conflicts(&chunks)?;
            }
            env.project(&chunks)?;
            env.stage(TableAppend::Chunks(chunks), effect)?;
        }
        Ok(InsertOutcome { count, written })
    }
}

/// An unpublished writer remains abortable through sink, combine, finalize and
/// cancellation. Consuming finish transfers cleanup responsibility to the writer.
#[derive(Debug)]
pub(super) enum PendingWriter {
    Lazy(Arc<dyn TableStorage>, TxnContext),
    Open(Option<Box<dyn TableWriter>>),
}

impl PendingWriter {
    pub(super) fn workers(&self) -> Result<Arc<dyn WriteWorkers>> {
        match self {
            Self::Open(Some(writer)) => writer.workers(),
            _ => None,
        }
        .ok_or_else(|| Error::internal("writer did not provide its advertised workers"))
    }

    fn push(&mut self, chunk: Chunk) -> Result<()> {
        if let Self::Lazy(storage, txn) = self {
            *self = Self::Open(Some(storage.create_writer(txn)?));
        }
        let Self::Open(Some(writer)) = self else {
            return Err(Error::internal("missing table writer"));
        };
        let expected = chunk.len() as u64;
        if writer.append_owned(chunk)? != expected {
            return Err(Error::internal("incomplete table write"));
        }
        Ok(())
    }

    pub(super) fn publish(&mut self, ctx: &WriteContext<'_>) -> Result<()> {
        ctx.cancel.check()?;
        let Self::Open(writer) = self else {
            return Err(Error::internal("empty writer"));
        };
        let writer = writer.take().ok_or_else(|| Error::internal("writer already published"))?;
        let result = writer.finish_with_result(ctx)?;
        if result.rows != ctx.rows {
            return Err(Error::internal("published row count differs from Insert input"));
        }
        Ok(())
    }
}

impl Drop for PendingWriter {
    fn drop(&mut self) {
        if let Self::Open(writer) = self
            && let Some(writer) = writer.take()
        {
            let _ = writer.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use brew_common::{Field, LogicalType, Memory, Value};
    use brew_logical_planner::InsertTarget;
    use brew_physical_planner::InsertGlobalState;
    use brew_pipeline::{Lease, Sink};
    use brew_vector::Vector;

    fn target() -> InsertTarget {
        InsertTarget {
            name: brew_catalog::QualifiedName::new("memory", "main", "d"),
            oid: 1,
            fields: vec![Field::new("i", LogicalType::Integer)].into(),
        }
    }

    fn chunk(i: i32) -> Chunk {
        Chunk::new(vec![Vector::from_values(LogicalType::Integer, &[Value::Integer(i)]).unwrap()])
            .unwrap()
    }

    #[test]
    fn concurrent_executions_seal_and_release_only_their_own_rows() {
        let target = target();
        let memory = Memory::unlimited();
        std::thread::scope(|threads| {
            for value in 0..4 {
                let memory = &memory;
                let target = target.clone();
                threads.spawn(move || {
                    let ordered = Ordered::new(memory, None, false);
                    let state = InsertGlobalState::new(target, ordered.clone());
                    let lease = Lease::alone();
                    state.prepare(&lease).unwrap();
                    assert!(state.prepare(&lease).is_err());
                    let mut local = state.local();
                    state.sink(&chunk(value), &mut local).unwrap();
                    assert!(state.finalize(&lease).is_err());
                    state.combine(local).unwrap();
                    assert!(ordered.take(&state).is_err());
                    state.finalize(&lease).unwrap();
                    assert!(Ordered::new(memory, None, false).take(&state).is_err());
                    let batch = ordered.take(&state).unwrap();
                    assert_eq!(batch.chunks[0].value_at(0, 0), Value::Integer(value));
                    assert!(ordered.take(&state).is_err());
                    assert!(state.finalize(&lease).is_err());
                });
            }
        });
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn exceeding_the_budget_releases_the_unpublished_prefix() {
        let first = chunk(1);
        let memory = Memory::with_limit(first.footprint() as u64);
        let ordered = Ordered::new(&memory, None, false);
        let state = InsertGlobalState::new(target(), ordered.clone());
        state.prepare(&Lease::alone()).unwrap();
        let mut local = state.local();
        state.sink(&first, &mut local).unwrap();
        assert!(state.sink(&chunk(2), &mut local).is_err());
        drop(local);
        assert_eq!(memory.used(), 0);
        assert!(ordered.take(&state).is_err());
    }
}
