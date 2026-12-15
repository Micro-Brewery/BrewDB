//! The order and failure semantics of appending a complete statement.
use super::InsertBatch;
use brew_common::{Error, Result, Value};
use brew_storage::engine::{TableStorage, TableWriter, TxnContext, WriteContext};
use brew_vector::Chunk;
use std::sync::Arc;

/// The short, exclusive borrow of a transaction after source execution.
pub trait InsertEnvironment {
    /// Evaluate bound CHECKs on the candidate rows.
    fn check(&mut self, rows: &[Chunk]) -> Result<()>;
    /// Resolve referenced keys against this statement's snapshot.
    fn foreign_keys(&self, rows: &[Chunk]) -> Result<()>;
    /// Evaluate a fallible RETURNING projection before the writer can publish.
    fn project(&mut self, rows: &[Chunk]) -> Result<()>;
    /// The caller's actual cancellation token and worker limit at publication.
    fn write_context(&self, rows: u64) -> WriteContext<'_>;
    /// Register an external writer's successful update.
    fn written(&mut self) -> Result<()>;
    /// Compare keys to commits since the snapshot.
    fn conflicts(&self, rows: &[Chunk]) -> Result<()>;
    /// Apply a directly bound row batch, including conflict checks and transaction effects.
    fn stage_rows(&mut self, rows: &[&[Value]]) -> Result<()>;
    /// Stage the row storage mutation, journal and transaction write set together.
    fn stage(&mut self, rows: Vec<Chunk>, effect: InsertEffect) -> Result<()>;
}

/// Result of the physical write, before statement-level returning and commit.
#[derive(Debug)]
pub struct InsertOutcome {
    /// Affected rows.
    pub count: usize,
    /// Rows needed by RETURNING or a transition table.
    pub written: Vec<Chunk>,
}

/// How the transaction coordinator records newly inserted rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InsertEffect {
    /// Ordinary appends have individual key claims and WAL records.
    Append,
    /// ON CONFLICT has classified the rows against its snapshot. The enclosing
    /// operation records a single opaque change and detects conflicts at commit.
    Upsert,
}

/// Input to the transaction phase. Prepared rows can remain borrowed for its duration.
#[derive(Debug)]
pub enum InsertInput<'a> {
    /// The plan has evaluated the input, including any generated columns.
    Batches(InsertBatch),
    /// Rows retained after applying the conflict action.
    Selected(InsertBatch),
    /// Direct binding admits only row storage without CHECK, FK or generated columns.
    Rows(&'a [&'a [Value]]),
}

impl InsertInput<'_> {
    /// Apply a sealed batch after all source borrows have ended.
    ///
    /// # Errors
    /// Constraint or storage failures are terminal. A writer consumed by finish
    /// owns cleanup of a failed publication.
    pub fn write(self, env: &mut impl InsertEnvironment, capture: bool) -> Result<InsertOutcome> {
        let (batch, effect) = match self {
            Self::Rows(rows) => {
                if capture {
                    return Err(Error::internal("borrowed Insert rows require direct projection"));
                }
                env.stage_rows(rows)?;
                return Ok(InsertOutcome { count: rows.len(), written: Vec::new() });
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
            env.stage(chunks, effect)?;
        }
        Ok(InsertOutcome { count, written })
    }
}

/// An unpublished writer remains abortable through sink, combine, finalize and
/// cancellation. Consuming finish transfers cleanup responsibility to the writer.
#[derive(Debug)]
pub(super) struct PendingWriter {
    storage: Arc<dyn TableStorage>,
    txn: TxnContext,
    writer: Option<Box<dyn TableWriter>>,
}
impl PendingWriter {
    pub(super) fn new(storage: Arc<dyn TableStorage>, txn: TxnContext) -> Self {
        Self { storage, txn, writer: None }
    }

    pub(super) fn push(&mut self, chunk: Chunk) -> Result<()> {
        if self.writer.is_none() {
            self.writer = Some(self.storage.create_writer(&self.txn)?);
        }
        let writer = self.writer.as_mut().ok_or_else(|| Error::internal("missing table writer"))?;
        let expected = chunk.len() as u64;
        if writer.append_owned(chunk)? != expected {
            return Err(Error::internal("incomplete table write"));
        }
        Ok(())
    }

    fn publish(&mut self, ctx: &WriteContext<'_>) -> Result<()> {
        ctx.cancel.check()?;
        let writer = self.writer.take().ok_or_else(|| Error::internal("empty writer"))?;
        let result = writer.finish_with_result(ctx)?;
        if result.rows != ctx.rows {
            return Err(Error::internal("published row count differs from Insert input"));
        }
        Ok(())
    }
}
impl Drop for PendingWriter {
    fn drop(&mut self) {
        if let Some(writer) = self.writer.take() {
            let _ = writer.abort();
        }
    }
}
