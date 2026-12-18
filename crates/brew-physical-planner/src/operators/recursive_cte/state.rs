//! `WITH RECURSIVE`, run to a fixpoint.
//!
//! The anchor is an ordinary pipeline ending in [`RecursiveCteSink`], which gathers its rows. Everything
//! else happens in the finish. Each round builds the recursive side as a query of its own, with the
//! rows the round before added standing in for the definition's name, runs it on the threads this
//! finish already holds, and keeps what it produced. The rounds stop when one adds nothing.
//!
//! A query of its own per round rather than one set of pipelines run again, because an operator
//! here finishes once: a sort sorts what it was given and a hash table is built once. Building again
//! is cheap next to running, since what is built is a handful of operators over a plan that is
//! already optimized.
//!
//! Without `ALL` a row that any round already produced is not produced again, and that is also what
//! ends a walk over a graph with a cycle in it. With `ALL` nothing is checked and a cycle runs until
//! the query is cancelled or out of memory, unless a limit reads only so many of the rows. Then the
//! rounds stop once that many are produced, which is where PostgreSQL and the pin stop too, since
//! they make the rows as the limit reads them.
//!
//! With `USING KEY` the rows produced are a table keyed on the key columns rather than a list. A
//! row whose key is there already replaces the row that had it, in the order the rows came, so the
//! last one wins within a round, except that the key columns keep what was first stored for the
//! key, since keys that compare equal can be written differently. With `ALL` the next round reads every row this round made, and
//! without it only one row per key whose value this round changed, a key that came back with the
//! value it had being no work at all. A `recurring.` read sees the table as it stood when the round
//! began, and without a key it sees every row produced so far.
//!
//! An aggregate in `USING KEY` keeps a running state per key over every row any round made for it,
//! and the key's row holds what that state answers in the aggregate's column. The sides compute the
//! aggregates' arguments as columns after their own, which are read here and never kept. With `ALL`
//! a round reads the rows the round before made as they came, and without it the rows of the table,
//! one per key whose answer changed, so a state that moved and came back to the same answer is no
//! work.

mod index;
mod keyed;
mod union;

#[cfg(test)]
mod tests;

use std::sync::Arc;
use union::UnionSink;

use brew_common::{Cancel, Error, LogicalType, Reservation, Result, Value};
use brew_expr::BoundSchema;
use brew_pipeline::{Lease, Progress, Sink};
use brew_vector::{Builder, Chunk, VECTOR_SIZE, Vector};

use crate::operators::Buffered;
use crate::operators::common::reserved_vec;

/// Runs the recursive term once using the current lease and fresh CTE readers.
pub trait IterationDriver<'q>: std::fmt::Debug + Send + Sync {
    /// Execute one term, forwarding its rows to the supplied sink.
    ///
    /// # Errors
    /// Propagate cancellation or any preparation and execution error from this round.
    fn run(
        &self,
        bindings: Vec<(u32, Buffered)>,
        sink: Arc<dyn brew_pipeline::GlobalSinkState + 'q>,
        lease: &Lease<'_>,
    ) -> Result<()>;
}

#[derive(Debug)]
pub(crate) struct Round<'q> {
    pub(crate) cte: u32,
    pub(crate) recurring: Option<u32>,
    pub(crate) once: bool,
    pub(crate) memory: brew_common::Memory,
    pub(crate) cancel: Cancel,
    pub(crate) driver: Box<dyn IterationDriver<'q> + 'q>,
}

/// The sink at the end of the anchor, whose finish runs the rounds.
#[derive(Debug)]
pub(crate) struct RecursiveCteSink<'a> {
    round: Round<'a>,
    schema: BoundSchema,
    all: bool,
    /// The positions of the `USING KEY` columns, empty without one.
    key: Vec<usize>,
    /// The aggregates in `USING KEY`, empty without any.
    folds: Vec<Fold>,
    /// The types of the rows a round reads, which are the anchor's with `ALL` and aggregates, and
    /// the table's otherwise.
    working: Vec<LogicalType>,
    anchor: Arc<UnionSink>,
    out: Buffered,
}

impl<'a> RecursiveCteSink<'a> {
    /// The sink for the anchor, and the source every row of every round comes out of.
    pub(crate) fn new(
        round: Round<'a>,
        schema: BoundSchema,
        all: bool,
        key: Vec<usize>,
        folds: Vec<Fold>,
        working: Vec<LogicalType>,
        wanted: Option<usize>,
    ) -> (Self, Buffered) {
        let out = Buffered::new();
        let anchor = if key.is_empty() {
            Arc::new(UnionSink::new(&round.memory, all, wanted))
        } else {
            // Every input row contributes, even if its key is replaced later.
            Arc::new(UnionSink::gather(round.memory.reservation()))
        };
        let fixpoint = Self { round, schema, all, key, folds, working, anchor, out: out.clone() };
        (fixpoint, out)
    }

    /// Each reader opens its own cursor over the same frozen chunks.
    fn snapshot(&self, types: &[LogicalType], rows: &[impl AsRef<[Value]>]) -> Result<Buffered> {
        let mut held = self.round.memory.reservation();
        let mut chunks = reserved_vec::with_capacity(rows.len().div_ceil(VECTOR_SIZE), &mut held)?;
        for batch in rows.chunks(VECTOR_SIZE) {
            self.round.cancel.check()?;
            chunks.push(pack(types, batch, &mut held)?);
        }
        let table = Buffered::new();
        table.charge(vec![held])?;
        table.fill(chunks)?;
        Ok(table)
    }

    fn bindings(&self, working: Buffered, so_far: &[Vec<Value>]) -> Result<Vec<(u32, Buffered)>> {
        let mut bindings = vec![(self.round.cte, working)];
        if let Some(recurring) = self.round.recurring {
            bindings.push((recurring, self.snapshot(&self.schema.types(), so_far)?));
        }
        Ok(bindings)
    }
}

impl Sink for RecursiveCteSink<'_> {
    type Local = ();

    fn local(&self) {}

    fn parallel(&self) -> bool {
        false
    }

    fn sink(&self, chunk: &Chunk, (): &mut ()) -> Result<Progress> {
        self.anchor.sink(chunk, &mut ())
    }

    fn combine(&self, (): ()) -> Result<()> {
        Ok(())
    }

    fn abort(&self, _: &Error) {
        drop(self.anchor.take(&self.round.memory));
    }

    fn finalize(&self, threads: &Lease<'_>) -> Result<()> {
        let mut held = self.round.memory.reservation();
        let rows = if self.key.is_empty() {
            let result = self.listed(threads);
            // Take the accumulated rows even on cancellation or a driver failure.
            let rows = self.anchor.take(&self.round.memory)?;
            result?;
            rows
        } else {
            self.keyed(threads)?
        };
        let chunks = rows.finish(&self.schema.types(), &self.round.cancel, &mut held)?;
        self.round.cancel.check()?;
        self.out.charge(vec![held])?;
        self.out.fill(chunks)
    }
}

impl RecursiveCteSink<'_> {
    /// The suffix added by the last round is the next working table. A round
    /// that appends nothing (including duplicates only) reaches the fixpoint.
    fn listed(&self, threads: &Lease<'_>) -> Result<()> {
        let union = &self.anchor;
        let mut start = 0;
        loop {
            self.round.cancel.check()?;
            let bindings = {
                let rows = union.rows.lock().map_err(poisoned)?;
                let end = rows.out.len();
                if start == end || union.wanted.is_some_and(|limit| end >= limit) {
                    return Ok(());
                }
                let delta = self.snapshot(&self.working, &rows.out[start..])?;
                let bindings = self.bindings(delta, &rows.out)?;
                start = end;
                bindings
            };
            self.round.driver.run(bindings, union.clone(), threads)?;
        }
    }
}

/// Build the columns directly from borrowed rows. The caller has already
/// reserved the chunk headers. A flat builder moves its payload to the vector.
fn pack(
    types: &[LogicalType],
    batch: &[impl AsRef<[Value]>],
    held: &mut Reservation,
) -> Result<Chunk> {
    let mut columns = reserved_vec::with_capacity(types.len(), held)?;
    for (at, ty) in types.iter().enumerate() {
        let start = held.bytes();
        let mut builder = Builder::new(ty.clone(), 0);
        let mut nullable = false;
        for row in batch {
            let value = row.as_ref().get(at).unwrap_or(&Value::Null);
            nullable |= value.is_null();
            builder.push_reserved(value, held)?;
        }
        // Validity is built while the builder still holds its own null bits.
        if nullable {
            held.grow((batch.len().div_ceil(64) * size_of::<u64>()) as u64)?;
        }
        let column = builder.finish()?;
        drop(builder);
        let reserved = held.bytes() - start;
        let payload = (column.footprint() - size_of::<Vector>()) as u64;
        if reserved > payload {
            held.shrink(reserved - payload);
        } else if reserved < payload {
            held.grow(payload - reserved)?;
        }
        columns.push(column);
    }
    Chunk::with_rows(columns, batch.len())
}

/// An aggregate in `USING KEY`.
#[derive(Debug)]
pub(crate) struct Fold {
    /// The column its answer lands in.
    pub(crate) into: usize,
    /// The aggregate it runs.
    pub(crate) name: String,
    /// What it answers.
    pub(crate) returns: LogicalType,
    /// How many of the columns after the definition's it reads, which come after those every
    /// aggregate before it reads.
    pub(crate) args: usize,
}

fn poisoned<T>(_: T) -> Error {
    Error::internal("a thread panicked while holding the rows of a recursive definition")
}
