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

mod union;

#[cfg(test)]
mod tests;

use std::sync::{Arc, Mutex};
use union::UnionSink;

use brew_common::{Error, LogicalType, Reservation, Result, Value};
use brew_expr::BoundSchema;
use brew_functions::aggregate::Accumulator;
use brew_pipeline::{Lease, Progress, Sink};
use brew_vector::{Builder, Chunk, VECTOR_SIZE, Vector};

use crate::operators::Buffered;
use crate::operators::common::gather::{self, Gather, Gathering};
use crate::operators::common::key::{Key, RowMap, same};
use crate::operators::common::{reserved_vec, rows};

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
    pub(crate) cancel: brew_common::Cancel,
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
    anchor: Anchor,
    out: Buffered,
}

#[derive(Debug)]
enum Anchor {
    Union(Arc<UnionSink>),
    // USING KEY must see every input row, including overwritten values and fold arguments.
    Keyed(Mutex<Gathering>),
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
            Anchor::Union(Arc::new(UnionSink::new(&round.memory, all, wanted)))
        } else {
            Anchor::Keyed(Mutex::new(gather::gathering(&round.memory)))
        };
        let fixpoint = Self { round, schema, all, key, folds, working, anchor, out: out.clone() };
        (fixpoint, out)
    }

    /// Pack both bindings before accepting any new rows. Every CteScan opens
    /// its own reader on the same immutable chunks and their reservation.
    fn bindings(
        &self,
        working: &[Vec<Value>],
        so_far: &[Vec<Value>],
    ) -> Result<Vec<(u32, Buffered)>> {
        let bind = |types: &[LogicalType], rows: &[Vec<Value>]| -> Result<Buffered> {
            let mut held = self.round.memory.reservation();
            let mut chunks =
                reserved_vec::with_capacity(rows.len().div_ceil(VECTOR_SIZE), &mut held)?;
            for batch in rows.chunks(VECTOR_SIZE) {
                self.round.cancel.check()?;
                chunks.push(pack(types, batch, &mut held)?);
            }
            let table = Buffered::new();
            table.charge(vec![held])?;
            table.fill(chunks)?;
            Ok(table)
        };
        let mut bindings = vec![(self.round.cte, bind(&self.working, working)?)];
        if let Some(recurring) = self.round.recurring {
            bindings.push((recurring, bind(&self.schema.types(), so_far)?));
        }
        Ok(bindings)
    }

    /// A keyed round gathers all rows before applying replacements or folds.
    fn round(
        &self,
        working: &[Vec<Value>],
        so_far: &[Vec<Value>],
        lease: &Lease<'_>,
    ) -> Result<Vec<Vec<Value>>> {
        let held = self.bindings(working, so_far)?;
        let (gather, made) = Gather::new(&self.round.memory);
        self.round.driver.run(held, Arc::new(gather), lease)?;
        made.take()
    }
}

impl Sink for RecursiveCteSink<'_> {
    type Local = ();

    fn local(&self) {}

    fn parallel(&self) -> bool {
        false
    }

    fn sink(&self, chunk: &Chunk, (): &mut ()) -> Result<Progress> {
        match &self.anchor {
            Anchor::Union(union) => union.sink(chunk, &mut ()),
            Anchor::Keyed(anchor) => {
                gather::take(chunk, &mut *anchor.lock().map_err(poisoned)?)?;
                Ok(Progress::More)
            }
        }
    }

    fn combine(&self, (): ()) -> Result<()> {
        Ok(())
    }

    fn abort(&self, _: &Error) {
        match &self.anchor {
            Anchor::Union(union) => drop(union.take(&self.round.memory)),
            Anchor::Keyed(anchor) => {
                if let Ok(mut input) = anchor.lock() {
                    *input = gather::gathering(&self.round.memory);
                }
            }
        }
    }

    fn finalize(&self, threads: &Lease<'_>) -> Result<()> {
        let mut held = self.round.memory.reservation();
        let types = self.schema.types();
        let chunks = match &self.anchor {
            Anchor::Union(union) => {
                let result = self.listed(union, threads);
                // Take the accumulated rows even on cancellation or a driver failure.
                let rows = union.take(&self.round.memory)?;
                result?;
                rows.finish(&types, &self.round.cancel, &mut held)?
            }
            Anchor::Keyed(anchor) => {
                let input = std::mem::replace(
                    &mut *anchor.lock().map_err(poisoned)?,
                    gather::gathering(&self.round.memory),
                );
                let (rows, _charged) = gather::into_parts(input);
                let out = self.keyed(rows, threads)?;
                rows::chunks(&types, &out, &mut held)?
            }
        };
        self.round.cancel.check()?;
        self.out.charge(vec![held])?;
        self.out.fill(chunks)
    }
}

impl RecursiveCteSink<'_> {
    /// The suffix added by the last round is the next working table. A round
    /// that appends nothing (including duplicates only) reaches the fixpoint.
    fn listed(&self, union: &Arc<UnionSink>, threads: &Lease<'_>) -> Result<()> {
        let mut start = 0;
        loop {
            self.round.cancel.check()?;
            let bindings = {
                let rows = union.rows.lock().map_err(poisoned)?;
                let end = rows.out.len();
                if start == end || union.wanted.is_some_and(|limit| end >= limit) {
                    return Ok(());
                }
                let bindings = self.bindings(&rows.out[start..], &rows.out)?;
                start = end;
                bindings
            };
            self.round.driver.run(bindings, union.clone(), threads)?;
        }
    }

    /// The last row each key was given, keys in the order they first came, with a key.
    fn keyed(&self, anchor: Vec<Vec<Value>>, threads: &Lease<'_>) -> Result<Vec<Vec<Value>>> {
        let mut table = Keyed::default();
        let mut working = self.apply(&mut table, anchor)?;
        if self.round.once {
            let made = self.round(&working, &table.rows, threads)?;
            self.apply(&mut table, made)?;
            return Ok(table.rows);
        }
        while !working.is_empty() {
            self.round.cancel.check()?;
            let made = self.round(&working, &table.rows, threads)?;
            working = self.apply(&mut table, made)?;
        }
        Ok(table.rows)
    }

    /// Puts what a round made into the table and answers what the next round reads.
    fn apply(&self, table: &mut Keyed, made: Vec<Vec<Value>>) -> Result<Vec<Vec<Value>>> {
        if !self.folds.is_empty() {
            return self.fold(table, made);
        }
        if self.all {
            for row in &made {
                table.put(self.key_of(row), row.clone(), &self.key);
            }
            return Ok(made);
        }
        // What each key this round touched held before it, in the order the keys came.
        let mut touched: Vec<(usize, Option<Vec<Value>>)> = Vec::new();
        let mut first = vec![false; table.rows.len()];
        for row in made {
            let key = self.key_of(&row);
            match table.at.get(&key) {
                Some(&slot) => {
                    if slot < first.len() && !first[slot] {
                        first[slot] = true;
                        touched.push((slot, Some(table.rows[slot].clone())));
                    }
                    replace(&mut table.rows[slot], row, &self.key);
                }
                None => {
                    touched.push((table.rows.len(), None));
                    table.put(key, row, &self.key);
                }
            }
        }
        Ok(touched
            .into_iter()
            .filter(|(slot, before)| {
                before.as_ref().is_none_or(|before| {
                    !before.iter().zip(&table.rows[*slot]).all(|(was, now)| same(was, now))
                })
            })
            .map(|(slot, _)| table.rows[slot].clone())
            .collect())
    }

    /// [`Self::apply`] with aggregates, where every row made goes into its key's states and the
    /// key's row takes what they answer once the round's rows are all in.
    fn fold(&self, table: &mut Keyed, made: Vec<Vec<Value>>) -> Result<Vec<Vec<Value>>> {
        let width = self.working.len();
        let mut touched: Vec<(usize, Option<Vec<Value>>)> = Vec::new();
        let mut first = vec![false; table.rows.len()];
        for row in &made {
            let key = self.key_of(row);
            let slot = match table.at.get(&key) {
                Some(&slot) => {
                    if slot < first.len() && !first[slot] {
                        first[slot] = true;
                        touched.push((slot, Some(table.rows[slot].clone())));
                    }
                    slot
                }
                None => {
                    let states = self
                        .folds
                        .iter()
                        .map(|fold| Accumulator::new(&fold.name, &fold.returns))
                        .collect::<Result<Vec<_>>>()?;
                    let slot = table.rows.len();
                    touched.push((slot, None));
                    table.put(key, row[..width].to_vec(), &self.key);
                    table.states.push(states);
                    slot
                }
            };
            let mut at = width;
            for (fold, state) in self.folds.iter().zip(&mut table.states[slot]) {
                state.update(&row[at..at + fold.args])?;
                at += fold.args;
            }
            let kept = &mut table.rows[slot];
            for (column, value) in row[..width].iter().enumerate() {
                let folded = self.folds.iter().any(|fold| fold.into == column);
                if !folded && !self.key.contains(&column) {
                    kept[column] = value.clone();
                }
            }
        }
        for &(slot, _) in &touched {
            for (fold, state) in self.folds.iter().zip(&table.states[slot]) {
                table.rows[slot][fold.into] = state.finish()?;
            }
        }
        if self.all {
            return Ok(made
                .into_iter()
                .map(|mut row| {
                    row.truncate(width);
                    row
                })
                .collect());
        }
        Ok(touched
            .into_iter()
            .filter(|(slot, before)| {
                before.as_ref().is_none_or(|before| {
                    !before.iter().zip(&table.rows[*slot]).all(|(was, now)| same(was, now))
                })
            })
            .map(|(slot, _)| table.rows[slot].clone())
            .collect())
    }

    /// The values of a row's key columns, as one key.
    fn key_of(&self, row: &[Value]) -> Key {
        Key(self.key.iter().map(|&at| row[at].clone()).collect())
    }
}

/// Build the columns directly from borrowed rows. The caller has already
/// reserved the chunk headers. A flat builder moves its payload to the vector.
fn pack(types: &[LogicalType], batch: &[Vec<Value>], held: &mut Reservation) -> Result<Chunk> {
    let mut columns = reserved_vec::with_capacity(types.len(), held)?;
    for (at, ty) in types.iter().enumerate() {
        let start = held.bytes();
        let mut builder = Builder::new(ty.clone(), 0);
        let mut nullable = false;
        for row in batch {
            let value = row.get(at).unwrap_or(&Value::Null);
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

/// The rows of a keyed recursion, one per key, and where each key's row is.
#[derive(Default)]
struct Keyed {
    rows: Vec<Vec<Value>>,
    at: RowMap<usize>,
    /// Each row's aggregate states, in the order of the rows, empty without aggregates.
    states: Vec<Vec<Accumulator>>,
}

impl Keyed {
    /// Gives `key` the row, replacing the one it had or adding it after every other.
    fn put(&mut self, key: Key, row: Vec<Value>, columns: &[usize]) {
        match self.at.get(&key) {
            Some(&slot) => replace(&mut self.rows[slot], row, columns),
            None => {
                self.at.insert(key, self.rows.len());
                self.rows.push(row);
            }
        }
    }
}

/// Replaces a key's row with a later one, keeping the key columns as they were first stored,
/// because a key equal to the stored one can be written differently, as `-0.0` and `0.0` are.
fn replace(kept: &mut [Value], row: Vec<Value>, columns: &[usize]) {
    for (column, value) in row.into_iter().enumerate() {
        if !columns.contains(&column) {
            kept[column] = value;
        }
    }
}

fn poisoned<T>(_: T) -> Error {
    Error::internal("a thread panicked while holding the rows of a recursive definition")
}
