//! The sink that does nothing but hold its input.
//!
//! Some operators need one whole side of their input in hand before they can start, and the side
//! they need is not the side they are a sink for. A set operation reads the right side, counts it,
//! and then decides one left row at a time. A join builds from one side and probes with the other.
//! In push terms that is two pipelines and a dependency between them, and the pipeline that is
//! depended on ends in a sink that keeps its rows and does nothing else.
//!
//! [`Gathering`] stores individual rows for operators that consume them one at
//! a time. [`Keep`] keeps the input chunks intact for replay through [`Buffered`].

use std::sync::{Arc, Mutex};

use brew_common::LogicalType;
use brew_common::{Error, Memory, Reservation, Result, Value};
use brew_pipeline::Sink;
use brew_pipeline::{Lease, Progress};
use brew_vector::{Chunk, Vector};

use crate::operators::Buffered;
use crate::operators::common::rows;
use crate::operators::join::sideways::{self, Sideways};

/// What one instance of a gather is holding.
#[derive(Debug)]
pub(crate) struct Gathering {
    rows: Vec<Vec<Value>>,
    charged: Reservation,
    /// What the vector holding the rows has been charged for, so that its doubling is charged once
    /// per growth rather than once per chunk. See [`rows::capacity`].
    counted: u64,
}

/// Reads one chunk into rows and charges what they took.
///
/// The charge happens once per chunk rather than once per row, so a query passes its limit by up to
/// a chunk of rows before it is told. That is the same granularity the cancellation check runs at
/// and for the same reason: a thousand rows is a bounded overshoot and a check per row is a branch
/// in the row loop.
///
/// Shared with the set operation, which gathers its left side the same way and then does something
/// with it, because two copies of this loop would be two places to get the charging wrong.
///
/// # Errors
///
/// [`brew_common::ErrorCode::OutOfMemory`] when the rows pass the limit.
pub(crate) fn take(chunk: &Chunk, local: &mut Gathering) -> Result<()> {
    let mut taken = 0;
    // row at a time: this is the `Vec<Vec<Value>>` layout `rows` documents, and section 7.4's row
    // prefix with a payload beside it replaces it everywhere at once.
    for row in 0..chunk.len() {
        let values: Vec<Value> = chunk.row(row).collect();
        taken += rows::heap(&values);
        local.rows.push(values);
    }
    local.charged.grow(taken)?;
    let slots = u64::try_from(local.rows.capacity() * size_of::<Vec<Value>>()).unwrap_or(u64::MAX);
    rows::capacity(slots, &mut local.counted, &mut local.charged)
}

/// A sink that keeps every chunk it is given, as the chunk it was given.
///
/// The other sink in this file takes its input apart into rows, which is what an operator that
/// decides one row at a time needs. An operator that replays its side as it stands does not: a cross
/// product pairs one left row with a whole right chunk, so taking those chunks apart and building
/// them again would be a copy of the whole side for nothing. Same edge, same shape, different thing
/// kept.
///
/// A join takes this one too, for a reason that is nearly the opposite and comes out the same. It
/// reads its gathered side by position rather than in order, once to build its table and then once
/// per match, so what it wants is columns it can gather out of. Rows would be an allocation apiece
/// on the way in and a transpose back into columns on the way out. See `Build`.
///
/// What it fills is a [`Buffered`], because that is already the source that reads finished chunks
/// back out and there is no reason for a second one.
///
/// A join also asks it what its key column turned out to hold. See [`Sideways`], and see
/// `Keep::fill` for what that costs.
#[derive(Debug)]
pub(crate) struct Keep<'a> {
    memory: Memory,
    input: Mutex<Result<Option<KeptChunks>>>,
    /// The runtime filter of the join this side is about to be looked up by, where the operator on
    /// the other side of the dependency edge is a join that can use one. Empty for everything else,
    /// including every cross product, which is the other operator that keeps its side this way.
    sideways: Option<Arc<Sideways<'a>>>,
    /// Whether the order the chunks arrive in is part of what the operator above reads out of them.
    ///
    /// It decides whether the pipeline that fills this may run on more than one thread, because the
    /// order chunks are kept in is the order the threads finished in and one thread is the only way
    /// to make that the order they were produced in.
    ordered: bool,
}

/// Combine the chunks and their reservations under the same lock so an abort drops both.
#[derive(Debug)]
struct KeptChunks {
    /// Finalization consumes the publisher along with the input. A finished sink
    /// must not keep the result alive after all its consumers have gone.
    out: Buffered,
    chunks: Vec<Chunk>,
    charged: Vec<Reservation>,
}

/// What one instance of a keep is holding.
#[derive(Debug)]
pub(crate) struct Kept {
    chunks: Vec<Chunk>,
    charged: Reservation,
}

impl Kept {
    /// Skip empty batches and charge before either cloning or moving the input.
    fn reserve(&mut self, chunk: &Chunk) -> Result<bool> {
        if chunk.is_empty() {
            return Ok(false);
        }
        self.charged.grow(u64::try_from(chunk.footprint()).unwrap_or(u64::MAX))?;
        Ok(true)
    }
}

fn finished() -> Error {
    Error::internal("kept chunks already finalized")
}

impl<'a> Keep<'a> {
    /// A keep and the source its chunks come out of, for an operator that replays them in order.
    pub(crate) fn new(memory: &Memory) -> (Self, Buffered) {
        Self::watching(memory, None, true)
    }

    /// The same, with a join's runtime filter to fill on the way past, and with the order the
    /// chunks arrive in said either way.
    pub(crate) fn watching(
        memory: &Memory,
        sideways: Option<Arc<Sideways<'a>>>,
        ordered: bool,
    ) -> (Self, Buffered) {
        let out = Buffered::new();
        let keep = Self {
            memory: memory.clone(),
            input: Mutex::new(Ok(Some(KeptChunks {
                out: out.clone(),
                chunks: Vec::new(),
                charged: Vec::new(),
            }))),
            sideways,
            ordered,
        };
        (keep, out)
    }

    /// Take the combined input for finalization, including any reservations for it.
    fn take_input(&self) -> Result<KeptChunks> {
        let mut input = self.input.lock().map_err(poisoned)?;
        input.as_mut().map_err(|error| error.clone())?.take().ok_or_else(finished)
    }

    /// Publish a subset of the ordered input. Whole chunks move unchanged, while a
    /// boundary selection can add dictionary storage even when it returns fewer rows.
    pub(crate) fn finish_subset(
        &self,
        select: impl FnOnce(Vec<Chunk>, u64) -> Result<Vec<Chunk>>,
    ) -> Result<()> {
        let KeptChunks { out, chunks, mut charged } = self.take_input()?;
        let rows = chunks.iter().map(|chunk| chunk.len() as u64).sum();
        let kept = select(chunks, rows)?;
        let bytes = kept.iter().map(|chunk| chunk.footprint() as u64).sum::<u64>();
        let held = charged.iter().map(Reservation::bytes).sum::<u64>();
        if bytes > held {
            charged
                .first_mut()
                .ok_or_else(|| Error::internal("uncharged subset of kept chunks"))?
                .grow(bytes - held)?;
        } else if bytes < held && kept.iter().map(|chunk| chunk.len() as u64).sum::<u64>() < rows {
            // A live input alias can temporarily reduce a shared page's footprint.
            // Only release a reservation if the selection actually removed rows.
            let mut release = held - bytes;
            for charge in &mut charged {
                let bytes = charge.bytes().min(release);
                charge.shrink(bytes);
                release -= bytes;
            }
        }
        out.fill_charged(kept, charged)
    }

    /// Fills the runtime filter from the chunks this side turned out to hold.
    ///
    /// One evaluation of the key expression and one hash per chunk, over the side that is going
    /// into the hash table. That is the same expression the table itself is built on and so it is
    /// evaluated twice, once here and once there, which is a pass over the smaller side of the join
    /// to save reading part of the larger one. The alternative is building the table here instead of
    /// at the first probe, which is a better answer and a larger change than this one.
    ///
    /// Here rather than in [`Sink::sink`] because the filter is sized from the exact row count, and
    /// the exact row count is what a side has only once it is finished.
    fn fill(&self, chunks: &[Chunk], threads: &Lease<'_>) -> Result<()> {
        let Some(sideways) = self.sideways.as_ref() else { return Ok(()) };
        let Some(keyed) = sideways.keyed() else { return Ok(()) };
        sideways.found(sideways::found_for_on(
            keyed,
            sideways.exact(),
            chunks,
            sideways.is_wanted(),
            sideways.placed(),
            threads,
        )?);
        Ok(())
    }
}

impl Sink for Keep<'_> {
    type Local = Kept;

    fn local(&self) -> Kept {
        Kept { chunks: Vec::new(), charged: self.memory.reservation() }
    }

    /// Whichever the caller said, because the two operators that keep a side this way want opposite
    /// things from it.
    ///
    /// A cross product pairs each left row with these chunks one after another and a positional
    /// join pairs row `n` with row `n`, so for those the order the chunks arrive in is the answer
    /// and one thread is what keeps it the order they were produced in. A hash join reads them by
    /// position through a table it built itself, so the order decides which of two equal rows comes
    /// out first and nothing else, which is a thing SQL does not promise and which the driving side
    /// of the same join has been deciding on several threads all along.
    ///
    /// The difference this makes is the whole build side of a hash join, because a sink that refuses
    /// to run twice pins the pipeline it ends, and that pipeline is a scan and a filter over the
    /// larger part of a fact table. On TPC-H at SF1 it was 60 ms of a 65 ms query, on one core of
    /// ten, doing work the same scan does in 6 ms when nothing is asking it for a hash table.
    fn parallel(&self) -> bool {
        !self.ordered
    }

    fn sink(&self, chunk: &Chunk, local: &mut Kept) -> Result<Progress> {
        if local.reserve(chunk)? {
            local.chunks.push(chunk.clone());
        }
        Ok(Progress::More)
    }

    fn sink_taking(&self, chunk: &mut Chunk, local: &mut Kept) -> Result<Progress> {
        if local.reserve(chunk)? {
            local.chunks.push(std::mem::replace(chunk, Chunk::empty(&[])));
        }
        Ok(Progress::More)
    }

    fn combine(&self, local: Kept) -> Result<()> {
        let mut input = self.input.lock().map_err(poisoned)?;
        let kept = input.as_mut().map_err(|error| error.clone())?.as_mut().ok_or_else(finished)?;
        kept.chunks.extend(local.chunks);
        kept.charged.push(local.charged);
        Ok(())
    }

    fn abort(&self, error: &Error) {
        if let Ok(mut input) = self.input.lock()
            && matches!(*input, Ok(Some(_)))
        {
            *input = Err(error.clone());
        }
    }

    fn finalize_degree(&self, ceiling: usize) -> usize {
        if self.sideways.is_some() { ceiling } else { 1 }
    }

    fn finalize(&self, threads: &Lease<'_>) -> Result<()> {
        let KeptChunks { out, chunks, charged } = self.take_input()?;
        // Before the chunks are handed on, because handing them on is what lets the pipeline that
        // depends on this one start, and the scan in that pipeline reads the filter as it starts.
        self.fill(&chunks, threads)?;
        out.fill_charged(chunks, charged)
    }
}

/// A fresh instance's state, for an operator that gathers one of its sides itself.
pub(crate) fn gathering(memory: &Memory) -> Gathering {
    Gathering { rows: Vec::new(), charged: memory.reservation(), counted: 0 }
}

/// What an instance gathered, and what it was charged for it.
pub(crate) fn into_parts(local: Gathering) -> (Vec<Vec<Value>>, Reservation) {
    (local.rows, local.charged)
}

fn poisoned<T>(_: T) -> Error {
    Error::internal("a thread panicked while holding the rows an operator gathered")
}

/// One left row repeated across a chunk of the right side.
///
/// The left half is constant vectors, so pairing one left row with a thousand right ones costs one
/// value per left column rather than a thousand.
pub(crate) fn widen(
    left_row: &[Value],
    left_types: &[LogicalType],
    right: &Chunk,
) -> Result<Chunk> {
    let rows = right.len();
    let mut columns: Vec<Vector> = left_row
        .iter()
        .zip(left_types)
        .map(|(value, ty)| Vector::constant(ty.clone(), value.clone(), rows))
        .collect();
    columns.extend(right.columns().iter().cloned());
    Chunk::with_rows(columns, rows)
}

#[cfg(test)]
mod tests {
    use brew_common::{LogicalType, Memory};
    use brew_vector::{Data, Vector};

    use super::{Chunk, Keep, Sink};

    fn chunk(values: &[i32]) -> Chunk {
        let column = Vector::flat(LogicalType::Integer, Data::Int32(values.to_vec().into()))
            .expect("integers are an i32 layout");
        Chunk::new(vec![column]).expect("one column is one length")
    }

    /// What goes in comes back as the chunks it went in as, and an empty
    /// one is not one of them, because an operator replaying this side would pair every row it has
    /// with it and produce nothing each time.
    #[test]
    fn a_keep_holds_the_chunks_it_was_given_and_drops_the_empty_ones() {
        let memory = Memory::unlimited();
        let (keep, out) = Keep::new(&memory);

        let mut local = keep.local();
        keep.sink(&chunk(&[1, 2]), &mut local).expect("two rows");
        keep.sink(&Chunk::empty(&[LogicalType::Integer]), &mut local).expect("no rows");
        keep.sink(&chunk(&[3]), &mut local).expect("one row");
        keep.combine(local).expect("the one instance");
        keep.finalize(&brew_pipeline::Lease::alone()).expect("the chunks");

        assert_eq!(out.len().expect("readable"), 2);
        assert_eq!(out.at(0).expect("readable").expect("the first").len(), 2);
        assert_eq!(out.at(1).expect("readable").expect("the second").len(), 1);
    }

    /// What a keep charged stays charged after it finishes, for as long as the chunks can be read,
    /// and goes with them when the one reader that turns them into something else takes them.
    #[test]
    fn the_charge_for_kept_chunks_goes_with_them() {
        let memory = Memory::unlimited();
        let (keep, out) = Keep::new(&memory);

        let mut local = keep.local();
        keep.sink(&chunk(&[1, 2, 3]), &mut local).expect("three rows");
        keep.combine(local).expect("the one instance");
        keep.finalize(&brew_pipeline::Lease::alone()).expect("the chunks");
        assert!(memory.used() > 0, "the chunks are still charged once they are finished");

        let (chunks, charged) = out.take().expect("readable");
        assert_eq!(chunks.len(), 1);
        assert!(memory.used() > 0, "and until the caller lets them go");
        drop((chunks, charged));
        assert_eq!(memory.used(), 0);
        assert_eq!(out.len().expect("readable"), 0, "nothing is left for another handle");
    }

    /// The pipeline asks its sink whether it may run twice, and a keep answers with what the
    /// operator above it does with the order. The one that replays the chunks in order says no, and
    /// saying no pins a whole scan to one thread, so the two answers are worth pinning down here
    /// rather than only in the builder that chooses between them.
    #[test]
    fn a_keep_runs_on_one_thread_only_where_the_order_it_keeps_is_the_answer() {
        let memory = Memory::unlimited();

        let (replayed, _) = Keep::new(&memory);
        assert!(!replayed.parallel(), "a cross product pairs a row with these chunks in order");

        let (looked_up, _) = Keep::watching(&memory, None, false);
        assert!(looked_up.parallel(), "a hash join reads these through a table of its own");
    }

    #[test]
    fn abort_releases_input_and_rejects_late_workers() -> brew_common::Result<()> {
        let memory = Memory::unlimited();
        let (keep, out) = Keep::new(&memory);
        let mut local = keep.local();
        keep.sink(&chunk(&[1]), &mut local)?;
        keep.combine(local)?;
        keep.abort(&brew_common::Error::internal("cancelled"));
        assert_eq!(memory.used(), 0);
        assert!(keep.combine(keep.local()).is_err());
        assert!(keep.finalize(&brew_pipeline::Lease::alone()).is_err());
        assert!(out.is_empty()?);
        Ok(())
    }
}
