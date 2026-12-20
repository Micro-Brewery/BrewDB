//! The compiled driver's ordered, single-instance output. A final LIMIT is applied
//! before delivery so its producer can stop without collecting the preceding stage.
use std::sync::Mutex;

use brew_common::memory::reserved_vec;
use brew_common::{Cancel, Error, Reservation, Result};
use brew_pipeline::{GlobalSinkState, OrderedDelivery, Progress};
use brew_vector::{Chunk, Selection};

/// Materialized rows of a single stage. Keep the charge beside the chunks
/// across the driver's single-consumer take, including during sink callbacks.
#[derive(Default)]
pub(super) struct StageOutput {
    pub(super) chunks: Vec<Chunk>,
    pub(super) held: Option<Reservation>,
}

impl StageOutput {
    /// All workers have finished. Publish their reservation without releasing
    /// or reserving any bytes again.
    pub(super) fn new(chunks: Vec<Chunk>, held: Option<Mutex<Reservation>>) -> Result<Self> {
        let held = held
            .map(Mutex::into_inner)
            .transpose()
            .map_err(|_| Error::internal("stage reservation poisoned"))?;
        Ok(Self { chunks, held })
    }

    /// Only Limit changes the footprint of batches it inherits, for example
    /// when a partial batch wraps an owned vector in a dictionary.
    pub(super) fn limited(chunks: Vec<Chunk>, held: Option<Reservation>) -> Result<Self> {
        let Some(mut held) = held else {
            return Ok(Self { chunks, held: None });
        };
        // footprint includes the occupied Chunk slots. Count spare slots once.
        let spare = (chunks.capacity() - chunks.len()) * size_of::<Chunk>();
        let bytes = chunks.iter().try_fold(spare, |n, chunk| {
            n.checked_add(chunk.footprint())
                .ok_or_else(|| Error::out_of_memory("compiled stage output too large"))
        })?;
        // Adjust the incoming reservation in place. A slice can add codes
        // while retaining the original data, or discard entire batches.
        let bytes = bytes as u64;
        let before = held.bytes();
        if bytes > before {
            held.grow(bytes - before)?;
        } else if bytes < before {
            held.shrink(before - bytes);
        }
        Ok(Self { chunks, held: Some(held) })
    }

    /// A pipeline or fetch consumes one batch at a time. IntoIter keeps
    /// the entire slot allocation until the last batch or an early stop.
    pub(super) fn consume(self, mut push: impl FnMut(&Chunk) -> Result<bool>) -> Result<()> {
        let Self { chunks, mut held } = self;
        for chunk in chunks {
            if push(&chunk)? {
                break;
            }
            if let Some(held) = &mut held {
                let payload = chunk.footprint() - size_of::<Chunk>();
                drop(chunk);
                held.shrink(payload as u64);
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
pub(super) struct Output<'a> {
    cancel: &'a Cancel,
    state: Mutex<State<'a>>,
}

#[derive(Debug)]
struct State<'a> {
    delivery: OrderedDelivery<'a>,
    limit: Limit,
}

impl<'a> Output<'a> {
    pub(super) fn prepare(
        sink: &'a dyn GlobalSinkState,
        cancel: &'a Cancel,
        limit: Limit,
    ) -> Result<Self> {
        let state = State { delivery: OrderedDelivery::prepare(sink, cancel)?, limit };
        Ok(Self { cancel, state: Mutex::new(state) })
    }

    pub(super) fn push(&self, chunk: Chunk) -> Result<Progress> {
        self.cancel.check()?;
        let mut state = self.state.lock().map_err(|_| Error::internal("output state poisoned"))?;
        if let Some(batch) = state.limit.take(chunk)? {
            let progress = state.delivery.push(batch)?;
            if progress == Progress::Done {
                return Ok(Progress::Done);
            }
        }
        Ok(if state.limit.done() { Progress::Done } else { Progress::More })
    }

    pub(super) fn finish(self) -> Result<()> {
        self.cancel.check()?;
        let state =
            self.state.into_inner().map_err(|_| Error::internal("output state poisoned"))?;
        state.delivery.finish()
    }
}

/// A stage has a single destination. All parallel producers borrow the same
/// reservation from the driver, which moves it into StageOutput after finish.
/// Only accounting takes the lock, never a sort, sink call or generated code.
#[derive(Clone, Copy)]
pub(super) enum Destination<'a, 'sink> {
    Stream(&'a Output<'sink>),
    Retain(&'a Mutex<Reservation>),
    /// Final materialization, host pages, or a Limit transferring its input.
    Collect,
}

impl Destination<'_, '_> {
    pub(super) fn buffer(self, capacity: usize) -> Result<Vec<Chunk>> {
        match self {
            Self::Stream(_) => Ok(Vec::new()),
            Self::Collect => Ok(Vec::with_capacity(capacity)),
            Self::Retain(held) => {
                let mut held =
                    held.lock().map_err(|_| Error::internal("stage reservation poisoned"))?;
                reserved_vec(capacity, &mut held)
            }
        }
    }

    pub(super) fn emit(self, out: &mut Vec<Chunk>, batch: Chunk) -> Result<bool> {
        if let Self::Stream(target) = self {
            return Ok(target.push(batch)? == Progress::Done);
        }
        self.push(out, batch)?;
        Ok(false)
    }

    /// Charge a completed batch before keeping it. The vector owns all its
    /// slots, including any spare capacity. A failure aborts the stage.
    pub(super) fn push(self, out: &mut Vec<Chunk>, batch: Chunk) -> Result<()> {
        if let Self::Retain(held) = self {
            let before = out.capacity();
            out.try_reserve(1)
                .map_err(|_| Error::out_of_memory("compiled stage output too large"))?;
            let payload = batch.footprint() - size_of::<Chunk>();
            let bytes = payload + (out.capacity() - before) * size_of::<Chunk>();
            held.lock()
                .map_err(|_| Error::internal("stage reservation poisoned"))?
                .grow(bytes as u64)?;
        }
        out.push(batch);
        Ok(())
    }

    /// Moving already charged batches can change their slot capacity, never
    /// their payload. The source allocation goes away before we return.
    pub(super) fn append(self, out: &mut Vec<Chunk>, mut other: Vec<Chunk>) -> Result<()> {
        let before = out.capacity() + other.capacity();
        out.append(&mut other);
        drop(other);
        self.resize_slots(before, out.capacity())
    }

    pub(super) fn resize_slots(self, before: usize, after: usize) -> Result<()> {
        if let Self::Retain(held) = self
            && before != after
        {
            let bytes = (before.abs_diff(after) * size_of::<Chunk>()) as u64;
            let mut held =
                held.lock().map_err(|_| Error::internal("stage reservation poisoned"))?;
            if after > before {
                held.grow(bytes)?;
            } else {
                held.shrink(bytes);
            }
        }
        Ok(())
    }

    pub(super) fn combine(self, parts: Vec<Result<Vec<Chunk>>>) -> Result<Vec<Chunk>> {
        let parts = parts.into_iter().collect::<Result<Vec<_>>>()?;
        let mut out = self.buffer(parts.len())?;
        for part in parts {
            self.append(&mut out, part)?;
        }
        Ok(out)
    }
}

#[derive(Debug)]
pub(super) struct Limit {
    skip: usize,
    left: usize,
}

impl Limit {
    pub(super) fn new(count: Option<u64>, offset: u64) -> Self {
        Self {
            skip: usize::try_from(offset).unwrap_or(usize::MAX),
            left: count.and_then(|n| usize::try_from(n).ok()).unwrap_or(usize::MAX),
        }
    }

    pub(super) fn done(&self) -> bool {
        self.left == 0
    }

    pub(super) fn take(&mut self, chunk: Chunk) -> Result<Option<Chunk>> {
        let n = chunk.len();
        if self.done() || self.skip >= n {
            self.skip = self.skip.saturating_sub(n);
            return Ok(None);
        }
        let start = std::mem::take(&mut self.skip);
        let end = n.min(start.saturating_add(self.left));
        self.left -= end - start;
        if start == 0 && end == n {
            return Ok(Some(chunk));
        }
        let at = (start..end).map(|i| i as u32).collect();
        Ok(Some(chunk.select(&Selection::from_indices(at))?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use brew_common::memory::MemoryControl;
    use brew_common::{LogicalType, Memory};

    #[test]
    fn publishing_merged_parts_needs_no_new_credit() -> Result<()> {
        let parent = Memory::unlimited();
        let memory = MemoryControl::new(None, Some(&parent));
        let held = Mutex::new(memory.reservation());
        let destination = Destination::Retain(&held);
        let mut parts = Vec::new();
        let batch = || Chunk::empty(&[LogicalType::Integer]);
        let payload = batch().footprint() - size_of::<Chunk>();
        for capacity in [1, 3, 5] {
            let mut part = destination.buffer(capacity)?;
            let before = memory.used();
            destination.push(&mut part, batch())?;
            assert_eq!(memory.used(), before + payload as u64);
            parts.push(Ok(part));
        }
        let chunks = destination.combine(parts)?;
        let slots = chunks.capacity() * size_of::<Chunk>();
        let mut bytes = (slots + 3 * payload) as u64;
        assert_eq!(parent.used(), bytes);

        // Even releasing then regrowing the exact same charge must fail
        // under this limit. Publishing and consuming only move or shrink it.
        memory.set_limit(Some(0));
        let output = StageOutput::new(chunks, Some(held))?;
        output.consume(|_| {
            assert_eq!(memory.used(), bytes);
            assert_eq!(parent.used(), bytes);
            bytes -= payload as u64;
            Ok(false)
        })?;
        assert_eq!(bytes, slots as u64);
        assert_eq!((memory.used(), parent.used()), (0, 0));
        Ok(())
    }
}
