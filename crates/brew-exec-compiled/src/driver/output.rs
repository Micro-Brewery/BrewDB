//! The compiled driver's ordered, single-instance output. A final LIMIT is applied
//! before delivery so its producer can stop without collecting the preceding stage.
use std::sync::Mutex;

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
    /// Generated columns and the rows rebuilt by sort and marked joins own
    /// their buffers. Limit inherits its input's ownership, even when a
    /// partial batch wraps an owned vector in a dictionary.
    pub(super) fn new(chunks: Vec<Chunk>, held: Option<Reservation>) -> Result<Self> {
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

/// A stage either feeds the next stage or calls the consumer, never both.
pub(super) fn emit(
    target: Option<&Output<'_>>,
    out: &mut Vec<Chunk>,
    batch: Chunk,
) -> Result<bool> {
    if let Some(target) = target {
        Ok(target.push(batch)? == Progress::Done)
    } else {
        out.push(batch);
        Ok(false)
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
