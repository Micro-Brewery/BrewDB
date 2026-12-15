//! The compiled driver's ordered, single-instance output. A final LIMIT is applied
//! before delivery so its producer can stop without collecting the preceding stage.
use std::sync::Mutex;

use brew_common::{Cancel, Error, Result};
use brew_pipeline::{GlobalSinkState, OrderedDelivery, Progress};
use brew_vector::{Chunk, Selection};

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
