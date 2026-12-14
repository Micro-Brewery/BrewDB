//! Literal data shared by Dummy and Values.
use brew_common::{Error, Result};
use brew_pipeline::{GlobalSourceState, Morsel, Progress};
use brew_vector::Chunk;
use std::sync::atomic::{AtomicU64, Ordering};
/// Prepared constants. Row counts remain explicit even when a row has no columns.
#[derive(Debug)]
pub(crate) struct LiteralRows {
    next: AtomicU64,
    chunks: Vec<Chunk>,
}

impl LiteralRows {
    pub(crate) fn new(chunks: Vec<Chunk>) -> Self {
        Self { next: AtomicU64::new(0), chunks }
    }
}

impl GlobalSourceState for LiteralRows {
    fn morsel(&self) -> Option<Morsel> {
        let index = self.next.fetch_add(1, Ordering::Relaxed);
        (index < self.chunks.len() as u64).then(|| Morsel::new(index, index, index + 1))
    }

    fn morsels(&self, _threads: usize, _weight: usize) -> Option<usize> {
        Some(self.chunks.len())
    }

    fn read(&self, morsel: &mut Morsel, out: &mut Chunk) -> Result<Progress> {
        *out = self
            .chunks
            .get(morsel.cursor() as usize)
            .ok_or_else(|| Error::internal("literal row chunk out of range"))?
            .clone();
        morsel.advance(1);
        Ok(Progress::Done)
    }
}
