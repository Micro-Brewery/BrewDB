//! A fresh cursor over immutable, already evaluated batches.
use std::sync::Arc;

use brew_common::{Field, Result};
use brew_logical_planner::ChunkScan;
use brew_storage::table_scanner::{
    LocalScanCursor, MorselPlan, ScanHints, ScanStatus, TableScanner,
};
use brew_vector::Chunk;

#[derive(Debug)]
pub(crate) struct Batches(pub ChunkScan);

impl TableScanner for Batches {
    fn name(&self) -> &'static str {
        "ChunkScan"
    }
    fn schema(&self) -> &[Field] {
        &self.0.fields
    }
    fn prepare(&self, _: &ScanHints) -> Result<MorselPlan> {
        Ok(MorselPlan {
            max_threads: 1,
            morsel_count: Some(1),
            estimated_rows: Some(self.0.chunks.iter().map(|c| c.len() as u64).sum()),
        })
    }
    fn init_local(&self) -> Result<Box<dyn LocalScanCursor>> {
        Ok(Box::new(Cursor { chunks: self.0.chunks.clone(), next: 0 }))
    }
}
#[derive(Debug)]
struct Cursor {
    chunks: Arc<[Chunk]>,
    next: usize,
}
impl LocalScanCursor for Cursor {
    fn next_chunk(&mut self, out: &mut Chunk) -> Result<ScanStatus> {
        while let Some(chunk) = self.chunks.get(self.next) {
            self.next += 1;
            if !chunk.is_empty() {
                *out = chunk.clone();
                return Ok(ScanStatus::HaveMore);
            }
        }
        Ok(ScanStatus::Finished)
    }
}
