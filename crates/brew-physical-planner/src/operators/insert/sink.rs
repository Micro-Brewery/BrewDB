//! The same terminal consumer for vectorized pipelines and compiled output.
use brew_common::{Error, Result};
use brew_logical_planner::InsertTarget;
use brew_pipeline::{Lease, Morsel, Progress, Sink};
use brew_storage::engine::{LocalTableWriter, WriteCapabilities, WriteWorkers};
use brew_vector::Chunk;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};

#[derive(Debug, PartialEq)]
enum Phase {
    Created,
    Prepared,
    Receiving(usize),
    Sealed,
    Taken,
}

/// One worker's private input. The owner keeps concurrent executions separate.
#[derive(Debug)]
pub struct InsertLocalState {
    owner: Arc<Mutex<Phase>>,
    writer: Box<dyn LocalTableWriter>,
}

/// Only the input side of a write is available to the pipeline.
#[derive(Debug)]
pub struct InsertGlobalState {
    target: InsertTarget,
    workers: Arc<dyn WriteWorkers>,
    capabilities: WriteCapabilities,
    received: AtomicU64,
    phase: Arc<Mutex<Phase>>,
}

impl InsertGlobalState {
    /// Bind this execution to its private workers.
    pub fn new(target: InsertTarget, workers: Arc<dyn WriteWorkers>) -> Self {
        Self {
            target,
            capabilities: workers.capabilities(),
            workers,
            received: AtomicU64::new(0),
            phase: Arc::new(Mutex::new(Phase::Created)),
        }
    }

    /// Number of input rows, including conflict candidates.
    #[must_use]
    pub fn received(&self) -> u64 {
        self.received.load(Ordering::Relaxed)
    }

    /// The immutable target this execution was prepared for.
    #[must_use]
    pub fn target(&self) -> &InsertTarget {
        &self.target
    }

    fn transition(&self, from: Phase, to: Phase) -> Result<()> {
        let mut phase = self.phase.lock().map_err(|_| Error::internal("poisoned Insert state"))?;
        if *phase != from {
            return Err(Error::internal("unexpected Insert phase"));
        }
        *phase = to;
        Ok(())
    }

    /// Release the sealed input to its owner exactly once.
    ///
    /// # Errors
    /// Reject an unfinished execution or a different destination.
    pub fn take(&self, owner: &Arc<dyn WriteWorkers>) -> Result<()> {
        if !Arc::ptr_eq(owner, &self.workers) {
            return Err(Error::internal("mismatched Insert destination"));
        }
        self.transition(Phase::Sealed, Phase::Taken)
    }

    fn receive(&self, local: &mut InsertLocalState, chunk: Chunk) -> Result<Progress> {
        let chunk = chunk.settled()?;
        if !chunk.is_empty() {
            let rows = chunk.len() as u64;
            local.writer.push(chunk)?;
            self.received.fetch_add(rows, Ordering::Relaxed);
        }
        Ok(Progress::More)
    }
}

impl Sink for InsertGlobalState {
    type Local = InsertLocalState;
    fn parallel(&self) -> bool {
        self.capabilities.parallel
    }
    fn keeps_morsels(&self) -> bool {
        self.capabilities.keeps_morsels
    }
    fn gather(&self) -> usize {
        self.capabilities.gather_rows
    }
    fn prepare(&self, _: &Lease<'_>) -> Result<()> {
        self.transition(Phase::Created, Phase::Prepared)
    }
    fn local(&self) -> Self::Local {
        // A join may start another worker to drain unmatched rows after
        // the initial workers have all combined.
        if let Ok(mut phase) = self.phase.lock() {
            match &mut *phase {
                Phase::Prepared => *phase = Phase::Receiving(1),
                Phase::Receiving(active) => *active += 1,
                _ => {}
            }
        }
        InsertLocalState { owner: self.phase.clone(), writer: self.workers.clone().local() }
    }
    fn at(&self, morsel: &Morsel, local: &mut Self::Local) -> Result<()> {
        local.writer.start_morsel(morsel.index())
    }
    fn sink(&self, chunk: &Chunk, local: &mut Self::Local) -> Result<Progress> {
        self.receive(local, chunk.clone())
    }
    fn sink_taking(&self, chunk: &mut Chunk, local: &mut Self::Local) -> Result<Progress> {
        self.receive(local, std::mem::replace(chunk, Chunk::empty(&[])))
    }
    fn combine(&self, local: Self::Local) -> Result<()> {
        if !Arc::ptr_eq(&local.owner, &self.phase) {
            return Err(Error::internal("unexpected Insert worker"));
        }
        local.writer.finish()?;
        let mut phase = self.phase.lock().map_err(|_| Error::internal("poisoned Insert state"))?;
        let Phase::Receiving(active) = &mut *phase else {
            return Err(Error::internal("Insert worker outside input phase"));
        };
        *active = active.checked_sub(1).ok_or_else(|| Error::internal("extra Insert worker"))?;
        Ok(())
    }
    fn finalize(&self, _: &Lease<'_>) -> Result<()> {
        self.transition(Phase::Receiving(0), Phase::Sealed)
    }
}
