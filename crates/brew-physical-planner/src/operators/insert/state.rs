//! A worker owns its input until combine. Failure drops it without exposing a prefix.
use brew_common::{Error, Memory, Reservation, Result};
use brew_logical_planner::InsertTarget;
use brew_storage::engine::{TableStorage, TxnContext};
use brew_vector::Chunk;
use std::sync::{Arc, Mutex};

/// Complete input, taken exactly once after the driver releases its lease.
#[derive(Debug)]
pub struct InsertBatch {
    /// Evaluated rows in delivery order.
    pub chunks: Vec<Chunk>,
    pub(super) held: Reservation,
    pub(super) pending: Option<super::write::PendingWriter>,
    pub(super) rows: usize,
}

impl InsertBatch {
    /// Retain the rows selected by ON CONFLICT before applying ordinary constraints.
    ///
    /// # Errors
    /// An external writer cannot revisit input it has already received.
    pub fn select(&mut self, chunks: Vec<Chunk>) -> Result<()> {
        if self.pending.is_some() {
            return Err(Error::internal("cannot select writer input twice"));
        }
        self.rows = chunks.iter().map(Chunk::len).sum();
        self.chunks = chunks;
        Ok(())
    }
}

/// Input collected by a worker. Generic inserts currently use one ordered worker.
#[derive(Debug)]
pub enum InsertLocalState {
    /// Ordered, in-memory batches.
    Buffered(InsertBatch),
    /// One private lane of an initial file load.
    Streaming(Box<dyn brew_storage::persisted::PersistedStreamLane>),
}

#[derive(Debug)]
pub(super) enum Phase {
    Created,
    Receiving,
    StreamReady,
    Combined(InsertBatch),
    Sealed(InsertBatch),
    Taken,
}

/// Shared only by workers of the current execution.
#[derive(Debug)]
pub struct InsertGlobalState {
    pub(super) writer: Option<(Arc<dyn TableStorage>, TxnContext)>,
    pub(super) received: std::sync::atomic::AtomicU64,
    pub(super) defer: bool,
    pub(super) native: Option<super::native::Native>,
    target: InsertTarget,
    pub(super) memory: Memory,
    pub(super) phase: Mutex<Phase>,
}

impl InsertGlobalState {
    pub(super) fn new(target: InsertTarget, memory: &Memory) -> Self {
        Self {
            received: std::sync::atomic::AtomicU64::new(0),
            native: None,
            writer: None,
            defer: false,
            target,
            memory: memory.clone(),
            phase: Mutex::new(Phase::Created),
        }
    }
    /// One ordered consumer for the ordinary row storage path.
    #[must_use]
    pub fn buffered(target: InsertTarget, memory: &Memory) -> Arc<Self> {
        Arc::new(Self::new(target, memory))
    }

    /// Bind a TableWriter destination. Defer delivery when constraints or a
    /// transition table require access to the whole set of rows before publication.
    #[must_use]
    pub fn external(
        target: InsertTarget,
        memory: &Memory,
        storage: Arc<dyn TableStorage>,
        txn: TxnContext,
        defer: bool,
    ) -> Arc<Self> {
        Arc::new(Self { writer: Some((storage, txn)), defer, ..Self::new(target, memory) })
    }

    /// Bind the private stream provided by the transaction coordinator.
    #[must_use]
    pub fn streaming(
        target: InsertTarget,
        memory: &Memory,
        stream: Arc<dyn brew_storage::persisted::PersistedStreamWriter>,
        keys: Vec<brew_storage::KeySpec>,
    ) -> Arc<Self> {
        Arc::new(Self {
            native: Some(super::native::Native::new(stream, keys, memory)),
            ..Self::new(target, memory)
        })
    }

    /// Authorize publication once and only for the stream this execution finished.
    ///
    /// # Errors
    /// Reject a different writer or unfinished input.
    pub fn take_stream(
        &self,
        writer: &Arc<dyn brew_storage::persisted::PersistedStreamWriter>,
    ) -> Result<()> {
        let mut phase = self.lock()?;
        if !matches!(*phase, Phase::StreamReady)
            || !self.native.as_ref().is_some_and(|n| Arc::ptr_eq(&n.stream, writer))
        {
            return Err(Error::internal("Insert has no completed stream"));
        }
        *phase = Phase::Taken;
        Ok(())
    }
    /// Number of rows received by this execution, including conflict candidates.
    #[must_use]
    pub fn received(&self) -> u64 {
        self.received.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The immutable target this execution was prepared for.
    #[must_use]
    pub fn target(&self) -> &InsertTarget {
        &self.target
    }

    pub(super) fn lock(&self) -> Result<std::sync::MutexGuard<'_, Phase>> {
        self.phase.lock().map_err(|_| Error::internal("poisoned Insert state"))
    }

    /// Take the input after successful finalization. Publication belongs to the transaction.
    ///
    /// # Errors
    /// An unfinished or previously consumed execution cannot produce a batch.
    pub fn take(&self) -> Result<InsertBatch> {
        let mut phase = self.lock()?;
        if !matches!(*phase, Phase::Sealed(_)) {
            return Err(Error::internal("Insert has no sealed input"));
        }
        let Phase::Sealed(batch) = std::mem::replace(&mut *phase, Phase::Taken) else {
            unreachable!()
        };
        Ok(batch)
    }
}
