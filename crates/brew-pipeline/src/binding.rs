//! Bind an immutable operator to one execution's state, without another operator tree.

use crate::{Morsel, Progress, Source, Stream};
use brew_common::Result;
use brew_vector::Chunk;
use std::{fmt::Debug, sync::Arc};

/// Source behavior implemented by a reusable physical operator.
///
/// Borrowed readers and mutable progress belong to `State`, created afresh per execution.
pub trait SourceOperator: Debug + Send + Sync + 'static {
    /// Storage access and progress for a single execution, shared by its workers.
    type State<'a>: Debug + Send + Sync + 'a;
    /// Take the next work unit from this execution.
    fn morsel(&self, state: &Self::State<'_>) -> Option<Morsel>;
    /// Determine work partitioning after this pipeline's dependencies have finished.
    fn morsels(&self, state: &Self::State<'_>, threads: usize, weight: usize) -> Option<usize>;
    /// Pass on the sink's preferred read size.
    fn gather(&self, state: &Self::State<'_>, rows: usize);
    /// Fill a chunk from this execution's reader.
    ///
    /// # Errors
    /// Returns the reader's error.
    fn read(
        &self,
        state: &Self::State<'_>,
        morsel: &mut Morsel,
        out: &mut Chunk,
    ) -> Result<Progress>;
    /// Work performed in addition to reading.
    fn weight(&self, state: &Self::State<'_>) -> usize;
}

/// The driver binding of the same operator to one execution's source state.
#[derive(Debug)]
pub struct SourceBinding<'a, O: SourceOperator> {
    operator: Arc<O>,
    state: O::State<'a>,
}

impl<'a, O: SourceOperator> SourceBinding<'a, O> {
    /// Bind without cloning the operator or its resources.
    pub fn new(operator: Arc<O>, state: O::State<'a>) -> Self {
        Self { operator, state }
    }
    /// The immutable operator retained by this execution.
    #[must_use]
    pub fn operator(&self) -> &Arc<O> {
        &self.operator
    }
}

impl<O: SourceOperator> Source for SourceBinding<'_, O> {
    fn morsel(&self) -> Option<Morsel> {
        self.operator.morsel(&self.state)
    }
    fn morsels(&self, threads: usize, weight: usize) -> Option<usize> {
        self.operator.morsels(&self.state, threads, weight)
    }
    fn gather(&self, rows: usize) {
        self.operator.gather(&self.state, rows);
    }
    fn read(&self, morsel: &mut Morsel, out: &mut Chunk) -> Result<Progress> {
        self.operator.read(&self.state, morsel, out)
    }
    fn weight(&self) -> usize {
        self.operator.weight(&self.state)
    }
}

/// Streaming behavior implemented by a reusable physical operator.
pub trait StreamOperator: Debug + Send + Sync + 'static {
    /// Prepared program and policy for one execution, immutable while workers run.
    type State: Debug + Send + Sync;
    /// Mutable scratch for one worker in that execution.
    type Local: Send + 'static;
    /// Create a worker's scratch from this execution's prepared program.
    fn local(&self, state: &Self::State) -> Self::Local;
    /// Transform a chunk using only this execution's state.
    ///
    /// # Errors
    /// Returns expression or vector errors.
    fn push(
        &self,
        state: &Self::State,
        chunk: &mut Chunk,
        local: &mut Self::Local,
    ) -> Result<Progress>;
    /// Whether this execution can use multiple workers.
    fn parallel(&self, _state: &Self::State) -> bool {
        true
    }
    /// Whether a driver should propagate early termination.
    fn stops_early(&self, _state: &Self::State) -> bool {
        false
    }
    /// Work performed per row, for source partitioning.
    fn weight(&self, state: &Self::State) -> usize;
}

/// The driver binding of the same operator to one execution's streaming state.
#[derive(Debug)]
pub struct StreamBinding<O: StreamOperator> {
    operator: Arc<O>,
    state: O::State,
}

impl<O: StreamOperator> StreamBinding<O> {
    /// Bind an operator and the freshly prepared program for this execution.
    pub fn new(operator: Arc<O>, state: O::State) -> Self {
        Self { operator, state }
    }
    /// The immutable operator retained by this execution.
    #[must_use]
    pub fn operator(&self) -> &Arc<O> {
        &self.operator
    }
}

impl<O: StreamOperator> Stream for StreamBinding<O> {
    type Local = O::Local;
    fn local(&self) -> Self::Local {
        self.operator.local(&self.state)
    }
    fn push(&self, chunk: &mut Chunk, local: &mut Self::Local) -> Result<Progress> {
        self.operator.push(&self.state, chunk, local)
    }
    fn parallel(&self) -> bool {
        self.operator.parallel(&self.state)
    }
    fn stops_early(&self) -> bool {
        self.operator.stops_early(&self.state)
    }
    fn weight(&self) -> usize {
        self.operator.weight(&self.state)
    }
}
