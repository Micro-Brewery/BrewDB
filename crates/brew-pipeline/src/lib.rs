//! Resumable, morsel-driven execution on the shared BrewDB worker pool.
//!
//! A source distributes morsels through its shared state, returning one real
//! vector batch per call. Each task carries its local cursor across slices.
//! Operators and sinks must register waits before exposing a waker and return
//! the corresponding Blocked result without consuming the pending input.
//!
//! # Operator state
//!
//! Each source, intermediate operator and sink chooses two concrete state
//! types. The executor stores them as [`GlobalState`] and [`LocalState`] so a
//! pipeline can contain unrelated operator implementations. The implementation
//! downcasts the borrowed `global` and `local` to the types its initializers
//! returned. Stateless implementations use the default unit value `()`.
//!
//! For example, a scan shares a morsel allocator across its tasks. Each task
//! keeps its row offset in its own cursor. The executor separately retains
//! pending chunks, so a cursor need not own a copy of the input.

mod executor;
mod schedule;
mod task;

use std::any::Any;
use std::sync::Arc;

use brew_common::BrewResult;
use brew_vector::Chunk;

pub use schedule::{
    MetaPipeline, Pipeline, PipelineBuilder, PipelineConfig, PipelineSchedule, StageId,
};
pub use task::{
    CancelToken, Execution, ExecutionContext, IoCompletionGuard, TaskContext, TaskState, TaskWaker,
    WaitCause, WaitToken,
};

/// State shared within one execution. Each pipeline creates one instance for
/// its source and one per operator position. All branches of a [`MetaPipeline`]
/// share a single sink instance of this state. Concurrent mutations require
/// synchronization. The last owner, possibly an I/O callback, releases it.
pub type GlobalState = Arc<dyn Any + Send + Sync>;

/// State owned by one task for one source, operator position or sink.
/// The task has exclusive mutable access and carries the value to whichever
/// worker resumes it. Only the sink's local state moves into [`Sink::combine`].
pub type LocalState = Box<dyn Any + Send>;

/// Outcome of pulling a batch when no downstream input remains.
#[derive(Debug)]
pub enum SourceResult {
    /// Send the batch downstream, skipping it if it has no active rows.
    HaveMore(Chunk),
    /// This task has no more input. Proceed to [`Sink::combine`].
    Finished,
    /// Resume at [`Source::next_chunk`] with the same local cursor.
    Blocked(WaitToken),
}

/// The next action after one [`Operator::execute`] call.
///
/// The result controls which input the executor visits next. The separate
/// `output` chunk starts empty on each call. Except on [`Self::Blocked`],
/// the executor drains any active output through downstream operators and
/// the sink before revisiting a retained input or pulling from the source.
///
/// | Result | Current input | Next call after draining output |
/// | --- | --- | --- |
/// | [`Self::NeedMoreInput`] | Consumed | Resume the nearest upstream producer |
/// | [`Self::HaveMoreOutput`] | Retained | Revisit this operator |
/// | [`Self::Finished`] | Discarded along with upstream inputs | Combine this task's sink state |
/// | [`Self::Blocked`] | Retained | Retry this operator after wakeup |
#[derive(Debug)]
pub enum OperatorResult {
    /// The input is exhausted. A filter can leave the output empty.
    NeedMoreInput,
    /// Save the next position in [`LocalState`]. A join, for example, can
    /// produce several batches of matches for one input chunk.
    HaveMoreOutput,
    /// Stop pulling upstream for this task. A limit can still return its
    /// final rows in `output` before downstream processing finishes.
    Finished,
    /// Return the token registered during this call. No output is forwarded.
    /// Preserve progress so retrying on the same input emits each row once.
    Blocked(WaitToken),
}

/// Outcome of offering one pending chunk to a sink.
#[derive(Debug)]
pub enum SinkResult {
    /// The sink accepted the chunk. Resume the upstream producer.
    NeedMoreInput,
    /// Stop this task immediately and combine its local state.
    Finished,
    /// Keep this chunk pending and retry [`Sink::sink`] on wakeup.
    Blocked(WaitToken),
}

/// Outcome of finalizing the shared sink after all branches have combined.
#[derive(Debug)]
pub enum FinalizeResult {
    /// Publish completion and release dependent stages.
    Finished,
    /// Retry [`Sink::finalize`] with the same shared state after wakeup.
    Blocked(WaitToken),
}

/// Distributes morsels among the tasks of one pipeline.
pub trait Source: Send + Sync {
    fn name(&self) -> &'static str;
    fn init_global(&self, _ctx: &ExecutionContext) -> BrewResult<GlobalState> {
        Ok(Arc::new(()))
    }
    fn init_local(&self, _ctx: &ExecutionContext, _global: &dyn Any) -> BrewResult<LocalState> {
        Ok(Box::new(()))
    }
    fn next_chunk(
        &self,
        ctx: &TaskContext,
        global: &dyn Any,
        local: &mut dyn Any,
    ) -> BrewResult<SourceResult>;
}

/// An intermediate transformation. The same implementation can occur at
/// multiple positions, each with its own pair of execution states.
pub trait Operator: Send + Sync {
    fn name(&self) -> &'static str;
    /// Create the shared state for this position once per pipeline execution.
    fn init_global(&self, _ctx: &ExecutionContext) -> BrewResult<GlobalState> {
        Ok(Arc::new(()))
    }
    /// Create this task's private state on its first slice.
    fn init_local(&self, _ctx: &ExecutionContext, _global: &dyn Any) -> BrewResult<LocalState> {
        Ok(Box::new(()))
    }
    /// Read from `input`, optionally fill `output`, and report how to
    /// continue via [`OperatorResult`]. Save resumable cursors in `local`.
    fn execute(
        &self,
        ctx: &TaskContext,
        global: &dyn Any,
        local: &mut dyn Any,
        input: &Chunk,
        output: &mut Chunk,
    ) -> BrewResult<OperatorResult>;
}

/// Consumes output from every branch of a stage.
pub trait Sink: Send + Sync {
    fn name(&self) -> &'static str;
    fn init_global(&self, _ctx: &ExecutionContext) -> BrewResult<GlobalState> {
        Ok(Arc::new(()))
    }
    fn init_local(&self, _ctx: &ExecutionContext, _global: &dyn Any) -> BrewResult<LocalState> {
        Ok(Box::new(()))
    }
    fn sink(
        &self,
        ctx: &TaskContext,
        global: &dyn Any,
        local: &mut dyn Any,
        input: &Chunk,
    ) -> BrewResult<SinkResult>;
    /// Merge one successful task's local state into the shared sink state.
    /// Other tasks may be combining concurrently.
    fn combine(&self, _ctx: &TaskContext, _global: &dyn Any, _local: LocalState) -> BrewResult<()> {
        Ok(())
    }
    /// Finish the stage after its last combine. A blocked finalizer resumes
    /// here without rerunning the input pipelines.
    fn finalize(
        &self,
        _ctx: &ExecutionContext,
        _global: GlobalState,
    ) -> BrewResult<FinalizeResult> {
        Ok(FinalizeResult::Finished)
    }
}
