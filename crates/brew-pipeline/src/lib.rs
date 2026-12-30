//! Resumable, morsel-driven execution on the shared BrewDB worker pool.
//!
//! A source distributes morsels through its shared state, returning one real
//! vector batch per call. Each task carries its local cursor across slices.
//! Operators and sinks must register waits before exposing a waker and return
//! the corresponding Blocked result without consuming the pending input.

mod executor;
mod schedule;
mod task;

use std::any::Any;
use std::sync::Arc;

use brew_common::BrewResult;
use brew_vector::Chunk;

pub use schedule::{MetaPipeline, Pipeline, PipelineBuilder, PipelineSchedule, StageId};
pub use task::{
    CancelToken, Execution, ExecutionContext, IoCompletionGuard, TaskContext, TaskState, TaskWaker,
    WaitCause, WaitToken,
};

pub type GlobalState = Arc<dyn Any + Send + Sync>;
pub type LocalState = Box<dyn Any + Send>;

#[derive(Debug)]
pub enum SourceResult {
    HaveMore(Chunk),
    Finished,
    Blocked(WaitToken),
}

#[derive(Debug)]
pub enum OperatorResult {
    /// Consume the input and forward any nonempty output.
    NeedMoreInput,
    /// Forward output, then revisit this input before pulling another.
    HaveMoreOutput,
    /// Stop pulling after draining any final output.
    Finished,
    Blocked(WaitToken),
}

#[derive(Debug)]
pub enum SinkResult {
    NeedMoreInput,
    Finished,
    Blocked(WaitToken),
}

#[derive(Debug)]
pub enum FinalizeResult {
    Finished,
    Blocked(WaitToken),
}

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

pub trait Operator: Send + Sync {
    fn name(&self) -> &'static str;
    fn init_global(&self, _ctx: &ExecutionContext) -> BrewResult<GlobalState> {
        Ok(Arc::new(()))
    }
    fn init_local(&self, _ctx: &ExecutionContext, _global: &dyn Any) -> BrewResult<LocalState> {
        Ok(Box::new(()))
    }
    fn execute(
        &self,
        ctx: &TaskContext,
        global: &dyn Any,
        local: &mut dyn Any,
        input: &Chunk,
        output: &mut Chunk,
    ) -> BrewResult<OperatorResult>;
}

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
    fn combine(&self, _ctx: &TaskContext, _global: &dyn Any, _local: LocalState) -> BrewResult<()> {
        Ok(())
    }
    fn finalize(
        &self,
        _ctx: &ExecutionContext,
        _global: GlobalState,
    ) -> BrewResult<FinalizeResult> {
        Ok(FinalizeResult::Finished)
    }
}
