//! Pure morsel-driven pipeline execution runtime, state contracts, worker pool, and scheduler.
//!
//! `brew-pipeline` is intentionally decoupled from SQL, catalogs, logical plans, physical plans,
//! concrete vectorized operators, and JIT compilation. Both `brew-exec-vectorized` and
//! `brew-exec-compiled` share these runtime primitives, worker leases, root sinks, compaction
//! machinery, and [`MetaPipeline`] contracts.

#![deny(unsafe_code)]

mod compact;
mod dynamic;
mod executor;
mod hold;
pub mod meta;
mod morsel;
pub mod operator;
mod pages;
mod parallel;
mod pipeline;
mod pool;
mod progress;
mod resources;
mod root;
mod serial;
mod state;
mod watch;

#[cfg(test)]
#[path = "../tests/pipeline.rs"]
mod tests;

pub use compact::{Compaction, Copied, Gauge, compaction, compaction_registry, narrow};
pub use executor::Executor;
pub use meta::TableScannerAdapter as DataSourceAdapter;
pub use meta::{
    ExecutableOperator, ExecutableSink, ExecutableSource, ExecutionContext, LocalOperatorState,
    LocalSinkState, LocalSourceState, MetaPipeline, OperatorStatus, PipelineBuilder,
    PipelineExecutor, PipelineKey, SinkStatus, TableScannerAdapter,
};
pub use morsel::Morsel;
pub use operator::{Sink, Stream};
pub use pages::keep_pages;
pub use parallel::{Spread, run_parallel};
pub use pipeline::{Locals, Pipeline};
pub use pool::{Lease, Pool};
pub use progress::{Blocked, BlockedReason, BufferId, IoToken, MemoryToken, PipelineId, Progress};
pub use resources::{Budget, Execution};
pub use root::{RootPlace, RootReader, RootSink, root, root_in_order};
pub use serial::run_serial;
pub use state::{GlobalOperatorState, GlobalSinkState, GlobalSourceState, OperatorState};
pub use watch::{Resumed, Watched, watch_source, watch_stream};
