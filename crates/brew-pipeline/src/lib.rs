//! Pipeline organization, execution drivers and dependency scheduling.
//!
//! Physical operators and their state contracts belong to `brew-physical-plan`. The engine owns
//! the resource budgets supplied through `brew-execution`. This crate consumes both: builders
//! submit pipelines in dependency order, and the executor drives their batches on existing worker
//! leases. It performs no physical planning, expression binding or storage resource resolution.
//!
//! Metrics wrappers and result delivery live at this boundary because they observe batch flow.
//! They preserve early stopping, resumed output, state merging and nested execution on one lease.

#![deny(unsafe_code)]

mod executor;
mod hold;
mod parallel;
mod pipeline;
mod root;
mod serial;
mod watch;

#[cfg(test)]
mod tests;

pub use executor::Executor;
pub use parallel::{Spread, run_parallel};
pub use pipeline::{Locals, Pipeline};
pub use root::{RootPlace, RootReader, RootSink, root, root_in_order};
pub use serial::run_serial;
pub use watch::{Resumed, Watched, watch_source, watch_stream};
