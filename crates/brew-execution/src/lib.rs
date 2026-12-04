//! Execution resources shared by physical operators, pipeline drivers and compiled code.
//!
//! The engine owns the database's memory and worker budgets. This crate provides their borrowed
//! views, the existing worker pool and leases, work units and progress tokens. It knows neither
//! physical operators nor pipelines, planners, catalogs or storage formats.

#![deny(unsafe_code)]

mod morsel;
mod pages;
mod pool;
mod progress;
mod resources;

pub use morsel::Morsel;
pub use pages::keep_pages;
pub use pool::{Lease, Pool};
pub use progress::{Blocked, BlockedReason, BufferId, IoToken, MemoryToken, PipelineId, Progress};
pub use resources::{Budget, Execution};
