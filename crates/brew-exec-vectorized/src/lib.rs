//! Vectorized execution backend lowering physical plans into executable `brew-pipeline` pipelines.
//!
//! Organized into domain subsystems:
//! - `scan`: storage cursors, scan pruning and metadata fast paths.
//! - `join`: storage-aware sibling traversal.
//! - `build`: pipeline topology, scheduling and bindings for shared physical operators.
//! - [`lowerer`]: extensible [`VectorizedLowerer`] lowering `brew-physical-planner` trees into `MetaPipeline`.
//! - [`mod@scan_driver`]: [`VectorizedScanDriver`] implementing `brew_physical_planner::ScanDriver`.

#![forbid(unsafe_code)]

mod build;
mod join;
pub mod lowerer;
mod query;
mod scan;
pub mod scan_driver;
mod schema;

#[cfg(test)]
mod tests;

pub use brew_physical_planner::registries;
pub use brew_physical_planner::{Prepared, Scratch, evaluate, evaluate_all, written};
pub use build::{
    BuildContext, ExplainMetadata, Handoff, TableResolver, TopCut, build, build_cut_into,
    build_execution, build_handed_into, build_measured, build_measured_into, build_pruned_into,
    build_with, build_with_context, physical_explain, sibling_reads, summarized, walks_siblings,
};
pub use lowerer::{LoweredStage, ScanLowerer, VectorizedLowerer, VectorizedOperatorLowerer};
pub use query::Query;
pub use scan_driver::{VectorizedScanDriver, scan_driver};
pub use schema::Schema;
