//! Vectorized execution backend lowering physical plans into executable `brew-pipeline` pipelines.
//!
//! Organized into domain subsystems:
//! - `scan`: storage cursors, scan pruning and metadata fast paths.
//! - `join`: storage-aware sibling traversal.
//! - `build`: pipeline topology, scheduling and bindings for shared physical operators.
//! - [`mod@scan_driver`]: [`VectorizedScanDriver`] implementing `brew_physical_planner::ScanDriver`.

#![forbid(unsafe_code)]

mod build;
mod join;
mod query;
mod scan;
pub mod scan_driver;

#[cfg(test)]
mod tests;

pub use brew_physical_planner::registries;
pub use build::{
    AggregateStatistics, BuildContext, ExplainMetadata, Handoff, TableResolver, TopCut, build,
    build_cut_into, build_execution, build_handed_into, build_insert, build_measured,
    build_measured_into, build_physical, build_pruned_into, build_with, build_with_context,
    is_summary_candidate, physical_explain, sibling_reads, summarized, walks_siblings,
};
pub use query::{Query, ResultTarget};
pub use scan_driver::{VectorizedScanDriver, scan_driver};
