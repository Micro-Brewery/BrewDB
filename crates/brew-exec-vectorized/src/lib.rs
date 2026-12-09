//! Vectorized execution backend lowering physical plans into executable `brew-pipeline` pipelines.
//!
//! Organized into domain subsystems:
//! - [`scan`]: table/file/system scans, fetch, buffering, streaming, unnest, set ops, and windows.
//! - [`aggregate`]: hash tables, grouped aggregates, distinct, and cutoff paths.
//! - [`join`]: hash joins, link joins, sideways information passing, lateral and recursive joins.
//! - [`sort`]: sorting, top-N, tie handling, normalized keys, and external spill runs.
//! - [`system`]: engine metadata and diagnostic table views.
//! - [`build`]: physical-to-pipeline vectorized query builder.
//! - [`lowerer`]: extensible [`VectorizedLowerer`] lowering `brew-physical-planner` trees into `MetaPipeline`.
//! - [`scan_driver`]: [`VectorizedScanDriver`] implementing `brew_physical_planner::ScanDriver`.

#![forbid(unsafe_code)]

mod aggregate;
mod build;
mod join;
pub mod lowerer;
mod query;
mod register;
mod scan;
pub mod scan_driver;
mod schema;
mod sort;
mod system;

#[cfg(test)]
mod tests;

pub use brew_physical_planner::{Prepared, Scratch, evaluate, evaluate_all, written};
pub use build::{
    BuildContext, ExplainHost, ExplainRequest, Handoff, TableResolver, TopCut, build,
    build_cut_into, build_execution, build_handed_into, build_measured, build_measured_into,
    build_pruned_into, build_with, build_with_context, physical_explain, sibling_reads, summarized,
    walks_siblings,
};
pub use lowerer::{LoweredStage, ScanLowerer, VectorizedLowerer, VectorizedOperatorLowerer};
pub use query::Query;
pub use register::registries;
pub use scan_driver::{VectorizedScanDriver, scan_driver};
pub use schema::Schema;

/// Returns the backing [`brew_storage::Rows`] of a [`brew_storage::engine::TableStorage`] via its
/// optional [`brew_storage::RowStorage`] capability, or `None` for storage engines that scan
/// solely through [`brew_storage::engine::TableStorage::create_scan`].
#[must_use]
pub(crate) fn cask_rows(
    table: &dyn brew_storage::engine::TableStorage,
) -> Option<&brew_storage::Rows> {
    table.row_storage().map(brew_storage::RowStorage::rows)
}
