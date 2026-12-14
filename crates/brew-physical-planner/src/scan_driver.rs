//! Backend-agnostic scan driver contracts for base scans, storage statistics,
//! late-materialization fetches, synopsis summaries, and top-N cutoffs.
//!
//! Keeps execution backends (such as `brew-exec-compiled`) completely decoupled from concrete
//! scan engines, catalog tables, and logical planning crates: the coordinating engine supplies a
//! [`ScanDriver`] implementation that binds the active query context and exposes base scan and
//! storage metadata fast paths.

use std::any::Any;
use std::fmt;
use std::sync::Arc;

use brew_common::bounds::Bound;
use brew_common::seam::Settings;
use brew_common::{LogicalType, Result, Value};
use brew_pipeline::{Execution, GlobalSinkState};
use brew_vector::Chunk;

use crate::{NodeRef, TableReference};

/// Cutoff callback handle for top-N scan pruning.
pub trait TopCutoff: fmt::Debug + Send + Sync {
    /// Records that the caller holds a full set of top-N candidates whose worst first key is
    /// `value`, allowing the underlying scan to skip partitions that cannot improve the result.
    fn reached(&self, value: &Value);

    /// Downcast escape hatch for the host's concrete cutoff handle.
    fn as_any(&self) -> &dyn Any;
}

/// Storage column statistics exposed to physical execution backends for overflow-check elision,
/// dictionary-coded fast paths, and low-cardinality dense grouping.
#[derive(Debug, Default, Clone)]
pub struct ColumnStats {
    /// `(coded_rows, total_rows)` when the column stores dictionary codes.
    pub dictionary_rows: Option<(u64, u64)>,
    /// Exact `(min, max)` bounds from storage synopses, if available.
    pub exact_extremes: Option<(Bound, Bound)>,
    /// Exact `(value, count)` frequency list when requested for a low-cardinality string key.
    pub exact_frequencies: Option<Vec<(Value, u64)>>,
}

/// Join-key handoff spec passed from a pipeline to the scan driver.
#[derive(Debug)]
pub struct ScanHandoff<'a> {
    /// The `TableScan` scan node identifier.
    pub scan_node: NodeRef,
    /// Output column position on the scan node.
    pub column: u32,
    /// Logical type of the join key.
    pub ty: &'a LogicalType,
    /// Collected signed integer build keys.
    pub keys: &'a [i64],
    /// Whether this handoff is secondary (not the first probe key on the scan).
    pub secondary: bool,
}

/// Scan services supplied to execution backends for reading base scans, late-materialized rows,
/// and storage metadata fast paths.
pub trait ScanDriver: fmt::Debug + Send + Sync {
    /// Whether a sibling-link walker handles a semi or anti join on the current query.
    fn walks_siblings(&self) -> bool;

    /// Fast-path ungrouped aggregate answer directly from table statistics for an aggregate sitting
    /// directly above `scan` (with at most filters and projections between them).
    ///
    /// # Errors
    /// Propagates errors from reading table metadata.
    fn summarized_for_scan(&self, scan: &crate::Operator) -> Result<Option<Vec<Value>>>;

    /// Known row count of the base table read by `scan_node`, for tier selection.
    fn scan_rows(&self, scan_node: NodeRef) -> Option<usize>;

    /// Arms an optional top-N cutoff handle for a `TopN` sitting above `scan_node`.
    fn top_cutoff_for_scan(&self, scan_node: NodeRef) -> Option<Box<dyn TopCutoff>>;

    /// Reads storage-level statistics for `column` in `table`.
    fn column_stats(
        &self,
        table: &TableReference,
        column: &str,
        want_frequencies: bool,
    ) -> ColumnStats;

    /// Fetches `columns` at sorted deduplicated `row_ids` from `table` (late materialization).
    ///
    /// # Errors
    /// Propagates missing-table, missing-column, or storage read errors.
    fn fetch_rows(
        &self,
        table_ref: &TableReference,
        columns: &[(&str, LogicalType)],
        row_ids: &[u64],
    ) -> Result<Chunk>;

    /// Runs the physical table scan with pruning only. The caller evaluates its row predicate once,
    /// consuming chunks from `sink` with optional top-N cutoff pruning and join-key semi-join handoffs.
    ///
    /// # Errors
    /// Propagates scan, memory, or cancellation errors.
    #[allow(clippy::too_many_arguments)]
    fn run_scan<'p>(
        &self,
        scan: &crate::Operator,
        execution: Execution<'p>,
        seams: &'p Settings,
        sink: Arc<dyn GlobalSinkState + 'p>,
        cutoff: Option<&dyn TopCutoff>,
        handoffs: &[ScanHandoff<'_>],
    ) -> Result<()>;
}
