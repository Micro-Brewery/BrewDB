//! Host bridge for base scans, synopsis summaries, and top-N cutoffs.
//!
//! Keeps `brew-exec-compiled` completely independent of `brew-exec-vectorized`: the coordinating
//! engine (`brew-engine`) supplies a [`CompiledHost`] implementation that runs base scan sub-plans
//! and exposes storage metadata fast-paths.

use std::any::Any;
use std::fmt;
use std::sync::Arc;

use brew_catalog::Catalog;
use brew_common::{LogicalType, Result, Value};
use brew_logical_planner::{NodeRef, Plan};

/// Cutoff callback handle for top-N scan pruning.
pub trait TopCutoff: Send + Sync + fmt::Debug {
    /// Records that the caller holds a full set of top-N candidates whose worst first key is
    /// `value`, allowing the underlying scan to skip partitions that cannot improve the result.
    fn reached(&self, value: &Value);

    /// Downcast escape hatch for the host's concrete cutoff handle.
    fn as_any(&self) -> &dyn Any;
}

/// Join-key handoff spec passed from a compiled pipeline to the host scan provider.
#[derive(Debug)]
pub struct ScanHandoff<'a> {
    /// The `Get` scan node in the scan sub-plan.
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

/// Host services supplied to the compiled backend for reading base scans and metadata fast-paths.
pub trait CompiledHost: Sync {
    /// Whether a sibling-link walker handles a semi or anti join on `plan`.
    fn walks_siblings(&self, plan: &Plan, catalog: &Catalog) -> bool;

    /// Fast-path ungrouped aggregate answer directly from table statistics without scanning rows.
    ///
    /// # Errors
    /// Propagates errors from reading table metadata.
    fn summarized(
        &self,
        plan: &Plan,
        catalog: &Catalog,
        aggregate_node: NodeRef,
    ) -> Result<Option<Vec<Value>>>;

    /// Arms an optional top-N cutoff handle for `top_node` in `plan`.
    fn top_cutoff(&self, plan: &Plan, top_node: NodeRef) -> Option<Box<dyn TopCutoff>>;

    /// Runs a base scan sub-plan (`scan`) into `sink`, applying optional zone-map filter pruning,
    /// top-N cutoff pruning, and join-key semi-join handoffs.
    ///
    /// # Errors
    /// Propagates scan, memory, or cancellation errors.
    #[allow(clippy::too_many_arguments)]
    fn run_scan<'p>(
        &self,
        scan: &'p Plan,
        pruned: bool,
        catalog: &'p Catalog,
        execution: brew_pipeline::Execution<'p>,
        seams: &'p brew_common::seam::Settings,
        sink: Arc<dyn brew_pipeline::GlobalSinkState + 'p>,
        cutoff: Option<&dyn TopCutoff>,
        handoffs: &[ScanHandoff<'_>],
    ) -> Result<()>;
}
