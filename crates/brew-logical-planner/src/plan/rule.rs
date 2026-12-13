//! Logical optimizer rule contract and node property metadata.
//!
//! Re-exports the single canonical [`OptimizerRule`], [`OptimizeContext`], and
//! [`OptimizerPipeline`] defined in [`crate::optimizer::pass`], eliminating dual-track optimizer
//! rule traits.

use std::sync::Arc;

use brew_common::Stat;
use brew_storage::table_scanner::TableStatistics;

pub use crate::operators::logical_operator::{ExpressionRoot, ExpressionScope, LogicalOperator};
pub use crate::optimizer::pass::{
    Context as OptimizeContext, OptimizerPipeline, Pass as OptimizerRule,
};

/// Logical statistics and ordering properties attached to a relational node.
#[derive(Debug, Clone, Default)]
pub struct NodeProperties {
    /// Estimated or certified output cardinality.
    pub estimated_rows: Option<Stat<u64>>,
    /// Read-only statistics handle propagated from leaf scans.
    pub statistics: Option<Arc<dyn TableStatistics>>,
    /// Whether this node preserves input ordering.
    pub preserves_order: bool,
}
