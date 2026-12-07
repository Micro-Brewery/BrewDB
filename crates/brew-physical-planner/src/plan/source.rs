//! Resolved source identities and pushed predicate descriptions.

use crate::InputBindings;
use brew_common::bounds::{Bound, Op};
use brew_expr::ExprRef;
use brew_logical_planner::NodeRef;

/// A source in one preparation context, not a durable table or global snapshot identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceId(pub usize);

/// SQL spelling used by the temporary catalog resolver; R12 introduces source/snapshot identities.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableReference {
    /// Database name.
    pub catalog: String,
    /// Schema name.
    pub schema: String,
    /// Table name.
    pub table: String,
}

/// A source already resolved by the planning context, in output-column order.
#[derive(Debug, Clone)]
pub struct SourceBinding {
    /// Context-local source handle, acquired once by the planner.
    pub source: SourceId,
    /// Stored column for each output, or None for the existing file-row-number pseudo-column.
    pub columns: Vec<Option<usize>>,
}

/// A predicate applied by the chosen stored-table scan.
#[derive(Debug, Clone)]
pub struct ScanPredicate {
    /// Logical filter that owns its metrics and source range.
    pub logical: NodeRef,
    /// Original expression reference; its columns are read through `inputs`.
    pub predicate: ExprRef,
    /// Operator-scoped executable column bindings.
    pub inputs: InputBindings,
    /// Conservative zone tests in scan output order.
    pub tests: Vec<(usize, Op, Bound)>,
    /// Whether these tests cover the complete predicate.
    pub whole: bool,
    /// Exact tests for each top-level conjunct, when available.
    pub conjuncts: Vec<Option<Vec<(usize, Op, Bound)>>>,
}

/// The actual placement of a filter's row evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilterMode {
    /// Evaluation runs in the stored scan immediately below this node.
    Scan,
    /// Evaluation runs as the original streaming filter.
    Stream,
}
