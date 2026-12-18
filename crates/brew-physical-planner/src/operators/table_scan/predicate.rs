//! Stored scan predicate and its logical origin.

use crate::InputBindings;
use brew_common::Result;
use brew_expr::{BoundSchema, ExprRef};
use brew_logical_planner::{
    Filter, NodeRef, Plan,
    optimizer::bounds::{self, PredicateBounds},
};

/// A predicate applied by the chosen stored-table scan.
#[derive(Debug, Clone)]
pub struct ScanPredicate {
    /// Logical filter that owns its metrics and source range.
    pub logical: NodeRef,
    /// Original expression reference; its columns are read through `inputs`.
    pub predicate: ExprRef,
    /// Operator-scoped executable column bindings.
    pub inputs: InputBindings,
    /// Pruning hints and proofs for this exact expression.
    pub bounds: PredicateBounds,
}

impl ScanPredicate {
    /// Logical metadata shortcuts are valid only for the expression they analyzed.
    #[must_use]
    pub fn is_original(&self, plan: &Plan) -> bool {
        (self.logical as usize) < plan.node_count()
            && plan
                .node(self.logical)
                .downcast_ref::<Filter>()
                .is_some_and(|f| f.predicate == self.predicate)
    }

    /// Bind a complete predicate only when its logical input supports row evaluation.
    pub fn bind(plan: &Plan, logical: NodeRef, output: &BoundSchema) -> Result<Option<Self>> {
        let Some(filter) = plan.node(logical).downcast_ref::<Filter>() else { return Ok(None) };
        let Some(bounds) = bounds::into_scan(plan, logical) else { return Ok(None) };
        let predicate = filter.predicate;
        let inputs = InputBindings::resolve(plan, &[predicate], output)?;
        Ok(Some(Self { logical, predicate, inputs, bounds }))
    }
}
