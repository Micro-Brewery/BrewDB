//! Bound output columns used by logical rewrites.
use crate::plan::{ColumnBinding, Plan, Slice};
use brew_common::LogicalType;

pub(crate) fn listed(
    plan: &Plan,
    index: u32,
    from: usize,
    exprs: Slice,
) -> Vec<(ColumnBinding, LogicalType)> {
    plan.expr_list(exprs)
        .iter()
        .enumerate()
        .map(|(position, &expr)| (binding(index, from + position), plan.expr_type(expr).clone()))
        .collect()
}
pub(crate) fn binding(index: u32, position: usize) -> ColumnBinding {
    ColumnBinding::new(index, u32::try_from(position).expect("a column count fits in a u32"))
}
pub(crate) fn outputs(plan: &Plan, at: crate::plan::NodeRef) -> Vec<(ColumnBinding, LogicalType)> {
    plan.node(at).output_columns(plan)
}
