//! Physical planning for logical `Window`.

use std::sync::Arc;

use brew_common::{Error, Field, Result};
use brew_logical_planner as logical;
use brew_logical_planner::Plan;

use crate::{Operator, PhysicalOperator, Window};
use brew_expr::BoundSchema;

pub(super) fn plan_window(
    plan: &Plan,
    op: &logical::Window,
    inputs: &[usize],
    operators: &[Operator],
) -> Result<Arc<dyn PhysicalOperator>> {
    let logical::Window { index, partition, order, frame, expressions, .. } = *op;
    let input = *inputs.first().ok_or_else(|| Error::internal("window missing input"))?;
    let mut exprs = Vec::new();
    exprs.extend_from_slice(plan.expr_list(partition));
    exprs.extend(plan.sort_key_list(order).iter().map(|k| k.expr));
    exprs.extend_from_slice(plan.expr_list(expressions));
    let added_fields: Vec<Field> = plan
        .expr_list(expressions)
        .iter()
        .enumerate()
        .map(|(pos, &e)| Field::new(format!("w{pos}"), plan.expr_type(e).clone()))
        .collect();
    let output =
        BoundSchema::concat(operators[input].output(), &BoundSchema::numbered(added_fields, index));
    Ok(Arc::new(Window {
        input,
        index,
        partition,
        order,
        frame,
        windows: expressions,
        exprs,
        output,
        provided: operators[input].node.properties(),
    }))
}
