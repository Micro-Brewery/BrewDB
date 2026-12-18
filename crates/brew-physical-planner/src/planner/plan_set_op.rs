//! Physical planning for logical `SetOp`.

use std::sync::Arc;

use brew_common::{Error, Field, Result};
use brew_logical_planner as logical;
use brew_logical_planner::{LogicalOperator, Plan};

use crate::{Operator, PhysicalOperator, Properties, SetOp};
use brew_expr::BoundSchema;

pub(super) fn plan_set_op(
    plan: &Plan,
    op: &logical::SetOp,
    inputs: &[usize],
    operators: &[Operator],
) -> Result<Arc<dyn PhysicalOperator>> {
    let logical::SetOp { kind, all, index, .. } = *op;
    let [left, right] = *inputs else {
        return Err(Error::internal("set_op missing two inputs"));
    };
    let fields: Vec<Field> = operators[left]
        .output()
        .fields()
        .iter()
        .zip(op.output_columns(plan))
        .map(|(f, (_, ty))| Field::new(f.name.clone(), ty))
        .collect();
    let provided =
        Properties::combine(operators[left].node.properties(), operators[right].node.properties());
    Ok(Arc::new(SetOp {
        inputs: [left, right],
        kind,
        all,
        index,
        output: BoundSchema::numbered(fields, index),
        provided,
    }))
}
