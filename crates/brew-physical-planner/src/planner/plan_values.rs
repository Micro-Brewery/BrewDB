//! Physical planning for logical `Values`.

use std::sync::Arc;

use brew_common::Result;
use brew_logical_planner as logical;
use brew_logical_planner::Plan;

use crate::{Boundedness, PhysicalOperator, Properties, Schema, Values};

pub(super) fn plan_values(plan: &Plan, op: &logical::Values) -> Result<Arc<dyn PhysicalOperator>> {
    let logical::Values { index, columns, rows } = *op;
    let fields = plan.field_list(columns).to_vec();
    let mut exprs = Vec::new();
    for &row in plan.row_list(rows) {
        exprs.extend_from_slice(plan.expr_list(row));
    }
    Ok(Arc::new(Values {
        index,
        columns,
        rows,
        exprs,
        output: Schema::numbered(fields, index),
        provided: Properties { boundedness: Boundedness::Finite },
    }))
}
