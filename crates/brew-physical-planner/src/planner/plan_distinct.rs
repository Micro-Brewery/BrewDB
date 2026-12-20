//! Physical planning for logical `Distinct`.

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_logical_planner as logical;
use brew_logical_planner::Plan;

use crate::{Distinct, Operator, PhysicalOperator};

pub(super) fn plan_distinct(
    plan: &Plan,
    op: &logical::Distinct,
    inputs: &[usize],
    operators: &[Operator],
) -> Result<Arc<dyn PhysicalOperator>> {
    let logical::Distinct { on, .. } = *op;
    let input = *inputs.first().ok_or_else(|| Error::internal("distinct missing input"))?;
    let exprs = plan.expr_list(on).to_vec();
    Ok(Arc::new(Distinct {
        input,
        on,
        exprs,
        output: operators[input].output().clone(),
        provided: operators[input].node.properties(),
        #[cfg(test)]
        stage: crate::operators::distinct::Stage::Single,
    }))
}
