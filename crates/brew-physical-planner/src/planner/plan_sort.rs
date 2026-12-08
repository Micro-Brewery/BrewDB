//! Physical planning for logical `Sort` and `TopN`.

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_logical_planner as logical;
use brew_logical_planner::Plan;

use crate::{Operator, PhysicalOperator, Sort, TopN};

pub(super) fn plan_sort(
    plan: &Plan,
    op: &logical::Sort,
    inputs: &[usize],
    operators: &[Operator],
) -> Result<Arc<dyn PhysicalOperator>> {
    let logical::Sort { keys, .. } = *op;
    let input = *inputs.first().ok_or_else(|| Error::internal("sort missing input"))?;
    let exprs = plan.sort_key_list(keys).iter().map(|k| k.expr).collect();
    Ok(Arc::new(Sort {
        input,
        keys,
        exprs,
        output: operators[input].output().clone(),
        provided: operators[input].node.properties(),
    }))
}

pub(super) fn plan_top_n(
    plan: &Plan,
    op: &logical::TopN,
    inputs: &[usize],
    operators: &[Operator],
) -> Result<Arc<dyn PhysicalOperator>> {
    let logical::TopN { keys, count, offset, .. } = *op;
    let input = *inputs.first().ok_or_else(|| Error::internal("top_n missing input"))?;
    let exprs = plan.sort_key_list(keys).iter().map(|k| k.expr).collect();
    Ok(Arc::new(TopN {
        input,
        keys,
        count,
        offset,
        exprs,
        output: operators[input].output().clone(),
        provided: operators[input].node.properties(),
    }))
}
