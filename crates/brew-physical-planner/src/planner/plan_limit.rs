//! Physical planning for logical `Limit`, `LimitPercent`, and `LimitTies`.

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_logical_planner as logical;
use brew_logical_planner::Plan;

use crate::{Limit, LimitPercent, LimitTies, Operator, PhysicalOperator};

pub(super) fn plan_limit(
    op: &logical::Limit,
    inputs: &[usize],
    operators: &[Operator],
) -> Result<Arc<dyn PhysicalOperator>> {
    let logical::Limit { count, offset, .. } = *op;
    let input = *inputs.first().ok_or_else(|| Error::internal("limit missing input"))?;
    let exprs = count.read().into_iter().chain(offset.read()).collect();
    Ok(Arc::new(Limit {
        input,
        count,
        offset,
        exprs,
        output: operators[input].output().clone(),
        provided: operators[input].node.properties(),
    }))
}

pub(super) fn plan_limit_percent(
    op: &logical::LimitPercent,
    inputs: &[usize],
    operators: &[Operator],
) -> Result<Arc<dyn PhysicalOperator>> {
    let logical::LimitPercent { percent, offset, .. } = *op;
    let input = *inputs.first().ok_or_else(|| Error::internal("limit_percent missing input"))?;
    let exprs = percent.read().into_iter().chain(offset.read()).collect();
    Ok(Arc::new(LimitPercent {
        input,
        percent,
        offset,
        exprs,
        output: operators[input].output().clone(),
        provided: operators[input].node.properties(),
    }))
}

pub(super) fn plan_limit_ties(
    plan: &Plan,
    op: &logical::LimitTies,
    inputs: &[usize],
    operators: &[Operator],
) -> Result<Arc<dyn PhysicalOperator>> {
    let logical::LimitTies { keys, count, offset, .. } = *op;
    let input = *inputs.first().ok_or_else(|| Error::internal("limit_ties missing input"))?;
    let exprs = plan
        .sort_key_list(keys)
        .iter()
        .map(|k| k.expr)
        .chain(count.read())
        .chain(offset.read())
        .collect();
    Ok(Arc::new(LimitTies {
        input,
        keys,
        count,
        offset,
        exprs,
        output: operators[input].output().clone(),
        provided: operators[input].node.properties(),
    }))
}
