//! Physical planning for logical `Aggregate` and `Consistent`.

use std::sync::Arc;

use brew_common::{Error, Field, Result};
use brew_logical_planner as logical;
use brew_logical_planner::Plan;

use crate::{Aggregate, Boundedness, Consistent, Operator, PhysicalOperator, Properties, Schema};

pub(super) fn plan_aggregate(
    plan: &Plan,
    op: &logical::Aggregate,
    inputs: &[usize],
    operators: &[Operator],
) -> Result<Arc<dyn PhysicalOperator>> {
    let logical::Aggregate { index, groups, aggregates, .. } = *op;
    let input = *inputs.first().ok_or_else(|| Error::internal("aggregate missing input"))?;
    let group_exprs = plan.expr_list(groups);
    let agg_exprs = plan.expr_list(aggregates);
    let mut exprs = Vec::with_capacity(group_exprs.len() + agg_exprs.len());
    exprs.extend_from_slice(group_exprs);
    exprs.extend_from_slice(agg_exprs);
    let fields: Vec<Field> = exprs
        .iter()
        .enumerate()
        .map(|(pos, &e)| Field::new(format!("c{pos}"), plan.expr_type(e).clone()))
        .collect();
    Ok(Arc::new(Aggregate {
        input,
        index,
        groups,
        aggregates,
        exprs,
        output: Schema::numbered(fields, index),
        provided: operators[input].node.properties(),
        clustered: plan.clustered(index),
        grouped: plan.grouped(index),
    }))
}

pub(super) fn plan_consistent(
    plan: &Plan,
    op: &logical::Consistent,
) -> Result<Arc<dyn PhysicalOperator>> {
    let logical::Consistent { index, columns, reducer } = *op;
    let fields = plan.field_list(columns).to_vec();
    Ok(Arc::new(Consistent {
        index,
        columns,
        reducer,
        output: Schema::numbered(fields, index),
        provided: Properties { boundedness: Boundedness::Finite },
    }))
}
