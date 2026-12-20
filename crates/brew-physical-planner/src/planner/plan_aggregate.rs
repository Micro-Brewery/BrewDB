//! Physical planning for logical `Aggregate` and `Consistent`.

use std::sync::Arc;

use brew_common::{Error, Field, Result};
use brew_logical_planner as logical;
use brew_logical_planner::Plan;

use crate::{Aggregate, Boundedness, Consistent, Operator, PhysicalOperator, Properties};
use brew_expr::BoundSchema;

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
        output: BoundSchema::numbered(fields, index),
        provided: operators[input].node.properties(),
        clustered: plan.clustered(index),
        grouped: plan.grouped(index),
        input_rewritten: false,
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
        output: BoundSchema::numbered(fields, index),
        // The reducer's hidden leaves are planned only at execution.
        provided: Properties { boundedness: Boundedness::Unknown },
    }))
}

pub(super) fn plan_grouping_sets(
    plan: &Plan,
    op: &logical::GroupingSets,
    inputs: &[usize],
    operators: &[Operator],
) -> Result<Arc<dyn PhysicalOperator>> {
    let input = *inputs.first().ok_or_else(|| Error::internal("grouping sets missing input"))?;
    let mut exprs = plan.expr_list(op.groups).to_vec();
    let mut fields: Vec<_> = exprs
        .iter()
        .enumerate()
        .map(|(i, &e)| Field::new(format!("g{i}"), plan.expr_type(e).clone()))
        .collect();
    fields.push(Field::required("grouping_mask", brew_common::LogicalType::BigInt));
    for (i, &e) in plan.expr_list(op.aggregates).iter().enumerate() {
        exprs.push(e);
        fields.push(Field::new(format!("a{i}"), plan.expr_type(e).clone()));
    }
    Ok(Arc::new(crate::GroupingSets {
        input,
        index: op.index,
        groups: op.groups,
        sets: Arc::clone(&op.sets),
        aggregates: op.aggregates,
        exprs,
        output: BoundSchema::numbered(fields, op.index),
        provided: operators[input].node.properties(),
    }))
}
