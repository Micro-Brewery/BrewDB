//! Physical planning for logical `Join`, `CrossProduct`, `LinkJoin`, and `DependentJoin`.

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_logical_planner as logical;
use brew_logical_planner::{JoinKind, Plan};

use crate::{CrossProduct, DependentJoin, Join, LinkJoin, Operator, PhysicalOperator, Properties};
use brew_expr::BoundSchema;

fn join_schema(kind: JoinKind, left: &BoundSchema, right: &BoundSchema) -> BoundSchema {
    if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
        left.clone()
    } else {
        BoundSchema::concat(left, right)
    }
}

pub(super) fn plan_join(
    plan: &Plan,
    op: &logical::Join,
    inputs: &[usize],
    operators: &[Operator],
) -> Result<Arc<dyn PhysicalOperator>> {
    let logical::Join { kind, conditions, build, .. } = *op;
    let [left, right] = *inputs else {
        return Err(Error::internal("join missing two inputs"));
    };
    let output = join_schema(kind, operators[left].output(), operators[right].output());
    let provided =
        Properties::combine(operators[left].node.properties(), operators[right].node.properties());
    Ok(Arc::new(Join {
        inputs: [left, right],
        kind,
        conditions,
        build,
        exprs: plan.expr_list(conditions).to_vec(),
        output,
        provided,
    }))
}

pub(super) fn plan_cross_product(
    _op: &logical::CrossProduct,
    inputs: &[usize],
    operators: &[Operator],
) -> Result<Arc<dyn PhysicalOperator>> {
    let [left, right] = *inputs else {
        return Err(Error::internal("cross_product missing two inputs"));
    };
    let output = BoundSchema::concat(operators[left].output(), operators[right].output());
    let provided =
        Properties::combine(operators[left].node.properties(), operators[right].node.properties());
    Ok(Arc::new(CrossProduct { inputs: [left, right], output, provided }))
}

pub(super) fn plan_link_join(
    plan: &Plan,
    op: &logical::LinkJoin,
    inputs: &[usize],
    operators: &[Operator],
) -> Result<Arc<dyn PhysicalOperator>> {
    let logical::LinkJoin { kind, conditions, rid, keyed, .. } = *op;
    let [child, parent] = *inputs else {
        return Err(Error::internal("link_join missing two inputs"));
    };
    let output = join_schema(kind, operators[child].output(), operators[parent].output());
    let mut exprs = plan.expr_list(conditions).to_vec();
    exprs.push(rid);
    Ok(Arc::new(LinkJoin {
        inputs: [child, parent],
        kind,
        conditions,
        rid,
        keyed,
        exprs,
        output,
        provided: Properties::combine(
            operators[child].node.properties(),
            operators[parent].node.properties(),
        ),
    }))
}

pub(super) fn plan_dependent_join(
    plan: &Plan,
    op: &logical::DependentJoin,
    inputs: &[usize],
    operators: &[Operator],
) -> Result<Arc<dyn PhysicalOperator>> {
    let logical::DependentJoin { kind, conditions, .. } = *op;
    let [left, right] = *inputs else {
        return Err(Error::internal("dependent_join missing two inputs"));
    };
    let output = join_schema(kind, operators[left].output(), operators[right].output());
    let provided =
        Properties::combine(operators[left].node.properties(), operators[right].node.properties());
    Ok(Arc::new(DependentJoin {
        inputs: [left, right],
        kind,
        conditions,
        exprs: plan.expr_list(conditions).to_vec(),
        output,
        provided,
    }))
}
