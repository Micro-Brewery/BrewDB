//! Physical planning rules for logical `Aggregate` and `Consistent`.

use std::sync::Arc;

use brew_common::{Error, Field, Result};
use brew_logical_planner as logical;
use brew_logical_planner::{NodeRef, Plan};

use crate::{
    Aggregate, Boundedness, Consistent, Operator, PhysicalOperator, PhysicalPlannerRule,
    Properties, Schema, SourceResolver,
};

#[derive(Debug)]
pub(super) struct AggregateRule;

impl PhysicalPlannerRule for AggregateRule {
    fn name(&self) -> &'static str {
        "aggregate"
    }

    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::Aggregate>()
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::Aggregate { index, groups, aggregates, .. }) =
            plan.node(node).downcast_ref::<logical::Aggregate>().copied()
        else {
            unreachable!("AggregateRule dispatched only for logical::Aggregate");
        };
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
        }))
    }
}

#[derive(Debug)]
pub(super) struct ConsistentRule;

impl PhysicalPlannerRule for ConsistentRule {
    fn name(&self) -> &'static str {
        "consistent"
    }

    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::Consistent>()
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        _inputs: &[usize],
        _operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::Consistent { index, columns, reducer }) =
            plan.node(node).downcast_ref::<logical::Consistent>().copied()
        else {
            unreachable!("ConsistentRule dispatched only for logical::Consistent");
        };
        let fields = plan.field_list(columns).to_vec();
        Ok(Arc::new(Consistent {
            index,
            columns,
            reducer,
            output: Schema::numbered(fields, index),
            provided: Properties { boundedness: Boundedness::Finite },
        }))
    }
}
