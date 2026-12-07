//! Physical planning rules for logical `Limit`, `LimitPercent`, and `LimitTies`.

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_logical_planner as logical;
use brew_logical_planner::{NodeRef, Plan};

use crate::{
    Limit, LimitPercent, LimitTies, Operator, PhysicalOperator, PhysicalPlannerRule, SourceResolver,
};

#[derive(Debug)]
pub(super) struct LimitRule;

impl PhysicalPlannerRule for LimitRule {
    fn name(&self) -> &'static str {
        "limit"
    }

    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::Limit>()
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::Limit { count, offset, .. }) =
            plan.node(node).downcast_ref::<logical::Limit>().copied()
        else {
            unreachable!("LimitRule dispatched only for logical::Limit");
        };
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
}

#[derive(Debug)]
pub(super) struct LimitPercentRule;

impl PhysicalPlannerRule for LimitPercentRule {
    fn name(&self) -> &'static str {
        "limit_percent"
    }

    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::LimitPercent>()
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::LimitPercent { percent, offset, .. }) =
            plan.node(node).downcast_ref::<logical::LimitPercent>().copied()
        else {
            unreachable!("LimitPercentRule dispatched only for logical::LimitPercent");
        };
        let input =
            *inputs.first().ok_or_else(|| Error::internal("limit_percent missing input"))?;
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
}

#[derive(Debug)]
pub(super) struct LimitTiesRule;

impl PhysicalPlannerRule for LimitTiesRule {
    fn name(&self) -> &'static str {
        "limit_ties"
    }

    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::LimitTies>()
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::LimitTies { keys, count, offset, .. }) =
            plan.node(node).downcast_ref::<logical::LimitTies>().copied()
        else {
            unreachable!("LimitTiesRule dispatched only for logical::LimitTies");
        };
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
}
