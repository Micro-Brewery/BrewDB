//! Physical planning rules for logical `Sort` and `TopN`.

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_logical_planner as logical;
use brew_logical_planner::{NodeRef, Plan};

use crate::{Operator, PhysicalOperator, PhysicalPlannerRule, Sort, SourceResolver, TopN};

#[derive(Debug)]
pub(super) struct SortRule;

impl PhysicalPlannerRule for SortRule {
    fn name(&self) -> &'static str {
        "sort"
    }

    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::Sort>()
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::Sort { keys, .. }) =
            plan.node(node).downcast_ref::<logical::Sort>().copied()
        else {
            unreachable!("SortRule dispatched only for logical::Sort");
        };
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
}

#[derive(Debug)]
pub(super) struct TopNRule;

impl PhysicalPlannerRule for TopNRule {
    fn name(&self) -> &'static str {
        "top_n"
    }

    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::TopN>()
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::TopN { keys, count, offset, .. }) =
            plan.node(node).downcast_ref::<logical::TopN>().copied()
        else {
            unreachable!("TopNRule dispatched only for logical::TopN");
        };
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
}
