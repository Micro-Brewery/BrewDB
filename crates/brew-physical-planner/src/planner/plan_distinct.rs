//! Physical planning rule for logical `Distinct`.

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_logical_planner as logical;
use brew_logical_planner::{NodeRef, Plan};

use crate::{Distinct, Operator, PhysicalOperator, PhysicalPlannerRule, SourceResolver};

#[derive(Debug)]
pub(super) struct DistinctRule;

impl PhysicalPlannerRule for DistinctRule {
    fn name(&self) -> &'static str {
        "distinct"
    }

    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::Distinct>()
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::Distinct { on, .. }) =
            plan.node(node).downcast_ref::<logical::Distinct>().copied()
        else {
            unreachable!("DistinctRule dispatched only for logical::Distinct");
        };
        let input = *inputs.first().ok_or_else(|| Error::internal("distinct missing input"))?;
        let exprs = plan.expr_list(on).to_vec();
        Ok(Arc::new(Distinct {
            input,
            on,
            exprs,
            output: operators[input].output().clone(),
            provided: operators[input].node.properties(),
        }))
    }
}
