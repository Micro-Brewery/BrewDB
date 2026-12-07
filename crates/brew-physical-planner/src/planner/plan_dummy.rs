//! Physical planning rule for logical `Dummy`.

use std::sync::Arc;

use brew_common::Result;
use brew_logical_planner as logical;
use brew_logical_planner::{NodeRef, Plan};

use crate::{Dummy, Operator, PhysicalOperator, PhysicalPlannerRule, SourceResolver};

#[derive(Debug)]
pub(super) struct DummyRule;

impl PhysicalPlannerRule for DummyRule {
    fn name(&self) -> &'static str {
        "dummy"
    }

    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::Dummy>()
    }

    fn plan_node(
        &self,
        _plan: &Plan,
        _node: NodeRef,
        _inputs: &[usize],
        _operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        Ok(Arc::new(Dummy::new()))
    }
}
