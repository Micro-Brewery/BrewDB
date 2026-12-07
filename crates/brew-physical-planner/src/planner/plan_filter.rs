//! Physical filter generation and predicate placement for a logical Filter.

use crate::{Filter, FilterMode, Scan, ScanPredicate};
use crate::{InputBindings, Operator, PhysicalOperator, PhysicalPlannerRule, SourceResolver};
use brew_common::{Error, Result};
use brew_logical_planner as logical;
use brew_logical_planner::{NodeRef, Plan};
use std::sync::Arc;

#[derive(Debug)]
pub(super) struct FilterRule;

impl PhysicalPlannerRule for FilterRule {
    fn name(&self) -> &'static str {
        "filter"
    }

    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::Filter>()
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let input = *inputs.first().ok_or_else(|| Error::internal("filter missing input"))?;
        plan_filter(plan, node, input, operators)
    }
}

pub(super) fn plan_filter(
    plan: &Plan,
    reference: NodeRef,
    input: usize,
    operators: &mut [Operator],
) -> Result<Arc<dyn PhysicalOperator>> {
    let Some(logical::Filter { input: logical_input, predicate }) =
        (plan.node(reference)).downcast_ref::<logical::Filter>().copied()
    else {
        unreachable!("Filter generation is dispatched only for a logical Filter");
    };
    if input >= operators.len() {
        return Err(Error::internal("physical filter has no input"));
    }
    let output = operators[input].output().clone();
    let inputs = InputBindings::resolve(plan, &[predicate], &output)?;
    let moved = brew_logical_planner::optimizer::bounds::into_scan(plan, reference);
    let mode =
        if let (Some(scan), Some(moved)) = (operators[input].node.downcast_ref::<Scan>(), moved) {
            let mut scan = scan.clone();
            scan.pruning = brew_logical_planner::optimizer::bounds::of(plan, logical_input, predicate);
            scan.needles = brew_logical_planner::optimizer::bounds::needles(plan, logical_input, predicate);
            scan.predicate = Some(ScanPredicate {
                logical: reference,
                predicate,
                inputs: inputs.clone(),
                tests: moved.tests,
                whole: moved.whole,
                conjuncts: moved.conjuncts,
            });
            operators[input].node = Arc::new(scan);
            FilterMode::Scan
        } else {
            FilterMode::Stream
        };
    Ok(Arc::new(Filter {
        input,
        predicate,
        bindings: inputs,
        mode,
        output,
        provided: operators[input].node.properties(),
    }))
}
