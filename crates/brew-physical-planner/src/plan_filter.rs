//! Physical filter generation and predicate placement for a logical Filter.

use brew_common::{Error, Result};
use brew_physical_plan::{
    Filter, FilterMode, InputBindings, Operator, PhysicalOperator, Scan, ScanPredicate,
};
use brew_plan::operators as logical;
use brew_plan::{NodeRef, Plan};
use std::sync::Arc;

pub(super) fn plan_filter(
    plan: &Plan,
    reference: NodeRef,
    operators: &mut [Operator],
) -> Result<Arc<dyn PhysicalOperator>> {
    let Some(logical::Filter { input: logical_input, predicate }) =
        (plan.node(reference)).downcast_ref::<logical::Filter>().copied()
    else {
        unreachable!("Filter generation is dispatched only for a logical Filter");
    };
    let input = operators
        .len()
        .checked_sub(1)
        .ok_or_else(|| Error::internal("physical filter has no input"))?;
    let output = operators[input].output().clone();
    let inputs = InputBindings::resolve(plan, &[predicate], &output)?;
    let moved = brew_optimizer::bounds::into_scan(plan, reference);
    let mode =
        if let (Some(scan), Some(moved)) = (operators[input].node.downcast_ref::<Scan>(), moved) {
            let mut scan = scan.clone();
            scan.pruning = brew_optimizer::bounds::of(plan, logical_input, predicate);
            scan.needles = brew_optimizer::bounds::needles(plan, logical_input, predicate);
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
