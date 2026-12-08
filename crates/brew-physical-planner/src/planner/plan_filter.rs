//! Physical filter generation and predicate placement for a logical `Filter`.

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_logical_planner as logical;
use brew_logical_planner::{NodeRef, Plan};

use crate::{
    Filter, FilterMode, InputBindings, Operator, PhysicalOperator, ScanPredicate, TableScan,
};

pub(super) fn plan_filter(
    plan: &Plan,
    reference: NodeRef,
    op: &logical::Filter,
    inputs: &[usize],
    operators: &mut [Operator],
) -> Result<Arc<dyn PhysicalOperator>> {
    let input = *inputs.first().ok_or_else(|| Error::internal("filter missing input"))?;
    let logical::Filter { input: logical_input, predicate } = *op;
    if input >= operators.len() {
        return Err(Error::internal("physical filter has no input"));
    }
    let output = operators[input].output().clone();
    let bindings = InputBindings::resolve(plan, &[predicate], &output)?;
    let moved = brew_logical_planner::optimizer::bounds::into_scan(plan, reference);
    let mode = match (operators[input].node.downcast_ref::<TableScan>(), moved) {
        (Some(scan), Some(moved)) if scan.catalog_source().is_some() => {
            let mut scan = scan.clone();
            scan.pruning =
                brew_logical_planner::optimizer::bounds::of(plan, logical_input, predicate);
            scan.needles =
                brew_logical_planner::optimizer::bounds::needles(plan, logical_input, predicate);
            scan.predicate = Some(ScanPredicate {
                logical: reference,
                predicate,
                inputs: bindings.clone(),
                tests: moved.tests,
                whole: moved.whole,
                conjuncts: moved.conjuncts,
            });
            operators[input].node = Arc::new(scan);
            FilterMode::Scan
        }
        _ => FilterMode::Stream,
    };
    Ok(Arc::new(Filter {
        input,
        predicate,
        bindings,
        mode,
        output,
        provided: operators[input].node.properties(),
    }))
}
