//! Physical filter generation and predicate placement for a logical `Filter`.

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_logical_planner as logical;
use brew_logical_planner::{NodeRef, Plan};

use crate::{Filter, InputBindings, Operator, PhysicalOperator, ScanPredicate, TableScan};

/// Absorb only a complete row evaluation. An extension or a residual filter
/// still needs its own operator, even if some bounds could help a scan.
pub(super) fn fuse_filter(plan: &Plan, reference: NodeRef, input: &mut Operator) -> Result<bool> {
    let Some(scan) = input.node.downcast_ref::<TableScan>() else { return Ok(false) };
    if scan.catalog_source().is_none() || scan.predicate.is_some() {
        return Ok(false);
    }
    let Some(predicate) = ScanPredicate::bind(plan, reference, input.output())? else {
        return Ok(false);
    };
    let mut scan = scan.clone();
    scan.predicate = Some(predicate);
    input.node = Arc::new(scan);
    Ok(true)
}

pub(super) fn plan_filter(
    plan: &Plan,
    op: &logical::Filter,
    inputs: &[usize],
    operators: &mut [Operator],
) -> Result<Arc<dyn PhysicalOperator>> {
    let input = *inputs.first().ok_or_else(|| Error::internal("filter missing input"))?;
    let logical::Filter { predicate, .. } = *op;
    if input >= operators.len() {
        return Err(Error::internal("physical filter has no input"));
    }
    let output = operators[input].output().clone();
    let bindings = InputBindings::resolve(plan, &[predicate], &output)?;
    Ok(Arc::new(Filter {
        input,
        predicate,
        bindings,
        output,
        provided: operators[input].node.properties(),
    }))
}
