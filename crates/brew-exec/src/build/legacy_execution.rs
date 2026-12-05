//! Adapts unconverted logical families to the same executable Filter/Project types.
//!
//! These fragments have no common physical parent yet. R20B–R20E remove this adapter as those
//! families gain physical plans; it contains no separate batch algorithms.

use super::*;
use brew_physical_planner::{Boundedness, InputBindings, PrepareContext, Properties};
use brew_physical_planner::{Filter, FilterMode, Project};

pub(super) fn filter(
    plan: &Plan,
    node: NodeRef,
    predicate: ExprRef,
    input: &Schema,
    seams: &Settings,
    session: &Session,
    marking: bool,
) -> Result<Arc<dyn GlobalOperatorState>> {
    let prepared = Prepared::one(plan, predicate, input)?;
    let operator = Arc::new(Filter {
        input: 0,
        predicate,
        bindings: InputBindings::default(),
        mode: FilterMode::Stream,
        output: input.clone(),
        provided: Properties { boundedness: Boundedness::Unknown },
    });
    Ok(operator.prepare_state(
        &PrepareContext { plan, logical: node, input: Some(input), seams, session, marking },
        prepared,
    )?)
}

pub(super) fn project(
    plan: &Plan,
    node: NodeRef,
    input: &Schema,
    output: Schema,
    seams: &Settings,
    session: &Session,
) -> Result<Arc<dyn GlobalOperatorState>> {
    let project = plan
        .node(node)
        .downcast_ref::<logical::Project>()
        .ok_or_else(|| Error::internal("legacy projection adapter received another operator"))?;
    let exprs = plan.expr_list(project.exprs).to_vec();
    let prepared = Prepared::new(plan, &exprs, input)?;
    let operator = Arc::new(Project {
        input: 0,
        exprs,
        bindings: InputBindings::default(),
        output,
        provided: Properties { boundedness: Boundedness::Unknown },
    });
    Ok(operator.prepare_state(
        &PrepareContext { plan, logical: node, input: Some(input), seams, session, marking: false },
        prepared,
    ))
}
