//! Physical projection generation for a logical Project.

use crate::Project;
use crate::{InputBindings, Operator, PhysicalOperator, Schema};
use brew_common::{Error, Field, Result};
use brew_logical_planner as logical;
use brew_logical_planner::{NodeRef, Plan};
use std::sync::Arc;

pub(super) fn plan_project(
    plan: &Plan,
    reference: NodeRef,
    operators: &[Operator],
) -> Result<Arc<dyn PhysicalOperator>> {
    let Some(logical::Project { index, exprs, names, .. }) =
        (plan.node(reference)).downcast_ref::<logical::Project>().copied()
    else {
        unreachable!("Project generation is dispatched only for a logical Project");
    };
    let input = operators
        .len()
        .checked_sub(1)
        .ok_or_else(|| Error::internal("physical projection has no input"))?;
    let exprs = plan.expr_list(exprs).to_vec();
    let names = plan.name_list(names);
    if exprs.len() != names.len() {
        return Err(Error::internal(
            "physical projection has different expression and name counts",
        ));
    }
    let inputs = InputBindings::resolve(plan, &exprs, operators[input].output())?;
    let fields = exprs
        .iter()
        .zip(names)
        .map(|(&expr, &name)| Field::new(plan.string(name), plan.expr_type(expr).clone()))
        .collect();
    Ok(Arc::new(Project {
        input,
        exprs,
        bindings: inputs,
        output: Schema::numbered(fields, index),
        provided: operators[input].node.properties(),
    }))
}
