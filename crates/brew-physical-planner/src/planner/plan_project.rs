//! Physical projection generation for a logical `Project`.

use std::sync::Arc;

use brew_common::{Error, Field, Result};
use brew_logical_planner as logical;
use brew_logical_planner::Plan;

use crate::{InputBindings, Operator, PhysicalOperator, Project};
use brew_expr::BoundSchema;

pub(super) fn plan_project(
    plan: &Plan,
    op: &logical::Project,
    inputs: &[usize],
    operators: &[Operator],
) -> Result<Arc<dyn PhysicalOperator>> {
    let input = *inputs.first().ok_or_else(|| Error::internal("project missing input"))?;
    let logical::Project { index, exprs, names, .. } = *op;
    if input >= operators.len() {
        return Err(Error::internal("physical projection has no input"));
    }
    let exprs = plan.expr_list(exprs).to_vec();
    let names = plan.name_list(names);
    if exprs.len() != names.len() {
        return Err(Error::internal(
            "physical projection has different expression and name counts",
        ));
    }
    let bindings = InputBindings::resolve(plan, &exprs, operators[input].output())?;
    let fields = exprs
        .iter()
        .zip(names)
        .map(|(&expr, &name)| Field::new(plan.string(name), plan.expr_type(expr).clone()))
        .collect();
    Ok(Arc::new(Project {
        input,
        exprs,
        bindings,
        output: BoundSchema::numbered(fields, index),
        provided: operators[input].node.properties(),
    }))
}
