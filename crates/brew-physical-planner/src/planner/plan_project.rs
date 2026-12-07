//! Physical projection generation for a logical Project.

use crate::Project;
use crate::{InputBindings, Operator, PhysicalOperator, PhysicalPlannerRule, Schema, SourceResolver};
use brew_common::{Error, Field, Result};
use brew_logical_planner as logical;
use brew_logical_planner::{NodeRef, Plan};
use std::sync::Arc;

#[derive(Debug)]
pub(super) struct ProjectRule;

impl PhysicalPlannerRule for ProjectRule {
    fn name(&self) -> &'static str {
        "project"
    }

    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::Project>()
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let input = *inputs.first().ok_or_else(|| Error::internal("project missing input"))?;
        plan_project(plan, node, input, operators)
    }
}

pub(super) fn plan_project(
    plan: &Plan,
    reference: NodeRef,
    input: usize,
    operators: &[Operator],
) -> Result<Arc<dyn PhysicalOperator>> {
    let Some(logical::Project { index, exprs, names, .. }) =
        (plan.node(reference)).downcast_ref::<logical::Project>().copied()
    else {
        unreachable!("Project generation is dispatched only for a logical Project");
    };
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
