//! Physical planning rule for logical `Window`.

use std::sync::Arc;

use brew_common::{Error, Field, Result};
use brew_logical_planner as logical;
use brew_logical_planner::{NodeRef, Plan};

use crate::{Operator, PhysicalOperator, PhysicalPlannerRule, Schema, SourceResolver, Window};

#[derive(Debug)]
pub(super) struct WindowRule;

impl PhysicalPlannerRule for WindowRule {
    fn name(&self) -> &'static str {
        "window"
    }

    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::Window>()
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::Window { index, partition, order, frame, expressions, .. }) =
            plan.node(node).downcast_ref::<logical::Window>().copied()
        else {
            unreachable!("WindowRule dispatched only for logical::Window");
        };
        let input = *inputs.first().ok_or_else(|| Error::internal("window missing input"))?;
        let mut exprs = Vec::new();
        exprs.extend_from_slice(plan.expr_list(partition));
        exprs.extend(plan.sort_key_list(order).iter().map(|k| k.expr));
        exprs.extend_from_slice(plan.expr_list(expressions));
        let added_fields: Vec<Field> = plan
            .expr_list(expressions)
            .iter()
            .enumerate()
            .map(|(pos, &e)| Field::new(format!("w{pos}"), plan.expr_type(e).clone()))
            .collect();
        let output =
            Schema::concat(operators[input].output(), &Schema::numbered(added_fields, index));
        Ok(Arc::new(Window {
            input,
            index,
            partition,
            order,
            frame,
            windows: expressions,
            exprs,
            output,
            provided: operators[input].node.properties(),
        }))
    }
}
