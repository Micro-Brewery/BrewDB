//! Physical planning rule for logical `SetOp`.

use std::sync::Arc;

use brew_common::{Error, Field, Result};
use brew_logical_planner as logical;
use brew_logical_planner::{NodeRef, Plan};

use super::physical_planner::combine_properties;
use crate::{Operator, PhysicalOperator, PhysicalPlannerRule, Schema, SetOp, SourceResolver};

#[derive(Debug)]
pub(super) struct SetOpRule;

impl PhysicalPlannerRule for SetOpRule {
    fn name(&self) -> &'static str {
        "set_op"
    }

    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::SetOp>()
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::SetOp { kind, all, index, .. }) =
            plan.node(node).downcast_ref::<logical::SetOp>().copied()
        else {
            unreachable!("SetOpRule dispatched only for logical::SetOp");
        };
        let [left, right] = *inputs else {
            return Err(Error::internal("set_op missing two inputs"));
        };
        let fields: Vec<Field> = operators[left]
            .output()
            .fields()
            .iter()
            .zip(plan.node(node).output_columns(plan))
            .map(|(f, (_, ty))| Field::new(f.name.clone(), ty))
            .collect();
        let provided = combine_properties(
            operators[left].node.properties(),
            operators[right].node.properties(),
        );
        Ok(Arc::new(SetOp {
            inputs: [left, right],
            kind,
            all,
            index,
            output: Schema::numbered(fields, index),
            provided,
        }))
    }
}
