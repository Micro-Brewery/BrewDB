//! Physical planning rule for logical `Values`.

use std::sync::Arc;

use brew_common::Result;
use brew_logical_planner as logical;
use brew_logical_planner::{NodeRef, Plan};

use crate::{
    Boundedness, Operator, PhysicalOperator, PhysicalPlannerRule, Properties, Schema,
    SourceResolver, Values,
};

#[derive(Debug)]
pub(super) struct ValuesRule;

impl PhysicalPlannerRule for ValuesRule {
    fn name(&self) -> &'static str {
        "values"
    }

    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::Values>()
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        _inputs: &[usize],
        _operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::Values { index, columns, rows }) =
            plan.node(node).downcast_ref::<logical::Values>().copied()
        else {
            unreachable!("ValuesRule dispatched only for logical::Values");
        };
        let fields = plan.field_list(columns).to_vec();
        let mut exprs = Vec::new();
        for &row in plan.row_list(rows) {
            exprs.extend_from_slice(plan.expr_list(row));
        }
        Ok(Arc::new(Values {
            index,
            columns,
            rows,
            exprs,
            output: Schema::numbered(fields, index),
            provided: Properties { boundedness: Boundedness::Finite },
        }))
    }
}
