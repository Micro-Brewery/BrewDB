//! Physical planning rules for logical `TableFunction` and `LateralFunction`.

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_logical_planner as logical;
use brew_logical_planner::{NodeRef, Plan};

use crate::{
    Boundedness, LateralFunction, Operator, PhysicalOperator, PhysicalPlannerRule, Properties,
    Schema, SourceResolver, TableFunction,
};

#[derive(Debug)]
pub(super) struct TableFunctionRule;

impl PhysicalPlannerRule for TableFunctionRule {
    fn name(&self) -> &'static str {
        "table_function"
    }

    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::TableFunction>()
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        _inputs: &[usize],
        _operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::TableFunction {
            index,
            function,
            args,
            options,
            settings,
            columns,
            ordinality,
        }) = plan.node(node).downcast_ref::<logical::TableFunction>().copied()
        else {
            unreachable!("TableFunctionRule dispatched only for logical::TableFunction");
        };
        let mut exprs = plan.expr_list(args).to_vec();
        exprs.extend_from_slice(plan.expr_list(settings));
        let fields = plan.field_list(columns).to_vec();
        Ok(Arc::new(TableFunction {
            index,
            function,
            function_name: plan.string(function).to_owned(),
            args,
            options,
            settings,
            columns,
            ordinality,
            exprs,
            output: Schema::numbered(fields, index),
            provided: Properties { boundedness: Boundedness::Finite },
        }))
    }
}

#[derive(Debug)]
pub(super) struct LateralFunctionRule;

impl PhysicalPlannerRule for LateralFunctionRule {
    fn name(&self) -> &'static str {
        "lateral_function"
    }

    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::LateralFunction>()
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::LateralFunction {
            index,
            function,
            args,
            options,
            settings,
            columns,
            ordinality,
            ..
        }) = plan.node(node).downcast_ref::<logical::LateralFunction>().copied()
        else {
            unreachable!("LateralFunctionRule dispatched only for logical::LateralFunction");
        };
        let input =
            *inputs.first().ok_or_else(|| Error::internal("lateral_function missing input"))?;
        let mut exprs = plan.expr_list(args).to_vec();
        exprs.extend_from_slice(plan.expr_list(settings));
        let added = Schema::numbered(plan.field_list(columns).to_vec(), index);
        let output = Schema::concat(operators[input].output(), &added);
        Ok(Arc::new(LateralFunction {
            input,
            index,
            function,
            function_name: plan.string(function).to_owned(),
            args,
            options,
            settings,
            columns,
            ordinality,
            exprs,
            output,
            provided: operators[input].node.properties(),
        }))
    }
}
