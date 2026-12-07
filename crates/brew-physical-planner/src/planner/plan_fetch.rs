//! Physical planning rules for logical `Fetch` and `TableFetch`.

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_expr::ExprRef;
use brew_logical_planner as logical;
use brew_logical_planner::{NodeRef, Plan};

use crate::{
    Fetch, Operator, PhysicalOperator, PhysicalPlannerRule, Schema, SourceResolver, TableFetch,
};

#[derive(Debug)]
pub(super) struct FetchRule;

impl PhysicalPlannerRule for FetchRule {
    fn name(&self) -> &'static str {
        "fetch"
    }

    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::Fetch>()
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::Fetch { index, args, columns, row, .. }) =
            plan.node(node).downcast_ref::<logical::Fetch>().copied()
        else {
            unreachable!("FetchRule dispatched only for logical::Fetch");
        };
        let input = *inputs.first().ok_or_else(|| Error::internal("fetch missing input"))?;
        let mut exprs: Vec<ExprRef> = plan.expr_list(args).to_vec();
        exprs.push(row);
        let fields = plan.field_list(columns).to_vec();
        Ok(Arc::new(Fetch {
            input,
            index,
            args,
            columns,
            row,
            exprs,
            output: Schema::numbered(fields, index),
            provided: operators[input].node.properties(),
        }))
    }
}

#[derive(Debug)]
pub(super) struct TableFetchRule;

impl PhysicalPlannerRule for TableFetchRule {
    fn name(&self) -> &'static str {
        "table_fetch"
    }

    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::TableFetch>()
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::TableFetch { index, catalog, schema, table, columns, row, .. }) =
            plan.node(node).downcast_ref::<logical::TableFetch>().copied()
        else {
            unreachable!("TableFetchRule dispatched only for logical::TableFetch");
        };
        let input = *inputs.first().ok_or_else(|| Error::internal("table_fetch missing input"))?;
        let fields = plan.field_list(columns).to_vec();
        Ok(Arc::new(TableFetch {
            input,
            index,
            catalog,
            schema,
            table,
            columns,
            row,
            exprs: vec![row],
            output: Schema::numbered(fields, index),
            provided: operators[input].node.properties(),
        }))
    }
}
