//! Physical planning for logical `Fetch` and `TableFetch`.

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_expr::ExprRef;
use brew_logical_planner as logical;
use brew_logical_planner::Plan;

use crate::{Fetch, Operator, PhysicalOperator, Schema, TableFetch};

pub(super) fn plan_fetch(
    plan: &Plan,
    op: &logical::Fetch,
    inputs: &[usize],
    operators: &[Operator],
) -> Result<Arc<dyn PhysicalOperator>> {
    let logical::Fetch { index, args, columns, row, .. } = *op;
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

pub(super) fn plan_table_fetch(
    plan: &Plan,
    op: &logical::TableFetch,
    inputs: &[usize],
    operators: &[Operator],
) -> Result<Arc<dyn PhysicalOperator>> {
    let logical::TableFetch { index, catalog, schema, table, columns, row, keep_input, .. } = *op;
    let input = *inputs.first().ok_or_else(|| Error::internal("table_fetch missing input"))?;
    let fields = plan.field_list(columns).to_vec();
    let fetched = Schema::numbered(fields, index);
    let output = if keep_input {
        Schema::concat(operators[input].node.schema(), &fetched)
    } else {
        fetched
    };
    Ok(Arc::new(TableFetch {
        input,
        index,
        catalog,
        schema,
        table,
        columns,
        row,
        keep_input,
        exprs: vec![row],
        output,
        provided: operators[input].node.properties(),
    }))
}
