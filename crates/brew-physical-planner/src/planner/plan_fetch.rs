//! Both logical fetch forms lower to the same unary physical operator.
use crate::plan::validation::single_input;
use crate::{Fetch, FetchTarget, Operator, PhysicalOperator, TableReference};
use brew_common::Result;
use brew_expr::BoundSchema;
use brew_logical_planner::{self as logical, Plan};
use std::sync::Arc;

pub(super) enum Input<'a> {
    File(&'a logical::Fetch),
    Catalog(&'a logical::TableFetch),
}

pub(super) fn plan_fetch(
    plan: &Plan,
    op: Input<'_>,
    inputs: &[usize],
    operators: &[Operator],
) -> Result<Arc<dyn PhysicalOperator>> {
    let input = single_input(inputs)?;
    let child = &operators[input];
    let (index, columns, row, keep_input, target, mut exprs) = match op {
        Input::File(file) => (
            file.index,
            file.columns,
            file.row,
            false,
            FetchTarget::File { args: file.args },
            plan.expr_list(file.args).to_vec(),
        ),
        Input::Catalog(table) => {
            let target = TableReference {
                catalog: plan.string(table.catalog).to_owned(),
                schema: plan.string(table.schema).to_owned(),
                table: plan.string(table.table).to_owned(),
            };
            (
                table.index,
                table.columns,
                table.row,
                table.keep_input,
                FetchTarget::Catalog(target),
                Vec::new(),
            )
        }
    };
    exprs.push(row);
    let fetched = BoundSchema::numbered(plan.field_list(columns).to_vec(), index);
    let output =
        if keep_input { BoundSchema::concat(child.output(), &fetched) } else { fetched.clone() };
    Ok(Arc::new(Fetch {
        input,
        index,
        target,
        fetched,
        row,
        keep_input,
        exprs,
        output,
        provided: child.node.properties(),
    }))
}
