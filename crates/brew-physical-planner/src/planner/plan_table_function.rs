//! Physical planning for logical `TableFunction` and `LateralFunction`.

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_logical_planner as logical;
use brew_logical_planner::Plan;

use crate::{LateralFunction, Operator, PhysicalOperator, TableFunction, TableScan};
use brew_expr::BoundSchema;

pub(super) fn plan_table_function(
    plan: &Plan,
    op: &logical::TableFunction,
) -> Result<Arc<dyn PhysicalOperator>> {
    let source = if let Some(bound) = plan.bound_table_function(op.index) {
        let arguments = bound
            .storage
            .as_any()
            .downcast_ref::<brew_functions::table::TableFunctionStorage>()
            .filter(|function| function.needs_arguments())
            .map(|_| {
                let mut expressions = plan.expr_list(op.args).to_vec();
                expressions.extend_from_slice(plan.expr_list(op.settings));
                let names = plan
                    .name_list(op.options)
                    .iter()
                    .map(|&name| plan.string(name).to_owned())
                    .collect();
                Arc::new(crate::operators::ScanArguments {
                    args: op.args,
                    settings: op.settings,
                    expressions,
                    names,
                })
            });
        crate::TableScanSource::Bound {
            arguments,
            storage: Arc::clone(&bound.storage),
            request: bound.request.clone(),
        }
    } else {
        let execution = op.execution.ok_or_else(|| {
            Error::internal(format!("unbound table function {}", plan.string(op.function)))
        })?;
        if matches!(execution, brew_functions::table::TableExecution::Storage { .. }) {
            return Err(Error::internal("file plans require Plan::parse_with_table_functions"));
        } else {
            let mut exprs = plan.expr_list(op.args).to_vec();
            exprs.extend_from_slice(plan.expr_list(op.settings));
            let call = Arc::new(TableFunction {
                index: op.index,
                function: op.function,
                execution,
                function_name: plan.string(op.function).to_owned(),
                args: op.args,
                options: op.options,
                settings: op.settings,
                columns: op.columns,
                ordinality: op.ordinality,
                exprs,
            });
            if matches!(execution, brew_functions::table::TableExecution::Series(_)) {
                crate::TableScanSource::Series(call)
            } else {
                crate::TableScanSource::Metadata(call)
            }
        }
    };
    Ok(Arc::new(TableScan {
        output: BoundSchema::numbered(plan.field_list(op.columns).to_vec(), op.index),
        source,
        index: op.index,
        predicate: None,
    }))
}

pub(super) fn plan_lateral_function(
    plan: &Plan,
    op: &logical::LateralFunction,
    inputs: &[usize],
    operators: &[Operator],
) -> Result<Arc<dyn PhysicalOperator>> {
    let logical::LateralFunction {
        index,
        function,
        execution,
        args,
        options,
        settings,
        columns,
        ordinality,
        ..
    } = *op;
    let input = *inputs.first().ok_or_else(|| Error::internal("lateral_function missing input"))?;
    let mut exprs = plan.expr_list(args).to_vec();
    exprs.extend_from_slice(plan.expr_list(settings));
    let added = BoundSchema::numbered(plan.field_list(columns).to_vec(), index);
    let output = BoundSchema::concat(operators[input].output(), &added);
    Ok(Arc::new(LateralFunction {
        input,
        index,
        function,
        execution: execution.ok_or_else(|| Error::internal("unbound lateral function"))?,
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
