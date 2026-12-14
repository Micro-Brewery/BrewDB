//! Physical planning for logical `TableFunction` and `LateralFunction`.

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_logical_planner as logical;
use brew_logical_planner::Plan;

use crate::{LateralFunction, Operator, PhysicalOperator, Schema, TableFunction, TableScan};

pub(super) fn plan_table_function(
    plan: &Plan,
    op: &logical::TableFunction,
) -> Result<Arc<dyn PhysicalOperator>> {
    let source = if let Some(bound) = plan.bound_table_function(op.index) {
        let arguments = bound
            .storage
            .as_any()
            .downcast_ref::<brew_functions::table_function::TableFunctionStorage>()
            .filter(|function| function.needs_arguments())
            .map(|_| {
                let mut expressions = plan.expr_list(op.args).to_vec();
                expressions.extend_from_slice(plan.expr_list(op.settings));
                let names = plan
                    .name_list(op.options)
                    .iter()
                    .map(|&name| plan.string(name).to_owned())
                    .collect();
                Arc::new(crate::operators::ScanArguments { expressions, names })
            });
        crate::TableScanSource::Bound {
            arguments,
            storage: Arc::clone(&bound.storage),
            request: bound.request.clone(),
        }
    } else {
        let builtin = op.builtin.ok_or_else(|| {
            Error::internal(format!("unbound table function {}", plan.string(op.function)))
        })?;
        if builtin.scans_files() || builtin.file_metadata() {
            return Err(Error::internal("file plans require Plan::parse_with_table_functions"));
        } else {
            let mut exprs = plan.expr_list(op.args).to_vec();
            exprs.extend_from_slice(plan.expr_list(op.settings));
            let call = Arc::new(TableFunction {
                index: op.index,
                function: op.function,
                builtin,
                function_name: plan.string(op.function).to_owned(),
                args: op.args,
                options: op.options,
                settings: op.settings,
                columns: op.columns,
                ordinality: op.ordinality,
                exprs,
            });
            if matches!(
                builtin,
                brew_functions::TableFunction::Range
                    | brew_functions::TableFunction::GenerateSeries
            ) {
                crate::TableScanSource::Series(call)
            } else {
                crate::TableScanSource::Metadata(call)
            }
        }
    };
    Ok(Arc::new(TableScan {
        output: Schema::numbered(plan.field_list(op.columns).to_vec(), op.index),
        source,
        index: op.index,
        pruning: Vec::new(),
        needles: Vec::new(),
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
        builtin,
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
    let added = Schema::numbered(plan.field_list(columns).to_vec(), index);
    let output = Schema::concat(operators[input].output(), &added);
    Ok(Arc::new(LateralFunction {
        input,
        index,
        function,
        builtin: builtin.ok_or_else(|| Error::internal("unbound lateral function"))?,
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
