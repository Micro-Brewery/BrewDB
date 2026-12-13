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
        if builtin.scans_files() {
            textual_file_source(plan, op, builtin)?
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

// Textual plans lack the binder's storage side table. Restore their settled literals
// without opening a reader.
fn textual_file_source(
    plan: &Plan,
    op: &logical::TableFunction,
    builtin: brew_functions::TableFunction,
) -> Result<crate::TableScanSource> {
    let constant = |expr| {
        let value = plan
            .expr_as::<logical::ConstantExpr>(expr)
            .ok_or_else(|| Error::internal("file plan requires constant arguments"))?;
        Ok::<_, Error>(plan.value(value.value).clone())
    };
    let paths = plan
        .expr_list(op.args)
        .iter()
        .map(|&expr| match constant(expr)? {
            brew_common::Value::Varchar(path) => Ok(path),
            _ => Err(Error::internal("file plan requires string paths")),
        })
        .collect::<Result<Vec<_>>>()?;
    let named = plan
        .name_list(op.options)
        .iter()
        .zip(plan.expr_list(op.settings))
        .map(|(&name, &expr)| Ok((plan.string(name), constant(expr)?)))
        .collect::<Result<Vec<_>>>()?;
    let fields = plan.field_list(op.columns).to_vec();
    let request = brew_storage::table_scanner::ScanRequest {
        columns: (0..fields.len()).collect(),
        count_only: fields.is_empty(),
        ..Default::default()
    };
    let storage = brew_functions::file_scan::FileTableStorage::bind(
        brew_storage::format::default_format_inspector(),
        builtin,
        paths,
        fields,
        &named,
    )?;
    Ok(crate::TableScanSource::Bound { storage: Arc::new(storage), request, arguments: None })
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
