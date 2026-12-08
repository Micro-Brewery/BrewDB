//! Physical planning for logical `TableFunction` and `LateralFunction`.

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_logical_planner as logical;
use brew_logical_planner::Plan;

use crate::{
    Boundedness, LateralFunction, Operator, PhysicalOperator, Properties, Schema, TableFunction,
    TableScan,
};

pub(super) fn plan_table_function(
    plan: &Plan,
    op: &logical::TableFunction,
) -> Result<Arc<dyn PhysicalOperator>> {
    if let Some(bound) = plan.bound_table_function(op.index) {
        let request = brew_storage::datasource::ScanRequest {
            columns: (0..bound.bind_data.schema().len()).collect(),
            ..brew_storage::datasource::ScanRequest::default()
        };
        let source = bound.function.create_scan(&bound.bind_data, &request)?;
        return Ok(Arc::new(TableScan::from_data_source(source, op.index)?));
    }
    let logical::TableFunction {
        index,
        function,
        args,
        options,
        settings,
        columns,
        ordinality,
    } = *op;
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

pub(super) fn plan_lateral_function(
    plan: &Plan,
    op: &logical::LateralFunction,
    inputs: &[usize],
    operators: &[Operator],
) -> Result<Arc<dyn PhysicalOperator>> {
    let logical::LateralFunction {
        index,
        function,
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
