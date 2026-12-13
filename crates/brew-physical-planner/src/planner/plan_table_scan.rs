//! Physical scan generation for a logical `TableScan`.

use std::sync::Arc;

use brew_common::Result;
use brew_logical_planner as logical;
use brew_logical_planner::Plan;

use crate::{PhysicalOperator, Schema, TableReference, TableScan};

pub(super) fn plan_table_scan(
    plan: &Plan,
    op: &logical::TableScan,
) -> Result<Arc<dyn PhysicalOperator>> {
    let logical::TableScan { catalog, schema, table, index, columns, .. } = *op;
    let table = TableReference {
        catalog: plan.string(catalog).to_owned(),
        schema: plan.string(schema).to_owned(),
        table: plan.string(table).to_owned(),
    };
    let fields = plan.field_list(columns).to_vec();
    let output = Schema::numbered(fields, index);
    Ok(Arc::new(TableScan::catalog(output, table, index)))
}
