//! Physical scan generation for a logical `TableScan`.

use std::sync::Arc;

use brew_common::Result;
use brew_logical_planner as logical;
use brew_logical_planner::Plan;

use crate::{PhysicalOperator, TableReference, TableScan};
use brew_expr::BoundSchema;

pub(super) fn plan_table_scan(
    plan: &Plan,
    op: &logical::TableScan,
) -> Result<Arc<dyn PhysicalOperator>> {
    let scan = match op {
        logical::TableScan::Catalog(scan) => scan,
        logical::TableScan::Function(call) => {
            return super::plan_table_function::plan_table_function(plan, call);
        }
    };
    let logical::CatalogScan { catalog, schema, table, index, columns, .. } = *scan;
    let table = TableReference {
        catalog: plan.string(catalog).to_owned(),
        schema: plan.string(schema).to_owned(),
        table: plan.string(table).to_owned(),
    };
    let fields = plan.field_list(columns).to_vec();
    let output = BoundSchema::numbered(fields, index);
    let mut scan = TableScan::catalog(output, table, index);
    if let crate::TableScanSource::Catalog { request, .. } = &mut scan.source {
        *request = plan.catalog_request(index).cloned().map(Box::new);
    }
    Ok(Arc::new(scan))
}
