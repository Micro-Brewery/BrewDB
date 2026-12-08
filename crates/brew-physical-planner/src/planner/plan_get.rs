//! Physical scan generation for a logical `Get`.

use std::sync::Arc;

use brew_common::Result;
use brew_logical_planner as logical;
use brew_logical_planner::Plan;

use crate::{PhysicalOperator, Scan, Schema, SourceResolver, TableReference};

pub(super) fn plan_get(
    plan: &Plan,
    op: &logical::Get,
    resolver: &mut dyn SourceResolver,
) -> Result<Arc<dyn PhysicalOperator>> {
    let logical::Get { catalog, schema, table, index, columns, .. } = *op;
    let table = TableReference {
        catalog: plan.string(catalog).to_owned(),
        schema: plan.string(schema).to_owned(),
        table: plan.string(table).to_owned(),
    };
    let fields = plan.field_list(columns).to_vec();
    let binding = resolver.resolve(&table, &fields)?;
    let output = Schema::numbered(fields, index);
    Ok(Arc::new(Scan {
        binding,
        table,
        index,
        pruning: Vec::new(),
        needles: Vec::new(),
        predicate: None,
        output,
    }))
}
