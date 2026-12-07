//! Physical scan generation for a logical Get.

use crate::{Operator, PhysicalOperator, PhysicalPlannerRule, Schema};
use crate::{Scan, TableReference};
use brew_common::Result;
use brew_logical_planner as logical;
use brew_logical_planner::{NodeRef, Plan};
use std::sync::Arc;

use crate::SourceResolver;

#[derive(Debug)]
pub(super) struct ScanRule;

impl PhysicalPlannerRule for ScanRule {
    fn name(&self) -> &'static str {
        "scan"
    }

    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::Get>()
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        _inputs: &[usize],
        _operators: &mut Vec<Operator>,
        resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        plan_get(plan, node, resolver)
    }
}

pub(super) fn plan_get(
    plan: &Plan,
    reference: NodeRef,
    resolver: &mut dyn SourceResolver,
) -> Result<Arc<dyn PhysicalOperator>> {
    let Some(logical::Get { catalog, schema, table, index, columns, .. }) =
        (plan.node(reference)).downcast_ref::<logical::Get>().copied()
    else {
        unreachable!("Get generation is dispatched only for a logical Get");
    };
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
