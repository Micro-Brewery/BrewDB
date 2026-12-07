//! Physical planning rules for logical `MaterializedCte`, `CteScan`, and `RecursiveCte`.

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_logical_planner as logical;
use brew_logical_planner::{NodeRef, Plan};

use crate::{
    Boundedness, CteScan, MaterializedCte, Operator, PhysicalOperator, PhysicalPlannerRule,
    Properties, RecursiveCte, Schema, SourceResolver,
};

#[derive(Debug)]
pub(super) struct MaterializedCteRule;

impl PhysicalPlannerRule for MaterializedCteRule {
    fn name(&self) -> &'static str {
        "materialized_cte"
    }

    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::MaterializedCte>()
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::MaterializedCte { name, cte, columns, .. }) =
            plan.node(node).downcast_ref::<logical::MaterializedCte>().copied()
        else {
            unreachable!("MaterializedCteRule dispatched only for logical::MaterializedCte");
        };
        let [definition, body] = *inputs else {
            return Err(Error::internal("materialized_cte missing two inputs"));
        };
        Ok(Arc::new(MaterializedCte {
            inputs: [definition, body],
            name,
            cte,
            columns,
            output: operators[body].output().clone(),
            provided: operators[body].node.properties(),
        }))
    }
}

#[derive(Debug)]
pub(super) struct CteScanRule;

impl PhysicalPlannerRule for CteScanRule {
    fn name(&self) -> &'static str {
        "cte_scan"
    }

    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::CteScan>()
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        _inputs: &[usize],
        _operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::CteScan { index, cte, name, columns }) =
            plan.node(node).downcast_ref::<logical::CteScan>().copied()
        else {
            unreachable!("CteScanRule dispatched only for logical::CteScan");
        };
        let fields = plan.field_list(columns).to_vec();
        Ok(Arc::new(CteScan {
            index,
            cte,
            name,
            columns,
            output: Schema::numbered(fields, index),
            provided: Properties { boundedness: Boundedness::Finite },
        }))
    }
}

#[derive(Debug)]
pub(super) struct RecursiveCteRule;

impl PhysicalPlannerRule for RecursiveCteRule {
    fn name(&self) -> &'static str {
        "recursive_cte"
    }

    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::RecursiveCte>()
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        _operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::RecursiveCte {
            index,
            cte,
            name,
            all,
            columns,
            recurring,
            key,
            aggregates,
            folds,
            wanted,
            ..
        }) = plan.node(node).downcast_ref::<logical::RecursiveCte>().copied()
        else {
            unreachable!("RecursiveCteRule dispatched only for logical::RecursiveCte");
        };
        let [anchor, recursive] = *inputs else {
            return Err(Error::internal("recursive_cte missing two inputs"));
        };
        let fields = plan.field_list(columns).to_vec();
        Ok(Arc::new(RecursiveCte {
            inputs: [anchor, recursive],
            index,
            cte,
            name,
            all,
            columns,
            recurring,
            key,
            aggregates,
            folds,
            wanted,
            output: Schema::numbered(fields, index),
            provided: Properties { boundedness: Boundedness::Finite },
        }))
    }
}
