//! Physical planning rules for logical `Join`, `CrossProduct`, `LinkJoin`, and `DependentJoin`.

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_logical_planner as logical;
use brew_logical_planner::{JoinKind, NodeRef, Plan};

use super::physical_planner::combine_properties;
use crate::{
    CrossProduct, DependentJoin, Join, LinkJoin, Operator, PhysicalOperator, PhysicalPlannerRule,
    Schema, SourceResolver,
};

fn join_schema(kind: JoinKind, left: &Schema, right: &Schema) -> Schema {
    if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
        left.clone()
    } else {
        Schema::concat(left, right)
    }
}

#[derive(Debug)]
pub(super) struct JoinRule;

impl PhysicalPlannerRule for JoinRule {
    fn name(&self) -> &'static str {
        "join"
    }

    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::Join>()
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::Join { kind, conditions, build, .. }) =
            plan.node(node).downcast_ref::<logical::Join>().copied()
        else {
            unreachable!("JoinRule dispatched only for logical::Join");
        };
        let [left, right] = *inputs else {
            return Err(Error::internal("join missing two inputs"));
        };
        let output = join_schema(kind, operators[left].output(), operators[right].output());
        let provided = combine_properties(
            operators[left].node.properties(),
            operators[right].node.properties(),
        );
        Ok(Arc::new(Join {
            inputs: [left, right],
            kind,
            conditions,
            build,
            exprs: plan.expr_list(conditions).to_vec(),
            output,
            provided,
        }))
    }
}

#[derive(Debug)]
pub(super) struct CrossProductRule;

impl PhysicalPlannerRule for CrossProductRule {
    fn name(&self) -> &'static str {
        "cross_product"
    }

    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::CrossProduct>()
    }

    fn plan_node(
        &self,
        _plan: &Plan,
        _node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let [left, right] = *inputs else {
            return Err(Error::internal("cross_product missing two inputs"));
        };
        let output = Schema::concat(operators[left].output(), operators[right].output());
        let provided = combine_properties(
            operators[left].node.properties(),
            operators[right].node.properties(),
        );
        Ok(Arc::new(CrossProduct { inputs: [left, right], output, provided }))
    }
}

#[derive(Debug)]
pub(super) struct LinkJoinRule;

impl PhysicalPlannerRule for LinkJoinRule {
    fn name(&self) -> &'static str {
        "link_join"
    }

    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::LinkJoin>()
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::LinkJoin { kind, conditions, rid, keyed, .. }) =
            plan.node(node).downcast_ref::<logical::LinkJoin>().copied()
        else {
            unreachable!("LinkJoinRule dispatched only for logical::LinkJoin");
        };
        let [child, parent] = *inputs else {
            return Err(Error::internal("link_join missing two inputs"));
        };
        let output = join_schema(kind, operators[child].output(), operators[parent].output());
        let mut exprs = plan.expr_list(conditions).to_vec();
        exprs.push(rid);
        Ok(Arc::new(LinkJoin {
            inputs: [child, parent],
            kind,
            conditions,
            rid,
            keyed,
            exprs,
            output,
            provided: operators[child].node.properties(),
        }))
    }
}

#[derive(Debug)]
pub(super) struct DependentJoinRule;

impl PhysicalPlannerRule for DependentJoinRule {
    fn name(&self) -> &'static str {
        "dependent_join"
    }

    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::DependentJoin>()
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::DependentJoin { kind, conditions, .. }) =
            plan.node(node).downcast_ref::<logical::DependentJoin>().copied()
        else {
            unreachable!("DependentJoinRule dispatched only for logical::DependentJoin");
        };
        let [left, right] = *inputs else {
            return Err(Error::internal("dependent_join missing two inputs"));
        };
        let output = join_schema(kind, operators[left].output(), operators[right].output());
        let provided = combine_properties(
            operators[left].node.properties(),
            operators[right].node.properties(),
        );
        Ok(Arc::new(DependentJoin {
            inputs: [left, right],
            kind,
            conditions,
            exprs: plan.expr_list(conditions).to_vec(),
            output,
            provided,
        }))
    }
}
