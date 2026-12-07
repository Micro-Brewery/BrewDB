//! Rule-driven logical-to-physical planning.
//!
//! All 26 built-in logical operators in `brew-logical-planner` are mapped to concrete
//! [`PhysicalOperator`] implementations via [`PhysicalPlannerRule`]s housed in sibling
//! `plan_*.rs` modules. There is no legacy fallback path: any unmapped custom extension operator
//! returns `Err(Error::not_implemented(...))` before any source is resolved.

use std::fmt::Debug;
use std::sync::{Arc, OnceLock};

use brew_common::{Error, Field, Result};
use brew_logical_planner::{NodeRef, Plan};

use super::plan_aggregate::{AggregateRule, ConsistentRule};
use super::plan_cte::{CteScanRule, MaterializedCteRule, RecursiveCteRule};
use super::plan_distinct::DistinctRule;
use super::plan_dummy::DummyRule;
use super::plan_fetch::{FetchRule, TableFetchRule};
use super::plan_filter::FilterRule;
use super::plan_get::ScanRule;
use super::plan_join::{CrossProductRule, DependentJoinRule, JoinRule, LinkJoinRule};
use super::plan_limit::{LimitPercentRule, LimitRule, LimitTiesRule};
use super::plan_project::ProjectRule;
use super::plan_set_op::SetOpRule;
use super::plan_sort::{SortRule, TopNRule};
use super::plan_table_function::{LateralFunctionRule, TableFunctionRule};
use super::plan_values::ValuesRule;
use super::plan_window::WindowRule;
use crate::{
    Boundedness, Operator, PhysicalOperator, PhysicalPlan, Properties, SourceBinding,
    TableReference,
};

/// Resolves a table reference and projected fields to a backend-defined source binding.
///
/// Planning resolves sources only after the whole requested subtree has been admitted.
pub trait SourceResolver {
    /// Resolve `name` and `fields` to an opaque source handle and projected column indices.
    ///
    /// # Errors
    /// If the table or any projected column is absent or invalid.
    fn resolve(&mut self, name: &TableReference, fields: &[Field]) -> Result<SourceBinding>;
}

/// Pluggable rule converting a matching logical node into a [`PhysicalOperator`].
///
/// Rules are evaluated in reverse registration order so custom extension rules added via
/// [`PhysicalPlanner::push_rule`] take priority over built-in defaults.
pub trait PhysicalPlannerRule: Debug + Send + Sync {
    /// Stable rule name for diagnostics.
    fn name(&self) -> &'static str;

    /// Returns true if this rule knows how to plan `node` in `plan`.
    fn matches(&self, plan: &Plan, node: NodeRef) -> bool;

    /// Converts `node` using already-planned child physical indices `inputs`.
    ///
    /// # Errors
    /// If planning the operator or resolving any source/binding fails.
    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>>;
}

/// Extensible rule-driven logical-to-physical planner.
#[derive(Debug, Default)]
pub struct PhysicalPlanner {
    rules: Vec<Box<dyn PhysicalPlannerRule>>,
}

impl PhysicalPlanner {
    /// Creates an empty planner with no rules registered.
    #[must_use]
    pub fn empty() -> Self {
        Self { rules: Vec::new() }
    }

    /// Creates the default planner covering all 26 built-in logical operators.
    #[must_use]
    pub fn default_planner() -> Self {
        let mut planner = Self::empty();
        planner.push_rule(Box::new(ScanRule));
        planner.push_rule(Box::new(FilterRule));
        planner.push_rule(Box::new(ProjectRule));
        planner.push_rule(Box::new(DummyRule));
        planner.push_rule(Box::new(ValuesRule));
        planner.push_rule(Box::new(LimitRule));
        planner.push_rule(Box::new(LimitPercentRule));
        planner.push_rule(Box::new(LimitTiesRule));
        planner.push_rule(Box::new(SortRule));
        planner.push_rule(Box::new(TopNRule));
        planner.push_rule(Box::new(DistinctRule));
        planner.push_rule(Box::new(AggregateRule));
        planner.push_rule(Box::new(ConsistentRule));
        planner.push_rule(Box::new(JoinRule));
        planner.push_rule(Box::new(CrossProductRule));
        planner.push_rule(Box::new(LinkJoinRule));
        planner.push_rule(Box::new(DependentJoinRule));
        planner.push_rule(Box::new(WindowRule));
        planner.push_rule(Box::new(SetOpRule));
        planner.push_rule(Box::new(TableFunctionRule));
        planner.push_rule(Box::new(LateralFunctionRule));
        planner.push_rule(Box::new(MaterializedCteRule));
        planner.push_rule(Box::new(CteScanRule));
        planner.push_rule(Box::new(RecursiveCteRule));
        planner.push_rule(Box::new(FetchRule));
        planner.push_rule(Box::new(TableFetchRule));
        planner
    }

    /// Appends a planning rule with higher priority than previously registered rules.
    pub fn push_rule(&mut self, rule: Box<dyn PhysicalPlannerRule>) {
        self.rules.push(rule);
    }

    /// Returns the registered rule names in registration order.
    #[must_use]
    pub fn rule_names(&self) -> Vec<&'static str> {
        self.rules.iter().map(|r| r.name()).collect()
    }

    /// Plans the logical subtree rooted at `root` into a validated [`PhysicalPlan`].
    ///
    /// # Errors
    /// If logical expression validation fails, any node has no registered rule (checked before any
    /// source is resolved), source resolution fails, or physical plan validation fails.
    pub fn plan(
        &self,
        plan: &Plan,
        root: NodeRef,
        resolver: &mut dyn SourceResolver,
    ) -> Result<PhysicalPlan> {
        plan.validate_logical_expressions()?;
        let mut post_order = Vec::new();
        self.admit_subtree(plan, root, &mut post_order)?;

        let mut operators = Vec::with_capacity(post_order.len());
        let mut child_stack: Vec<usize> = Vec::new();
        for (logical_ref, rule_index) in post_order {
            let arity = plan.node(logical_ref).arity();
            let split = child_stack
                .len()
                .checked_sub(arity)
                .ok_or_else(|| Error::internal("physical planner child stack underflow"))?;
            let inputs: Vec<usize> = child_stack.drain(split..).collect();
            let node = self.rules[rule_index].plan_node(
                plan,
                logical_ref,
                &inputs,
                &mut operators,
                resolver,
            )?;
            let id = operators.len();
            operators.push(Operator { logical: logical_ref, node });
            child_stack.push(id);
        }

        PhysicalPlan::new(operators, plan)
    }

    fn admit_subtree(
        &self,
        plan: &Plan,
        node: NodeRef,
        post_order: &mut Vec<(NodeRef, usize)>,
    ) -> Result<()> {
        let Some(rule_idx) = self.rules.iter().rposition(|rule| rule.matches(plan, node)) else {
            return Err(Error::not_implemented(format!(
                "no PhysicalPlannerRule registered for logical operator `{}`",
                plan.node(node).keyword()
            )));
        };
        for child in plan.node(node).inputs() {
            self.admit_subtree(plan, child, post_order)?;
        }
        post_order.push((node, rule_idx));
        Ok(())
    }
}

fn default_physical_planner() -> &'static PhysicalPlanner {
    static PLANNER: OnceLock<PhysicalPlanner> = OnceLock::new();
    PLANNER.get_or_init(PhysicalPlanner::default_planner)
}

/// Plan any logical subtree into a validated [`PhysicalPlan`] using the default
/// [`PhysicalPlanner`].
///
/// # Errors
/// If any node has no registered rule, or if source resolution, input binding or output layout
/// verification fails.
pub fn plan_physical(
    plan: &Plan,
    root: NodeRef,
    resolver: &mut impl SourceResolver,
) -> Result<PhysicalPlan> {
    default_physical_planner().plan(plan, root, resolver)
}

pub(super) fn combine_properties(left: Properties, right: Properties) -> Properties {
    let boundedness = match (left.boundedness, right.boundedness) {
        (Boundedness::Finite, Boundedness::Finite) => Boundedness::Finite,
        _ => Boundedness::Unknown,
    };
    Properties { boundedness }
}
