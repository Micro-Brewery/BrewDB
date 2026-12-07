//! Extensible rule-driven logical-to-physical planner ([`PhysicalPlanner`]).
//!
//! Plans logical subtrees into validated [`PhysicalPlan`]s using pluggable [`PhysicalPlannerRule`]
//! registrations. Remaining multi-input and stateful operators (`Aggregate`, `Join`, `Window`,
//! `SetOp`, `TableFunction`, CTEs) migrate in Phase R6, after which [`PlanAttempt::Legacy`] is
//! retired completely.

use std::fmt::Debug;
use std::sync::{Arc, OnceLock};

use brew_common::{Error, Field, Result};
use brew_expr::{Expr, ExprRef};
use brew_logical_planner as logical;
use brew_logical_planner::{NodeRef, Plan};

use crate::{
    Boundedness, Distinct, Dummy, Limit, LimitPercent, LimitTies, Operator, PhysicalOperator,
    PhysicalPlan, Properties, Schema, Sort, SourceBinding, TableReference, TopN, Values,
};

use super::{plan_filter::plan_filter, plan_get::plan_get, plan_project::plan_project};

/// The narrow source lookup needed by physical planning.
///
/// The concrete catalog/Rows adapter lives outside this crate and retains table resources in its
/// own preparation context.
pub trait SourceResolver {
    /// Resolve the source and its stored projection once.
    ///
    /// # Errors
    /// If the table or a projected column no longer exists.
    fn resolve(&mut self, table: &TableReference, projection: &[Field]) -> Result<SourceBinding>;
}

/// Explicit temporary routes while R6 finishes migrating the remaining logical operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LegacyReason {
    /// Logical relation family not yet migrated into `brew-physical-planner` (migrated in R6).
    Relation,
    /// Lambda/correlated expression scope; handled by legacy scope lowering until R6.
    ExpressionScope,
}

/// Planning is either a validated physical plan or a named temporary fallback.
#[derive(Debug)]
pub enum PlanAttempt {
    /// Selected operations ready for backend preparation.
    Planned(PhysicalPlan),
    /// The logical root and reason handed to the remaining legacy builder.
    Legacy {
        /// Root that the legacy builder must handle.
        root: NodeRef,
        /// Why it is still on the legacy path.
        reason: LegacyReason,
    },
}

/// Admission status returned by [`PhysicalPlannerRule::admit`] before opening any sources.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuleMatch {
    /// This rule does not apply to the logical node.
    NoMatch,
    /// This rule matches and can plan the logical node.
    Matched,
    /// This rule recognizes the logical node, but must fall back for the given reason.
    Deferred(LegacyReason),
}

/// Extensible rule translating one logical operator family into a [`PhysicalOperator`].
pub trait PhysicalPlannerRule: Debug + Send + Sync {
    /// Canonical lowercase rule name.
    fn name(&self) -> &'static str;

    /// Dry-run admission check called before any [`SourceResolver::resolve`] call.
    fn admit(&self, plan: &Plan, node: NodeRef) -> RuleMatch;

    /// Builds the physical operator for `node` given its already-planned child indices in
    /// `operators`.
    ///
    /// # Errors
    /// Returns an error if source resolution, input binding, or validation fails.
    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>>;
}

/// Rule-driven logical-to-physical planner producing a validated [`PhysicalPlan`].
#[derive(Debug, Default, Clone)]
pub struct PhysicalPlanner {
    rules: Vec<Arc<dyn PhysicalPlannerRule>>,
}

impl PhysicalPlanner {
    /// Creates an empty physical planner with no rules installed.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a physical planner pre-populated with all built-in physical planning rules.
    #[must_use]
    pub fn default_planner() -> Self {
        let mut planner = Self::new();
        planner.register_rule(Arc::new(ScanRule));
        planner.register_rule(Arc::new(FilterRule));
        planner.register_rule(Arc::new(ProjectRule));
        planner.register_rule(Arc::new(DummyRule));
        planner.register_rule(Arc::new(ValuesRule));
        planner.register_rule(Arc::new(LimitRule));
        planner.register_rule(Arc::new(LimitPercentRule));
        planner.register_rule(Arc::new(LimitTiesRule));
        planner.register_rule(Arc::new(SortRule));
        planner.register_rule(Arc::new(TopNRule));
        planner.register_rule(Arc::new(DistinctRule));
        planner
    }

    /// Registers a planning rule (later registrations take precedence over earlier ones).
    pub fn register_rule(&mut self, rule: Arc<dyn PhysicalPlannerRule>) {
        self.rules.push(rule);
    }

    /// Lists registered rule names in registration order.
    #[must_use]
    pub fn rule_names(&self) -> Vec<&'static str> {
        self.rules.iter().map(|rule| rule.name()).collect()
    }

    /// Plans the logical subtree rooted at `root` into a validated [`PhysicalPlan`].
    ///
    /// Performs a dry-run admission walk first so unsupported subtrees return
    /// [`PlanAttempt::Legacy`] without invoking [`SourceResolver::resolve`].
    ///
    /// # Errors
    /// If source resolution, input binding, or physical plan validation fails.
    pub fn plan(
        &self,
        plan: &Plan,
        root: NodeRef,
        resolver: &mut dyn SourceResolver,
    ) -> Result<PlanAttempt> {
        plan.validate_logical_expressions()?;
        let mut order: Vec<(NodeRef, usize)> = Vec::new();
        if let Some(reason) = self.admit_subtree(plan, root, &mut order) {
            return Ok(PlanAttempt::Legacy { root, reason });
        }

        // Build bottom-up in post-order, mapping each planned logical step to its physical index.
        let mut operators = Vec::with_capacity(order.len());
        let mut child_stack: Vec<usize> = Vec::with_capacity(order.len());
        for (logical_ref, rule_index) in order {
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

        Ok(PlanAttempt::Planned(PhysicalPlan::new(operators, plan)?))
    }

    fn admit_subtree(
        &self,
        plan: &Plan,
        node: NodeRef,
        post_order: &mut Vec<(NodeRef, usize)>,
    ) -> Option<LegacyReason> {
        let mut matched_rule: Option<usize> = None;
        for (idx, rule) in self.rules.iter().enumerate().rev() {
            match rule.admit(plan, node) {
                RuleMatch::NoMatch => continue,
                RuleMatch::Matched => {
                    matched_rule = Some(idx);
                    break;
                }
                RuleMatch::Deferred(reason) => return Some(reason),
            }
        }
        let Some(rule_idx) = matched_rule else {
            return Some(LegacyReason::Relation);
        };
        for child in plan.node(node).inputs() {
            if let Some(reason) = self.admit_subtree(plan, child, post_order) {
                return Some(reason);
            }
        }
        post_order.push((node, rule_idx));
        None
    }
}

fn default_physical_planner() -> &'static PhysicalPlanner {
    static PLANNER: OnceLock<PhysicalPlanner> = OnceLock::new();
    PLANNER.get_or_init(PhysicalPlanner::default_planner)
}

/// Plan a logical subtree using the default [`PhysicalPlanner`].
///
/// # Errors
/// If source resolution, input binding or output layout verification fails. Those failures are
/// errors, never reasons to quietly retry through the legacy builder.
pub fn plan_physical(
    plan: &Plan,
    root: NodeRef,
    resolver: &mut impl SourceResolver,
) -> Result<PlanAttempt> {
    default_physical_planner().plan(plan, root, resolver)
}

fn scalar_scope(plan: &Plan, expr: ExprRef) -> bool {
    let mut scalar = true;
    brew_expr::visit_expr(plan, expr, &mut |reference| {
        if matches!(
            plan.expr(reference),
            Expr::Lambda { .. }
                | Expr::LambdaParam(_)
                | Expr::Aggregate { .. }
                | Expr::Window { .. }
        ) {
            scalar = false;
            brew_expr::VisitControl::Stop
        } else {
            brew_expr::VisitControl::Continue
        }
    });
    scalar
}

// ---------------------------------------------------------------------------
// Built-in physical planning rules (Scan, Filter, Project + Batch 1)
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct ScanRule;

impl PhysicalPlannerRule for ScanRule {
    fn name(&self) -> &'static str {
        "scan"
    }

    fn admit(&self, plan: &Plan, node: NodeRef) -> RuleMatch {
        if plan.node(node).is::<logical::Get>() {
            RuleMatch::Matched
        } else {
            RuleMatch::NoMatch
        }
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

#[derive(Debug)]
struct FilterRule;

impl PhysicalPlannerRule for FilterRule {
    fn name(&self) -> &'static str {
        "filter"
    }

    fn admit(&self, plan: &Plan, node: NodeRef) -> RuleMatch {
        let Some(logical::Filter { predicate, .. }) =
            plan.node(node).downcast_ref::<logical::Filter>().copied()
        else {
            return RuleMatch::NoMatch;
        };
        if scalar_scope(plan, predicate) {
            RuleMatch::Matched
        } else {
            RuleMatch::Deferred(LegacyReason::ExpressionScope)
        }
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let input = *inputs.first().ok_or_else(|| Error::internal("filter missing input"))?;
        plan_filter(plan, node, input, operators)
    }
}

#[derive(Debug)]
struct ProjectRule;

impl PhysicalPlannerRule for ProjectRule {
    fn name(&self) -> &'static str {
        "project"
    }

    fn admit(&self, plan: &Plan, node: NodeRef) -> RuleMatch {
        let Some(logical::Project { exprs, .. }) =
            plan.node(node).downcast_ref::<logical::Project>().copied()
        else {
            return RuleMatch::NoMatch;
        };
        if plan.expr_list(exprs).iter().all(|&expr| scalar_scope(plan, expr)) {
            RuleMatch::Matched
        } else {
            RuleMatch::Deferred(LegacyReason::ExpressionScope)
        }
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let input = *inputs.first().ok_or_else(|| Error::internal("project missing input"))?;
        plan_project(plan, node, input, operators)
    }
}

#[derive(Debug)]
struct DummyRule;

impl PhysicalPlannerRule for DummyRule {
    fn name(&self) -> &'static str {
        "dummy"
    }

    fn admit(&self, plan: &Plan, node: NodeRef) -> RuleMatch {
        if plan.node(node).is::<logical::Dummy>() {
            RuleMatch::Matched
        } else {
            RuleMatch::NoMatch
        }
    }

    fn plan_node(
        &self,
        _plan: &Plan,
        _node: NodeRef,
        _inputs: &[usize],
        _operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        Ok(Arc::new(Dummy::new()))
    }
}

#[derive(Debug)]
struct ValuesRule;

impl PhysicalPlannerRule for ValuesRule {
    fn name(&self) -> &'static str {
        "values"
    }

    fn admit(&self, plan: &Plan, node: NodeRef) -> RuleMatch {
        let Some(logical::Values { rows, .. }) =
            plan.node(node).downcast_ref::<logical::Values>().copied()
        else {
            return RuleMatch::NoMatch;
        };
        for &row in plan.row_list(rows) {
            if !plan.expr_list(row).iter().all(|&e| scalar_scope(plan, e)) {
                return RuleMatch::Deferred(LegacyReason::ExpressionScope);
            }
        }
        RuleMatch::Matched
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        _inputs: &[usize],
        _operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::Values { index, columns, rows }) =
            plan.node(node).downcast_ref::<logical::Values>().copied()
        else {
            unreachable!("ValuesRule dispatched only for logical::Values");
        };
        let fields = plan.field_list(columns).to_vec();
        let mut exprs = Vec::new();
        for &row in plan.row_list(rows) {
            exprs.extend_from_slice(plan.expr_list(row));
        }
        Ok(Arc::new(Values {
            index,
            columns,
            rows,
            exprs,
            output: Schema::numbered(fields, index),
            provided: Properties { boundedness: Boundedness::Finite },
        }))
    }
}

#[derive(Debug)]
struct LimitRule;

impl PhysicalPlannerRule for LimitRule {
    fn name(&self) -> &'static str {
        "limit"
    }

    fn admit(&self, plan: &Plan, node: NodeRef) -> RuleMatch {
        let Some(logical::Limit { count, offset, .. }) =
            plan.node(node).downcast_ref::<logical::Limit>().copied()
        else {
            return RuleMatch::NoMatch;
        };
        for expr in count.read().into_iter().chain(offset.read()) {
            if !scalar_scope(plan, expr) {
                return RuleMatch::Deferred(LegacyReason::ExpressionScope);
            }
        }
        RuleMatch::Matched
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::Limit { count, offset, .. }) =
            plan.node(node).downcast_ref::<logical::Limit>().copied()
        else {
            unreachable!("LimitRule dispatched only for logical::Limit");
        };
        let input = *inputs.first().ok_or_else(|| Error::internal("limit missing input"))?;
        let exprs = count.read().into_iter().chain(offset.read()).collect();
        Ok(Arc::new(Limit {
            input,
            count,
            offset,
            exprs,
            output: operators[input].output().clone(),
            provided: operators[input].node.properties(),
        }))
    }
}

#[derive(Debug)]
struct LimitPercentRule;

impl PhysicalPlannerRule for LimitPercentRule {
    fn name(&self) -> &'static str {
        "limit_percent"
    }

    fn admit(&self, plan: &Plan, node: NodeRef) -> RuleMatch {
        let Some(logical::LimitPercent { percent, offset, .. }) =
            plan.node(node).downcast_ref::<logical::LimitPercent>().copied()
        else {
            return RuleMatch::NoMatch;
        };
        for expr in percent.read().into_iter().chain(offset.read()) {
            if !scalar_scope(plan, expr) {
                return RuleMatch::Deferred(LegacyReason::ExpressionScope);
            }
        }
        RuleMatch::Matched
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::LimitPercent { percent, offset, .. }) =
            plan.node(node).downcast_ref::<logical::LimitPercent>().copied()
        else {
            unreachable!("LimitPercentRule dispatched only for logical::LimitPercent");
        };
        let input = *inputs.first().ok_or_else(|| Error::internal("limit_percent missing input"))?;
        let exprs = percent.read().into_iter().chain(offset.read()).collect();
        Ok(Arc::new(LimitPercent {
            input,
            percent,
            offset,
            exprs,
            output: operators[input].output().clone(),
            provided: operators[input].node.properties(),
        }))
    }
}

#[derive(Debug)]
struct LimitTiesRule;

impl PhysicalPlannerRule for LimitTiesRule {
    fn name(&self) -> &'static str {
        "limit_ties"
    }

    fn admit(&self, plan: &Plan, node: NodeRef) -> RuleMatch {
        let Some(logical::LimitTies { keys, count, offset, .. }) =
            plan.node(node).downcast_ref::<logical::LimitTies>().copied()
        else {
            return RuleMatch::NoMatch;
        };
        for expr in plan
            .sort_key_list(keys)
            .iter()
            .map(|k| k.expr)
            .chain(count.read())
            .chain(offset.read())
        {
            if !scalar_scope(plan, expr) {
                return RuleMatch::Deferred(LegacyReason::ExpressionScope);
            }
        }
        RuleMatch::Matched
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::LimitTies { keys, count, offset, .. }) =
            plan.node(node).downcast_ref::<logical::LimitTies>().copied()
        else {
            unreachable!("LimitTiesRule dispatched only for logical::LimitTies");
        };
        let input = *inputs.first().ok_or_else(|| Error::internal("limit_ties missing input"))?;
        let exprs = plan
            .sort_key_list(keys)
            .iter()
            .map(|k| k.expr)
            .chain(count.read())
            .chain(offset.read())
            .collect();
        Ok(Arc::new(LimitTies {
            input,
            keys,
            count,
            offset,
            exprs,
            output: operators[input].output().clone(),
            provided: operators[input].node.properties(),
        }))
    }
}

#[derive(Debug)]
struct SortRule;

impl PhysicalPlannerRule for SortRule {
    fn name(&self) -> &'static str {
        "sort"
    }

    fn admit(&self, plan: &Plan, node: NodeRef) -> RuleMatch {
        let Some(logical::Sort { keys, .. }) =
            plan.node(node).downcast_ref::<logical::Sort>().copied()
        else {
            return RuleMatch::NoMatch;
        };
        if plan.sort_key_list(keys).iter().all(|k| scalar_scope(plan, k.expr)) {
            RuleMatch::Matched
        } else {
            RuleMatch::Deferred(LegacyReason::ExpressionScope)
        }
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::Sort { keys, .. }) =
            plan.node(node).downcast_ref::<logical::Sort>().copied()
        else {
            unreachable!("SortRule dispatched only for logical::Sort");
        };
        let input = *inputs.first().ok_or_else(|| Error::internal("sort missing input"))?;
        let exprs = plan.sort_key_list(keys).iter().map(|k| k.expr).collect();
        Ok(Arc::new(Sort {
            input,
            keys,
            exprs,
            output: operators[input].output().clone(),
            provided: operators[input].node.properties(),
        }))
    }
}

#[derive(Debug)]
struct TopNRule;

impl PhysicalPlannerRule for TopNRule {
    fn name(&self) -> &'static str {
        "top_n"
    }

    fn admit(&self, plan: &Plan, node: NodeRef) -> RuleMatch {
        let Some(logical::TopN { keys, .. }) =
            plan.node(node).downcast_ref::<logical::TopN>().copied()
        else {
            return RuleMatch::NoMatch;
        };
        if plan.sort_key_list(keys).iter().all(|k| scalar_scope(plan, k.expr)) {
            RuleMatch::Matched
        } else {
            RuleMatch::Deferred(LegacyReason::ExpressionScope)
        }
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::TopN { keys, count, offset, .. }) =
            plan.node(node).downcast_ref::<logical::TopN>().copied()
        else {
            unreachable!("TopNRule dispatched only for logical::TopN");
        };
        let input = *inputs.first().ok_or_else(|| Error::internal("top_n missing input"))?;
        let exprs = plan.sort_key_list(keys).iter().map(|k| k.expr).collect();
        Ok(Arc::new(TopN {
            input,
            keys,
            count,
            offset,
            exprs,
            output: operators[input].output().clone(),
            provided: operators[input].node.properties(),
        }))
    }
}

#[derive(Debug)]
struct DistinctRule;

impl PhysicalPlannerRule for DistinctRule {
    fn name(&self) -> &'static str {
        "distinct"
    }

    fn admit(&self, plan: &Plan, node: NodeRef) -> RuleMatch {
        let Some(logical::Distinct { on, .. }) =
            plan.node(node).downcast_ref::<logical::Distinct>().copied()
        else {
            return RuleMatch::NoMatch;
        };
        if plan.expr_list(on).iter().all(|&e| scalar_scope(plan, e)) {
            RuleMatch::Matched
        } else {
            RuleMatch::Deferred(LegacyReason::ExpressionScope)
        }
    }

    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::Distinct { on, .. }) =
            plan.node(node).downcast_ref::<logical::Distinct>().copied()
        else {
            unreachable!("DistinctRule dispatched only for logical::Distinct");
        };
        let input = *inputs.first().ok_or_else(|| Error::internal("distinct missing input"))?;
        let exprs = plan.expr_list(on).to_vec();
        Ok(Arc::new(Distinct {
            input,
            on,
            exprs,
            output: operators[input].output().clone(),
            provided: operators[input].node.properties(),
        }))
    }
}
