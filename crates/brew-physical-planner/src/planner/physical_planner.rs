//! Complete extensible rule-driven logical-to-physical planner ([`PhysicalPlanner`]).
//!
//! Covers all 26 logical operators in `brew-logical-planner`, producing a validated
//! [`PhysicalPlan`] with zero `Legacy` fallback.

use std::fmt::Debug;
use std::sync::{Arc, OnceLock};

use brew_common::{Error, Field, Result};
use brew_expr::ExprRef;
use brew_logical_planner as logical;
use brew_logical_planner::{JoinKind, NodeRef, Plan};

use crate::{
    Aggregate, Boundedness, Consistent, CrossProduct, CteScan, DependentJoin, Distinct, Dummy,
    Fetch, Join, LateralFunction, Limit, LimitPercent, LimitTies, LinkJoin, MaterializedCte,
    Operator, PhysicalOperator, PhysicalPlan, Properties, RecursiveCte, Schema, SetOp, Sort,
    SourceBinding, TableFetch, TableFunction, TableReference, TopN, Values, Window,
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

/// Extensible rule translating one logical operator family into a [`PhysicalOperator`].
pub trait PhysicalPlannerRule: Debug + Send + Sync {
    /// Canonical lowercase rule name.
    fn name(&self) -> &'static str;

    /// Returns `true` if this rule handles the logical operator at `node`.
    fn matches(&self, plan: &Plan, node: NodeRef) -> bool;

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

    /// Creates a physical planner pre-populated with rules for all 26 built-in logical operators.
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
        planner.register_rule(Arc::new(AggregateRule));
        planner.register_rule(Arc::new(ConsistentRule));
        planner.register_rule(Arc::new(JoinRule));
        planner.register_rule(Arc::new(CrossProductRule));
        planner.register_rule(Arc::new(LinkJoinRule));
        planner.register_rule(Arc::new(DependentJoinRule));
        planner.register_rule(Arc::new(WindowRule));
        planner.register_rule(Arc::new(SetOpRule));
        planner.register_rule(Arc::new(TableFunctionRule));
        planner.register_rule(Arc::new(LateralFunctionRule));
        planner.register_rule(Arc::new(MaterializedCteRule));
        planner.register_rule(Arc::new(CteScanRule));
        planner.register_rule(Arc::new(RecursiveCteRule));
        planner.register_rule(Arc::new(FetchRule));
        planner.register_rule(Arc::new(TableFetchRule));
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
    /// Performs a dry-run admission walk first so unsupported extension operators fail cleanly
    /// without invoking [`SourceResolver::resolve`].
    ///
    /// # Errors
    /// If any logical operator has no matching rule, or if source resolution, input binding, or
    /// physical plan validation fails.
    pub fn plan(
        &self,
        plan: &Plan,
        root: NodeRef,
        resolver: &mut dyn SourceResolver,
    ) -> Result<PhysicalPlan> {
        plan.validate_logical_expressions()?;
        let mut order: Vec<(NodeRef, usize)> = Vec::new();
        self.admit_subtree(plan, root, &mut order)?;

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

fn join_schema(kind: JoinKind, left: &Schema, right: &Schema) -> Schema {
    if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
        left.clone()
    } else {
        Schema::concat(left, right)
    }
}

fn combine_properties(left: Properties, right: Properties) -> Properties {
    let boundedness = match (left.boundedness, right.boundedness) {
        (Boundedness::Finite, Boundedness::Finite) => Boundedness::Finite,
        _ => Boundedness::Unknown,
    };
    Properties { boundedness }
}

// ---------------------------------------------------------------------------
// Built-in physical planning rules (all 26 logical operators)
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct ScanRule;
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

#[derive(Debug)]
struct FilterRule;
impl PhysicalPlannerRule for FilterRule {
    fn name(&self) -> &'static str {
        "filter"
    }
    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::Filter>()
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
    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::Project>()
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
    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::Dummy>()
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
    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::Values>()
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
    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::Limit>()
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
    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::LimitPercent>()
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
    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::LimitTies>()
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
    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::Sort>()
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
    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::TopN>()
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
    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::Distinct>()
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

#[derive(Debug)]
struct AggregateRule;
impl PhysicalPlannerRule for AggregateRule {
    fn name(&self) -> &'static str {
        "aggregate"
    }
    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::Aggregate>()
    }
    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::Aggregate { index, groups, aggregates, .. }) =
            plan.node(node).downcast_ref::<logical::Aggregate>().copied()
        else {
            unreachable!("AggregateRule dispatched only for logical::Aggregate");
        };
        let input = *inputs.first().ok_or_else(|| Error::internal("aggregate missing input"))?;
        let group_exprs = plan.expr_list(groups);
        let agg_exprs = plan.expr_list(aggregates);
        let mut exprs = Vec::with_capacity(group_exprs.len() + agg_exprs.len());
        exprs.extend_from_slice(group_exprs);
        exprs.extend_from_slice(agg_exprs);
        let fields: Vec<Field> = exprs
            .iter()
            .enumerate()
            .map(|(pos, &e)| Field::new(format!("c{pos}"), plan.expr_type(e).clone()))
            .collect();
        Ok(Arc::new(Aggregate {
            input,
            index,
            groups,
            aggregates,
            exprs,
            output: Schema::numbered(fields, index),
            provided: operators[input].node.properties(),
        }))
    }
}

#[derive(Debug)]
struct ConsistentRule;
impl PhysicalPlannerRule for ConsistentRule {
    fn name(&self) -> &'static str {
        "consistent"
    }
    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::Consistent>()
    }
    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        _inputs: &[usize],
        _operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::Consistent { index, columns, reducer }) =
            plan.node(node).downcast_ref::<logical::Consistent>().copied()
        else {
            unreachable!("ConsistentRule dispatched only for logical::Consistent");
        };
        let fields = plan.field_list(columns).to_vec();
        Ok(Arc::new(Consistent {
            index,
            columns,
            reducer,
            output: Schema::numbered(fields, index),
            provided: Properties { boundedness: Boundedness::Finite },
        }))
    }
}

#[derive(Debug)]
struct JoinRule;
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
struct CrossProductRule;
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
struct LinkJoinRule;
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
struct DependentJoinRule;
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

#[derive(Debug)]
struct WindowRule;
impl PhysicalPlannerRule for WindowRule {
    fn name(&self) -> &'static str {
        "window"
    }
    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::Window>()
    }
    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::Window { index, partition, order, frame, expressions, .. }) =
            plan.node(node).downcast_ref::<logical::Window>().copied()
        else {
            unreachable!("WindowRule dispatched only for logical::Window");
        };
        let input = *inputs.first().ok_or_else(|| Error::internal("window missing input"))?;
        let mut exprs = Vec::new();
        exprs.extend_from_slice(plan.expr_list(partition));
        exprs.extend(plan.sort_key_list(order).iter().map(|k| k.expr));
        exprs.extend_from_slice(plan.expr_list(expressions));
        let added_fields: Vec<Field> = plan
            .expr_list(expressions)
            .iter()
            .enumerate()
            .map(|(pos, &e)| Field::new(format!("w{pos}"), plan.expr_type(e).clone()))
            .collect();
        let output = Schema::concat(operators[input].output(), &Schema::numbered(added_fields, index));
        Ok(Arc::new(Window {
            input,
            index,
            partition,
            order,
            frame,
            windows: expressions,
            exprs,
            output,
            provided: operators[input].node.properties(),
        }))
    }
}

#[derive(Debug)]
struct SetOpRule;
impl PhysicalPlannerRule for SetOpRule {
    fn name(&self) -> &'static str {
        "set_op"
    }
    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::SetOp>()
    }
    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::SetOp { kind, all, index, .. }) =
            plan.node(node).downcast_ref::<logical::SetOp>().copied()
        else {
            unreachable!("SetOpRule dispatched only for logical::SetOp");
        };
        let [left, right] = *inputs else {
            return Err(Error::internal("set_op missing two inputs"));
        };
        let fields: Vec<Field> = operators[left]
            .output()
            .fields()
            .iter()
            .zip(plan.node(node).output_columns(plan))
            .map(|(f, (_, ty))| Field::new(f.name.clone(), ty))
            .collect();
        let provided = combine_properties(
            operators[left].node.properties(),
            operators[right].node.properties(),
        );
        Ok(Arc::new(SetOp {
            inputs: [left, right],
            kind,
            all,
            index,
            output: Schema::numbered(fields, index),
            provided,
        }))
    }
}

#[derive(Debug)]
struct TableFunctionRule;
impl PhysicalPlannerRule for TableFunctionRule {
    fn name(&self) -> &'static str {
        "table_function"
    }
    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::TableFunction>()
    }
    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        _inputs: &[usize],
        _operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::TableFunction {
            index,
            function,
            args,
            options,
            settings,
            columns,
            ordinality,
        }) = plan.node(node).downcast_ref::<logical::TableFunction>().copied()
        else {
            unreachable!("TableFunctionRule dispatched only for logical::TableFunction");
        };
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
}

#[derive(Debug)]
struct LateralFunctionRule;
impl PhysicalPlannerRule for LateralFunctionRule {
    fn name(&self) -> &'static str {
        "lateral_function"
    }
    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::LateralFunction>()
    }
    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::LateralFunction {
            index,
            function,
            args,
            options,
            settings,
            columns,
            ordinality,
            ..
        }) = plan.node(node).downcast_ref::<logical::LateralFunction>().copied()
        else {
            unreachable!("LateralFunctionRule dispatched only for logical::LateralFunction");
        };
        let input =
            *inputs.first().ok_or_else(|| Error::internal("lateral_function missing input"))?;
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
}

#[derive(Debug)]
struct MaterializedCteRule;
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
struct CteScanRule;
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
struct RecursiveCteRule;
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

#[derive(Debug)]
struct FetchRule;
impl PhysicalPlannerRule for FetchRule {
    fn name(&self) -> &'static str {
        "fetch"
    }
    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::Fetch>()
    }
    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::Fetch { index, args, columns, row, .. }) =
            plan.node(node).downcast_ref::<logical::Fetch>().copied()
        else {
            unreachable!("FetchRule dispatched only for logical::Fetch");
        };
        let input = *inputs.first().ok_or_else(|| Error::internal("fetch missing input"))?;
        let mut exprs: Vec<ExprRef> = plan.expr_list(args).to_vec();
        exprs.push(row);
        let fields = plan.field_list(columns).to_vec();
        Ok(Arc::new(Fetch {
            input,
            index,
            args,
            columns,
            row,
            exprs,
            output: Schema::numbered(fields, index),
            provided: operators[input].node.properties(),
        }))
    }
}

#[derive(Debug)]
struct TableFetchRule;
impl PhysicalPlannerRule for TableFetchRule {
    fn name(&self) -> &'static str {
        "table_fetch"
    }
    fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
        plan.node(node).is::<logical::TableFetch>()
    }
    fn plan_node(
        &self,
        plan: &Plan,
        node: NodeRef,
        inputs: &[usize],
        operators: &mut Vec<Operator>,
        _resolver: &mut dyn SourceResolver,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let Some(logical::TableFetch { index, catalog, schema, table, columns, row, .. }) =
            plan.node(node).downcast_ref::<logical::TableFetch>().copied()
        else {
            unreachable!("TableFetchRule dispatched only for logical::TableFetch");
        };
        let input = *inputs.first().ok_or_else(|| Error::internal("table_fetch missing input"))?;
        let fields = plan.field_list(columns).to_vec();
        Ok(Arc::new(TableFetch {
            input,
            index,
            catalog,
            schema,
            table,
            columns,
            row,
            exprs: vec![row],
            output: Schema::numbered(fields, index),
            provided: operators[input].node.properties(),
        }))
    }
}
