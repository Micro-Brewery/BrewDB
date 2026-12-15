//! Visitor-driven logical-to-physical planning with open extension/override rules.
//!
//! All 26 built-in logical operators in `brew-logical-planner` dispatch directly through
//! [`LogicalOperatorVisitor`] (`PhysicalPlanVisitor`) into sibling `plan_*.rs` modules — zero
//! O(N) rule-table scans and compile-time exhaustiveness over all built-in operators.
//! Custom out-of-crate [`LogicalOperator`] extensions and targeted built-in overrides can be
//! registered via [`PhysicalPlanner::push_rule`]. Any unmapped extension operator returns
//! `Err(Error::not_implemented(...))` before any source is resolved.

use std::fmt::Debug;
use std::sync::{Arc, OnceLock};

use brew_common::{Error, Result};
use brew_logical_planner as logical;
use brew_logical_planner::{LogicalOperator, LogicalOperatorVisitor, NodeRef, Plan};

use super::plan_aggregate::{plan_aggregate, plan_consistent, plan_grouping_sets};
use super::plan_cte::{plan_cte_scan, plan_materialized_cte, plan_recursive_cte};
use super::plan_distinct::plan_distinct;
use super::plan_dummy::plan_dummy;
use super::plan_explain::plan_explain;
use super::plan_fetch::{Input as FetchInput, plan_fetch};
use super::plan_filter::plan_filter;
use super::plan_join::{plan_cross_product, plan_dependent_join, plan_join, plan_link_join};
use super::plan_limit::{plan_limit, plan_limit_percent, plan_limit_ties};
use super::plan_project::plan_project;
use super::plan_set_op::plan_set_op;
use super::plan_sort::{plan_sort, plan_top_n};
use super::plan_table_function::plan_lateral_function;
use super::plan_table_scan::plan_table_scan;
use super::plan_values::plan_values;
use super::plan_window::plan_window;
use crate::{Boundedness, Operator, PhysicalOperator, PhysicalPlan, Properties};

/// Pluggable rule converting a matching logical node into a [`PhysicalOperator`].
///
/// Extension/override rules added via [`PhysicalPlanner::push_rule`] are evaluated in reverse
/// registration order before built-in [`LogicalOperatorVisitor`] planning, allowing extensions to
/// handle custom [`LogicalOperator`] types or override built-in planning selectively.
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
    ) -> Result<Arc<dyn PhysicalOperator>>;
}

#[derive(Clone, Copy)]
enum Dispatch {
    BuiltinVisitor,
    ExtensionRule(usize),
}

/// Extensible visitor-driven logical-to-physical planner.
///
/// By default ([`Self::default_planner`]), built-in logical operators dispatch directly via
/// [`LogicalOperatorVisitor`] with zero rule-scan overhead, while `extension_rules` remains empty
/// unless custom extension or override rules are pushed via [`Self::push_rule`].
#[derive(Debug, Default)]
pub struct PhysicalPlanner {
    use_builtin_visitor: bool,
    extension_rules: Vec<Box<dyn PhysicalPlannerRule>>,
}

impl PhysicalPlanner {
    /// Creates an empty planner with neither built-in visitor dispatch nor custom rules enabled.
    #[must_use]
    pub fn empty() -> Self {
        Self { use_builtin_visitor: false, extension_rules: Vec::new() }
    }

    /// Creates the default planner covering all 26 built-in logical operators via
    /// [`LogicalOperatorVisitor`].
    #[must_use]
    pub fn default_planner() -> Self {
        Self { use_builtin_visitor: true, extension_rules: Vec::new() }
    }

    /// Appends a custom extension or override rule with higher priority than previously registered
    /// rules and the built-in visitor.
    pub fn push_rule(&mut self, rule: Box<dyn PhysicalPlannerRule>) {
        self.extension_rules.push(rule);
    }

    /// Returns the registered extension/override rule names in registration order.
    #[must_use]
    pub fn rule_names(&self) -> Vec<&'static str> {
        self.extension_rules.iter().map(|r| r.name()).collect()
    }

    /// Plans the logical subtree rooted at `root` into a validated [`PhysicalPlan`].
    ///
    /// # Errors
    /// If logical expression validation fails, any node is unmapped (checked before any source is
    /// resolved), source resolution fails, or physical plan validation fails.
    pub fn plan(&self, plan: &Plan, root: NodeRef) -> Result<PhysicalPlan> {
        plan.validate_logical_expressions()?;
        let mut post_order = Vec::new();
        self.admit_subtree(plan, root, &mut post_order)?;

        let mut operators = Vec::with_capacity(post_order.len());
        let mut child_stack: Vec<usize> = Vec::new();
        for (logical_ref, dispatch) in post_order {
            let arity = plan.node(logical_ref).arity();
            let split = child_stack
                .len()
                .checked_sub(arity)
                .ok_or_else(|| Error::internal("physical planner child stack underflow"))?;
            let inputs: Vec<usize> = child_stack.drain(split..).collect();
            if matches!(dispatch, Dispatch::BuiltinVisitor)
                && let [input] = inputs.as_slice()
                && plan.node(logical_ref).downcast_ref::<logical::Filter>().is_some()
                && super::plan_filter::fuse_filter(plan, logical_ref, &mut operators[*input])?
            {
                child_stack.push(*input);
                continue;
            }
            let node =
                match dispatch {
                    Dispatch::ExtensionRule(rule_index) => self.extension_rules[rule_index]
                        .plan_node(plan, logical_ref, &inputs, &mut operators)?,
                    Dispatch::BuiltinVisitor => {
                        plan_builtin_with_visitor(plan, logical_ref, &inputs, &mut operators)?
                    }
                };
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
        post_order: &mut Vec<(NodeRef, Dispatch)>,
    ) -> Result<()> {
        let dispatch = if !self.extension_rules.is_empty()
            && let Some(rule_idx) =
                self.extension_rules.iter().rposition(|rule| rule.matches(plan, node))
        {
            Dispatch::ExtensionRule(rule_idx)
        } else if self.use_builtin_visitor && is_builtin_operator(plan.node(node)) {
            Dispatch::BuiltinVisitor
        } else {
            return Err(Error::not_implemented(format!(
                "no PhysicalPlannerRule registered for logical operator `{}`",
                plan.node(node).keyword()
            )));
        };
        for child in plan.node(node).inputs() {
            self.admit_subtree(plan, child, post_order)?;
        }
        post_order.push((node, dispatch));
        Ok(())
    }
}

/// Checks via [`LogicalOperatorVisitor`] whether `op` is one of the 26 built-in logical operators.
fn is_builtin_operator(op: &dyn LogicalOperator) -> bool {
    struct BuiltinProbe(bool);
    impl LogicalOperatorVisitor for BuiltinProbe {
        fn visit_table_scan(&mut self, _: &logical::TableScan) {
            self.0 = true;
        }
        fn visit_filter(&mut self, _: &logical::Filter) {
            self.0 = true;
        }
        fn visit_project(&mut self, _: &logical::Project) {
            self.0 = true;
        }
        fn visit_dummy(&mut self, _: &logical::Dummy) {
            self.0 = true;
        }
        fn visit_explain(&mut self, _: &logical::Explain) {
            self.0 = true;
        }
        fn visit_insert(&mut self, _: &logical::Insert) {
            self.0 = true;
        }
        fn visit_chunk_scan(&mut self, _: &logical::ChunkScan) {
            self.0 = true;
        }
        fn visit_values(&mut self, _: &logical::Values) {
            self.0 = true;
        }
        fn visit_limit(&mut self, _: &logical::Limit) {
            self.0 = true;
        }
        fn visit_limit_percent(&mut self, _: &logical::LimitPercent) {
            self.0 = true;
        }
        fn visit_limit_ties(&mut self, _: &logical::LimitTies) {
            self.0 = true;
        }
        fn visit_sort(&mut self, _: &logical::Sort) {
            self.0 = true;
        }
        fn visit_top_n(&mut self, _: &logical::TopN) {
            self.0 = true;
        }
        fn visit_distinct(&mut self, _: &logical::Distinct) {
            self.0 = true;
        }
        fn visit_aggregate(&mut self, _: &logical::Aggregate) {
            self.0 = true;
        }
        fn visit_grouping_sets(&mut self, _: &logical::GroupingSets) {
            self.0 = true;
        }
        fn visit_consistent(&mut self, _: &logical::Consistent) {
            self.0 = true;
        }
        fn visit_join(&mut self, _: &logical::Join) {
            self.0 = true;
        }
        fn visit_cross_product(&mut self, _: &logical::CrossProduct) {
            self.0 = true;
        }
        fn visit_link_join(&mut self, _: &logical::LinkJoin) {
            self.0 = true;
        }
        fn visit_dependent_join(&mut self, _: &logical::DependentJoin) {
            self.0 = true;
        }
        fn visit_window(&mut self, _: &logical::Window) {
            self.0 = true;
        }
        fn visit_set_op(&mut self, _: &logical::SetOp) {
            self.0 = true;
        }
        fn visit_lateral_function(&mut self, _: &logical::LateralFunction) {
            self.0 = true;
        }
        fn visit_materialized_cte(&mut self, _: &logical::MaterializedCte) {
            self.0 = true;
        }
        fn visit_cte_scan(&mut self, _: &logical::CteScan) {
            self.0 = true;
        }
        fn visit_recursive_cte(&mut self, _: &logical::RecursiveCte) {
            self.0 = true;
        }
        fn visit_fetch(&mut self, _: &logical::Fetch) {
            self.0 = true;
        }
        fn visit_table_fetch(&mut self, _: &logical::TableFetch) {
            self.0 = true;
        }
        fn visit_extension(&mut self, _: &dyn LogicalOperator) {
            self.0 = false;
        }
    }
    let mut probe = BuiltinProbe(false);
    op.accept(&mut probe);
    probe.0
}

fn plan_builtin_with_visitor(
    plan: &Plan,
    reference: NodeRef,
    inputs: &[usize],
    operators: &mut Vec<Operator>,
) -> Result<Arc<dyn PhysicalOperator>> {
    // A standalone expansion has the same stream semantics as a lateral call
    // over one empty row. Give it a real input in the physical graph.
    if let Some(call) = plan.node(reference).function_scan()
        && matches!(
            call.execution,
            Some(
                brew_functions::table::TableExecution::ExpandList
                    | brew_functions::table::TableExecution::JsonWalk { .. }
            )
        )
    {
        let input = operators.len();
        operators.push(Operator { logical: reference, node: plan_dummy(&logical::Dummy)? });
        return plan_lateral_function(
            plan,
            &logical::LateralFunction {
                input: reference,
                index: call.index,
                function: call.function,
                execution: call.execution,
                args: call.args,
                options: call.options,
                settings: call.settings,
                columns: call.columns,
                ordinality: call.ordinality,
            },
            &[input],
            operators,
        );
    }
    struct PhysicalPlanVisitor<'a> {
        plan: &'a Plan,
        inputs: &'a [usize],
        operators: &'a mut [Operator],
        out: Option<Result<Arc<dyn PhysicalOperator>>>,
    }

    impl LogicalOperatorVisitor for PhysicalPlanVisitor<'_> {
        fn visit_table_scan(&mut self, op: &logical::TableScan) {
            self.out = Some(plan_table_scan(self.plan, op));
        }
        fn visit_filter(&mut self, op: &logical::Filter) {
            self.out = Some(plan_filter(self.plan, op, self.inputs, self.operators));
        }
        fn visit_project(&mut self, op: &logical::Project) {
            self.out = Some(plan_project(self.plan, op, self.inputs, self.operators));
        }
        fn visit_dummy(&mut self, op: &logical::Dummy) {
            self.out = Some(plan_dummy(op));
        }
        fn visit_explain(&mut self, op: &logical::Explain) {
            self.out = Some(plan_explain(op, self.inputs, self.operators));
        }
        fn visit_insert(&mut self, op: &logical::Insert) {
            self.out = Some(super::plan_insert::plan_insert(op, self.inputs));
        }
        fn visit_chunk_scan(&mut self, op: &logical::ChunkScan) {
            let source = crate::operators::table_scan::chunks::Batches(op.clone());
            self.out = Some(
                crate::TableScan::from_scanner(Arc::new(source), op.index)
                    .map(|scan| Arc::new(scan) as Arc<dyn PhysicalOperator>),
            );
        }
        fn visit_values(&mut self, op: &logical::Values) {
            self.out = Some(plan_values(self.plan, op));
        }
        fn visit_limit(&mut self, op: &logical::Limit) {
            self.out = Some(plan_limit(op, self.inputs, self.operators));
        }
        fn visit_limit_percent(&mut self, op: &logical::LimitPercent) {
            self.out = Some(plan_limit_percent(op, self.inputs, self.operators));
        }
        fn visit_limit_ties(&mut self, op: &logical::LimitTies) {
            self.out = Some(plan_limit_ties(self.plan, op, self.inputs, self.operators));
        }
        fn visit_sort(&mut self, op: &logical::Sort) {
            self.out = Some(plan_sort(self.plan, op, self.inputs, self.operators));
        }
        fn visit_top_n(&mut self, op: &logical::TopN) {
            self.out = Some(plan_top_n(self.plan, op, self.inputs, self.operators));
        }
        fn visit_distinct(&mut self, op: &logical::Distinct) {
            self.out = Some(plan_distinct(self.plan, op, self.inputs, self.operators));
        }
        fn visit_aggregate(&mut self, op: &logical::Aggregate) {
            self.out = Some(plan_aggregate(self.plan, op, self.inputs, self.operators));
        }
        fn visit_grouping_sets(&mut self, op: &logical::GroupingSets) {
            self.out = Some(plan_grouping_sets(self.plan, op, self.inputs, self.operators));
        }
        fn visit_consistent(&mut self, op: &logical::Consistent) {
            self.out = Some(plan_consistent(self.plan, op));
        }
        fn visit_join(&mut self, op: &logical::Join) {
            self.out = Some(plan_join(self.plan, op, self.inputs, self.operators));
        }
        fn visit_cross_product(&mut self, op: &logical::CrossProduct) {
            self.out = Some(plan_cross_product(op, self.inputs, self.operators));
        }
        fn visit_link_join(&mut self, op: &logical::LinkJoin) {
            self.out = Some(plan_link_join(self.plan, op, self.inputs, self.operators));
        }
        fn visit_dependent_join(&mut self, op: &logical::DependentJoin) {
            self.out = Some(plan_dependent_join(self.plan, op, self.inputs, self.operators));
        }
        fn visit_window(&mut self, op: &logical::Window) {
            self.out = Some(plan_window(self.plan, op, self.inputs, self.operators));
        }
        fn visit_set_op(&mut self, op: &logical::SetOp) {
            self.out = Some(plan_set_op(self.plan, op, self.inputs, self.operators));
        }
        fn visit_lateral_function(&mut self, op: &logical::LateralFunction) {
            self.out = Some(plan_lateral_function(self.plan, op, self.inputs, self.operators));
        }
        fn visit_materialized_cte(&mut self, op: &logical::MaterializedCte) {
            self.out = Some(plan_materialized_cte(op, self.inputs, self.operators));
        }
        fn visit_cte_scan(&mut self, op: &logical::CteScan) {
            self.out = Some(plan_cte_scan(self.plan, op));
        }
        fn visit_recursive_cte(&mut self, op: &logical::RecursiveCte) {
            self.out = Some(plan_recursive_cte(self.plan, op, self.inputs));
        }
        fn visit_fetch(&mut self, op: &logical::Fetch) {
            self.out =
                Some(plan_fetch(self.plan, FetchInput::File(op), self.inputs, self.operators));
        }
        fn visit_table_fetch(&mut self, op: &logical::TableFetch) {
            self.out =
                Some(plan_fetch(self.plan, FetchInput::Catalog(op), self.inputs, self.operators));
        }
        fn visit_extension(&mut self, op: &dyn LogicalOperator) {
            self.out = Some(Err(Error::not_implemented(format!(
                "no PhysicalPlannerRule registered for logical operator `{}`",
                op.keyword()
            ))));
        }
    }

    let mut visitor = PhysicalPlanVisitor { plan, inputs, operators, out: None };
    plan.node(reference).accept(&mut visitor);
    visitor.out.expect("LogicalOperatorVisitor sets out")
}

fn default_physical_planner() -> &'static PhysicalPlanner {
    static PLANNER: OnceLock<PhysicalPlanner> = OnceLock::new();
    PLANNER.get_or_init(PhysicalPlanner::default_planner)
}

/// Plan any logical subtree into a validated [`PhysicalPlan`] using the default
/// [`PhysicalPlanner`].
///
/// # Errors
/// If any node has no registered rule, or if input binding or output layout verification fails.
pub fn plan_physical(plan: &Plan, root: NodeRef) -> Result<PhysicalPlan> {
    default_physical_planner().plan(plan, root)
}

pub(super) fn combine_properties(left: Properties, right: Properties) -> Properties {
    let boundedness = match (left.boundedness, right.boundedness) {
        (Boundedness::Finite, Boundedness::Finite) => Boundedness::Finite,
        _ => Boundedness::Unknown,
    };
    Properties { boundedness }
}
