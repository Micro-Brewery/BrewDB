use crate::{
    Aggregate, CrossProduct, CteScan, Distinct, Dummy, Filter, FilterMode, Join, Limit,
    MaterializedCte, Project, SetOp, Sort, SourceBinding, SourceId, SourceResolver, TableReference,
    TopN, Values, plan_physical,
};
use brew_common::{ErrorCode, Field, LogicalType, Result};
use brew_expr::{
    ColumnBinding, ColumnExpr, CompareExpr, ExprAccess, FunctionExpr, InputExpr, LambdaExpr,
    LambdaParamExpr,
};
use brew_logical_planner::{ExpressionScope, LogicalOperator, NodeRef, Plan};

#[derive(Default)]
struct Sources {
    calls: usize,
}
impl SourceResolver for Sources {
    fn resolve(&mut self, _: &TableReference, fields: &[Field]) -> Result<SourceBinding> {
        self.calls += 1;
        Ok(SourceBinding { source: SourceId(0), columns: (0..fields.len()).map(Some).collect() })
    }
}

#[test]
fn planned_scan_filter_project_has_one_source_resolution_and_fixed_slots() {
    let plan = Plan::parse("Project #1 [#0.1::INTEGER AS second, #0.0::INTEGER AS first]\n  Filter (#0.0::INTEGER > 0::INTEGER)::BOOLEAN\n    Get memory.main.t AS t #0 [a::INTEGER, b::INTEGER]").expect("logical plan");
    let before = plan.to_string();
    let mut sources = Sources::default();
    let physical = plan_physical(&plan, plan.root(), &mut sources).expect("plan");
    assert_eq!(sources.calls, 1);
    assert_eq!(physical.operators().len(), 3);
    assert_eq!(
        physical.operators()[1].node.downcast_ref::<Filter>().expect("filter").mode,
        FilterMode::Scan
    );
    let project = physical.operators()[2].node.downcast_ref::<Project>().expect("project");
    let (exprs, inputs) = (&project.exprs, &project.bindings);
    let view = inputs.expressions(&plan);
    assert_eq!(view.expr_as::<InputExpr>(exprs[0]), Some(&InputExpr::new(1)));
    assert_eq!(view.expr_as::<InputExpr>(exprs[1]), Some(&InputExpr::new(0)));
    assert_eq!(plan.to_string(), before);
    plan.validate().expect("logical arena unchanged");
    assert!(physical.explain().contains("Filter (in Scan)"));
    assert!(physical.explain().contains("physical=2, logical=2"));
}

#[test]
fn a_filter_above_reordered_projection_stays_a_stream() {
    let plan = Plan::parse("Filter (#1.0::INTEGER > 0::INTEGER)::BOOLEAN\n  Project #1 [#0.1::INTEGER AS b, #0.0::INTEGER AS a]\n    Get memory.main.t AS t #0 [a::INTEGER, b::INTEGER]").expect("logical plan");
    let physical = plan_physical(&plan, plan.root(), &mut Sources::default()).expect("plan");
    let filter = physical.operators()[2].node.downcast_ref::<Filter>().expect("filter");
    assert_eq!(filter.mode, FilterMode::Stream);
    let predicate = filter.predicate;
    let view = filter.bindings.expressions(&plan);
    let Some(&CompareExpr { left, .. }) = view.expr_as::<CompareExpr>(predicate) else {
        panic!("comparison")
    };
    assert_eq!(view.expr_as::<InputExpr>(left), Some(&InputExpr::new(0)));
}

#[test]
fn all_builtin_logical_operator_families_plan_without_legacy_fallback() {
    let cases = [
        ("Dummy", "Dummy", 1usize),
        ("Values #0 [a::INTEGER] rows=[[1::INTEGER], [2::INTEGER]]", "Values", 1),
        ("Limit 1 offset 0\n  Get memory.main.t AS t #0 [a::INTEGER]", "Limit", 2),
        (
            "TopN 5 offset 1 [#0.0::INTEGER ASC NULLS FIRST]\n  Get memory.main.t AS t #0 [a::INTEGER]",
            "TopN",
            2,
        ),
        (
            "Sort [#0.0::INTEGER DESC NULLS LAST]\n  Get memory.main.t AS t #0 [a::INTEGER]",
            "Sort",
            2,
        ),
        ("Distinct on=[]\n  Get memory.main.t AS t #0 [a::INTEGER]", "Distinct", 2),
        (
            "Aggregate #1 groups=[#0.0::INTEGER] aggregates=[count_star()::BIGINT]\n  Get memory.main.t AS t #0 [a::INTEGER]",
            "Aggregate",
            2,
        ),
        (
            "Join INNER on=[(#0.0::INTEGER = #1.0::INTEGER)::BOOLEAN]\n  Get memory.main.a AS a #0 [x::INTEGER]\n  Get memory.main.b AS b #1 [x::INTEGER]",
            "Join",
            3,
        ),
        (
            "CrossProduct\n  Get memory.main.a AS a #0 [x::INTEGER]\n  Get memory.main.b AS b #1 [y::INTEGER]",
            "CrossProduct",
            3,
        ),
        (
            "SetOp UNION ALL #2\n  Get memory.main.a AS a #0 [x::INTEGER]\n  Get memory.main.b AS b #1 [x::INTEGER]",
            "SetOp",
            3,
        ),
        (
            "MaterializedCte c @0 [x::INTEGER]\n  Get memory.main.a AS a #1 [x::INTEGER]\n  CteScan c @0 #2 [x::INTEGER]",
            "MaterializedCte",
            3,
        ),
    ];
    for (text, root_name, expected_len) in cases {
        let plan = Plan::parse(text).expect("logical plan");
        let physical = plan_physical(&plan, plan.root(), &mut Sources::default())
            .unwrap_or_else(|e| panic!("operator `{root_name}` must plan: {e}\n{text}"));
        assert_eq!(physical.operators().len(), expected_len, "{text}");
        assert_eq!(physical.root().node.name(), root_name, "{text}");
    }
    let agg_plan = Plan::parse(
        "Aggregate #1 groups=[#0.0::INTEGER] aggregates=[count_star()::BIGINT]\n  Get memory.main.t AS t #0 [a::INTEGER]",
    )
    .expect("agg");
    let agg_phys = plan_physical(&agg_plan, agg_plan.root(), &mut Sources::default()).expect("plan");
    assert!(agg_phys.root().node.downcast_ref::<Aggregate>().is_some());

    let join_plan = Plan::parse(
        "Join INNER on=[]\n  Get memory.main.a AS a #0 [x::INTEGER]\n  Get memory.main.b AS b #1 [y::INTEGER]",
    )
    .expect("join");
    let join_phys =
        plan_physical(&join_plan, join_plan.root(), &mut Sources::default()).expect("plan");
    assert!(join_phys.root().node.downcast_ref::<Join>().is_some());

    let cross_plan = Plan::parse(
        "CrossProduct\n  Get memory.main.a AS a #0 [x::INTEGER]\n  Get memory.main.b AS b #1 [y::INTEGER]",
    )
    .expect("cross");
    let cross_phys =
        plan_physical(&cross_plan, cross_plan.root(), &mut Sources::default()).expect("plan");
    assert!(cross_phys.root().node.downcast_ref::<CrossProduct>().is_some());

    let setop_plan = Plan::parse(
        "SetOp UNION ALL #2\n  Get memory.main.a AS a #0 [x::INTEGER]\n  Get memory.main.b AS b #1 [x::INTEGER]",
    )
    .expect("setop");
    let setop_phys =
        plan_physical(&setop_plan, setop_plan.root(), &mut Sources::default()).expect("plan");
    assert!(setop_phys.root().node.downcast_ref::<SetOp>().is_some());

    let cte_plan = Plan::parse(
        "MaterializedCte c @0 [x::INTEGER]\n  Get memory.main.a AS a #1 [x::INTEGER]\n  CteScan c @0 #2 [x::INTEGER]",
    )
    .expect("cte");
    let cte_phys = plan_physical(&cte_plan, cte_plan.root(), &mut Sources::default()).expect("plan");
    assert!(cte_phys.root().node.downcast_ref::<MaterializedCte>().is_some());
    assert!(cte_phys.operators()[1].node.downcast_ref::<CteScan>().is_some());

    let _ = (
        std::any::TypeId::of::<Dummy>(),
        std::any::TypeId::of::<Values>(),
        std::any::TypeId::of::<Limit>(),
        std::any::TypeId::of::<Sort>(),
        std::any::TypeId::of::<TopN>(),
        std::any::TypeId::of::<Distinct>(),
    );
}

#[test]
fn lambda_expression_inside_project_plans_cleanly_with_captured_input_slot() {
    let mut plan = Plan::parse("Get memory.main.t AS t #0 [xs::INTEGER[], k::INTEGER]")
        .expect("logical plan");
    let scan = plan.root();
    let xs = plan.add_expression(
        ColumnExpr::new(ColumnBinding::new(0, 0)),
        LogicalType::List(Box::new(LogicalType::Integer)),
    );
    let k = plan.add_expression(ColumnExpr::new(ColumnBinding::new(0, 1)), LogicalType::Integer);
    let param_binding = ColumnBinding::new(99, 0);
    let param_x = plan.add_expression(LambdaParamExpr::new(param_binding), LogicalType::Integer);
    let plus = plan.intern("+");
    let body_args = plan.add_expr_list(&[param_x, k]);
    let body =
        plan.add_expression(FunctionExpr { name: plus, args: body_args }, LogicalType::Integer);
    let param_name = plan.intern("x");
    let params = plan.add_name_list(&[param_name]);
    let lambda =
        plan.add_expression(LambdaExpr { table: 99, params, body }, LogicalType::Integer);
    let lt = plan.intern("list_transform");
    let call_args = plan.add_expr_list(&[xs, lambda]);
    let call = plan.add_expression(
        FunctionExpr { name: lt, args: call_args },
        LogicalType::List(Box::new(LogicalType::Integer)),
    );
    let exprs = plan.add_expr_list(&[call]);
    let out_name = plan.intern("ys");
    let names = plan.add_name_list(&[out_name]);
    let proj =
        plan.add_node(brew_logical_planner::Project { input: scan, index: 1, exprs, names });
    plan.set_root(proj);

    let physical = plan_physical(&plan, plan.root(), &mut Sources::default()).expect("lambda plan");
    let project = physical.root().node.downcast_ref::<Project>().expect("project");
    let view = project.bindings.expressions(&plan);
    let Some(&FunctionExpr { args, .. }) = view.expr_as::<FunctionExpr>(project.exprs[0]) else {
        panic!("list_transform call");
    };
    let args_slice = view.expr_list(args);
    assert_eq!(view.expr_as::<InputExpr>(args_slice[0]), Some(&InputExpr::new(0)));
    let Some(&LambdaExpr { body, .. }) = view.expr_as::<LambdaExpr>(args_slice[1]) else {
        panic!("lambda expression");
    };
    let Some(&FunctionExpr { args: inner_args, .. }) = view.expr_as::<FunctionExpr>(body) else {
        panic!("lambda body");
    };
    let inner = view.expr_list(inner_args);
    assert_eq!(
        view.expr_as::<LambdaParamExpr>(inner[0]),
        Some(&LambdaParamExpr::new(param_binding))
    );
    assert_eq!(view.expr_as::<InputExpr>(inner[1]), Some(&InputExpr::new(1)));
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct UnknownOp {
    input: NodeRef,
}

impl LogicalOperator for UnknownOp {
    fn keyword(&self) -> &'static str {
        "UnknownCustomOp"
    }
    fn arity(&self) -> usize {
        1
    }
    fn input(&self, index: usize) -> Option<NodeRef> {
        (index == 0).then_some(self.input)
    }
    fn table_index(&self) -> Option<u32> {
        None
    }
    fn output_columns(&self, plan: &Plan) -> Vec<(ColumnBinding, LogicalType)> {
        plan.node(self.input).output_columns(plan)
    }
    fn equals(&self, other: &dyn LogicalOperator) -> bool {
        other.downcast_ref::<Self>() == Some(self)
    }
    fn replace_inputs(&mut self, inputs: &[NodeRef]) -> Result<()> {
        self.input = inputs[0];
        Ok(())
    }
    fn validate(&self, _plan: &Plan, _node: NodeRef) -> Result<()> {
        Ok(())
    }
    fn print(&self, _plan: &Plan, out: &mut dyn std::fmt::Write) -> std::fmt::Result {
        write!(out, "UnknownCustomOp")
    }
    fn visit_expressions(&self, _plan: &Plan, _visitor: &mut dyn FnMut(u32, ExpressionScope)) {}
    fn rewrite_expressions(
        &mut self,
        _plan: &mut Plan,
        _rewriter: &mut dyn for<'a> FnMut(&'a mut Plan, u32) -> u32,
    ) {
    }
}

#[test]
fn unmapped_extension_operator_returns_not_implemented_before_resolving_sources() {
    let mut plan = Plan::parse("Get memory.main.t AS t #0 [a::INTEGER]").expect("logical plan");
    let scan = plan.root();
    let custom = plan.add_node(UnknownOp { input: scan });
    plan.set_root(custom);

    let mut sources = Sources::default();
    let err = plan_physical(&plan, plan.root(), &mut sources).expect_err("unmapped op");
    assert_eq!(err.code(), ErrorCode::NotImplemented, "{err}");
    assert!(err.message().contains("UnknownCustomOp"), "{err}");
    assert_eq!(sources.calls, 0);
}

#[test]
fn physical_planner_visitor_supports_extension_rules_and_empty_mode() {
    use std::sync::Arc;

    use crate::{Operator, PhysicalOperator, PhysicalPlanner, PhysicalPlannerRule};

    #[derive(Debug)]
    struct PassthroughUnknownRule;
    impl PhysicalPlannerRule for PassthroughUnknownRule {
        fn name(&self) -> &'static str {
            "passthrough_unknown"
        }
        fn matches(&self, plan: &Plan, node: NodeRef) -> bool {
            plan.node(node).is::<UnknownOp>()
        }
        fn plan_node(
            &self,
            _plan: &Plan,
            _node: NodeRef,
            inputs: &[usize],
            operators: &mut Vec<Operator>,
            _resolver: &mut dyn SourceResolver,
        ) -> Result<Arc<dyn PhysicalOperator>> {
            let input = inputs[0];
            Ok(Arc::new(Distinct {
                input,
                on: brew_logical_planner::Slice::EMPTY,
                exprs: Vec::new(),
                output: operators[input].output().clone(),
                provided: operators[input].node.properties(),
            }))
        }
    }

    // Empty planner disables built-in visitor dispatch and resolves zero sources.
    let get_plan = Plan::parse("Get memory.main.t AS t #0 [a::INTEGER]").expect("logical plan");
    let mut empty_sources = Sources::default();
    let err = PhysicalPlanner::empty()
        .plan(&get_plan, get_plan.root(), &mut empty_sources)
        .expect_err("empty planner must reject built-in operators");
    assert_eq!(err.code(), ErrorCode::NotImplemented);
    assert_eq!(empty_sources.calls, 0);

    // Default planner combines built-in LogicalOperatorVisitor dispatch with custom extension rules.
    let mut plan = get_plan;
    let scan = plan.root();
    let custom = plan.add_node(UnknownOp { input: scan });
    plan.set_root(custom);
    let mut planner = PhysicalPlanner::default_planner();
    planner.push_rule(Box::new(PassthroughUnknownRule));
    assert_eq!(planner.rule_names(), vec!["passthrough_unknown"]);
    let mut sources = Sources::default();
    let physical = planner.plan(&plan, plan.root(), &mut sources).expect("custom rule plans");
    assert_eq!(sources.calls, 1);
    assert_eq!(physical.operators().len(), 2);
    assert!(physical.root().node.downcast_ref::<Distinct>().is_some());
}

#[test]
fn physical_slots_are_rejected_before_logical_optimization_or_source_lookup() {
    let mut plan = Plan::parse("Get memory.main.t AS t #0 [a::INTEGER]").expect("logical plan");
    plan.add_expression(InputExpr::new(0), LogicalType::Integer);
    assert!(plan.validate().is_err());
    assert!(brew_logical_planner::optimizer::optimize(&mut plan).is_err());
    let mut sources = Sources::default();
    assert!(plan_physical(&plan, plan.root(), &mut sources).is_err());
    assert_eq!(sources.calls, 0);
}

#[test]
fn rewriting_a_fused_predicate_invalidates_its_old_pruning_proofs() {
    let mut plan = Plan::parse(
        "Filter (#0.0::INTEGER > 0::INTEGER)::BOOLEAN\n  Get memory.main.t AS t #0 [a::INTEGER]",
    )
    .expect("logical");
    let replacement = plan.add_constant(brew_common::Value::Boolean(false));
    let physical = plan_physical(&plan, plan.root(), &mut Sources::default()).expect("physical");
    let scan = physical.operators()[0].node.downcast_ref::<crate::TableScan>().expect("scan");
    assert!(!scan.pruning.is_empty());
    assert!(scan.predicate.as_ref().expect("predicate").whole);
    let rewritten = physical
        .rewrite(&plan, &mut |node, context| {
            if node.downcast_ref::<crate::TableScan>().is_some() {
                node.with_new_expressions(&[replacement], context)
            } else {
                node.with_new_expressions(node.expressions(), context)
            }
        })
        .expect("predicate rewrite");
    let scan = rewritten.operators()[0].node.downcast_ref::<crate::TableScan>().expect("scan");
    let predicate = scan.predicate.as_ref().expect("predicate");
    assert!(scan.pruning.is_empty());
    assert!(scan.needles.is_empty());
    assert!(predicate.tests.is_empty());
    assert!(!predicate.whole);
    assert!(predicate.conjuncts.is_empty());
    assert_eq!(predicate.predicate, replacement);
    let filter = rewritten.operators()[1].node.downcast_ref::<Filter>().expect("filter");
    assert_eq!(filter.predicate, replacement);
    // A numeric replacement cannot be accepted as a Boolean filter, even through a node rewrite.
    let numeric = plan.add_constant(brew_common::Value::Integer(7));
    assert!(
        physical
            .rewrite(&plan, &mut |node, context| {
                if node.downcast_ref::<crate::TableScan>().is_some() {
                    node.with_new_expressions(&[numeric], context)
                } else {
                    node.with_new_expressions(node.expressions(), context)
                }
            })
            .is_err()
    );
}
