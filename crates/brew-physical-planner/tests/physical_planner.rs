use brew_common::{ErrorCode, LogicalType, Result};
use brew_expr::{
    ColumnBinding, ColumnExpr, CompareExpr, ExprAccess, FunctionExpr, InputExpr, LambdaExpr,
    LambdaParamExpr,
};
use brew_logical_planner::{ExpressionScope, LogicalOperator, NodeRef, Plan};
use brew_physical_planner::{
    Aggregate, CrossProduct, CteScan, Distinct, Dummy, Filter, Join, Limit, MaterializedCte,
    Project, SetOp, Sort, TopN, Values, plan_physical,
};

#[test]
fn planned_scan_filter_project_has_fixed_slots() {
    let plan = Plan::parse("Project #1 [#0.1::INTEGER AS second, #0.0::INTEGER AS first]\n  Filter (#0.0::INTEGER > 0::INTEGER)::BOOLEAN\n    TableScan memory.main.t AS t #0 [a::INTEGER, b::INTEGER]").expect("logical plan");
    let before = plan.to_string();
    let physical = plan_physical(&plan, plan.root()).expect("plan");
    assert_eq!(physical.operators().len(), 2);
    let input = &physical.operators()[0];
    let scan = input.node.downcast_ref::<brew_physical_planner::TableScan>().expect("scan");
    let pushed = scan.predicate.as_ref().expect("predicate");
    assert_eq!(input.logical_output(), pushed.logical);
    assert_ne!(input.logical, pushed.logical);
    assert!(pushed.bounds.whole);
    let project = physical.operators()[1].node.downcast_ref::<Project>().expect("project");
    let (exprs, inputs) = (&project.exprs, &project.bindings);
    let view = inputs.expressions(&plan);
    assert_eq!(view.expr_as::<InputExpr>(exprs[0]), Some(&InputExpr::new(1)));
    assert_eq!(view.expr_as::<InputExpr>(exprs[1]), Some(&InputExpr::new(0)));
    assert_eq!(plan.to_string(), before);
    plan.validate().expect("logical arena unchanged");
    assert!(physical.explain().contains("predicate logical=1"));
    assert!(physical.explain().contains("physical=1, logical=2"));
}

#[test]
fn a_residual_filter_above_a_fused_scan_keeps_both_expressions() {
    let plan = Plan::parse("Filter (#0.0::INTEGER < 5::INTEGER)::BOOLEAN\n  Filter (#0.0::INTEGER > 1::INTEGER)::BOOLEAN\n    TableScan memory.main.t AS t #0 [a::INTEGER]").unwrap();
    let physical = plan_physical(&plan, plan.root()).unwrap();
    assert_eq!(physical.operators().len(), 2);
    let scan = &physical.operators()[0];
    let filter = physical.root().node.downcast_ref::<Filter>().unwrap();
    assert_eq!(filter.input, 0);
    assert_eq!(scan.logical_output(), plan.node(plan.root()).inputs().next().unwrap());
    assert_ne!(scan.node.expressions(), &[filter.predicate]);
    assert_eq!(physical.root().logical_output(), plan.root());
}

#[test]
fn a_filter_above_reordered_projection_stays_a_stream() {
    let plan = Plan::parse("Filter (#1.0::INTEGER > 0::INTEGER)::BOOLEAN\n  Project #1 [#0.1::INTEGER AS b, #0.0::INTEGER AS a]\n    TableScan memory.main.t AS t #0 [a::INTEGER, b::INTEGER]").expect("logical plan");
    let physical = plan_physical(&plan, plan.root()).expect("plan");
    let filter = physical.operators()[2].node.downcast_ref::<Filter>().expect("filter");
    let predicate = filter.predicate;
    let view = filter.bindings.expressions(&plan);
    let Some(&CompareExpr { left, .. }) = view.expr_as::<CompareExpr>(predicate) else {
        panic!("comparison")
    };
    assert_eq!(view.expr_as::<InputExpr>(left), Some(&InputExpr::new(0)));
}

#[test]
fn aggregate_rewrites_check_groups_calls_filters_and_output_slots() -> Result<()> {
    use brew_expr::{AggregateExpr, BoundSchema};
    let mut plan = Plan::parse(
        "Aggregate #1 groups=[#0.0::INTEGER] aggregates=[min(#0.1::INTEGER)::INTEGER, count_star()::BIGINT]\n  TableScan memory.main.t AS t #0 [a::INTEGER, b::INTEGER]",
    )?;
    let physical = plan_physical(&plan, plan.root())?;
    let [key, min, count] = *physical.root().node.expressions() else { unreachable!() };
    let call = *plan.expr_as::<AggregateExpr>(min).unwrap();
    let missing =
        plan.add_expression(ColumnExpr::new(ColumnBinding::new(2, 0)), LogicalType::Integer);
    let flag = plan.add_expression(ColumnExpr::new(ColumnBinding::new(2, 1)), LogicalType::Boolean);
    let mut invalid = vec![
        vec![key, min],
        vec![min, key, count],
        vec![min, min, count],
        vec![key, key, count],
        vec![key, count, min],
        vec![missing, min, count],
    ];
    for arg in [missing, min] {
        let args = plan.add_expr_list(&[arg]);
        let bad = plan.add_expression(AggregateExpr { args, ..call }, LogicalType::Integer);
        invalid.push(vec![key, bad, count]);
    }
    for filter in [flag, key] {
        let bad = plan
            .add_expression(AggregateExpr { filter: Some(filter), ..call }, LogicalType::Integer);
        invalid.push(vec![key, bad, count]);
    }
    for roots in invalid {
        let changed = physical.rewrite(&plan, &mut |node, ctx| {
            let roots = if ctx.logical == plan.root() { &roots } else { node.expressions() };
            node.with_new_expressions(roots, ctx)
        });
        assert!(changed.is_err(), "accepted {roots:?}");
    }
    let changed = physical.rewrite(&plan, &mut |node, ctx| {
        if let Some(aggregate) = node.downcast_ref::<Aggregate>() {
            let mut replacement = aggregate.clone();
            let mut bindings = replacement.output.bindings().to_vec();
            bindings.swap(0, 1);
            replacement.output = BoundSchema::new(replacement.output.fields().to_vec(), bindings)?;
            return Ok(std::sync::Arc::new(replacement));
        }
        node.with_new_expressions(node.expressions(), ctx)
    });
    assert!(changed.is_err());
    physical.validate(&plan)
}

#[test]
fn join_conditions_must_bind_as_booleans_over_both_inputs() -> Result<()> {
    let mut plan = Plan::parse(
        "Join SEMI on=[(#0.0::INTEGER = #1.0::INTEGER)::BOOLEAN]\n  TableScan memory.main.l AS l #0 [a::INTEGER]\n  TableScan memory.main.r AS r #1 [b::INTEGER]",
    )?;
    let physical = plan_physical(&plan, plan.root())?;
    let wrong_arity = physical.rewrite(&plan, &mut |node, ctx| node.with_new_expressions(&[], ctx));
    assert!(wrong_arity.unwrap_err().message().contains("Join expression rewrite changed arity"));
    for (table, ty, message) in [
        (2, LogicalType::Boolean, "absent from its physical input layout"),
        (1, LogicalType::Boolean, "physical input column has a different type"),
        (0, LogicalType::Integer, "condition must be BOOLEAN"),
    ] {
        let bad = plan.add_expression(ColumnExpr::new(ColumnBinding::new(table, 0)), ty);
        let err = physical
            .rewrite(&plan, &mut |node, ctx| {
                if ctx.logical == plan.root() {
                    node.with_new_expressions(&[bad], ctx)
                } else {
                    node.with_new_expressions(node.expressions(), ctx)
                }
            })
            .expect_err("invalid join condition");
        assert!(err.message().contains(message), "{err}");
    }
    Ok(())
}

#[test]
fn specialized_joins_require_replanning_when_their_keys_change() -> Result<()> {
    for operator in [
        "LinkJoin INNER on=[(#0.0::BIGINT = #1.0::BIGINT)::BOOLEAN] key=#0.0::BIGINT",
        "DependentJoin INNER on=[(#0.0::BIGINT = #1.0::BIGINT)::BOOLEAN]",
    ] {
        let mut plan = Plan::parse(&format!(
            "{operator}\n  TableScan memory.main.l AS l #0 [a::BIGINT]\n  TableScan memory.main.r AS r #1 [b::BIGINT]"
        ))?;
        let physical = plan_physical(&plan, plan.root())?;
        let original = physical.root().node.expressions();
        let replacement = plan.add_constant(brew_common::Value::Boolean(false));
        let key = plan.add_constant(brew_common::Value::BigInt(1));
        let rewrite = |roots: &[brew_expr::ExprRef]| {
            physical.rewrite(&plan, &mut |node, ctx| {
                if ctx.logical == plan.root() {
                    node.with_new_expressions(roots, ctx)
                } else {
                    node.with_new_expressions(node.expressions(), ctx)
                }
            })
        };
        for i in 0..original.len() {
            let mut changed = original.to_vec();
            changed[i] = if i == 0 { replacement } else { key };
            let err = rewrite(&changed).expect_err("stale lookup");
            assert!(err.message().contains("requires replanning"), "{err}");
        }
        assert!(rewrite(&[]).is_err());
        rewrite(original)?;
    }
    Ok(())
}

#[test]
fn ordering_rejects_unbound_or_mistyped_keys_before_execution() -> Result<()> {
    for operator in ["Sort", "TopN 1 offset 0"] {
        let mut plan = Plan::parse(&format!(
            "{operator} [#0.0::INTEGER ASC NULLS LAST]\n  TableScan memory.main.t AS t #0 [x::INTEGER]"
        ))?;
        let physical = plan_physical(&plan, plan.root())?;
        for (table, ty, message) in [
            (1, LogicalType::Integer, "absent from its physical input layout"),
            (0, LogicalType::BigInt, "physical input column has a different type"),
        ] {
            let bad = plan.add_expression(ColumnExpr::new(ColumnBinding::new(table, 0)), ty);
            let error = physical
                .rewrite(&plan, &mut |node, ctx| {
                    if ctx.logical == plan.root() {
                        node.with_new_expressions(&[bad], ctx)
                    } else {
                        node.with_new_expressions(node.expressions(), ctx)
                    }
                })
                .expect_err("invalid sort key");
            assert!(error.message().contains(message), "{error}");
        }
    }
    Ok(())
}

#[test]
fn all_builtin_logical_operator_families_plan_without_legacy_fallback() {
    let cases = [
        ("Dummy", "Dummy", 1usize),
        ("Values #0 [a::INTEGER] rows=[[1::INTEGER], [2::INTEGER]]", "Values", 1),
        ("Limit 1 offset 0\n  TableScan memory.main.t AS t #0 [a::INTEGER]", "Limit", 2),
        (
            "TopN 5 offset 1 [#0.0::INTEGER ASC NULLS FIRST]\n  TableScan memory.main.t AS t #0 [a::INTEGER]",
            "TopN",
            2,
        ),
        (
            "Sort [#0.0::INTEGER DESC NULLS LAST]\n  TableScan memory.main.t AS t #0 [a::INTEGER]",
            "Sort",
            2,
        ),
        ("Distinct on=[]\n  TableScan memory.main.t AS t #0 [a::INTEGER]", "Distinct", 2),
        (
            "Aggregate #1 groups=[#0.0::INTEGER] aggregates=[count_star()::BIGINT]\n  TableScan memory.main.t AS t #0 [a::INTEGER]",
            "Aggregate",
            2,
        ),
        (
            "GroupingSets #1 groups=[#0.0::INTEGER] sets=[[0], [], [0]] aggregates=[count_star()::BIGINT]\n  TableScan memory.main.t AS t #0 [a::INTEGER]",
            "GroupingSets",
            2,
        ),
        (
            "Join INNER on=[(#0.0::INTEGER = #1.0::INTEGER)::BOOLEAN]\n  TableScan memory.main.a AS a #0 [x::INTEGER]\n  TableScan memory.main.b AS b #1 [x::INTEGER]",
            "Join",
            3,
        ),
        (
            "CrossProduct\n  TableScan memory.main.a AS a #0 [x::INTEGER]\n  TableScan memory.main.b AS b #1 [y::INTEGER]",
            "CrossProduct",
            3,
        ),
        (
            "SetOp UNION ALL #2\n  TableScan memory.main.a AS a #0 [x::INTEGER]\n  TableScan memory.main.b AS b #1 [x::INTEGER]",
            "SetOp",
            3,
        ),
        (
            "MaterializedCte c @0 [x::INTEGER]\n  TableScan memory.main.a AS a #1 [x::INTEGER]\n  CteScan c @0 #2 [x::INTEGER]",
            "MaterializedCte",
            3,
        ),
    ];
    for (text, root_name, expected_len) in cases {
        let plan = Plan::parse(text).expect("logical plan");
        let physical = plan_physical(&plan, plan.root())
            .unwrap_or_else(|e| panic!("operator `{root_name}` must plan: {e}\n{text}"));
        assert_eq!(physical.operators().len(), expected_len, "{text}");
        assert_eq!(physical.root().node.name(), root_name, "{text}");
    }
    let agg_plan = Plan::parse(
        "Aggregate #1 groups=[#0.0::INTEGER] aggregates=[count_star()::BIGINT]\n  TableScan memory.main.t AS t #0 [a::INTEGER]",
    )
    .expect("agg");
    let agg_phys = plan_physical(&agg_plan, agg_plan.root()).expect("plan");
    assert!(agg_phys.root().node.downcast_ref::<Aggregate>().is_some());

    let join_plan = Plan::parse(
        "Join INNER on=[]\n  TableScan memory.main.a AS a #0 [x::INTEGER]\n  TableScan memory.main.b AS b #1 [y::INTEGER]",
    )
    .expect("join");
    let join_phys = plan_physical(&join_plan, join_plan.root()).expect("plan");
    assert!(join_phys.root().node.downcast_ref::<Join>().is_some());

    let cross_plan = Plan::parse(
        "CrossProduct\n  TableScan memory.main.a AS a #0 [x::INTEGER]\n  TableScan memory.main.b AS b #1 [y::INTEGER]",
    )
    .expect("cross");
    let cross_phys = plan_physical(&cross_plan, cross_plan.root()).expect("plan");
    assert!(cross_phys.root().node.downcast_ref::<CrossProduct>().is_some());

    let setop_plan = Plan::parse(
        "SetOp UNION ALL #2\n  TableScan memory.main.a AS a #0 [x::INTEGER]\n  TableScan memory.main.b AS b #1 [x::INTEGER]",
    )
    .expect("setop");
    let setop_phys = plan_physical(&setop_plan, setop_plan.root()).expect("plan");
    assert!(setop_phys.root().node.downcast_ref::<SetOp>().is_some());

    let cte_plan = Plan::parse(
        "MaterializedCte c @0 [x::INTEGER]\n  TableScan memory.main.a AS a #1 [x::INTEGER]\n  CteScan c @0 #2 [x::INTEGER]",
    )
    .expect("cte");
    let cte_phys = plan_physical(&cte_plan, cte_plan.root()).expect("plan");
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
fn grouping_sets_have_a_nonnull_mask_between_keys_and_aggregate_results() {
    let logical = Plan::parse("GroupingSets #1 groups=[#0.0::INTEGER] sets=[[0], [], [0]] aggregates=[sum(#0.1::INTEGER)::HUGEINT]\n  TableScan memory.main.t AS t #0 [a::INTEGER, v::INTEGER]").unwrap();
    let physical = plan_physical(&logical, logical.root()).unwrap();
    physical.validate(&logical).unwrap();
    let relation =
        physical.root().node.downcast_ref::<brew_physical_planner::GroupingSets>().unwrap();
    assert_eq!(relation.sets.len(), 3);
    assert_eq!(relation.output.fields()[1].ty, LogicalType::BigInt);
    assert!(relation.output.fields()[1].not_null);
    assert_eq!(relation.output.fields()[2].ty, LogicalType::HugeInt);
    assert!(!relation.output.fields()[0].not_null);
}

#[test]
fn lambda_expression_inside_project_plans_cleanly_with_captured_input_slot() {
    let mut plan = Plan::parse("TableScan memory.main.t AS t #0 [xs::INTEGER[], k::INTEGER]")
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
    let lambda = plan.add_expression(LambdaExpr { table: 99, params, body }, LogicalType::Integer);
    let lt = plan.intern("list_transform");
    let call_args = plan.add_expr_list(&[xs, lambda]);
    let call = plan.add_expression(
        FunctionExpr { name: lt, args: call_args },
        LogicalType::List(Box::new(LogicalType::Integer)),
    );
    let exprs = plan.add_expr_list(&[call]);
    let out_name = plan.intern("ys");
    let names = plan.add_name_list(&[out_name]);
    let proj = plan.add_node(brew_logical_planner::Project { input: scan, index: 1, exprs, names });
    plan.set_root(proj);

    let physical = plan_physical(&plan, plan.root()).expect("lambda plan");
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
    let mut plan =
        Plan::parse("TableScan memory.main.t AS t #0 [a::INTEGER]").expect("logical plan");
    let scan = plan.root();
    let custom = plan.add_node(UnknownOp { input: scan });
    plan.set_root(custom);

    let err = plan_physical(&plan, plan.root()).expect_err("unmapped op");
    assert_eq!(err.code(), ErrorCode::NotImplemented, "{err}");
    assert!(err.message().contains("UnknownCustomOp"), "{err}");
}

#[test]
fn physical_planner_visitor_supports_extension_rules_and_empty_mode() {
    use std::sync::Arc;

    use brew_physical_planner::{Operator, PhysicalOperator, PhysicalPlanner, PhysicalPlannerRule};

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

    // Empty planner disables built-in visitor dispatch.
    let get_plan =
        Plan::parse("TableScan memory.main.t AS t #0 [a::INTEGER]").expect("logical plan");
    let err = PhysicalPlanner::empty()
        .plan(&get_plan, get_plan.root())
        .expect_err("empty planner must reject built-in operators");
    assert_eq!(err.code(), ErrorCode::NotImplemented);

    // Default planner combines built-in LogicalOperatorVisitor dispatch with custom extension rules.
    let mut plan = get_plan;
    let scan = plan.root();
    let custom = plan.add_node(UnknownOp { input: scan });
    plan.set_root(custom);
    let mut planner = PhysicalPlanner::default_planner();
    planner.push_rule(Box::new(PassthroughUnknownRule));
    assert_eq!(planner.rule_names(), vec!["passthrough_unknown"]);
    let physical = planner.plan(&plan, plan.root()).expect("custom rule plans");
    assert_eq!(physical.operators().len(), 2);
    assert!(physical.root().node.downcast_ref::<Distinct>().is_some());
}

#[test]
fn physical_slots_are_rejected_before_logical_optimization_or_physical_planning() {
    let mut plan =
        Plan::parse("TableScan memory.main.t AS t #0 [a::INTEGER]").expect("logical plan");
    plan.add_expression(InputExpr::new(0), LogicalType::Integer);
    assert!(plan.validate().is_err());
    assert!(brew_logical_planner::optimizer::optimize(&mut plan).is_err());
    assert!(plan_physical(&plan, plan.root()).is_err());
}

#[test]
fn rewriting_a_fused_predicate_invalidates_its_old_pruning_proofs() {
    let mut plan = Plan::parse(
        "Filter (#0.0::INTEGER > 0::INTEGER)::BOOLEAN\n  TableScan memory.main.t AS t #0 [a::INTEGER]",
    )
    .expect("logical");
    let replacement = plan.add_constant(brew_common::Value::Boolean(false));
    let physical = plan_physical(&plan, plan.root()).expect("physical");
    let scan = physical.operators()[0]
        .node
        .downcast_ref::<brew_physical_planner::TableScan>()
        .expect("scan");
    assert!(!scan.predicate.as_ref().unwrap().bounds.tests.is_empty());
    assert!(scan.predicate.as_ref().expect("predicate").bounds.whole);
    let rewritten = physical
        .rewrite(&plan, &mut |node, context| {
            if node.downcast_ref::<brew_physical_planner::TableScan>().is_some() {
                node.with_new_expressions(&[replacement], context)
            } else {
                node.with_new_expressions(node.expressions(), context)
            }
        })
        .expect("predicate rewrite");
    let scan = rewritten.operators()[0]
        .node
        .downcast_ref::<brew_physical_planner::TableScan>()
        .expect("scan");
    let predicate = scan.predicate.as_ref().expect("predicate");
    assert!(predicate.bounds.tests.is_empty());
    assert!(predicate.bounds.needles.is_empty());
    assert!(!predicate.bounds.whole);
    assert!(predicate.bounds.conjuncts.is_empty());
    assert_eq!(predicate.predicate, replacement);
    assert_eq!(rewritten.operators().len(), 1);
    assert_eq!(rewritten.root().logical_output(), plan.root());
    // A numeric replacement cannot be accepted as a Boolean filter, even through a node rewrite.
    let numeric = plan.add_constant(brew_common::Value::Integer(7));
    assert!(
        physical
            .rewrite(&plan, &mut |node, context| {
                if node.downcast_ref::<brew_physical_planner::TableScan>().is_some() {
                    node.with_new_expressions(&[numeric], context)
                } else {
                    node.with_new_expressions(node.expressions(), context)
                }
            })
            .is_err()
    );
}

#[test]
fn literal_sources_use_rewritten_expressions_and_independent_cursors() -> Result<()> {
    use brew_common::{Session, Value, seam::Settings};
    use brew_pipeline::Progress;
    use brew_vector::Chunk;

    for (text, expected) in [
        ("Dummy", vec![vec![]]),
        (
            "Values #0 [a::INTEGER] rows=[[1::INTEGER], [2::INTEGER]]",
            vec![vec![Value::Integer(2)], vec![Value::Integer(1)]],
        ),
        ("Values #0 [] rows=[[], []]", vec![vec![], vec![]]),
    ] {
        let plan = Plan::parse(text)?;
        let physical = plan_physical(&plan, plan.root())?.rewrite(&plan, &mut |op, ctx| {
            let mut roots = op.expressions().to_vec();
            roots.reverse();
            op.with_new_expressions(&roots, ctx)
        })?;
        let op = &physical.root().node;
        assert_eq!(
            op.execution_capabilities()?,
            brew_physical_planner::ExecutionCapabilities::SOURCE
        );
        assert!(!op.reads_storage());
        let ctx = brew_physical_planner::PrepareContext {
            plan: &plan,
            logical: plan.root(),
            inputs: &[],
            seams: &Settings::new(),
            session: &Session::new(),
            marking: false,
        };
        for _ in 0..2 {
            let state = op.clone().create_state(&ctx)?.source.expect("source");
            let mut morsel = state.morsel().expect("literal batch");
            let mut chunk = Chunk::empty(&[]);
            assert_eq!(state.read(&mut morsel, &mut chunk)?, Progress::Done);
            assert_eq!(
                (0..chunk.len()).map(|row| chunk.row(row).collect::<Vec<_>>()).collect::<Vec<_>>(),
                expected
            );
            assert!(state.morsel().is_none());
        }
    }
    Ok(())
}

#[test]
fn logical_file_and_table_fetch_share_a_unary_physical_node() {
    use brew_physical_planner::{
        ExecutionCapabilities, Fetch, FetchTarget, PhysicalOperator, PhysicalRole,
    };
    for (fetch, file, keep) in [
        ("Fetch args=['items.parquet'::VARCHAR] row=#0.0::BIGINT", true, false),
        ("TableFetch memory.main.t row=#0.0::BIGINT", false, false),
        ("TableFetch memory.main.t row=#0.0::BIGINT keep_input", false, true),
    ] {
        let plan = Plan::parse(&format!(
            "{fetch} #1 [s::VARCHAR]\n  TableScan memory.main.ids AS ids #0 [id::BIGINT]"
        ))
        .unwrap();
        let physical = plan_physical(&plan, plan.root()).unwrap();
        physical.admit_execution(false).unwrap();
        let node = physical.root().node.downcast_ref::<Fetch>().expect("one Fetch node");
        assert_eq!(node.name(), "Fetch");
        assert_eq!(node.inputs(), &[0]);
        assert_eq!(node.role(), PhysicalRole::Streaming);
        assert_eq!(node.execution_capabilities().unwrap(), ExecutionCapabilities::STREAM);
        assert_eq!(node.keep_input, keep);
        assert_eq!(matches!(node.target, FetchTarget::File { .. }), file);
        assert_eq!(node.schema().width(), if keep { 2 } else { 1 });
        assert_eq!(node.expressions().len(), if file { 2 } else { 1 });
        assert_eq!(physical.operators()[0].node.role(), PhysicalRole::Source);
        assert!(!physical.explain().contains("TableFetch"));
    }
}

#[test]
fn fetch_cannot_reuse_file_storage_for_a_different_path() -> Result<()> {
    let mut plan = Plan::parse(
        "Fetch args=['items.parquet'::VARCHAR] row=#0.0::BIGINT #1 [s::VARCHAR]\n  TableScan memory.main.ids AS ids #0 [id::BIGINT]",
    )?;
    let original = plan_physical(&plan, plan.root())?;
    let path = plan.add_constant(brew_common::Value::Varchar("different.parquet".into()));
    let error = original
        .rewrite(&plan, &mut |node, ctx| {
            if node.name() == "Fetch" {
                return node.with_new_expressions(&[path, node.expressions()[1]], ctx);
            }
            node.with_new_expressions(node.expressions(), ctx)
        })
        .expect_err("the file was bound during planning");
    assert!(error.message().contains("requires replanning"));
    original.validate(&plan)
}

#[test]
fn fetch_reads_distinct_ordinals_once_and_restores_join_multiplicity() {
    use brew_common::Value;
    use brew_vector::{Chunk, Vector};
    let ids = Vector::from_values(
        LogicalType::BigInt,
        &[Value::BigInt(7), Value::BigInt(2), Value::BigInt(7)],
    )
    .unwrap();
    let input = Chunk::new(vec![ids.clone()]).unwrap();
    for keep in [true, false] {
        let out = brew_physical_planner::Fetch::gather(&input, &ids, keep, |rows| {
            assert_eq!(rows, &[2, 7]);
            Chunk::new(vec![Vector::from_values(
                LogicalType::Integer,
                &[Value::Integer(20), Value::Integer(70)],
            )?])
        })
        .unwrap();
        let col = usize::from(keep);
        assert_eq!(out.width(), col + 1);
        for (at, n) in [70, 20, 70].into_iter().enumerate() {
            assert_eq!(out.value_at(at, col), Value::Integer(n));
            if keep {
                assert_eq!(out.value_at(at, 0), input.value_at(at, 0));
            }
        }
    }
    for value in [Value::BigInt(-1), Value::Null] {
        let bad = Vector::from_values(LogicalType::BigInt, &[value]).unwrap();
        let batch = Chunk::new(vec![bad.clone()]).unwrap();
        assert!(
            brew_physical_planner::Fetch::gather(&batch, &bad, false, |_| panic!(
                "invalid ordinal reached storage"
            ))
            .is_err()
        );
    }
    assert!(
        brew_physical_planner::Fetch::gather(&input, &ids, false, |_| Ok(Chunk::empty(&[])))
            .is_err()
    );
}
