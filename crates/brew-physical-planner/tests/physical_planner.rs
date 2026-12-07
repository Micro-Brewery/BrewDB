use crate::{Filter, FilterMode, Project, SourceBinding, SourceId, TableReference};
use brew_common::{Field, Result};
use brew_expr::{Expr, ExprAccess};
use brew_logical_planner::Plan;

use crate::{LegacyReason, PlanAttempt, SourceResolver, plan_physical};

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
    let PlanAttempt::Planned(physical) =
        plan_physical(&plan, plan.root(), &mut sources).expect("plan")
    else {
        panic!("the initial family must use common physical planning");
    };
    assert_eq!(sources.calls, 1);
    assert_eq!(physical.operators().len(), 3);
    assert_eq!(
        physical.operators()[1].node.downcast_ref::<Filter>().expect("filter").mode,
        FilterMode::Scan
    );
    let project = physical.operators()[2].node.downcast_ref::<Project>().expect("project");
    let (exprs, inputs) = (&project.exprs, &project.bindings);
    let view = inputs.expressions(&plan);
    assert_eq!(view.expr(exprs[0]), &Expr::Input(1));
    assert_eq!(view.expr(exprs[1]), &Expr::Input(0));
    assert_eq!(plan.to_string(), before);
    plan.validate().expect("logical arena unchanged");
    assert!(physical.explain().contains("Filter (in Scan)"));
    assert!(physical.explain().contains("physical=2, logical=2"));
}

#[test]
fn a_filter_above_reordered_projection_stays_a_stream() {
    let plan = Plan::parse("Filter (#1.0::INTEGER > 0::INTEGER)::BOOLEAN\n  Project #1 [#0.1::INTEGER AS b, #0.0::INTEGER AS a]\n    Get memory.main.t AS t #0 [a::INTEGER, b::INTEGER]").expect("logical plan");
    let PlanAttempt::Planned(physical) =
        plan_physical(&plan, plan.root(), &mut Sources::default()).expect("plan")
    else {
        panic!("physical plan")
    };
    let filter = physical.operators()[2].node.downcast_ref::<Filter>().expect("filter");
    assert_eq!(filter.mode, FilterMode::Stream);
    let predicate = filter.predicate;
    let view = filter.bindings.expressions(&plan);
    let Expr::Compare { left, .. } = *view.expr(predicate) else { panic!("comparison") };
    assert_eq!(view.expr(left), &Expr::Input(0));
}

#[test]
fn unsupported_relation_is_explicit_and_does_not_open_sources() {
    let plan = Plan::parse(
        "Aggregate #1 groups=[#0.0::INTEGER] aggregates=[count_star()::BIGINT]\n  Get memory.main.t AS t #0 [a::INTEGER]",
    )
    .expect("logical plan");
    let mut sources = Sources::default();
    assert!(matches!(
        plan_physical(&plan, plan.root(), &mut sources).expect("adapter"),
        PlanAttempt::Legacy { reason: LegacyReason::Relation, .. }
    ));
    assert_eq!(sources.calls, 0);
}

#[test]
fn batch1_operators_plan_into_validated_physical_plans() {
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
    ];
    for (text, root_name, expected_len) in cases {
        let plan = Plan::parse(text).expect("logical plan");
        let PlanAttempt::Planned(physical) =
            plan_physical(&plan, plan.root(), &mut Sources::default()).expect("plan")
        else {
            panic!("Batch 1 operator `{root_name}` must plan into PhysicalPlan: {text}");
        };
        assert_eq!(physical.operators().len(), expected_len, "{text}");
        assert_eq!(physical.root().node.name(), root_name, "{text}");
    }
}

#[test]
fn physical_slots_are_rejected_before_logical_optimization_or_source_lookup() {
    let mut plan = Plan::parse("Get memory.main.t AS t #0 [a::INTEGER]").expect("logical plan");
    plan.add_expr(Expr::Input(0), brew_common::LogicalType::Integer);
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
    let PlanAttempt::Planned(physical) =
        plan_physical(&plan, plan.root(), &mut Sources::default()).expect("physical")
    else {
        panic!("physical")
    };
    let scan = physical.operators()[0].node.downcast_ref::<crate::Scan>().expect("scan");
    assert!(!scan.pruning.is_empty());
    assert!(scan.predicate.as_ref().expect("predicate").whole);
    let rewritten = physical
        .rewrite(&plan, &mut |node, context| {
            if node.downcast_ref::<crate::Scan>().is_some() {
                node.with_new_expressions(&[replacement], context)
            } else {
                node.with_new_expressions(node.expressions(), context)
            }
        })
        .expect("predicate rewrite");
    let scan = rewritten.operators()[0].node.downcast_ref::<crate::Scan>().expect("scan");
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
                if node.downcast_ref::<crate::Scan>().is_some() {
                    node.with_new_expressions(&[numeric], context)
                } else {
                    node.with_new_expressions(node.expressions(), context)
                }
            })
            .is_err()
    );
}
