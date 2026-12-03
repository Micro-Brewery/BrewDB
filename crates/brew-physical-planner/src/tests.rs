use brew_common::{Field, Result};
use brew_expr::{Expr, ExprAccess};
use brew_physical_plan::{FilterMode, PhysicalNode, SourceBinding, SourceId, TableReference};
use brew_plan::Plan;

use crate::{LegacyReason, PlanAttempt, SourceResolver, plan_fragment};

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
        plan_fragment(&plan, plan.root(), &mut sources).expect("plan")
    else {
        panic!("the initial family must use common physical planning");
    };
    assert_eq!(sources.calls, 1);
    assert_eq!(physical.operators().len(), 3);
    assert!(matches!(
        physical.operators()[1].node,
        PhysicalNode::Filter { mode: FilterMode::Scan, .. }
    ));
    let PhysicalNode::Project { exprs, inputs, .. } = &physical.operators()[2].node else {
        panic!("project")
    };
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
        plan_fragment(&plan, plan.root(), &mut Sources::default()).expect("plan")
    else {
        panic!("physical fragment")
    };
    let PhysicalNode::Filter { mode, inputs, predicate, .. } = &physical.operators()[2].node else {
        panic!("filter")
    };
    assert_eq!(*mode, FilterMode::Stream);
    let view = inputs.expressions(&plan);
    let Expr::Compare { left, .. } = *view.expr(*predicate) else { panic!("comparison") };
    assert_eq!(view.expr(left), &Expr::Input(0));
}

#[test]
fn unsupported_relation_is_explicit_and_does_not_open_sources() {
    let plan = Plan::parse("Limit 1 offset 0\n  Get memory.main.t AS t #0 [a::INTEGER]")
        .expect("logical plan");
    let mut sources = Sources::default();
    assert!(matches!(
        plan_fragment(&plan, plan.root(), &mut sources).expect("adapter"),
        PlanAttempt::Legacy { reason: LegacyReason::Relation, .. }
    ));
    assert_eq!(sources.calls, 0);
}

#[test]
fn physical_slots_are_rejected_before_logical_optimization_or_source_lookup() {
    let mut plan = Plan::parse("Get memory.main.t AS t #0 [a::INTEGER]").expect("logical plan");
    plan.add_expr(Expr::Input(0), brew_common::LogicalType::Integer);
    assert!(plan.validate().is_err());
    assert!(brew_optimizer::optimize(&mut plan).is_err());
    let mut sources = Sources::default();
    assert!(plan_fragment(&plan, plan.root(), &mut sources).is_err());
    assert_eq!(sources.calls, 0);
}
