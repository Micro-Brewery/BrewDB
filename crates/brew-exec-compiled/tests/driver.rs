//! Direct admission of validated physical plans at the production compiler entry point.

use brew_common::Cancel;
use brew_logical_planner::Plan;
use brew_physical_planner::plan_physical;

use brew_exec_compiled::{Options, Tier, compile_physical};

#[test]
fn compiles_validated_physical_plan_directly() {
    let logical = Plan::parse(concat!(
        "Project #1 [\"+\"(#0.0::INTEGER, 10::INTEGER)::INTEGER AS out]\n",
        "  Filter (#0.0::INTEGER > 1::INTEGER)::BOOLEAN\n",
        "    Values #0 [a::INTEGER] rows=[[1::INTEGER], [2::INTEGER], [3::INTEGER]]",
    ))
    .expect("logical plan");
    let physical = plan_physical(&logical, logical.root()).expect("physical plan");
    let cancel = Cancel::new();
    let options = Options { tier: Tier::Interp, ..Options::default() };
    let compiled = compile_physical(&physical, &logical, None, &cancel, options).expect("compiled");
    let explained = compiled.explain();
    assert!(explained.contains("pipeline"), "{explained}");
    assert!(!compiled.query().module.funcs.is_empty());
}

#[test]
fn refuses_unsupported_physical_operator_with_structured_refusal() {
    let logical = Plan::parse("Distinct on=[]\n  Values #0 [a::INTEGER] rows=[[1::INTEGER]]")
        .expect("logical plan");
    let physical = plan_physical(&logical, logical.root()).expect("physical plan");
    let cancel = Cancel::new();
    let options = Options { tier: Tier::Interp, ..Options::default() };
    let refusal = compile_physical(&physical, &logical, None, &cancel, options)
        .expect_err("unsupported operator refused");
    assert_eq!(refusal.what, "Distinct");
}
