//! Tests for the unified [`OptimizerRule`] / [`OptimizerPipeline`], [`PlanAnnotations`], and
//! [`LogicalOperator`] semantic hooks.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use brew_common::{Provenance, Result, Stat};
use brew_logical_planner::optimizer::pass::{Context, OptimizerPipeline, OptimizerRule};
use brew_logical_planner::optimizer::{PASSES, optimize_with};
use brew_logical_planner::{Plan, PlanAnnotations};

#[derive(Debug)]
struct CountingRule {
    name: &'static str,
    hits: Arc<AtomicUsize>,
}

impl OptimizerRule for CountingRule {
    fn name(&self) -> &'static str {
        self.name
    }

    fn run(&self, _plan: &mut Plan, _context: &Context) -> Result<()> {
        self.hits.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

#[test]
fn default_pipeline_matches_passes_and_supports_custom_rules_and_toggles() -> Result<()> {
    let mut pipeline = OptimizerPipeline::default_pipeline();
    let expected: Vec<&'static str> = PASSES.iter().map(|p| p.name()).collect();
    assert_eq!(pipeline.rule_names(), expected);

    let hits = Arc::new(AtomicUsize::new(0));
    let custom = Arc::new(CountingRule { name: "custom_probe_rule", hits: Arc::clone(&hits) });
    assert!(pipeline.insert_before("unused_columns", custom));
    assert!(pipeline.rule_names().contains(&"custom_probe_rule"));

    let text = "Project #1 [#0.0::INTEGER AS a]\n  Filter (#0.0::INTEGER > \"+\"(1::INTEGER, 2::INTEGER)::INTEGER)::BOOLEAN\n    TableScan memory.main.t AS t #0 [a::INTEGER, b::INTEGER]\n";
    let mut via_pipeline = Plan::parse(text)?;
    let mut via_optimize = Plan::parse(text)?;

    let ctx = Context::new();
    pipeline.run(&mut via_pipeline, &ctx)?;
    optimize_with(&mut via_optimize, &ctx)?;

    assert_eq!(via_pipeline.to_string(), via_optimize.to_string());
    assert_eq!(hits.load(Ordering::Relaxed), 1);

    // Custom rule respects Context::disable_custom.
    let mut disabled = Context::new();
    disabled.disable_custom("CUSTOM_PROBE_RULE");
    let mut second = Plan::parse(text)?;
    pipeline.run(&mut second, &disabled)?;
    assert_eq!(hits.load(Ordering::Relaxed), 1);
    Ok(())
}

#[test]
fn plan_annotations_isolate_statistics_and_layout_hints() -> Result<()> {
    let text = "Project #1 [#0.0::INTEGER AS a]\n  Filter (#0.0::INTEGER > 0::INTEGER)::BOOLEAN\n    TableScan memory.main.t AS t #0 [a::INTEGER, b::INTEGER]\n";
    let mut plan = Plan::parse(text)?;

    let root = plan.root();
    assert!(plan.node(root).preserves_order());
    assert!(plan.node(root).preserves_row_count());
    assert!(plan.node(root).supports_filter_pushdown());
    assert!(!plan.node(root).is_leaf());

    let filter = plan.node(root).input(0).expect("filter");
    assert!(plan.node(filter).preserves_order());
    assert!(!plan.node(filter).preserves_row_count());
    assert!(plan.node(filter).supports_filter_pushdown());

    let scan = plan.node(filter).input(0).expect("get");
    assert!(plan.node(scan).is_leaf());
    assert!(plan.node(scan).supports_filter_pushdown());

    // Exercise PlanAnnotations directly and through Plan delegators.
    let annotations: &mut PlanAnnotations = plan.annotations_mut();
    annotations.measure(0, Stat::exact(1000, Provenance::RowCount));
    annotations.measure_distinct(0, "a", Stat::exact(100, Provenance::RowCount));
    annotations.presize(5, 64);
    annotations.densify(5, 0, 64);
    annotations.cluster(5);

    assert_eq!(plan.measured(0).value().copied(), Some(1000));
    assert_eq!(plan.distinct_measured(0, "a").value().copied(), Some(100));
    assert_eq!(plan.presized(5), Some(64));
    assert_eq!(plan.dense(5), Some((0, 64)));
    assert!(plan.clustered(5));

    plan.follow(0, 9);
    assert_eq!(plan.annotations().measured(9).value().copied(), Some(1000));
    assert_eq!(plan.annotations().distinct_measured(9, "a").value().copied(), Some(100));

    plan.forget_statistics();
    assert!(matches!(plan.distinct_measured(0, "a"), Stat::Unknown));
    Ok(())
}
