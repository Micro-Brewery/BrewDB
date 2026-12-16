use brew_common::LogicalType;
use brew_logical_planner::{GroupingSets, LogicalOperator, Plan, rids_of};

fn query(sql: &str) -> brew_common::Result<Plan> {
    use brew_logical_planner::{BindContext, Binder, StatementContext, bind::Parameters};
    use brew_parser::statement::{from_ast, single_statement};
    let stmts = from_ast(brew_parser_duckdb::parse_ast(sql)?);
    let catalog = brew_catalog::Catalog::new();
    let session = brew_common::Session::new();
    let bind = BindContext::new(&catalog, &session);
    let parameters = Parameters::new();
    Binder::bind(&StatementContext::new(&bind, &parameters), single_statement(&stmts)?)?
        .into_query()
}

fn bound(sql: &str) -> Plan {
    query(sql).unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn grouping(plan: &Plan) -> &GroupingSets {
    (0..plan.node_count())
        .find_map(|node| plan.node(node as u32).downcast_ref::<GroupingSets>())
        .expect("grouping relation")
}

const PLAN: &str = concat!(
    "GroupingSets #1 groups=[#0.0::INTEGER, #0.1::VARCHAR] sets=[[0, 1], [0], [], [0]] aggregates=[sum(#0.2::INTEGER)::HUGEINT]\n",
    "  TableScan memory.main.t AS t #0 [a::INTEGER, b::VARCHAR, v::INTEGER]\n",
);

#[test]
fn grouping_sets_keep_duplicate_instances_and_round_trip_their_mask_layout() {
    let plan = Plan::parse(PLAN).unwrap();
    assert_eq!(plan.to_string(), PLAN);
    let relation = plan.node(plan.root());
    let sets = relation.downcast_ref::<GroupingSets>().unwrap();
    assert_eq!(sets.sets.len(), 4);
    assert_eq!(sets.sets[1], sets.sets[3]);
    let output = relation.output_columns(&plan);
    assert_eq!(output.len(), 4);
    assert_eq!(output[2].1, LogicalType::BigInt);
    assert_eq!(output[3].1, LogicalType::HugeInt);
    assert!(rids_of(&plan)[plan.root() as usize].is_empty());
}

#[test]
fn grouping_sets_validate_each_active_key_without_removing_repeated_sets() {
    for sets in ["[]", "[[2]]", "[[0, 0]]"] {
        assert!(Plan::parse(&PLAN.replace("[[0, 1], [0], [], [0]]", sets)).is_err(), "{sets}");
    }
}

#[test]
fn ordinary_aggregate_rewrites_keep_grouping_sets_as_a_semantic_boundary() {
    let mut plan = Plan::parse(PLAN).unwrap();
    brew_logical_planner::optimizer::optimize(&mut plan).unwrap();
    assert_eq!(plan.to_string(), PLAN);
}

#[test]
fn grouping_sets_finish_their_input_pipeline_before_results_are_read() {
    let plan = Plan::parse(PLAN).unwrap();
    let shape = brew_logical_planner::Shape::of(&plan);
    assert_eq!(shape.pipelines(), 2);
    assert_eq!(shape.waits_for(brew_logical_planner::ROOT), &[shape.pipeline(plan.root())]);
}

#[test]
fn rollup_binds_composite_items_and_preserves_coincident_prefixes() {
    let plan = bound(
        "SELECT c, a, b, sum(v), grouping(c, a, b) FROM (VALUES (1, 2, 3, 4)) t(a, b, c, v) GROUP BY c, ROLLUP((a, b), c)",
    );
    let op = grouping(&plan);
    assert_eq!(op.groups.len, 3);
    assert_eq!(
        op.sets.iter().map(|set| set.to_vec()).collect::<Vec<_>>(),
        [vec![0, 1, 2], vec![0, 1, 2], vec![0]]
    );
    plan.validate().unwrap();
}

#[test]
fn explicit_sets_deduplicate_keys_but_keep_repeated_set_instances() {
    let plan = bound(
        "SELECT a, sum(v), grouping(a) FROM (VALUES (1, 2)) t(a, v) GROUP BY GROUPING SETS ((a, a), (a), (), (a))",
    );
    let op = grouping(&plan);
    assert_eq!(op.groups.len, 1);
    assert_eq!(
        op.sets.iter().map(|set| set.to_vec()).collect::<Vec<_>>(),
        [vec![0], vec![0], vec![], vec![0]]
    );
}

#[test]
fn aggregate_results_follow_the_mask_and_window_grouping_binds_to_the_same_relation() {
    let mut plan = bound(
        "SELECT sum(v), grouping(b, a), rank() OVER (PARTITION BY grouping(a) ORDER BY sum(v)) FROM (VALUES (1, 2, 3)) t(a, b, v) GROUP BY ROLLUP(a, b)",
    );
    let op = grouping(&plan);
    let index = op.index;
    assert_eq!(op.output_columns(&plan)[2].1, LogicalType::BigInt);
    assert_eq!(op.output_columns(&plan)[3].1, LogicalType::HugeInt);
    let text = plan.to_string();
    assert!(text.contains(&format!("#{index}.3::HUGEINT")), "{text}");
    brew_logical_planner::optimizer::optimize(&mut plan).unwrap();
    plan.validate().unwrap();
    assert_eq!(grouping(&plan).sets.len(), 3);
}

#[test]
fn empty_grouping_sets_and_ordinary_grouping_have_distinct_contracts() {
    let plan = bound("SELECT count(*) FROM (VALUES (1)) t(a) GROUP BY ()");
    assert!(grouping(&plan).groups.is_empty());
    assert_eq!(grouping(&plan).sets.len(), 1);
    assert!(grouping(&plan).sets[0].is_empty());
    let ordinary = bound("SELECT grouping(a), count(*) FROM (VALUES (1)) t(a) GROUP BY a");
    assert!(ordinary.to_string().contains("0::BIGINT"));
    assert!(!ordinary.to_string().contains("GroupingSets"));
}

#[test]
fn grouping_rejects_ungrouped_arguments_and_forbidden_scopes() {
    for sql in [
        "SELECT grouping(a) FROM (VALUES (1)) t(a)",
        "SELECT grouping(v) FROM (VALUES (1, 2)) t(a, v) GROUP BY ROLLUP(a)",
        "SELECT sum(grouping(a)) FROM (VALUES (1)) t(a) GROUP BY ROLLUP(a)",
        "SELECT a FROM (VALUES (1)) t(a) WHERE grouping(a) = 0 GROUP BY ROLLUP(a)",
    ] {
        assert!(query(sql).is_err(), "{sql}");
    }
}

#[test]
fn cube_expansion_is_bounded_before_allocating_exponential_plans() {
    let sql = "SELECT count(*) FROM (VALUES (1)) t(a) GROUP BY CUBE(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16)";
    let error = query(sql).unwrap_err();
    assert!(error.to_string().contains("65535"), "{error}");
}

#[test]
fn grouping_aliases_bind_inside_complex_order_expressions_after_window_binding() {
    let mut plan = bound(
        "SELECT a, b, grouping(a) + grouping(b) AS lochierarchy, rank() OVER (PARTITION BY grouping(a) + grouping(b) ORDER BY sum(v)) AS rk FROM (VALUES (1, 2, 3)) t(a, b, v) GROUP BY ROLLUP(a, b) ORDER BY lochierarchy DESC, CASE WHEN lochierarchy = 0 THEN a END, rk",
    );
    brew_logical_planner::optimizer::optimize(&mut plan).unwrap();
    plan.validate().unwrap();
    assert_eq!(grouping(&plan).sets.len(), 3);
}

#[test]
fn grouping_sets_allow_pruning_unread_input_columns_without_losing_filter_arguments() {
    let mut plan = Plan::parse("GroupingSets #1 groups=[#0.0::INTEGER] sets=[[0], []] aggregates=[sum(#0.2::INTEGER FILTER #0.3::BOOLEAN)::HUGEINT]\n  TableScan memory.main.t AS t #0 [a::INTEGER, unused::VARCHAR, v::INTEGER, keep::BOOLEAN]\n").unwrap();
    brew_logical_planner::optimizer::optimize(&mut plan).unwrap();
    let text = plan.to_string();
    assert!(!text.contains("unused::VARCHAR"), "{text}");
    assert!(text.contains("sum(#0.1::INTEGER FILTER #0.2::BOOLEAN)"), "{text}");
    plan.validate().unwrap();
}
