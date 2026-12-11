//! Aggregate ownership must preserve plan leases, ordering and both execution paths.
use brew::{Database, Value};

#[test]
fn a_standalone_scalar_only_registry_keeps_builtin_aggregates() {
    let parameters = brew_logical_planner::bind::Parameters::new()
        .with_functions(brew::functions::FunctionView::default());
    let ast = brew_parser_duckdb::parse_ast("SELECT sum(i) FROM range(3) t(i)").unwrap();
    let plan = brew_logical_planner::bind::bind_with(
        &ast,
        &brew_catalog::Catalog::new(),
        &parameters,
        &brew_common::Session::new(),
    )
    .expect("a partial function registry does not remove builtin aggregates");
    let aggregate = (0..plan.expr_count())
        .find_map(|reference| {
            plan.expr_as::<brew_logical_planner::AggregateExpr>(u32::try_from(reference).unwrap())
                .map(|agg| agg.name)
        })
        .expect("sum aggregate");
    assert_eq!(plan.string(aggregate), "sum");
    assert!(plan.function(aggregate).unwrap().aggregate().is_ok());
}

#[test]
fn group_and_window_calls_retain_the_selected_aggregate_definition() {
    let database = Database::new();
    let parameters =
        brew_logical_planner::bind::Parameters::new().with_functions(database.functions());
    let ast = brew_parser_duckdb::parse_ast(
        "SELECT sum(i), list(i ORDER BY i DESC), sum(count(i)) OVER () FROM range(5) t(i)",
    )
    .unwrap();
    let plan = brew_logical_planner::bind::bind_with(
        &ast,
        &brew_catalog::Catalog::new(),
        &parameters,
        &brew_common::Session::new(),
    )
    .unwrap();
    let mut aggregates = 0;
    let mut windows = 0;
    for reference in 0..plan.expr_count() {
        let reference = u32::try_from(reference).unwrap();
        let name = if let Some(agg) = plan.expr_as::<brew_logical_planner::AggregateExpr>(reference)
        {
            aggregates += 1;
            agg.name
        } else if let Some(win) = plan.expr_as::<brew_logical_planner::WindowExpr>(reference) {
            windows += 1;
            win.name
        } else {
            continue;
        };
        let function = plan.function(name).expect("aggregate lease");
        assert_eq!(function.aggregate().unwrap().builtin_lowering(), Some(plan.string(name)));
    }
    assert!(aggregates >= 3);
    assert_eq!(windows, 1);
}

#[test]
fn filters_distinct_ordering_and_exported_states_survive_preparation() {
    for engine in ["vectorized", "compiled"] {
        let database = Database::new();
        database.execute(&format!("SET engine='{engine}'")).unwrap();
        let sql = "SELECT sum(DISTINCT i) FILTER (WHERE i<3), count(*) FILTER (WHERE i<3), list(i ORDER BY i DESC) FROM range(5) t(i)";
        let expected = vec![
            Value::HugeInt(3),
            Value::BigInt(3),
            Value::List {
                element: brew::LogicalType::BigInt,
                values: (0..5).rev().map(Value::BigInt).collect(),
            },
        ];
        assert_eq!(database.query(sql).unwrap().rows().next().unwrap(), expected);
        assert_eq!(
            database.prepare(sql).unwrap().execute(&[]).unwrap().rows().next().unwrap(),
            expected
        );
        let sql = "SELECT finalize(s) FROM (SELECT sum(i) EXPORT_STATE s FROM range(5) t(i))";
        assert_eq!(database.query(sql).unwrap().value_at(0, 0), Value::HugeInt(10));
        assert_eq!(
            database.prepare(sql).unwrap().execute(&[]).unwrap().value_at(0, 0),
            Value::HugeInt(10)
        );
    }
}
