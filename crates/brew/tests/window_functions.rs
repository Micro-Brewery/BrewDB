//! Window definitions and aggregate OVER calls retain distinct leases through preparation.
use brew::{Database, Value};

#[test]
fn a_partial_registry_keeps_builtin_windows_and_their_aggregate_neighbors() {
    let parameters = brew_logical_planner::bind::Parameters::new()
        .with_functions(brew::functions::FunctionView::default());
    let ast = brew_parser_duckdb::parse_ast(
        "SELECT rank_dense() OVER (ORDER BY i), lag(i) OVER (ORDER BY i), sum(i) OVER () FROM range(4) t(i)",
    ).unwrap();
    let plan = brew_logical_planner::bind::bind_with(
        &ast,
        &brew_catalog::Catalog::new(),
        &parameters,
        &brew_common::Session::new(),
    )
    .unwrap();
    let mut windows = 0;
    let mut aggregates = 0;
    for reference in 0..plan.expr_count() {
        let Some(&brew_logical_planner::WindowExpr { name, .. }) =
            plan.expr_as::<brew_logical_planner::WindowExpr>(u32::try_from(reference).unwrap())
        else {
            continue;
        };
        let function = plan.function(name).expect("every window call retains its definition");
        if plan.string(name) == "sum" {
            assert!(function.aggregate().is_ok());
            aggregates += 1;
        } else {
            assert_eq!(function.window().unwrap().builtin_lowering(), Some(plan.string(name)));
            windows += 1;
        }
    }
    assert_eq!((windows, aggregates), (2, 1));
}

#[test]
fn prepared_windows_keep_frames_null_policies_and_compiled_fallback() {
    let sql = "SELECT row_number() OVER (ORDER BY i), lag(v,1,-1 IGNORE NULLS) OVER (ORDER BY i ROWS BETWEEN CURRENT ROW AND CURRENT ROW), nth_value(v,2 IGNORE NULLS) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW), fill(v) OVER (ORDER BY i), sum(v) OVER () FROM (VALUES (1,10),(2,NULL),(3,30),(4,40)) t(i,v) ORDER BY i";
    let expected = vec![
        vec![
            Value::BigInt(1),
            Value::Integer(-1),
            Value::Integer(40),
            Value::Integer(10),
            Value::HugeInt(80),
        ],
        vec![
            Value::BigInt(2),
            Value::Integer(10),
            Value::Integer(30),
            Value::Integer(20),
            Value::HugeInt(80),
        ],
        vec![
            Value::BigInt(3),
            Value::Integer(10),
            Value::Integer(40),
            Value::Integer(30),
            Value::HugeInt(80),
        ],
        vec![
            Value::BigInt(4),
            Value::Integer(30),
            Value::Integer(30),
            Value::Integer(40),
            Value::HugeInt(80),
        ],
    ];
    for engine in ["vectorized", "compiled"] {
        let database = Database::new();
        database.execute(&format!("SET engine='{engine}'")).unwrap();
        assert_eq!(database.query(sql).unwrap().rows().collect::<Vec<_>>(), expected);
        assert_eq!(
            database.prepare(sql).unwrap().execute(&[]).unwrap().rows().collect::<Vec<_>>(),
            expected
        );
    }
}
