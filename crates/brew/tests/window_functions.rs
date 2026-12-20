//! Window definitions and aggregate OVER calls retain distinct leases through preparation.
mod support;

use brew::{Database, Value};

#[test]
fn a_partial_registry_keeps_builtin_windows_and_their_aggregate_neighbors() {
    let plan = support::query_plan("SELECT rank_dense() OVER (ORDER BY i), lag(i) OVER (ORDER BY i), sum(i) OVER () FROM range(4) t(i)", brew::functions::FunctionView::default())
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

#[test]
fn a_prepared_window_recovers_after_an_invalid_frame_in_the_last_row() {
    let database = Database::new();
    let statement = database
        .prepare(
            "SELECT count(*) OVER (ORDER BY i RANGE BETWEEN d PRECEDING AND CURRENT ROW)
             FROM (VALUES (1, 0), (2, 1), (3, CAST(? AS INTEGER))) t(i, d) ORDER BY i",
        )
        .unwrap();
    for distance in [0, -1, 2, 1] {
        let result = statement.execute(&[Value::Integer(distance)]);
        if distance < 0 {
            assert_eq!(result.unwrap_err().message(), "Invalid RANGE PRECEDING value");
        } else {
            let counts: Vec<_> = result.unwrap().rows().map(|row| row[0].clone()).collect();
            assert_eq!(
                counts,
                vec![Value::BigInt(1), Value::BigInt(2), Value::BigInt(i64::from(distance) + 1)]
            );
        }
    }
}
