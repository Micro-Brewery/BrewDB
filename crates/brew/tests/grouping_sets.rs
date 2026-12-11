//! Grouping sets are one aggregation phase, including for repeated sets and stored NULL keys.

use brew::{Database, Result};
use brew_common::Value;

fn rows(database: &Database, sql: &str) -> Vec<Vec<Value>> {
    database.query(sql).unwrap_or_else(|error| panic!("{sql}: {error}")).rows().collect()
}

fn execute(database: &Database, sql: &str) {
    database.execute(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
}

fn database(engine: &str, threads: usize) -> Database {
    let database = Database::new();
    execute(&database, &format!("SET engine = '{engine}'"));
    execute(&database, &format!("SET threads = {threads}"));
    execute(&database, "CREATE TABLE t(a INTEGER, b VARCHAR, v INTEGER)");
    execute(
        &database,
        "INSERT INTO t VALUES (1, 'x', 10), (1, 'x', 10), (1, 'y', 30), (NULL, 'x', 5), (2, NULL, NULL)",
    );
    database
}

#[test]
fn rollup_matches_independent_aggregates_including_nulls_filters_and_distinct() {
    for engine in ["vectorized", "compiled"] {
        let database = database(engine, 4);
        let aggregate = "CAST(sum(v) AS BIGINT) s, avg(v) m, count(DISTINCT v) d, count(*) FILTER (WHERE v > 5) f";
        let actual = format!(
            "SELECT a, b, grouping(a,b) g, {aggregate} FROM t GROUP BY ROLLUP(a,b) ORDER BY g,a,b"
        );
        let expected = format!(
            "SELECT * FROM (SELECT a,b,0::BIGINT g,{aggregate} FROM t GROUP BY a,b UNION ALL SELECT a,NULL::VARCHAR,1::BIGINT,{aggregate} FROM t GROUP BY a UNION ALL SELECT NULL::INTEGER,NULL::VARCHAR,3::BIGINT,{aggregate} FROM t) q ORDER BY g,a,b"
        );
        assert_eq!(rows(&database, &actual), rows(&database, &expected), "{engine}");
        if engine == "compiled" {
            assert!(
                !database.refusals().is_empty(),
                "unsupported compiled grouping sets must fall back"
            );
        }
    }
}

#[test]
fn repeated_sets_are_bags_and_grouping_arguments_choose_their_own_bit_order() {
    let database = database("vectorized", 1);
    let sql = "SELECT a,b,grouping(a,b) g,grouping(b,a) h,count(*) n FROM t GROUP BY GROUPING SETS ((a),(b),(a),(),()) ORDER BY g,a,b";
    let expected = "SELECT * FROM (SELECT a,NULL::VARCHAR b,1::BIGINT g,2::BIGINT h,count(*) n FROM t GROUP BY a UNION ALL SELECT NULL::INTEGER,b,2::BIGINT,1::BIGINT,count(*) FROM t GROUP BY b UNION ALL SELECT a,NULL::VARCHAR,1::BIGINT,2::BIGINT,count(*) FROM t GROUP BY a UNION ALL SELECT NULL::INTEGER,NULL::VARCHAR,3::BIGINT,3::BIGINT,count(*) FROM t UNION ALL SELECT NULL::INTEGER,NULL::VARCHAR,3::BIGINT,3::BIGINT,count(*) FROM t) q ORDER BY g,a,b";
    assert_eq!(rows(&database, sql), rows(&database, expected));
}

#[test]
fn empty_input_produces_one_row_per_empty_set_and_no_nonempty_groups() {
    for engine in ["vectorized", "compiled"] {
        let database = database(engine, 2);
        let sql = "SELECT a,grouping(a),count(*),CAST(sum(v) AS BIGINT) FROM t WHERE FALSE GROUP BY GROUPING SETS ((a),(),())";
        assert_eq!(
            rows(&database, sql),
            vec![vec![Value::Null, Value::BigInt(1), Value::BigInt(0), Value::Null]; 2]
        );
        assert_eq!(
            rows(&database, "SELECT count(*) FROM t WHERE FALSE GROUP BY ()"),
            vec![vec![Value::BigInt(0)]]
        );
        assert!(
            rows(
                &database,
                "SELECT a,count(*) FROM t WHERE FALSE GROUP BY ROLLUP((a,b)) HAVING count(*) > 0"
            )
            .is_empty()
        );
    }
}

#[test]
fn composite_rollup_cube_having_and_windows_follow_the_aggregate_phase() {
    let database = database("vectorized", 4);
    for (actual, expected) in [
        (
            "SELECT a,b,count(*) n FROM t GROUP BY ROLLUP((a,b)) ORDER BY a,b,n",
            "SELECT * FROM (SELECT a,b,count(*) n FROM t GROUP BY a,b UNION ALL SELECT NULL::INTEGER,NULL::VARCHAR,count(*) FROM t) q ORDER BY a,b,n",
        ),
        (
            "SELECT a,b,grouping(a,b) g,count(*) n FROM t GROUP BY CUBE(a,b) HAVING count(*) > 1 ORDER BY g,a,b",
            "SELECT * FROM (SELECT a,b,0::BIGINT g,count(*) n FROM t GROUP BY a,b UNION ALL SELECT a,NULL::VARCHAR,1::BIGINT,count(*) FROM t GROUP BY a UNION ALL SELECT NULL::INTEGER,b,2::BIGINT,count(*) FROM t GROUP BY b UNION ALL SELECT NULL::INTEGER,NULL::VARCHAR,3::BIGINT,count(*) FROM t) q WHERE n > 1 ORDER BY g,a,b",
        ),
        (
            "SELECT a,grouping(a) g,count(*) n,rank() OVER (PARTITION BY grouping(a) ORDER BY count(*) DESC) r FROM t GROUP BY ROLLUP(a) ORDER BY g,a",
            "SELECT a,g,n,rank() OVER (PARTITION BY g ORDER BY n DESC) r FROM (SELECT a,0::BIGINT g,count(*) n FROM t GROUP BY a UNION ALL SELECT NULL::INTEGER,1::BIGINT,count(*) FROM t) q ORDER BY g,a",
        ),
    ] {
        assert_eq!(rows(&database, actual), rows(&database, expected), "{actual}");
    }
}

#[test]
fn prepared_grouping_sets_have_fresh_state_for_each_execution() -> Result<()> {
    let database = database("vectorized", 4);
    let sql =
        "SELECT a,grouping(a) g,CAST(sum(v) AS BIGINT) s FROM t GROUP BY ROLLUP(a) ORDER BY g,a";
    let expected = rows(&database, sql);
    let prepared = database.prepare(sql)?;
    for _ in 0..3 {
        assert_eq!(prepared.execute(&[])?.rows().collect::<Vec<_>>(), expected);
    }
    Ok(())
}

#[test]
fn volatile_aggregate_inputs_are_evaluated_once_across_all_sets() {
    let database = database("vectorized", 1);
    execute(&database, "CREATE SEQUENCE seq START 1");
    let sql = "SELECT a,grouping(a) g,CAST(sum(nextval('seq')) AS BIGINT) s FROM (SELECT CAST(i % 2 AS INTEGER) a FROM range(10) r(i)) t GROUP BY GROUPING SETS ((a),(),()) ORDER BY g,a";
    let result = rows(&database, sql);
    assert_eq!(result.len(), 4);
    assert_eq!(result[2], vec![Value::Null, Value::BigInt(1), Value::BigInt(55)]);
    assert_eq!(result[2], result[3]);
    assert_eq!(rows(&database, "SELECT nextval('seq')"), vec![vec![Value::BigInt(11)]]);
}

#[test]
fn parallel_states_match_one_worker_across_many_input_chunks() {
    let database = Database::new();
    execute(
        &database,
        "CREATE TABLE many AS SELECT CAST(i % 401 AS INTEGER) a, CAST(i % 37 AS INTEGER) b, i v FROM range(100000) r(i)",
    );
    let sql = "SELECT a,b,grouping(a,b) g,CAST(sum(v) AS BIGINT),count(DISTINCT v % 11),avg(v) FROM many GROUP BY CUBE(a,b) ORDER BY g,a,b";
    execute(&database, "SET threads = 1");
    let expected = rows(&database, sql);
    execute(&database, "SET threads = 4");
    for _ in 0..2 {
        let actual = rows(&database, sql);
        assert_eq!(actual.len(), expected.len());
        for (row, (actual, expected)) in actual.iter().zip(&expected).enumerate() {
            assert_eq!(actual, expected, "row {row}");
        }
    }
}

#[test]
fn constant_keys_and_empty_sets_keep_rows_without_aggregate_outputs() {
    let database = database("vectorized", 2);
    assert_eq!(
        rows(&database, "SELECT 7 FROM t WHERE FALSE GROUP BY GROUPING SETS ((),())"),
        vec![vec![Value::Integer(7)]; 2]
    );
    assert_eq!(
        rows(
            &database,
            "SELECT a,grouping(a),count(*) FROM (SELECT 9 a FROM t) q GROUP BY ROLLUP(a) ORDER BY grouping(a)"
        ),
        vec![
            vec![Value::Integer(9), Value::BigInt(0), Value::BigInt(5)],
            vec![Value::Null, Value::BigInt(1), Value::BigInt(5)]
        ]
    );
}

#[test]
fn a_failed_budget_does_not_leave_grouping_state_in_a_prepared_statement() {
    let database = database("vectorized", 1);
    let sql =
        "SELECT a,b,grouping(a,b),count(*) FROM t GROUP BY CUBE(a,b) ORDER BY grouping(a,b),a,b";
    let expected = rows(&database, sql);
    let prepared = database.prepare(sql).unwrap();
    execute(&database, "SET memory_limit='1KB'");
    let error = prepared.execute(&[]).expect_err("the aggregate states cannot fit");
    assert!(error.to_string().contains("could not allocate"), "{error}");
    execute(&database, "SET memory_limit='64MB'");
    assert_eq!(prepared.execute(&[]).unwrap().rows().collect::<Vec<_>>(), expected);
}

#[test]
fn cancelled_grouping_sets_release_the_statement_and_can_run_again() {
    let database = database("vectorized", 1);
    execute(&database, "SET max_execution_time=1");
    let error = database
        .query("SELECT i % 1000000 a,sum(i) FROM range(100000000) r(i) GROUP BY ROLLUP(a)")
        .expect_err("the grouping cannot finish inside one millisecond");
    assert!(error.to_string().contains("maximum execution time"), "{error}");
    execute(&database, "SET max_execution_time=60000");
    assert_eq!(
        rows(
            &database,
            "SELECT grouping(a),count(*) FROM t GROUP BY ROLLUP(a) ORDER BY grouping(a),a"
        ),
        vec![
            vec![Value::BigInt(0), Value::BigInt(3)],
            vec![Value::BigInt(0), Value::BigInt(1)],
            vec![Value::BigInt(0), Value::BigInt(1)],
            vec![Value::BigInt(1), Value::BigInt(5)]
        ]
    );
}

#[test]
fn sum_cascade_preserves_wide_totals_empty_groups_and_duplicate_subtotals() {
    let db = Database::new();
    execute(&db, "CREATE TABLE sums(g INT, v BIGINT)");
    let sql =
        "SELECT g, grouping(), sum(v) FROM sums GROUP BY GROUPING SETS ((g), (), ()) ORDER BY ALL";
    for insert in [
        None,
        Some(
            "INSERT INTO sums VALUES (1, 9223372036854775807), (1, 9223372036854775807), (NULL, NULL)",
        ),
    ] {
        if let Some(insert) = insert {
            execute(&db, insert);
        }
        execute(&db, "PRAGMA disable_optimizer");
        let reference = rows(&db, sql);
        execute(&db, "PRAGMA enable_optimizer");
        assert_eq!(rows(&db, sql), reference);
    }
}
