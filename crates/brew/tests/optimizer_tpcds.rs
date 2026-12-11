//! Reduced TPC-DS shapes that must settle in debug builds and keep their answers.

use brew::Database;
use brew_common::Value;

fn execute(database: &Database, sql: &str) {
    database.execute(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
}

fn rows(database: &Database, sql: &str) -> Vec<Vec<Value>> {
    database.query(sql).unwrap_or_else(|error| panic!("{sql}: {error}")).rows().collect()
}

#[test]
fn distinct_reduces_all_unused_join_sides_after_semi_pushdown() {
    let database = Database::new();
    for sql in [
        "CREATE TABLE item (id INTEGER, name VARCHAR)",
        "CREATE TABLE inventory (item INTEGER, day INTEGER)",
        "CREATE TABLE dates (id INTEGER, year INTEGER)",
        "CREATE TABLE sales (item INTEGER)",
        "INSERT INTO item VALUES (1, 'a'), (2, 'b'), (3, 'c')",
        "INSERT INTO inventory VALUES (1, 10), (1, 10), (2, 20), (3, 10)",
        "INSERT INTO dates VALUES (10, 2000), (10, 2000), (20, 2001)",
        "INSERT INTO sales VALUES (1), (1), (2)",
    ] {
        execute(&database, sql);
    }
    assert_eq!(
        rows(
            &database,
            "SELECT DISTINCT i.name FROM item i, inventory n, dates d WHERE i.id = n.item AND n.day = d.id AND d.year = 2000 AND EXISTS (SELECT 1 FROM sales s WHERE s.item = i.id) ORDER BY i.name"
        ),
        vec![vec![Value::Varchar("a".into())]],
    );
}

#[test]
fn correlated_disjunction_does_not_accumulate_duplicate_join_conditions() {
    let database = Database::new();
    for sql in [
        "CREATE TABLE item (name VARCHAR, maker VARCHAR, category VARCHAR, color VARCHAR)",
        "INSERT INTO item VALUES ('a', 'm', 'Women', 'mint'), ('a', 'm', 'Other', 'white'), ('b', 'n', 'Other', 'black'), ('c', NULL, 'Women', 'mint')",
    ] {
        execute(&database, sql);
    }
    let sql = "SELECT DISTINCT i.name FROM item i WHERE (SELECT count(*) FROM item j WHERE (j.maker = i.maker AND j.category = 'Women' AND j.color = 'mint') OR (j.maker = i.maker AND j.category = 'Men' AND j.color = 'navy')) > 0 ORDER BY i.name";
    assert_eq!(rows(&database, sql), vec![vec![Value::Varchar("a".into())]]);
}

fn star() -> Database {
    let database = Database::new();
    for sql in [
        "CREATE TABLE item (id INTEGER NOT NULL, category VARCHAR)",
        "CREATE TABLE dates (id INTEGER NOT NULL, year INTEGER)",
        "CREATE TABLE store (id INTEGER NOT NULL, name VARCHAR)",
        "CREATE TABLE fact (item INTEGER NOT NULL, day INTEGER NOT NULL, store INTEGER NOT NULL, price DECIMAL(7,2))",
    ] {
        execute(&database, sql);
    }
    database
}

#[test]
fn eager_aggregation_under_a_window_settles_on_empty_and_nonempty_scans() {
    let database = star();
    let sql = "WITH v AS MATERIALIZED (SELECT i.category, d.year, s.name, sum(f.price) AS total, avg(sum(f.price)) OVER (PARTITION BY i.category, s.name) AS mean FROM fact f, item i, dates d, store s WHERE f.item = i.id AND f.day = d.id AND f.store = s.id GROUP BY i.category, d.year, s.name) SELECT category, year, CAST(total AS BIGINT), CAST(mean AS BIGINT) FROM v ORDER BY year";
    assert!(rows(&database, sql).is_empty());
    for sql in [
        "INSERT INTO item VALUES (1, 'a')",
        "INSERT INTO dates VALUES (10, 2000), (11, 2001)",
        "INSERT INTO store VALUES (20, 's')",
        "INSERT INTO fact VALUES (1, 10, 20, 10), (1, 10, 20, 10), (1, 11, 20, 30)",
    ] {
        execute(&database, sql);
    }
    assert_eq!(
        rows(&database, sql),
        vec![
            vec![
                Value::Varchar("a".into()),
                Value::Integer(2000),
                Value::BigInt(20),
                Value::BigInt(25)
            ],
            vec![
                Value::Varchar("a".into()),
                Value::Integer(2001),
                Value::BigInt(30),
                Value::BigInt(25)
            ],
        ],
    );
}

#[test]
fn a_having_made_constant_by_joined_unique_rows_is_applied_before_materialization() {
    let database = star();
    let sql = "WITH c AS MATERIALIZED (SELECT i.category, count(*) AS n FROM fact f, item i, dates d WHERE f.item = i.id AND f.day = d.id GROUP BY i.category HAVING count(*) > 4) SELECT count(*) FROM c UNION ALL SELECT count(*) FROM c";
    assert_eq!(rows(&database, sql), vec![vec![Value::BigInt(0)], vec![Value::BigInt(0)]]);
    for sql in [
        "INSERT INTO item VALUES (1, 'a')",
        "INSERT INTO dates VALUES (10, 2000)",
        "INSERT INTO fact SELECT 1, 10, 20, 1 FROM range(6)",
    ] {
        execute(&database, sql);
    }
    assert_eq!(rows(&database, sql), vec![vec![Value::BigInt(1)], vec![Value::BigInt(1)]]);
}

#[test]
fn a_complex_order_alias_reuses_the_selected_volatile_expression() {
    let database = Database::new();
    execute(&database, "CREATE SEQUENCE order_values");
    assert_eq!(
        rows(&database, "SELECT nextval('order_values') AS n FROM range(20) ORDER BY -n"),
        (1..=20).rev().map(|n| vec![Value::BigInt(n)]).collect::<Vec<_>>(),
    );
    assert_eq!(rows(&database, "SELECT nextval('order_values')"), vec![vec![Value::BigInt(21)]]);
}

#[test]
fn complex_order_aliases_can_also_read_unselected_input_and_grouped_columns() {
    let database = Database::new();
    assert_eq!(
        rows(&database, "SELECT a + 10 AS x FROM (VALUES (2, 30), (1, 10)) t(a, b) ORDER BY x + b"),
        vec![vec![Value::Integer(11)], vec![Value::Integer(12)]],
    );
    assert_eq!(
        rows(
            &database,
            "SELECT CAST(sum(v) AS BIGINT) AS total FROM (VALUES (1, 100), (2, 5)) t(a, v) GROUP BY a ORDER BY total - a"
        ),
        vec![vec![Value::BigInt(5)], vec![Value::BigInt(100)]],
    );
}
