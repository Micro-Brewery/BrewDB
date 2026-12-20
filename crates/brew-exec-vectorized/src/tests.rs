//! End to end tests for the operators, driven from the plan's textual form.
//!
//! Every plan in here is written as text and read back by [`Plan::parse`]. That is the payoff of
//! the round trip requirement in `docs/specs/00-README.md`: an executor test says what it runs in the
//! same notation a plan dump uses, so a test that fails and a plan that was dumped from a real
//! query are the same thing and can be pasted into each other. Building the same plans through the
//! arena builders would be three times the lines and would test the builders rather than the
//! operators.
//!
//! There is no SQL here on purpose. The parser and the binder are below this crate in the layer
//! rule, and a test that went through them would fail here when they changed. The SQL level tests
//! live in the `brew` crate, which is where a query is a string.

use brew_catalog::QualifiedName;
use brew_common::seam::Settings;
use brew_common::{Cancel, Field, LogicalType, Memory, Value};
use brew_logical_planner::Plan;
use brew_pipeline::Pool;
use brew_vector::VECTOR_SIZE;

use crate::build::{TestCatalog, TestStore};
use crate::{build, build_with};

/// `t` has a repeated value, a null and rows that are not in order, because the interesting cases
/// in grouping, distinct and sorting are all about one of those three.
fn catalog() -> TestStore {
    let mut catalog = TestStore::new();
    let t = QualifiedName::new("memory", "main", "t");
    catalog
        .create_table(
            t.clone(),
            vec![Field::new("x", LogicalType::Integer), Field::new("s", LogicalType::Varchar)],
        )
        .expect("a fresh table");
    catalog
        .table_mut(&t)
        .expect("the table just created")
        .rows_mut()
        .append_rows(&[
            vec![Value::Integer(3), Value::Varchar("a".to_string())],
            vec![Value::Integer(1), Value::Null],
            vec![Value::Integer(2), Value::Varchar("c".to_string())],
            vec![Value::Integer(1), Value::Varchar("a".to_string())],
        ])
        .expect("four rows of the table's own types");
    let empty = QualifiedName::new("memory", "main", "empty");
    catalog
        .create_table(empty, vec![Field::new("x", LogicalType::Integer)])
        .expect("a fresh table");
    let holes = QualifiedName::new("memory", "main", "holes");
    catalog
        .create_table(
            holes.clone(),
            vec![Field::new("x", LogicalType::Integer), Field::new("y", LogicalType::Integer)],
        )
        .expect("a fresh table");
    catalog
        .table_mut(&holes)
        .expect("the table just created")
        .rows_mut()
        .append_rows(&[
            vec![Value::Null, Value::Integer(1)],
            vec![Value::Null, Value::Integer(1)],
            vec![Value::Integer(7), Value::Integer(2)],
        ])
        .expect("three rows");
    let words = QualifiedName::new("memory", "main", "words");
    catalog
        .create_table(words.clone(), vec![Field::new("s", LogicalType::Varchar)])
        .expect("a fresh table");
    catalog
        .table_mut(&words)
        .expect("the table just created")
        .rows_mut()
        .append_rows(&[
            vec![Value::Varchar("1".to_string())],
            vec![Value::Varchar("oops".to_string())],
            vec![Value::Varchar("2".to_string())],
        ])
        .expect("three rows");
    // One view, so that the tables which list one have something to list. Its columns are written
    // down the way the binder writes them down, because nothing below the binder can work them out.
    catalog
        .create_view(brew_catalog::View::new(
            QualifiedName::new("memory", "main", "v"),
            "SELECT x, s FROM t".to_string(),
            "CREATE VIEW v AS SELECT x, s FROM t;".to_string(),
            Vec::new(),
            vec![Field::new("x", LogicalType::Integer), Field::new("s", LogicalType::Varchar)],
        ))
        .expect("a fresh view");
    catalog
}

/// The rows a run of a query produced, a value at a time.
fn rows_of(chunks: &[brew_vector::Chunk]) -> Vec<Vec<Value>> {
    let mut rows = Vec::new();
    for chunk in chunks {
        for row in 0..chunk.len() {
            rows.push(chunk.row(row).collect());
        }
    }
    rows
}

/// Runs a plan and returns its rows.
fn run(text: &str) -> Vec<Vec<Value>> {
    let catalog = catalog();
    let mut functions = brew_functions::common::FunctionRegistry::default();
    brew_functions::register_builtin_table_functions(&mut functions).unwrap();
    brew_system_tables::register_builtins(&mut functions).unwrap();
    let plan =
        Plan::parse_with_table_functions(text, functions.view().tables(), Default::default())
            .expect("a well formed plan");
    plan.validate().expect("the plan holds together");
    let query = build(&plan, &TestCatalog(&catalog)).expect("the query builds");
    let chunks = query.collect(&Cancel::new(), &Pool::default()).expect("the query runs");
    rows_of(&chunks)
}

/// Runs a plan and returns the column names its root produces.
fn names(text: &str) -> Vec<String> {
    let catalog = catalog();
    let mut functions = brew_functions::common::FunctionRegistry::default();
    brew_functions::register_builtin_table_functions(&mut functions).unwrap();
    brew_system_tables::register_builtins(&mut functions).unwrap();
    let plan =
        Plan::parse_with_table_functions(text, functions.view().tables(), Default::default())
            .expect("a well formed plan");
    let query = build(&plan, &TestCatalog(&catalog)).expect("the query builds");
    query.schema().names()
}

/// Runs a plan that is expected to fail and returns the message.
fn failure(text: &str) -> String {
    let catalog = catalog();
    let mut functions = brew_functions::common::FunctionRegistry::default();
    brew_functions::register_builtin_table_functions(&mut functions).unwrap();
    brew_system_tables::register_builtins(&mut functions).unwrap();
    let plan =
        Plan::parse_with_table_functions(text, functions.view().tables(), Default::default())
            .expect("a well formed plan");
    let query = build(&plan, &TestCatalog(&catalog)).expect("the query builds");
    match query.collect(&Cancel::new(), &Pool::default()) {
        Ok(_) => panic!("the query was expected to fail and did not"),
        Err(error) => error.message().to_string(),
    }
}

fn integer(value: i32) -> Value {
    Value::Integer(value)
}

fn text(value: &str) -> Value {
    Value::Varchar(value.to_string())
}

const SCAN: &str = "TableScan memory.main.t AS t #0 [x::INTEGER, s::VARCHAR]";

#[test]
fn a_scan_produces_the_rows_that_were_put_in() {
    let rows = run(SCAN);
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0], vec![integer(3), text("a")]);
    assert_eq!(rows[1], vec![integer(1), Value::Null]);
}

/// The one query the whole milestone exists to run.
#[test]
fn a_filter_keeps_the_rows_where_the_predicate_is_true() {
    let rows = run(&format!("Filter (#0.0::INTEGER > 1::INTEGER)::BOOLEAN\n  {SCAN}"));
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0], integer(3));
    assert_eq!(rows[1][0], integer(2));
}

/// A null predicate drops the row. `s <> 'a'` is null on the row where `s` is null, and a filter
/// that kept it would be the classic "not false" bug rather than "true".
#[test]
fn a_filter_drops_the_rows_it_cannot_decide() {
    let rows = run(&format!("Filter (#0.1::VARCHAR <> 'a'::VARCHAR)::BOOLEAN\n  {SCAN}"));
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][1], text("c"));
}

#[test]
fn a_projection_evaluates_its_expressions_and_names_them() {
    let plan =
        format!("Project #1 [\"+\"(#0.0::INTEGER, 10::INTEGER)::INTEGER AS bumped]\n  {SCAN}");
    assert_eq!(names(&plan), vec!["bumped".to_string()]);
    let rows = run(&plan);
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0], vec![integer(13)]);
    assert_eq!(rows[3], vec![integer(11)]);
}

#[test]
fn a_constant_query_needs_no_table() {
    let rows = run("Project #0 [1::INTEGER AS one]\n  Dummy");
    assert_eq!(rows, vec![vec![integer(1)]]);
}

#[test]
fn literal_rows_come_out_in_the_order_they_were_written() {
    let rows = run("Values #0 [a::INTEGER] rows=[[1::INTEGER], [2::INTEGER], [NULL::INTEGER]]");
    assert_eq!(rows, vec![vec![integer(1)], vec![integer(2)], vec![Value::Null]]);
}

/// An offset that lands in the middle of a chunk is the ordinary case, and rounding it to a chunk
/// boundary is a wrong answer rather than a slow one.
#[test]
fn a_limit_skips_and_then_counts() {
    let rows = run(&format!("Limit 2 offset 1\n  {SCAN}"));
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0], integer(1));
    assert_eq!(rows[1][0], integer(2));
    let all = run(&format!("Limit ALL offset 3\n  {SCAN}"));
    assert_eq!(all.len(), 1);
    assert_eq!(all[0][0], integer(1));
}

#[test]
fn an_ungrouped_aggregate_over_an_empty_table_still_produces_a_row() {
    let rows = run(
        "Aggregate #1 groups=[] aggregates=[count_star()::BIGINT, sum(#0.0::INTEGER)::HUGEINT]\n  TableScan memory.main.empty AS empty #0 [x::INTEGER]",
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0], vec![Value::BigInt(0), Value::Null]);
}

/// Count a value that is never null, so the result also checks the ordinary grouped count path.
#[test]
fn a_grouped_aggregate_counts_and_sums_within_each_group() {
    let rows = run(&format!(
        "Aggregate #1 groups=[#0.0::INTEGER] aggregates=[count(#0.0::INTEGER)::BIGINT]\n  {SCAN}"
    ));
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0], vec![integer(3), Value::BigInt(1)]);
    assert_eq!(rows[1], vec![integer(1), Value::BigInt(2)]);
    assert_eq!(rows[2], vec![integer(2), Value::BigInt(1)]);
}

/// A grouped count reads rows, including the row whose grouping key is null.
#[test]
fn a_grouping_over_a_table_in_memory_counts_each_row() {
    let rows = run(&format!(
        "Aggregate #1 groups=[#0.1::VARCHAR] aggregates=[count_star()::BIGINT]\n  {SCAN}"
    ));
    assert_eq!(rows.len(), 3);
    assert!(rows.contains(&vec![text("a"), Value::BigInt(2)]));
    assert!(rows.contains(&vec![text("c"), Value::BigInt(1)]));
    assert!(rows.contains(&vec![Value::Null, Value::BigInt(1)]));
    let counted: i64 = rows
        .iter()
        .map(|row| match row[1] {
            Value::BigInt(rows) => rows,
            ref other => panic!("{other:?}"),
        })
        .sum();
    assert_eq!(counted, 4);
}

/// `count(s)` counts the rows where `s` is not null and `count(*)` counts them all, and the row
/// where `s` is null is what separates the two.
#[test]
fn count_of_a_column_skips_nulls_and_count_star_does_not() {
    let rows = run(&format!(
        "Aggregate #1 groups=[] aggregates=[count_star()::BIGINT, count(#0.1::VARCHAR)::BIGINT]\n  {SCAN}"
    ));
    assert_eq!(rows[0], vec![Value::BigInt(4), Value::BigInt(3)]);
}

/// Two nulls are one group. If the key compared with `=` then this would be two groups of one.
///
/// `count(x)` rather than `count(*)` for the reason above: `x` is never null so the counts are the
/// same ones, and it is the hash table's grouping of the null that this is about.
#[test]
fn nulls_group_together() {
    let rows = run(&format!(
        "Aggregate #1 groups=[#0.1::VARCHAR] aggregates=[count(#0.0::INTEGER)::BIGINT]\n  {SCAN}"
    ));
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0], vec![text("a"), Value::BigInt(2)]);
    assert_eq!(rows[1], vec![Value::Null, Value::BigInt(1)]);
}

/// Two nulls are still one group after a filter has been under the aggregate, which is #540. A
/// filter that drops a row hands the rows it kept on as dictionary vectors, those carry their nulls
/// in the values their codes point at, and the table read the mask at the wrong level and gave every
/// null row a group of its own. A filter that keeps every row does not narrow the chunk at all, so
/// the third row here is what makes the test a test.
#[test]
fn nulls_group_together_after_a_filter_has_dropped_a_row() {
    let rows = run(concat!(
        "Aggregate #1 groups=[#0.0::INTEGER] aggregates=[count_star()::BIGINT]\n",
        "  Filter (#0.1::INTEGER = 1::INTEGER)::BOOLEAN\n",
        "    TableScan memory.main.holes AS holes #0 [x::INTEGER, y::INTEGER]"
    ));
    assert_eq!(rows, vec![vec![Value::Null, Value::BigInt(2)]]);
}

#[test]
fn a_distinct_aggregate_counts_each_value_once() {
    let rows = run(&format!(
        "Aggregate #1 groups=[] aggregates=[count(DISTINCT #0.0::INTEGER)::BIGINT]\n  {SCAN}"
    ));
    assert_eq!(rows[0], vec![Value::BigInt(3)]);
}

#[test]
fn a_filtered_aggregate_only_sees_the_rows_it_asked_for() {
    let rows = run(&format!(
        "Aggregate #1 groups=[] aggregates=[count_star(FILTER (#0.0::INTEGER > 1::INTEGER)::BOOLEAN)::BIGINT]\n  {SCAN}"
    ));
    assert_eq!(rows[0], vec![Value::BigInt(2)]);
}

/// The direction and the null placement are independent. Reversing the whole comparison for a
/// descending sort would carry the nulls with it and put them at the wrong end.
#[test]
fn a_sort_puts_the_nulls_where_the_query_asked_and_not_where_the_direction_would() {
    let rows = run(&format!("Sort [#0.1::VARCHAR DESC NULLS LAST]\n  {SCAN}"));
    assert_eq!(rows[0][1], text("c"));
    assert_eq!(rows[1][1], text("a"));
    assert_eq!(rows[2][1], text("a"));
    assert_eq!(rows[3][1], Value::Null);
    let first = run(&format!("Sort [#0.1::VARCHAR DESC NULLS FIRST]\n  {SCAN}"));
    assert_eq!(first[0][1], Value::Null);
    assert_eq!(first[3][1], text("a"));
}

#[test]
fn a_sort_breaks_ties_with_the_next_key() {
    let rows = run(&format!(
        "Sort [#0.0::INTEGER ASC NULLS LAST, #0.1::VARCHAR DESC NULLS LAST]\n  {SCAN}"
    ));
    assert_eq!(rows[0], vec![integer(1), text("a")]);
    assert_eq!(rows[1], vec![integer(1), Value::Null]);
    assert_eq!(rows[2], vec![integer(2), text("c")]);
}

/// A sort whose input is more than one chunk, which is where the payload stops being where the
/// keys are.
///
/// The rows are held as the chunks they arrived in and every column is moved once at the end by a
/// position per row, so what can go wrong is a row landing beside another row's columns. Four
/// chunks of input, each key twice, and a string that spells its own key, so a row that came apart
/// shows up as a number next to the wrong string rather than as a count that is off by one.
#[test]
fn a_sort_over_several_chunks_keeps_each_row_together() {
    let groups = i32::try_from(VECTOR_SIZE * 4).expect("a small number");
    let catalog = crowd(groups);
    const CROWD: &str = "TableScan memory.main.crowd AS crowd #0 [x::INTEGER, s::VARCHAR]";
    let sorted = |direction, threads| {
        let plan =
            Plan::parse(&format!("Sort [#0.0::INTEGER {direction} NULLS LAST]\n  {CROWD}\n"))
                .expect("a well formed plan");
        let query = build_with(
            &plan,
            &TestCatalog(&catalog),
            &Cancel::new(),
            &Memory::unlimited(),
            &Settings::new(),
        )
        .expect("the query builds");
        let chunks = query.collect(&Cancel::new(), &Pool::new(threads)).expect("the sort runs");
        rows_of(&chunks)
    };

    let rows = sorted("ASC", 1);
    assert_eq!(rows.len(), groups as usize * 2, "two rows a key, over four chunks of them");
    // row at a time: the assertion is that each row is still itself, which is a statement about a
    // row and has to be checked as one.
    for (at, row) in rows.iter().enumerate() {
        let Value::Integer(key) = row[0] else { panic!("the key came back as {:?}", row[0]) };
        assert_eq!(key, at as i32 / 2, "the keys should run up two at a time");
        assert_eq!(row[1], text(&format!("key number {key}")), "row {at} came apart");
    }

    // The same rows the other way up, because an ascending sort of a table appended in order asks
    // for a permutation that is close to the identity and a descending one does not.
    let mut down = sorted("DESC", 1);
    down.reverse();
    assert_eq!(down, rows, "the same rows, read from the other end");

    // On four threads the chunks come from four instances, and each instance numbers its own
    // chunks from zero. If they are not renumbered as they are handed over, a row reads a column
    // out of some other instance's chunk and the answer is quietly rearranged rather than short.
    assert_eq!(sorted("ASC", 4), rows, "four threads answer what one thread answers");
}

/// The same rows a sort with a limit over it produces, which is the whole promise of the operator.
#[test]
fn a_top_n_is_a_sort_with_a_limit_over_it() {
    let keys = "[#0.0::INTEGER ASC NULLS LAST, #0.1::VARCHAR DESC NULLS LAST]";
    let sorted = run(&format!("Limit 3 offset 0\n  Sort {keys}\n    {SCAN}"));
    assert_eq!(run(&format!("TopN 3 offset 0 {keys}\n  {SCAN}")), sorted);
    let skipped = run(&format!("Limit 2 offset 1\n  Sort {keys}\n    {SCAN}"));
    assert_eq!(run(&format!("TopN 2 offset 1 {keys}\n  {SCAN}")), skipped);
}

/// A key that is one integer column is compared as the integer, and that has to leave every order
/// the sort gives alone: both directions, both null placements, ties, and both the path that keeps
/// its candidates in order and the one past an offset that keeps them in a heap.
#[test]
fn a_top_n_on_one_integer_key_answers_what_the_sort_does() {
    let rows: Vec<String> = (0..80)
        .map(|at| match at % 7 {
            0 => format!("[NULL::BIGINT, {at}::INTEGER]"),
            _ => format!("[{}::BIGINT, {at}::INTEGER]", (at * 37) % 23 - 11),
        })
        .collect();
    let values = format!("Values #0 [k::BIGINT, at::INTEGER] rows=[{}]", rows.join(", "));
    for direction in ["ASC", "DESC"] {
        for nulls in ["NULLS FIRST", "NULLS LAST"] {
            let keys = format!("[#0.0::BIGINT {direction} {nulls}]");
            for (count, offset) in [(5, 0), (3, 70), (10, 60)] {
                let sorted =
                    run(&format!("Limit {count} offset {offset}\n  Sort {keys}\n    {values}"));
                let top = run(&format!("TopN {count} offset {offset} {keys}\n  {values}"));
                assert_eq!(top, sorted, "{keys} limit {count} offset {offset}");
            }
        }
    }
}

/// The rows that are skipped have to be found before there is anything to skip them from, so the
/// offset is part of what the operator holds rather than something left above it.
#[test]
fn a_top_n_counts_the_offset_into_what_it_keeps() {
    let rows = run(&format!("TopN 1 offset 2 [#0.0::INTEGER ASC NULLS LAST]\n  {SCAN}"));
    assert_eq!(rows, vec![vec![integer(2), text("c")]]);
}

/// Rows that tie on every key come out in the order they went in, on this and on the sort alike.
#[test]
fn a_top_n_keeps_the_input_order_of_rows_that_tie() {
    let rows = run(&format!("TopN 2 offset 0 [#0.0::INTEGER ASC NULLS LAST]\n  {SCAN}"));
    assert_eq!(rows, vec![vec![integer(1), Value::Null], vec![integer(1), text("a")]]);
}

#[test]
fn a_top_n_of_nothing_produces_nothing() {
    let rows = run(&format!("TopN 0 offset 0 [#0.0::INTEGER ASC NULLS LAST]\n  {SCAN}"));
    assert!(rows.is_empty());
}

#[test]
fn a_top_n_past_the_end_of_the_input_produces_what_there_is() {
    let rows = run(&format!("TopN 100 offset 0 [#0.0::INTEGER ASC NULLS LAST]\n  {SCAN}"));
    assert_eq!(rows.len(), 4);
    let past = run(&format!("TopN 100 offset 100 [#0.0::INTEGER ASC NULLS LAST]\n  {SCAN}"));
    assert!(past.is_empty());
}

#[test]
fn a_distinct_over_the_whole_row_keeps_the_first_of_each() {
    let rows = run(&format!("Distinct on=[]\n  Project #1 [#0.1::VARCHAR AS s]\n    {SCAN}"));
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0], vec![text("a")]);
    assert_eq!(rows[1], vec![Value::Null]);
    assert_eq!(rows[2], vec![text("c")]);
}

/// `DISTINCT ON` keeps the whole row and not the key, which is the difference between it and a
/// projection to the key followed by a plain `DISTINCT`.
#[test]
fn a_distinct_on_keeps_the_whole_first_row_of_each_key() {
    let rows = run(&format!("Distinct on=[#0.0::INTEGER]\n  {SCAN}"));
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0], vec![integer(3), text("a")]);
    assert_eq!(rows[1], vec![integer(1), Value::Null]);
}

#[test]
fn a_cross_product_reads_the_build_side_only_after_sort_and_gather() {
    let rows = run(concat!(
        "CrossProduct\n",
        "  Values #0 [a::INTEGER] rows=[[1::INTEGER]]\n",
        "  Sort [#1.0::INTEGER ASC NULLS LAST]\n",
        "    Values #1 [b::INTEGER] rows=[[9::INTEGER], [7::INTEGER]]",
    ));
    assert_eq!(rows, [vec![integer(1), integer(7)], vec![integer(1), integer(9)]]);
}

#[test]
fn a_cross_product_produces_every_pair() {
    let rows = run(
        "CrossProduct\n  Values #0 [a::INTEGER] rows=[[1::INTEGER], [2::INTEGER]]\n  Values #1 [b::INTEGER] rows=[[10::INTEGER], [20::INTEGER], [30::INTEGER]]",
    );
    assert_eq!(rows.len(), 6);
    assert_eq!(rows[0], vec![integer(1), integer(10)]);
    assert_eq!(rows[3], vec![integer(2), integer(10)]);
}

const LEFT: &str = "Values #0 [a::INTEGER] rows=[[1::INTEGER], [2::INTEGER], [3::INTEGER]]";
const RIGHT: &str = "Values #1 [b::INTEGER] rows=[[2::INTEGER], [3::INTEGER], [3::INTEGER]]";
const ON: &str = "on=[(#0.0::INTEGER = #1.0::INTEGER)::BOOLEAN]";

#[test]
fn an_inner_join_emits_one_row_per_matching_pair() {
    let rows = run(&format!("Join INNER {ON}\n  {LEFT}\n  {RIGHT}"));
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0], vec![integer(2), integer(2)]);
    assert_eq!(rows[1], vec![integer(3), integer(3)]);
    assert_eq!(rows[2], vec![integer(3), integer(3)]);
}

#[test]
fn a_left_join_pads_the_rows_with_no_match() {
    let rows = run(&format!("Join LEFT {ON}\n  {LEFT}\n  {RIGHT}"));
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0], vec![integer(1), Value::Null]);
}

#[test]
fn a_right_join_keeps_the_right_rows_nothing_matched() {
    let rows = run(&format!("Join RIGHT {ON}\n  {RIGHT}\n  {LEFT}"));
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[3], vec![Value::Null, integer(1)]);
}

#[test]
fn a_semi_join_emits_a_left_row_once_however_many_times_it_matched() {
    let rows = run(&format!("Join SEMI {ON}\n  {LEFT}\n  {RIGHT}"));
    assert_eq!(rows, vec![vec![integer(2)], vec![integer(3)]]);
}

#[test]
fn an_anti_join_emits_the_left_rows_that_matched_nothing() {
    let rows = run(&format!("Join ANTI {ON}\n  {LEFT}\n  {RIGHT}"));
    assert_eq!(rows, vec![vec![integer(1)]]);
}

/// A positional join does not stop at the shorter side, it pads it, which is DuckDB's answer and
/// not the one a zip would give.
#[test]
fn a_positional_join_pads_the_shorter_side() {
    let short = "Values #1 [b::INTEGER] rows=[[9::INTEGER]]";
    let rows = run(&format!("Join POSITIONAL on=[]\n  {LEFT}\n  {short}"));
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0], vec![integer(1), integer(9)]);
    assert_eq!(rows[1], vec![integer(2), Value::Null]);
}

#[test]
fn a_union_all_keeps_the_duplicates_and_a_union_does_not() {
    let all = run(&format!("SetOp UNION ALL #2\n  {LEFT}\n  {RIGHT}"));
    assert_eq!(all.len(), 6);
    let distinct = run(&format!("SetOp UNION DISTINCT #2\n  {LEFT}\n  {RIGHT}"));
    assert_eq!(distinct, vec![vec![integer(1)], vec![integer(2)], vec![integer(3)]]);
}

/// Three copies minus one copy is two copies. This is the rule that separates a multiset difference
/// from a set difference, and it is the one nobody notices is wrong until a query has duplicates.
#[test]
fn except_all_cancels_one_copy_at_a_time() {
    let many = "Values #0 [a::INTEGER] rows=[[1::INTEGER], [1::INTEGER], [1::INTEGER]]";
    let one = "Values #1 [b::INTEGER] rows=[[1::INTEGER]]";
    let rows = run(&format!("SetOp EXCEPT ALL #2\n  {many}\n  {one}"));
    assert_eq!(rows, vec![vec![integer(1)], vec![integer(1)]]);
    let distinct = run(&format!("SetOp EXCEPT DISTINCT #2\n  {many}\n  {one}"));
    assert!(distinct.is_empty(), "every copy is excluded when the operation is over sets");
}

#[test]
fn intersect_all_pairs_the_copies_off() {
    let rows = run(&format!("SetOp INTERSECT ALL #2\n  {LEFT}\n  {RIGHT}"));
    assert_eq!(rows, vec![vec![integer(2)], vec![integer(3)]]);
}

/// The reason `CASE` is evaluated through selections. `'oops'` does not cast to an integer, so an
/// evaluator that ran the `THEN` arm over the whole chunk and picked afterwards would fail this
/// query on a row the query was written to exclude.
#[test]
fn a_case_arm_is_never_evaluated_for_a_row_it_does_not_apply_to() {
    let rows = run(
        "Project #1 [CASE WHEN (#0.0::VARCHAR <> 'oops'::VARCHAR)::BOOLEAN THEN CAST(#0.0::VARCHAR)::INTEGER ELSE -1::INTEGER END::INTEGER AS n]\n  TableScan memory.main.words AS words #0 [s::VARCHAR]",
    );
    assert_eq!(rows, vec![vec![integer(1)], vec![integer(-1)], vec![integer(2)]]);
}

#[test]
fn a_case_with_no_arm_taken_and_no_else_is_null() {
    let rows =
        run("Project #1 [CASE WHEN FALSE::BOOLEAN THEN 1::INTEGER END::INTEGER AS n]\n  Dummy");
    assert_eq!(rows, vec![vec![Value::Null]]);
}

/// The error the executor reports is the one the user sees, so it is asserted on rather than left
/// to be whatever the first failing kernel happened to say.
#[test]
fn a_cast_that_cannot_succeed_says_what_it_could_not_convert() {
    let message = failure(
        "Project #1 [CAST(#0.0::VARCHAR)::INTEGER AS n]\n  TableScan memory.main.words AS words #0 [s::VARCHAR]",
    );
    assert!(message.contains("Could not convert"), "{message}");
    assert!(message.contains("oops"), "{message}");
}

/// A column that no operator in the tree produces is a bug in whoever built the plan, and the
/// message names the binding rather than a position in a chunk.
///
/// It is caught when the tree is built rather than on the first chunk, because a filter resolves
/// its predicate against the input's schema once and keeps the resolved positions. That is a
/// property worth asserting rather than an accident of where the code lives: a plan that cannot
/// resolve is broken before any data is read, and finding it on the first chunk means finding it
/// after a scan has opened files and a scheduler has handed out morsels.
#[test]
fn a_column_that_is_not_in_the_input_says_which_one() {
    let catalog = catalog();
    let plan = Plan::parse(&format!("Filter (#7.3::INTEGER > 1::INTEGER)::BOOLEAN\n  {SCAN}"))
        .expect("a well formed plan");
    let error = build(&plan, &TestCatalog(&catalog)).expect_err("there is no table 7");
    assert!(error.message().contains("column #7.3"), "{error}");
}

#[test]
fn a_table_the_catalog_does_not_have_is_caught_when_the_tree_is_built() {
    let catalog = catalog();
    let plan =
        Plan::parse("TableScan memory.main.nope AS nope #0 [x::INTEGER]").expect("well formed");
    let error = build(&plan, &TestCatalog(&catalog)).expect_err("there is no table called nope");
    assert!(error.message().contains("nope"), "{error}");
}

/// How many pipelines a plan is cut into.
fn pipelines(text: &str) -> usize {
    let catalog = catalog();
    let mut functions = brew_functions::common::FunctionRegistry::default();
    brew_functions::register_builtin_table_functions(&mut functions).unwrap();
    brew_system_tables::register_builtins(&mut functions).unwrap();
    let plan =
        Plan::parse_with_table_functions(text, functions.view().tables(), Default::default())
            .expect("a well formed plan");
    build(&plan, &TestCatalog(&catalog)).expect("the query builds").pipelines()
}

#[test]
fn a_plan_with_no_breaker_in_it_is_one_pipeline() {
    assert_eq!(pipelines(&format!("Filter (#0.0::INTEGER > 1::INTEGER)::BOOLEAN\n  {SCAN}")), 1);
}

#[test]
fn every_pipeline_breaker_cuts_the_plan_in_two() {
    // The scan into the aggregate, then the groups into the sort, then the sorted rows out. The
    // aggregate counts a column rather than the rows, because a lone count_star() over a grouping
    // column is read out of the table's frequency synopsis and then there is no scan to cut off.
    let text = format!(
        "Sort [#1.0::INTEGER ASC NULLS LAST]\n  Aggregate #1 groups=[#0.0::INTEGER] \
         aggregates=[count(#0.0::INTEGER)::BIGINT]\n    {SCAN}"
    );
    assert_eq!(pipelines(&text), 3);
}

/// A node with two inputs is two pipelines, not one, and the one that gathers has to be first.
///
/// The condition is a range one so that this is the join that gathers both sides. An equality is
/// answered by the streaming probe below, which gathers one side and no more.
#[test]
fn the_gathered_side_of_a_join_is_a_pipeline_of_its_own_and_it_runs_first() {
    let text = concat!(
        "Join INNER on=[(#0.0::INTEGER < #1.0::INTEGER)::BOOLEAN]\n",
        "  TableScan memory.main.t AS t #0 [x::INTEGER]\n",
        "  TableScan memory.main.empty AS empty #1 [x::INTEGER]\n",
    );
    // The right side into the gather, the left side into the join, and the join's rows out.
    assert_eq!(pipelines(text), 3);
    // If the order were wrong the join would probe a gather nobody had filled and answer with no
    // rows rather than failing, which is why `Query::new` checks it rather than trusting the walk.
    assert!(run(text).is_empty(), "nothing matches an empty table");
}

/// A join a lookup answers is the second two input operator that does not start a pipeline of its
/// own, and it is the one that matters: every join in a query past the simplest one is an equality,
/// so this is the difference between a plan of four joins being five pipelines and it being nine.
#[test]
fn a_join_a_lookup_answers_stays_in_the_pipeline_its_driving_rows_came_from() {
    let text = concat!(
        "Join INNER on=[(#0.0::INTEGER = #1.0::INTEGER)::BOOLEAN]\n",
        "  TableScan memory.main.t AS t #0 [x::INTEGER]\n",
        "  TableScan memory.main.empty AS empty #1 [x::INTEGER]\n",
    );
    // The right side into the gather, and then everything else.
    assert_eq!(pipelines(text), 2);
    assert!(run(text).is_empty(), "nothing matches an empty table");
}

/// The cross product is the one two input operator that does not start a pipeline of its own, so a
/// plan with one in it has a pipeline for the kept side and a pipeline for everything else.
#[test]
fn a_cross_product_stays_in_the_pipeline_its_left_rows_came_from() {
    let text = concat!(
        "CrossProduct\n",
        "  TableScan memory.main.t AS t #0 [x::INTEGER]\n",
        "  TableScan memory.main.words AS words #1 [s::VARCHAR]\n",
    );
    assert_eq!(pipelines(text), 2);
    assert_eq!(run(text).len(), 12, "four rows against three");
}

/// A pipeline deeper than one operator, which is what a real query is. The answer is the two rows
/// with the largest `x`, in descending order, which every one of the four operators has to agree
/// about for the result to come out right.
#[test]
fn a_whole_pipeline_runs_in_one_piece() {
    let rows = run(&format!(
        "Project #2 [#1.0::INTEGER AS x, #1.1::BIGINT AS n]\n  Limit 2 offset 0\n    Sort [#1.0::INTEGER DESC NULLS LAST]\n      Aggregate #1 groups=[#0.0::INTEGER] aggregates=[count_star()::BIGINT]\n        Filter (#0.0::INTEGER > 0::INTEGER)::BOOLEAN\n          {SCAN}"
    ));
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0], vec![integer(3), Value::BigInt(1)]);
    assert_eq!(rows[1], vec![integer(2), Value::BigInt(1)]);
}

#[test]
fn cancelling_a_stream_after_the_first_sorted_chunk_keeps_partial_spill_counts() {
    let catalog = crowd(40_000);
    let text = "Sort [#0.0::INTEGER DESC NULLS LAST]\n  TableScan memory.main.crowd AS crowd #0 [x::INTEGER, s::VARCHAR]";
    let plan = Plan::parse(text).unwrap();
    let report = brew_common::metrics::Report::new();
    let cancel = Cancel::new();
    let memory = Memory::with_limit(2 << 20);
    let query = crate::build_measured(
        &plan,
        &TestCatalog(&catalog),
        &cancel,
        &memory,
        &Settings::new(),
        &brew_common::Session::new(),
        &report,
    )
    .unwrap();
    let error = query
        .stream(&cancel, &Pool::new(1), 1, &mut |_| {
            cancel.cancel();
            cancel.check()
        })
        .unwrap_err();
    assert_eq!(error.code().duckdb_name(), "INTERRUPT Error");
    drop(query);
    assert_eq!(memory.used(), 0);
    let mut document = brew_common::metrics::Document::new(text);
    report.fill(&mut document);
    eprintln!("cancelled sort read back {} bytes", document.resource.bytes_read_back);
    assert!(document.resource.bytes_read_back > 0);
    assert!(document.resource.bytes_read_back < document.resource.bytes_spilled);
}

#[test]
fn a_cancelled_token_stops_the_query_before_it_produces_a_chunk() {
    let catalog = catalog();
    let plan = Plan::parse(SCAN).expect("a well formed plan");
    let cancel = Cancel::new();
    let query =
        build_with(&plan, &TestCatalog(&catalog), &cancel, &Memory::unlimited(), &Settings::new())
            .expect("the query builds");
    cancel.cancel();
    let error = query.run(&cancel, &Pool::default()).expect_err("it was cancelled");
    assert_eq!(error.code().duckdb_name(), "INTERRUPT Error");
}

#[test]
fn a_token_nothing_has_cancelled_leaves_the_answer_alone() {
    // The check is in the tree whether or not anybody is holding the other end of the token, so the
    // thing worth asserting is that it changes no answer.
    let catalog = catalog();
    let plan = Plan::parse(SCAN).expect("a well formed plan");
    let cancel = Cancel::new();
    let guarded =
        build_with(&plan, &TestCatalog(&catalog), &cancel, &Memory::unlimited(), &Settings::new())
            .expect("the query builds");
    let plain = build(&plan, &TestCatalog(&catalog)).expect("the query builds");
    let watched = guarded.collect(&cancel, &Pool::default()).expect("runs");
    let unwatched = plain.collect(&Cancel::new(), &Pool::default()).expect("runs");
    assert_eq!(rows_of(&watched), rows_of(&unwatched));
}

#[test]
fn a_group_is_charged_for_the_room_it_takes_and_not_only_for_what_it_holds() {
    // #227. The hash table was charged for its entries and not for its capacity, and the per group
    // allocations around it were not charged at all, so the budget was spent at about two fifths of
    // the real footprint and a limit stopped nothing. The bound below is arithmetic anybody can
    // redo and it does not depend on the values: every group takes a slot in the table and a slot
    // per aggregate call beside it, whatever is in it.
    const GROUPS: i32 = 4096;
    let mut catalog = TestStore::new();
    let wide = QualifiedName::new("memory", "main", "wide");
    catalog
        .create_table(wide.clone(), vec![Field::new("x", LogicalType::Integer)])
        .expect("a fresh table");
    let rows: Vec<Vec<Value>> = (0..GROUPS).map(|at| vec![Value::Integer(at)]).collect();
    catalog
        .table_mut(&wide)
        .expect("the table just created")
        .rows_mut()
        .append_rows(&rows)
        .expect("one row of the table's own type per group");

    let memory = Memory::unlimited();
    let plan = Plan::parse(
        "Aggregate #1 groups=[#0.0::INTEGER] aggregates=[count_star()::BIGINT]\n  \
         TableScan memory.main.wide AS wide #0 [x::INTEGER]\n",
    )
    .expect("a well formed plan");
    let query =
        build_with(&plan, &TestCatalog(&catalog), &Cancel::new(), &memory, &Settings::new())
            .expect("the query builds");
    let chunks = query.collect(&Cancel::new(), &Pool::default()).expect("the aggregate runs");
    let seen: usize = chunks.iter().map(brew_vector::Chunk::len).sum();
    assert_eq!(seen, GROUPS as usize, "one group per distinct value");

    // What a group holds: the one copy of its key the table owns, by the footprint of the values in
    // it. Charging that and stopping there is what #227 was about, because it counts nothing for the
    // slot the group takes in a container or for the blocks the allocator hands out.
    let contents = size_of::<Value>() / 2;
    // The slot each group takes in the table and in the count vector beside it. A floor rather than
    // the figure: it assumes both containers are exactly full, and neither is, and it counts nothing
    // for the control bytes or for the blocks the allocator hands out. So the charge has to clear it
    // by some margin and the old charge could not clear it at all.
    let slots = size_of::<i64>();
    let groups = u64::try_from(GROUPS).expect("a small count");
    let contents = groups * u64::try_from(contents).expect("a small size");
    let floor = contents + groups * u64::try_from(slots).expect("a small size");
    assert!(
        memory.peak() > floor,
        "{} charged for {GROUPS} groups, against {contents} for their contents alone and {floor} \
         once every group is charged for the slot it takes in each container",
        memory.peak()
    );
}

#[test]
fn a_budget_too_small_for_the_rows_stops_the_operator_that_buffers_them() {
    // Every pipeline breaker in this crate charges what it holds, and the one thing a test here can
    // say that `crates/brew` cannot is that it is the operator refusing rather than the result.
    let catalog = catalog();
    let plan = Plan::parse(&format!("Sort [#0.0::INTEGER ASC NULLS LAST]\n  {SCAN}"))
        .expect("a well formed plan");
    let memory = Memory::with_limit(1);
    let query =
        build_with(&plan, &TestCatalog(&catalog), &Cancel::new(), &memory, &Settings::new())
            .expect("the query builds, because nothing is held yet");
    let error =
        query.run(&Cancel::new(), &Pool::default()).expect_err("one byte is not enough for a row");
    assert_eq!(error.code().duckdb_name(), "Out of Memory Error");
    drop(query);
    assert_eq!(memory.used(), 0, "the failed operator gave everything back");
}

/// A table whose grouping does not fit in a small budget: `groups` distinct keys, each of them
/// twice, with a string beside the number.
///
/// The string is there so that a spilled key has a buffer in it. A key of nothing but fixed width
/// values is written and read back without the allocator being asked anything, and the path worth
/// testing is the one where it is.
fn crowd(groups: i32) -> TestStore {
    let mut catalog = TestStore::new();
    let name = QualifiedName::new("memory", "main", "crowd");
    catalog
        .create_table(
            name.clone(),
            vec![Field::new("x", LogicalType::Integer), Field::new("s", LogicalType::Varchar)],
        )
        .expect("a fresh table");
    let rows: Vec<Vec<Value>> = (0..groups * 2)
        .map(|at| {
            let key = at % groups;
            vec![Value::Integer(key), Value::Varchar(format!("key number {key}"))]
        })
        .collect();
    catalog
        .table_mut(&name)
        .expect("the table just created")
        .rows_mut()
        .append_rows(&rows)
        .expect("two rows of the table's own types per group");
    catalog
}

/// Runs a plan under a given budget and hands back its rows in a settled order.
///
/// Sorted by the debug spelling of the row, which is not an order anybody would want to look at and
/// is the only one available here, because a `Value` is not ordered and the point is to compare two
/// runs of the same query rather than to read the answer.
fn under(catalog: &TestStore, text: &str, memory: &Memory) -> Vec<Vec<Value>> {
    let mut functions = brew_functions::common::FunctionRegistry::default();
    brew_functions::register_builtin_table_functions(&mut functions).unwrap();
    brew_system_tables::register_builtins(&mut functions).unwrap();
    let plan =
        Plan::parse_with_table_functions(text, functions.view().tables(), Default::default())
            .expect("a well formed plan");
    plan.validate().expect("the plan holds together");
    let query = build_with(&plan, &TestCatalog(catalog), &Cancel::new(), memory, &Settings::new())
        .expect("the query builds");
    let chunks = query.collect(&Cancel::new(), &Pool::default()).expect("the query runs");
    let mut rows = rows_of(&chunks);
    rows.sort_by_key(|row| format!("{row:?}"));
    rows
}

#[test]
fn a_bounded_aggregate_can_still_be_prepared_without_counters() {
    use brew_physical_planner::operators::AggregateBound;
    use brew_physical_planner::{Aggregate, ExecutionCapabilities, PrepareContext, plan_physical};

    let plan = Plan::parse(
        "Aggregate #1 groups=[#0.0::INTEGER] aggregates=[count_star()::BIGINT]\n  \
         TableScan memory.main.t AS t #0 [x::INTEGER]",
    )
    .unwrap();
    let physical = plan_physical(&plan, plan.root()).unwrap();
    let aggregate = physical.root().node.downcast_ref::<Aggregate>().unwrap();
    let ctx = PrepareContext {
        plan: &plan,
        logical: plan.root(),
        inputs: &[physical.operators()[aggregate.input].output()],
        seams: &Settings::new(),
        session: &brew_common::Session::new(),
        marking: false,
    };
    let bound = AggregateBound { max_groups: Some(1), ..AggregateBound::default() };
    let states = aggregate.prepare_bounded(&ctx, &Memory::unlimited(), bound, None).unwrap();
    assert_eq!(states.capabilities(), ExecutionCapabilities::BREAKER);
}

#[test]
fn a_group_by_that_outgrows_its_budget_spills_and_answers_anyway() {
    // #220. A table that cannot hold every group used to reach the allocator and die there, which
    // is what ten of the forty three ClickBench queries did. It now keeps the groups it has and
    // writes the rest of the rows to a file, so the same query answers over as many passes as the
    // budget needs.
    // Four chunks' worth of groups, so that the table the budget has to be too small for stays
    // large next to one chunk however large a chunk is. Written down as 4096 it stopped being four
    // chunks the day the vector grew, and the budget below went from tight to impossible.
    let groups = i32::try_from(VECTOR_SIZE * 4).expect("a small number");
    const QUERY: &str = "Aggregate #1 groups=[#0.0::INTEGER, #0.1::VARCHAR] \
         aggregates=[count_star()::BIGINT, sum(#0.0::INTEGER)::HUGEINT]\n  \
         TableScan memory.main.crowd AS crowd #0 [x::INTEGER, s::VARCHAR]\n";
    let catalog = crowd(groups);
    let open = Memory::unlimited();
    let want = under(&catalog, QUERY, &open);
    assert_eq!(want.len(), groups as usize, "one row per group");

    // Three quarters of what the query took when nothing was stopping it. It has to be under the
    // whole, or the query never spills and this tests nothing, and it has to be over what the
    // answer costs, because the rows every pass finished are held until the last pass ends and no
    // amount of spilling makes an answer that does not fit fit. Three quarters is between the two
    // here, and the proof that it is under the whole is that the old code needed the whole and this
    // one gets an answer.
    let tight = Memory::with_limit(open.peak() / 20 * 19);
    let got = under(&catalog, QUERY, &tight);
    assert_eq!(got, want, "the same answer, over as many passes as the budget needed");
    assert_eq!(tight.used(), 0, "every pass gave back what it held");
}

#[test]
fn a_spilled_row_carries_its_distinct_argument_and_its_filter() {
    // The two columns a spilled row has that the group key does not. A `DISTINCT` needs the
    // argument itself, because the set that decides whether a value has been counted is rebuilt in
    // the pass that finishes the group, and a `FILTER` needs the answer the predicate already gave,
    // because the row it was evaluated against is not written out and cannot be evaluated again.
    let groups = i32::try_from(VECTOR_SIZE * 4).expect("a small number");
    const QUERY: &str = "Aggregate #1 groups=[#0.0::INTEGER] \
         aggregates=[count(DISTINCT #0.1::VARCHAR)::BIGINT, \
         count_star(FILTER (#0.0::INTEGER > 1000::INTEGER)::BOOLEAN)::BIGINT]\n  \
         TableScan memory.main.crowd AS crowd #0 [x::INTEGER, s::VARCHAR]\n";
    let catalog = crowd(groups);
    let open = Memory::unlimited();
    let want = under(&catalog, QUERY, &open);
    assert_eq!(want.len(), groups as usize, "one row per group");

    let tight = Memory::with_limit(open.peak() / 4 * 3);
    let got = under(&catalog, QUERY, &tight);
    assert_eq!(got, want, "the same answer, over as many passes as the budget needed");
    assert_eq!(tight.used(), 0, "every pass gave back what it held");
}

#[test]
fn a_budget_too_small_for_one_group_says_so_rather_than_running_forever() {
    // The other end of the same change. Spilling turns a budget that is merely too small into more
    // passes, and there is a budget too small for even that, and the thing it must not do is loop
    // handing the same rows from one pass to the next.
    //
    // More groups than the table's frequency tally keeps, so that the grouping has to be run. A
    // narrower column is answered from the counts the table already has and never asks for a byte.
    let catalog = crowd(i32::try_from(brew_storage::TALLY_VALUES).expect("512 fits") + 1);
    let plan = Plan::parse(
        "Aggregate #1 groups=[#0.0::INTEGER] aggregates=[count_star()::BIGINT]\n  \
         TableScan memory.main.crowd AS crowd #0 [x::INTEGER, s::VARCHAR]\n",
    )
    .expect("a well formed plan");
    let memory = Memory::with_limit(1);
    let query =
        build_with(&plan, &TestCatalog(&catalog), &Cancel::new(), &memory, &Settings::new())
            .expect("the query builds, because nothing is held yet");
    let error = query
        .run(&Cancel::new(), &Pool::default())
        .expect_err("one byte is not enough for a group");
    assert_eq!(error.code().duckdb_name(), "Out of Memory Error");
    drop(query);
    assert_eq!(memory.used(), 0, "the failed operator gave everything back");
}

#[test]
fn every_seam_has_a_row_in_the_strategies_table() {
    // One row per seam that has nothing registered, and one per implementation of a seam that has
    // something, which is three for the compaction seam and one row each for the other twenty six.
    let rows = run("TableFunction brew_strategies args=[] #0 [seam::VARCHAR, milestone::VARCHAR, \
         implementation::VARCHAR]");
    let mut listed: Vec<Value> = rows.iter().map(|row| row[0].clone()).collect();
    listed.dedup();
    let seams: Vec<Value> =
        brew_common::seam::SeamId::ALL.iter().map(|seam| text(seam.name())).collect::<Vec<_>>();
    assert_eq!(listed, seams, "in the order the design lists them");
}

#[test]
fn a_seam_with_no_registry_says_so_rather_than_being_left_out() {
    // Twenty six of the twenty seven, which is the state F1 is meant to show honestly. Each of
    // those rows has a seam, a milestone that owes it and a description, and nulls where an
    // implementation would be. The compaction seam has three rows with none of that missing.
    let rows = run("TableFunction brew_strategies args=[] #0 [seam::VARCHAR, milestone::VARCHAR, \
         implementation::VARCHAR, is_reference::BOOLEAN]");
    let mut planned = 0;
    let mut built = 0;
    for row in &rows {
        assert!(matches!(row[0], Value::Varchar(_)), "a seam name");
        assert!(matches!(row[1], Value::Varchar(_)), "the milestone that owes it");
        if row[2] == Value::Null {
            assert_eq!(row[3], Value::Null, "nothing is the reference where nothing is registered");
            planned += 1;
        } else {
            assert!(matches!(row[3], Value::Boolean(_)), "a registered one says whether it is");
            built += 1;
        }
    }
    assert_eq!((planned, built), (26, 3));
}

#[test]
fn the_strategies_table_hands_back_the_columns_it_was_asked_for() {
    // Not its own first few. The binder projects every column in order today, so a subset only
    // arrives here once a pass trims the list, and an operator that ignored the list would answer
    // with the right column names over the wrong column values.
    let rows = run("TableFunction brew_strategies args=[] #0 [milestone::VARCHAR, seam::VARCHAR]");
    let first = rows.first().expect("at least one seam");
    assert_eq!(first[0], text("F1"), "the milestone column, not the first column of the table");
    assert_eq!(first[1], text("vector.form"));
}

#[test]
fn the_keywords_table_is_the_generated_grammar_table_and_not_a_transcription() {
    // 508 rows over 502 words, which is the number the pinned binary returns and the number the
    // categories add up to: 75 reserved, 342 unreserved, 55 column name and 36 type function. It is
    // not 514, which is how many entries the generated table has, because twelve of them are words
    // the grammar spells directly in some rule and so are in no keyword class at all.
    let rows = run("TableFunction duckdb_keywords args=[] #0 [keyword_name::VARCHAR, \
         keyword_category::VARCHAR]");
    assert_eq!(rows.len(), 508);
    let mut words: Vec<&Value> = rows.iter().map(|row| &row[0]).collect();
    words.dedup();
    assert_eq!(words.len(), 502);
    let mut counted = std::collections::BTreeMap::new();
    for row in &rows {
        let Value::Varchar(category) = &row[1] else { panic!("a category") };
        *counted.entry(category.clone()).or_insert(0) += 1;
    }
    let counted: Vec<(&str, usize)> =
        counted.iter().map(|(name, count)| (name.as_str(), *count)).collect();
    assert_eq!(
        counted,
        [("column_name", 55), ("reserved", 75), ("type_function", 36), ("unreserved", 342)]
    );
}

#[test]
fn the_six_words_in_two_classes_at_once_get_a_row_each() {
    // The grammar's keyword rules are not disjoint, and DuckDB reports PostgreSQL's
    // four categories where `type_function` is the one it spells as two rules. Six words are in the
    // column name class and in the type function class, so each of them is two rows, and a table
    // that collapsed them would be six rows short of the binary it is meant to match.
    let rows = run("TableFunction duckdb_keywords args=[] #0 [keyword_name::VARCHAR, \
         keyword_category::VARCHAR]");
    let mut seen: std::collections::BTreeMap<String, usize> = std::collections::BTreeMap::new();
    for row in &rows {
        let Value::Varchar(word) = &row[0] else { panic!("a keyword name") };
        *seen.entry(word.clone()).or_insert(0) += 1;
    }
    let twice: Vec<&str> =
        seen.iter().filter(|(_, count)| **count > 1).map(|(word, _)| word.as_str()).collect();
    assert_eq!(twice, ["columns", "generated", "map", "struct", "try_cast", "tuple"]);
}

#[test]
fn the_settings_table_is_the_pins_rows_and_has_no_value_without_a_session() {
    // Built through `run`, which goes through `build` and so has no database behind it. There is
    // nothing to read a value out of there, so both value columns come back null, and that is the
    // answer rather than a default: this crate does not know what memory limit the process was
    // started with and inventing one would be a table that lies about a running system.
    let rows = run("TableFunction duckdb_settings args=[] #0 [name::VARCHAR, value::VARCHAR, \
         scope::VARCHAR, typed_value::VARCHAR]");
    let names: Vec<String> = rows
        .iter()
        .map(|row| match &row[0] {
            Value::Varchar(name) => name.clone(),
            other => panic!("a setting name, not {other:?}"),
        })
        .collect();
    // A hundred and ninety two, which is the pin's count, and in the pin's order.
    assert_eq!(names.len(), 192);
    assert_eq!(&names[..3], ["Calendar", "TimeZone", "__delta_only_variant_encoding_enabled"]);
    assert_eq!(names.last().expect("a last row"), "zstd_min_string_length");
    let mut sorted = names.clone();
    sorted.sort();
    assert_eq!(names, sorted);
    // Fifteen of them are per connection on the pin, and this table reports the scope the pin
    // reports whether or not two connections here could ever differ.
    let local = rows.iter().filter(|row| row[2] == text("LOCAL")).count();
    assert_eq!(local, 15);
    for row in &rows {
        assert_eq!(row[1], Value::Null, "{:?}", row[0]);
        assert!(row[2] == text("GLOBAL") || row[2] == text("LOCAL"), "{:?}", row[0]);
        assert_eq!(row[3], Value::Null, "{:?}", row[0]);
    }
}

#[test]
fn a_metadata_table_hands_back_the_columns_it_was_asked_for_in_the_order_asked() {
    // The same requirement as the strategies table and checked on a second one, because the
    // resolution by name now lives in one place and a regression there would be silent: every one of
    // these tables would answer with the right column names over the wrong column values.
    let rows = run("TableFunction duckdb_keywords args=[] #0 [keyword_category::VARCHAR, \
         keyword_name::VARCHAR]");
    let first = rows.first().expect("at least one keyword");
    assert_eq!(first[0], text("unreserved"), "the category column, not the first of the table");
    assert_eq!(first[1], text("abort"));
}

#[test]
fn the_ids_the_builder_tags_its_counters_with_are_the_ones_the_plan_says() {
    // The point of the numbering living in `brew-plan` is that `EXPLAIN` can print an operator's id
    // without building the operator. That only holds if what gets built agrees, so this checks the
    // two against each other over a plan with a node of two inputs in it, which is the shape where
    // there are more operators than there are nodes.
    let text = concat!(
        "Join INNER on=[(#0.0::INTEGER = #1.0::INTEGER)::BOOLEAN]\n",
        "  TableScan memory.main.t AS t #0 [x::INTEGER]\n",
        "  TableScan memory.main.empty AS empty #1 [x::INTEGER]\n",
    );
    let plan = Plan::parse(text).expect("the plan parses");
    let shape = brew_logical_planner::Shape::of(&plan);
    let report = brew_common::metrics::Report::new();
    let catalog = catalog();
    let query = crate::build_measured(
        &plan,
        &TestCatalog(&catalog),
        &Cancel::new(),
        &Memory::unlimited(),
        &Settings::new(),
        &brew_common::Session::new(),
        &report,
    )
    .expect("the query builds");
    query.collect(&Cancel::new(), &Pool::default()).expect("the query runs");
    let mut document = brew_common::metrics::Document::new(text);
    report.fill(&mut document);
    let ids: Vec<u32> = document.operators.iter().map(|operator| operator.id).collect();
    assert_eq!(ids, (0..shape.operators()).collect::<Vec<_>>(), "every id and no other");
    let join = document.operators.iter().find(|operator| operator.kind == "Probe").expect("a join");
    assert_eq!(join.id, shape.operator(plan.root()));
    let gather =
        document.operators.iter().find(|operator| operator.kind == "Gather").expect("a gather");
    assert_eq!(gather.id, shape.gathered(plan.root()).expect("two inputs, two operators"));
}

#[test]
fn physical_plan_reuses_the_logical_plan_across_runs_and_reordered_inputs() {
    let plan = Plan::parse("Project #2 [#1.1::INTEGER AS n, #1.0::VARCHAR AS s, #1.1::INTEGER AS again]\n  Filter (#1.1::INTEGER > 1::INTEGER)::BOOLEAN\n    Project #1 [#0.1::VARCHAR AS s, #0.0::INTEGER AS n]\n      TableScan memory.main.t AS t #0 [x::INTEGER, s::VARCHAR]").expect("logical plan");
    let catalog = catalog();
    let resolver = TestCatalog(&catalog);
    let original = plan.to_string();
    let explained = crate::physical_explain(&plan, &resolver).expect("physical description");
    assert!(!explained.contains("Legacy"), "{explained}");
    assert!(explained.contains("Filter [logical_root=3, physical=2, logical=2"), "{explained}");
    for _ in 0..2 {
        let query = build(&plan, &resolver).expect("physical preparation");
        let chunks = query.collect(&Cancel::new(), &Pool::default()).expect("execution");
        assert_eq!(
            rows_of(&chunks),
            vec![
                vec![Value::Integer(3), Value::Varchar("a".into()), Value::Integer(3)],
                vec![Value::Integer(2), Value::Varchar("c".into()), Value::Integer(2)],
            ]
        );
        assert_eq!(plan.to_string(), original);
    }
    plan.validate().expect("logical plan preserved");
}

#[test]
fn physical_empty_projection_preserves_cardinality_and_source_identity() {
    let plan =
        Plan::parse("Project #1 []\n  TableScan memory.main.t AS t #0 []").expect("zero columns");
    let catalog = catalog();
    let resolver = TestCatalog(&catalog);
    assert!(!crate::physical_explain(&plan, &resolver).expect("physical plan").contains("Legacy"));
    let query = build(&plan, &resolver).expect("physical preparation");
    let chunks = query.collect(&Cancel::new(), &Pool::default()).expect("execution");
    assert_eq!(chunks.iter().map(|c| c.len()).sum::<usize>(), 4);
    assert!(chunks.iter().all(|c| c.columns().is_empty()));
}

mod custom_table_storage {
    use std::any::Any;
    use std::sync::Arc;

    use brew_catalog::QualifiedName;
    use brew_common::metrics::{Document, Report};
    use brew_common::seam::Settings;
    use brew_common::{Cancel, Error, Field, LogicalType, Memory, Result, Session, Value};
    use brew_logical_planner::Plan;
    use brew_pipeline::Pool;
    use brew_storage::engine::{TableStorage, TableWriter, TxnContext};
    use brew_storage::table_scanner::{
        LocalScanCursor, MorselPlan, ScanCapabilities, ScanHints, ScanRequest, ScanStatus,
        TableScanner, TableStatistics,
    };
    use brew_vector::{Chunk, Vector};

    use super::rows_of;
    use crate::build::{TestCatalog, TestStore};
    use crate::{build, build_measured};

    #[derive(Debug)]
    struct CustomStats;
    impl TableStatistics for CustomStats {}

    /// Non-`CaskTable` custom [`TableStorage`] emitting multiple chunks including empty chunks.
    #[derive(Debug)]
    struct CustomTableStorage {
        table_name: String,
        schema: Vec<Field>,
        chunks: Vec<Vec<Vec<Value>>>,
        honor_projection: bool,
        stats: CustomStats,
    }

    #[derive(Debug)]
    struct CustomTableScanner {
        schema: Vec<Field>,
        columns: Vec<usize>,
        chunks: Vec<Vec<Vec<Value>>>,
    }

    #[derive(Debug)]
    struct CustomCursor {
        schema: Vec<Field>,
        columns: Vec<usize>,
        chunks: Vec<Vec<Vec<Value>>>,
        pos: usize,
    }

    impl LocalScanCursor for CustomCursor {
        fn next_chunk(&mut self, out: &mut Chunk) -> Result<ScanStatus> {
            let Some(rows) = self.chunks.get(self.pos) else {
                return Ok(ScanStatus::Finished);
            };
            self.pos += 1;
            if rows.is_empty() {
                let types: Vec<LogicalType> = self.schema.iter().map(|f| f.ty.clone()).collect();
                *out = Chunk::empty(&types);
                return Ok(ScanStatus::HaveMore);
            }
            if self.columns.is_empty() {
                *out = Chunk::with_rows(Vec::new(), rows.len())?;
                return Ok(ScanStatus::HaveMore);
            }
            let mut vectors = Vec::with_capacity(self.columns.len());
            for (out_idx, &col_idx) in self.columns.iter().enumerate() {
                let values: Vec<Value> = rows.iter().map(|row| row[col_idx].clone()).collect();
                vectors.push(Vector::from_values(self.schema[out_idx].ty.clone(), &values)?);
            }
            *out = Chunk::with_rows(vectors, rows.len())?;
            Ok(ScanStatus::HaveMore)
        }
    }

    impl TableScanner for CustomTableScanner {
        fn name(&self) -> &'static str {
            "custom_scan"
        }

        fn schema(&self) -> &[Field] {
            &self.schema
        }

        fn prepare(&self, _hints: &ScanHints) -> Result<MorselPlan> {
            Ok(MorselPlan {
                morsel_count: Some(self.chunks.len()),
                estimated_rows: None,
                max_threads: 1,
            })
        }

        fn init_local(&self) -> Result<Box<dyn LocalScanCursor>> {
            Ok(Box::new(CustomCursor {
                schema: self.schema.clone(),
                columns: self.columns.clone(),
                chunks: self.chunks.clone(),
                pos: 0,
            }))
        }
    }

    impl TableStorage for CustomTableStorage {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn as_any_mut(&mut self) -> &mut dyn Any {
            self
        }

        fn backend_name(&self) -> &'static str {
            "custom"
        }

        fn catalog_name(&self) -> &str {
            "memory"
        }

        fn schema_name(&self) -> &str {
            "main"
        }

        fn table_name(&self) -> &str {
            &self.table_name
        }

        fn schema(&self) -> &[Field] {
            &self.schema
        }

        fn revision(&self) -> u64 {
            1
        }

        fn statistics(&self) -> &dyn TableStatistics {
            &self.stats
        }

        fn capabilities(&self) -> ScanCapabilities {
            ScanCapabilities {
                projection_pushdown: self.honor_projection,
                ..ScanCapabilities::default()
            }
        }

        fn create_scanner(
            &self,
            _txn: &TxnContext,
            request: &ScanRequest,
        ) -> Result<Arc<dyn TableScanner>> {
            let columns = if !self.honor_projection {
                (0..self.schema.len()).collect()
            } else {
                request.columns.clone()
            };
            let schema = columns.iter().map(|&idx| self.schema[idx].clone()).collect();
            Ok(Arc::new(CustomTableScanner { schema, columns, chunks: self.chunks.clone() }))
        }

        fn create_writer(&self, _txn: &TxnContext) -> Result<Box<dyn TableWriter>> {
            Err(Error::not_implemented("read-only custom storage"))
        }
    }

    fn custom_store(honor_projection: bool) -> TestStore {
        let mut store = TestStore::new();
        let storage = Arc::new(CustomTableStorage {
            table_name: "custom".to_owned(),
            schema: vec![
                Field::new("id", LogicalType::Integer),
                Field::new("label", LogicalType::Varchar),
                Field::new("score", LogicalType::Integer),
            ],
            // Deliberately include empty chunks before, between, and after real chunks.
            chunks: vec![
                vec![],
                vec![
                    vec![Value::Integer(5), Value::Varchar("low".into()), Value::Integer(100)],
                    vec![Value::Integer(15), Value::Varchar("skip".into()), Value::Integer(200)],
                ],
                vec![],
                vec![
                    vec![Value::Integer(25), Value::Varchar("keep_a".into()), Value::Integer(300)],
                    vec![Value::Integer(35), Value::Varchar("keep_b".into()), Value::Integer(400)],
                ],
                vec![],
            ],
            honor_projection,
            stats: CustomStats,
        });
        assert!(storage.as_ref().row_access().is_none(), "must not downcast to CaskTable");
        store
            .insert_storage(QualifiedName::new("memory", "main", "custom"), storage)
            .expect("register custom table storage");
        store
    }

    #[test]
    fn custom_table_storage_projected_select_via_table_scan() {
        for honor_projection in [true, false] {
            let store = custom_store(honor_projection);
            let plan = Plan::parse(
                "TableScan memory.main.custom AS custom #0 [label::VARCHAR, id::INTEGER]",
            )
            .expect("projected plan");
            let query = build(&plan, &TestCatalog(&store)).expect("query builds");
            let chunks = query.collect(&Cancel::new(), &Pool::default()).expect("query runs");
            assert_eq!(
                rows_of(&chunks),
                vec![
                    vec![Value::Varchar("low".into()), Value::Integer(5)],
                    vec![Value::Varchar("skip".into()), Value::Integer(15)],
                    vec![Value::Varchar("keep_a".into()), Value::Integer(25)],
                    vec![Value::Varchar("keep_b".into()), Value::Integer(35)],
                ],
                "honor_projection={honor_projection}"
            );
        }
    }

    #[test]
    fn custom_table_storage_filtered_select_with_fused_predicate() {
        let store = custom_store(true);
        let text = concat!(
            "Filter ((#0.0::INTEGER > 10::INTEGER)::BOOLEAN AND (#0.1::VARCHAR <> 'skip'::VARCHAR)::BOOLEAN)::BOOLEAN\n",
            "  TableScan memory.main.custom AS custom #0 [id::INTEGER, label::VARCHAR]",
        );
        let plan = Plan::parse(text).expect("filtered plan");
        let explained =
            crate::physical_explain(&plan, &TestCatalog(&store)).expect("physical explain");
        assert!(
            explained.contains("Scan (predicate logical=1)")
                && explained.contains("physical=0, logical=0"),
            "unexpected physical explain:\n{explained}"
        );
        let report = Report::new();
        let query = build_measured(
            &plan,
            &TestCatalog(&store),
            &Cancel::new(),
            &Memory::unlimited(),
            &Settings::new(),
            &Session::new(),
            &report,
        )
        .expect("query builds");
        let chunks = query.collect(&Cancel::new(), &Pool::default()).expect("query runs");
        assert_eq!(
            rows_of(&chunks),
            vec![
                vec![Value::Integer(25), Value::Varchar("keep_a".into())],
                vec![Value::Integer(35), Value::Varchar("keep_b".into())],
            ]
        );
        let mut doc = Document::new(text);
        report.fill(&mut doc);
        let scan_op = doc.operators.iter().find(|op| op.kind == "Scan").expect("scan metrics");
        assert_eq!(scan_op.rows_out, 2, "scan counters must record filtered output rows");
        assert_eq!(scan_op.parent, None, "the folded root has no separate metrics row");
        assert!(!doc.operators.iter().any(|op| op.kind == "Filter"));
    }

    #[test]
    fn custom_table_storage_zero_column_count_star() {
        for honor_projection in [true, false] {
            let store = custom_store(honor_projection);
            let plan = Plan::parse(
                "Aggregate #1 groups=[] aggregates=[count_star()::BIGINT]\n  TableScan memory.main.custom AS custom #0 []",
            )
            .expect("count(*) plan");
            let query = build(&plan, &TestCatalog(&store)).expect("query builds");
            let chunks = query.collect(&Cancel::new(), &Pool::default()).expect("query runs");
            assert_eq!(
                rows_of(&chunks),
                vec![vec![Value::BigInt(4)]],
                "honor_projection={honor_projection}"
            );
        }
    }
}
