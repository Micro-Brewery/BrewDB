use brew_logical_planner as logical;

use brew_common::{Field, LogicalType, Value};
use brew_functions::common::is_true;
use brew_logical_planner::{ExprRef, Plan};
use brew_vector::{Chunk, Selection, Vector};

use brew_expr::{BoundSchema, ExpressionExecutor, evaluate};

/// Two columns with a null in each, because every disagreement between these two evaluators
/// that is worth finding is a disagreement about which rows are null.
fn input() -> (BoundSchema, Chunk) {
    let schema = BoundSchema::numbered(
        vec![Field::new("x", LogicalType::Integer), Field::new("s", LogicalType::Varchar)],
        0,
    );
    let x = Vector::from_values(
        LogicalType::Integer,
        &[Value::Integer(3), Value::Integer(1), Value::Null, Value::Integer(2)],
    )
    .expect("four integers");
    let s = Vector::from_values(
        LogicalType::Varchar,
        &[
            Value::Varchar("a".to_string()),
            Value::Null,
            Value::Varchar("c".to_string()),
            Value::Varchar("a".to_string()),
        ],
    )
    .expect("four strings");
    (schema, Chunk::new(vec![x, s]).expect("two columns of four rows"))
}

/// The expressions of a projection written in the plan's textual form, over the two columns
/// [`input`] produces.
///
/// Going through the text rather than the arena builders for the reason the other test module
/// gives: a test that says what it evaluates in the notation a plan dump uses is a test whose
/// failure can be pasted into a plan and vice versa.
fn projection(exprs: &str) -> (Plan, Vec<ExprRef>) {
    let text =
        format!("Project #1 [{exprs}]\n  TableScan memory.main.t AS t #0 [x::INTEGER, s::VARCHAR]");
    let plan = Plan::parse(&text).expect("a well formed plan");
    let Some(logical::Project { exprs, .. }) =
        (plan.node(plan.root())).downcast_ref::<logical::Project>().copied()
    else {
        panic!("the root of that text is a projection");
    };
    let list = plan.expr_list(exprs).to_vec();
    (plan, list)
}

#[test]
fn repeated_call_requires_literal_arguments_and_infallible_input() -> brew_common::Result<()> {
    let (schema, input) = input();
    let integers = Chunk::new(vec![input.column(0)?.clone()])?;
    let cancel = brew_common::Cancel::new();
    let (plan, roots) =
        projection("#0.0::INTEGER AS x, \"+\"(1::INTEGER, 2::INTEGER)::INTEGER AS y");
    let program = ExpressionExecutor::new(&plan, &roots, &schema)?;
    let mut scratch = program.scratch();
    let (out, failed) = program
        .project_repeated_call(&integers, &mut scratch, &cancel)?
        .expect("one call and an integer column");
    assert!(failed.is_none());
    assert_eq!(out.column(0)?, integers.column(0)?);
    assert_eq!(out.value_at(2, 1), Value::Integer(3));
    cancel.cancel();
    // Reject before execution, even for an unused input outside the supported forms.
    assert!(program.project_repeated_call(&input, &mut scratch, &cancel)?.is_none());
    assert_eq!(
        program.project_repeated_call(&integers, &mut scratch, &cancel).unwrap_err().code(),
        brew_common::ErrorCode::Interrupt
    );
    let (plan, roots) = projection("\"+\"(#0.0::INTEGER, 1::INTEGER)::INTEGER AS y");
    let program = ExpressionExecutor::new(&plan, &roots, &schema)?;
    assert!(program.project_repeated_call(&integers, &mut scratch, &cancel)?.is_none());
    Ok(())
}

#[test]
fn postgres_volatile_projection_observes_only_selected_rows() -> brew_common::Result<()> {
    use brew_common::{Session, guc, seam, session::Postgres};
    use brew_physical_planner::{PrepareContext, plan_physical};
    use brew_pipeline::Progress;

    // random() has no connection source in this plan. Evaluating the discarded
    // first row would fail before the cast on the last selected row.
    let (plan, _) = projection(
        "CASE WHEN (#0.0::INTEGER = 3::INTEGER)::BOOLEAN THEN random()::DOUBLE \
         ELSE 1::DOUBLE END::DOUBLE AS r, #0.0::INTEGER AS x, CAST(#0.1::VARCHAR)::INTEGER AS n",
    );
    let physical = plan_physical(&plan, plan.root())?;
    let mut session = Session::new();
    session.set_postgres(Some(std::sync::Arc::new(Postgres {
        advisory: Default::default(),
        settings: guc::Settings::new(true),
        version: "PostgreSQL test".into(),
        input: None,
        backend: 1,
        database: 1,
    })));
    let (schema, chunk) = input();
    let context = PrepareContext {
        plan: &plan,
        logical: plan.root(),
        inputs: &[&schema],
        seams: &seam::Settings::new(),
        session: &session,
        marking: false,
    };
    let stream = physical.root().node.clone().create_state(&context)?.stream.unwrap();
    let mut local = stream.local_state();
    let mut empty = chunk.clone().marked(Selection::empty());
    assert_eq!(stream.push_state(&mut empty, &mut local)?, Progress::More);
    assert!(empty.is_empty());
    assert_eq!(empty.types(), physical.root().node.schema().types());
    let mut kept = chunk.marked(Selection::from_indices(vec![1, 2]));
    assert_eq!(stream.push_state(&mut kept, &mut local)?, Progress::Again);
    assert_eq!(kept.len(), 1);
    assert_eq!(kept.value_at(0, 1), Value::Integer(1));
    assert_eq!(kept.value_at(0, 2), Value::Null);
    let error = stream.push_state(&mut kept, &mut local).unwrap_err();
    assert_eq!(error.code(), brew_common::ErrorCode::Conversion);
    Ok(())
}

/// Every expression shape, evaluated both ways over the same chunk.
///
/// This is the agreement the module documentation claims and it is the only thing that makes
/// the prepared form safe to put in front of the tree walk. The generated well typed trees the
/// test gate of #57 asks for are a wider version of this and are worth building once the
/// selection threaded shapes exist to disagree about.
fn agrees(exprs: &str) {
    let (schema, chunk) = input();
    let (plan, list) = projection(exprs);
    let prepared = ExpressionExecutor::new(&plan, &list, &schema).expect("the expressions resolve");
    let mut scratch = prepared.scratch();
    let mut fast = Vec::new();
    prepared.evaluate(&chunk, &mut scratch, &mut fast).expect("the prepared form runs");
    for (at, &expr) in list.iter().enumerate() {
        let slow = evaluate(&plan, expr, &schema, &chunk).expect("the tree walk runs");
        // row at a time: compare the prepared evaluator with the scalar reference at every row.
        for row in 0..chunk.len() {
            assert_eq!(
                fast[at].value_at(row),
                slow.value_at(row),
                "expression {at} of `{exprs}` at row {row}"
            );
        }
    }
}

/// Three decimal columns of TPC-H's shape, in the form `form` puts them in.
fn decimals(prices: &[i128], form: fn(Vector) -> Vector) -> (BoundSchema, Chunk) {
    let ty = LogicalType::Decimal { width: 15, scale: 2 };
    let schema = BoundSchema::numbered(
        vec![Field::new("p", ty.clone()), Field::new("d", ty.clone()), Field::new("t", ty.clone())],
        0,
    );
    let column =
        |values: Vec<Value>| form(Vector::from_values(ty.clone(), &values).expect("decimals"));
    let decimal = |unscaled| Value::Decimal { unscaled, width: 15, scale: 2 };
    let p = column(prices.iter().map(|&v| decimal(v)).collect());
    let d = column((0..prices.len() as i128).map(|v| decimal(v % 11)).collect());
    let t = column((0..prices.len() as i128).map(|v| decimal(v % 9)).collect());
    (schema, Chunk::new(vec![p, d, t]).expect("three columns"))
}

/// q01's charge, as the binder writes it.
const CHARGE: &str = "\"*\"(\"*\"(CAST(#0.0::DECIMAL(15,2))::DECIMAL(18,2), \
    CAST(\"-\"(1.00::DECIMAL(16,2), CAST(#0.1::DECIMAL(15,2))::DECIMAL(16,2))::DECIMAL(16,2))\
    ::DECIMAL(18,2))::DECIMAL(18,4), CAST(\"+\"(1.00::DECIMAL(16,2), \
    CAST(#0.2::DECIMAL(15,2))::DECIMAL(16,2))::DECIMAL(16,2))::DECIMAL(18,2))::DECIMAL(18,6) AS a";

/// The fused answer, the unfused one and the tree walk's, over one chunk.
fn three_ways(chunk: &Chunk, schema: &BoundSchema) -> [brew_common::Result<Vec<Value>>; 3] {
    let text = format!(
        "Project #1 [{CHARGE}]\n  TableScan memory.main.t AS t #0 \
         [p::DECIMAL(15,2), d::DECIMAL(15,2), t::DECIMAL(15,2)]"
    );
    let plan = Plan::parse(&text).expect("a well formed plan");
    let Some(logical::Project { exprs, .. }) =
        (plan.node(plan.root())).downcast_ref::<logical::Project>().copied()
    else {
        panic!("the root of that text is a projection");
    };
    let expr = plan.expr_list(exprs)[0];
    let values = |vector: &Vector| (0..chunk.len()).map(|row| vector.value_at(row)).collect();
    let fused = ExpressionExecutor::one(&plan, expr, schema).expect("resolves");
    assert_eq!(fused.fused(), 1, "the whole tree is one step");
    let unfused = ExpressionExecutor::without_fusion(&plan, &[expr], schema).expect("resolves");
    assert_eq!(unfused.fused(), 0);
    let run = |prepared: &ExpressionExecutor| {
        prepared.evaluate_one(chunk, &mut prepared.scratch()).map(&values)
    };
    [run(&fused), run(&unfused), evaluate(&plan, expr, schema, chunk).map(|v| values(&v))]
}

fn all_agree(chunk: &Chunk, schema: &BoundSchema) {
    let [fused, unfused, walked] = three_ways(chunk, schema);
    let fused = fused.expect("fits");
    assert_eq!(fused, unfused.expect("fits"));
    assert_eq!(fused, walked.expect("fits"));
}

/// The epoch plus a whole count of seconds runs as one call, and agrees with the cast, the
/// interval and the shift it stands for, on both sides of the count where the double stops
/// being exact and on a count that takes the answer out of range.
#[test]
fn a_timestamp_plus_whole_seconds_agrees_with_the_interval_it_stands_for() {
    let schema = BoundSchema::numbered(vec![Field::new("x", LogicalType::BigInt)], 0);
    let counts = [
        Value::BigInt(1_373_000_000),
        Value::BigInt(-5),
        Value::Null,
        Value::BigInt(9_007_199_254),
        Value::BigInt(9_007_199_255),
        Value::BigInt(9_000_000_000_123),
    ];
    let x = Vector::from_values(LogicalType::BigInt, &counts).expect("six counts");
    let chunk = Chunk::new(vec![x]).expect("one column");
    let text = "Project #1 [\"+\"(0::TIMESTAMP, to_seconds(CAST(#0.0::BIGINT)::DOUBLE)::INTERVAL)::TIMESTAMP AS e]\n  TableScan memory.main.t AS t #0 [x::BIGINT]";
    let plan = Plan::parse(text).expect("a well formed plan");
    let Some(logical::Project { exprs, .. }) =
        (plan.node(plan.root())).downcast_ref::<logical::Project>().copied()
    else {
        panic!("the root of that text is a projection");
    };
    let list = plan.expr_list(exprs).to_vec();
    let prepared = ExpressionExecutor::new(&plan, &list, &schema).expect("the expression resolves");
    assert!(prepared.uses_stamp_seconds(), "the shift is one call");
    let mut scratch = prepared.scratch();
    let mut fast = Vec::new();
    prepared.evaluate(&chunk, &mut scratch, &mut fast).expect("the prepared form runs");
    let slow = evaluate(&plan, list[0], &schema, &chunk).expect("the tree walk runs");
    // row at a time: check timestamp conversion against the scalar reference for each row.
    for row in 0..chunk.len() {
        assert_eq!(fast[0].value_at(row), slow.value_at(row), "row {row}");
    }
    assert_eq!(fast[0].value_at(0), Value::Timestamp(1_373_000_000_000_000));

    let far = Vector::from_values(LogicalType::BigInt, &[Value::BigInt(9_300_000_000_000)])
        .expect("one count");
    let chunk = Chunk::new(vec![far]).expect("one column");
    let mut fast = Vec::new();
    let fused = prepared.evaluate(&chunk, &mut scratch, &mut fast);
    let slow = evaluate(&plan, list[0], &schema, &chunk).map(|_| ());
    assert!(fused.is_err() && slow.is_err(), "past the last timestamp both raise");
}

#[test]
fn decimal_arithmetic_run_as_one_loop_agrees_in_every_form() {
    let prices: Vec<i128> = (0..2500).map(|v| 90_000 + v * 37).collect();
    let packed = |vector: Vector| vector.bit_packed().expect("packs");
    let coded = |vector: Vector| {
        let rows = vector.len();
        let codes = (0..rows as u32).rev().collect();
        Vector::dictionary(codes, vector.bit_packed().expect("packs")).expect("in range")
    };
    // Codes too far apart for a block to unpack the run they cover.
    let scattered = |vector: Vector| {
        let rows = vector.len() as u32;
        let codes = (0..rows).map(|row| row * 997 % rows).collect();
        Vector::dictionary(codes, vector.bit_packed().expect("packs")).expect("in range")
    };
    for form in [std::convert::identity, packed, coded, scattered] {
        let (schema, chunk) = decimals(&prices, form);
        all_agree(&chunk, &schema);
    }
}

#[test]
fn a_chunk_the_ranges_cannot_prove_raises_what_the_steps_raise() {
    // The large price in the second block, so a flat column gets as far as running the first.
    let mut prices = vec![5; 300];
    prices.push(999_999_999_999_999);
    let packed = |vector: Vector| vector.bit_packed().expect("packs");
    for form in [std::convert::identity, packed] {
        let (schema, chunk) = decimals(&prices, form);
        let [fused, unfused, _] = three_ways(&chunk, &schema);
        let (fused, unfused) = (fused.expect_err("overflows"), unfused.expect_err("overflows"));
        assert_eq!(fused.message(), unfused.message());
    }
}

#[test]
fn a_chunk_with_a_null_goes_through_the_steps() {
    let ty = LogicalType::Decimal { width: 15, scale: 2 };
    let (schema, mut chunk) = decimals(&[100, 200, 300], std::convert::identity);
    let with_null = Vector::from_values(
        ty,
        &[Value::Decimal { unscaled: 5, width: 15, scale: 2 }, Value::Null, Value::Null],
    )
    .expect("decimals");
    chunk = Chunk::new(vec![
        chunk.column(0).expect("p").clone(),
        with_null,
        chunk.column(2).expect("t").clone(),
    ])
    .expect("three columns");
    all_agree(&chunk, &schema);
}

#[test]
fn a_column_reference_agrees() {
    agrees("#0.0::INTEGER AS a, #0.1::VARCHAR AS b");
}

#[test]
fn a_constant_agrees() {
    agrees("7::INTEGER AS a, NULL::INTEGER AS b");
}

#[test]
fn a_cast_agrees() {
    agrees("CAST(#0.0::INTEGER)::BIGINT AS a, CAST(#0.0::INTEGER)::VARCHAR AS b");
}

#[test]
fn a_comparison_agrees() {
    agrees("(#0.0::INTEGER > 1::INTEGER)::BOOLEAN AS a");
}

#[test]
fn a_conjunction_agrees() {
    agrees(
        "((#0.0::INTEGER > 1::INTEGER)::BOOLEAN AND (#0.0::INTEGER < 3::INTEGER)::BOOLEAN)\
         ::BOOLEAN AS a",
    );
}

#[test]
fn a_function_agrees() {
    agrees("\"+\"(#0.0::INTEGER, 1::INTEGER)::INTEGER AS a");
}

/// The two evaluators quote the same expression when a divisor is zero. Per #262.
///
/// This is the one message in the engine that depends on how an expression is written rather
/// than on what it computes, and the two evaluators render it at different times: the prepared
/// form when the pipeline is built, the tree walk on the row that fails. Same renderer, so the
/// same sentence, and this is what says so.
#[test]
fn both_evaluators_quote_the_same_expression_when_a_divisor_is_zero() {
    let (schema, chunk) = input();
    let (plan, list) = projection("\"//\"(#0.0::INTEGER, 0::INTEGER)::INTEGER AS a");
    let prepared = ExpressionExecutor::new(&plan, &list, &schema).expect("the expression resolves");
    let mut scratch = prepared.scratch();
    let mut out = Vec::new();
    let fast = prepared.evaluate(&chunk, &mut scratch, &mut out).expect_err("divides by zero");
    let slow = evaluate(&plan, list[0], &schema, &chunk).expect_err("divides by zero");
    assert_eq!(fast.message(), slow.message());
    assert!(fast.message().starts_with("Division by zero in expression (x // 0)."), "{fast}");
}

#[test]
fn a_case_agrees() {
    agrees(
        "CASE WHEN (#0.0::INTEGER > 1::INTEGER)::BOOLEAN THEN 10::INTEGER \
         ELSE 20::INTEGER END::INTEGER AS a",
    );
}

/// A second arm, which is the first one that sees a cut chunk rather than the whole one.
///
/// The first arm of any `CASE` runs over every row, so it takes the path that does not cut at
/// all, and a `CASE` of one arm never exercises the other one. Two arms and an `ELSE` puts a
/// different set of rows in front of each of the three.
///
/// That this is the only test here reaching the cut was checked rather than assumed, by gating a
/// panic on it and rerunning the seven. This one failed and the other six did not.
#[test]
fn a_case_of_two_arms_agrees() {
    agrees(
        "CASE WHEN (#0.0::INTEGER > 2::INTEGER)::BOOLEAN THEN 10::INTEGER \
         WHEN (#0.0::INTEGER > 1::INTEGER)::BOOLEAN THEN 20::INTEGER \
         ELSE 30::INTEGER END::INTEGER AS a",
    );
}

/// No `ELSE`, so the rows no arm claims are null rather than anything.
///
/// The case a run of data with a hole in it gets wrong: a null still occupies a position, and an
/// assembly that skipped it would put every value after it one row early.
#[test]
fn a_case_with_no_else_agrees() {
    agrees(
        "CASE WHEN (#0.0::INTEGER > 2::INTEGER)::BOOLEAN THEN 10::INTEGER \
         END::INTEGER AS a",
    );
}

/// An arm no row takes, so it contributes nothing to the answer and must not shift it.
#[test]
fn a_case_whose_arm_claims_nothing_agrees() {
    agrees(
        "CASE WHEN (#0.0::INTEGER > 99::INTEGER)::BOOLEAN THEN 10::INTEGER \
         ELSE 20::INTEGER END::INTEGER AS a",
    );
}

/// Strings, which is the case that used to allocate one of them per row and drop it afterwards.
///
/// The arm reads a column and the `ELSE` is a constant, which is the shape of the ClickBench
/// query this path was rewritten for: the arm arrives as views over an arena and the `ELSE` as
/// one value repeated, and the two have to be laid end to end into a single arena.
#[test]
fn a_case_over_strings_agrees() {
    agrees(
        "CASE WHEN (#0.0::INTEGER > 1::INTEGER)::BOOLEAN THEN #0.1::VARCHAR \
         ELSE ''::VARCHAR END::VARCHAR AS a",
    );
}

/// A null inside an arm, which is a different thing from a row no arm claimed.
///
/// Both come out null and they reach the validity mask by different routes, so a mask built for
/// one of them and not the other reads correct on whichever test only has the other in it.
#[test]
fn a_case_whose_arm_answers_null_agrees() {
    agrees(
        "CASE WHEN (#0.0::INTEGER > 1::INTEGER)::BOOLEAN THEN #0.1::VARCHAR \
         ELSE NULL::VARCHAR END::VARCHAR AS a",
    );
}

/// A `WHEN` over a column that is null on some rows, which is neither true nor false there.
///
/// A three valued `WHEN` is what decides whether a row goes to the arm or falls through, and
/// treating unknown as true would claim a row the `ELSE` should have had.
#[test]
fn a_case_whose_test_is_null_on_some_rows_agrees() {
    agrees(
        "CASE WHEN (#0.1::VARCHAR = 'a'::VARCHAR)::BOOLEAN THEN 10::INTEGER \
         ELSE 20::INTEGER END::INTEGER AS a",
    );
}

/// The same expression twice, which is where the tree walk copies the column twice and this
/// does not, and the answers still have to be identical.
#[test]
fn a_column_mentioned_three_times_agrees() {
    agrees("\"+\"(\"+\"(#0.0::INTEGER, #0.0::INTEGER)::INTEGER, #0.0::INTEGER)::INTEGER AS a");
}

/// The intermediates of a chain are not all held to the end of it.
///
/// This is the whole difference between the prepared form being faster than the tree walk on a
/// deep chain and being slower than it, and it is a property of the slot array rather than of
/// any answer, so it is asserted here rather than left to the benchmark to catch.
#[test]
fn a_chain_holds_one_intermediate_at_a_time() {
    let (schema, chunk) = input();
    let mut expr = "#0.0::INTEGER".to_string();
    for _ in 0..8 {
        expr = format!("\"+\"({expr}, 1::INTEGER)::INTEGER");
    }
    let (plan, list) = projection(&format!("{expr} AS a"));
    let prepared = ExpressionExecutor::new(&plan, &list, &schema).expect("the chain resolves");
    let mut scratch = prepared.scratch();
    prepared.evaluate_one(&chunk, &mut scratch).expect("the chain runs");
    let live = scratch.live_slots();
    assert_eq!(live, 1, "a chain that has run should be holding its answer and nothing else");
}

/// The rows a threaded filter keeps are the rows the tree walk says the predicate is true for.
///
/// Every threaded conjunct is a chance to disagree with the unthreaded answer about a null,
/// about a row an earlier conjunct had already dropped, or about a chunk nothing survives, and
/// the answer is a set of row numbers rather than a vector, so this is checked against the tree
/// walk read a row at a time rather than against the prepared form it is part of.
fn filters(predicate: &str) {
    let (schema, chunk) = input();
    let (plan, list) = projection(&format!("{predicate} AS p"));
    let prepared = ExpressionExecutor::new(&plan, &list, &schema).expect("the predicate resolves");
    let mut scratch = prepared.scratch();
    let threaded = prepared.evaluate_filter(&chunk, &mut scratch).expect("the filter runs");
    let flags = evaluate(&plan, list[0], &schema, &chunk).expect("the tree walk runs");
    let expected = Selection::from_predicate(chunk.len(), |row| is_true(&flags.value_at(row)));
    assert_eq!(threaded, expected, "`{predicate}`");
    // And running it again over the same scratch is the same answer, because a pipeline calls
    // this once a chunk and a slot left behind by the conjunct before would show up here.
    let again = prepared.evaluate_filter(&chunk, &mut scratch).expect("the filter runs again");
    assert_eq!(again, expected, "`{predicate}` a second time");
}

/// Two bounds on one column are answered as one range, and the rows have to be the ones the
/// tree walk keeps, on a column with no nulls both flat and bit packed, with the bounds either
/// way round, strict or not, beside another conjunct, and meeting nowhere.
#[test]
fn two_bounds_on_one_column_keep_the_rows_the_tree_walk_keeps() {
    let schema = BoundSchema::numbered(
        vec![Field::new("x", LogicalType::Integer), Field::new("s", LogicalType::Varchar)],
        0,
    );
    let values: Vec<i32> = (0..1000).map(|row| 700 + (row * 37) % 600).collect();
    let flat = Vector::flat(LogicalType::Integer, brew_vector::Data::Int32(values.into()))
        .expect("integers are an i32 layout");
    let packed = flat.bit_packed().expect("a six hundred wide range packs");
    let words = Vector::from_values(
        LogicalType::Varchar,
        &(0..1000).map(|row| Value::Varchar(["a", "b"][row % 2].into())).collect::<Vec<_>>(),
    )
    .expect("strings");
    let predicates = [
        "((#0.0::INTEGER >= 800::INTEGER)::BOOLEAN AND (#0.0::INTEGER < 900::INTEGER)::BOOLEAN)",
        "((#0.0::INTEGER <= 900::INTEGER)::BOOLEAN AND (#0.0::INTEGER > 800::INTEGER)::BOOLEAN)",
        "((#0.0::INTEGER >= 0::INTEGER)::BOOLEAN AND (#0.0::INTEGER <= 5000::INTEGER)::BOOLEAN)",
        "((#0.0::INTEGER > 900::INTEGER)::BOOLEAN AND (#0.0::INTEGER < 800::INTEGER)::BOOLEAN)",
        "((#0.0::INTEGER >= 1299::INTEGER)::BOOLEAN AND (#0.0::INTEGER <= 1299::INTEGER)::BOOLEAN)",
        "((#0.1::VARCHAR = 'a'::VARCHAR)::BOOLEAN AND (#0.0::INTEGER >= 750::INTEGER)::BOOLEAN AND \
         (#0.0::INTEGER < 1000::INTEGER)::BOOLEAN)",
        "((#0.0::INTEGER >= 750::INTEGER)::BOOLEAN AND (#0.0::INTEGER >= 760::INTEGER)::BOOLEAN AND \
         (#0.0::INTEGER < 1000::INTEGER)::BOOLEAN AND (#0.0::INTEGER < 990::INTEGER)::BOOLEAN)",
    ];
    for column in [flat, packed] {
        let chunk = Chunk::new(vec![column, words.clone()]).expect("two columns");
        // One end settled by the scan leaves the other to run alone, with nothing to pair.
        let alone = |predicate: &str, settled: Option<[bool; 2]>| {
            let (plan, list) = projection(&format!("{predicate}::BOOLEAN AS p"));
            let prepared =
                ExpressionExecutor::new(&plan, &list, &schema).expect("the predicate resolves");
            let mut scratch = prepared.scratch();
            match settled {
                Some(settled) => prepared.evaluate_settled(&chunk, &mut scratch, &settled),
                None => prepared.evaluate_filter(&chunk, &mut scratch),
            }
            .expect("the filter runs")
        };
        assert_eq!(
            alone(predicates[0], Some([true, false])),
            alone("(#0.0::INTEGER < 900::INTEGER)", None)
        );
        assert_eq!(
            alone(predicates[0], Some([false, true])),
            alone("(#0.0::INTEGER >= 800::INTEGER)", None)
        );
        for predicate in predicates {
            let (plan, list) = projection(&format!("{predicate}::BOOLEAN AS p"));
            let prepared =
                ExpressionExecutor::new(&plan, &list, &schema).expect("the predicate resolves");
            let mut scratch = prepared.scratch();
            let flags = evaluate(&plan, list[0], &schema, &chunk).expect("the tree walk runs");
            let expected =
                Selection::from_predicate(chunk.len(), |row| is_true(&flags.value_at(row)));
            // Enough chunks for the order to learn and move, which puts a different operand of
            // the pair in front.
            for _ in 0..40 {
                let threaded =
                    prepared.evaluate_filter(&chunk, &mut scratch).expect("the filter runs");
                assert_eq!(threaded, expected, "`{predicate}`");
            }
        }
    }
}

/// Comparisons of two or more integer columns with literals are answered as masks, and the rows
/// have to be the ones the tree walk keeps, flat and bit packed, beside a string conjunct, with
/// a first column that leaves too few rows for the masks to go on, and over a chunk whose last
/// block is not whole.
#[test]
fn comparisons_of_several_columns_keep_the_rows_the_tree_walk_keeps() {
    let schema = BoundSchema::numbered(
        vec![
            Field::new("x", LogicalType::Integer),
            Field::new("y", LogicalType::BigInt),
            Field::new("s", LogicalType::Varchar),
        ],
        0,
    );
    let x: Vec<i32> = (0..1000).map(|row| 700 + (row * 37) % 600).collect();
    let y: Vec<i64> = (0..1000).map(|row| (row * 11) % 50).collect();
    let x = Vector::flat(LogicalType::Integer, brew_vector::Data::Int32(x.into()))
        .expect("integers are an i32 layout");
    let y = Vector::flat(LogicalType::BigInt, brew_vector::Data::Int64(y.into()))
        .expect("bigints are an i64 layout");
    let words = Vector::from_values(
        LogicalType::Varchar,
        &(0..1000).map(|row| Value::Varchar(["a", "b"][row % 2].into())).collect::<Vec<_>>(),
    )
    .expect("strings");
    let predicates = [
        "((#0.0::INTEGER >= 800::INTEGER)::BOOLEAN AND (#0.1::BIGINT < 24::BIGINT)::BOOLEAN \
         AND (#0.0::INTEGER < 1100::INTEGER)::BOOLEAN)",
        "((#0.1::BIGINT = 7::BIGINT)::BOOLEAN AND (#0.0::INTEGER > 750::INTEGER)::BOOLEAN)",
        "((#0.2::VARCHAR = 'a'::VARCHAR)::BOOLEAN AND (#0.1::BIGINT >= 10::BIGINT)::BOOLEAN \
         AND (#0.0::INTEGER <= 1000::INTEGER)::BOOLEAN)",
        "((#0.0::INTEGER = 1299::INTEGER)::BOOLEAN AND (#0.1::BIGINT <= 49::BIGINT)::BOOLEAN)",
        "((#0.0::INTEGER > 900::INTEGER)::BOOLEAN AND (#0.1::BIGINT > 60::BIGINT)::BOOLEAN)",
        "((#0.1::BIGINT >= 5::BIGINT)::BOOLEAN AND (#0.1::BIGINT <= 7::BIGINT)::BOOLEAN AND \
         (#0.0::INTEGER < 900::INTEGER)::BOOLEAN AND (#0.0::INTEGER >= 700::INTEGER)::BOOLEAN)",
    ];
    let packed = (x.bit_packed().expect("packs"), y.bit_packed().expect("packs"));
    for (x, y) in [(x.clone(), y.clone()), packed.clone(), (x, packed.1)] {
        let chunk = Chunk::new(vec![x, y, words.clone()]).expect("three columns");
        for predicate in predicates {
            let (plan, list) = projection(&format!("{predicate}::BOOLEAN AS p"));
            let prepared =
                ExpressionExecutor::new(&plan, &list, &schema).expect("the predicate resolves");
            let mut scratch = prepared.scratch();
            let flags = evaluate(&plan, list[0], &schema, &chunk).expect("the tree walk runs");
            let expected =
                Selection::from_predicate(chunk.len(), |row| is_true(&flags.value_at(row)));
            // Enough chunks for the order to learn and move.
            for _ in 0..40 {
                let masked =
                    prepared.evaluate_filter(&chunk, &mut scratch).expect("the filter runs");
                assert_eq!(masked, expected, "`{predicate}`");
            }
        }
    }
}

/// Comparisons of two columns with each other, in the masks beside comparisons with literals,
/// keep the rows the tree walk keeps, flat and bit packed with different bases, and over a
/// chunk whose last block is not whole.
#[test]
fn comparisons_of_two_columns_keep_the_rows_the_tree_walk_keeps() {
    let schema = BoundSchema::numbered(
        vec![Field::new("x", LogicalType::Integer), Field::new("z", LogicalType::Integer)],
        0,
    );
    let x: Vec<i32> = (0..1000).map(|row| 700 + (row * 37) % 600).collect();
    let z: Vec<i32> = (0..1000).map(|row| 650 + (row * 53) % 700).collect();
    let x = Vector::flat(LogicalType::Integer, brew_vector::Data::Int32(x.into()))
        .expect("integers are an i32 layout");
    let z = Vector::flat(LogicalType::Integer, brew_vector::Data::Int32(z.into()))
        .expect("integers are an i32 layout");
    let predicates = [
        "((#0.0::INTEGER >= 800::INTEGER)::BOOLEAN AND (#0.0::INTEGER < #0.1::INTEGER)::BOOLEAN \
         AND (#0.0::INTEGER < 1100::INTEGER)::BOOLEAN)",
        "((#0.1::INTEGER >= #0.0::INTEGER)::BOOLEAN AND (#0.0::INTEGER <> #0.1::INTEGER)\
         ::BOOLEAN AND (#0.1::INTEGER > 700::INTEGER)::BOOLEAN)",
        "((#0.0::INTEGER = #0.1::INTEGER)::BOOLEAN AND (#0.0::INTEGER > 750::INTEGER)::BOOLEAN)",
        "((#0.0::INTEGER < #0.1::INTEGER)::BOOLEAN AND (#0.1::INTEGER < #0.0::INTEGER)::BOOLEAN)",
        "((#0.0::INTEGER <= #0.1::INTEGER)::BOOLEAN AND (#0.0::INTEGER >= #0.1::INTEGER)\
         ::BOOLEAN AND (#0.0::INTEGER > 600::INTEGER)::BOOLEAN)",
        "((#0.0::INTEGER > #0.1::INTEGER)::BOOLEAN AND (#0.1::INTEGER <= 900::INTEGER)::BOOLEAN)",
    ];
    let packed = (x.bit_packed().expect("packs"), z.bit_packed().expect("packs"));
    for (x, z) in [(x.clone(), z.clone()), packed.clone(), (x, packed.1)] {
        let chunk = Chunk::new(vec![x, z]).expect("two columns");
        for predicate in predicates {
            let (plan, list) = projection(&format!("{predicate}::BOOLEAN AS p"));
            let prepared =
                ExpressionExecutor::new(&plan, &list, &schema).expect("the predicate resolves");
            let mut scratch = prepared.scratch();
            let flags = evaluate(&plan, list[0], &schema, &chunk).expect("the tree walk runs");
            let expected =
                Selection::from_predicate(chunk.len(), |row| is_true(&flags.value_at(row)));
            for _ in 0..40 {
                let masked =
                    prepared.evaluate_filter(&chunk, &mut scratch).expect("the filter runs");
                assert_eq!(masked, expected, "`{predicate}`");
            }
        }
    }
}

/// A predicate with no `AND` in it is not threaded and has to keep saying the same thing.
#[test]
fn a_single_comparison_filters_the_same_rows() {
    filters("(#0.0::INTEGER > 1::INTEGER)::BOOLEAN");
    filters("(#0.1::VARCHAR = 'a'::VARCHAR)::BOOLEAN");
    filters("(#0.0::INTEGER IS NOT DISTINCT FROM NULL::INTEGER)::BOOLEAN");
}

#[test]
fn a_chain_of_conjuncts_keeps_what_all_of_them_keep() {
    filters(
        "((#0.0::INTEGER > 1::INTEGER)::BOOLEAN AND (#0.0::INTEGER < 3::INTEGER)::BOOLEAN)\
         ::BOOLEAN",
    );
    filters(
        "((#0.0::INTEGER >= 1::INTEGER)::BOOLEAN AND (#0.0::INTEGER <= 3::INTEGER)::BOOLEAN \
         AND (#0.1::VARCHAR = 'a'::VARCHAR)::BOOLEAN AND (#0.0::INTEGER <> 2::INTEGER)\
         ::BOOLEAN)::BOOLEAN",
    );
}

/// An operand the caller says is settled is not run, which shows as the rows it would have
/// thrown away coming through: the answer is the other operand's alone. Settling nothing, or
/// handing over the wrong number of operands, is the plain filter.
#[test]
fn a_settled_conjunct_is_left_out_of_the_filter() {
    let (schema, chunk) = input();
    let both = "((#0.0::INTEGER > 1::INTEGER)::BOOLEAN AND (#0.0::INTEGER < 3::INTEGER)::BOOLEAN)\
                ::BOOLEAN AS p";
    let (plan, list) = projection(both);
    let prepared = ExpressionExecutor::new(&plan, &list, &schema).expect("the predicate resolves");
    assert_eq!(prepared.conjuncts(), Some(2));
    let mut scratch = prepared.scratch();
    let wanted = |predicate: &str| {
        let (plan, list) = projection(&format!("{predicate} AS p"));
        let flags = evaluate(&plan, list[0], &schema, &chunk).expect("the tree walk runs");
        Selection::from_predicate(chunk.len(), |row| is_true(&flags.value_at(row)))
    };
    let second = prepared.evaluate_settled(&chunk, &mut scratch, &[true, false]);
    assert_eq!(second.expect("the filter runs"), wanted("(#0.0::INTEGER < 3::INTEGER)::BOOLEAN"));
    let first = prepared.evaluate_settled(&chunk, &mut scratch, &[false, true]);
    assert_eq!(first.expect("the filter runs"), wanted("(#0.0::INTEGER > 1::INTEGER)::BOOLEAN"));
    let neither = prepared.evaluate_settled(&chunk, &mut scratch, &[true, true]);
    assert_eq!(neither.expect("the filter runs"), Selection::identity(chunk.len()));
    let whole = wanted(&both[..both.len() - " AS p".len()]);
    let none = prepared.evaluate_settled(&chunk, &mut scratch, &[false, false]);
    assert_eq!(none.expect("the filter runs"), whole);
    let short = prepared.evaluate_settled(&chunk, &mut scratch, &[true]);
    assert_eq!(short.expect("the filter runs"), whole, "a list that does not fit is ignored");
}

/// A conjunct that rejects every row, in front of one that would have kept some. The rows are
/// the same either way and the point of the shape is that the second conjunct never runs.
#[test]
fn a_conjunct_that_keeps_nothing_ends_the_predicate() {
    filters(
        "((#0.0::INTEGER > 9::INTEGER)::BOOLEAN AND (#0.0::INTEGER < 9::INTEGER)::BOOLEAN)\
         ::BOOLEAN",
    );
}

/// A conjunct whose operands are computed rather than read, which is the shape where the
/// comparison is threaded and the arithmetic under it is not.
#[test]
fn a_conjunct_over_a_computed_operand_keeps_the_same_rows() {
    filters(
        "((#0.0::INTEGER > 1::INTEGER)::BOOLEAN AND \
         (\"+\"(#0.0::INTEGER, 1::INTEGER)::INTEGER < 4::INTEGER)::BOOLEAN)::BOOLEAN",
    );
}

/// A conjunct that is not a comparison at all, which is the one that goes through the flag
/// kernel rather than the comparison kernel.
#[test]
fn a_conjunct_that_is_not_a_comparison_is_threaded_too() {
    filters(
        "((#0.0::INTEGER > 1::INTEGER)::BOOLEAN AND ((#0.1::VARCHAR = 'a'::VARCHAR)::BOOLEAN \
         OR (#0.0::INTEGER = 1::INTEGER)::BOOLEAN)::BOOLEAN)::BOOLEAN",
    );
    filters(
        "(((#0.1::VARCHAR = 'c'::VARCHAR)::BOOLEAN OR (#0.0::INTEGER = 3::INTEGER)::BOOLEAN)\
         ::BOOLEAN AND (#0.0::INTEGER <> 1::INTEGER)::BOOLEAN)::BOOLEAN",
    );
}

#[test]
fn a_selective_conjunct_evaluates_later_like_on_its_survivors() {
    filters(
        "((#0.0::INTEGER > 2::INTEGER)::BOOLEAN AND \
         \"~~\"(#0.1::VARCHAR, '%a%'::VARCHAR)::BOOLEAN)::BOOLEAN",
    );
    filters(
        "((#0.0::INTEGER > 2::INTEGER)::BOOLEAN AND \
         \"!~~\"(#0.1::VARCHAR, '%a%'::VARCHAR)::BOOLEAN)::BOOLEAN",
    );
}

#[test]
fn registered_builtin_like_reads_only_survivors_and_untagged_calls_stay_opaque() {
    use brew_expr::function::{FunctionDescriptor, ScalarFunction};
    use brew_functions::common::FunctionRegistry;
    use brew_logical_planner::{ConjunctionExpr, ConjunctionOp, FunctionExpr};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    #[derive(Debug)]
    struct ObservedLike {
        tag: Option<&'static str>,
        rows: Arc<AtomicUsize>,
    }
    impl ScalarFunction for ObservedLike {
        fn evaluate(
            &self,
            call: brew_expr::function::ScalarFunctionArgs<'_>,
        ) -> brew_common::Result<Vector> {
            let brew_expr::function::ScalarFunctionArgs { arguments, rows, .. } = call;
            self.rows.fetch_add(rows, Ordering::Relaxed);
            brew_functions::scalar::dispatch::call("~~", arguments, &LogicalType::Boolean, None)
        }
        fn handles_strict_nulls(&self) -> bool {
            true
        }
        fn supports_compiled_vcall(&self) -> bool {
            true
        }
        fn builtin_lowering(&self) -> Option<&str> {
            self.tag
        }
    }
    for (tag, expected_rows) in [(Some("~~"), 1), (None, 4)] {
        let (schema, chunk) = input();
        let (mut plan, list) = projection(
            "(#0.0::INTEGER > 2::INTEGER)::BOOLEAN AS keep, \
             \"~~\"(#0.1::VARCHAR, '%a%'::VARCHAR)::BOOLEAN AS pattern",
        );
        let Some(&FunctionExpr { args, .. }) = plan.expr_as::<FunctionExpr>(list[1]) else {
            panic!("a LIKE call");
        };
        let rows = Arc::new(AtomicUsize::new(0));
        let mut registry = FunctionRegistry::default();
        registry
            .register_scalar(
                FunctionDescriptor::scalar(
                    "~~",
                    vec![LogicalType::Varchar, LogicalType::Varchar],
                    LogicalType::Boolean,
                ),
                Arc::new(ObservedLike { tag, rows: rows.clone() }),
            )
            .unwrap();
        let function = registry
            .view()
            .resolve("~~", &[LogicalType::Varchar, LogicalType::Varchar])
            .unwrap()
            .unwrap();
        let name = plan.bind_function(function);
        let like = plan.add_expression(FunctionExpr { name, args }, LogicalType::Boolean);
        let children = plan.add_expr_list(&[list[0], like]);
        let root = plan.add_expression(
            ConjunctionExpr { op: ConjunctionOp::And, children },
            LogicalType::Boolean,
        );
        let prepared = ExpressionExecutor::one(&plan, root, &schema).unwrap();
        let kept = prepared.evaluate_filter(&chunk, &mut prepared.scratch()).unwrap();
        assert_eq!(kept.indices(), &[0]);
        assert_eq!(rows.load(Ordering::Relaxed), expected_rows);
    }
}

/// An `OR` at the top threads the complement: the second branch only sees the rows the first
/// one did not accept, and the rows it accepts are added to them rather than replacing them.
///
/// The input has a row where the first branch is true, one where the second is, one where both
/// are false and one where the first is null and the second is true, which is the row that says
/// whether the complement was taken over "not true" or over "false".
#[test]
fn an_or_at_the_top_threads_the_complement() {
    filters(
        "((#0.0::INTEGER > 2::INTEGER)::BOOLEAN OR (#0.1::VARCHAR = 'c'::VARCHAR)::BOOLEAN)\
         ::BOOLEAN",
    );
    filters(
        "((#0.0::INTEGER = 1::INTEGER)::BOOLEAN OR (#0.1::VARCHAR = 'a'::VARCHAR)::BOOLEAN \
         OR (#0.0::INTEGER > 2::INTEGER)::BOOLEAN)::BOOLEAN",
    );
}

/// A branch that accepts every row, in front of one that would have accepted none. The rows are
/// the same either way and the point of the shape is that the second branch never runs.
#[test]
fn a_branch_that_keeps_everything_ends_the_predicate() {
    filters(
        "((#0.0::INTEGER IS NOT DISTINCT FROM #0.0::INTEGER)::BOOLEAN OR \
         (#0.0::INTEGER > 9::INTEGER)::BOOLEAN)::BOOLEAN",
    );
}

/// The branches after one that has accepted every row really are skipped.
///
/// Every other test here says the threaded answer matches the unthreaded one, which it would
/// even if nothing were threaded at all. This one puts a division by zero behind a branch that
/// accepts everything, so the predicate raises if the second branch runs and does not if the
/// walk stopped where it was supposed to.
#[test]
fn a_branch_behind_one_that_accepted_every_row_does_not_run() {
    let (schema, chunk) = input();
    let predicate = "((#0.0::INTEGER IS NOT DISTINCT FROM #0.0::INTEGER)::BOOLEAN OR \
                     (\"//\"(#0.0::INTEGER, 0::INTEGER)::INTEGER > 0::INTEGER)::BOOLEAN)\
                     ::BOOLEAN";
    let (plan, list) = projection(&format!("{predicate} AS p"));
    let prepared = ExpressionExecutor::new(&plan, &list, &schema).expect("the predicate resolves");
    let mut scratch = prepared.scratch();
    let kept =
        prepared.evaluate_filter(&chunk, &mut scratch).expect("the second branch never runs");
    assert_eq!(kept, Selection::identity(chunk.len()));
    // And the same predicate evaluated as an expression does divide by zero, which is what says
    // the test is testing the threading rather than a predicate that happens not to raise.
    evaluate(&plan, list[0], &schema, &chunk).expect_err("the tree walk divides by zero");
}

/// The conjunct that rejects the most rows ends up in front of the one that rejects none.
///
/// The predicate is written the wrong way round on purpose. The plan order costs two passes a
/// chunk where one would do, and after a chunk of watching it the filter runs the selective one
/// first and the other one stops running at all.
#[test]
fn a_filter_learns_which_conjunct_to_run_first() {
    let (schema, chunk) = input();
    let predicate = "((#0.0::INTEGER > 0::INTEGER)::BOOLEAN AND (#0.0::INTEGER > 9::INTEGER)\
                     ::BOOLEAN)::BOOLEAN";
    let (plan, list) = projection(&format!("{predicate} AS p"));
    let prepared = ExpressionExecutor::new(&plan, &list, &schema).expect("the predicate resolves");
    let mut scratch = prepared.scratch();
    let root = prepared.root_step();
    assert_eq!(scratch.order(root), None, "nothing has run yet");
    let kept = prepared.evaluate_filter(&chunk, &mut scratch).expect("the filter runs");
    assert!(kept.is_empty());
    assert_eq!(scratch.order(root), Some(&[1, 0][..]), "the second conjunct rejects the most");
    // And it stays there, because the conjunct that now runs first empties the selection and
    // the one behind it keeps the history it already had rather than losing it.
    let kept = prepared.evaluate_filter(&chunk, &mut scratch).expect("the filter runs again");
    assert!(kept.is_empty());
    assert_eq!(scratch.order(root), Some(&[1, 0][..]));
}

/// Whatever order it settles on, the rows are the rows.
///
/// Run for longer than the window is wide, because an order that changes halfway through a scan
/// is the shape where a walk that got the subtree bookkeeping wrong would start reading the
/// wrong steps, and the first chunk would not show it.
#[test]
fn reordering_never_changes_which_rows_survive() {
    let (schema, chunk) = input();
    let predicate = "((#0.0::INTEGER >= 1::INTEGER)::BOOLEAN AND \
                     (\"+\"(#0.0::INTEGER, 1::INTEGER)::INTEGER < 4::INTEGER)::BOOLEAN AND \
                     (#0.1::VARCHAR = 'a'::VARCHAR)::BOOLEAN)::BOOLEAN";
    let (plan, list) = projection(&format!("{predicate} AS p"));
    let prepared = ExpressionExecutor::new(&plan, &list, &schema).expect("the predicate resolves");
    let mut scratch = prepared.scratch();
    let flags = evaluate(&plan, list[0], &schema, &chunk).expect("the tree walk runs");
    let expected = Selection::from_predicate(chunk.len(), |row| is_true(&flags.value_at(row)));
    for round in 0..40 {
        let kept = prepared.evaluate_filter(&chunk, &mut scratch).expect("the filter runs");
        assert_eq!(kept, expected, "round {round}");
    }
}

/// A nested connective is threaded rather than evaluated into flags.
///
/// The inner `AND` keeps nothing, so its second conjunct is never reached and the division by
/// zero in it never happens. Evaluating the branch as an expression and narrowing the flags
/// afterwards, which is what an operand that is not a connective still does, would have run it.
#[test]
fn a_nested_connective_stops_where_the_outer_one_would() {
    let (schema, chunk) = input();
    let predicate = "((#0.0::INTEGER > 9::INTEGER)::BOOLEAN OR ((#0.0::INTEGER > 9::INTEGER)\
                     ::BOOLEAN AND (\"//\"(#0.0::INTEGER, 0::INTEGER)::INTEGER > 0::INTEGER)\
                     ::BOOLEAN)::BOOLEAN)::BOOLEAN";
    let (plan, list) = projection(&format!("{predicate} AS p"));
    let prepared = ExpressionExecutor::new(&plan, &list, &schema).expect("the predicate resolves");
    let mut scratch = prepared.scratch();
    let kept = prepared.evaluate_filter(&chunk, &mut scratch).expect("the division never happens");
    assert!(kept.is_empty());
    evaluate(&plan, list[0], &schema, &chunk).expect_err("the tree walk divides by zero");
}

/// A branch that is not a comparison, which is the one that goes through the flag kernel.
#[test]
fn an_or_branch_that_is_not_a_comparison_is_threaded_too() {
    filters(
        "((#0.0::INTEGER > 2::INTEGER)::BOOLEAN OR \
         \"~~\"(#0.1::VARCHAR, 'a%'::VARCHAR)::BOOLEAN)::BOOLEAN",
    );
    filters(
        "(\"~~\"(#0.1::VARCHAR, 'c%'::VARCHAR)::BOOLEAN OR (#0.0::INTEGER = 1::INTEGER)\
         ::BOOLEAN)::BOOLEAN",
    );
}

/// A connective inside a connective, which recurses rather than falling back to flags.
///
/// Both nestings, because the two carry opposite things: an `AND` under an `OR` starts from the
/// rows no branch has accepted, and an `OR` under an `AND` starts from the rows every conjunct
/// has kept, and getting either one backwards is a wrong set of rows.
#[test]
fn a_connective_inside_a_connective_threads_both_ways() {
    filters(
        "(((#0.0::INTEGER >= 2::INTEGER)::BOOLEAN AND (#0.1::VARCHAR = 'a'::VARCHAR)::BOOLEAN)\
         ::BOOLEAN OR ((#0.0::INTEGER < 2::INTEGER)::BOOLEAN AND (#0.1::VARCHAR <> 'c'\
         ::VARCHAR)::BOOLEAN)::BOOLEAN)::BOOLEAN",
    );
    filters(
        "(((#0.1::VARCHAR = 'c'::VARCHAR)::BOOLEAN OR (#0.0::INTEGER = 3::INTEGER)::BOOLEAN)\
         ::BOOLEAN AND ((#0.0::INTEGER <> 1::INTEGER)::BOOLEAN OR (#0.1::VARCHAR = 'a'\
         ::VARCHAR)::BOOLEAN)::BOOLEAN)::BOOLEAN",
    );
    // Three deep, since two levels is where an off by one in the subtree bookkeeping can still
    // be hidden by the ranges lining up.
    filters(
        "((#0.0::INTEGER > 9::INTEGER)::BOOLEAN OR ((#0.0::INTEGER >= 1::INTEGER)::BOOLEAN \
         AND ((#0.1::VARCHAR = 'a'::VARCHAR)::BOOLEAN OR (#0.0::INTEGER = 1::INTEGER)\
         ::BOOLEAN)::BOOLEAN)::BOOLEAN)::BOOLEAN",
    );
}

/// A predicate where one side is null and the other is true, in both orders. `OR` is true there
/// and a complement taken over the rows a branch rejected rather than the rows it accepted
/// would drop the row, which is the one way this can be wrong and is not a wrong vector but a
/// missing row.
#[test]
fn a_null_branch_beside_a_true_one_keeps_the_row() {
    filters(
        "((#0.0::INTEGER > 2::INTEGER)::BOOLEAN OR (#0.1::VARCHAR = 'c'::VARCHAR)::BOOLEAN \
         OR (#0.0::INTEGER IS NOT DISTINCT FROM NULL::INTEGER)::BOOLEAN)::BOOLEAN",
    );
    filters(
        "((#0.1::VARCHAR > 'b'::VARCHAR)::BOOLEAN OR (#0.0::INTEGER = 1::INTEGER)::BOOLEAN)\
         ::BOOLEAN",
    );
}

/// A filter over a chunk that has already been narrowed, which is what a second filter in a
/// pipeline sees and is the form pair the threaded kernels have to handle rather than fall
/// through on.
#[test]
fn a_filter_over_a_selected_chunk_keeps_the_same_rows() {
    let (schema, chunk) = input();
    let predicate = "((#0.0::INTEGER >= 1::INTEGER)::BOOLEAN AND \
                     (#0.1::VARCHAR = 'a'::VARCHAR)::BOOLEAN)::BOOLEAN";
    let (plan, list) = projection(&format!("{predicate} AS p"));
    let prepared = ExpressionExecutor::new(&plan, &list, &schema).expect("the predicate resolves");
    let mut scratch = prepared.scratch();
    let selected = Selection::from_predicate(chunk.len(), |row| row == 0 || row == 3);
    let narrowed = chunk.select(&selected).expect("two of the four rows");
    let threaded = prepared.evaluate_filter(&narrowed, &mut scratch).expect("the filter runs");
    let flags = evaluate(&plan, list[0], &schema, &narrowed).expect("the tree walk runs");
    let expected = Selection::from_predicate(narrowed.len(), |row| is_true(&flags.value_at(row)));
    assert_eq!(threaded, expected);
}

/// Preparing is per pipeline and evaluating is per chunk, so the scratch has to survive being
/// used again and give the same answer the second time.
#[test]
fn a_scratch_used_twice_gives_the_same_answer_twice() {
    let (schema, chunk) = input();
    let (plan, list) = projection("\"+\"(#0.0::INTEGER, 1::INTEGER)::INTEGER AS a");
    let prepared = ExpressionExecutor::new(&plan, &list, &schema).expect("the expressions resolve");
    let mut scratch = prepared.scratch();
    let mut once = Vec::new();
    prepared.evaluate(&chunk, &mut scratch, &mut once).expect("the first chunk runs");
    let mut twice = Vec::new();
    prepared.evaluate(&chunk, &mut scratch, &mut twice).expect("the second chunk runs");
    assert_eq!(once, twice);
}

#[test]
fn taking_the_chunk_answers_what_borrowing_it_does() {
    let (schema, chunk) = input();
    let (plan, list) = projection(
        "#0.0::INTEGER AS a, \"+\"(#0.0::INTEGER, 1::INTEGER)::INTEGER AS b, #0.0::INTEGER AS c",
    );
    let prepared = ExpressionExecutor::new(&plan, &list, &schema).expect("the expressions resolve");
    let mut scratch = prepared.scratch();
    let mut borrowed = Vec::new();
    prepared.evaluate(&chunk, &mut scratch, &mut borrowed).expect("the borrowed chunk runs");
    let mut taken = Vec::new();
    prepared.evaluate_taking(chunk, &mut scratch, &mut taken).expect("the taken chunk runs");
    assert_eq!(borrowed, taken);
}

#[test]
fn a_shared_computed_root_is_compiled_once() {
    let (schema, chunk) = input();
    let (plan, list) = projection("\"+\"(#0.0::INTEGER, 1::INTEGER)::INTEGER AS a");
    let prepared = ExpressionExecutor::shared(&plan, &[list[0], list[0]], &schema)
        .expect("the shared expression resolves");
    assert_eq!(prepared.step_count(), 3);
    let mut scratch = prepared.scratch();
    let mut answers = Vec::new();
    prepared.evaluate(&chunk, &mut scratch, &mut answers).expect("both roots are returned");
    assert_eq!(answers[0], answers[1]);
}

/// A chunk shorter than the last one, because a scan's final chunk is that and a constant
/// materialized to the wrong length would be an out of range read rather than a wrong answer.
#[test]
fn a_shorter_chunk_after_a_longer_one_is_evaluated_at_its_own_length() {
    let (schema, chunk) = input();
    let (plan, list) = projection("7::INTEGER AS a");
    let prepared = ExpressionExecutor::new(&plan, &list, &schema).expect("the expressions resolve");
    let mut scratch = prepared.scratch();
    let mut full = Vec::new();
    prepared.evaluate(&chunk, &mut scratch, &mut full).expect("the full chunk runs");
    assert_eq!(full[0].len(), 4);
    let short = chunk
        .clone()
        .select(&{
            let mut selection = Selection::with_capacity(2);
            selection.push(0);
            selection.push(2);
            selection
        })
        .expect("two of the four rows");
    let mut cut = Vec::new();
    prepared.evaluate(&short, &mut scratch, &mut cut).expect("the short chunk runs");
    assert_eq!(cut[0].len(), 2);
}

/// An aggregate is not an expression and saying so when the pipeline is built is better than
/// saying it on the first chunk.
#[test]
fn an_aggregate_is_refused_when_it_is_prepared() {
    let (schema, _) = input();
    let text = "Aggregate #1 groups=[] aggregates=[sum(#0.0::INTEGER)::HUGEINT]\n  \
                TableScan memory.main.t AS t #0 [x::INTEGER, s::VARCHAR]";
    let plan = Plan::parse(text).expect("a well formed plan");
    let Some(logical::Aggregate { aggregates, .. }) =
        (plan.node(plan.root())).downcast_ref::<logical::Aggregate>().copied()
    else {
        panic!("the root of that text is an aggregate");
    };
    let list = plan.expr_list(aggregates).to_vec();
    let error = ExpressionExecutor::new(&plan, &list, &schema).expect_err("sum is not a scalar");
    assert!(error.message().contains("sum"), "{error}");
}

/// How many of an expression's function steps worked something out when it was prepared, and
/// whether the answer it gives is still the tree walk's answer.
///
/// The count is the point of the assertion, because an answer that moved would be a bug. The
/// agreement is what says the answer did not move.
fn prepares(expr: &str, lifted: usize) {
    let (schema, _) = input();
    let projected = format!("{expr} AS a");
    let (plan, list) = projection(&projected);
    let prepared = ExpressionExecutor::new(&plan, &list, &schema).expect("the expression resolves");
    assert_eq!(prepared.hoisted(), lifted, "`{expr}`");
    agrees(&projected);
}

/// A pattern the user wrote is compiled where the plan is, which is once.
#[test]
fn a_literal_pattern_is_compiled_when_the_pipeline_is_built() {
    prepares("\"~~\"(#0.1::VARCHAR, 'a%'::VARCHAR)::BOOLEAN", 1);
    prepares("\"~~*\"(#0.1::VARCHAR, '%A%'::VARCHAR)::BOOLEAN", 1);
}

/// A regular expression, which is the one where the compiling is worth real time.
///
/// ClickBench query 29 runs one pattern over a hundred million rows, which is a hundred thousand
/// chunks, and before this each of those hundred thousand compiled the pattern again.
#[test]
fn a_regular_expression_is_compiled_when_the_pipeline_is_built() {
    prepares("\"regexp_matches\"(#0.1::VARCHAR, '^a'::VARCHAR)::BOOLEAN", 1);
    prepares("\"regexp_replace\"(#0.1::VARCHAR, 'a'::VARCHAR, 'b'::VARCHAR)::VARCHAR", 1);
}

/// A pattern that is not a literal, which is legal SQL and is decided per chunk as it was.
#[test]
fn a_pattern_that_is_not_a_literal_is_left_to_the_chunk() {
    prepares("\"~~\"(#0.1::VARCHAR, #0.1::VARCHAR)::BOOLEAN", 0);
}

/// A function with nothing to work out, which is almost all of them.
#[test]
fn a_function_with_no_prepare_step_prepares_nothing() {
    prepares("\"upper\"(#0.1::VARCHAR)::VARCHAR", 0);
}

/// How many of an expression's steps are a folded `IN`, and whether the answer still agrees.
fn folds(expr: &str, sets: usize) {
    let (schema, _) = input();
    let projected = format!("{expr} AS a");
    let (plan, list) = projection(&projected);
    let prepared = ExpressionExecutor::new(&plan, &list, &schema).expect("the expression resolves");
    assert_eq!(prepared.sets(), sets, "`{expr}`");
    agrees(&projected);
}

/// What the binder writes for `x IN (1, 3)`, folded back into one lookup.
///
/// The test goes through the plan's text, where the three mentions of the column are three
/// expressions rather than one, which is the case `same` exists for. A plan the binder built has
/// one mention and takes the first line of it.
#[test]
fn an_in_list_becomes_one_lookup() {
    folds(
        "((#0.0::INTEGER = 1::INTEGER)::BOOLEAN OR (#0.0::INTEGER = 3::INTEGER)::BOOLEAN)\
         ::BOOLEAN",
        1,
    );
    folds(
        "((#0.1::VARCHAR = 'a'::VARCHAR)::BOOLEAN OR (#0.1::VARCHAR = 'z'::VARCHAR)::BOOLEAN)\
         ::BOOLEAN",
        1,
    );
}

/// `NOT IN`, which the binder writes as an `AND` of inequalities and which reads the same
/// lookup the other way round.
#[test]
fn a_not_in_list_becomes_the_same_lookup() {
    folds(
        "((#0.0::INTEGER <> 1::INTEGER)::BOOLEAN AND (#0.0::INTEGER <> 3::INTEGER)::BOOLEAN)\
         ::BOOLEAN",
        1,
    );
}

/// A list with a null in it, which is the rule that makes an `IN` not a set lookup.
///
/// A row that is not in the list is null rather than false, because it might have equalled the
/// value the null stands for. `agrees` is what says the fold kept that, since the `OR` of
/// comparisons it is checked against gets it from three valued logic for free.
#[test]
fn a_list_with_a_null_in_it_folds_and_keeps_the_null_rule() {
    folds(
        "((#0.0::INTEGER = 1::INTEGER)::BOOLEAN OR (#0.0::INTEGER = NULL::INTEGER)::BOOLEAN \
         OR (#0.0::INTEGER = 3::INTEGER)::BOOLEAN)::BOOLEAN",
        1,
    );
    folds(
        "((#0.0::INTEGER <> 1::INTEGER)::BOOLEAN AND (#0.0::INTEGER <> NULL::INTEGER)\
         ::BOOLEAN AND (#0.0::INTEGER <> 3::INTEGER)::BOOLEAN)::BOOLEAN",
        1,
    );
}

/// The connectives that are not an `IN`, each for its own reason.
#[test]
fn a_connective_that_is_not_an_in_list_is_left_alone() {
    // Two different columns.
    folds(
        "((#0.0::INTEGER = 1::INTEGER)::BOOLEAN OR (#0.1::VARCHAR = 'a'::VARCHAR)::BOOLEAN)\
         ::BOOLEAN",
        0,
    );
    // One equality and one of something else.
    folds(
        "((#0.0::INTEGER = 1::INTEGER)::BOOLEAN OR (#0.0::INTEGER > 3::INTEGER)::BOOLEAN)\
         ::BOOLEAN",
        0,
    );
    // The right hand side is a column rather than a literal.
    folds(
        "((#0.0::INTEGER = 1::INTEGER)::BOOLEAN OR (#0.0::INTEGER = #0.0::INTEGER)::BOOLEAN)\
         ::BOOLEAN",
        0,
    );
    // An `AND` of equalities is not a `NOT IN`, it is a predicate that is false unless the two
    // literals are the same. Folding it as one would answer true where it answers false.
    folds(
        "((#0.0::INTEGER = 1::INTEGER)::BOOLEAN AND (#0.0::INTEGER = 3::INTEGER)::BOOLEAN)\
         ::BOOLEAN",
        0,
    );
}

/// The same thing in a filter, which is the shape it is written in.
#[test]
fn an_in_list_filters_the_same_rows() {
    filters(
        "((#0.0::INTEGER = 1::INTEGER)::BOOLEAN OR (#0.0::INTEGER = 3::INTEGER)::BOOLEAN)\
         ::BOOLEAN",
    );
    filters(
        "((#0.0::INTEGER <> 1::INTEGER)::BOOLEAN AND (#0.0::INTEGER <> 3::INTEGER)::BOOLEAN)\
         ::BOOLEAN",
    );
    // Inside a larger predicate, where the fold is one operand of the connective above it.
    filters(
        "(((#0.0::INTEGER = 1::INTEGER)::BOOLEAN OR (#0.0::INTEGER = 3::INTEGER)::BOOLEAN)\
         ::BOOLEAN AND (#0.1::VARCHAR = 'a'::VARCHAR)::BOOLEAN)::BOOLEAN",
    );
}

/// The literal side of a comparison is turned into a column when the pipeline is built.
#[test]
fn a_comparison_against_a_literal_builds_it_once() {
    let (schema, _) = input();
    for (expr, built) in [
        ("(#0.1::VARCHAR = 'a'::VARCHAR)::BOOLEAN AS p", 1),
        ("(#0.0::INTEGER > 1::INTEGER)::BOOLEAN AS p", 1),
        // The literal on the left, which is the same comparison written the other way round.
        ("(1::INTEGER < #0.0::INTEGER)::BOOLEAN AS p", 1),
        // Two columns, which has no literal side to build.
        ("(#0.0::INTEGER = #0.0::INTEGER)::BOOLEAN AS p", 0),
        // Two literals, which the kernel answers once for the whole vector without reading a
        // column, so building one would be work that nothing reads.
        ("(1::INTEGER = 2::INTEGER)::BOOLEAN AS p", 0),
    ] {
        let (plan, list) = projection(expr);
        let prepared =
            ExpressionExecutor::new(&plan, &list, &schema).expect("the expression resolves");
        assert_eq!(prepared.literals_built(), built, "`{expr}`");
        agrees(expr);
    }
}

/// A pattern that does not compile still fails where the query said it does.
///
/// Preparing is not allowed to move an error earlier. Compiling at build time and reporting
/// there would raise before a row had been read, and under a `CASE` arm it would raise on a
/// query whose rows never reach the call at all.
#[test]
fn a_pattern_that_does_not_compile_fails_on_the_chunk_and_not_before() {
    let (schema, chunk) = input();
    let (plan, list) = projection("\"regexp_matches\"(#0.1::VARCHAR, 'a('::VARCHAR)::BOOLEAN AS a");
    let prepared =
        ExpressionExecutor::new(&plan, &list, &schema).expect("preparing does not compile it");
    assert_eq!(prepared.hoisted(), 0);
    let mut scratch = prepared.scratch();
    let mut out = Vec::new();
    prepared.evaluate(&chunk, &mut scratch, &mut out).expect_err("the chunk raises");
}
