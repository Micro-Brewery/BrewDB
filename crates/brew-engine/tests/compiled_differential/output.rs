//! Both engines must drive the same concrete sink, including backpressure and
//! early termination. The compiled path bypasses the engine's fallback route.

use std::sync::{Arc, Mutex};

use brew_common::seam::Settings;
use brew_pipeline::{Blocked, Budget, BufferId, Execution, Lease, Progress, Sink};

use super::*;

const CLEAN: &str = "TableScan memory.main.clean AS clean #0 [x::INTEGER]";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Action {
    Consume,
    Block,
    Fail(usize),
    Cancel,
    Stop,
    FailFinish,
}

#[derive(Debug, Default)]
struct Record {
    batches: usize,
    calls: usize,
    waits: usize,
    preparations: usize,
    combines: usize,
    finishes: usize,
    peak_rows: usize,
    held_at_delivery: u64,
    digest: u64,
    rows: Vec<Vec<Value>>,
}

#[derive(Debug)]
struct Consumer {
    action: Action,
    cancel: Cancel,
    memory: Memory,
    record: Mutex<Record>,
}

impl Sink for Consumer {
    type Local = ();

    fn local(&self) {}

    fn parallel(&self) -> bool {
        false
    }

    fn stops_early(&self) -> bool {
        true
    }

    fn prepare(&self, _: &Lease<'_>) -> Result<()> {
        self.record.lock().unwrap().preparations += 1;
        Ok(())
    }

    fn wait_ready(&self, blocked: Blocked, _: &(), cancel: &Cancel) -> Result<()> {
        assert_eq!(blocked, Blocked::Downstream(BufferId(15)));
        self.record.lock().unwrap().waits += 1;
        cancel.check()
    }

    fn sink(&self, chunk: &Chunk, (): &mut ()) -> Result<Progress> {
        if chunk.is_empty() {
            return Ok(Progress::More);
        }
        let mut seen = self.record.lock().unwrap();
        seen.calls += 1;
        seen.held_at_delivery = self.memory.used();
        if self.action == Action::Block && seen.calls == 1 {
            return Ok(Progress::Blocked(Blocked::Downstream(BufferId(15))));
        }
        if self.action == Action::Fail(seen.batches + 1) {
            return Err(Error::internal("injected delivery failure"));
        }
        seen.batches += 1;
        seen.peak_rows = seen.peak_rows.max(chunk.len());
        for i in 0..chunk.len() {
            let row: Vec<_> = chunk.row(i).collect();
            for byte in format!("{row:?}").bytes() {
                seen.digest = seen.digest.wrapping_mul(257).wrapping_add(u64::from(byte));
            }
            seen.rows.push(row);
        }
        if self.action == Action::Cancel {
            self.cancel.cancel();
        }
        Ok(if self.action == Action::Stop { Progress::Done } else { Progress::More })
    }

    fn combine(&self, (): ()) -> Result<()> {
        self.record.lock().unwrap().combines += 1;
        Ok(())
    }

    fn finalize(&self, _: &Lease<'_>) -> Result<()> {
        self.record.lock().unwrap().finishes += 1;
        if self.action == Action::FailFinish {
            return Err(Error::internal("injected finalization failure"));
        }
        Ok(())
    }
}

fn execute(
    db: &DatabaseState,
    text: &str,
    compiled: bool,
    action: Action,
    threads: usize,
) -> (Record, Result<()>) {
    execute_with_memory(db, text, compiled, action, threads, Memory::unlimited())
}

fn execute_with_memory(
    db: &DatabaseState,
    text: &str,
    compiled: bool,
    action: Action,
    threads: usize,
    memory: Memory,
) -> (Record, Result<()>) {
    let plan = Plan::parse(text).expect("a valid plan");
    let cancel = Cancel::new();
    let pool = Pool::new(threads);
    let seams = Settings::new();
    let session = Session::new();
    let consumer = Arc::new(Consumer {
        action,
        memory: memory.clone(),
        cancel: cancel.clone(),
        record: Mutex::default(),
    });
    let result = if compiled {
        let host = brew_physical_planner::scan_driver(&plan, &db);
        let query = brew_engine::compile_plan(&plan, Some(&host), &cancel, Options::default())
            .expect("this test requires actual compiled execution");
        let under = Under {
            execution: Execution {
                query_id: 1,
                cancel: &cancel,
                budget: Budget { memory: &memory, pool: &pool },
                session: &session,
            },
            seams: &seams,
            host: &host,
        };
        query.run_into(under, consumer.as_ref()).map(|(_, report)| {
            assert!(report.functions > 0 && !report.tier.is_empty(), "{report}");
        })
    } else {
        let query = brew_exec_vectorized::build_measured_into(
            &plan,
            &db,
            &cancel,
            &memory,
            &seams,
            &session,
            consumer.clone(),
        )
        .unwrap();
        assert!(query.next_chunk().unwrap_err().message().contains("no result reader"));
        query.run(&cancel, &pool)
    };
    let seen = Arc::try_unwrap(consumer).expect("sink released").record.into_inner().unwrap();
    assert_eq!(memory.used(), 0);
    assert_eq!(seen.preparations, 1);
    eprintln!(
        "compiled={compiled} threads={threads} action={action:?} batches={} peak_batch={} peak_memory={} held_at_delivery={} rows={}",
        seen.batches,
        seen.peak_rows,
        memory.peak(),
        seen.held_at_delivery,
        seen.rows.len()
    );
    (seen, result)
}

#[test]
fn shared_consumer_receives_streams_breakers_and_empty_answers() {
    let db = catalog();
    for text in [
        CLEAN.to_owned(),
        format!(
            "Project #1 [\"+\"(#0.0::INTEGER, 1::INTEGER)::INTEGER AS y]\n  Filter (#0.0::INTEGER > 3::INTEGER)::BOOLEAN\n    {CLEAN}"
        ),
        format!("Filter (#0.0::INTEGER < 0::INTEGER)::BOOLEAN\n  {CLEAN}"),
        format!(
            "Filter ((#0.0::INTEGER >= 39980::INTEGER)::BOOLEAN AND (#0.0::INTEGER <> 39992::INTEGER)::BOOLEAN)::BOOLEAN\n  {CLEAN}"
        ),
        format!("Filter (#0.0::INTEGER <> 3::INTEGER)::BOOLEAN\n  {CLEAN}"),
        format!(
            "Aggregate #1 groups=[] aggregates=[count_star()::BIGINT]\n  Filter (#0.0::INTEGER < 3::INTEGER)::BOOLEAN\n    {CLEAN}"
        ),
        format!("Limit 7 offset 2051\n  {CLEAN}"),
        format!("Limit 0 offset 0\n  {CLEAN}"),
        format!("Sort [#0.0::INTEGER DESC NULLS LAST]\n  {CLEAN}"),
        format!("TopN 17 offset 4 [#0.0::INTEGER DESC NULLS LAST]\n  {CLEAN}"),
        format!("Aggregate #1 groups=[] aggregates=[count_star()::BIGINT]\n  {CLEAN}"),
        format!("Aggregate #1 groups=[#0.0::INTEGER] aggregates=[count_star()::BIGINT]\n  {CLEAN}"),
    ] {
        let (mut reference, ok) = execute(&db, &text, false, Action::Block, 4);
        ok.unwrap();
        let (mut actual, ok) = execute(&db, &text, true, Action::Block, 4);
        ok.unwrap();
        for seen in [&reference, &actual] {
            assert_eq!((seen.combines, seen.finishes), (1, 1));
            assert_eq!(seen.waits, usize::from(!seen.rows.is_empty()));
            assert_eq!(seen.calls, seen.waits + seen.batches);
        }
        if text.contains("groups=[#") {
            for seen in [&mut reference, &mut actual] {
                seen.rows.sort_by_key(|row| match row[0] {
                    Value::Integer(key) => key,
                    _ => panic!("expected an integer key"),
                });
            }
        } else {
            assert_eq!(reference.digest, actual.digest, "{text}");
        }
        assert_eq!(reference.rows, actual.rows, "{text}");
        if text.contains("count_star") && text.contains("Filter") {
            assert_eq!(actual.rows, [vec![Value::BigInt(3)]]);
        }
        if text.contains("39992") {
            assert_eq!(actual.rows.len(), 19);
            assert!(!actual.rows.contains(&vec![Value::Integer(39992)]));
        }
        if text == CLEAN {
            assert_eq!(actual.rows.len(), 40_000);
            assert!(actual.batches > 1 && actual.peak_rows < actual.rows.len());
        }
    }
}

#[test]
fn first_output_precedes_the_last_input_and_errors_are_terminal() {
    let db = catalog();
    // The expression fails beyond row 23,647. A collecting adapter would
    // encounter that error even if its consumer only requested the first batch.
    let late_error =
        format!("Project #1 [\"+\"(#0.0::INTEGER, 2147460000::INTEGER)::INTEGER AS y]\n  {CLEAN}");
    for compiled in [false, true] {
        for threads in [1, 4] {
            let (early, ok) = execute(&db, &late_error, compiled, Action::Stop, threads);
            ok.unwrap();
            assert_eq!((early.batches, early.finishes), (1, 1));
            let (partial, error) = execute(&db, &late_error, compiled, Action::Consume, threads);
            assert!(error.is_err());
            assert!(partial.batches >= 1);
            assert_eq!(partial.finishes, 0);
            let (success, ok) = execute(&db, CLEAN, compiled, Action::Consume, threads);
            ok.unwrap();
            assert!(success.batches > 2);
            for action in
                [Action::Fail(2), Action::Fail(success.batches), Action::Cancel, Action::FailFinish]
            {
                let (seen, result) = execute(&db, CLEAN, compiled, action, threads);
                let error = result.unwrap_err();
                assert_eq!(seen.rows, success.rows[..seen.rows.len()]);
                match action {
                    Action::Fail(batch) => {
                        assert!(error.message().contains("delivery failure"));
                        assert_eq!(
                            (seen.calls, seen.batches, seen.finishes),
                            (batch, batch - 1, 0)
                        );
                    }
                    Action::Cancel => assert_eq!((seen.calls, seen.finishes), (1, 0)),
                    Action::FailFinish => {
                        assert!(error.message().contains("finalization failure"));
                        assert_eq!((seen.batches, seen.finishes), (success.batches, 1));
                    }
                    _ => unreachable!(),
                }
            }
        }
    }
}

#[test]
fn fetch_admission_keeps_file_and_retained_input_on_the_vectorized_path() {
    for (fetch, why) in [
        ("Fetch args=['items.parquet'::VARCHAR] row=#0.0::BIGINT", "file row fetch"),
        ("TableFetch memory.main.clean row=#0.0::BIGINT keep_input", "preserving input"),
        ("TableFetch memory.main.clean row=0::BIGINT", "not a column"),
    ] {
        let plan = Plan::parse(&format!(
            "{fetch} #1 [x::INTEGER]\n  TableScan memory.main.wide AS wide #0 [k::BIGINT]"
        ))
        .unwrap();
        let refusal =
            brew_engine::compile_plan(&plan, None, &Cancel::new(), Options::default()).unwrap_err();
        assert_eq!(refusal.what, "Fetch");
        assert!(refusal.why.contains(why), "{refusal}");
    }
}

#[test]
fn repeated_table_ordinals_reach_the_external_sink_in_input_order() {
    let db = catalog();
    let text = "TableFetch memory.main.clean row=#0.0::BIGINT #1 [x::INTEGER]\n  Filter (#0.0::BIGINT < 3::BIGINT)::BOOLEAN\n    TableScan memory.main.wide AS wide #0 [k::BIGINT, j::INTEGER]";
    let expected: Vec<_> =
        [0, 1, 2, 0, 1, 2].into_iter().map(|i| vec![Value::Integer(i)]).collect();
    for compiled in [false, true] {
        let (seen, ok) = execute(&db, text, compiled, Action::Block, 4);
        ok.unwrap();
        assert_eq!(seen.rows, expected);
    }
}

#[test]
fn compiled_scan_uses_the_rewritten_predicate_for_pruning_and_evaluation() {
    let db = &catalog();
    let mut plan =
        Plan::parse(&format!("Filter (#0.0::INTEGER < 0::INTEGER)::BOOLEAN\n  {CLEAN}")).unwrap();
    let replacement = plan.add_constant(Value::Boolean(true));
    let physical = brew_physical_planner::plan_physical(&plan, plan.root()).unwrap();
    let rewritten = physical
        .rewrite(&plan, &mut |node, context| node.with_new_expressions(&[replacement], context))
        .unwrap();
    let host = brew_physical_planner::scan_driver(&plan, &db);
    let cancel = Cancel::new();
    let memory = Memory::unlimited();
    let pool = Pool::new(4);
    let session = Session::new();
    let seams = Settings::new();
    for (candidate, expected) in [(&rewritten, 40_000), (&physical, 0)] {
        let query =
            compile_physical(candidate, &plan, Some(&host), &cancel, Options::default()).unwrap();
        let answer = query
            .run(Under {
                execution: Execution {
                    query_id: 1,
                    cancel: &cancel,
                    budget: Budget { memory: &memory, pool: &pool },
                    session: &session,
                },
                seams: &seams,
                host: &host,
            })
            .unwrap();
        assert_eq!(answer.chunks.iter().map(Chunk::len).sum::<usize>(), expected);
    }
}

#[test]
fn compiled_admission_refuses_external_scans_before_execution() {
    use brew_physical_planner::{Operator, PhysicalPlan, TableScan};
    use brew_storage::engine::{TableStorage, TxnContext, TxnId};
    use brew_storage::memory_engine::MemoryTableStorage;

    let plan = Plan::parse(CLEAN).expect("logical scan");
    let table = MemoryTableStorage::new(vec![Field::new("x", LogicalType::Integer)]);
    let source =
        table.create_scanner(&TxnContext::read_only(TxnId(1), 1), &Default::default()).unwrap();
    let scan = TableScan::from_scanner(source, 0).unwrap();
    let physical =
        PhysicalPlan::new(vec![Operator { logical: plan.root(), node: Arc::new(scan) }], &plan)
            .unwrap();
    let refusal = compile_physical(&physical, &plan, None, &Cancel::new(), Options::default())
        .expect_err("an external scanner requires vectorized execution");
    assert_eq!(refusal.what, "Scan");
}

#[test]
fn compiled_sort_releases_scratch_on_delivery_errors() {
    let db = catalog();
    let text = format!("Sort [#0.0::INTEGER DESC NULLS LAST]\n  {CLEAN}");
    // Position, validity, signed key and permutation, in allocation order.
    for (before, bytes_per_row) in [(0, 8), (8, 9), (9, 25), (25, 29)] {
        let memory = Memory::with_limit(40_000 * bytes_per_row - 1);
        let (seen, result) =
            execute_with_memory(&db, &text, true, Action::Consume, 1, memory.clone());
        assert_eq!(memory.peak(), 40_000 * before);
        assert_eq!(result.unwrap_err().code(), ErrorCode::OutOfMemory);
        assert_eq!((seen.calls, seen.finishes), (0, 0));
    }
    let memory = Memory::unlimited();
    for action in [Action::Fail(2), Action::Cancel, Action::Consume] {
        memory.forget_peak();
        let (seen, result) = execute_with_memory(&db, &text, true, action, 1, memory.clone());
        // Only the position and permutation remain live when the consumer runs.
        assert_eq!(memory.peak(), 40_000 * 29);
        assert_eq!(seen.held_at_delivery, 40_000 * 12);
        match action {
            Action::Fail(2) => {
                assert!(result.unwrap_err().message().contains("delivery failure"));
                assert_eq!((seen.calls, seen.batches, seen.finishes), (2, 1, 0));
            }
            Action::Cancel => {
                assert_eq!(result.unwrap_err().code(), ErrorCode::Interrupt);
                assert_eq!((seen.calls, seen.finishes), (1, 0));
            }
            _ => {
                result.unwrap();
                assert_eq!(seen.rows.len(), 40_000);
                let expected = (0..40_000).rev().map(|i| [Value::Integer(i)]);
                assert!(seen.rows.iter().map(Vec::as_slice).eq(expected));
            }
        }
    }
}

#[test]
fn compiled_top_n_slices_equal_keys_in_input_order() {
    let db = catalog();
    let input = "Values #0 [k::INTEGER, id::INTEGER] rows=[[NULL::INTEGER, 4::INTEGER], [2::INTEGER, 3::INTEGER], [NULL::INTEGER, 2::INTEGER], [2::INTEGER, 1::INTEGER], [1::INTEGER, 0::INTEGER]]";
    for (count, offset, ids) in
        [(0, 0, vec![]), (3, 1, vec![2, 3, 1]), (2, 3, vec![1, 0]), (3, 5, vec![]), (3, 6, vec![])]
    {
        let text =
            format!("TopN {count} offset {offset} [#0.0::INTEGER DESC NULLS FIRST]\n  {input}");
        let (seen, result) = execute(&db, &text, true, Action::Consume, 1);
        result.unwrap();
        assert_eq!(
            seen.rows.iter().map(|row| row[1].clone()).collect::<Vec<_>>(),
            ids.into_iter().map(Value::Integer).collect::<Vec<_>>()
        );
    }
}

#[test]
fn compiled_top_n_uses_row_indices_directly_in_one_chunk() {
    let db = catalog();
    // All five rows survive the first-key cutoff, including the ties at 2.
    let text = concat!(
        "TopN 2 offset 1 [#0.0::INTEGER DESC NULLS FIRST]\n",
        "  Values #0 [k::INTEGER, id::INTEGER] rows=[[NULL::INTEGER, 4::INTEGER], ",
        "[2::INTEGER, 3::INTEGER], [NULL::INTEGER, 2::INTEGER], ",
        "[2::INTEGER, 1::INTEGER], [2::INTEGER, 0::INTEGER]]"
    );
    // Validity, signed key, and permutation. Only the permutation is live during delivery.
    let peak = 5 * (1 + 16 + 4);
    let memory = Memory::with_limit(peak - 1);
    let (seen, result) = execute_with_memory(&db, text, true, Action::Consume, 1, memory.clone());
    assert_eq!(result.unwrap_err().code(), ErrorCode::OutOfMemory);
    assert_eq!(memory.peak(), 5 * (1 + 16));
    assert_eq!(seen.calls, 0);

    let memory = Memory::with_limit(peak);
    for action in [Action::Cancel, Action::Consume] {
        memory.forget_peak();
        let (seen, result) = execute_with_memory(&db, text, true, action, 1, memory.clone());
        assert_eq!(memory.peak(), peak);
        assert_eq!(seen.held_at_delivery, 5 * 4);
        if action == Action::Cancel {
            assert_eq!(result.unwrap_err().code(), ErrorCode::Interrupt);
            assert_eq!((seen.calls, seen.finishes), (1, 0));
        } else {
            result.unwrap();
            assert_eq!(
                seen.rows,
                [vec![Value::Null, Value::Integer(2)], vec![Value::Integer(2), Value::Integer(3)]]
            );
        }
    }
}

#[test]
fn compiled_group_top_n_reserves_even_before_the_final_sort() {
    let db = catalog();
    let text = format!(
        "TopN 3 offset 1 [#1.0::INTEGER DESC NULLS LAST]\n  Aggregate #1 groups=[#0.0::INTEGER] aggregates=[count_star()::BIGINT]\n    {CLEAN}"
    );
    // The final sort sees only four rows per chunk. A full chunk of groups
    // needs more than this budget during the local cut.
    let memory = Memory::with_limit(32 * 1024);
    let (seen, result) = execute_with_memory(&db, &text, true, Action::Consume, 1, memory);
    assert_eq!(result.unwrap_err().code(), ErrorCode::OutOfMemory);
    assert_eq!(seen.calls, 0);
    let (seen, result) = execute(&db, &text, true, Action::Consume, 1);
    result.unwrap();
    assert_eq!(seen.rows, [39998, 39997, 39996].map(|i| vec![Value::Integer(i), Value::BigInt(1)]));
}
