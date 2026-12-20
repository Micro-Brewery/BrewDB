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
    first_held: Option<u64>,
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
        if seen.calls == 1 {
            seen.first_held = Some(seen.held_at_delivery);
        }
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
    execute_with_memory(
        db,
        text,
        compiled.then_some(Tier::Auto),
        action,
        threads,
        Memory::unlimited(),
    )
}

fn execute_with_memory(
    db: &DatabaseState,
    text: &str,
    tier: Option<Tier>,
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
    let result = if let Some(tier) = tier {
        let host = brew_physical_planner::scan_driver(&plan, &db);
        let query = brew_engine::compile_plan(
            &plan,
            Some(&host),
            &cancel,
            Options { tier, ..Options::default() },
        )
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
            if matches!(tier, Tier::Direct | Tier::Clif) {
                eprintln!("{report}");
                assert!(report.native > 0 && report.fallbacks.is_empty(), "{report}");
            }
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
        "tier={tier:?} threads={threads} action={action:?} batches={} peak_batch={} peak_memory={} first_held={:?} held_at_delivery={} rows={}",
        seen.batches,
        seen.peak_rows,
        memory.peak(),
        seen.first_held,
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

// Run just the producer. Raw CompiledResult exposes the allocation
// transferred into the next stage, including unused Vec capacity.
fn retained(text: &str) -> u64 {
    let chunks = run_compiled(text, Options::default()).unwrap().chunks;
    let spare = (chunks.capacity() - chunks.len()) * size_of::<Chunk>();
    let batches = chunks.iter().map(Chunk::footprint).sum::<usize>();
    eprintln!(
        "batches={} capacity={} spare={spare} footprint={batches}",
        chunks.len(),
        chunks.capacity()
    );
    (spare + batches) as u64
}

#[test]
fn compiled_scan_reserves_batches_before_worker_merge() {
    let db = catalog();
    let text = format!("Sort [#0.0::INTEGER DESC NULLS LAST]\n  {CLEAN}");
    let batches = run_compiled(CLEAN, Options::default()).unwrap().chunks;
    let first = batches[0].footprint() as u64;
    let payload = first - size_of::<Chunk>() as u64;
    // The worker can keep one full batch, but cannot fit two even without
    // spare slots. Publishing only at finish would fail with a peak of zero.
    let budget = first + payload - 1;
    for tier in [Tier::Direct, Tier::Clif].into_iter().filter(|tier| tier.built()) {
        for threads in [1, 4] {
            let memory = Memory::with_limit(budget);
            let (seen, result) = execute_with_memory(
                &db,
                &text,
                Some(tier),
                Action::Consume,
                threads,
                memory.clone(),
            );
            assert_eq!(result.unwrap_err().code(), ErrorCode::OutOfMemory);
            assert_eq!((seen.calls, seen.finishes), (0, 0));
            assert!((first..=budget).contains(&memory.peak()));
            if threads == 1 {
                assert!(memory.peak() < 2 * payload);
            }

            let memory = Memory::unlimited();
            let (seen, result) =
                execute_with_memory(&db, &text, Some(tier), Action::Stop, threads, memory.clone());
            result.unwrap();
            assert_eq!(seen.calls, 1);
            // Merging can leave spare slots. Only the published allocation
            // survives alongside the sort indices at the first callback.
            let held = seen.held_at_delivery - 40_000 * 12;
            let occupied = batches.iter().map(Chunk::footprint).sum::<usize>() as u64;
            assert!((occupied..=occupied + 3 * size_of::<Chunk>() as u64).contains(&held));
            assert_eq!(memory.peak(), held + 40_000 * 29);
        }
    }
}

#[test]
fn compiled_sort_keeps_owned_input_through_delivery() {
    let db = catalog();
    let input = "Values #0 [k::INTEGER, s::VARCHAR] rows=[[1::INTEGER, 'a long string stored outside the header'::VARCHAR]]";
    let text = format!("Sort [#0.0::INTEGER DESC NULLS LAST]\n  {input}");
    let bytes = retained(input);
    for tier in [Tier::Interp, Tier::Direct, Tier::Clif].into_iter().filter(|tier| tier.built()) {
        for budget in [0, bytes - 1, bytes + 20, bytes + 21] {
            let memory = Memory::with_limit(budget);
            let (seen, result) = execute_with_memory(
                &db,
                if budget == 0 { input } else { &text },
                Some(tier),
                Action::Consume,
                1,
                memory.clone(),
            );
            if budget != 0 && budget < bytes + 21 {
                assert_eq!(result.unwrap_err().code(), ErrorCode::OutOfMemory);
                assert_eq!((seen.calls, seen.finishes), (0, 0));
                assert_eq!(memory.peak(), if budget < bytes { 0 } else { bytes + 17 });
            } else {
                result.unwrap();
                assert_eq!(memory.peak(), budget);
                assert_eq!(seen.held_at_delivery, if budget == 0 { 0 } else { bytes + 4 });
                assert_eq!(
                    seen.rows,
                    [vec![
                        Value::Integer(1),
                        Value::Varchar("a long string stored outside the header".into())
                    ]]
                );
            }
        }
    }
}

#[test]
fn compiled_sort_reserves_rebuilt_batches_while_borrowing_input() {
    let db = catalog();
    let input = "Values #0 [k::INTEGER, s::VARCHAR] rows=[[1::INTEGER, 'a long string stored outside the header'::VARCHAR]]";
    let sort = format!("Sort [#0.0::INTEGER DESC NULLS LAST]\n  {input}");
    let text = format!(
        "Project #1 [\"+\"(#0.0::INTEGER, 1::INTEGER)::INTEGER AS y]\n  {}",
        sort.replace('\n', "\n  ")
    );
    let sorted = retained(&sort);
    // The comparisons are over, but the input and permutation still live
    // while the reconstructed batch is kept for the next pipeline.
    let peak = retained(input) + 4 + sorted;
    for budget in [peak - 1, peak] {
        let memory = Memory::with_limit(budget);
        let (seen, result) =
            execute_with_memory(&db, &text, Some(Tier::Auto), Action::Consume, 1, memory.clone());
        if budget < peak {
            assert_eq!(result.unwrap_err().code(), ErrorCode::OutOfMemory);
            assert_eq!(seen.calls, 0);
        } else {
            result.unwrap();
            assert_eq!(memory.peak(), peak);
            assert_eq!(seen.first_held, Some(sorted));
            assert_eq!(seen.rows, [vec![Value::Integer(2)]]);
        }
    }
}

#[test]
fn compiled_limit_transfers_owned_input_only_when_retained() {
    let db = catalog();
    let input = "Values #0 [k::INTEGER] rows=[[3::INTEGER], [1::INTEGER]]";
    let limit = format!("Limit 1 offset 1\n  {input}");
    let project = format!(
        "Project #1 [\"+\"(#0.0::INTEGER, 1::INTEGER)::INTEGER AS y]\n  Limit 1 offset 1\n    {input}"
    );
    let bytes = retained(&limit);
    assert!(bytes > retained(input), "selection keeps its input and adds codes");
    let (seen, result) = execute_with_memory(
        &db,
        &limit,
        Some(Tier::Auto),
        Action::Consume,
        1,
        Memory::with_limit(0),
    );
    result.unwrap();
    assert_eq!(seen.rows, [vec![Value::Integer(1)]]);
    assert_eq!(seen.first_held, Some(0));
    for budget in [bytes - 1, bytes] {
        let memory = Memory::with_limit(budget);
        let (seen, result) = execute_with_memory(
            &db,
            &project,
            Some(Tier::Auto),
            Action::Consume,
            1,
            memory.clone(),
        );
        if budget < bytes {
            assert_eq!(result.unwrap_err().code(), ErrorCode::OutOfMemory);
            assert_eq!(seen.calls, 0);
        } else {
            result.unwrap();
            assert_eq!(memory.peak(), bytes);
            assert_eq!(seen.first_held, Some(bytes));
            assert_eq!(seen.rows, [vec![Value::Integer(2)]]);
        }
    }
}

#[test]
fn compiled_result_retains_only_the_final_flat_batches() {
    let db = &catalog();
    let text = "Values #0 [k::INTEGER] rows=[[3::INTEGER], [1::INTEGER]]";
    let plan = Plan::parse(&format!("Sort [#0.0::INTEGER ASC NULLS LAST]\n  {text}")).unwrap();
    let host = brew_physical_planner::scan_driver(&plan, &db);
    let cancel = Cancel::new();
    let memory = Memory::with_limit(retained(text) + 2 * 21);
    let under = Under {
        execution: Execution {
            query_id: 1,
            cancel: &cancel,
            budget: Budget { memory: &memory, pool: &Pool::new(1) },
            session: &Session::new(),
        },
        host: &host,
        seams: &Settings::new(),
    };
    for _ in 0..2 {
        let query =
            brew_engine::compile_plan(&plan, Some(&host), &cancel, Options::default()).unwrap();
        let mut metrics = brew_common::metrics::Document::new("");
        let result = query.execute(under, &mut metrics, |_| {}).unwrap();
        let (_, _, chunks, held) = result.into_parts();
        assert_eq!(rows(&chunks), [vec![Value::Integer(1)], vec![Value::Integer(3)]]);
        assert_eq!(held.bytes(), chunks[0].footprint() as u64);
        assert_eq!(memory.used(), held.bytes());
        assert_eq!(Some(memory.peak()), memory.limit());
        eprintln!("materialized peak={} result={}", memory.peak(), memory.used());
        drop((chunks, held));
        assert_eq!(memory.used(), 0);
    }
}

#[test]
fn compiled_stage_source_releases_payload_after_each_push() {
    let db = catalog();
    let sort = format!("Sort [#0.0::INTEGER DESC NULLS LAST]\n  {CLEAN}");
    let text = format!(
        "Project #1 [\"+\"(#0.0::INTEGER, 1::INTEGER)::INTEGER AS y]\n  {}",
        sort.replace('\n', "\n  ")
    );
    let batches = run_compiled(&sort, Options::default()).unwrap().chunks;
    let slots = (batches.capacity() * size_of::<Chunk>()) as u64;
    let payload = |chunk: &Chunk| (chunk.footprint() - size_of::<Chunk>()) as u64;
    let first = slots + batches.iter().map(payload).sum::<u64>();
    let last = slots + payload(batches.last().unwrap());
    assert!(first > last);
    let memory = Memory::unlimited();
    for action in [Action::Fail(2), Action::Cancel, Action::Consume] {
        let (seen, result) =
            execute_with_memory(&db, &text, Some(Tier::Auto), action, 1, memory.clone());
        assert_eq!(seen.first_held, Some(first));
        match action {
            Action::Fail(2) => {
                assert!(result.unwrap_err().message().contains("delivery failure"));
                assert_eq!(seen.held_at_delivery, first - payload(&batches[0]));
                assert_eq!((seen.calls, seen.finishes), (2, 0));
            }
            Action::Cancel => {
                assert_eq!(result.unwrap_err().code(), ErrorCode::Interrupt);
                assert_eq!((seen.calls, seen.finishes), (1, 0));
            }
            _ => {
                result.unwrap();
                assert_eq!(seen.held_at_delivery, last);
                assert!(
                    seen.rows
                        .iter()
                        .map(Vec::as_slice)
                        .eq((1..=40_000).rev().map(|i| [Value::Integer(i)]))
                );
            }
        }
    }
}

#[test]
fn compiled_sort_releases_scratch_on_delivery_errors() {
    let db = catalog();
    let text = format!("Sort [#0.0::INTEGER DESC NULLS LAST]\n  {CLEAN}");
    let input = retained(CLEAN);
    // Position, validity, signed key and permutation, in allocation order.
    for (before, bytes_per_row) in [(0, 8), (8, 9), (9, 25), (25, 29)] {
        let memory = Memory::with_limit(input + 40_000 * bytes_per_row - 1);
        let (seen, result) =
            execute_with_memory(&db, &text, Some(Tier::Auto), Action::Consume, 1, memory.clone());
        // Five pushes leave three spare worker slots until fold compacts them.
        let worker = input + 3 * size_of::<Chunk>() as u64;
        assert_eq!(memory.peak(), worker.max(input + 40_000 * before));
        assert_eq!(result.unwrap_err().code(), ErrorCode::OutOfMemory);
        assert_eq!((seen.calls, seen.finishes), (0, 0));
    }
    let memory = Memory::with_limit(input + 40_000 * 29);
    for action in [Action::Fail(2), Action::Cancel, Action::Consume, Action::Consume] {
        memory.forget_peak();
        let (seen, result) =
            execute_with_memory(&db, &text, Some(Tier::Auto), action, 1, memory.clone());
        // The input, positions and permutation survive through delivery.
        assert_eq!(memory.peak(), input + 40_000 * 29);
        assert_eq!(seen.held_at_delivery, input + 40_000 * 12);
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
    let input = retained(text.split_once('\n').unwrap().1.trim());
    // Comparison borrows the mask and keys. Only the permutation needs space.
    let peak = input + 5 * 4;
    let memory = Memory::with_limit(peak - 1);
    let (seen, result) =
        execute_with_memory(&db, text, Some(Tier::Auto), Action::Consume, 1, memory.clone());
    assert_eq!(result.unwrap_err().code(), ErrorCode::OutOfMemory);
    assert_eq!(memory.peak(), input);
    assert_eq!(seen.calls, 0);

    let memory = Memory::with_limit(peak);
    for action in [Action::Cancel, Action::Consume] {
        memory.forget_peak();
        let (seen, result) =
            execute_with_memory(&db, text, Some(Tier::Auto), action, 1, memory.clone());
        assert_eq!(memory.peak(), peak);
        assert_eq!(seen.held_at_delivery, input + 5 * 4);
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
fn compiled_top_n_borrows_long_keys_and_their_null_mask() {
    let db = catalog();
    let a = "a common prefix longer than a string header A";
    let b = "a common prefix longer than a string header B";
    let input = format!(
        "Values #0 [k::VARCHAR, id::INTEGER] rows=[[NULL::VARCHAR, 0::INTEGER], \
         ['{b}'::VARCHAR, 1::INTEGER], ['{a}'::VARCHAR, 3::INTEGER], \
         ['{a}'::VARCHAR, 2::INTEGER], [NULL::VARCHAR, 4::INTEGER]]"
    );
    let text = format!("TopN 3 offset 1 [#0.0::VARCHAR ASC NULLS FIRST]\n  {input}");
    let peak = retained(&input) + 5 * 4;
    for tier in [Tier::Direct, Tier::Clif].into_iter().filter(|tier| tier.built()) {
        let memory = Memory::with_limit(peak);
        let (seen, result) =
            execute_with_memory(&db, &text, Some(tier), Action::Consume, 1, memory.clone());
        result.unwrap();
        assert_eq!((memory.peak(), seen.held_at_delivery), (peak, peak));
        assert_eq!(
            seen.rows,
            [
                vec![Value::Null, Value::Integer(4)],
                vec![Value::Varchar(a.into()), Value::Integer(3)],
                vec![Value::Varchar(a.into()), Value::Integer(2)],
            ]
        );
    }
}

#[test]
fn compiled_group_top_n_reserves_even_before_the_final_sort() {
    let db = catalog();
    let text = format!(
        "TopN 3 offset 1 [#1.0::INTEGER DESC NULLS LAST]\n  Aggregate #1 groups=[#0.0::INTEGER] aggregates=[count_star()::BIGINT]\n    {CLEAN}"
    );
    // A larger cut must still reserve its permutation before it can emit.
    let large = text.replace("3 offset 1", "1023 offset 1");
    let memory = Memory::with_limit(32 * 1024);
    let (seen, result) =
        execute_with_memory(&db, &large, Some(Tier::Auto), Action::Consume, 1, memory.clone());
    assert_eq!(result.unwrap_err().code(), ErrorCode::OutOfMemory);
    assert_eq!(seen.calls, 0);
    // At least one batch of 1024 (INTEGER, BIGINT) rows is already live.
    assert!(memory.peak() > 1024 * (4 + 8));

    memory.forget_peak();
    let (seen, result) =
        execute_with_memory(&db, &text, Some(Tier::Auto), Action::Consume, 1, memory.clone());
    result.unwrap();
    assert!(memory.peak() > seen.held_at_delivery);
    assert_eq!(seen.rows, [39998, 39997, 39996].map(|i| vec![Value::Integer(i), Value::BigInt(1)]));
}
