use super::*;
use brew_pipeline::{BufferId, root, watch_sink, watch_source};

// Opt in only at an unordered root. No inference through intervening
// operators, even those preserving the input layout.
fn force_unordered(
    plan: &Plan,
    original: &PhysicalPlan,
    key: ExprRef,
    partitions: usize,
) -> Result<Option<PhysicalPlan>> {
    let Some(distinct) = original.root().node.downcast_ref::<crate::Distinct>() else {
        return Ok(None);
    };
    if !distinct.exprs.is_empty() || distinct.output.types() != [LogicalType::BigInt] {
        return Ok(None);
    }
    let mut operators = original.operators().to_vec();
    let mut root = operators.pop().unwrap();
    let mut distinct = distinct.clone();
    let expressions = Expressions(plan);
    let ctx = OperatorContext::new(root.logical, &expressions, &operators);
    let child = ctx.input(distinct.input)?;
    let existing = child.node.downcast_ref::<HashExchange>();
    let input = existing.map_or(distinct.input, |exchange| exchange.input);
    if ctx.input(input)?.node.downcast_ref::<crate::Project>().is_none() {
        return Ok(None);
    }
    let exchange = HashExchange::bind(input, key, partitions, &ctx)?;
    if let Some(current) = existing {
        if *current != exchange {
            return Ok(None);
        }
    } else {
        distinct.input = operators.len();
        operators.push(Operator { logical: root.logical, node: Arc::new(exchange.clone()) });
    }
    distinct.partitioning = Some(exchange);
    root.node = Arc::new(distinct);
    operators.push(root);
    PhysicalPlan::new(operators, plan).map(Some)
}

fn input(keys: &[Option<i64>]) -> Result<(Plan, ExprRef, PhysicalPlan)> {
    let rows = keys
        .iter()
        .map(|k| {
            let value = k.map_or_else(|| "NULL".to_owned(), |v| v.to_string());
            format!("[{value}::BIGINT]")
        })
        .collect::<Vec<_>>()
        .join(", ");
    let mut plan = Plan::parse(&format!(
        "Distinct on=[]\n  Project #1 [#0.0::BIGINT AS k]\n    Values #0 [k::BIGINT] rows=[{rows}]"
    ))?;
    let key = column(&mut plan, 1, 0);
    let physical = plan_physical(&plan, plan.root())?;
    Ok((plan, key, physical))
}

fn run(
    plan: &Plan,
    physical: &PhysicalPlan,
    pool: &Pool,
    memory: &Memory,
) -> Result<Vec<Option<i64>>> {
    physical.admit_execution(false)?;
    let cancel = Cancel::new();
    let report = Report::new();
    let [values, project, breakers @ ..] = physical.operators() else { unreachable!() };
    let rows = values.node.downcast_ref::<crate::Values>().unwrap().rows.len;
    let metrics = report.watch(Counters::new(0, 0, "Values"));
    let prepare =
        |op, counters: &Arc<Counters>| prepare(plan, physical, op, memory, &cancel, counters);
    let mut source = prepare(values, &metrics)?.source.unwrap();
    let mut stream = prepare(project, &metrics)?.stream;
    let mut pipelines = Vec::new();
    let mut counters = Vec::new();
    for (i, op) in breakers.iter().enumerate() {
        let id = i as u32;
        let counts = report.watch(Counters::new(id + 2, id, op.node.name()));
        let states = prepare(op, &counts)?;
        assert_eq!(states.capabilities(), ExecutionCapabilities::BREAKER);
        let mut pipeline =
            Pipeline::new(PipelineId(id), source, watch_sink(states.sink.unwrap(), counts.clone()));
        if let Some(project) = stream.take() {
            pipeline = pipeline.then(project);
        } else {
            pipeline = pipeline.after(PipelineId(id - 1));
        }
        pipelines.push(pipeline);
        source = watch_source(states.source.unwrap(), counts.clone());
        counters.push(counts);
    }
    let (sink, reader) = root(BufferId(0), None);
    reader.set_memory(memory);
    let id = breakers.len() as u32;
    pipelines.push(Pipeline::new(PipelineId(id), source, Arc::new(sink)).after(PipelineId(id - 1)));
    let drivers = (0..=id).map(|i| report.driving(i)).collect::<Vec<_>>();
    Executor::new(pipelines, drivers.clone())?.run(&cancel, pool)?;
    let mut result = Vec::new();
    for chunk in reader.drain()? {
        for row in 0..chunk.len() {
            result.push(chunk.column(0)?.signed_at(row).map(|v| v as i64));
        }
    }
    result.sort_unstable();
    for ((op, counts), driver) in breakers.iter().zip(counters).zip(drivers) {
        let stats = counts.snapshot();
        assert_eq!(stats.rows_in, u64::from(rows));
        eprintln!(
            "{} width={} in={} out={} peak={}",
            op.node.name(),
            driver.instances(),
            stats.rows_in,
            stats.rows_out,
            memory.peak()
        );
        if op.node.name() == "HashExchange" {
            assert_eq!(stats.rows_in, stats.rows_out);
        } else {
            assert_eq!(stats.rows_out, result.len() as u64);
        }
    }
    Ok(result)
}

#[test]
fn sparse_distinct_matches_single_stage() -> Result<()> {
    let keys = KEYS.repeat(2 * VECTOR_SIZE / KEYS.len() + 2);
    let (plan, key, original) = input(&keys)?;
    let forced = force_unordered(&plan, &original, key, PARTITIONS)?.unwrap();
    eprintln!("{}", forced.explain());
    assert!(forced.explain().starts_with("FinalDistinct"));
    assert!(!original.explain().contains("HashExchange"));
    let mut expected = KEYS.to_vec();
    expected.sort_unstable();
    let pool = Pool::new(1);
    for threads in [1, 3, 2] {
        pool.resize(threads);
        let memory = Memory::unlimited();
        let single = run(&plan, &original, &pool, &memory)?;
        assert_eq!(single, expected);
        assert_eq!(memory.used(), 0);
        if threads == 1 {
            let tight = Memory::with_limit(memory.peak());
            let error = run(&plan, &forced, &pool, &tight).unwrap_err();
            assert_eq!(error.code(), ErrorCode::OutOfMemory);
            assert_eq!(tight.used(), 0);
            eprintln!(
                "forced limit={} error={:?} released={}",
                memory.peak(),
                error.code(),
                tight.used()
            );
        }
        let memory = Memory::unlimited();
        assert_eq!(run(&plan, &forced, &pool, &memory)?, single);
        assert_eq!(memory.used(), 0);
    }
    Ok(())
}

#[test]
fn empty_all_null_and_one_large_partition() -> Result<()> {
    let pool = Pool::new(3);
    for (keys, count) in [
        (vec![], 0),
        (vec![None; 17], 1),
        ((0..=VECTOR_SIZE as i64).map(Some).collect(), VECTOR_SIZE + 1),
    ] {
        let (plan, key, single) = input(&keys)?;
        let forced = force_unordered(&plan, &single, key, 1)?.unwrap();
        let memory = Memory::unlimited();
        let expected = run(&plan, &single, &pool, &memory)?;
        assert_eq!(expected.len(), count);
        assert_eq!(memory.used(), 0);
        let memory = Memory::unlimited();
        assert_eq!(run(&plan, &forced, &pool, &memory)?, expected);
        assert_eq!(memory.used(), 0);
    }
    Ok(())
}

#[test]
fn only_a_matching_exchange_at_a_plain_unordered_root_is_reusable() -> Result<()> {
    let (mut plan, key, single) = input(&KEYS)?;
    let forced = force_unordered(&plan, &single, key, PARTITIONS)?.unwrap();
    let reused = force_unordered(&plan, &forced, key, PARTITIONS)?.unwrap();
    let unchanged = forced.rebuild(&plan, &mut |step| step.keep())?;
    assert_eq!(forced.explain(), unchanged.explain());
    assert_eq!(forced.explain(), reused.explain());
    assert_eq!(reused.explain().matches("HashExchange").count(), 1);
    assert!(force_unordered(&plan, &forced, key, PARTITIONS + 1)?.is_none());
    // Even a different expression pointing at the same slot needs a fresh proof.
    let other = column(&mut plan, 1, 0);
    assert!(force_unordered(&plan, &forced, other, PARTITIONS)?.is_none());
    // Replacing the projected value can keep both the exchange root and
    // the projected column binding unchanged.
    let constant = plan.add_constant(Value::BigInt(7));
    let changed = forced.rebuild(&plan, &mut |step| {
        if step.original().node.downcast_ref::<crate::Project>().is_some() {
            step.with_new_expressions(&[constant])
        } else {
            step.keep()
        }
    });
    assert!(changed.unwrap_err().message().contains("FinalDistinct"));
    for remove in [false, true] {
        let changed = forced.rebuild(&plan, &mut |step| {
            if step.original().node.downcast_ref::<HashExchange>().is_none() {
                step.keep()
            } else if remove {
                Ok(step.inputs()[0])
            } else {
                step.with_new_expressions(&[other])
            }
        });
        assert!(changed.unwrap_err().message().contains("FinalDistinct"));
    }
    for text in [
        "Distinct on=[#1.0::BIGINT]\n  Project #1 [#0.0::BIGINT AS k]\n    Values #0 [k::BIGINT] rows=[]",
        "Sort [#1.0::BIGINT ASC NULLS LAST]\n  Distinct on=[]\n    Project #1 [#0.0::BIGINT AS k]\n      Values #0 [k::BIGINT] rows=[]",
        "Distinct on=[]\n  Project #1 [#0.0::INTEGER AS k]\n    Values #0 [k::INTEGER] rows=[]",
        "Distinct on=[]\n  Project #1 [#0.0::BIGINT AS k, #0.0::BIGINT AS x]\n    Values #0 [k::BIGINT] rows=[]",
    ] {
        let mut plan = Plan::parse(text)?;
        let key = column(&mut plan, 1, 0);
        let physical = plan_physical(&plan, plan.root())?;
        assert!(force_unordered(&plan, &physical, key, PARTITIONS)?.is_none());
    }
    Ok(())
}

#[test]
fn two_producers_share_one_owner_and_failed_consumers_publish_nothing() -> Result<()> {
    use brew_common::memory::MemoryControl;

    let mut batch = KEYS.to_vec();
    batch.push(None);
    let (plan, key, single) = input(&batch.repeat(4))?;
    let forced = force_unordered(&plan, &single, key, PARTITIONS)?.unwrap();
    let keys = Vector::from_values(
        LogicalType::BigInt,
        &batch.iter().map(|v| v.map_or(Value::Null, Value::BigInt)).collect::<Vec<_>>(),
    )?;
    let mut hashes = Vec::new();
    hash(std::slice::from_ref(&keys), keys.len(), &mut hashes, Across::TwoInputs);
    assert_eq!(hashes[0], hashes[1]);
    let mut ids = hashes.iter().map(|h| h % PARTITIONS as u64).collect::<Vec<_>>();
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(ids.len(), 4);
    assert_ne!(ids[0], 0);
    let chunk = Chunk::new(vec![keys])?;
    for failure in [None, Some(ErrorCode::Interrupt), Some(ErrorCode::OutOfMemory)] {
        let memory = MemoryControl::new(None, None);
        {
            let cancel = Cancel::new();
            let metrics = Arc::new(Counters::new(2, 0, "HashExchange"));
            let exchange =
                prepare(&plan, &forced, &forced.operators()[2], &memory, &cancel, &metrics)?;
            let writer = exchange.sink.unwrap();
            let source = exchange.source.unwrap();
            // Force distinct producer states independently of OS scheduling.
            // Every key occurs on both sides of each block boundary.
            let mut first = writer.local_state();
            let mut second = writer.local_state();
            for local in [&mut first, &mut second] {
                writer.sink_state(&chunk, local)?;
                writer.sink_state(&chunk, local)?;
            }
            writer.combine_state(first)?;
            writer.combine_state(second)?;
            writer.finalize_state(&Lease::alone())?;
            assert_eq!(source.morsels(8, 1), Some(ids.len()));
            let states = prepare(&plan, &forced, forced.root(), &memory, &cancel, &metrics)?;
            let sink = states.sink.unwrap();
            let output = states.source.unwrap();
            assert!(sink.keeps_order());
            let consume = || -> Result<()> {
                let mut owner = sink.local_state();
                let mut block = Chunk::empty(&[]);
                for (index, &id) in ids.iter().enumerate() {
                    let mut cursor = source.morsel().unwrap();
                    assert_eq!(cursor, Morsel::new(index as u64, id, id + 4));
                    sink.at_state(&cursor, &mut owner)?;
                    for nth in 0..4 {
                        source.read(&mut cursor, &mut block)?;
                        if index == 1 && nth == 1 && failure == Some(ErrorCode::Interrupt) {
                            cancel.cancel();
                        }
                        sink.sink_state(&block, &mut owner)?;
                    }
                    if index == 1 && failure == Some(ErrorCode::OutOfMemory) {
                        // Fail packing this owner with an earlier output buffered
                        // and two partitions still unread.
                        memory.set_limit(Some(0));
                    }
                }
                assert!(source.morsel().is_none());
                sink.combine_state(owner)?;
                sink.finalize_state(&Lease::alone())
            };
            let result = consume();
            if let Some(code) = failure {
                assert_eq!(result.unwrap_err().code(), code);
                assert!(output.morsel().is_none());
            } else {
                result?;
                let mut got = Vec::new();
                let mut block = Chunk::empty(&[]);
                while let Some(mut cursor) = output.morsel() {
                    output.read(&mut cursor, &mut block)?;
                    for row in 0..block.len() {
                        got.push(block.column(0)?.signed_at(row).map(|v| v as i64));
                    }
                }
                got.sort_unstable();
                assert_eq!(got, run(&plan, &single, &Pool::new(1), &Memory::unlimited())?);
            }
        }
        assert_eq!(memory.used(), 0);
        eprintln!(
            "two producers failure={failure:?} peak={} released={}",
            memory.peak(),
            memory.used()
        );
    }
    Ok(())
}

#[test]
fn incomplete_or_repeated_partition_cannot_publish() -> Result<()> {
    let (plan, key, single) = input(&KEYS)?;
    let forced = force_unordered(&plan, &single, key, PARTITIONS)?.unwrap();
    let memory = Memory::unlimited();
    let metrics = Arc::new(Counters::new(3, 1, "FinalDistinct"));
    let block = Chunk::new(vec![Vector::sequence(0, 1, 1)])?;
    for repeated in [false, true] {
        let states = prepare(&plan, &forced, forced.root(), &memory, &Cancel::new(), &metrics)?;
        let sink = states.sink.unwrap();
        let mut owner = sink.local_state();
        if repeated {
            // Different task numbers must not authorize two owners of ID 30.
            for task in [0, 1] {
                sink.at_state(&Morsel::new(task, 30, 31), &mut owner)?;
                sink.sink_state(&block, &mut owner)?;
            }
            sink.combine_state(owner)?;
            assert!(
                sink.finalize_state(&Lease::alone()).unwrap_err().message().contains("ownership")
            );
        } else {
            sink.at_state(&Morsel::new(0, 30, 32), &mut owner)?;
            sink.sink_state(&block, &mut owner)?;
            assert!(sink.combine_state(owner).unwrap_err().message().contains("incomplete"));
        }
        assert!(states.source.unwrap().morsel().is_none());
    }
    assert_eq!(memory.used(), 0);
    Ok(())
}
