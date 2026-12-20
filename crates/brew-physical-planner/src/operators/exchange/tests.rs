mod distinct;

use super::*;
use crate::operators::common::hash::{Across, hash};
use crate::plan::validation::Expressions;
use crate::{Operator, PhysicalPlan, plan_physical};
use brew_common::{
    Cancel, ErrorCode, Memory, Session, Value,
    metrics::{Counters, Report},
    seam::Settings,
};
use brew_expr::{ColumnBinding, ColumnExpr};
use brew_logical_planner::Plan;
use brew_pipeline::{Executor, Lease, Morsel, Pipeline, PipelineId, Pool, Progress, Sink};
use brew_storage::{TableResolver, engine::TableStorage};
use brew_vector::{Chunk, VECTOR_SIZE, Vector};
use std::collections::BTreeMap;
use std::sync::Mutex;

#[derive(Debug)]
struct NoTables;

impl<'a> TableResolver<'a> for NoTables {
    fn resolve_table(&self, _: &str, _: &str, _: &str) -> Result<&'a dyn TableStorage> {
        panic!("literal exchange opened storage")
    }
    fn share(&self) -> Arc<dyn TableResolver<'a> + 'a> {
        Arc::new(Self)
    }
}

// The common hash's NULL word also has a valid BIGINT representation.
const COLLISION: i64 = 0x9e37_79b9_7f4a_7c15_u64 as i64;
const KEYS: [Option<i64>; 5] = [None, Some(COLLISION), Some(17), Some(3), Some(-8)];
const PARTITIONS: usize = 61;

fn column(plan: &mut Plan, table: u32, slot: u32) -> ExprRef {
    plan.add_expression(ColumnExpr::new(ColumnBinding::new(table, slot)), LogicalType::BigInt)
}

fn fixture(len: usize, partitions: usize) -> Result<(Plan, PhysicalPlan)> {
    let rows = (0..len)
        .map(|row| {
            let value = KEYS[row % KEYS.len()].map_or_else(|| "NULL".to_owned(), |k| k.to_string());
            format!("[{value}::BIGINT, {row}::BIGINT]")
        })
        .collect::<Vec<_>>()
        .join(", ");
    let mut plan = Plan::parse(&format!(
        "Project #1 [#0.1::BIGINT AS id, #0.0::BIGINT AS k]\n  Values #0 [k::BIGINT, id::BIGINT] rows=[{rows}]"
    ))?;
    let key = column(&mut plan, 1, 1);
    let original = plan_physical(&plan, plan.root())?;
    let mut operators = original.operators().to_vec();
    let expressions = Expressions(&plan);
    let ctx = OperatorContext::new(plan.root(), &expressions, &operators);
    let exchange = HashExchange::bind(operators.len() - 1, key, partitions, &ctx)?;
    operators.push(Operator { logical: plan.root(), node: Arc::new(exchange) });
    let physical = PhysicalPlan::new(operators, &plan)?;
    Ok((plan, physical))
}

#[derive(Debug)]
struct Partition {
    morsel: Morsel,
    batches: usize,
    rows: Vec<(usize, Option<i64>)>,
}

#[derive(Debug, Default)]
struct Consumer {
    finished: Mutex<Vec<Partition>>,
    cancel: Option<Cancel>,
    stop: bool,
}

impl Consumer {
    fn finish(&self, local: Option<Partition>) {
        if let Some(partition) = local {
            self.finished.lock().unwrap().push(partition);
        }
    }
}

impl Sink for Consumer {
    type Local = Option<Partition>;
    fn local(&self) -> Self::Local {
        None
    }
    fn keeps_morsels(&self) -> bool {
        true
    }
    fn stops_early(&self) -> bool {
        self.stop
    }
    fn at(&self, morsel: &Morsel, local: &mut Self::Local) -> Result<()> {
        self.finish(local.replace(Partition { morsel: *morsel, batches: 0, rows: Vec::new() }));
        Ok(())
    }
    fn sink(&self, chunk: &Chunk, local: &mut Self::Local) -> Result<Progress> {
        let partition = local.as_mut().expect("batch before partition");
        partition.batches += 1;
        for row in 0..chunk.len() {
            let id = chunk.column(0)?.signed_at(row).unwrap() as usize;
            let key = chunk.column(1)?.signed_at(row).map(|v| v as i64);
            partition.rows.push((id, key));
        }
        if let Some(cancel) = &self.cancel {
            cancel.cancel();
        }
        Ok(if self.stop { Progress::Done } else { Progress::More })
    }
    fn combine(&self, local: Self::Local) -> Result<()> {
        self.finish(local);
        Ok(())
    }
    fn finalize(&self, _: &Lease<'_>) -> Result<()> {
        Ok(())
    }
}

fn prepare<'q>(
    plan: &'q Plan,
    physical: &PhysicalPlan,
    op: &Operator,
    memory: &Memory,
    cancel: &Cancel,
    counters: &Arc<Counters>,
) -> Result<OperatorStates<'q>> {
    let resources = ExecutionResources {
        insert: None,
        tables: &NoTables,
        memory,
        cancel,
        materialized: None,
        cutoff: None,
        counters: Some(counters),
    };
    let seams = Settings::new();
    let session = Session::new();
    let inputs =
        op.node.inputs().iter().map(|&i| physical.operators()[i].output()).collect::<Vec<_>>();
    let context = PrepareContext {
        plan,
        logical: op.logical,
        inputs: &inputs,
        seams: &seams,
        session: &session,
        marking: false,
    };
    op.node.clone().prepare_state_for_query(&context, &resources)
}

fn execute(
    plan: &Plan,
    physical: &PhysicalPlan,
    pool: &Pool,
    memory: &Memory,
    consumer: &Arc<Consumer>,
) -> Result<usize> {
    physical.admit_execution(false)?;
    let cancel = consumer.cancel.clone().unwrap_or_default();
    let report = Report::new();
    let counters = report.watch(Counters::new(2, 0, physical.root().node.name()));
    let prepare = |op| prepare(plan, physical, op, memory, &cancel, &counters);
    let [values, project, exchange] = physical.operators() else { panic!("unexpected fixture") };
    let input = prepare(values)?.source.unwrap();
    let project = prepare(project)?.stream.unwrap();
    let states = prepare(exchange)?;
    assert_eq!(states.capabilities(), ExecutionCapabilities::BREAKER);
    let source = states.source.unwrap();
    assert!(source.morsel().is_none());
    assert!(source.morsels(1, 1).is_none());
    assert!(!source.ordered_morsels());
    let sink = brew_pipeline::watch_sink(states.sink.unwrap(), counters.clone());
    let source = brew_pipeline::watch_source(source, counters.clone());
    let write = Pipeline::new(PipelineId(0), input, sink).then(project);
    let read = Pipeline::new(PipelineId(1), source, consumer.clone()).after(write.id());
    let reader = report.driving(1);
    let executor = Executor::new(vec![write, read], vec![report.driving(0), reader.clone()])?;
    executor.run(&cancel, pool)?;
    let metrics = counters.snapshot();
    if consumer.stop {
        assert!(metrics.rows_out > 0 && metrics.rows_out < metrics.rows_in);
        eprintln!("early stop rows_in={} rows_out={}", metrics.rows_in, metrics.rows_out);
    } else {
        assert_eq!(metrics.rows_in, metrics.rows_out);
    }
    Ok(reader.instances() as usize)
}

fn check(
    plan: &Plan,
    physical: &PhysicalPlan,
    pool: &Pool,
    len: usize,
    slot: usize,
) -> Result<usize> {
    let memory = Memory::unlimited();
    let consumer = Arc::new(Consumer::default());
    let width = execute(plan, physical, pool, &memory, &consumer)?;
    assert_eq!(memory.used(), 0);
    let mut expected = BTreeMap::<u64, Vec<_>>::new();
    // Hash each distinct key once, independent of the producer's chunk boundaries.
    let keys = if slot == 0 {
        Vector::sequence(0, 1, len)
    } else {
        Vector::from_values(
            LogicalType::BigInt,
            &KEYS.map(|k| k.map_or(Value::Null, Value::BigInt)),
        )?
    };
    let mut hashes = Vec::new();
    let count = keys.len();
    hash(&[keys], count, &mut hashes, Across::TwoInputs);
    if slot == 1 {
        assert_eq!(hashes[0], hashes[1]);
    }
    for i in 0..len {
        let id = hashes[i % count] % PARTITIONS as u64;
        expected.entry(id).or_default().push((i, KEYS[i % KEYS.len()]));
    }
    let mut got = consumer.finished.lock().unwrap();
    got.sort_unstable_by_key(|p| p.morsel.index());
    assert_eq!(got.len(), expected.len());
    if len > VECTOR_SIZE {
        assert!(got.iter().any(|p| p.morsel.index() != p.morsel.start()));
        assert!(got.iter().all(|p| p.morsel.len() == 3 && p.batches > 1));
    }
    for (ordinal, (partition, (id, rows))) in got.iter_mut().zip(expected).enumerate() {
        assert_eq!(partition.morsel.index(), ordinal as u64);
        assert_eq!(partition.morsel.start(), id);
        partition.rows.sort_unstable();
        assert_eq!(partition.rows, rows);
    }
    eprintln!(
        "rows={len} key_slot={slot} reader_width={width} (id, blocks, rows)={:?} peak={}",
        got.iter().map(|p| (p.morsel.start(), p.morsel.len(), p.rows.len())).collect::<Vec<_>>(),
        memory.peak()
    );
    Ok(width)
}

#[test]
fn sparse_partitions_survive_reuse_concurrent_execution_and_smaller_leases() -> Result<()> {
    let len = VECTOR_SIZE * 2 + KEYS.len();
    let (plan, physical) = fixture(len, PARTITIONS)?;
    let pool = Pool::new(3);
    assert_eq!(check(&plan, &physical, &pool, len, 1)?, 3);
    let held = pool.lease(3);
    assert_eq!(held.degree(), 3);
    assert_eq!(check(&plan, &physical, &pool, len, 1)?, 1);
    drop(held);
    std::thread::scope(|scope| {
        let run = || check(&plan, &physical, &pool, len, 1);
        let other = scope.spawn(run);
        run().unwrap();
        other.join().unwrap().unwrap();
    });
    Ok(())
}

#[test]
fn empty_input_has_no_reader() -> Result<()> {
    let (plan, physical) = fixture(0, PARTITIONS)?;
    check(&plan, &physical, &Pool::new(2), 0, 1)?;
    Ok(())
}

#[test]
fn rebinding_uses_the_new_projected_slot_and_rejects_stale_proofs() -> Result<()> {
    assert!(fixture(1, 0).is_err());
    let (mut plan, original) = fixture(45, PARTITIONS)?;
    assert!(original.explain().contains("HashExchange (key_slot=1, partitions=61, unordered)"));
    let key = column(&mut plan, 1, 0);
    let missing = column(&mut plan, 2, 0);
    let constant = plan.add_constant(Value::BigInt(2));
    let mistyped =
        plan.add_expression(ColumnExpr::new(ColumnBinding::new(1, 0)), LogicalType::Integer);
    let replace = |roots: &[ExprRef]| {
        original.rebuild(&plan, &mut |step| {
            if step.id() == original.root_id() {
                step.with_new_expressions(roots)
            } else {
                step.keep()
            }
        })
    };
    for roots in [vec![], vec![key, key], vec![missing], vec![constant], vec![mistyped]] {
        assert!(replace(&roots).is_err());
    }
    let changed = replace(&[key])?;
    assert_eq!(changed.root().output(), original.root().output());
    check(&plan, &changed, &Pool::new(2), 45, 0)?;
    check(&plan, &original, &Pool::new(1), 45, 1)?;

    let mut project =
        original.operators()[1].node.downcast_ref::<crate::Project>().unwrap().clone();
    let mut inputs = original.operators()[..2].to_vec();
    let expressions = Expressions(&plan);
    let exchange = &original.root().node;
    let ctx = OperatorContext::new(plan.root(), &expressions, &inputs);
    assert!(exchange.with_new_inputs(&[], &ctx).is_err());
    assert!(exchange.with_new_inputs(&[0], &ctx).is_err());
    project.output = BoundSchema::new(
        project.output.fields().to_vec(),
        project.output.bindings().iter().rev().copied().collect(),
    )?;
    inputs[1].node = Arc::new(project.clone());
    let ctx = OperatorContext::new(plan.root(), &expressions, &inputs);
    assert!(exchange.validate(&ctx).is_err());
    let rebound = exchange.with_new_inputs(&[1], &ctx)?;
    assert_eq!(rebound.downcast_ref::<HashExchange>().unwrap().slot, 0);
    assert_eq!(rebound.schema(), &project.output);
    project.provided.boundedness = Boundedness::Unknown;
    inputs[1].node = Arc::new(project);
    let ctx = OperatorContext::new(plan.root(), &expressions, &inputs);
    assert!(exchange.with_new_inputs(&[1], &ctx).is_err());
    Ok(())
}

#[test]
fn partition_order_cannot_satisfy_with_ties() -> Result<()> {
    let plan = Plan::parse(concat!(
        "LimitTies [#0.0::BIGINT ASC NULLS LAST] count 1 offset 0\n",
        "  Sort [#0.0::BIGINT ASC NULLS LAST]\n",
        "    Values #0 [a::BIGINT] rows=[[1::BIGINT], [2::BIGINT]]"
    ))?;
    let original = plan_physical(&plan, plan.root())?;
    let mut ops = original.operators().to_vec();
    let mut ties = ops.pop().unwrap();
    let expressions = Expressions(&plan);
    let ctx = OperatorContext::new(plan.root(), &expressions, &ops);
    let exchange = HashExchange::bind(1, ties.node.expressions()[0], PARTITIONS, &ctx)?;
    ops.push(Operator { logical: plan.root(), node: Arc::new(exchange) });
    let mut limit = ties.node.downcast_ref::<crate::LimitTies>().unwrap().clone();
    limit.input = 2;
    ties.node = Arc::new(limit);
    ops.push(ties);
    assert!(PhysicalPlan::new(ops, &plan).unwrap_err().message().contains("matching sort"));
    Ok(())
}

#[test]
fn budget_failure_early_stop_and_reader_cancel_drop_all_runs() -> Result<()> {
    let (plan, physical) = fixture(70, PARTITIONS)?;
    let pool = Pool::new(1);
    let memory = Memory::unlimited();
    let stop = Arc::new(Consumer { stop: true, ..Consumer::default() });
    execute(&plan, &physical, &pool, &memory, &stop)?;
    assert_eq!(memory.used(), 0);
    assert_eq!(stop.finished.lock().unwrap().len(), 1);
    let peak = memory.peak();
    let cancel = Arc::new(Consumer { cancel: Some(Cancel::new()), ..Consumer::default() });
    let err = execute(&plan, &physical, &pool, &memory, &cancel).unwrap_err();
    assert_eq!(err.code(), ErrorCode::Interrupt);
    assert_eq!(memory.used(), 0);
    for limit in [1, peak / 2, peak - 1, peak] {
        let memory = Memory::with_limit(limit);
        let consumer = Arc::new(Consumer::default());
        let result = execute(&plan, &physical, &pool, &memory, &consumer);
        if limit == peak {
            result?;
        } else {
            assert_eq!(result.unwrap_err().code(), ErrorCode::OutOfMemory);
            assert!(consumer.finished.lock().unwrap().is_empty());
        }
        assert_eq!(memory.used(), 0);
        eprintln!("limit={limit} peak={} released={}", memory.peak(), memory.used());
    }
    Ok(())
}

#[test]
fn two_combines_publish_one_morsel_only_after_seal() -> Result<()> {
    use brew_pipeline::GlobalSourceState;
    let (_, physical) = fixture(1, 1)?;
    let exchange = physical.root().node.downcast_ref::<HashExchange>().unwrap();
    let memory = Memory::unlimited();
    let cancel = Cancel::new();
    let state = state::Exchange::new(Arc::new(exchange.clone()), &memory, &cancel);
    let mut out = Chunk::empty(&[]);
    let mut cursor = Morsel::new(0, 0, 2);
    let mut first = state.local();
    let mut second = state.local();
    let chunk = Chunk::new(vec![
        Vector::sequence(1, 1, 3),
        Vector::constant(LogicalType::BigInt, Value::Null, 3),
    ])?;
    state.sink(&chunk, &mut first)?;
    state.sink(&chunk, &mut second)?;
    state.combine(first)?;
    assert!(state.morsel().is_none());
    assert!(state.read(&mut cursor, &mut out).is_err());
    state.combine(second)?;
    state.finalize(&Lease::alone())?;
    assert_eq!(state.morsels(8, 1), Some(1));
    assert!(state.read(&mut cursor, &mut out).is_err());
    assert!(state.finalize(&Lease::alone()).is_err());
    assert!(state.combine(state.local()).is_err());
    assert!(state.sink(&chunk, &mut state.local()).is_err());
    let mut claimed = state.morsel().unwrap();
    assert_eq!(claimed, cursor);
    assert!(state.morsel().is_none());
    let held = memory.used();
    assert!(held > 0);
    assert_eq!(state.read(&mut claimed, &mut out)?, Progress::More);
    assert!(state.read(&mut cursor, &mut out).is_err());
    assert_eq!(state.read(&mut claimed, &mut out)?, Progress::Done);
    assert!(claimed.is_drained());
    assert!(state.read(&mut claimed, &mut out).is_err());
    assert_eq!(out.value_at(0, 1), Value::Null);
    assert_eq!(memory.used(), held);
    drop(out);
    drop(state);
    assert_eq!(memory.used(), 0);
    Ok(())
}

#[test]
fn cancelling_a_writer_discards_an_already_combined_peer() -> Result<()> {
    use brew_pipeline::GlobalSourceState;
    let (_, physical) = fixture(1, PARTITIONS)?;
    let exchange = physical.root().node.downcast_ref::<HashExchange>().unwrap();
    let memory = Memory::unlimited();
    let cancel = Cancel::new();
    let state = state::Exchange::new(Arc::new(exchange.clone()), &memory, &cancel);
    let chunk = Chunk::new(vec![Vector::sequence(0, 1, 4), Vector::sequence(0, 1, 4)])?;
    let mut local = state.local();
    state.sink(&chunk, &mut local)?;
    state.combine(local)?;
    assert!(memory.used() > 0);
    cancel.cancel();
    assert_eq!(state.sink(&chunk, &mut state.local()).unwrap_err().code(), ErrorCode::Interrupt);
    assert_eq!(memory.used(), 0);
    assert_eq!(state.finalize(&Lease::alone()).unwrap_err().code(), ErrorCode::Interrupt);
    assert!(state.morsel().is_none());
    Ok(())
}
