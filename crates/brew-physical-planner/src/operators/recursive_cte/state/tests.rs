use super::*;
use crate::operators::common::rows;
use brew_common::memory::MemoryControl;
use brew_common::{Cancel, ErrorCode, Field, Memory};
use brew_pipeline::GlobalSinkState;
use std::sync::atomic::{AtomicUsize, Ordering};

fn batch(step: usize) -> Result<Chunk> {
    let text = Value::Varchar(format!("{step:04096}"));
    Chunk::new(vec![Vector::from_values(LogicalType::Varchar, &[text.clone(), text])?])
}

#[derive(Debug)]
struct Driver {
    memory: Memory,
    round: AtomicUsize,
    cancel: Option<Cancel>,
}

impl<'q> IterationDriver<'q> for Driver {
    fn run(
        &self,
        bindings: Vec<(u32, Buffered)>,
        sink: Arc<dyn GlobalSinkState + 'q>,
        lease: &Lease<'_>,
    ) -> Result<()> {
        let step = self.round.fetch_add(1, Ordering::Relaxed) + 1;
        let (delta, charged) = bindings[0].1.take()?;
        let previous = &delta[0];
        // These rows have a single 4096-byte VARCHAR. Only the output owns
        // their payload. Extra storage is the vector capacity and slot index.
        let count = step * previous.len();
        let slots = count.next_power_of_two().max(4);
        let index = if previous.len() == 1 { slots * 2 * size_of::<usize>() } else { 0 };
        let payload = rows::heap(&previous.row(0).collect::<Vec<_>>()) * count as u64;
        let kept = payload + (slots * size_of::<Vec<Value>>() + index) as u64;
        assert_eq!(charged[0].bytes(), previous.footprint() as u64);
        assert_eq!(self.memory.used(), kept + charged[0].bytes());
        eprintln!(
            "round={step} used={} delta={} rows={}",
            self.memory.used(),
            previous.footprint(),
            previous.len()
        );
        assert_eq!(previous.value_at(0, 0), Value::Varchar(format!("{:04096}", step - 1)));
        let mut local = sink.local_state();
        if step < 8 {
            sink.sink_state(&batch(step)?, &mut local)?;
        }
        sink.combine_state(local)?;
        if let Some(cancel) = &self.cancel {
            cancel.cancel();
        }
        sink.finalize_state(lease)
    }
}

fn recursive(
    memory: &Memory,
    all: bool,
    interrupt: bool,
    wanted: Option<usize>,
) -> (RecursiveCteSink<'static>, Buffered) {
    let cancel = Cancel::new();
    let driver = Driver {
        memory: memory.clone(),
        round: AtomicUsize::new(0),
        cancel: interrupt.then(|| cancel.clone()),
    };
    let round = Round {
        cte: 1,
        recurring: None,
        once: false,
        memory: memory.clone(),
        cancel,
        driver: Box::new(driver),
    };
    let schema = BoundSchema::numbered(vec![Field::new("s", LogicalType::Varchar)], 1);
    RecursiveCteSink::new(round, schema, all, vec![], vec![], vec![LogicalType::Varchar], wanted)
}

fn anchor(sink: &RecursiveCteSink<'_>) -> Result<()> {
    sink.sink(&batch(0)?, &mut ())?;
    sink.combine(())
}

#[test]
fn long_rows_across_rounds() -> Result<()> {
    for all in [true, false] {
        let memory = Memory::unlimited();
        let (sink, out) = recursive(&memory, all, false, None);
        anchor(&sink)?;
        eprintln!("all={all} anchor={}", memory.used());
        sink.finalize(&Lease::alone())?;
        let (chunks, charged) = out.take()?;
        let chunk = &chunks[0];
        assert_eq!(chunk.len(), if all { 16 } else { 8 });
        eprintln!(
            "output={} used={} peak={} transferred={}",
            chunk.footprint(),
            memory.used(),
            memory.peak(),
            charged.iter().map(Reservation::bytes).sum::<u64>()
        );
        let footprint = chunk.footprint() as u64;
        assert_eq!(memory.used(), footprint);
        assert_eq!(charged[0].bytes(), footprint);
        drop(sink);
        assert_eq!(memory.used(), footprint);
        drop((chunks, charged));
        assert_eq!(memory.used(), 0);
    }
    Ok(())
}

#[test]
fn cancellation_and_budget_failures_release_the_list_before_sink_drop() -> Result<()> {
    let memory = MemoryControl::new(None, None);
    for all in [true, false] {
        let (cancelled, out) = recursive(&memory, all, true, None);
        anchor(&cancelled)?;
        assert_eq!(cancelled.finalize(&Lease::alone()).unwrap_err().code(), ErrorCode::Interrupt);
        assert!(out.is_empty()?);
        assert_eq!(memory.used(), 0);

        let (limited, out) = recursive(&memory, all, false, None);
        anchor(&limited)?;
        // Several rounds fit, but the accumulated payload cannot fit.
        memory.set_limit(Some(24 * 1024));
        assert_eq!(limited.finalize(&Lease::alone()).unwrap_err().code(), ErrorCode::OutOfMemory);
        assert!(out.is_empty()?);
        assert_eq!(memory.used(), 0);

        memory.set_limit(None);
        let (retry, out) = recursive(&memory, all, false, None);
        anchor(&retry)?;
        retry.finalize(&Lease::alone())?;
        drop(out.take()?);
        assert_eq!(memory.used(), 0);
    }
    Ok(())
}

#[test]
fn failed_output_keeps_no_partial_chunks() -> Result<()> {
    let memory = MemoryControl::new(None, None);
    let size = VECTOR_SIZE;
    let (sink, out) = recursive(&memory, true, false, Some(size + 1));
    let full =
        Chunk::new(vec![Vector::from_values(LogicalType::Varchar, &vec![Value::Null; size])?])?;
    sink.sink(&full, &mut ())?;
    // The second chunk exceeds the row payload freed by packing the first.
    let text = Value::Varchar("x".repeat(2 * 1024 * 1024));
    sink.sink(&Chunk::new(vec![Vector::from_values(LogicalType::Varchar, &[text])?])?, &mut ())?;
    let limit = memory.used() + full.footprint() as u64 + 64 * 1024;
    memory.forget_peak();
    memory.set_limit(Some(limit));
    let error = sink.finalize(&Lease::alone()).unwrap_err();
    assert_eq!(error.code(), ErrorCode::OutOfMemory);
    assert!(memory.peak() >= limit - 64 * 1024, "first chunk should fit");
    assert!(out.is_empty()?);
    assert_eq!(memory.used(), 0);
    Ok(())
}

#[test]
fn a_nested_binding_holds_its_charge_until_the_last_reader_drops() -> Result<()> {
    let memory = Memory::unlimited();
    let (mut sink, _) = recursive(&memory, false, false, None);
    sink.working = vec![LogicalType::list(LogicalType::Integer)];
    let list = Value::List {
        element: LogicalType::Integer,
        values: vec![Value::Integer(42), Value::Null],
    };
    let input = [vec![list.clone()], vec![Value::Null]];
    let bindings = sink.bindings(sink.snapshot(&sink.working, &input)?, &[])?;
    let reader = bindings[0].1.reader();
    drop(bindings);
    let held = memory.used();
    assert!(held > 0);
    let chunk = reader.at(0)?.unwrap();
    assert_eq!(chunk.value_at(0, 0), list);
    assert_eq!(chunk.value_at(1, 0), Value::Null);
    drop(chunk);
    assert_eq!(memory.used(), held);
    drop(reader);
    assert_eq!(memory.used(), 0);
    Ok(())
}

#[derive(Debug)]
struct Replace {
    memory: Memory,
    calls: AtomicUsize,
    copies: usize,
}

fn keyed_batch(step: usize, copies: usize) -> Result<Chunk> {
    let text = if step == 0 { String::new() } else { format!("{step:04096}") };
    Chunk::new(vec![
        Vector::constant(LogicalType::Integer, Value::Null, copies),
        Vector::constant(LogicalType::Varchar, Value::Varchar(text), copies),
    ])
}

impl<'q> IterationDriver<'q> for Replace {
    fn run(
        &self,
        bindings: Vec<(u32, Buffered)>,
        sink: Arc<dyn GlobalSinkState + 'q>,
        lease: &Lease<'_>,
    ) -> Result<()> {
        let step = self.calls.fetch_add(1, Ordering::Relaxed);
        let (delta, charged) = bindings[0].1.take()?;
        let retained = self.memory.used() - charged[0].bytes();
        eprintln!(
            "step={step} retained={retained} delta={} rows={}",
            charged[0].bytes(),
            delta[0].len()
        );
        // One row plus table slots, with neither a stale anchor nor a
        // second working copy. The previous binding has already gone away.
        let payload = if step == 0 { 0 } else { 4096 };
        let metadata = brew_common::ALLOCATION
            + (2 * size_of::<Value>() + 4 * size_of::<Vec<Value>>() + size_of::<[usize; 8]>())
                as u64;
        assert!([metadata, metadata + 4].contains(&(retained - payload)));
        if step != 0 {
            assert_eq!(delta[0].value_at(0, 1), Value::Varchar(format!("{step:04096}")));
        }
        let mut local = sink.local_state();
        if step < 8 {
            let next = keyed_batch(step + 1, self.copies)?;
            sink.sink_state(&next, &mut local)?;
            // The frozen previous round is still readable while gathering the next rows.
            // Each projected VARCHAR owns its bytes, including duplicate keys.
            let row = next.row(0).collect::<Vec<_>>();
            let slots = self.copies.next_power_of_two().max(4) * size_of::<Vec<Value>>();
            let gathered = slots as u64 + self.copies as u64 * union::row_bytes(&row);
            assert_eq!(charged[0].bytes(), delta[0].footprint() as u64);
            assert_eq!(self.memory.used(), retained + charged[0].bytes() + gathered);
            eprintln!("step={step} gathered={gathered} live={}", self.memory.used());
        }
        sink.combine_state(local)?;
        sink.finalize_state(lease)
    }
}

fn keyed(memory: &Memory, all: bool, copies: usize) -> (RecursiveCteSink<'static>, Buffered) {
    let round = Round {
        cte: 1,
        recurring: None,
        once: false,
        memory: memory.clone(),
        cancel: Cancel::new(),
        driver: Box::new(Replace { memory: memory.clone(), calls: AtomicUsize::new(0), copies }),
    };
    let schema = BoundSchema::numbered(
        vec![Field::new("k", LogicalType::Integer), Field::new("v", LogicalType::Varchar)],
        1,
    );
    let working = schema.types();
    RecursiveCteSink::new(round, schema, all, vec![0], vec![], working, None)
}

#[test]
fn keyed_replacements() -> Result<()> {
    for all in [false, true] {
        let memory = Memory::unlimited();
        let (sink, out) = keyed(&memory, all, 64);
        sink.sink(&keyed_batch(0, 1)?, &mut ())?;
        sink.finalize(&Lease::alone())?;
        let (chunks, charged) = out.take()?;
        assert_eq!(chunks[0].len(), 1);
        assert_eq!(chunks[0].value_at(0, 1), Value::Varchar(format!("{:04096}", 8)));
        assert_eq!(memory.used(), chunks[0].footprint() as u64);
        assert_eq!(memory.used(), charged[0].bytes());
        eprintln!("all={all} peak={} output={}", memory.peak(), memory.used());
        drop((chunks, charged));
        assert_eq!(memory.used(), 0);
    }
    Ok(())
}

#[test]
fn keyed_replacement_budget() -> Result<()> {
    // A table row and its frozen delta fit. Adding the next 4 KiB
    // replacement while both are live must fail.
    let memory = MemoryControl::new(Some(11_000), None);
    let (sink, out) = keyed(&memory, false, 1);
    sink.sink(&keyed_batch(0, 1)?, &mut ())?;
    let result = sink.finalize(&Lease::alone());
    eprintln!("result={result:?} peak={}", memory.peak());
    assert_eq!(result.unwrap_err().code(), ErrorCode::OutOfMemory);
    assert!(out.is_empty()?);
    assert_eq!(memory.used(), 0);
    Ok(())
}

#[test]
fn gathering_a_keyed_term_transfers_rows_and_charges_once() -> Result<()> {
    let memory = Memory::unlimited();
    let gather = UnionSink::gather(memory.reserve(100)?);
    assert!(!Sink::parallel(&gather));
    gather.sink(&keyed_batch(1, 2)?, &mut ())?;
    gather.sink(&keyed_batch(2, 1)?, &mut ())?;
    gather.combine(())?;
    gather.finalize(&Lease::alone())?;
    let rows = gather.take(&memory)?;
    assert!(gather.take(&memory)?.out.is_empty());
    drop(gather);
    assert_eq!(rows.out.len(), 3);
    assert_eq!(rows.out[0], rows.out[1]);
    assert_eq!(rows.out[2][1], Value::Varchar(format!("{:04096}", 2)));
    assert_eq!(memory.used(), rows.held.bytes());
    assert_eq!(
        memory.used(),
        100 + reserved_vec::bytes(&rows.out) + rows.out.iter().map(union::row_bytes).sum::<u64>()
    );
    drop(rows);
    assert_eq!(memory.used(), 0);
    Ok(())
}

#[derive(Debug)]
struct FailAfterGather(Option<Cancel>);

impl<'q> IterationDriver<'q> for FailAfterGather {
    fn run(
        &self,
        bindings: Vec<(u32, Buffered)>,
        sink: Arc<dyn GlobalSinkState + 'q>,
        lease: &Lease<'_>,
    ) -> Result<()> {
        let snapshot = bindings[1].1.reader();
        let mut local = sink.local_state();
        sink.sink_state(&keyed_batch(2, 2)?, &mut local)?;
        sink.combine_state(local)?;
        sink.finalize_state(lease)?;
        let old = snapshot.at(0)?.unwrap();
        assert_eq!(old.len(), 1);
        assert_eq!(old.value_at(0, 1), Value::Varchar(format!("{:04096}", 1)));
        if let Some(cancel) = &self.0 {
            cancel.cancel();
            Ok(())
        } else {
            Err(Error::internal("recursive driver stopped after combine"))
        }
    }
}

#[test]
fn keyed_failures_leave_no_output_or_charges_before_retry() -> Result<()> {
    let memory = MemoryControl::new(None, None);
    for all in [false, true] {
        for error in [ErrorCode::Internal, ErrorCode::Interrupt] {
            let (mut sink, out) = keyed(&memory, all, 1);
            sink.round.recurring = Some(2);
            let cancel = (error == ErrorCode::Interrupt).then(|| sink.round.cancel.clone());
            sink.round.driver = Box::new(FailAfterGather(cancel));
            sink.sink(&keyed_batch(1, 2)?, &mut ())?;
            assert_eq!(sink.finalize(&Lease::alone()).unwrap_err().code(), error);
            assert!(out.is_empty()?);
            assert_eq!(memory.used(), 0);
        }

        // Reject the snapshot or the index while the anchor is still live.
        let (limited, out) = keyed(&memory, all, 1);
        limited.sink(&keyed_batch(0, 1)?, &mut ())?;
        memory.set_limit(Some(memory.used()));
        assert_eq!(limited.finalize(&Lease::alone()).unwrap_err().code(), ErrorCode::OutOfMemory);
        assert!(out.is_empty()?);
        assert_eq!(memory.used(), 0);

        memory.set_limit(None);
        let (retry, out) = keyed(&memory, all, 1);
        retry.sink(&keyed_batch(0, 1)?, &mut ())?;
        retry.finalize(&Lease::alone())?;
        assert_eq!(out.at(0)?.unwrap().value_at(0, 1), Value::Varchar(format!("{:04096}", 8)));
        drop(out.take()?);
        assert_eq!(memory.used(), 0);
    }
    Ok(())
}

#[derive(Debug)]
struct StableMax(AtomicUsize);

fn folded_row() -> Result<Chunk> {
    // Equivalent to USING KEY (max(2) AS k, k). The lookup key is 7
    // even though the output column and recursive input both read 2.
    Chunk::new(vec![
        Vector::constant(LogicalType::Integer, Value::Integer(7), 1),
        Vector::constant(LogicalType::Integer, Value::Integer(2), 1),
    ])
}

impl<'q> IterationDriver<'q> for StableMax {
    fn run(
        &self,
        bindings: Vec<(u32, Buffered)>,
        sink: Arc<dyn GlobalSinkState + 'q>,
        lease: &Lease<'_>,
    ) -> Result<()> {
        assert_eq!(self.0.fetch_add(1, Ordering::Relaxed), 0, "unchanged answer recurred");
        assert_eq!(bindings[0].1.at(0)?.unwrap().value_at(0, 0), Value::Integer(2));
        let mut local = sink.local_state();
        sink.sink_state(&folded_row()?, &mut local)?;
        sink.combine_state(local)?;
        sink.finalize_state(lease)
    }
}

#[test]
fn folded_keys_compare_answers_and_reserve_state() -> Result<()> {
    let memory = MemoryControl::new(None, None);
    for limited in [true, false] {
        let (mut sink, out) = keyed(&memory, false, 1);
        sink.round.driver = Box::new(StableMax(AtomicUsize::new(0)));
        sink.working = vec![LogicalType::Integer];
        sink.schema = BoundSchema::numbered(vec![Field::new("k", LogicalType::Integer)], 1);
        sink.folds.push(Fold {
            into: 0,
            name: "max".into(),
            returns: LogicalType::Integer,
            args: 1,
        });
        sink.sink(&folded_row()?, &mut ())?;
        if limited {
            // Leave room for the index, saved key and touched flag only.
            let extra =
                size_of::<[usize; 8]>() + 4 * size_of::<Vec<Value>>() + size_of::<Value>() + 4;
            memory.set_limit(Some(memory.used() + extra as u64 + brew_common::ALLOCATION));
            assert_eq!(sink.finalize(&Lease::alone()).unwrap_err().code(), ErrorCode::OutOfMemory);
            assert!(out.is_empty()?);
            memory.set_limit(None);
        } else {
            sink.finalize(&Lease::alone())?;
            let (chunks, _held) = out.take()?;
            assert_eq!(chunks[0].len(), 1);
            assert_eq!(chunks[0].value_at(0, 0), Value::Integer(2));
        }
        assert_eq!(memory.used(), 0);
    }
    Ok(())
}

#[test]
fn keyed_replacement_snapshot_budget() -> Result<()> {
    for all in [false, true] {
        for kib in [512, 1024] {
            let memory = MemoryControl::new(Some(kib * 1024), None);
            let (sink, out) = keyed(&memory, all, 64);
            sink.sink(&keyed_batch(0, 1)?, &mut ())?;
            let result = sink.finalize(&Lease::alone());
            eprintln!("all={all} kib={kib} result={result:?} peak={}", memory.peak());
            if all && kib == 512 {
                assert_eq!(result.unwrap_err().code(), ErrorCode::OutOfMemory);
                assert!(out.is_empty()?);
            } else {
                result?;
                let (chunks, held) = out.take()?;
                assert_eq!(chunks[0].len(), 1);
                assert_eq!(chunks[0].value_at(0, 1), Value::Varchar(format!("{:04096}", 8)));
                assert_eq!(memory.used(), held[0].bytes());
            }
            assert_eq!(memory.used(), 0);
        }
    }
    Ok(())
}
