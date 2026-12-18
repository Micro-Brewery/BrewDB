use super::*;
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
    let bindings = sink.bindings(&input, &[])?;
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
