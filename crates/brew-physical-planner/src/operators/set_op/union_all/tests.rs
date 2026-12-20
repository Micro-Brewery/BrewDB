use super::*;
use brew_common::memory::MemoryControl;
use brew_common::{Cancel, ErrorCode, Field};
use brew_pipeline::{
    GlobalSinkState, GlobalSourceState, OrderedDelivery, Pipeline, PipelineId, run_serial,
};
use brew_vector::TextSource;

fn run(sink: Arc<dyn GlobalSinkState>, chunks: Vec<Chunk>, cancel: &Cancel) -> Result<()> {
    let source = Buffered::new();
    source.fill(chunks)?;
    run_serial(&Pipeline::new(PipelineId(0), Arc::new(source), sink), cancel)
}

fn read(source: &dyn GlobalSourceState) -> Result<Chunk> {
    let mut morsel = source.morsel().expect("one more chunk");
    let mut chunk = Chunk::empty(&[]);
    source.read(&mut morsel, &mut chunk)?;
    Ok(chunk)
}

fn text(value: &str, len: usize) -> Result<Vector> {
    Vector::from_values(LogicalType::Varchar, &vec![Value::Varchar(value.into()); len])
}

#[derive(Debug, Default)]
struct Consumer {
    events: Mutex<Vec<&'static str>>,
    batches: Mutex<Vec<usize>>,
    interrupt: Option<Cancel>,
}

impl Sink for Consumer {
    type Local = Vec<usize>;

    fn local(&self) -> Self::Local {
        Vec::new()
    }

    fn prepare(&self, _: &Lease<'_>) -> Result<()> {
        self.events.lock().unwrap().push("prepare");
        Ok(())
    }

    fn sink(&self, chunk: &Chunk, local: &mut Self::Local) -> Result<Progress> {
        self.events.lock().unwrap().push("borrow");
        local.push(chunk.len());
        if let Some(cancel) = &self.interrupt {
            cancel.cancel();
        }
        Ok(Progress::More)
    }

    fn sink_taking(&self, chunk: &mut Chunk, local: &mut Self::Local) -> Result<Progress> {
        self.events.lock().unwrap().push("take");
        local.push(chunk.len());
        *chunk = Chunk::empty(&[]);
        Ok(Progress::More)
    }

    fn combine(&self, local: Self::Local) -> Result<()> {
        self.events.lock().unwrap().push("combine");
        *self.batches.lock().unwrap() = local;
        Ok(())
    }

    fn finalize(&self, _: &Lease<'_>) -> Result<()> {
        self.events.lock().unwrap().push("finalize");
        Ok(())
    }

    fn abort(&self, _: &Error) {
        self.events.lock().unwrap().push("abort");
    }
}

#[test]
fn one_consumer_and_limit_span_the_resume_even_without_columns() -> Result<()> {
    use crate::operators::limit::state::{Edge, LimitStream};
    for (left, right, offset, expected) in [
        (VECTOR_SIZE, 3, VECTOR_SIZE - 1, vec![1, 2]),
        (VECTOR_SIZE, 3, VECTOR_SIZE, vec![0, 3]),
        (VECTOR_SIZE, 3, 0, vec![3]),
        (2, 1, 0, vec![3]),
        (2, 0, 0, vec![2]),
    ] {
        let cancel = Cancel::new();
        let memory = Memory::unlimited();
        let BinaryStates { build, probe, .. } = stream(BoundSchema::empty(), &memory);
        run(build, vec![Chunk::with_rows(vec![], right)?], &cancel)?;
        let source = Buffered::new();
        source.fill(vec![Chunk::with_rows(vec![], left)?])?;
        let sink = Arc::new(Consumer::default());
        let limit = LimitStream::new(Edge::Rows(3), Edge::Rows(offset as u64));
        let pipeline = Pipeline::new(PipelineId(1), Arc::new(source), sink.clone())
            .then(probe.stream.unwrap())
            .then(Arc::new(limit));
        run_serial(&pipeline, &cancel)?;
        assert_eq!(*sink.batches.lock().unwrap(), expected);
        let mut events = vec!["prepare"];
        if expected.len() == 2 {
            events.push("borrow");
        }
        events.extend(["take", "combine", "finalize"]);
        assert_eq!(*sink.events.lock().unwrap(), events);
        assert_eq!(memory.used(), 0);
    }
    Ok(())
}

#[test]
fn interrupt_before_resume_drops_the_held_right_and_aborts_once() -> Result<()> {
    let cancel = Cancel::new();
    let memory = Memory::unlimited();
    let schema = BoundSchema::numbered(vec![Field::new("s", LogicalType::Varchar)], 2);
    let BinaryStates { build, probe, .. } = stream(schema, &memory);
    run(build, vec![Chunk::new(vec![text("right", 2)?])?], &cancel)?;
    assert!(memory.used() > 0);
    let source = Buffered::new();
    source.fill(vec![Chunk::new(vec![text("left", VECTOR_SIZE)?])?])?;
    let sink = Arc::new(Consumer { interrupt: Some(cancel.clone()), ..Consumer::default() });
    let pipeline =
        Pipeline::new(PipelineId(1), Arc::new(source), sink.clone()).then(probe.stream.unwrap());
    assert_eq!(run_serial(&pipeline, &cancel).unwrap_err().code(), ErrorCode::Interrupt);
    assert_eq!(*sink.events.lock().unwrap(), ["prepare", "borrow", "abort"]);
    assert_eq!(memory.used(), 0);
    Ok(())
}

#[test]
fn aligned_batches_move_with_their_pages_and_reservations() -> Result<()> {
    let memory = MemoryControl::new(None, None);
    let cancel = Cancel::new();
    let value = "wide payload ".repeat(16);
    let mut columns = vec![text(&value, VECTOR_SIZE)?; 8];
    columns[1] = text(&value, VECTOR_SIZE)?.shared_text()?;
    let left = Chunk::new(columns)?;
    let right = Chunk::new(vec![text("last", 1)?; 8])?;
    let left_columns = left.columns().as_ptr();
    let right_columns = right.columns().as_ptr();
    let page = Arc::downgrade(left.column(1)?.shared_views().unwrap().1);
    let bytes = (left.footprint() + right.footprint()) as u64;
    memory.set_limit(Some(bytes));
    let schema = BoundSchema::numbered(
        (0..8).map(|i| Field::new(format!("s{i}"), LogicalType::Varchar)).collect(),
        3,
    );
    let BinaryStates { build, probe, .. } = prepare(schema, &memory);
    let source = probe.source.unwrap();
    run(build, vec![right], &cancel)?;
    assert_eq!(source.morsels(1, 0), Some(0));
    run(probe.sink.unwrap(), vec![left], &cancel)?;
    assert_eq!((memory.peak(), memory.used()), (bytes, bytes));
    let first = read(&*source)?;
    let last = read(&*source)?;
    assert!(source.morsel().is_none());
    assert_eq!(first.columns().as_ptr(), left_columns);
    assert_eq!(last.columns().as_ptr(), right_columns);
    assert_eq!(first.value_at(VECTOR_SIZE - 1, 1), Value::Varchar(value));
    assert_eq!(last.value_at(0, 0), Value::Varchar("last".into()));
    assert!(page.upgrade().is_some());
    drop((first, last, source));
    assert!(page.upgrade().is_none());
    assert_eq!(memory.used(), 0);
    Ok(())
}

#[test]
fn zero_columns_preserve_cardinality_across_the_boundary() -> Result<()> {
    let BinaryStates { build, probe, .. } = prepare(BoundSchema::empty(), &Memory::unlimited());
    let cancel = Cancel::new();
    run(build, vec![Chunk::with_rows(vec![], VECTOR_SIZE)?], &cancel)?;
    run(probe.sink.unwrap(), vec![Chunk::empty(&[]), Chunk::with_rows(vec![], 3)?], &cancel)?;
    let source = probe.source.unwrap();
    for len in [VECTOR_SIZE, 3] {
        let chunk = read(&*source)?;
        assert_eq!((chunk.width(), chunk.len()), (0, len));
    }
    assert!(source.morsel().is_none());
    Ok(())
}

#[derive(Debug)]
struct Stored;

impl TextSource for Stored {
    fn len(&self) -> usize {
        1
    }
    fn bytes_at(&self, _: usize) -> Result<Option<&[u8]>> {
        Ok(Some(b"stored"))
    }
    fn footprint(&self) -> usize {
        6
    }
}

#[test]
fn borrowed_and_storage_backed_rows_are_read_before_the_producer_leaves() -> Result<()> {
    let schema = BoundSchema::numbered(vec![Field::new("s", LogicalType::Varchar)], 1);
    let BinaryStates { build, probe, .. } = prepare(schema, &Memory::unlimited());
    let stored = Arc::new(Stored);
    let external = Vector::external_text(LogicalType::Varchar, stored.clone())?;
    let dictionary = Vector::stable_dictionary(vec![0], Arc::new(external.clone()))?;
    let cancel = Cancel::new();
    let mut delivery = OrderedDelivery::prepare(&*build, &cancel)?;
    delivery.push(Chunk::new(vec![external])?)?;
    delivery.push(Chunk::new(vec![dictionary])?)?;
    delivery.finish()?;
    assert_eq!(Arc::strong_count(&stored), 1);
    let sink = probe.sink.unwrap();
    let borrowed = Chunk::new(vec![text("borrowed", 1)?])?;
    let mut local = sink.local_state();
    sink.sink_state(&borrowed, &mut local)?;
    sink.combine_state(local)?;
    drop(borrowed);
    // A drain can combine a second local before the same finalization.
    let mut local = sink.local_state();
    let mut drain = Chunk::new(vec![text("drained", 1)?])?;
    sink.sink_taking_state(&mut drain, &mut local)?;
    assert!(drain.is_empty());
    sink.combine_state(local)?;
    sink.finalize_state(&Lease::alone())?;
    let chunk = read(&*probe.source.unwrap())?;
    assert_eq!(chunk.len(), 4);
    let column = chunk.column(0)?;
    for (row, value) in ["borrowed", "drained", "stored", "stored"].iter().enumerate() {
        assert_eq!(column.text_at(row), Some(*value));
    }
    Ok(())
}

#[test]
fn cancellation_and_failed_reservations_publish_nothing_and_drop_both_sides() -> Result<()> {
    let memory = MemoryControl::new(None, None);
    for (cancelled, fail_repack) in [(true, false), (false, false), (false, true)] {
        let cancel = Cancel::new();
        let schema = BoundSchema::numbered(vec![Field::new("s", LogicalType::Varchar)], 0);
        let BinaryStates { build, probe, .. } = prepare(schema, &memory);
        let source = probe.source.unwrap();
        let left = Chunk::new(vec![text("left", 2)?])?;
        run(build, vec![Chunk::new(vec![text("right", 2)?])?], &cancel)?;
        assert!(memory.used() > 0);
        if cancelled {
            cancel.cancel();
        }
        let extra = if fail_repack { left.footprint() + 4 * size_of::<(u32, u32)>() } else { 0 };
        memory.set_limit(Some(memory.used() + extra as u64));
        let sink = probe.sink.unwrap();
        let err = run(sink.clone(), vec![left], &cancel).unwrap_err();
        assert_eq!(
            err.code(),
            if cancelled { ErrorCode::Interrupt } else { ErrorCode::OutOfMemory }
        );
        assert!(source.morsel().is_none());
        assert_eq!(memory.used(), 0);
        memory.set_limit(None);
    }
    Ok(())
}

#[test]
fn unaligned_flat_batches_preserve_nulls_and_resume_at_the_next_row() -> Result<()> {
    let schema = BoundSchema::numbered(vec![Field::new("i", LogicalType::Integer)], 0);
    let BinaryStates { build, probe, .. } = prepare(schema, &Memory::unlimited());
    let cancel = Cancel::new();
    let chunk = |start: usize, len: usize| {
        let values: Vec<_> = (start..start + len)
            .map(|i| if i % VECTOR_SIZE == 0 { Value::Null } else { Value::Integer(i as i32) })
            .collect();
        Chunk::new(vec![Vector::from_values(LogicalType::Integer, &values)?])
    };
    run(build, vec![chunk(7, VECTOR_SIZE)?, chunk(7 + VECTOR_SIZE, VECTOR_SIZE)?], &cancel)?;
    run(probe.sink.unwrap(), vec![chunk(0, 7)?], &cancel)?;
    let source = probe.source.unwrap();
    assert_eq!(read(&*source)?, chunk(0, VECTOR_SIZE)?);
    assert_eq!(read(&*source)?, chunk(VECTOR_SIZE, VECTOR_SIZE)?);
    assert_eq!(read(&*source)?, chunk(2 * VECTOR_SIZE, 7)?);
    assert!(source.morsel().is_none());
    Ok(())
}
