//! Publication through the public memory storage API.
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use brew_common::{Field, LogicalType, Result, Value};
use brew_storage::MemoryTable;
use brew_storage::engine::{TableStorage, TxnContext, TxnId};
use brew_storage::memory_engine::MemoryTableStorage;
use brew_vector::{Chunk, VECTOR_SIZE, Vector};

fn ids(start: i64, count: usize) -> Result<Chunk> {
    Chunk::new(vec![Vector::sequence(start, 1, count)])
}

#[test]
fn writers_publish_in_finish_order_and_only_advance_nonempty_batches() -> Result<()> {
    let table = MemoryTableStorage::new(vec![Field::new("id", LogicalType::BigInt)]);
    let txn = TxnContext::read_write(TxnId(1), 1);
    let mut empty = table.create_writer(&txn)?;
    assert_eq!(empty.append(&ids(0, 0)?)?, 0);
    assert_eq!(empty.append_owned(ids(0, 0)?)?, 0);
    empty.finish()?;
    assert_eq!(table.revision(), 0);

    let mut later = table.create_writer(&txn)?;
    let mut first = table.create_writer(&TxnContext::read_write(TxnId(2), 1))?;
    assert_eq!(later.append(&ids(3, 1)?)?, 1);
    assert_eq!(later.append_owned(ids(4, 2)?)?, 2);
    first.append_owned(ids(1, 2)?)?;
    assert!(table.inner().read().unwrap().is_empty());
    first.finish()?;
    let old = table.inner().read().unwrap().clone();
    assert_eq!(table.revision(), 1);
    later.finish()?;
    assert_eq!(table.revision(), 2);
    let rows = table.inner().read().unwrap().read(0, &[0])?;
    assert_eq!(rows.len(), 5);
    let column = rows.column(0)?;
    for (row, value) in (1..=5).enumerate() {
        assert_eq!(column.signed_at(row), Some(value));
    }
    assert_eq!(old.len(), 2);
    assert_eq!(old.read(0, &[0])?.len(), 2);
    assert_eq!(old.distinct_values(0), Some(2));
    Ok(())
}

#[test]
fn owned_input_transfers_its_buffer_to_the_open_group() -> Result<()> {
    fn address(chunk: &Chunk) -> *const i64 {
        let Some(brew_vector::Data::Int64(data)) = chunk.columns()[0].data() else {
            panic!("expected a flat BIGINT column");
        };
        data.as_slice().as_ptr()
    }

    let table = MemoryTableStorage::new(vec![Field::new("id", LogicalType::BigInt)]);
    let txn = TxnContext::read_write(TxnId(1), 1);
    let mut writer = table.create_writer(&txn)?;
    let values = (0..1024).map(Value::BigInt).collect::<Vec<_>>();
    let chunk = Chunk::new(vec![Vector::from_values(LogicalType::BigInt, &values)?])?;
    let original = address(&chunk);
    writer.append_owned(chunk)?;
    writer.finish()?;
    assert_eq!(address(&table.inner().read().unwrap().read(0, &[0])?), original);
    Ok(())
}

#[derive(Debug)]
struct Unreadable;

impl brew_vector::vector::TextSource for Unreadable {
    fn len(&self) -> usize {
        1
    }

    fn bytes_at(&self, _: usize) -> Result<Option<&[u8]>> {
        Err(brew_common::Error::internal("unreadable text"))
    }

    fn footprint(&self) -> usize {
        0
    }
}

#[test]
fn abandoning_a_writer_releases_input_without_reading_it() -> Result<()> {
    let table = MemoryTableStorage::new(vec![Field::new("s", LogicalType::Varchar)]);
    let txn = TxnContext::read_write(TxnId(1), 1);
    for abort in [true, false] {
        let mut writer = table.create_writer(&txn)?;
        let source = Arc::new(Unreadable);
        let weak = Arc::downgrade(&source);
        writer.append_owned(Chunk::new(vec![Vector::external_text(
            LogicalType::Varchar,
            source,
        )?])?)?;
        assert!(weak.upgrade().is_some());
        if abort {
            writer.abort()?;
        } else {
            drop(writer);
        }
        assert!(weak.upgrade().is_none());
    }
    assert_eq!(table.revision(), 0);
    assert!(table.inner().read().unwrap().is_empty());
    Ok(())
}

#[test]
fn unreadable_input_releases_the_staged_chunks() -> Result<()> {
    let table = MemoryTableStorage::new(vec![Field::new("s", LogicalType::Varchar)]);
    let txn = TxnContext::read_write(TxnId(1), 1);
    let mut writer = table.create_writer(&txn)?;
    let source = Arc::new(Unreadable);
    let weak = Arc::downgrade(&source);
    let text =
        Chunk::new(vec![Vector::constant(LogicalType::Varchar, Value::Varchar("x".into()), 1)])?;
    writer.append(&text)?;
    let bad = Chunk::new(vec![Vector::external_text(LogicalType::Varchar, source)?])?;
    // Enough small chunks to compact the tail, including its first valid row.
    for _ in 0..32 {
        writer.append(&bad)?;
    }
    let mut raw = MemoryTable::new(vec![LogicalType::Varchar]);
    let mut batch = vec![text];
    batch.extend(vec![bad.clone(); 32]);
    let error = raw.append_all(batch, 1).unwrap_err();
    assert!(error.message().contains("unreadable text"));
    assert!(raw.is_empty(), "published {} rows", raw.len());
    drop(bad);
    let error = writer.finish().unwrap_err();
    assert!(error.message().contains("unreadable text"));
    assert_eq!(table.revision(), 0);
    assert_eq!(table.inner().read().unwrap().len(), 0);
    assert!(weak.upgrade().is_none());
    Ok(())
}

#[test]
fn a_late_schema_error_keeps_the_previous_revision_and_rows() -> Result<()> {
    let table = MemoryTableStorage::new(vec![Field::new("id", LogicalType::BigInt)]);
    let txn = TxnContext::read_write(TxnId(1), 1);
    let mut seed = table.create_writer(&txn)?;
    seed.append(&Chunk::new(vec![Vector::from_values(
        LogicalType::BigInt,
        &[Value::BigInt(1)],
    )?])?)?;
    seed.finish()?;
    let old = table.inner().read().unwrap().clone();

    let wrong_type =
        Chunk::new(vec![Vector::constant(LogicalType::Integer, Value::Integer(3), 1)])?;
    let wrong_width = Chunk::new(vec![Vector::sequence(3, 1, 1), Vector::sequence(4, 1, 1)])?;
    for (bad, count) in [(wrong_type, 1), (wrong_width, VECTOR_SIZE)] {
        let mut writer = table.create_writer(&txn)?;
        writer.append_owned(ids(2, count)?)?;
        writer.append(&bad)?;
        let error = writer.finish().unwrap_err();
        assert_eq!(table.revision(), 1);
        let current = table.inner().read().unwrap();
        assert_eq!(current.len(), old.len(), "{error}");
        assert_eq!(current.chunk_count(), old.chunk_count());
        assert_eq!(current.read(0, &[0])?.value_at(0, 0), Value::BigInt(1));
        assert_eq!(current.distinct_values(0), Some(1));
        assert_eq!(current.exact_sum(0)?, Some((1, 1)));
    }
    Ok(())
}

#[test]
fn a_late_conversion_error_discards_the_entire_row_batch() -> Result<()> {
    let mut table = MemoryTable::new(vec![LogicalType::BigInt]);
    table.append_row(&[Value::BigInt(1)])?;
    let mut rows = vec![vec![Value::BigInt(2)]; VECTOR_SIZE];
    rows.push(vec![Value::Varchar("bad".into())]);
    let error = table.append_rows(&rows).unwrap_err();
    assert_eq!(table.len(), 1, "{error}");
    assert_eq!(table.exact_sum(0)?, Some((1, 1)));
    rows.pop();
    table.append_rows(&rows)?;
    assert_eq!(table.len(), VECTOR_SIZE + 1);
    Ok(())
}

#[derive(Debug)]
struct Text {
    len: usize,
    reads: AtomicUsize,
    readable: usize,
    bytes: Option<&'static [u8]>,
}

impl Text {
    fn new(len: usize, readable: usize) -> Arc<Self> {
        Arc::new(Self { len, reads: AtomicUsize::new(0), readable, bytes: Some(b"new") })
    }

    fn column(self: &Arc<Self>) -> Result<Vector> {
        Vector::external_text(LogicalType::Varchar, self.clone())
    }
}

impl brew_vector::TextSource for Text {
    fn len(&self) -> usize {
        self.len
    }

    fn bytes_at(&self, index: usize) -> Result<Option<&[u8]>> {
        if index >= self.len {
            return Ok(None);
        }
        if self.reads.fetch_add(1, Ordering::Relaxed) >= self.readable {
            return Err(brew_common::Error::internal("external read failed"));
        }
        Ok(self.bytes)
    }

    fn footprint(&self) -> usize {
        0
    }
}

#[test]
fn finish_uses_the_bytes_it_read_before_publishing_the_batch() -> Result<()> {
    // 32 one-row pieces exercise tail compaction if a later read fails
    // during the attempt to copy a row into the builders.
    for (len, pieces) in [(1, 32), (9, 3), (VECTOR_SIZE, 2)] {
        let table = MemoryTableStorage::new(vec![Field::new("s", LogicalType::Varchar)]);
        let txn = TxnContext::read_write(TxnId(1), 1);
        let mut seed = table.create_writer(&txn)?;
        seed.append_owned(Chunk::new(vec![Vector::constant(
            LogicalType::Varchar,
            Value::Varchar("old".into()),
            1,
        )])?)?;
        seed.finish()?;
        let old = table.inner().read().unwrap().clone();
        let rows = len * pieces;
        // Fail on first access to the last piece, on its last row, then
        // allow exactly one pass. No later statistics or reader can re-read it.
        for readable in [rows - len, rows - 1, rows] {
            let source = Text::new(len, readable);
            let mut writer = table.create_writer(&txn)?;
            for _ in 0..pieces {
                writer.append_owned(Chunk::new(vec![source.column()?])?)?;
            }
            assert_eq!(source.reads.load(Ordering::Relaxed), 0);
            let result = writer.finish();
            let current = table.inner().read().unwrap();
            if readable < rows {
                assert_eq!(result.unwrap_err().message(), "external read failed");
                assert_eq!(table.revision(), 1);
                assert_eq!(current.len(), 1);
                assert_eq!(current.chunk_count(), 1);
                assert_eq!(current.distinct_values(0), Some(1));
                assert_eq!(
                    current.read(0, &[0])?.try_value_at(0, 0)?,
                    Value::Varchar("old".into())
                );
            } else {
                result?;
                assert_eq!(table.revision(), 2);
                assert_eq!(current.len(), rows + 1);
                assert_eq!(current.distinct_values(0), Some(2));
                assert_eq!(current.null_count(0)?, 0);
                let last = current.read(current.chunk_count() - 1, &[0])?;
                assert_eq!(last.try_value_at(last.len() - 1, 0)?, Value::Varchar("new".into()));
                assert_eq!(source.reads.load(Ordering::Relaxed), rows);
            }
            assert_eq!(Arc::strong_count(&source), 1);
            assert_eq!(old.len(), 1);
            assert_eq!(old.distinct_values(0), Some(1));
            assert_eq!(old.read(0, &[0])?.try_value_at(0, 0)?, Value::Varchar("old".into()));
        }
    }
    Ok(())
}

#[test]
fn nested_gathered_text_keeps_nulls_and_propagates_reads() -> Result<()> {
    let make = |source: &Arc<Text>| -> Result<Chunk> {
        let text =
            Vector::gathered(Arc::new(source.column()?), Arc::new(vec![2, brew_vector::NO_ROW]))?;
        let list = Vector::list(vec![(0, 2)], text)?;
        Chunk::new(vec![Vector::structure(vec![("items".to_owned(), list)])?])
    };
    let bad = make(&Text::new(3, 0))?;
    let mut table = MemoryTable::new(bad.types());
    assert_eq!(table.append(bad).unwrap_err().message(), "external read failed");
    assert!(table.is_empty());
    let source = Text::new(3, 1);
    table.append(make(&source)?)?;
    let expected = Value::List {
        element: LogicalType::Varchar,
        values: vec![Value::Varchar("new".into()), Value::Null],
    };
    assert_eq!(
        table.read(0, &[0])?.try_value_at(0, 0)?,
        Value::Struct(vec![("items".into(), expected)])
    );
    assert_eq!(source.reads.load(Ordering::Relaxed), 1);
    Ok(())
}

#[test]
fn a_missing_or_invalid_text_value_is_not_a_null_or_an_empty_string() -> Result<()> {
    let source = |bytes| Arc::new(Text { len: 1, reads: AtomicUsize::new(0), readable: 1, bytes });
    let mut table = MemoryTable::new(vec![LogicalType::Varchar]);
    for (bytes, message) in [(None, "missing external text"), (Some(&b"\xff"[..]), "invalid UTF-8")]
    {
        let chunk = Chunk::new(vec![source(bytes).column()?])?;
        let error = table.append(chunk).unwrap_err();
        assert!(error.message().contains(message), "{error}");
        assert!(table.is_empty());
    }
    let blob = Vector::external_text(LogicalType::Blob, source(Some(b"\xff")))?;
    let mut binary = MemoryTable::new(vec![LogicalType::Blob]);
    binary.append(Chunk::new(vec![blob])?)?;
    assert_eq!(binary.read(0, &[0])?.try_value_at(0, 0)?, Value::Blob(vec![255]));
    Ok(())
}

#[test]
fn a_dictionary_of_maps_reads_only_the_referenced_text() -> Result<()> {
    let source = Text::new(100, 1);
    let values =
        Vector::map(vec![(0, 40), (42, 1)], Vector::sequence(0, 1, 100), source.column()?)?;
    let runs = Vector::runs(vec![1, 3], values)?;
    let chunk = Chunk::new(vec![Vector::dictionary(vec![2], runs)?])?;
    let mut table = MemoryTable::new(chunk.types());
    table.append(chunk)?;
    let expected = Value::map(
        LogicalType::BigInt,
        LogicalType::Varchar,
        vec![(Value::BigInt(42), Value::Varchar("new".into()))],
    );
    assert_eq!(table.read(0, &[0])?.try_value_at(0, 0)?, expected);
    assert_eq!(source.reads.load(Ordering::Relaxed), 1);
    Ok(())
}

#[test]
fn parallel_statistics_and_sealing_use_owned_text() -> Result<()> {
    let count = brew_storage::memory::ROWS_PER_GROUP / VECTOR_SIZE + 1;
    let source = Text::new(VECTOR_SIZE, VECTOR_SIZE * count);
    let chunk = Chunk::new(vec![source.column()?])?;
    let mut table = MemoryTable::new(chunk.types());
    table.append_all(vec![chunk; count], 4)?;
    assert_eq!(table.group_count(), 1);
    assert_eq!(table.distinct_values(0), Some(1));
    assert_eq!(table.null_count(0)?, 0);
    let expected = Value::Varchar("new".into());
    for at in 0..count {
        assert_eq!(table.read(at, &[0])?.try_value_at(0, 0)?, expected);
    }
    assert_eq!(source.reads.load(Ordering::Relaxed), VECTOR_SIZE * count);
    Ok(())
}

#[test]
fn repeated_dictionary_text_shares_owned_bytes_after_sealing() -> Result<()> {
    const FIRST: &[u8] = b"first long value";
    const LAST: &[u8] = b"the last long value";

    #[derive(Debug)]
    struct Sparse {
        reads: AtomicUsize,
        readable: usize,
    }

    impl brew_vector::TextSource for Sparse {
        fn len(&self) -> usize {
            1_000_000
        }

        fn bytes_at(&self, index: usize) -> Result<Option<&[u8]>> {
            if self.reads.fetch_add(1, Ordering::Relaxed) >= self.readable {
                return Err(brew_common::Error::internal("external read failed"));
            }
            match index {
                7 => Ok(Some(FIRST)),
                999_999 => Ok(Some(LAST)),
                _ => Err(brew_common::Error::internal("unused dictionary entry")),
            }
        }

        fn footprint(&self) -> usize {
            0
        }
    }

    let groups = 2;
    let chunks = groups * brew_storage::memory::ROWS_PER_GROUP / VECTOR_SIZE;
    for workers in [1, 4] {
        let mut table = MemoryTable::new(vec![LogicalType::Varchar]);
        let old = table.clone();
        for readable in [chunks * 2 - 1, chunks * 2] {
            let source = Arc::new(Sparse { reads: AtomicUsize::new(0), readable });
            let codes = [999_999, 7].into_iter().cycle().take(VECTOR_SIZE).collect();
            let leaf = Vector::external_text(LogicalType::Varchar, source.clone())?;
            let column = Vector::stable_dictionary(codes, Arc::new(leaf))?;
            let result = table.append_all(vec![Chunk::new(vec![column])?; chunks], workers);
            assert_eq!(Arc::strong_count(&source), 1);
            if readable < chunks * 2 {
                assert_eq!(result.unwrap_err().message(), "external read failed");
                assert!(table.is_empty());
                assert_eq!(table.group_count(), 0);
                continue;
            }
            result?;
            assert_eq!(table.group_count(), groups);
            assert_eq!(table.distinct_values(0), Some(2));
            for at in 0..chunks {
                let page = table.read(at, &[0])?;
                let column = page.column(0)?;
                let (_, arena) = column.text_parts().expect("sealed text");
                assert!(arena.len() <= chunks / groups * (FIRST.len() + LAST.len()));
                assert_eq!(column.try_bytes_at(0)?, Some(LAST));
                assert_eq!(column.try_bytes_at(VECTOR_SIZE - 1)?, Some(FIRST));
            }
            assert_eq!(source.reads.load(Ordering::Relaxed), chunks * 2);
            assert!(old.is_empty());
        }
    }
    Ok(())
}

#[test]
fn indirect_dictionary_text_skips_nulls_and_preserves_binary_values() -> Result<()> {
    use brew_vector::{NO_ROW, Validity};

    let bytes = b"long binary value \xff";
    for ty in [LogicalType::Varchar, LogicalType::Blob] {
        let source =
            Arc::new(Text { len: 3, reads: AtomicUsize::new(0), readable: 1, bytes: Some(bytes) });
        let leaf = Vector::external_text(ty.clone(), source.clone())?
            .with_validity(Validity::from_run(&[true, false, true]));
        let dict = Vector::dictionary(vec![2, 2, 1, 0], leaf)?
            .with_validity(Validity::from_run(&[false, true, true, true]));
        let runs = Vector::runs(vec![2, 4, 6, 8], dict)?;
        // The first two runs share a code but only one is valid. Never visit the last run.
        let column = Vector::gathered(Arc::new(runs), Arc::new(vec![0, 3, 4, NO_ROW, 2, 3]))?;
        let mut table = MemoryTable::new(vec![ty.clone()]);
        let result = table.append(Chunk::new(vec![column])?);
        if ty == LogicalType::Varchar {
            assert!(result.unwrap_err().message().contains("invalid UTF-8"));
            assert!(table.is_empty());
        } else {
            result?;
            assert_eq!(table.null_count(0)?, 3);
            let page = table.read(0, &[0])?;
            for row in 0..6 {
                let expected = if matches!(row, 1 | 4 | 5) { Some(bytes.as_slice()) } else { None };
                assert_eq!(page.column(0)?.try_bytes_at(row)?, expected);
            }
        }
        assert_eq!(source.reads.load(Ordering::Relaxed), 1);
    }
    Ok(())
}
