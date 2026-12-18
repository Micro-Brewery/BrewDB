//! Publication through the public memory storage API.
use std::sync::Arc;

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
