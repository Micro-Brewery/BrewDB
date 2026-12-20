//! In-memory [`StorageEngine`], [`AttachedStorage`], [`TableStorage`], [`TableScanner`], and
//! [`ExactAggregate`] implementation backed by [`MemoryTable`].

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};

use crate::table_scanner::{
    ColumnStatistics, LocalScanCursor, MorselPlan, ScanCapabilities, ScanHints, ScanRequest,
    ScanStatus, TableScanner, TableStatistics,
};
use brew_common::{Error, Field, Provenance, Result, Stat, Value};
use brew_io::vfs::Location;
use brew_vector::{Chunk, Selection};

use crate::engine::{
    AttachedStorage, ExactAggregate, ExactAggregateOp, StorageEngine, StorageOptions, TableStorage,
    TableWriter, TxnContext,
};
use crate::memory::MemoryTable;

/// In-memory [`TableStorage`] backed by a [`MemoryTable`].
#[derive(Debug)]
pub struct MemoryTableStorage {
    schema: Vec<Field>,
    table: Arc<RwLock<MemoryTable>>,
    revision: Arc<AtomicU64>,
    stats: MemoryTableStatistics,
}

impl MemoryTableStorage {
    /// Creates an empty in-memory table storage with `schema`.
    #[must_use]
    pub fn new(schema: Vec<Field>) -> Self {
        let types = schema.iter().map(|field| field.ty.clone()).collect();
        Self::from_table(schema, MemoryTable::new(types))
    }

    /// Wraps an existing [`MemoryTable`] behind the [`TableStorage`] contract.
    #[must_use]
    pub fn from_table(schema: Vec<Field>, table: MemoryTable) -> Self {
        let table = Arc::new(RwLock::new(table));
        let stats = MemoryTableStatistics { schema: schema.clone(), table: Arc::clone(&table) };
        Self { schema, table, revision: Arc::new(AtomicU64::new(0)), stats }
    }

    /// Returns a handle to the underlying [`MemoryTable`] lock for transitional callers.
    #[must_use]
    pub fn inner(&self) -> &Arc<RwLock<MemoryTable>> {
        &self.table
    }
}

#[derive(Debug)]
struct MemoryTableStatistics {
    schema: Vec<Field>,
    table: Arc<RwLock<MemoryTable>>,
}

impl TableStatistics for MemoryTableStatistics {
    fn row_count(&self) -> Option<Stat<u64>> {
        let guard = self.table.read().ok()?;
        Some(Stat::exact(guard.len() as u64, Provenance::RowCount))
    }

    fn column_statistics(&self, column: &str) -> Option<ColumnStatistics> {
        let col_idx = self.schema.iter().position(|f| f.name.eq_ignore_ascii_case(column))?;
        let guard = self.table.read().ok()?;
        let null_count =
            guard.null_count(col_idx).ok().map(|n| Stat::exact(n as u64, Provenance::NullCount));
        let distinct_count =
            guard.distinct_values(col_idx).map(|d| Stat::exact(d, Provenance::Sketch));
        Some(ColumnStatistics {
            null_count,
            distinct_count,
            min: None,
            max: None,
            is_sorted_asc: false,
        })
    }
}

#[derive(Debug)]
struct MemoryExactAggregate {
    table: Arc<RwLock<MemoryTable>>,
}

impl ExactAggregate for MemoryExactAggregate {
    fn evaluate(&self, op: ExactAggregateOp) -> Option<Value> {
        let guard = self.table.read().ok()?;
        match op {
            ExactAggregateOp::CountStar => Some(Value::BigInt(guard.len() as i64)),
            ExactAggregateOp::CountColumn(col) => {
                let nulls = guard.null_count(col).ok()?;
                Some(Value::BigInt(guard.len().saturating_sub(nulls) as i64))
            }
            ExactAggregateOp::Sum(col) => {
                let (sum, count) = guard.exact_sum(col).ok()??;
                if count == 0 { Some(Value::Null) } else { Some(Value::HugeInt(sum)) }
            }
            ExactAggregateOp::CountDistinct(col) => {
                let distinct = guard.distinct_values(col)?;
                Some(Value::BigInt(distinct as i64))
            }
            ExactAggregateOp::Min(_) | ExactAggregateOp::Max(_) => None,
        }
    }
}

#[derive(Debug)]
struct MemoryTableScanner {
    schema: Vec<Field>,
    columns: Vec<usize>,
    table: Arc<RwLock<MemoryTable>>,
    next_chunk: Arc<AtomicUsize>,
    chunk_count: usize,
    limit: Option<u64>,
    emitted: Arc<AtomicU64>,
}

#[derive(Debug)]
struct MemoryScanCursor {
    columns: Vec<usize>,
    table: Arc<RwLock<MemoryTable>>,
    next_chunk: Arc<AtomicUsize>,
    chunk_count: usize,
    limit: Option<u64>,
    emitted: Arc<AtomicU64>,
}

impl LocalScanCursor for MemoryScanCursor {
    fn next_chunk(&mut self, out: &mut Chunk) -> Result<ScanStatus> {
        loop {
            if let Some(limit) = self.limit
                && self.emitted.load(Ordering::Relaxed) >= limit
            {
                return Ok(ScanStatus::Finished);
            }
            let idx = self.next_chunk.fetch_add(1, Ordering::Relaxed);
            if idx >= self.chunk_count {
                return Ok(ScanStatus::Finished);
            }
            let guard = self
                .table
                .read()
                .map_err(|_| Error::internal("memory table storage lock poisoned"))?;
            let chunk = guard.read(idx, &self.columns)?;
            drop(guard);
            if chunk.is_empty() {
                continue;
            }
            if let Some(limit) = self.limit {
                let prev = self.emitted.fetch_add(chunk.len() as u64, Ordering::Relaxed);
                if prev >= limit {
                    return Ok(ScanStatus::Finished);
                }
                let remaining = (limit - prev) as usize;
                if chunk.len() > remaining {
                    let sel = Selection::identity(remaining);
                    *out = chunk.select(&sel)?;
                    return Ok(ScanStatus::HaveMore);
                }
            }
            *out = chunk;
            return Ok(ScanStatus::HaveMore);
        }
    }
}

impl TableScanner for MemoryTableScanner {
    fn name(&self) -> &'static str {
        "memory_scan"
    }

    fn schema(&self) -> &[Field] {
        &self.schema
    }

    fn capabilities(&self) -> ScanCapabilities {
        ScanCapabilities {
            projection_pushdown: true,
            filter_pushdown: false,
            limit_pushdown: true,
            late_materialization: false,
            emits_row_ids: false,
            preserves_order: true,
        }
    }

    fn prepare(&self, hints: &ScanHints) -> Result<MorselPlan> {
        let guard =
            self.table.read().map_err(|_| Error::internal("memory table storage lock poisoned"))?;
        let rows = guard.len() as u64;
        let max_threads = hints.max_threads.max(1).min(self.chunk_count.max(1));
        Ok(MorselPlan {
            morsel_count: Some(self.chunk_count),
            estimated_rows: Some(rows),
            max_threads,
        })
    }

    fn init_local(&self) -> Result<Box<dyn LocalScanCursor>> {
        Ok(Box::new(MemoryScanCursor {
            columns: self.columns.clone(),
            table: Arc::clone(&self.table),
            next_chunk: Arc::clone(&self.next_chunk),
            chunk_count: self.chunk_count,
            limit: self.limit,
            emitted: Arc::clone(&self.emitted),
        }))
    }
}

#[derive(Debug)]
struct MemoryTableWriter {
    table: Arc<RwLock<MemoryTable>>,
    revision: Arc<AtomicU64>,
    staged: Vec<Chunk>,
}

impl TableWriter for MemoryTableWriter {
    fn append(&mut self, chunk: &Chunk) -> Result<u64> {
        if chunk.is_empty() {
            return Ok(0);
        }
        self.append_owned(chunk.clone())
    }

    fn append_owned(&mut self, chunk: Chunk) -> Result<u64> {
        let count = chunk.len() as u64;
        if count > 0 {
            self.staged.push(chunk);
        }
        Ok(count)
    }

    fn delete_rows(&mut self, _row_ids: &[u64]) -> Result<u64> {
        Err(Error::not_implemented("row-id delete via TableWriter is not yet implemented"))
    }

    fn update_rows(&mut self, _row_ids: &[u64], _chunk: &Chunk) -> Result<u64> {
        Err(Error::not_implemented("row-id update via TableWriter is not yet implemented"))
    }

    fn finish(self: Box<Self>) -> Result<()> {
        if self.staged.is_empty() {
            return Ok(());
        }
        let mut guard = self
            .table
            .write()
            .map_err(|_| Error::internal("memory table storage lock poisoned"))?;
        // Validate the entire batch against the current table under the same
        // lock that protects publication and its single revision change.
        guard.append_all(self.staged, 1)?;
        self.revision.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    fn abort(self: Box<Self>) -> Result<()> {
        Ok(())
    }
}

impl TableStorage for MemoryTableStorage {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn backend_name(&self) -> &'static str {
        "memory"
    }

    fn schema(&self) -> &[Field] {
        &self.schema
    }

    fn revision(&self) -> u64 {
        self.revision.load(Ordering::Acquire)
    }

    fn statistics(&self) -> &dyn TableStatistics {
        &self.stats
    }

    fn capabilities(&self) -> ScanCapabilities {
        ScanCapabilities {
            projection_pushdown: true,
            filter_pushdown: false,
            limit_pushdown: true,
            late_materialization: false,
            emits_row_ids: false,
            preserves_order: true,
        }
    }

    fn create_scanner(
        &self,
        _txn: &TxnContext,
        request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>> {
        let columns = if request.columns.is_empty() {
            (0..self.schema.len()).collect()
        } else {
            for &col in &request.columns {
                if col >= self.schema.len() {
                    return Err(Error::invalid_input(format!(
                        "projected column index {col} out of bounds for schema width {}",
                        self.schema.len()
                    )));
                }
            }
            request.columns.clone()
        };
        let projected_schema = columns.iter().map(|&col| self.schema[col].clone()).collect();
        let chunk_count = self
            .table
            .read()
            .map_err(|_| Error::internal("memory table storage lock poisoned"))?
            .chunk_count();
        Ok(Arc::new(MemoryTableScanner {
            schema: projected_schema,
            columns,
            table: Arc::clone(&self.table),
            next_chunk: Arc::new(AtomicUsize::new(0)),
            chunk_count,
            limit: request.limit,
            emitted: Arc::new(AtomicU64::new(0)),
        }))
    }

    fn create_writer(&self, txn: &TxnContext) -> Result<Box<dyn TableWriter>> {
        if txn.read_only {
            return Err(Error::transaction("cannot write to table in a read-only transaction"));
        }
        Ok(Box::new(MemoryTableWriter {
            table: Arc::clone(&self.table),
            revision: Arc::clone(&self.revision),
            staged: Vec::new(),
        }))
    }

    fn exact_aggregate(&self) -> Option<Arc<dyn ExactAggregate>> {
        Some(Arc::new(MemoryExactAggregate { table: Arc::clone(&self.table) }))
    }
}

/// In-memory [`AttachedStorage`] container holding [`MemoryTableStorage`] instances.
#[derive(Debug)]
pub struct MemoryAttachedStorage {
    location: Location,
    read_only: bool,
    tables: RwLock<BTreeMap<(String, String), Arc<MemoryTableStorage>>>,
}

impl MemoryAttachedStorage {
    /// Creates an empty in-memory attached storage container.
    #[must_use]
    pub fn new(location: Location, read_only: bool) -> Self {
        Self { location, read_only, tables: RwLock::new(BTreeMap::new()) }
    }

    /// Looks up a stored table by schema and table name.
    ///
    /// # Panics
    /// Panics if the internal table map lock is poisoned.
    #[must_use]
    pub fn table(&self, schema_name: &str, table_name: &str) -> Option<Arc<dyn TableStorage>> {
        let key = (schema_name.to_ascii_lowercase(), table_name.to_ascii_lowercase());
        self.tables
            .read()
            .expect("memory storage lock poisoned")
            .get(&key)
            .map(|t| Arc::clone(t) as Arc<dyn TableStorage>)
    }
}

impl AttachedStorage for MemoryAttachedStorage {
    fn engine_name(&self) -> &'static str {
        "memory"
    }

    fn location(&self) -> &Location {
        &self.location
    }

    fn is_read_only(&self) -> bool {
        self.read_only
    }

    fn create_table(
        &self,
        txn: &TxnContext,
        schema_name: &str,
        table_name: &str,
        columns: &[Field],
    ) -> Result<Arc<dyn TableStorage>> {
        if self.read_only || txn.read_only {
            return Err(Error::transaction("cannot create table in read-only storage"));
        }
        let table = Arc::new(MemoryTableStorage::new(columns.to_vec()));
        let key = (schema_name.to_ascii_lowercase(), table_name.to_ascii_lowercase());
        self.tables
            .write()
            .map_err(|_| Error::internal("memory storage lock poisoned"))?
            .insert(key, Arc::clone(&table));
        Ok(table)
    }

    fn drop_table(&self, txn: &TxnContext, schema_name: &str, table_name: &str) -> Result<()> {
        if self.read_only || txn.read_only {
            return Err(Error::transaction("cannot drop table in read-only storage"));
        }
        let key = (schema_name.to_ascii_lowercase(), table_name.to_ascii_lowercase());
        self.tables
            .write()
            .map_err(|_| Error::internal("memory storage lock poisoned"))?
            .remove(&key);
        Ok(())
    }

    fn checkpoint(&self) -> Result<()> {
        Ok(())
    }
}

/// Built-in in-memory [`StorageEngine`] factory.
#[derive(Debug, Default, Clone, Copy)]
pub struct InMemoryStorageEngine;

impl InMemoryStorageEngine {
    /// Creates a new in-memory storage engine factory.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl StorageEngine for InMemoryStorageEngine {
    fn name(&self) -> &'static str {
        "memory"
    }

    fn open(&self, options: &StorageOptions) -> Result<Arc<dyn AttachedStorage>> {
        Ok(Arc::new(MemoryAttachedStorage::new(options.location.clone(), options.read_only)))
    }
}

#[cfg(test)]
mod tests {
    use brew_common::LogicalType;
    use brew_vector::Vector;

    use crate::engine::{TxnId, WriteContext, WriteResult};

    use super::*;

    #[test]
    fn memory_storage_engine_writes_scans_projects_and_aggregates() {
        let engine = InMemoryStorageEngine::new();
        let attached = engine
            .open(&StorageOptions {
                location: Location::new(":memory:"),
                read_only: false,
                memory_limit: None,
            })
            .expect("open");

        let txn = TxnContext::read_write(TxnId(1), 1);
        let fields =
            vec![Field::new("id", LogicalType::BigInt), Field::new("label", LogicalType::Varchar)];
        let table = attached.create_table(&txn, "main", "items", &fields).expect("create");
        assert_eq!(table.backend_name(), "memory");
        assert_eq!(table.revision(), 0);

        let chunk = Chunk::new(vec![
            Vector::from_values(
                LogicalType::BigInt,
                &[Value::BigInt(10), Value::BigInt(20), Value::BigInt(30)],
            )
            .expect("id vector"),
            Vector::from_values(
                LogicalType::Varchar,
                &[
                    Value::Varchar("a".into()),
                    Value::Varchar("b".into()),
                    Value::Varchar("c".into()),
                ],
            )
            .expect("label vector"),
        ])
        .expect("chunk");
        let mut writer = table.create_writer(&txn).expect("writer");
        let rows = writer.append(&chunk).expect("append");
        let context = WriteContext { rows, max_threads: 1, cancel: &brew_common::Cancel::new() };
        let result = writer.finish_with_result(&context).expect("finish");
        assert_eq!(result, WriteResult { rows: 3, output: None });
        assert_eq!(table.revision(), 1);
        assert_eq!(table.statistics().row_count(), Some(Stat::exact(3, Provenance::RowCount)));

        let exact = table.exact_aggregate().expect("exact aggregate");
        assert_eq!(exact.evaluate(ExactAggregateOp::CountStar), Some(Value::BigInt(3)));
        assert_eq!(exact.evaluate(ExactAggregateOp::Sum(0)), Some(Value::HugeInt(60)));

        let source = table
            .create_scanner(
                &txn,
                &ScanRequest { columns: vec![1], limit: Some(2), ..Default::default() },
            )
            .expect("scan");
        let plan = source.prepare(&ScanHints::default()).expect("prepare");
        assert_eq!(plan.estimated_rows, Some(3));
        let mut cursor = source.init_local().expect("cursor");
        let mut out = Chunk::empty(&[LogicalType::Varchar]);
        assert_eq!(cursor.next_chunk(&mut out).expect("next"), ScanStatus::HaveMore);
        assert_eq!(out.len(), 2);
        assert_eq!(out.value_at(0, 0), Value::Varchar("a".into()));
        assert_eq!(out.value_at(1, 0), Value::Varchar("b".into()));
        assert_eq!(cursor.next_chunk(&mut out).expect("done"), ScanStatus::Finished);
    }
}
