//! Storage trait implementations (`TableStorage`, `TableStatistics`, `PointLookup`) and statistics
//! facades on [`CaskTable`].

use std::any::Any;
use std::sync::Arc;

use brew_common::bounds::{Frequencies, Zones};
use brew_common::stat::{Provenance, Stat};
use brew_common::{Clustering, ColumnFacts, Field, Result, Value};
use brew_vector::Chunk;

use crate::cask::rows::CaskRows;
use brew_storage::MemoryTable;
use brew_storage::RowAccess;
use brew_storage::engine::{
    ExactAggregate, PointLookup, RowLookup, RowStorage, RowStorageMut, TableStorage, TableWriter,
    TxnContext,
};
use brew_storage::key_set::{KeySpec, Seen};
use brew_storage::memory_engine::MemoryTableStorage;
use brew_storage::persisted::{ColumnarSnapshot, Constraints, StoredPart};
use brew_storage::points::{Point, Reach, Spot};
use brew_storage::table_scanner::{
    ColumnStatistics, ScanCapabilities, ScanRequest, TableScanner, TableStatistics,
};

use super::CaskTable;

impl CaskTable {
    // An append or a mask invalidates the base reader's row numbering and aggregates.
    fn committed_reader(&self) -> Option<Arc<crate::Reader>> {
        if let CaskRows::Persisted(reader) = &self.rows { Some(reader.clone()) } else { None }
    }

    /// What every stored part of one column is encoded as, which is what `pragma_storage_info`
    /// reports.
    ///
    /// # Errors
    ///
    /// If the column is outside the schema, or a page the reader has to open is invalid.
    pub fn stored(&self, column: usize) -> Result<Vec<StoredPart>> {
        self.rows.stored_parts(column)
    }

    /// How many rows hold each value of each column, named, for the planner to ask.
    #[must_use]
    pub fn frequencies(&self) -> Option<Arc<dyn Frequencies>> {
        self.rows.frequencies_named(&self.columns)
    }

    /// Whether the declaration this table holds is the one its stored file already records.
    #[must_use]
    pub fn clustering_is_stored(&self) -> bool {
        match &self.rows {
            CaskRows::Memory(_) | CaskRows::Grown(_, _) => false,
            CaskRows::Masked(_, _, rows) if !rows.is_empty() => false,
            CaskRows::Masked(reader, gone, _) if gone.is_patched() => {
                reader.clustering().is_none() && self.clustering.is_none()
            }
            CaskRows::Persisted(reader) | CaskRows::Masked(reader, ..) => {
                reader.clustering() == self.clustering.as_ref()
            }
        }
    }

    /// Whether the entry the file has for this table records the declaration the table holds, with
    /// no regard to rows that came since.
    #[must_use]
    pub fn file_declares_clustering(&self) -> bool {
        match &self.rows {
            CaskRows::Memory(_) => false,
            CaskRows::Persisted(reader)
            | CaskRows::Grown(reader, _)
            | CaskRows::Masked(reader, ..) => reader.clustering() == self.clustering.as_ref(),
        }
    }

    /// The columns the rows are stored in ascending order of, which [`CaskRows::ascending`] answers.
    #[must_use]
    pub fn ascending(&self) -> Vec<String> {
        self.rows.ascending()
    }

    /// How many bytes a value of each string column takes on average, which [`CaskRows::widths`]
    /// answers.
    #[must_use]
    pub fn widths(&self) -> Vec<(String, u64)> {
        self.rows.widths()
    }

    /// What the file behind this table knows about its columns, which [`CaskRows::facts`] answers.
    #[must_use]
    pub fn facts(&self) -> Option<Arc<ColumnFacts>> {
        self.rows.facts()
    }

    /// How many distinct values each column holds, named, for the columns something can say.
    #[must_use]
    pub fn distincts(&self) -> Vec<(String, Stat<u64>)> {
        self.rows.distincts_named(&self.columns)
    }

    /// Whether the persisted file behind this table records the same `NOT NULL` flags (`columns`)
    /// and `stored_constraints`. True for a pure in-memory table, which a checkpoint writes whole.
    #[must_use]
    pub fn declared_is_stored(&self, columns: &[Field], stored_constraints: &Constraints) -> bool {
        match &self.rows {
            CaskRows::Memory(_) => true,
            CaskRows::Persisted(reader)
            | CaskRows::Grown(reader, _)
            | CaskRows::Masked(reader, ..) => {
                let stored = reader.fields().iter().map(|field| field.not_null);
                stored.eq(columns.iter().map(|column| column.not_null))
                    && reader.constraints() == stored_constraints
            }
        }
    }
}

impl TableStatistics for CaskTable {
    fn row_count(&self) -> Option<Stat<u64>> {
        u64::try_from(self.rows.len()).ok().map(|value| Stat::exact(value, Provenance::RowCount))
    }

    fn column_statistics(&self, column: &str) -> Option<ColumnStatistics> {
        let at = self.column_index(column)?;
        let null_count =
            self.rows.null_count(at).ok().flatten().map(|n| Stat::exact(n, Provenance::NullCount));
        let distinct_count = self.rows.distinct_provenance().and_then(|source| {
            self.rows.distinct_values(at).ok().flatten().map(|n| Stat::exact(n, source))
        });
        Some(ColumnStatistics { null_count, distinct_count, ..Default::default() })
    }

    fn zones(&self) -> Option<Arc<dyn Zones>> {
        self.rows.zones()
    }

    fn frequencies(&self) -> Option<Arc<dyn Frequencies>> {
        self.rows.frequencies()
    }

    fn column_facts(&self) -> Option<Arc<ColumnFacts>> {
        self.rows.facts()
    }

    fn distincts(&self) -> Vec<(String, Stat<u64>)> {
        CaskTable::distincts(self)
    }

    fn ascending(&self) -> Vec<String> {
        CaskTable::ascending(self)
    }

    fn widths(&self) -> Vec<(String, u64)> {
        CaskTable::widths(self)
    }
}

impl RowStorage for CaskTable {
    fn rows(&self) -> &dyn RowAccess {
        &self.rows
    }

    fn supports_masked_writes(&self) -> bool {
        self.takes_rows()
    }

    fn table_name(&self) -> &str {
        CaskTable::table_name(self)
    }

    fn columns(&self) -> &[Field] {
        CaskTable::columns(self)
    }

    fn column_index(&self, name: &str) -> Option<usize> {
        CaskTable::column_index(self, name)
    }

    fn revision(&self) -> u64 {
        CaskTable::revision(self)
    }

    fn frame(&self) -> u64 {
        CaskTable::frame(self)
    }

    fn placed(&self) -> u64 {
        CaskTable::placed(self)
    }

    fn drift(&self) -> usize {
        CaskTable::drift(self)
    }

    fn clustering(&self) -> Option<&Clustering> {
        CaskTable::clustering(self)
    }

    fn clustering_is_stored(&self) -> bool {
        CaskTable::clustering_is_stored(self)
    }

    fn file_declares_clustering(&self) -> bool {
        CaskTable::file_declares_clustering(self)
    }

    fn declared_is_stored(&self, columns: &[Field], constraints: &Constraints) -> bool {
        CaskTable::declared_is_stored(self, columns, constraints)
    }

    fn stored_parts(&self, column: usize) -> Result<Vec<StoredPart>> {
        CaskTable::stored(self, column)
    }

    fn guards(&self) -> &[KeySpec] {
        CaskTable::guards(self)
    }

    fn non_unique_indexes(&self) -> &[Vec<usize>] {
        CaskTable::non_unique_indexes(self)
    }

    fn takes_rows(&self) -> bool {
        CaskTable::takes_rows(self)
    }

    fn point_keys(&self) -> Vec<&[usize]> {
        CaskTable::point_keys(self)
    }

    fn finds_by(&self, key: &[usize]) -> bool {
        CaskTable::finds_by(self, key)
    }

    fn ranges_by(&self, key: usize) -> bool {
        CaskTable::ranges_by(self, key)
    }

    fn reads_front(&self, front: &[usize], next: Option<usize>) -> bool {
        CaskTable::reads_front(self, front, next)
    }

    fn patched_rows(
        &self,
        numbers: &[u64],
        targets: &[usize],
        values: &[Chunk],
    ) -> Result<Vec<Chunk>> {
        CaskTable::patched_rows(self, numbers, targets, values)
    }

    fn validate_not_null(&self, column: usize) -> Result<()> {
        CaskTable::validate_not_null(self, column)
    }

    fn validate_new_key(&self, columns: &[usize], primary: bool) -> Result<()> {
        CaskTable::validate_new_key(self, columns, primary)
    }

    fn guard_seen(&self, guard_idx: usize) -> Result<Seen> {
        CaskTable::guard_seen(self, guard_idx)
    }
}

impl RowStorageMut for CaskTable {
    fn rows_mut(&mut self) -> &mut MemoryTable {
        CaskTable::rows_mut(self)
    }

    fn append(&mut self, chunk: Chunk) -> Result<()> {
        CaskTable::append(self, chunk)
    }

    fn append_all(&mut self, chunks: Vec<Chunk>, workers: usize) -> Result<()> {
        CaskTable::append_all(self, chunks, workers)
    }

    fn append_committing(&mut self, chunks: Vec<Chunk>, workers: usize) -> Result<()> {
        CaskTable::append_committing(self, chunks, workers)
    }

    fn append_row(&mut self, row: &[Value]) -> Result<()> {
        CaskTable::append_row(self, row)
    }

    fn append_rows(&mut self, rows: &[Vec<Value>]) -> Result<()> {
        CaskTable::append_rows(self, rows)
    }

    fn put_row(
        &mut self,
        spot: Spot,
        targets: &[usize],
        values: &[Value],
        row: &Chunk,
    ) -> Result<bool> {
        CaskTable::put_row(self, spot, targets, values, row)
    }

    fn put_rows(&mut self, numbers: &[u64], rows: &[Chunk]) -> Result<bool> {
        CaskTable::put_rows(self, numbers, rows)
    }

    fn take_rows(&mut self, numbers: &[u64]) -> Result<()> {
        CaskTable::take_rows(self, numbers)
    }

    fn remove_rows(&mut self, numbers: &[u64], workers: usize) -> Result<()> {
        CaskTable::remove_rows(self, numbers, workers)
    }

    fn patch_rows(&mut self, numbers: &[u64], targets: &[usize], rows: &[Chunk]) -> Result<()> {
        CaskTable::patch_rows(self, numbers, targets, rows)
    }

    fn replace_all(&mut self, chunks: Vec<Chunk>, workers: usize) -> Result<()> {
        CaskTable::replace_all(self, chunks, workers)
    }

    fn update_all(&mut self, chunks: Vec<Chunk>, workers: usize) -> Result<()> {
        CaskTable::update_all(self, chunks, workers)
    }

    fn stand_in(&mut self, chunks: Vec<Chunk>, workers: usize) -> Result<Box<dyn RowAccess>> {
        Ok(Box::new(CaskTable::stand_in(self, chunks, workers)?))
    }

    fn put_back(&mut self, rows: Box<dyn RowAccess>) -> Result<()> {
        let rows: Box<dyn Any> = rows;
        let previous = rows
            .downcast::<CaskRows>()
            .map_err(|_| brew_common::Error::internal("incompatible row snapshot"))?;
        CaskTable::put_back(self, *previous);
        Ok(())
    }

    fn commit_snapshot(&mut self, reader: Arc<dyn ColumnarSnapshot>) -> Result<()> {
        CaskTable::commit_snapshot(self, reader)
    }

    fn rebind_snapshot(&mut self, reader: Arc<dyn ColumnarSnapshot>) -> Result<()> {
        CaskTable::rebind_snapshot(self, reader)
    }

    fn refuse_keys_since(&mut self, before: &dyn RowStorage, chunks: &[Chunk]) -> Result<()> {
        CaskTable::refuse_keys_since(self, before, chunks)
    }

    fn settle_keys(&mut self) {
        CaskTable::settle_keys(self);
    }

    fn reset_seen(&mut self) {
        CaskTable::reset_seen(self);
    }

    fn materialize_if_persisted(&mut self, workers: usize) -> Result<()> {
        CaskTable::materialize_if_persisted(self, workers)
    }

    fn set_drift(&mut self, drift: usize) {
        CaskTable::set_drift(self, drift);
    }

    fn renumber_as(&mut self, frame: u64) {
        CaskTable::renumber_as(self, frame);
    }

    fn set_revision(&mut self, revision: u64) {
        CaskTable::set_revision(self, revision);
    }

    fn set_name(&mut self, table: String) {
        CaskTable::set_name(self, table);
    }

    fn set_clustering(&mut self, clustering: Option<Clustering>) {
        CaskTable::set_clustering(self, clustering);
    }

    fn set_columns(&mut self, columns: Vec<Field>) {
        CaskTable::set_columns(self, columns);
    }

    fn sync_indexes(&mut self, guards: Vec<KeySpec>, non_unique_indexes: Vec<Vec<usize>>) {
        CaskTable::sync_indexes(self, guards, non_unique_indexes);
    }

    fn set_guards(
        &mut self,
        columns: Vec<Field>,
        guards: Vec<KeySpec>,
        non_unique_indexes: Vec<Vec<usize>>,
    ) -> Result<()> {
        CaskTable::set_guards(self, columns, guards, non_unique_indexes)
    }

    fn touch(&mut self, revision: u64) {
        CaskTable::touch(self, revision);
    }

    fn touch_rows(&mut self, revision: u64) {
        CaskTable::touch_rows(self, revision);
    }
}

impl PointLookup for CaskTable {
    fn point(&self, key: &[usize], values: &[Value], columns: &[usize]) -> Result<Option<Point>> {
        CaskTable::point(self, key, values, columns)
    }

    fn range(
        &self,
        key: usize,
        bound: (Reach, &Value),
        descending: bool,
        limit: usize,
        columns: &[usize],
    ) -> Result<Option<Vec<Chunk>>> {
        CaskTable::range(self, key, bound, descending, limit, columns)
    }

    fn prefix(
        &self,
        front: (&[usize], &[Value]),
        bound: Option<(usize, Reach, &Value)>,
        order: Option<(usize, bool)>,
        limits: (usize, usize),
        columns: &[usize],
    ) -> Result<Option<Vec<Chunk>>> {
        CaskTable::prefix(self, front, bound, order, limits, columns)
    }

    fn spot(
        &self,
        key: &[usize],
        values: &[Value],
        columns: &[usize],
    ) -> Result<Option<Option<(Spot, Chunk)>>> {
        CaskTable::spot(self, key, values, columns)
    }
}

impl TableStorage for CaskTable {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn backend_name(&self) -> &'static str {
        match &self.rows {
            CaskRows::Memory(_) => "memory",
            CaskRows::Persisted(_) | CaskRows::Grown(_, _) | CaskRows::Masked(_, _, _) => "cask",
        }
    }

    fn catalog_name(&self) -> &str {
        &self.catalog
    }

    fn schema_name(&self) -> &str {
        &self.schema
    }

    fn table_name(&self) -> &str {
        &self.table
    }

    fn schema(&self) -> &[Field] {
        self.columns()
    }

    fn column_index(&self, name: &str) -> Option<usize> {
        CaskTable::column_index(self, name)
    }

    fn revision(&self) -> u64 {
        self.revision
    }

    fn statistics(&self) -> &dyn TableStatistics {
        self
    }

    fn capabilities(&self) -> ScanCapabilities {
        // This is queried while binding. Building a memory storage handle here
        // would clone the entire in-memory table just to read six flags.
        let persisted = !matches!(self.rows, CaskRows::Memory(_));
        let stable_ids = self.rows.stored().is_some();
        ScanCapabilities {
            projection_pushdown: true,
            filter_pushdown: persisted,
            limit_pushdown: true,
            late_materialization: stable_ids,
            emits_row_ids: stable_ids,
            preserves_order: true,
        }
    }

    fn create_scanner(
        &self,
        txn: &TxnContext,
        request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>> {
        if let CaskRows::Memory(mem) = &self.rows {
            return MemoryTableStorage::from_table(self.columns.clone(), mem.clone())
                .create_scanner(txn, request);
        }
        crate::engine::scanner(&self.rows, &self.columns, request)
    }

    fn create_writer(&self, txn: &TxnContext) -> Result<Box<dyn TableWriter>> {
        let reader = match &self.rows {
            CaskRows::Persisted(reader) => reader,
            CaskRows::Masked(reader, ..) if self.rows.is_stored() => reader,
            _ => {
                return Err(brew_common::Error::not_implemented(
                    "direct writes require a committed snapshot without local changes",
                ));
            }
        };
        crate::engine::writer(reader.clone(), txn)
    }

    fn row_lookup(&self) -> Option<Arc<dyn RowLookup>> {
        self.committed_reader().map(crate::engine::lookup)
    }

    fn exact_aggregate(&self) -> Option<Arc<dyn ExactAggregate>> {
        if let CaskRows::Memory(mem) = &self.rows {
            return MemoryTableStorage::from_table(self.columns.clone(), mem.clone())
                .exact_aggregate();
        }
        self.committed_reader().map(crate::engine::aggregate)
    }

    fn point_lookup(&self) -> Option<&dyn PointLookup> {
        Some(self)
    }

    fn row_storage(&self) -> Option<&dyn RowStorage> {
        Some(self)
    }

    fn row_storage_mut(&mut self) -> Option<&mut dyn RowStorageMut> {
        Some(self)
    }

    fn clone_storage(&self) -> Option<Arc<dyn TableStorage>> {
        Some(Arc::new(self.clone()))
    }
}
