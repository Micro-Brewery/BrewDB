//! Storage trait implementations (`TableStorage`, `TableStatistics`, `PointLookup`) and statistics
//! facades on [`CaskTable`].

use std::any::Any;
use std::sync::Arc;

use brew_common::bounds::{Frequencies, Zones};
use brew_common::stat::{Provenance, Stat};
use brew_common::{ColumnFacts, Field, Result, Value};
use brew_vector::Chunk;

use brew_storage::datasource::{DataSource, ScanCapabilities, ScanRequest, TableStatistics};
use brew_storage::engine::{
    ExactAggregate, KeyRelation, PointLookup, RowLookup, RowStorage, TableStorage, TableWriter,
    TxnContext,
};
use brew_storage::memory_engine::MemoryTableStorage;
use brew_storage::persisted::{Constraints, StoredPart};
use brew_storage::points::{Point, Reach, Spot};
use brew_storage::rows::Rows;

use super::CaskTable;

impl CaskTable {
    /// Returns a trait-based [`TableStorage`] handle backed by this table's current rows.
    ///
    /// Pure persisted tables delegate directly to [`brew_storage::persisted::PersistedTable::to_table_storage`];
    /// in-memory tables expose a [`MemoryTableStorage`] view.
    #[must_use]
    pub fn as_storage(&self) -> Arc<dyn TableStorage> {
        match &self.rows {
            Rows::Native(reader) => reader.to_table_storage(),
            Rows::Memory(mem) => {
                Arc::new(MemoryTableStorage::from_table(self.columns.clone(), mem.clone()))
            }
            Rows::Grown(reader, _) | Rows::Masked(reader, ..) => reader.to_table_storage(),
        }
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
            Rows::Memory(_) | Rows::Grown(_, _) => false,
            Rows::Masked(_, _, rows) if !rows.is_empty() => false,
            Rows::Masked(reader, gone, _) if gone.is_patched() => {
                reader.clustering().is_none() && self.clustering.is_none()
            }
            Rows::Native(reader) | Rows::Masked(reader, ..) => {
                reader.clustering() == self.clustering.as_ref()
            }
        }
    }

    /// Whether the entry the file has for this table records the declaration the table holds, with
    /// no regard to rows that came since.
    #[must_use]
    pub fn file_declares_clustering(&self) -> bool {
        match &self.rows {
            Rows::Memory(_) => false,
            Rows::Native(reader) | Rows::Grown(reader, _) | Rows::Masked(reader, ..) => {
                reader.clustering() == self.clustering.as_ref()
            }
        }
    }

    /// The columns the rows are stored in ascending order of, which [`Rows::ascending`] answers.
    #[must_use]
    pub fn ascending(&self) -> Vec<String> {
        self.rows.ascending()
    }

    /// How many bytes a value of each string column takes on average, which [`Rows::widths`]
    /// answers.
    #[must_use]
    pub fn widths(&self) -> Vec<(String, u64)> {
        self.rows.widths()
    }

    /// What the file behind this table knows about its columns, which [`Rows::facts`] answers.
    #[must_use]
    pub fn facts(&self) -> Option<Arc<ColumnFacts>> {
        self.rows.facts()
    }

    /// How many distinct values each column holds, named, for the columns something can say.
    #[must_use]
    pub fn distincts(&self) -> Vec<(String, Stat<u64>)> {
        self.rows.distincts_named(&self.columns)
    }

    /// Whether the persisted file behind this table records the same `NOT NULL` flags and
    /// `stored_constraints`. True for a pure in-memory table, which a checkpoint writes whole.
    #[must_use]
    pub fn declared_is_stored(&self, stored_constraints: &Constraints) -> bool {
        match &self.rows {
            Rows::Memory(_) => true,
            Rows::Native(reader) | Rows::Grown(reader, _) | Rows::Masked(reader, ..) => {
                let stored = reader.fields().iter().map(|field| field.not_null);
                stored.eq(self.columns.iter().map(|column| column.not_null))
                    && reader.constraints() == stored_constraints
            }
        }
    }
}

impl TableStatistics for CaskTable {
    fn row_count(&self) -> Option<Stat<u64>> {
        u64::try_from(self.rows.len())
            .ok()
            .map(|value| Stat::exact(value, Provenance::RowCount))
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
    fn rows(&self) -> &Rows {
        &self.rows
    }

    fn supports_masked_writes(&self) -> bool {
        self.takes_rows()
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
            Rows::Memory(_) => "memory",
            Rows::Native(_) | Rows::Grown(_, _) | Rows::Masked(_, _, _) => "native",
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
        self.as_storage().capabilities()
    }

    fn create_scan(&self, txn: &TxnContext, request: &ScanRequest) -> Result<Arc<dyn DataSource>> {
        self.as_storage().create_scan(txn, request)
    }

    fn create_writer(&self, txn: &TxnContext) -> Result<Box<dyn TableWriter>> {
        self.as_storage().create_writer(txn)
    }

    fn row_lookup(&self) -> Option<Arc<dyn RowLookup>> {
        self.as_storage().row_lookup()
    }

    fn exact_aggregate(&self) -> Option<Arc<dyn ExactAggregate>> {
        self.as_storage().exact_aggregate()
    }

    fn key_relation(&self, name: &str) -> Option<Arc<dyn KeyRelation>> {
        self.as_storage().key_relation(name)
    }

    fn point_lookup(&self) -> Option<&dyn PointLookup> {
        Some(self)
    }

    fn row_storage(&self) -> Option<&dyn RowStorage> {
        Some(self)
    }
}
