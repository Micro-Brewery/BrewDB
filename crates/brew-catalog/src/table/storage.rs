//! Storage trait implementations and statistics facades on [`Table`].

use std::sync::Arc;

use brew_common::bounds::Frequencies;
use brew_common::stat::{Provenance, Stat};
use brew_common::{ColumnFacts, Field, Result};
use brew_storage::engine::TableStorage;
use brew_storage::memory_engine::MemoryTableStorage;
use brew_storage::persisted::StoredPart;

use super::{Rows, Table};

impl Table {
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
    /// Empty for a table with no file behind it, and for the memory half of a table that has both.
    /// A chunk that has not been written yet has no encoding to report, because the encoder has not
    /// run on it and will not until a checkpoint, so the honest answer is no rows rather than a row
    /// claiming the chunk is stored plain.
    ///
    /// # Errors
    ///
    /// If the column is outside the schema, or a page the reader has to open is invalid.
    pub fn stored(&self, column: usize) -> Result<Vec<StoredPart>> {
        self.rows.stored_parts(column)
    }

    /// How many rows hold each value of each column, named, for the planner to ask.
    ///
    /// Here rather than on [`Rows`] for the reason [`Table::distincts`] is: half of it needs the
    /// column names and a table in memory keeps only its types.
    ///
    /// A file answers out of the synopsis its writer stored, which for a wide column is the leading
    /// values and a bound on the rest. A table in memory answers out of the tally `brew_storage`
    /// built as the rows arrived, which is every value of a narrow column and nothing for a wide one.
    /// The two are different shapes of the same fact and the estimator reads them through one trait.
    #[must_use]
    pub fn frequencies(&self) -> Option<Arc<dyn Frequencies>> {
        self.rows.frequencies_named(&self.columns)
    }

    /// Whether the declaration this table holds is the one its stored file already records.
    ///
    /// False for a table in memory, which has nothing stored to agree with. What a checkpoint asks
    /// before deciding it has nothing to do: a table whose rows are all already in the file still
    /// needs rewriting if somebody declared an order since it was written, and comparing the table
    /// names alone would miss that and lose the declaration without a word.
    #[must_use]
    pub fn clustering_is_stored(&self) -> bool {
        match &self.rows {
            // A table with rows in memory has rows the file does not, so the file is going to be
            // written again whatever the declaration says, and answering false here says so once.
            Rows::Memory(_) | Rows::Grown(_, _) => false,
            Rows::Masked(_, _, rows) if !rows.is_empty() => false,
            // Rows taken out of an order leave the rest in it, so a table with rows gone keeps the
            // declaration its file was written under. Rows an update wrote need not.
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
    ///
    /// What a checkpoint asks before it carries an entry forward or extends it, since either keeps
    /// the declaration the entry has. Not [`Self::clustering_is_stored`], which is false for any
    /// table with rows the file does not have, and would write every such table again whole.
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
    ///
    /// Here rather than on [`Rows`] because half of it needs the column names and only this type has
    /// them for both kinds of table: a file keeps its own schema and a table in memory keeps only
    /// its types, so the names of a memory table's columns are in the catalog entry and nowhere
    /// else.
    ///
    /// A file answers from a dictionary or, failing that, from the span between the two ends of an
    /// integer column, which is a ceiling and comes back certified. A table in memory answers from
    /// the sketch `count.rs` built as the rows arrived, exact for a column under the sketch's k and
    /// estimated at about one and a half percent above it. A column neither of them can say anything
    /// about is left out, and a column left out is the estimator's `Unknown`.
    #[must_use]
    pub fn distincts(&self) -> Vec<(String, Stat<u64>)> {
        self.rows.distincts_named(&self.columns)
    }
}

impl brew_storage::datasource::TableStatistics for Table {
    fn row_count(&self) -> Option<Stat<u64>> {
        u64::try_from(self.rows.len())
            .ok()
            .map(|value| Stat::exact(value, Provenance::RowCount))
    }

    fn zones(&self) -> Option<Arc<dyn brew_common::bounds::Zones>> {
        self.rows.zones()
    }

    fn frequencies(&self) -> Option<Arc<dyn Frequencies>> {
        self.rows.frequencies()
    }

    fn column_facts(&self) -> Option<Arc<ColumnFacts>> {
        self.rows.facts()
    }
}

impl TableStorage for Table {
    fn backend_name(&self) -> &'static str {
        match &self.rows {
            Rows::Memory(_) => "memory",
            Rows::Native(_) | Rows::Grown(_, _) | Rows::Masked(_, _, _) => "native",
        }
    }

    fn catalog_name(&self) -> &str {
        &self.name.catalog
    }

    fn schema_name(&self) -> &str {
        &self.name.schema
    }

    fn table_name(&self) -> &str {
        &self.name.table
    }

    fn schema(&self) -> &[Field] {
        self.columns()
    }

    fn column_index(&self, name: &str) -> Option<usize> {
        self.column_index(name)
    }

    fn rows(&self) -> Option<&Rows> {
        Some(self.rows())
    }

    fn revision(&self) -> u64 {
        self.revision
    }

    fn statistics(&self) -> &dyn brew_storage::datasource::TableStatistics {
        self
    }

    fn capabilities(&self) -> brew_storage::datasource::ScanCapabilities {
        self.as_storage().capabilities()
    }

    fn create_scan(
        &self,
        txn: &brew_storage::engine::TxnContext,
        request: &brew_storage::datasource::ScanRequest,
    ) -> Result<Arc<dyn brew_storage::datasource::DataSource>> {
        self.as_storage().create_scan(txn, request)
    }

    fn create_writer(
        &self,
        txn: &brew_storage::engine::TxnContext,
    ) -> Result<Box<dyn brew_storage::engine::TableWriter>> {
        self.as_storage().create_writer(txn)
    }

    fn row_lookup(&self) -> Option<Arc<dyn brew_storage::engine::RowLookup>> {
        self.as_storage().row_lookup()
    }

    fn exact_aggregate(&self) -> Option<Arc<dyn brew_storage::engine::ExactAggregate>> {
        self.as_storage().exact_aggregate()
    }

    fn key_relation(&self, name: &str) -> Option<Arc<dyn brew_storage::engine::KeyRelation>> {
        self.as_storage().key_relation(name)
    }
}
