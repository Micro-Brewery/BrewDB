//! Brew's built-in table storage engine (`CaskTable`): rows, uniqueness guards, point/range/prefix
//! lookup caches, and transactional snapshot/mutation primitives.

mod guard;
mod lookup;
mod mutate;
pub(crate) mod rows;
mod rows_mutate;
mod storage;
#[cfg(test)]
mod tests;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use brew_common::{Clustering, Error, Field, IdentifierCompare, LogicalType, Result, SqlState};

use crate::cask::rows::CaskRows;
use brew_storage::MemoryTable;
use brew_storage::RowAccess;
use brew_storage::persisted::ColumnarSnapshot;
use brew_storage::points::Points;

use brew_storage::key_set::{KeySpec, Seen, row_of};

/// Process-wide monotonic counter for [`CaskTable`] internal revisions, frames, and key placings.
static CASK_REVISION: AtomicU64 = AtomicU64::new(1);

/// Returns a monotonic revision number unique within this process.
#[must_use]
pub fn next_cask_revision() -> u64 {
    CASK_REVISION.fetch_add(1, Ordering::Relaxed) + 1
}

/// Refuses a column list that names the same column twice under `compare`.
fn duplicate_check(columns: &[Field], compare: IdentifierCompare) -> Result<()> {
    for (at, column) in columns.iter().enumerate() {
        if columns[..at].iter().any(|held| compare.same(&held.name, &column.name)) {
            return Err(Error::catalog(format!(
                "Column with name {} already exists!",
                column.name
            ))
            .state(SqlState::DUPLICATE_COLUMN)
            .pg(format!("column \"{}\" specified more than once", column.name))
            .unplaced());
        }
    }
    Ok(())
}

/// Brew's built-in table storage engine combining in-memory/persisted [`CaskRows`], uniqueness guards
/// (`Seen`), and point/range/prefix lookup caches (`Points`).
#[derive(Debug, Clone)]
pub struct CaskTable {
    catalog: String,
    schema: String,
    table: String,
    columns: Vec<Field>,
    clustering: Option<Clustering>,
    /// Keys and plain unique indexes, in guard order.
    guards: Vec<KeySpec>,
    /// Plain non-unique indexes for prefix and keyed lookups.
    non_unique_indexes: Vec<Vec<usize>>,
    rows: CaskRows,
    /// Key sets held for each guard, built lazily on the first write that needs them.
    seen: Vec<Option<Seen>>,
    /// Monotonic revision stamped on mutations (synchronized with catalog metadata when attached).
    revision: u64,
    /// Row-numbering frame; preserved by appends and in-place updates, changed when rows shift.
    frame: u64,
    /// Key-placing epoch; preserved when every key stays in its row, bumped when keys move.
    placed: u64,
    /// Cached key-to-row-location lookups.
    points: Points,
    /// Rows appended since the backing file was last written whole.
    drift: usize,
}

impl CaskTable {
    /// Creates an empty in-memory [`CaskTable`].
    ///
    /// # Errors
    ///
    /// Returns a catalog error if two columns have identical names.
    pub fn new(
        catalog: impl Into<String>,
        schema: impl Into<String>,
        table: impl Into<String>,
        columns: Vec<Field>,
    ) -> Result<Self> {
        duplicate_check(&columns, IdentifierCompare::Exact)?;
        let types = columns.iter().map(|column| column.ty.clone()).collect();
        Ok(Self {
            catalog: catalog.into(),
            schema: schema.into(),
            table: table.into(),
            columns,
            clustering: None,
            guards: Vec::new(),
            non_unique_indexes: Vec::new(),
            rows: CaskRows::Memory(MemoryTable::new(types)),
            seen: Vec::new(),
            revision: next_cask_revision(),
            frame: next_cask_revision(),
            placed: next_cask_revision(),
            points: Points::default(),
            drift: 0,
        })
    }

    /// Creates a [`CaskTable`] initialized with the provided [`CaskRows`].
    ///
    /// # Errors
    ///
    /// Returns a catalog error if two columns have identical names.
    pub(crate) fn from_rows(
        catalog: impl Into<String>,
        schema: impl Into<String>,
        table: impl Into<String>,
        columns: Vec<Field>,
        rows: CaskRows,
    ) -> Result<Self> {
        duplicate_check(&columns, IdentifierCompare::Exact)?;
        let clustering = rows.stored().and_then(|reader| reader.clustering().cloned());
        Ok(Self {
            catalog: catalog.into(),
            schema: schema.into(),
            table: table.into(),
            columns,
            clustering,
            guards: Vec::new(),
            non_unique_indexes: Vec::new(),
            rows,
            seen: Vec::new(),
            revision: next_cask_revision(),
            frame: next_cask_revision(),
            placed: next_cask_revision(),
            points: Points::default(),
            drift: 0,
        })
    }

    /// Opens a [`CaskTable`] backed by a committed [`ColumnarSnapshot`] snapshot.
    ///
    /// # Errors
    ///
    /// Returns an error if the reader's schema has duplicate column names or its overlay cannot be
    /// initialized.
    pub fn from_persisted(
        catalog: impl Into<String>,
        schema: impl Into<String>,
        table: impl Into<String>,
        reader: Arc<dyn ColumnarSnapshot>,
        guards: Vec<KeySpec>,
        non_unique_indexes: Vec<Vec<usize>>,
    ) -> Result<Self> {
        let columns = reader.fields().to_vec();
        duplicate_check(&columns, IdentifierCompare::Exact)?;
        let clustering = reader.clustering().cloned();
        let rows = CaskRows::of_file(reader)?;
        let seen = vec![None; guards.len()];
        Ok(Self {
            catalog: catalog.into(),
            schema: schema.into(),
            table: table.into(),
            columns,
            clustering,
            guards,
            non_unique_indexes,
            rows,
            seen,
            revision: next_cask_revision(),
            frame: next_cask_revision(),
            placed: next_cask_revision(),
            points: Points::default(),
            drift: 0,
        })
    }

    /// Owning catalog (database) name.
    #[must_use]
    pub fn catalog_name(&self) -> &str {
        &self.catalog
    }

    /// Owning schema name.
    #[must_use]
    pub fn schema_name(&self) -> &str {
        &self.schema
    }

    /// Unqualified table name.
    #[must_use]
    pub fn table_name(&self) -> &str {
        &self.table
    }

    /// Column schema in order.
    #[must_use]
    pub fn columns(&self) -> &[Field] {
        &self.columns
    }

    /// Column logical types in order.
    #[must_use]
    pub fn types(&self) -> Vec<LogicalType> {
        self.columns.iter().map(|column| column.ty.clone()).collect()
    }

    /// Finds a column index by name, preferring an exact byte match over a case-insensitive match.
    #[must_use]
    pub fn column_index(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|column| column.name == name).or_else(|| {
            self.columns
                .iter()
                .position(|column| IdentifierCompare::CaseInsensitive.same(&column.name, name))
        })
    }

    /// Declared clustering order, if any.
    #[must_use]
    pub fn clustering(&self) -> Option<&Clustering> {
        self.clustering.as_ref()
    }

    /// Active uniqueness guards (primary/unique keys followed by plain unique indexes).
    #[must_use]
    pub fn guards(&self) -> &[KeySpec] {
        &self.guards
    }

    /// Plain non-unique indexes for prefix and keyed lookups.
    #[must_use]
    pub fn non_unique_indexes(&self) -> &[Vec<usize>] {
        &self.non_unique_indexes
    }

    /// Current visible rows.
    #[must_use]
    pub fn rows(&self) -> &dyn RowAccess {
        &self.rows
    }

    /// Monotonic revision number.
    #[must_use]
    pub fn revision(&self) -> u64 {
        self.revision
    }

    /// Current row-numbering frame.
    #[must_use]
    pub fn frame(&self) -> u64 {
        self.frame
    }

    /// Key-placing epoch; preserved when every key stays in its row, bumped when keys move.
    #[must_use]
    pub fn placed(&self) -> u64 {
        self.placed
    }

    /// Rows appended since the backing file was last written whole.
    #[must_use]
    pub fn drift(&self) -> usize {
        self.drift
    }

    /// Updates [`Self::drift`] after a checkpoint.
    pub fn set_drift(&mut self, drift: usize) {
        self.drift = drift;
    }

    /// Adopts `frame` as the row-numbering frame for a rebuilt table preserving row positions.
    pub fn renumber_as(&mut self, frame: u64) {
        self.frame = frame;
    }

    /// Sets the revision number so catalog metadata and storage remain in lockstep.
    pub fn set_revision(&mut self, revision: u64) {
        self.revision = revision;
    }

    /// Renames the table.
    pub fn set_name(&mut self, table: String) {
        self.table = table;
    }

    /// Updates the declared clustering order.
    pub fn set_clustering(&mut self, clustering: Option<Clustering>) {
        self.clustering = clustering;
    }

    /// Replaces the column schema metadata.
    pub fn set_columns(&mut self, columns: Vec<Field>) {
        self.columns = columns;
    }

    /// Synchronizes guard and non-unique index definitions, clearing cached key sets and points.
    pub fn sync_indexes(&mut self, guards: Vec<KeySpec>, non_unique_indexes: Vec<Vec<usize>>) {
        self.guards = guards;
        self.non_unique_indexes = non_unique_indexes;
        self.seen = vec![None; self.guards.len()];
        self.points = Points::default();
    }

    /// Sets `revision`, advances key placing, and drops cached point lookups.
    pub fn touch(&mut self, revision: u64) {
        self.revision = revision;
        self.placed = next_cask_revision();
        self.points = Points::default();
    }

    /// Sets `revision` while keeping the current key placing and point lookups.
    pub fn touch_rows(&mut self, revision: u64) {
        self.revision = revision;
    }

    /// Updates columns, guards, and non-unique indexes, marking primary key columns `NOT NULL` and
    /// validating existing rows against every guard.
    ///
    /// # Errors
    ///
    /// Returns an error if a key names an out-of-bounds column or existing rows violate any guard.
    pub fn set_guards(
        &mut self,
        mut columns: Vec<Field>,
        guards: Vec<KeySpec>,
        non_unique_indexes: Vec<Vec<usize>>,
    ) -> Result<()> {
        for key in &guards {
            for &column in &key.columns {
                let Some(field) = columns.get_mut(column) else {
                    return Err(Error::internal(format!("a key over column {column}")));
                };
                if key.primary {
                    field.not_null = true;
                }
            }
        }
        self.columns = columns;
        self.guards = guards;
        self.non_unique_indexes = non_unique_indexes;
        self.seen = vec![None; self.guards.len()];
        self.points = Points::default();
        let seen = self.appended_keys(&[], false)?;
        self.hold_keys(seen);
        Ok(())
    }

    /// Validates that no existing row holds a `NULL` in `column`.
    ///
    /// # Errors
    ///
    /// Returns a `NOT NULL` constraint error naming the first offending row, or an error if rows
    /// cannot be read.
    pub fn validate_not_null(&self, column: usize) -> Result<()> {
        let Some(field) = self.columns.get(column) else {
            return Err(Error::internal(format!("column index {column} out of bounds")));
        };
        let all: Vec<usize> = (0..self.columns.len()).collect();
        for at in 0..self.rows.chunk_count() {
            let chunk = self.rows.read(at, &[column])?;
            let vector = chunk.column(0)?;
            let found = if vector.never_null() {
                None
            } else {
                (0..vector.len()).find(|&row| vector.is_null_at(row))
            };
            if let Some(row) = found {
                let full = self.rows.read_selected(at, &all, &[row as u32])?;
                return Err(self.null_in(&field.name, &row_of(&full, 0)?));
            }
        }
        Ok(())
    }

    /// Validates existing rows before adding a new `PRIMARY KEY` or `UNIQUE` key/index over
    /// `columns`.
    ///
    /// # Errors
    ///
    /// Returns a constraint error if `primary` is true and any existing row has a `NULL` in
    /// `columns`, or if existing rows contain duplicate key values.
    pub fn validate_new_key(&self, columns: &[usize], primary: bool) -> Result<()> {
        let names = |cols: &[usize]| {
            cols.iter().map(|&at| self.columns[at].name.as_str()).collect::<Vec<_>>()
        };
        if primary {
            for chunk in 0..self.rows.chunk_count() {
                let chunk = self.rows.read(chunk, columns)?;
                for at in 0..columns.len() {
                    let vector = chunk.column(at)?;
                    if !vector.never_null() && (0..vector.len()).any(|row| vector.is_null_at(row)) {
                        return Err(Error::constraint(format!(
                            "NOT NULL constraint failed: \"PRIMARY_{}_{}\"",
                            self.table,
                            names(columns).join("_")
                        )));
                    }
                }
            }
        }
        let key = KeySpec { columns: columns.to_vec(), primary };
        if self.stored_keys(&key).is_err() {
            return Err(Error::constraint("Data contains duplicates on indexed column(s)"));
        }
        Ok(())
    }

    /// Materializes a persisted table's rows into memory (for `ALTER TABLE` operations that change
    /// schema or table identity relative to the backing file).
    ///
    /// # Errors
    ///
    /// Returns an error if reading persisted chunks or rebuilding in-memory rows fails.
    pub fn materialize_if_persisted(&mut self, workers: usize) -> Result<()> {
        if matches!(self.rows, CaskRows::Memory(_)) {
            return Ok(());
        }
        let all: Vec<usize> = (0..self.columns.len()).collect();
        let mut held = Vec::with_capacity(self.rows.chunk_count());
        for at in 0..self.rows.chunk_count() {
            held.push(self.rows.read(at, &all)?);
        }
        self.reset_seen();
        self.replace_all(held, workers)
    }

    /// Drops cached uniqueness key sets so they are rebuilt lazily on the next write.
    pub fn reset_seen(&mut self) {
        self.seen = vec![None; self.guards.len()];
    }
}
