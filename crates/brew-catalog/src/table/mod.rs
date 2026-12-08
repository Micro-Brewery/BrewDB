//! A table: a name, some columns, and the rows.

mod alter;
mod codec;
mod guard;
mod lookup;
mod metadata;
mod mutate;
mod storage;
#[cfg(test)]
mod tests;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use brew_common::{
    Clustering, DeclaredType, Error, Field, IdentifierCompare, LogicalType, Result, SqlState,
};
use brew_storage::MemoryTable;
use brew_storage::persisted::PersistedTable;

use crate::catalog::DETACHED;
use crate::keys::{ForeignKey, Identity, Key, Seen};
use crate::name::{QualifiedName, same_name};
use crate::points::Points;

pub use brew_storage::rows::{CodedRows, Rows, StablePairCodes};
pub use guard::{null_in, row_of};
pub(crate) use guard::pg_text;

/// Where table revisions are counted from, one counter for the process.
///
/// One counter rather than one per catalog, because a transaction compares a table in the catalog
/// it took a snapshot of with the same table in the committed catalog, and the two catalogs count
/// their own changes apart from that point on. A number drawn here is never drawn again, so two
/// tables with the same revision are the same rows.
static REVISION: AtomicU64 = AtomicU64::new(1);

/// A revision nothing has been given yet.
#[must_use]
pub fn next_revision() -> u64 {
    REVISION.fetch_add(1, Ordering::Relaxed) + 1
}

/// The last revision handed out, which a snapshot keeps to tell the changes made after it from the
/// ones made before.
#[must_use]
pub fn revision_now() -> u64 {
    REVISION.load(Ordering::Relaxed)
}

/// Refuses a column list that names the same column twice.
///
/// Exported because the binder makes the same check before anything is created. `CREATE OR REPLACE
/// TABLE` drops the old table on its way to creating the new one, so a check that only happened
/// inside [`Table::new`] would report the duplicate after the old table was already gone.
///
/// The names are compared by the rule of the session that writes the list. The error has the
/// text of DuckDB and the SQLSTATE and the text of PostgreSQL.
///
/// # Errors
///
/// If two of the columns have the same name.
pub fn duplicate_check(columns: &[Field], compare: IdentifierCompare) -> Result<()> {
    for (at, column) in columns.iter().enumerate() {
        if columns[..at].iter().any(|held| compare.same(&held.name, &column.name)) {
            // The one that arrived second is the one named, spelled the way it was written rather
            // than the way the first one was. `CREATE TABLE t (Abc INTEGER, aBC VARCHAR)` says aBC.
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

/// One table.
///
/// The rows are a [`MemoryTable`] because that is what M0 has. When the storage format arrives the
/// field changes and this type does not, which is the reason the catalog holds the rows behind a
/// handle rather than being the rows.
#[derive(Debug, Clone)]
pub struct Table {
    name: QualifiedName,
    columns: Vec<Field>,
    rows: Rows,
    /// What `duckdb_tables()` reports as `table_oid`, stamped by the catalog when this goes in.
    oid: i64,
    /// The order the rows are meant to be stored in, if anybody declared one.
    ///
    /// Held here and written into the native file at checkpoint, and read back out of the file
    /// when the table is bound from one. A table in memory keeps the declaration and nothing acts
    /// on it yet, which is the whole point: the declaration is what a checkpoint needs in order to
    /// not throw the order away, and the loader that honours it is the next piece.
    clustering: Option<Clustering>,
    /// The primary key and the unique constraints, checked on every write.
    keys: Vec<Key>,
    /// The keys held for each of `keys`, built by the first write that needs them.
    seen: Vec<Option<Seen>>,
    /// The `DEFAULT` of each column as the SQL of its expression, or empty when no column has one.
    defaults: Vec<Option<String>>,
    /// The PostgreSQL type each column was declared with, or empty when no column has one.
    types: Vec<Option<DeclaredType>>,
    /// The expression of each generated column as SQL, or empty when no column is one. The value
    /// is worked out when a row is written and kept like any other, so a read is a read.
    generated: Vec<Option<String>>,
    /// The collation each column was declared with, as written, or empty when no column has one.
    collations: Vec<Option<String>>,
    /// Which columns are identity columns, or empty when no column is one.
    identities: Vec<Option<Identity>>,
    /// The SQL of each `CHECK` constraint, in the order written.
    checks: Vec<String>,
    /// The foreign keys this table's rows have to meet, in the order written.
    foreign: Vec<ForeignKey>,
    /// The constraints in the order they were written, as far as that is known.
    order: Vec<crate::Constraint>,
    /// The keys written as constraints of the table, `PRIMARY KEY (a)`, rather than on a column,
    /// by place in `keys`. Only `duckdb_tables().sql` tells the two apart.
    apart: Vec<usize>,
    /// The indexes over it, in the order they were created.
    indexes: Vec<crate::Index>,
    /// The sequences its defaults call `nextval` on, which it depends on the way the pin records it:
    /// a `DROP SEQUENCE` without `CASCADE` is refused while this table is there.
    sequences: Vec<QualifiedName>,
    /// Which version of the rows this is, drawn from [`next_revision`] whenever the catalog hands
    /// the table out to be changed. A clone keeps it, so a transaction can tell whether the
    /// committed table is still the one its snapshot holds.
    revision: u64,
    /// Which numbering of the rows this is. An append or an update in place keeps every row where
    /// it was, and anything else draws a new one, so two tables with the same frame agree on what
    /// row number `n` means for every row both of them have.
    frame: u64,
    /// Which placing of the keys this is. A write that leaves every key in the row it was in, an
    /// update of other columns where the rows are or an append, keeps it, and anything else draws
    /// a new one, which is what tells `points` to look again.
    placed: u64,
    /// Where the row of each key is, built the first time a lookup by key asks.
    points: Points,
    /// Rows appended to the file behind it since the file last held it written whole, which is
    /// when its statistics and links were last built. A checkpoint that extends the table adds
    /// to it and one that writes it whole sets it back to nought, see [`Table::drift`].
    drift: usize,
}

impl Table {
    /// A table with no rows in it.
    ///
    /// # Errors
    ///
    /// If two columns have the same bytes as their name, which would make a column reference
    /// ambiguous in a way no error message could explain later. The binder compares the names by
    /// the rule of the session before this, so a DuckDB session refuses `a` and `A` there. A
    /// PostgreSQL session can make a table with both `"a"` and `"A"`, so the table itself only
    /// refuses the same bytes twice.
    pub fn new(name: QualifiedName, columns: Vec<Field>) -> Result<Self> {
        duplicate_check(&columns, IdentifierCompare::Exact)?;
        let types = columns.iter().map(|column| column.ty.clone()).collect();
        Ok(Self {
            name,
            columns,
            rows: Rows::Memory(MemoryTable::new(types)),
            oid: DETACHED,
            clustering: None,
            keys: Vec::new(),
            seen: Vec::new(),
            indexes: Vec::new(),
            defaults: Vec::new(),
            types: Vec::new(),
            generated: Vec::new(),
            collations: Vec::new(),
            identities: Vec::new(),
            checks: Vec::new(),
            foreign: Vec::new(),
            order: Vec::new(),
            apart: Vec::new(),
            sequences: Vec::new(),
            revision: next_revision(),
            frame: next_revision(),
            placed: next_revision(),
            points: Points::default(),
            drift: 0,
        })
    }

    /// A table whose stripes are read from one committed native file.
    ///
    /// # Errors
    ///
    /// If the reader's stored schema has duplicate column names.
    pub fn native(name: QualifiedName, reader: Arc<dyn PersistedTable>) -> Result<Self> {
        let columns = reader.fields().to_vec();
        duplicate_check(&columns, IdentifierCompare::Exact)?;
        let clustering = reader.clustering().cloned();
        let stored = reader.constraints();
        let (keys, foreign) = codec::restored(&name, stored);
        let (defaults, generated) = codec::restored_generated(stored);
        let types = stored.types.clone();
        let identities = codec::restored_identities(stored, columns.len());
        let checks = stored.checks.clone();
        let order = codec::restored_order(stored);
        let apart = codec::restored_apart(stored);
        let indexes = codec::restored_indexes(stored);
        Ok(Self {
            name,
            columns,
            rows: Rows::of_file(reader)?,
            oid: DETACHED,
            clustering,
            // Not read into sets here. A key's set is built from the rows the first time a write
            // asks for it, so opening a file of a hundred million keyed rows reads none of them.
            seen: vec![
                None;
                keys.len()
                    + indexes.iter().filter(|index| index.unique && index.plain).count()
            ],
            keys,
            indexes,
            defaults,
            types,
            generated,
            collations: Vec::new(),
            identities,
            checks,
            foreign,
            order,
            apart,
            sequences: Vec::new(),
            revision: next_revision(),
            frame: next_revision(),
            placed: next_revision(),
            points: Points::default(),
            drift: 0,
        })
    }

    /// The number the catalog tables join on, and [`DETACHED`] for a table not in a catalog.
    #[must_use]
    pub fn oid(&self) -> i64 {
        self.oid
    }

    /// Stamps the oid, which only [`crate::Catalog::create_table`] does.
    pub(crate) fn stamp(&mut self, oid: i64) {
        self.oid = oid;
    }

    /// Stamps an oid on each index read back out of a file, drawn from `next`.
    pub(crate) fn stamp_indexes(&mut self, mut next: impl FnMut() -> i64) {
        for index in &mut self.indexes {
            index.oid = next();
        }
    }

    /// The three part name.
    #[must_use]
    pub fn name(&self) -> &QualifiedName {
        &self.name
    }

    /// The columns, in order.
    #[must_use]
    pub fn columns(&self) -> &[Field] {
        &self.columns
    }

    /// The column types, in order.
    #[must_use]
    pub fn types(&self) -> Vec<LogicalType> {
        self.columns.iter().map(|column| column.ty.clone()).collect()
    }

    /// Where a column sits, by name. A column with the same bytes comes first, and then a column
    /// whose name differs only in case.
    ///
    /// A table that a PostgreSQL session made can have `"A"` and `a` as two columns, and the plan
    /// names each scanned column by its stored name. So the exact match must win. A DuckDB table
    /// has no two names that differ only in case, so for it the order changes nothing.
    #[must_use]
    pub fn column_index(&self, name: &str) -> Option<usize> {
        self.columns
            .iter()
            .position(|column| column.name == name)
            .or_else(|| self.columns.iter().position(|column| same_name(&column.name, name)))
    }

    /// The rows.
    #[must_use]
    pub fn rows(&self) -> &Rows {
        &self.rows
    }

    /// The order the rows are meant to be stored in, if one was declared.
    #[must_use]
    pub fn clustering(&self) -> Option<&Clustering> {
        self.clustering.as_ref()
    }

    /// Declares the order the rows are meant to be stored in, or clears the declaration.
    ///
    /// Takes effect at the next checkpoint. Nothing reorders the rows that are already here, and
    /// nothing claims they are in this order: a declaration says what the table is for, and the
    /// engine keeps its own per fragment ranges for what the table actually is.
    ///
    /// # Errors
    ///
    /// If the declaration names a column this table does not have, or names one twice.
    pub fn cluster_by(&mut self, clustering: Option<Clustering>) -> Result<()> {
        self.clustering = match clustering {
            None => None,
            // Rebuilt against this table's columns rather than trusted, since the caller built it
            // from a name list and a stale one would store a column index off the end.
            Some(asked) => Some(asked.checked(&self.columns)?),
        };
        Ok(())
    }

    /// Which version of the rows this is. See the field.
    #[must_use]
    pub fn revision(&self) -> u64 {
        self.revision
    }

    /// Which numbering of the rows this is. See the field.
    #[must_use]
    pub fn frame(&self) -> u64 {
        self.frame
    }

    /// Rows appended to the file behind this table since the file last held it written whole.
    ///
    /// An extended table has no frequencies, distinct counts or links for the rows it was
    /// extended with, so it has none at all, and a checkpoint that finds this, the rows appended
    /// since and the rows gone together past a tenth of the table writes it whole again, which
    /// builds them. The count is kept for as long as the process runs. A table opened from a file
    /// starts at nought, so the rows a file was extended with before it was opened are not
    /// counted, and only cost a later rebuild some delay.
    #[must_use]
    pub fn drift(&self) -> usize {
        self.drift
    }

    /// Sets what [`Self::drift`] says, which only a checkpoint knows.
    pub fn set_drift(&mut self, drift: usize) {
        self.drift = drift;
    }

    /// Takes the numbering of the rows `frame` names, for a table built again with the same rows in
    /// the same places as the one that had it, so a transaction that read that one still finds
    /// its rows by number.
    pub fn renumber_as(&mut self, frame: u64) {
        self.frame = frame;
    }

    /// Draws a new revision and a new placing, for a table about to be changed.
    pub(crate) fn touch(&mut self) {
        self.revision = next_revision();
        self.placed = next_revision();
        self.points = Points::default();
    }

    /// Draws a new revision and keeps the placing, for a table about to have columns of a row that
    /// are in no key written where the row is, see [`Self::put_row`].
    pub(crate) fn touch_rows(&mut self) {
        self.revision = next_revision();
    }
}
