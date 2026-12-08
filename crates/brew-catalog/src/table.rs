//! A table: a name, some columns, and the rows.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use brew_common::bounds::Frequencies;
use brew_common::stat::{Provenance, Stat};
use brew_common::{
    Clustering, ColumnFacts, DeclaredType, Error, Field, IdentifierCompare, LogicalType, Result,
    SqlState, Value,
};
use brew_storage::MemoryTable;
use brew_storage::engine::TableStorage;
use brew_storage::memory_engine::MemoryTableStorage;
use brew_storage::persisted::{
    Constraints, PersistedTable, StoredForeign, StoredIndex, StoredPart,
};
use brew_vector::{Builder, Chunk, Selection, VECTOR_SIZE, Vector};

use crate::catalog::DETACHED;
pub use brew_storage::rows::{CodedRows, Rows, StablePairCodes};
use crate::gone::Gone;
use crate::held::Held;
use crate::keys::{ForeignKey, Identity, Key, Seen};
use crate::name::{QualifiedName, same_name};
use crate::points::{Edge, Order, Point, Points, Reach, Spot, looks_up};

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
        let (keys, foreign) = restored(&name, stored);
        let (defaults, generated) = restored_generated(stored);
        let types = stored.types.clone();
        let identities = restored_identities(stored, columns.len());
        let checks = stored.checks.clone();
        let order = restored_order(stored);
        let apart = restored_apart(stored);
        let indexes = restored_indexes(stored);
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

    /// The keys, foreign keys, defaults, checks and indexes in the form the file stores them, for a
    /// checkpoint to write.
    ///
    /// # Errors
    ///
    /// If a key names a column past what a file can. A foreign key into another schema is left out,
    /// since a file of one schema has no way to name it, and so is its place in the order.
    pub fn stored_constraints(&self) -> Result<Constraints> {
        let places = |columns: &[usize]| {
            columns
                .iter()
                .map(|&column| u16::try_from(column))
                .collect::<std::result::Result<Vec<u16>, _>>()
                .map_err(|_| Error::internal("a key over a column past what a file can name"))
        };
        let place = |at: usize| {
            u16::try_from(at).map_err(|_| Error::internal("a constraint past what a file can name"))
        };
        let mut stored = Constraints::default();
        for key in &self.keys {
            stored.keys.push((places(&key.columns)?, key.primary));
        }
        // Where each foreign key lands among the stored ones, for the order below.
        let mut kept = Vec::with_capacity(self.foreign.len());
        for foreign in &self.foreign {
            // A file of one schema has no way to name a table in another, and a checkpoint that
            // refused would lose every row to keep one declaration, so this one is left out.
            if !same_name(&foreign.table.schema, &self.name.schema)
                || !same_name(&foreign.table.catalog, &self.name.catalog)
            {
                kept.push(None);
                continue;
            }
            kept.push(Some(stored.foreign.len()));
            stored.foreign.push(StoredForeign {
                columns: places(&foreign.columns)?,
                table: foreign.table.table.clone(),
                referenced: places(&foreign.referenced)?,
            });
        }
        // A generated column keeps its expression where a default would go, marked 7 in the
        // order below, which a build that predates it reads as a default.
        if self.defaults.iter().chain(&self.generated).any(Option::is_some) {
            stored.defaults.clone_from(&self.defaults);
            stored.defaults.resize(self.columns.len(), None);
            for (at, expression) in self.generated.iter().enumerate() {
                if expression.is_some() {
                    stored.defaults[at].clone_from(expression);
                }
            }
        }
        if self.types.iter().any(Option::is_some) {
            stored.types.clone_from(&self.types);
            stored.types.resize(self.columns.len(), None);
        }
        stored.checks.clone_from(&self.checks);
        // A key is 0, or 4 when it was written apart from its columns, a check 1, a foreign key 2
        // and a `NOT NULL` 3.
        for constraint in &self.order {
            let (kind, at) = match *constraint {
                crate::Constraint::Key(at) if self.apart.contains(&at) => (4, at),
                crate::Constraint::Key(at) => (0, at),
                crate::Constraint::Check(at) => (1, at),
                crate::Constraint::Foreign(at) => match kept.get(at).copied().flatten() {
                    Some(at) => (2, at),
                    None => continue,
                },
                crate::Constraint::NotNull(at) => (3, at),
            };
            stored.order.push((kind, place(at)?));
        }
        // An identity column is kept in the same list, 5 for `ALWAYS` and 6 for `BY DEFAULT`, which
        // a build that predates it passes over.
        for (at, identity) in self.identities.iter().enumerate() {
            match identity {
                Some(Identity::Always) => stored.order.push((5, place(at)?)),
                Some(Identity::ByDefault) => stored.order.push((6, place(at)?)),
                None => {}
            }
        }
        for (at, expression) in self.generated.iter().enumerate() {
            if expression.is_some() {
                stored.order.push((7, place(at)?));
            }
        }
        for index in &self.indexes {
            stored.indexes.push(StoredIndex {
                name: index.name.clone(),
                unique: index.unique,
                plain: index.plain,
                columns: places(&index.columns)?,
                expressions: index.expressions.clone(),
                sql: index.sql.clone(),
            });
        }
        Ok(stored)
    }

    /// Returns a trait-based [`TableStorage`] handle backed by this table's current rows.
    ///
    /// Pure persisted tables delegate directly to [`PersistedTable::to_table_storage`]; in-memory
    /// tables expose a [`MemoryTableStorage`] view.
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

    /// Whether the file the rows are in holds what this table is declared with, its keys,
    /// defaults, checks, indexes and which columns refuse nulls. True for a table with no file
    /// behind it, which a checkpoint writes whole anyway.
    ///
    /// # Errors
    ///
    /// If a declaration names a column past what a file can.
    pub fn declared_is_stored(&self) -> Result<bool> {
        match &self.rows {
            Rows::Memory(_) => Ok(true),
            Rows::Native(reader) | Rows::Grown(reader, _) | Rows::Masked(reader, ..) => {
                let stored = reader.fields().iter().map(|field| field.not_null);
                Ok(stored.eq(self.columns.iter().map(|column| column.not_null))
                    && reader.constraints() == &self.stored_constraints()?)
            }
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
        match &self.rows {
            Rows::Memory(_) => Ok(Vec::new()),
            Rows::Native(reader) | Rows::Grown(reader, _) | Rows::Masked(reader, ..) => {
                reader.stored_parts(column)
            }
        }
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
        let Rows::Memory(rows) = &self.rows else { return self.rows.frequencies() };
        Held::of(rows, &self.columns).map(|held| Arc::new(held) as Arc<dyn Frequencies>)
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

    #[must_use]
    pub fn distincts(&self) -> Vec<(String, Stat<u64>)> {
        let Rows::Memory(rows) = &self.rows else { return self.rows.distincts() };
        self.columns
            .iter()
            .enumerate()
            .filter_map(|(at, column)| {
                let (value, exact) = rows.distinct_estimate(at)?;
                let stat = if exact {
                    Stat::exact(value, Provenance::Sketch)
                } else {
                    Stat::estimated(value, Provenance::Sketch)
                };
                Some((column.name.clone(), stat))
            })
            .collect()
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

    /// The row whose key over the columns `key` is `values`, with the columns `columns`, found
    /// where the table noted the key rather than by reading the table, `13-the-point-path.md`.
    ///
    /// `None` when that would not answer what the plan does: `key` is not the columns of one of the
    /// table's keys, or a value is not one [`looks_up`] takes for its column as it is.
    ///
    /// # Errors
    ///
    /// If the rows cannot be read.
    pub fn point(
        &self,
        key: &[usize],
        values: &[Value],
        columns: &[usize],
    ) -> Result<Option<Point>> {
        Ok(self.spot(key, values, columns)?.map(|found| match found {
            Some((_, chunk)) => Point::Found(chunk),
            None => Point::Absent,
        }))
    }

    /// The first `limit` rows in the order of the key over the one column `key` whose key is on
    /// the `reach` side of `value`, the highest key first when `descending`, with the columns
    /// `columns`, read where the table noted the keys rather than by reading the table.
    ///
    /// `None` when that would not answer what the plan does: `key` is not one of the table's keys
    /// on its own, or its column and `value` are not both of the integer types or both `VARCHAR`.
    ///
    /// # Errors
    ///
    /// If the rows cannot be read.
    pub fn range(
        &self,
        key: usize,
        (reach, value): (Reach, &Value),
        descending: bool,
        limit: usize,
        columns: &[usize],
    ) -> Result<Option<Vec<Chunk>>> {
        let Some(field) = self.columns.get(key) else { return Ok(None) };
        let int = matches!(field.ty, LogicalType::Integer | LogicalType::BigInt);
        let bound = match value {
            Value::Integer(value) if int => Edge::Int(i64::from(*value)),
            Value::BigInt(value) if int => Edge::Int(*value),
            Value::Varchar(value) if field.ty == LogicalType::Varchar => Edge::Text(value),
            _ => return Ok(None),
        };
        let Some((which, _)) = self.held(&[key]) else { return Ok(None) };
        if columns.iter().any(|&column| column >= self.columns.len()) {
            return Ok(None);
        }
        let reach = (reach, bound);
        self.points
            .range(which, &self.rows, self.placed, key, reach, descending, limit, columns)
            .map(Some)
    }

    /// Which of the keys and plain unique indexes, in the order of [`Self::guards`], is over the
    /// columns `key` in any order, and its columns in its own order.
    fn held(&self, key: &[usize]) -> Option<(usize, &[usize])> {
        // The same columns in any order, which with as many of them as the key has is each once.
        let same = |held: &[usize]| {
            held.len() == key.len() && held.iter().all(|column| key.contains(column))
        };
        let unique = self.indexes.iter().filter(|index| index.unique && index.plain);
        self.keys
            .iter()
            .map(|held| held.columns.as_slice())
            .chain(unique.map(|index| index.columns.as_slice()))
            .enumerate()
            .find(|(_, held)| same(held))
    }

    /// The keys and plain indexes a read of a range over the front of a key reads through: those of
    /// [`Self::held`] in its order, then the plain indexes that are not unique. Each comes with its
    /// place among them and whether it is a key or a unique index.
    fn fronted(&self) -> impl Iterator<Item = (usize, &[usize], bool)> {
        let unique = self.indexes.iter().filter(|index| index.unique && index.plain);
        let other = self.indexes.iter().filter(|index| !index.unique && index.plain);
        self.keys
            .iter()
            .map(|held| (held.columns.as_slice(), true))
            .chain(unique.map(|index| (index.columns.as_slice(), true)))
            .chain(other.map(|index| (index.columns.as_slice(), false)))
            .enumerate()
            .map(|(which, (columns, unique))| (which, columns, unique))
    }

    /// The first of [`Self::fronted`] whose first columns are `front` in any order, followed by
    /// `next` when there is one, with its place, its columns and whether it is unique.
    fn front_of(&self, front: &[usize], next: Option<usize>) -> Option<(usize, &[usize], bool)> {
        self.fronted().find(|&(_, held, _)| {
            let width = front.len() + usize::from(next.is_some());
            held.len() >= width
                && held[..front.len()].iter().all(|column| front.contains(column))
                && next.is_none_or(|next| held[front.len()] == next)
        })
    }

    /// Whether [`Self::prefix`] can read the rows whose columns `front` are given, through a key or
    /// an index whose next column is `next` when there is one, given values of their types.
    #[must_use]
    pub fn reads_front(&self, front: &[usize], next: Option<usize>) -> bool {
        let distinct = front.iter().enumerate().all(|(at, column)| !front[..at].contains(column));
        !front.is_empty()
            && distinct
            && next.is_none_or(|next| !front.contains(&next) && self.orders_by(next))
            && self.front_of(front, next).is_some()
    }

    /// Whether the normalized form of a key sorts a column the way the plan does, for an order or
    /// a bound on it: integers, dates, timestamps and text by its bytes. A float has two zeros and
    /// any number of NaNs, and the rest are left to the plan.
    fn orders_by(&self, column: usize) -> bool {
        self.columns.get(column).is_some_and(|field| {
            matches!(
                field.ty,
                LogicalType::Boolean
                    | LogicalType::TinyInt
                    | LogicalType::SmallInt
                    | LogicalType::Integer
                    | LogicalType::BigInt
                    | LogicalType::Date
                    | LogicalType::Timestamp
                    | LogicalType::Varchar
            )
        })
    }

    /// The rows whose columns `front` hold `values`, read where a key or a plain index whose
    /// first columns those are holds them rather than by reading the table,
    /// `13-the-point-path.md` section 13.4. With `bound` only the rows whose next column of the key
    /// is on its side of the value, and with `order` at most `limit` of them in the order of that
    /// column, the highest first when it says so. Without `order` the rows come in the table's
    /// order, the first `limit` of them, and only when no more than `most` hold the front.
    ///
    /// `None` when that would not answer what the plan does: no key or plain index fits, a value
    /// is not one [`looks_up`] takes for its column as it is, or see `Points::prefix`.
    ///
    /// # Errors
    ///
    /// If the rows cannot be read.
    pub fn prefix(
        &self,
        (front, values): (&[usize], &[Value]),
        bound: Option<(usize, Reach, &Value)>,
        order: Option<(usize, bool)>,
        (limit, most): (usize, usize),
        columns: &[usize],
    ) -> Result<Option<Vec<Chunk>>> {
        let next = match (bound, order) {
            (Some((bounded, ..)), Some((ordered, _))) if bounded != ordered => return Ok(None),
            (Some((next, ..)), _) | (None, Some((next, _))) => Some(next),
            (None, None) => None,
        };
        let looked = |column: usize, value: &Value| {
            self.columns.get(column).is_some_and(|field| looks_up(value, &field.ty))
        };
        let fits = front.len() == values.len()
            && front.iter().zip(values).all(|(&column, value)| looked(column, value))
            && bound.is_none_or(|(column, _, value)| looked(column, value));
        if !fits
            || !self.reads_front(front, next)
            || columns.iter().any(|&column| column >= self.columns.len())
        {
            return Ok(None);
        }
        let Some((which, held, unique)) = self.front_of(front, next) else { return Ok(None) };
        // In the key's own order.
        let values: Vec<Value> = held[..front.len()]
            .iter()
            .filter_map(|column| front.iter().position(|at| at == column))
            .map(|at| values[at].clone())
            .collect();
        let order = order.map_or(Order::Rows, |(_, descending)| Order::Key(descending));
        self.points.prefix(
            (which, unique),
            &self.rows,
            self.placed,
            held,
            &values,
            bound.map(|(_, reach, value)| (reach, value)),
            order,
            (limit, most),
            columns,
        )
    }

    /// Every column of a key or a plain index, which a write where the row is leaves alone, since
    /// the keys held for the next read would be wrong.
    fn keyed(&self) -> Vec<usize> {
        let mut keyed: Vec<usize> =
            self.fronted().flat_map(|(_, held, _)| held.iter().copied()).collect();
        keyed.sort_unstable();
        keyed.dedup();
        keyed
    }

    /// The columns of each key and plain unique index, each in its own order, which are the keys a
    /// lookup finds rows by and a checkpoint seals into runs, see [`crate::sealed`].
    #[must_use]
    pub fn point_keys(&self) -> Vec<&[usize]> {
        let unique = self.indexes.iter().filter(|index| index.unique && index.plain);
        self.keys
            .iter()
            .map(|held| held.columns.as_slice())
            .chain(unique.map(|index| index.columns.as_slice()))
            .collect()
    }

    /// Whether [`Self::point`] can find a row by the columns `key`, given values of their types.
    #[must_use]
    pub fn finds_by(&self, key: &[usize]) -> bool {
        self.held(key).is_some()
    }

    /// Whether [`Self::range`] can read the rows in the order of the one column `key`, given a
    /// bound of its type.
    #[must_use]
    pub fn ranges_by(&self, key: usize) -> bool {
        let ranged = self.columns.get(key).is_some_and(|field| {
            matches!(field.ty, LogicalType::Integer | LogicalType::BigInt | LogicalType::Varchar)
        });
        ranged && self.held(&[key]).is_some_and(|(_, held)| held == [key])
    }

    /// [`Self::point`], with where the row is beside it, for a write to the row there.
    ///
    /// # Errors
    ///
    /// If the rows cannot be read.
    pub fn spot(
        &self,
        key: &[usize],
        values: &[Value],
        columns: &[usize],
    ) -> Result<Option<Option<(Spot, Chunk)>>> {
        let fits = key.len() == values.len()
            && key.iter().zip(values).all(|(&column, value)| {
                self.columns.get(column).is_some_and(|field| looks_up(value, &field.ty))
            });
        let Some((which, held)) = self.held(key) else { return Ok(None) };
        if !fits || columns.iter().any(|&column| column >= self.columns.len()) {
            return Ok(None);
        }
        // In the key's own order, so one key is always looked up by the same columns.
        let ordered: Vec<Value>;
        let values = if held == key {
            values
        } else {
            ordered = held
                .iter()
                .filter_map(|column| key.iter().position(|at| at == column))
                .map(|at| values[at].clone())
                .collect();
            &ordered
        };
        self.points.seek(which, &self.rows, self.placed, held, values, columns).map(Some)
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

    /// Writes `values` over the columns `targets` of the row at `spot`, which [`Self::spot`]
    /// found, `row` being every column of the row as it reads afterwards. Says whether it could,
    /// and when it could not the table is as it was and the caller takes the long way.
    ///
    /// What an `UPDATE` of one row by its key does, `13-the-point-path.md` section 13.4. Every row
    /// keeps its number and every key its row, so the frame and the placing stay. A column in a
    /// key is not written here, because the keys held for the next write would be wrong.
    ///
    /// # Errors
    ///
    /// If a column that refuses nulls would hold one, or the spot is not a row of the table.
    pub fn put_row(
        &mut self,
        spot: Spot,
        targets: &[usize],
        values: &[Value],
        row: &Chunk,
    ) -> Result<bool> {
        if self.keyed().iter().any(|column| targets.contains(column)) {
            return Ok(false);
        }
        self.refuse_nulls(row)?;
        match &mut self.rows {
            Rows::Memory(rows) => {
                return rows.put_row(spot.part, spot.place as usize, targets, values);
            }
            // A row appended since the file is written where it is in memory.
            Rows::Grown(reader, rows) | Rows::Masked(reader, _, rows)
                if spot.part >= reader.parts() =>
            {
                let part = spot.part - reader.parts();
                return rows.put_row(part, spot.place as usize, targets, values);
            }
            Rows::Native(_) | Rows::Grown(..) | Rows::Masked(..) => {}
        }
        self.patch_kept(&[spot.number], targets, std::slice::from_ref(row))?;
        Ok(true)
    }

    /// Writes `rows`, every column of the table and a row for each of `numbers`, which rise, over
    /// the rows those numbers name, where they are, and says whether it could. When it could not,
    /// some of the rows may be written already, so the caller works on a copy.
    ///
    /// What a commit does with the rows its transaction updated when somebody else committed rows
    /// of the same table since, rather than read every row of the table to write them again. Every
    /// row keeps its number and every key its row, so the frame and the placing stay, and a row
    /// whose key is not the key already there is refused for the same reason [`Self::put_row`]
    /// does not write a column of a key.
    ///
    /// # Errors
    ///
    /// If a column that refuses nulls would hold one, a number is past the table, or there are not
    /// as many rows as numbers.
    ///
    /// # Panics
    ///
    /// Never: the keys it reads back are the ones it read just before.
    pub fn put_rows(&mut self, numbers: &[u64], rows: &[Chunk]) -> Result<bool> {
        if rows.iter().map(Chunk::len).sum::<usize>() != numbers.len() {
            return Err(Error::internal("rows written over with a row short or over"));
        }
        if numbers.is_empty() {
            return Ok(true);
        }
        for chunk in rows {
            self.refuse_nulls(chunk)?;
        }
        let keyed = self.keyed();
        let targets: Vec<usize> =
            (0..self.columns.len()).filter(|column| !keyed.contains(column)).collect();
        let given = || rows.iter().flat_map(|chunk| (0..chunk.len()).map(move |row| (chunk, row)));
        // Where each row is, as a chunk and a place in it, with its key checked against the key
        // there. The key columns of a chunk are read once for all of its rows.
        let mut places = Vec::with_capacity(numbers.len());
        let (mut chunk, mut start) = (0, 0_u64);
        let mut len = self.rows.chunk_len(0)? as u64;
        let mut keys: Option<(usize, Chunk)> = None;
        for (&number, (new, row)) in numbers.iter().zip(given()) {
            while number >= start + len {
                start += len;
                chunk += 1;
                len = self.rows.chunk_len(chunk)? as u64;
            }
            let place = (number - start) as usize;
            if !keyed.is_empty() {
                if keys.as_ref().is_none_or(|(at, _)| *at != chunk) {
                    keys = Some((chunk, self.rows.read(chunk, &keyed)?.settled()?));
                }
                let (_, held) = keys.as_ref().expect("read just above");
                for (at, &column) in keyed.iter().enumerate() {
                    if held.try_value_at(place, at)? != new.try_value_at(row, column)? {
                        return Ok(false);
                    }
                }
            }
            places.push((chunk, place));
        }
        // The rows of a file come first and the rows in memory after them, so the numbers that
        // land in the file are the ones in front. Those are kept beside the file and the others
        // are written where they are.
        let parts = match &self.rows {
            Rows::Memory(_) => 0,
            Rows::Native(reader) | Rows::Grown(reader, _) | Rows::Masked(reader, ..) => {
                reader.parts()
            }
        };
        let filed = places.iter().take_while(|&&(chunk, _)| chunk < parts).count();
        if let Rows::Memory(memory) | Rows::Grown(_, memory) | Rows::Masked(_, _, memory) =
            &mut self.rows
        {
            for (&(chunk, place), (new, row)) in places.iter().zip(given()).skip(filed) {
                let values = targets
                    .iter()
                    .map(|&column| new.try_value_at(row, column))
                    .collect::<Result<Vec<_>>>()?;
                if !memory.put_row(chunk - parts, place, &targets, &values)? {
                    return Ok(false);
                }
            }
        }
        if filed > 0 {
            // The rows are laid end to end and only the first `filed` of them are read.
            self.patch_kept(&numbers[..filed], &targets, rows)?;
        }
        Ok(true)
    }

    /// Replaces an empty mutable table with its committed native snapshot.
    ///
    /// # Errors
    ///
    /// If rows are already present or the stored schema differs from this table.
    pub fn commit_native(&mut self, reader: Arc<dyn PersistedTable>) -> Result<()> {
        if !self.rows.is_empty() {
            return Err(Error::not_implemented(
                "streaming a native insert into a table that already has rows",
            ));
        }
        if reader.fields() != self.columns {
            return Err(Error::internal("a committed native snapshot changed its table schema"));
        }
        self.clustering = reader.clustering().cloned();
        self.rows = Rows::Native(reader);
        // The keys of an empty table, if a write had built them, which are not this table's now.
        self.seen = vec![None; self.guards().len()];
        Ok(())
    }

    /// Points this table at a snapshot of the rows it already holds.
    ///
    /// What a checkpoint does after it has written the file. The rows are not changing, only where
    /// they are read from, which is why this takes a table that has rows where
    /// [`Table::commit_native`] refuses one. The row count is checked rather than trusted, because
    /// a snapshot that lost rows would be a silent deletion and this is the last place to catch it.
    ///
    /// # Errors
    ///
    /// If the snapshot's schema or row count differs from this table's.
    pub fn rebind_native(&mut self, reader: Arc<dyn PersistedTable>) -> Result<()> {
        if reader.fields() != self.columns {
            return Err(Error::internal("a committed native snapshot changed its table schema"));
        }
        let clustering = reader.clustering().cloned();
        let rows = Rows::of_file(reader)?;
        if rows.len() != self.rows.len() {
            return Err(Error::internal("a committed native snapshot changed its row count"));
        }
        // The file is the record, so the declaration comes back from it rather than being kept
        // from before. If the checkpoint did not write what this table asked for, this is where
        // that shows up, as the declaration going away rather than as a claim nothing backs.
        self.clustering = clustering;
        self.rows = rows;
        Ok(())
    }

    /// The rows, to add to.
    ///
    /// This is the way past the constraint check, and the two `append` methods here are the way
    /// through it. A caller that already knows what it is holding, such as the loader that built
    /// the chunk out of a file the table was declared from, can take this one.
    ///
    /// A table read out of a committed file grows an append buffer here, and what comes back is
    /// that buffer rather than the whole table. Rows that were already in the file are not in it
    /// and are not meant to be: reading the table is [`Table::rows`], which puts the two together.
    ///
    /// # Panics
    ///
    /// Never. The branch that would is the committed file that has just been given a buffer.
    pub fn rows_mut(&mut self) -> &mut MemoryTable {
        self.rows.to_append().expect("a table that was just given somewhere to append to")
    }

    /// Adds a chunk, refusing a null in a column that said it would not have one.
    ///
    /// # Errors
    ///
    /// If the chunk does not match the table, or if a `NOT NULL` column is handed a null. DuckDB
    /// raises a constraint error there and so does this, with the same shape of message, because a
    /// program that catches one by its text is a program brew has to not surprise.
    pub fn append(&mut self, chunk: Chunk) -> Result<()> {
        self.refuse_nulls(&chunk)?;
        if !self.guards().is_empty() {
            return self.append_all(vec![chunk], 1);
        }
        self.rows.to_append()?.append(chunk)
    }

    /// Adds every chunk of a finished result, with the statistics taken on up to `workers` threads.
    ///
    /// Every chunk is checked before any of them is kept, so a null in the last chunk leaves the
    /// table as it was rather than holding the rows that came before it.
    ///
    /// # Errors
    ///
    /// The same as [`Self::append`].
    pub fn append_all(&mut self, chunks: Vec<Chunk>, workers: usize) -> Result<()> {
        for chunk in &chunks {
            self.refuse_nulls(chunk)?;
        }
        self.append_checked(chunks, workers, false)
    }

    /// [`Self::append_all`] for the rows a transaction added, going into the committed table when
    /// the commit finds rows committed by others since its snapshot. A key that is already there is
    /// refused in the words the pin fails a commit with.
    ///
    /// # Errors
    ///
    /// The same as [`Self::append`].
    pub fn append_committing(&mut self, chunks: Vec<Chunk>, workers: usize) -> Result<()> {
        for chunk in &chunks {
            self.refuse_nulls(chunk)?;
        }
        self.append_checked(chunks, workers, true)
    }

    fn append_checked(
        &mut self,
        chunks: Vec<Chunk>,
        workers: usize,
        committing: bool,
    ) -> Result<()> {
        self.append_checked_with(chunks, workers, committing, None)
    }

    /// [`Self::append_checked`], with the rows of `chunks` also given as `values` when the caller
    /// has them that way, which the table then takes rather than the chunks.
    fn append_checked_with(
        &mut self,
        chunks: Vec<Chunk>,
        workers: usize,
        committing: bool,
        values: Option<&[Vec<Value>]>,
    ) -> Result<()> {
        let seen = self.appended_keys(&chunks, committing)?;
        let appending = self.points.appending(&chunks)?;
        let before = self.rows.len() as u64;
        // Only the last part can change, a file's rows and its gone rows staying where they are.
        let from = self.rows.chunk_count().saturating_sub(1);
        let appended = self.rows.to_append().and_then(|rows| match values {
            Some(values) => rows.append_rows(values),
            None => rows.append_all(chunks, workers),
        });
        if let Err(error) = appended {
            self.points = Points::default();
            return Err(error);
        }
        self.points.appended(appending, &self.rows, before, from);
        self.hold_keys(seen);
        Ok(())
    }

    /// Swaps every row of the table for these, which is how an `UPDATE` or a `DELETE` lands.
    ///
    /// The rows are checked before the old ones are let go, so a refused null leaves the table as
    /// it was. The new rows live in memory whatever the table was before, and a table that had a
    /// file behind it is one the file no longer describes, which the next checkpoint writes again.
    ///
    /// # Errors
    ///
    /// The same as [`Self::append`].
    pub fn replace_all(&mut self, chunks: Vec<Chunk>, workers: usize) -> Result<()> {
        for chunk in &chunks {
            self.refuse_nulls(chunk)?;
        }
        let seen = self
            .guards()
            .iter()
            .map(|key| Seen::of(&chunks, &self.name, key, &self.columns, true))
            .collect::<Result<Vec<_>>>()?;
        let types = self.columns.iter().map(|field| field.ty.clone()).collect();
        let mut rows = MemoryTable::new(types);
        rows.append_all(chunks, workers)?;
        self.rows = Rows::Memory(rows);
        self.hold_keys(seen);
        self.frame = next_revision();
        Ok(())
    }

    /// [`Self::replace_all`] for rows that are the table's own in the same order, some of them with
    /// new values and perhaps some new ones after them, which is how an `UPDATE` lands. Every row
    /// keeps its number, so the frame does too.
    ///
    /// # Errors
    ///
    /// The same as [`Self::append`], and if there are fewer rows than the table has.
    pub fn update_all(&mut self, chunks: Vec<Chunk>, workers: usize) -> Result<()> {
        let count = chunks.iter().map(Chunk::len).sum::<usize>();
        if count < self.rows.len() {
            return Err(Error::internal("an update in place that lost rows"));
        }
        let frame = self.frame;
        self.replace_all(chunks, workers)?;
        self.frame = frame;
        Ok(())
    }

    /// Whether a `DELETE` can mark rows gone here rather than hand back the rows it keeps.
    ///
    /// A table with a file behind it and no rows beside it can, as long as nothing has to be
    /// checked about the rows that stay. A key is, because [`Self::replace_all`] gathers what the
    /// table holds afterwards for the next write to be checked against, and that is the read of
    /// every row this is here to save.
    #[must_use]
    pub fn takes_rows(&self) -> bool {
        let filed = match &self.rows {
            Rows::Native(_) => true,
            Rows::Masked(_, _, tail) => tail.is_empty(),
            Rows::Memory(_) | Rows::Grown(..) => false,
        };
        filed && self.guards().is_empty()
    }

    /// Takes rows out by their number in the table, which rise, without reading the others.
    ///
    /// The file stays where it is and the rows are marked gone beside it, see [`Rows::Masked`].
    /// Every row after the first one taken moves down, so the frame is new, as it is for
    /// [`Self::replace_all`].
    ///
    /// # Errors
    ///
    /// If the table cannot take rows this way, see [`Self::takes_rows`], or a number is past it.
    pub fn take_rows(&mut self, numbers: &[u64]) -> Result<()> {
        if !self.takes_rows() {
            return Err(Error::internal("rows taken out of a table that keeps them in memory"));
        }
        let (reader, mut gone) = match &self.rows {
            Rows::Native(reader) => (reader.clone(), Gone::none(reader.parts())),
            Rows::Masked(reader, gone, _) => (reader.clone(), Gone::clone(gone)),
            _ => return Err(Error::internal("rows taken out of a table that is not a file")),
        };
        let mut numbers = numbers.iter().copied().peekable();
        let mut start = 0_u64;
        let mut slots = Vec::new();
        for part in 0..reader.parts() {
            let rows = reader.part_rows(part);
            let live = gone.live(part, rows);
            let end = start + (rows - gone.lost(part)) as u64;
            slots.clear();
            while let Some(number) = numbers.next_if(|&number| number < end) {
                let at = number
                    .checked_sub(start)
                    .ok_or_else(|| Error::internal("the rows a delete took out do not rise"))?
                    as usize;
                slots.push(live.as_ref().map_or(at as u32, |live| live[at]));
            }
            if !slots.is_empty() {
                gone.take(part, rows, &slots)?;
            }
            start = end;
        }
        if numbers.next().is_some() {
            return Err(Error::internal("a delete took out a row past the table"));
        }
        // A file with every row gone is an empty table, which memory holds for nothing.
        self.rows = if gone.total() >= reader.row_count() {
            Rows::Memory(MemoryTable::new(self.types()))
        } else if gone.is_empty() && !gone.is_patched() {
            Rows::Native(reader)
        } else {
            Rows::masked(reader, Arc::new(gone))
        };
        self.frame = next_revision();
        Ok(())
    }

    /// Takes the rows `numbers` names out, which rise, whatever holds the table. Every row after
    /// the first one taken moves down, so the frame is new.
    ///
    /// A file's rows are marked gone beside it, see [`Rows::Masked`], and rows in memory are taken
    /// out where they are, see [`MemoryTable::take`], so a delete of a few rows costs those rows and
    /// not a read of the table. The keys of the rows taken come out of the key sets the same way,
    /// see `Seen::forget`, and where the keys are stays built, see `Points::taken`. That is a delete
    /// by key in a table of ten million rows, which used to build all ten million again. A delete of more than a quarter of the rows reads the ones that
    /// stay and puts them back with [`Self::replace_all`], which gives back what the others held,
    /// and so does the table in memory once a quarter of the rows it holds are taken out.
    ///
    /// # Errors
    ///
    /// If a number is past the table or the numbers do not rise.
    pub fn remove_rows(&mut self, numbers: &[u64], workers: usize) -> Result<()> {
        if numbers.is_empty() {
            return Ok(());
        }
        // Where the keys are is noted again below once the rows are out, and is dropped should
        // anything go wrong on the way or the rows be put back some other way.
        let mut points = std::mem::take(&mut self.points);
        if self.takes_rows() || numbers.len().saturating_mul(4) > self.rows.len() {
            self.placed = next_revision();
            return if self.takes_rows() {
                self.take_rows(numbers)
            } else {
                self.keep_rows(numbers, workers)
            };
        }
        let picks = self.picks(numbers)?;
        // The keys of the rows going, read while they are still there.
        let guards = self.guards();
        let mut going = Vec::new();
        for (at, key) in guards.iter().enumerate() {
            if !matches!(self.seen.get(at), Some(Some(_))) {
                continue;
            }
            let mut chunks = Vec::with_capacity(picks.len());
            for (part, positions) in &picks {
                chunks.push(self.rows.read_selected(*part, &key.columns, positions)?);
            }
            going.push((at, key, chunks));
        }
        let filed = match &self.rows {
            Rows::Memory(_) => 0,
            Rows::Native(reader) | Rows::Grown(reader, _) | Rows::Masked(reader, ..) => {
                reader.parts()
            }
        };
        let split = picks.partition_point(|(part, _)| *part < filed);
        // Whether the parts did not stay as they were, which has where they start read again.
        let mut moved = false;
        if split > 0 {
            let (reader, mut gone) = match &self.rows {
                Rows::Native(reader) | Rows::Grown(reader, _) => {
                    (reader.clone(), Gone::none(reader.parts()))
                }
                Rows::Masked(reader, gone, _) => (reader.clone(), Gone::clone(gone)),
                Rows::Memory(_) => return Err(Error::internal("a file part of a table in memory")),
            };
            for (part, positions) in &picks[..split] {
                let rows = reader.part_rows(*part);
                let live = gone.live(*part, rows);
                let slots = positions
                    .iter()
                    .map(|&at| live.as_ref().map_or(at, |live| live[at as usize]))
                    .collect::<Vec<_>>();
                gone.take(*part, rows, &slots)?;
            }
            let empty = Rows::Memory(MemoryTable::new(Vec::new()));
            self.rows = match std::mem::replace(&mut self.rows, empty) {
                Rows::Native(_) if gone.total() >= reader.row_count() => {
                    moved = true;
                    Rows::Memory(MemoryTable::new(self.types()))
                }
                Rows::Native(_) => Rows::masked(reader, Arc::new(gone)),
                Rows::Grown(_, tail) | Rows::Masked(_, _, tail) => {
                    Rows::Masked(reader, Arc::new(gone), tail)
                }
                memory @ Rows::Memory(_) => memory,
            };
        }
        if split < picks.len() {
            let tail = self.rows.to_append()?;
            for (part, positions) in &picks[split..] {
                tail.take(part - filed, positions)?;
            }
            if tail.taken().saturating_mul(4) > tail.len() + tail.taken() {
                let all = (0..tail.width()).collect::<Vec<_>>();
                let chunks = (0..tail.chunk_count())
                    .map(|at| tail.read(at, &all).and_then(Chunk::settled))
                    .filter(|chunk| !matches!(chunk, Ok(chunk) if chunk.is_empty()))
                    .collect::<Result<Vec<_>>>()?;
                let mut rows = MemoryTable::new(tail.types().to_vec());
                rows.append_all(chunks, workers)?;
                *tail = rows;
                moved = true;
            }
        }
        points.taken(&self.rows, numbers, moved);
        self.points = points;
        self.frame = next_revision();
        for (at, key, chunks) in going {
            let projected = Key { columns: (0..key.columns.len()).collect(), primary: key.primary };
            let Some(seen) = self.seen[at].as_mut() else { continue };
            if let Err(error) = chunks.iter().try_for_each(|chunk| seen.forget(chunk, &projected)) {
                // Built again from the rows by the next write that needs it.
                self.seen[at] = None;
                return Err(error);
            }
        }
        Ok(())
    }

    /// [`Self::remove_rows`] by reading every row and putting back the ones that stay.
    fn keep_rows(&mut self, numbers: &[u64], workers: usize) -> Result<()> {
        let all = (0..self.columns.len()).collect::<Vec<_>>();
        let mut kept = Vec::with_capacity(self.rows.chunk_count());
        let mut numbers = numbers.iter().copied().peekable();
        let mut start = 0_u64;
        for at in 0..self.rows.chunk_count() {
            let chunk = self.rows.read(at, &all)?.settled()?;
            let end = start + chunk.len() as u64;
            let mut gone = Vec::new();
            while let Some(number) = numbers.next_if(|&number| number < end) {
                let place = number
                    .checked_sub(start)
                    .ok_or_else(|| Error::internal("the rows a delete took out do not rise"))?;
                gone.push(place as u32);
            }
            start = end;
            if gone.is_empty() {
                kept.push(chunk);
                continue;
            }
            let rest = Selection::from_indices(gone).complement(chunk.len());
            if !rest.is_empty() {
                kept.push(chunk.compact(&rest)?);
            }
        }
        if numbers.next().is_some() {
            return Err(Error::internal("a delete took out a row past the table"));
        }
        self.replace_all(kept, workers)
    }

    /// The rows `numbers` names, which rise, as the parts they are in, each with the places in the
    /// part, as a read counts them.
    fn picks(&self, numbers: &[u64]) -> Result<Vec<(usize, Vec<u32>)>> {
        if numbers.windows(2).any(|pair| pair[0] >= pair[1]) {
            return Err(Error::internal("the rows a delete took out do not rise"));
        }
        let mut picks = Vec::new();
        let mut numbers = numbers.iter().copied().peekable();
        let mut start = 0_u64;
        for part in 0..self.rows.chunk_count() {
            if numbers.peek().is_none() {
                break;
            }
            let end = start + self.rows.chunk_len(part)? as u64;
            let mut places = Vec::new();
            while let Some(number) = numbers.next_if(|&number| number < end) {
                places.push((number - start) as u32);
            }
            if !places.is_empty() {
                picks.push((part, places));
            }
            start = end;
        }
        if numbers.next().is_some() {
            return Err(Error::internal("a delete took out a row past the table"));
        }
        Ok(picks)
    }

    /// The rows `numbers` names, which rise, as they are now with `values` in the columns
    /// `targets`, for a table that [`Self::takes_rows`]. `values` holds a column for each of
    /// `targets` and a row for each number, in order, and so does what comes back, a chunk for
    /// each part of the file the rows are in.
    ///
    /// What an `UPDATE` that leaves the rest of the table in the file writes, which reads the rows
    /// it changed and none of the others.
    ///
    /// # Errors
    ///
    /// If the table is not a file, a number is past it, or a part does not read back.
    pub fn patched_rows(
        &self,
        numbers: &[u64],
        targets: &[usize],
        values: &[Chunk],
    ) -> Result<Vec<Chunk>> {
        let places = self.places(numbers)?;
        let all = (0..self.columns.len()).collect::<Vec<_>>();
        let laid = targets
            .iter()
            .enumerate()
            .map(|(at, &column)| {
                let field = self
                    .columns
                    .get(column)
                    .ok_or_else(|| Error::internal("an update names a column past the table"))?;
                lay(&field.ty, values, at, numbers.len())
            })
            .collect::<Result<Vec<_>>>()?;
        let mut out = Vec::with_capacity(places.len());
        for place in &places {
            // Sparse, because an update that changed a row in every part has a few rows of each.
            let mut columns = self
                .rows
                .read_selected(place.part, &all, &place.positions)?
                .loosened()
                .into_columns();
            let picks = place.picks();
            for (new, &column) in laid.iter().zip(targets) {
                columns[column] = new.gather(&picks)?;
            }
            out.push(Chunk::with_rows(columns, picks.len())?);
        }
        Ok(out)
    }

    /// Writes `rows`, every column of the table and one row for each of `numbers`, which rise,
    /// over the rows those numbers name, `targets` being the columns that changed. The file stays
    /// where it is and the rows are kept beside it, see [`Rows::Masked`]. Every row keeps its
    /// number, so the frame does too.
    ///
    /// # Errors
    ///
    /// If the table cannot take rows this way, see [`Self::takes_rows`], a number is past it, or a
    /// column that refuses nulls would hold one.
    pub fn patch_rows(&mut self, numbers: &[u64], targets: &[usize], rows: &[Chunk]) -> Result<()> {
        if !self.takes_rows() {
            return Err(Error::internal("rows written over in a table that keeps them in memory"));
        }
        if numbers.is_empty() {
            return Ok(());
        }
        for chunk in rows {
            self.refuse_nulls(chunk)?;
        }
        self.patch_kept(numbers, targets, rows)
    }

    /// [`Self::patch_rows`] once the rows are checked, for a file table whatever keys it has. The
    /// keys held for the next write stay right only when `targets` is in none of them.
    fn patch_kept(&mut self, numbers: &[u64], targets: &[usize], rows: &[Chunk]) -> Result<()> {
        let places = self.places(numbers)?;
        let (reader, mut gone) = match &self.rows {
            Rows::Native(reader) | Rows::Grown(reader, _) => {
                (reader.clone(), Gone::none(reader.parts()))
            }
            Rows::Masked(reader, gone, _) => (reader.clone(), Gone::clone(gone)),
            Rows::Memory(_) => {
                return Err(Error::internal("rows written over in a table that is not a file"));
            }
        };
        let laid = self
            .columns
            .iter()
            .enumerate()
            .map(|(at, field)| lay(&field.ty, rows, at, numbers.len()))
            .collect::<Result<Vec<_>>>()?;
        for place in places {
            let picks = place.picks();
            let columns =
                laid.iter().map(|column| column.gather(&picks)).collect::<Result<Vec<_>>>()?;
            gone.put(place.part, place.slots, Chunk::with_rows(columns, picks.len())?, targets)?;
        }
        // The rows appended since stay where they are, after the file.
        let empty = Rows::Memory(MemoryTable::new(Vec::new()));
        let tail = match std::mem::replace(&mut self.rows, empty) {
            Rows::Grown(_, tail) | Rows::Masked(_, _, tail) => tail,
            Rows::Native(_) | Rows::Memory(_) => Rows::tail_of(reader.as_ref()),
        };
        self.rows = Rows::Masked(reader, Arc::new(gone), tail);
        Ok(())
    }

    /// Where each of the rows `numbers` names is in the file behind the table, by part, for the
    /// parts that hold any of them.
    fn places(&self, numbers: &[u64]) -> Result<Vec<Place>> {
        let (reader, gone) = match &self.rows {
            Rows::Native(reader) | Rows::Grown(reader, _) => (reader, None),
            Rows::Masked(reader, gone, _) => (reader, Some(&**gone)),
            Rows::Memory(_) => {
                return Err(Error::internal("rows named in a table that is not a file"));
            }
        };
        let mut places = Vec::new();
        let mut at = 0;
        let mut start = 0_u64;
        for part in 0..reader.parts() {
            if at == numbers.len() {
                break;
            }
            let rows = reader.part_rows(part);
            let end = start + (rows - gone.map_or(0, |gone| gone.lost(part))) as u64;
            let first = at;
            while numbers.get(at).is_some_and(|&number| number < end) {
                at += 1;
            }
            if at > first {
                let live = gone.and_then(|gone| gone.live(part, rows));
                let mut positions = Vec::with_capacity(at - first);
                let mut slots = Vec::with_capacity(at - first);
                for &number in &numbers[first..at] {
                    let position = number
                        .checked_sub(start)
                        .ok_or_else(|| Error::internal("the rows an update names do not rise"))?
                        as u32;
                    positions.push(position);
                    slots.push(live.as_ref().map_or(position, |live| live[position as usize]));
                }
                places.push(Place { part, positions, slots, first });
            }
            start = end;
        }
        if at < numbers.len() {
            return Err(Error::internal("an update names a row past the table"));
        }
        Ok(places)
    }

    /// The primary key and the unique constraints.
    #[must_use]
    pub fn keys(&self) -> &[Key] {
        &self.keys
    }

    /// The indexes over it, in the order they were created.
    #[must_use]
    pub fn indexes(&self) -> &[crate::Index] {
        &self.indexes
    }

    /// Every key a write is checked against: the constraints, then each unique index over plain
    /// columns, which the pin checks the same way and with the same sentence.
    #[must_use]
    pub fn guards(&self) -> Vec<Key> {
        let mut guards = self.keys.clone();
        for index in self.indexes.iter().filter(|index| index.unique && index.plain) {
            guards.push(Key { columns: index.columns.clone(), primary: false });
        }
        guards
    }

    /// Adds an index, refusing a unique one over rows that already repeat a key.
    pub(crate) fn add_index(&mut self, index: crate::Index) -> Result<()> {
        if index.unique && index.plain {
            let key = Key { columns: index.columns.clone(), primary: false };
            if self.stored_keys(&key).is_err() {
                return Err(Error::constraint("Data contains duplicates on indexed column(s)"));
            }
        }
        self.indexes.push(index);
        self.seen = vec![None; self.guards().len()];
        // What is built is numbered by the place of each key and index among them.
        self.points = Points::default();
        Ok(())
    }

    /// Takes away the index at this place in [`Self::indexes`].
    pub(crate) fn drop_index(&mut self, at: usize) {
        self.indexes.remove(at);
        self.seen = vec![None; self.guards().len()];
        self.points = Points::default();
    }

    /// The `DEFAULT` of a column as the SQL of its expression, or `None` when it has none, which
    /// is a null.
    #[must_use]
    pub fn default(&self, column: usize) -> Option<&str> {
        self.defaults.get(column).and_then(Option::as_deref)
    }

    /// Declares the columns' defaults, one per column.
    pub fn set_defaults(&mut self, defaults: Vec<Option<String>>) {
        self.defaults = defaults;
    }

    /// The PostgreSQL type a column was declared with, or `None` when its declaration named no
    /// PostgreSQL type or the table was made from a query.
    #[must_use]
    pub fn declared_type(&self, column: usize) -> Option<DeclaredType> {
        self.types.get(column).copied().flatten()
    }

    /// Declares the columns' PostgreSQL types, one per column.
    pub fn set_types(&mut self, types: Vec<Option<DeclaredType>>) {
        self.types = types;
    }

    /// The collation a column was declared with, as written, such as `nocase` or `NOACCENT.nocase`.
    #[must_use]
    pub fn collation(&self, column: usize) -> Option<&str> {
        self.collations.get(column).and_then(Option::as_deref)
    }

    /// Declares the columns' collations, one per column, or none when no column has one.
    pub fn set_collations(&mut self, collations: Vec<Option<String>>) {
        self.collations =
            if collations.iter().any(Option::is_some) { collations } else { Vec::new() };
    }

    /// The expression of a generated column as SQL, or `None` for a column that holds what is
    /// written to it.
    #[must_use]
    pub fn generated(&self, column: usize) -> Option<&str> {
        self.generated.get(column).and_then(Option::as_deref)
    }

    /// Whether any column is a generated one.
    #[must_use]
    pub fn has_generated(&self) -> bool {
        self.generated.iter().any(Option::is_some)
    }

    /// What the pin reports as the expression of a generated column, which is the expression cast
    /// to the column type, `CAST((a * 5) AS INTEGER)`.
    #[must_use]
    pub fn generation(&self, column: usize) -> Option<String> {
        let expression = self.generated(column)?;
        Some(format!("CAST({expression} AS {})", self.columns[column].ty))
    }

    /// Declares the columns' generated expressions, one per column.
    pub fn set_generated(&mut self, generated: Vec<Option<String>>) {
        self.generated = generated;
    }

    /// Whether a column is an identity column, and of which kind.
    #[must_use]
    pub fn identity(&self, column: usize) -> Option<Identity> {
        self.identities.get(column).copied().flatten()
    }

    /// Declares which columns are identity columns, one per column.
    pub fn set_identities(&mut self, identities: Vec<Option<Identity>>) {
        self.identities = identities;
    }

    /// The SQL of each `CHECK` constraint, in the order written.
    #[must_use]
    pub fn checks(&self) -> &[String] {
        &self.checks
    }

    /// The sequences its defaults use.
    #[must_use]
    pub fn sequences(&self) -> &[QualifiedName] {
        &self.sequences
    }

    /// Declares the sequences its defaults use.
    pub fn set_sequences(&mut self, sequences: Vec<QualifiedName>) {
        self.sequences = sequences;
    }

    /// Declares the table's `CHECK` constraints.
    pub fn set_checks(&mut self, checks: Vec<String>) {
        self.checks = checks;
    }

    /// The foreign keys this table's rows have to meet, in the order written.
    #[must_use]
    pub fn foreign(&self) -> &[ForeignKey] {
        &self.foreign
    }

    /// Declares the table's foreign keys.
    pub fn set_foreign(&mut self, foreign: Vec<ForeignKey>) {
        self.foreign = foreign;
    }

    /// Declares the order the table's constraints were written in.
    pub fn set_order(&mut self, order: Vec<crate::Constraint>) {
        self.order = order;
    }

    /// Declares which keys were written as constraints of the table rather than on a column, by
    /// place in [`Table::keys`].
    pub fn set_apart(&mut self, apart: Vec<usize>) {
        self.apart = apart;
    }

    /// Whether the key at `at` was written as a constraint of the table, `PRIMARY KEY (a)`, rather
    /// than on its column.
    #[must_use]
    pub fn written_apart(&self, at: usize) -> bool {
        self.apart.contains(&at)
    }

    /// Every constraint of the table, in the order the pin lists them.
    ///
    /// That is the order they were written in, then the `NOT NULL` of each column that has one
    /// nobody wrote, which is a primary key's or one an `ALTER` added. A constraint the kept order
    /// does not know about, because a change after the table was made added it, goes after the
    /// ones it does know, kind by kind.
    #[must_use]
    pub fn constraints(&self) -> Vec<crate::Constraint> {
        use crate::Constraint;
        let valid = |held: Constraint| match held {
            Constraint::Key(at) => at < self.keys.len(),
            Constraint::Check(at) => at < self.checks.len(),
            Constraint::Foreign(at) => at < self.foreign.len(),
            Constraint::NotNull(at) => self.columns.get(at).is_some_and(|field| field.not_null),
        };
        let rest = (0..self.keys.len()).map(Constraint::Key);
        let rest = rest.chain((0..self.checks.len()).map(Constraint::Check));
        let rest = rest.chain((0..self.foreign.len()).map(Constraint::Foreign));
        let rest = rest.chain((0..self.columns.len()).map(Constraint::NotNull));
        let mut out: Vec<Constraint> = Vec::new();
        for held in self.order.iter().copied().chain(rest) {
            if valid(held) && !out.contains(&held) {
                out.push(held);
            }
        }
        out
    }

    /// Declares the table's keys, which makes the columns of a primary key `NOT NULL` as well.
    ///
    /// # Errors
    ///
    /// If a key names a column the table does not have, or if the rows already held break one.
    pub fn set_keys(&mut self, keys: Vec<Key>) -> Result<()> {
        for key in &keys {
            for &column in &key.columns {
                let Some(field) = self.columns.get_mut(column) else {
                    return Err(Error::internal(format!("a key over column {column}")));
                };
                if key.primary {
                    field.not_null = true;
                }
            }
        }
        self.keys = keys;
        self.seen = vec![None; self.guards().len()];
        let seen = self.appended_keys(&[], false)?;
        self.hold_keys(seen);
        Ok(())
    }

    /// The key sets the table holds once these rows are appended, or the refusal of the first key
    /// they repeat. Builds the set of a key from the rows already held the first time it is asked.
    fn appended_keys(&mut self, chunks: &[Chunk], committing: bool) -> Result<Vec<Seen>> {
        let guards = self.guards();
        if guards.is_empty() {
            return Ok(Vec::new());
        }
        // Taken out rather than cloned, so the set is not copied to add a few keys to it. A
        // refusal puts them back as they were. An append that fails after this leaves them out,
        // and the next write builds them again from the rows.
        let mut sets = Vec::with_capacity(guards.len());
        for (at, key) in guards.iter().enumerate() {
            let held = match self.seen[at].take() {
                Some(held) => held,
                None => self.stored_keys(key)?,
            };
            sets.push(held);
        }
        let mut added = Vec::with_capacity(guards.len());
        for (held, key) in sets.iter().zip(&guards) {
            match held.check(chunks, &self.name, key, &self.columns, committing) {
                Ok(keys) => added.push(keys),
                Err(error) => {
                    self.hold_keys(sets);
                    return Err(error);
                }
            }
        }
        for (held, keys) in sets.iter_mut().zip(added) {
            held.extend(keys);
        }
        Ok(sets)
    }

    /// Refuses rows a transaction is adding when a key of theirs is one somebody committed since
    /// its snapshot, `self` being the committed table and `before` the table as the snapshot has
    /// it. The pin fails the statement there, ahead of the commit, which would fail too.
    ///
    /// A key the snapshot held as well is left alone: the transaction's own copy refuses it, unless
    /// the transaction deleted it, and then adding it again is the transaction's to do.
    ///
    /// # Errors
    ///
    /// The pin's duplicate key error, or if the rows cannot be read.
    pub fn refuse_keys_since(&mut self, before: &Table, chunks: &[Chunk]) -> Result<()> {
        let guards = self.guards();
        if self.revision == before.revision || guards.is_empty() || guards != before.guards() {
            return Ok(());
        }
        if self.seen.len() != guards.len() {
            self.seen = vec![None; guards.len()];
        }
        for (at, key) in guards.iter().enumerate() {
            let held = match self.seen[at].take() {
                Some(held) => held,
                None => self.stored_keys(key)?,
            };
            let then = || match before.seen.get(at) {
                Some(Some(then)) => Ok(then.clone()),
                _ => before.stored_keys(key),
            };
            let refused = held.refuse_added(then, chunks, &self.name, key, &self.columns);
            self.seen[at] = Some(held);
            refused?;
        }
        Ok(())
    }

    /// The keys of every row the table holds for `key`, read a part at a time and only from the
    /// key's own columns, so building them holds one part beside the set rather than every column
    /// of every row.
    fn stored_keys(&self, key: &Key) -> Result<Seen> {
        let projected = Key { columns: (0..key.columns.len()).collect(), primary: key.primary };
        let fields = key.columns.iter().map(|&at| self.columns[at].clone()).collect::<Vec<_>>();
        let mut seen = Seen::default();
        for chunk in 0..self.rows.chunk_count() {
            let part = self.rows.read(chunk, &key.columns)?;
            seen.absorb(&part, &self.name, &projected, &fields, true)?;
        }
        Ok(seen)
    }

    /// Puts the keys added in runs of their own while a copy of the table shared its key sets back
    /// into one set each, and the same for the row numbers of its keys, which is for once that
    /// copy is gone. Changes nothing a read answers.
    pub fn settle_keys(&mut self) {
        for seen in self.seen.iter_mut().flatten() {
            seen.settle();
        }
        self.points.settle();
    }

    fn hold_keys(&mut self, seen: Vec<Seen>) {
        if !seen.is_empty() {
            self.seen = seen.into_iter().map(Some).collect();
        }
    }

    /// Puts these rows where the table's are and hands back the ones it held, which is how a
    /// `RETURNING` list is run over the rows a statement wrote by the same plan that reads the
    /// table. The caller puts the held rows back with [`Self::put_back`].
    ///
    /// # Errors
    ///
    /// If a chunk does not fit the table's columns.
    pub fn stand_in(&mut self, chunks: Vec<Chunk>, workers: usize) -> Result<Rows> {
        let types = self.columns.iter().map(|field| field.ty.clone()).collect();
        let mut rows = MemoryTable::new(types);
        rows.append_all(chunks, workers)?;
        Ok(std::mem::replace(&mut self.rows, Rows::Memory(rows)))
    }

    /// The rows [`Self::stand_in`] handed back, in their place again.
    pub fn put_back(&mut self, rows: Rows) {
        self.rows = rows;
    }

    /// Adds one row, which is [`Self::append_rows`] with one row. The row is only read, because
    /// the table builds its values into the columns of its tail, so the caller keeps it.
    ///
    /// # Errors
    ///
    /// As [`Self::append_rows`].
    pub fn append_row(&mut self, row: &[Value]) -> Result<()> {
        if !self.guards().is_empty() {
            return self.append_rows(&[row.to_vec()]);
        }
        for (at, column) in self.columns.iter().enumerate() {
            if column.not_null && row.get(at).is_some_and(Value::is_null) {
                return Err(self.null_in(&column.name, row));
            }
        }
        self.rows.to_append()?.append_row(row)
    }

    /// Adds rows of single values, refusing a null in a column that said it would not have one.
    ///
    /// # Errors
    ///
    /// If a row is not as wide as the table, if a value will not convert to its column's type, or
    /// if a `NOT NULL` column is handed a null.
    pub fn append_rows(&mut self, rows: &[Vec<Value>]) -> Result<()> {
        if !self.guards().is_empty() {
            // The keys are checked on chunks, so the rows are built into columns for that, and the
            // rows themselves go to the table the way a table with no key takes them. They used
            // to be staged in a table of their own and read back out as chunks, and for one row
            // that cost three times what checking its keys did, most of it the counts that table
            // kept and the work of dropping it.
            let chunks = self.columns_of(rows)?;
            for chunk in &chunks {
                self.refuse_nulls(chunk)?;
            }
            return self.append_checked_with(chunks, 1, false, Some(rows));
        }
        for row in rows {
            for (at, column) in self.columns.iter().enumerate() {
                if column.not_null && row.get(at).is_some_and(Value::is_null) {
                    return Err(self.null_in(&column.name, row));
                }
            }
        }
        self.rows.to_append()?.append_rows(rows)
    }

    /// Rows of single values as chunks of the table's columns, a vector's worth of rows each,
    /// built the way the table builds rows it is handed one at a time.
    fn columns_of(&self, rows: &[Vec<Value>]) -> Result<Vec<Chunk>> {
        let types = self.types();
        for (index, row) in rows.iter().enumerate() {
            if row.len() != types.len() {
                return Err(Error::internal(format!(
                    "row {index} has {} values and the table has {} columns",
                    row.len(),
                    types.len()
                )));
            }
        }
        let mut chunks = Vec::with_capacity(rows.len().div_ceil(VECTOR_SIZE));
        for batch in rows.chunks(VECTOR_SIZE) {
            let mut columns = Vec::with_capacity(types.len());
            for (at, ty) in types.iter().enumerate() {
                let mut builder = Builder::new(ty.clone(), batch.len());
                for row in batch {
                    builder.push(&row[at])?;
                }
                columns.push(builder.finish()?);
            }
            chunks.push(Chunk::with_rows(columns, batch.len())?);
        }
        Ok(chunks)
    }

    /// Checks a chunk against the `NOT NULL` columns before any of it is kept.
    ///
    /// A table with no such column pays one walk of the column list and touches no data, which is
    /// most tables. A column that does refuse nulls is checked through its validity mask when the
    /// mask is the whole story, which is one word per sixty four rows rather than a read per row.
    /// A dictionary or a constant can hold the null in the body it points at instead, where the
    /// mask cannot see it, so those two are asked value by value.
    fn refuse_nulls(&self, chunk: &Chunk) -> Result<()> {
        for (at, column) in self.columns.iter().enumerate() {
            if !column.not_null {
                continue;
            }
            let vector = chunk.column(at)?;
            // Asked through the validity rather than through a value per row. Building a value for
            // every row of every `NOT NULL` column was most of what loading a file cost, and for a
            // string column it copied each row's bytes only to drop them.
            let found = if vector.never_null() {
                None
            } else {
                (0..vector.len()).find(|&row| vector.is_null_at(row))
            };
            if let Some(row) = found {
                return Err(self.null_in(&column.name, &row_of(chunk, row)?));
            }
        }
        Ok(())
    }

    /// Makes one change to the table, and with `rows` swaps every row for these, which is the
    /// table as it reads after the change.
    ///
    /// Called on a copy by [`crate::Catalog::alter`], so a refusal part way leaves the table as it
    /// was. The rows of a table read out of a file are brought into memory for a change to its name
    /// or its columns, since the file says the old ones and the next checkpoint writes it again.
    ///
    /// # Errors
    ///
    /// The pin's refusals: a name that is taken, the last column, a column a key or a foreign key
    /// needs, a null in a column that is now `NOT NULL`, and a key the new rows repeat.
    pub(crate) fn alter(
        &mut self,
        alteration: crate::Alteration,
        rows: Option<Vec<Chunk>>,
        workers: usize,
    ) -> Result<()> {
        use crate::Alteration;
        // The binder checks a new name under the rule of the session. This is the check that
        // holds for every session: no two columns with the same bytes.
        let taken = |columns: &[Field], name: &str| {
            if columns.iter().any(|held| held.name == name) {
                return Err(Error::catalog(format!("Column with name \"{name}\" already exists!")));
            }
            Ok(())
        };
        self.defaults.resize(self.columns.len(), None);
        self.types.resize(self.columns.len(), None);
        self.identities.resize(self.columns.len(), None);
        if self.has_generated() {
            self.generated.resize(self.columns.len(), None);
        }
        if !self.collations.is_empty() {
            self.collations.resize(self.columns.len(), None);
        }
        let mut moved = true;
        match alteration {
            Alteration::Rename(to) => self.name.table = to,
            Alteration::RenameColumn { column, to, checks, generated } => {
                taken(&self.columns, &to)?;
                self.columns[column].name = to;
                self.checks = checks;
                if self.has_generated() {
                    self.generated = generated;
                }
            }
            Alteration::AddColumn { field, default, sequences, declared } => {
                taken(&self.columns, &field.name)?;
                self.columns.push(field);
                self.defaults.push(default);
                self.types.push(declared);
                self.identities.push(None);
                if !self.collations.is_empty() {
                    self.collations.push(None);
                }
                if self.has_generated() {
                    self.generated.push(None);
                }
                self.depend_on(sequences);
            }
            Alteration::DropColumn { column, checks, also } => {
                let mut dropped = also;
                dropped.push(column);
                dropped.sort_unstable();
                dropped.dedup();
                if self.columns.len() <= dropped.len() {
                    return Err(Error::catalog(
                        "Cannot drop column: table only has one column remaining!",
                    ));
                }
                // The kept order points at columns and checks by place, and both can move.
                if checks.len() != self.checks.len() {
                    self.order.retain(|held| !matches!(held, crate::Constraint::Check(_)));
                }
                // From the last, so the places of the ones still to go do not move.
                for &column in dropped.iter().rev() {
                    let name = self.columns[column].name.clone();
                    for key in &self.keys {
                        if !key.columns.contains(&column) {
                            continue;
                        }
                        if key.columns.len() == 1 {
                            return Err(Error::catalog(format!(
                                "Cannot drop column \"{name}\" because there is a UNIQUE \
                                 constraint that depends on it"
                            )));
                        }
                        let names: Vec<&str> =
                            key.columns.iter().map(|&at| self.columns[at].name.as_str()).collect();
                        return Err(Error::catalog(format!(
                            "Cannot drop column \"{name}\" because it is referenced in unique \
                             constraint UNIQUE({})",
                            names.join(", ")
                        )));
                    }
                    if self.foreign.iter().any(|foreign| foreign.columns.contains(&column)) {
                        return Err(Error::catalog(format!(
                            "Cannot drop column \"{name}\" because there is a FOREIGN KEY \
                             constraint that depends on it"
                        )));
                    }
                    let shift = |at: &mut usize| {
                        if *at > column {
                            *at -= 1;
                        }
                    };
                    for key in &mut self.keys {
                        key.columns.iter_mut().for_each(shift);
                    }
                    for foreign in &mut self.foreign {
                        foreign.columns.iter_mut().for_each(shift);
                    }
                    self.order.retain(|&held| held != crate::Constraint::NotNull(column));
                    for held in &mut self.order {
                        if let crate::Constraint::NotNull(at) = held {
                            shift(at);
                        }
                    }
                    self.columns.remove(column);
                    self.defaults.remove(column);
                    self.types.remove(column);
                    self.identities.remove(column);
                    if column < self.collations.len() {
                        self.collations.remove(column);
                    }
                    if column < self.generated.len() {
                        self.generated.remove(column);
                    }
                }
                self.checks = checks;
                self.clustering = None;
            }
            Alteration::Default { column, default, sequences } => {
                self.defaults[column] = default;
                self.depend_on(sequences);
                moved = false;
            }
            Alteration::NotNull { column, set: false } => {
                if self.keys.iter().any(|key| key.primary && key.columns.contains(&column)) {
                    return Err(Error::catalog(format!(
                        "column \"{}\" is in a primary key",
                        self.columns[column].name
                    )));
                }
                self.columns[column].not_null = false;
                moved = false;
            }
            Alteration::NotNull { column, set: true } => {
                self.columns[column].not_null = true;
                let all: Vec<usize> = (0..self.columns.len()).collect();
                for at in 0..self.rows.chunk_count() {
                    self.refuse_nulls(&self.rows.read(at, &all)?)?;
                }
                moved = false;
            }
            Alteration::Type { column, ty, declared } => {
                self.columns[column].ty = ty;
                self.types[column] = declared;
                if column < self.collations.len() {
                    self.collations[column] = None;
                }
                self.clustering = None;
            }
            Alteration::AddKey { columns, primary } => {
                self.add_key(columns, primary)?;
                moved = false;
            }
        }
        let rows = match rows {
            Some(rows) => rows,
            None if moved && !matches!(self.rows, Rows::Memory(_)) => {
                let all: Vec<usize> = (0..self.columns.len()).collect();
                let mut held = Vec::with_capacity(self.rows.chunk_count());
                for at in 0..self.rows.chunk_count() {
                    held.push(self.rows.read(at, &all)?);
                }
                held
            }
            None => return Ok(()),
        };
        self.seen = vec![None; self.guards().len()];
        self.replace_all(rows, workers)
    }

    /// Adds a key to a table that already has rows, refusing it the way the pin does when the rows
    /// already break it. No row moves: a checkpoint writes the key and the `NOT NULL` a primary
    /// key brings into the table's directory, beside the rows it already has.
    fn add_key(&mut self, columns: Vec<usize>, primary: bool) -> Result<()> {
        let names = |columns: &[usize]| {
            columns.iter().map(|&at| self.columns[at].name.as_str()).collect::<Vec<_>>()
        };
        // The pin looks at the rows before the keys the table has, so a second primary key over
        // rows that repeat fails on the rows.
        if primary {
            for chunk in 0..self.rows.chunk_count() {
                let chunk = self.rows.read(chunk, &columns)?;
                for at in 0..columns.len() {
                    let vector = chunk.column(at)?;
                    if !vector.never_null() && (0..vector.len()).any(|row| vector.is_null_at(row)) {
                        return Err(Error::constraint(format!(
                            "NOT NULL constraint failed: \"PRIMARY_{}_{}\"",
                            self.name.table,
                            names(&columns).join("_")
                        )));
                    }
                }
            }
        }
        let key = Key { columns, primary };
        if self.stored_keys(&key).is_err() {
            return Err(Error::constraint("Data contains duplicates on indexed column(s)"));
        }
        if primary {
            if let Some(held) = self.keys.iter().find(|key| key.primary) {
                return Err(Error::catalog(format!(
                    "table \"{}\" can have only one primary key: PRIMARY KEY({})",
                    self.name.table,
                    names(&held.columns).join(", ")
                )));
            }
        } else if self.keys.iter().any(|held| !held.primary && held.columns == key.columns) {
            // The pin names the index behind a key after its columns, so a second one over the
            // same columns is a second index of the same name.
            return Err(Error::catalog(format!(
                "an index with that name already exists for this table: UNIQUE_{}_{}",
                self.name.table,
                names(&key.columns).join("_")
            )));
        }
        // The pin lists a key added later after every constraint the table had, and the `NOT
        // NULL` a primary key brings straight after the key.
        self.order = self.constraints();
        self.order.push(crate::Constraint::Key(self.keys.len()));
        // The pin writes a key added later apart from its columns, the way `PRIMARY KEY (a)` is.
        self.apart.push(self.keys.len());
        if primary {
            for &column in &key.columns {
                if !self.columns[column].not_null {
                    self.columns[column].not_null = true;
                    self.order.push(crate::Constraint::NotNull(column));
                }
            }
        }
        self.keys.push(key);
        self.seen = vec![None; self.guards().len()];
        Ok(())
    }

    /// Adds sequences a default now uses to the ones the table depends on.
    fn depend_on(&mut self, sequences: Vec<QualifiedName>) {
        for name in sequences {
            if !self.sequences.contains(&name) {
                self.sequences.push(name);
            }
        }
    }

    /// The error DuckDB raises when a null reaches a column that refuses them, in the row `row`,
    /// with the text PostgreSQL gives.
    fn null_in(&self, column: &str, row: &[Value]) -> Error {
        null_in(&self.name, column, row)
    }
}

/// The keys and foreign keys a table opened from a file was created with.
///
/// A foreign key's table is named in the file by name alone and is in the same schema as the table
/// holding it, so the rest of its name is this table's.
fn restored(name: &QualifiedName, stored: &Constraints) -> (Vec<Key>, Vec<ForeignKey>) {
    let places = |columns: &[u16]| columns.iter().map(|&column| usize::from(column)).collect();
    let keys = stored
        .keys
        .iter()
        .map(|(columns, primary)| Key { columns: places(columns), primary: *primary })
        .collect();
    let foreign = stored
        .foreign
        .iter()
        .map(|foreign| ForeignKey {
            columns: places(&foreign.columns),
            table: QualifiedName { table: foreign.table.clone(), ..name.clone() },
            referenced: places(&foreign.referenced),
        })
        .collect();
    (keys, foreign)
}

/// The order of a table's constraints out of what [`Table::stored_constraints`] wrote, leaving out
/// a kind this build does not know.
fn restored_order(stored: &Constraints) -> Vec<crate::Constraint> {
    stored
        .order
        .iter()
        .filter_map(|&(kind, at)| {
            let at = usize::from(at);
            match kind {
                0 | 4 => Some(crate::Constraint::Key(at)),
                1 => Some(crate::Constraint::Check(at)),
                2 => Some(crate::Constraint::Foreign(at)),
                3 => Some(crate::Constraint::NotNull(at)),
                _ => None,
            }
        })
        .collect()
}

/// The defaults and the generated expressions [`Table::stored_constraints`] wrote down, each one
/// per column or empty when no column has one. A generated column's expression is where its default
/// would be, and the order marks the column 7.
fn restored_generated(stored: &Constraints) -> (Vec<Option<String>>, Vec<Option<String>>) {
    let mut defaults = stored.defaults.clone();
    let mut generated = Vec::new();
    for &(kind, at) in &stored.order {
        let at = usize::from(at);
        if kind != 7 || at >= defaults.len() {
            continue;
        }
        generated.resize(defaults.len(), None);
        generated[at] = defaults[at].take();
    }
    (defaults, generated)
}

/// The identity columns [`Table::stored_constraints`] wrote down, one per column, or empty when
/// no column is one.
fn restored_identities(stored: &Constraints, width: usize) -> Vec<Option<Identity>> {
    let mut identities = Vec::new();
    for &(kind, at) in &stored.order {
        let identity = match kind {
            5 => Identity::Always,
            6 => Identity::ByDefault,
            _ => continue,
        };
        identities.resize(width, None);
        if let Some(held) = identities.get_mut(usize::from(at)) {
            *held = Some(identity);
        }
    }
    identities
}

/// The keys [`Table::stored_constraints`] wrote down as written apart from their columns.
fn restored_apart(stored: &Constraints) -> Vec<usize> {
    stored.order.iter().filter(|&&(kind, _)| kind == 4).map(|&(_, at)| usize::from(at)).collect()
}

/// A table's indexes out of what [`Table::stored_constraints`] wrote, with no oid yet: the catalog
/// stamps one on each as it takes the table, see [`Table::stamp_indexes`].
fn restored_indexes(stored: &Constraints) -> Vec<crate::Index> {
    stored
        .indexes
        .iter()
        .map(|index| crate::Index {
            name: index.name.clone(),
            unique: index.unique,
            columns: index.columns.iter().map(|&column| usize::from(column)).collect(),
            plain: index.plain,
            expressions: index.expressions.clone(),
            sql: index.sql.clone(),
            oid: DETACHED,
        })
        .collect()
}

/// Some of the rows an update names that are in one part of a file, see [`Table::places`].
struct Place {
    /// The part.
    part: usize,
    /// Their positions among the rows of the part that are left, which a read takes.
    positions: Vec<u32>,
    /// Their rows in the part by the file's count, which a patch keeps.
    slots: Vec<u32>,
    /// Which of the numbers named is the first of them.
    first: usize,
}

impl Place {
    /// Which of the rows laid end to end, one for each number named, are these.
    fn picks(&self) -> Vec<u32> {
        (self.first..self.first + self.positions.len()).map(|at| at as u32).collect()
    }
}

/// Column `column` of `chunks` laid end to end as one column of `rows` rows of type `ty`.
fn lay(ty: &LogicalType, chunks: &[Chunk], column: usize, rows: usize) -> Result<Vector> {
    let pieces =
        chunks.iter().map(|chunk| chunk.column(column).cloned()).collect::<Result<Vec<_>>>()?;
    let order = (0..rows).collect::<Vec<_>>();
    brew_vector::assemble::interleave(ty, &pieces, &order)
}

/// The error for a null in the column `column` of `table`, which refuses them, in the row `row`.
#[must_use]
pub fn null_in(table: &QualifiedName, column: &str, row: &[Value]) -> Error {
    let values = row.iter().map(pg_text).collect::<Vec<_>>().join(", ");
    Error::constraint(format!("NOT NULL constraint failed: {}.{column}", table.table))
        .state(SqlState::NOT_NULL_VIOLATION)
        .pg(format!(
            "null value in column \"{column}\" of relation \"{}\" violates not-null constraint",
            table.table
        ))
        .detail(format!("Failing row contains ({values})."))
        .table(&table.schema, &table.table)
        .column(column)
}

/// A value as PostgreSQL writes it in the detail of a refused row or key: `null` for a null, `t`
/// or `f` for a boolean, and a float in its shortest form with the default `extra_float_digits`.
pub(crate) fn pg_text(value: &Value) -> String {
    let mut out = Vec::new();
    match value {
        Value::Null => return "null".to_owned(),
        Value::Boolean(true) => return "t".to_owned(),
        Value::Boolean(false) => return "f".to_owned(),
        Value::Float(float) => brew_common::float::format_shortest_f32(*float, &mut out),
        Value::Double(double) => brew_common::float::format_shortest_f64(*double, &mut out),
        value => return value.to_string(),
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// The values of the row `row` of `chunk`, for the detail of an error that refuses it.
pub fn row_of(chunk: &Chunk, row: usize) -> Result<Vec<Value>> {
    chunk.columns().iter().map(|column| Ok(column.value_at(row))).collect()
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

#[cfg(test)]
mod tests {
    use brew_vector::Vector;

    use super::*;

    /// A null in a `NOT NULL` column carries the row and the fields a PostgreSQL session sends,
    /// with each value as PostgreSQL writes it.
    #[test]
    fn a_refused_null_names_its_row() {
        let table = QualifiedName::new("memory", "main", "n");
        let row = [Value::Integer(3), Value::Boolean(true), Value::Null, Value::Double(3.0)];
        let error = null_in(&table, "t", &row);
        assert_eq!(error.reported_state().as_str(), "23502");
        let fields = error.fields().expect("fields were set");
        assert_eq!(fields.detail.as_deref(), Some("Failing row contains (3, t, null, 3)."));
        assert_eq!(fields.schema.as_deref(), Some("main"));
        assert_eq!(fields.table.as_deref(), Some("n"));
        assert_eq!(fields.column.as_deref(), Some("t"));
        assert_eq!(error.to_string(), "Constraint Error: NOT NULL constraint failed: n.t");
    }

    /// A key column of the tests below, with the value each row number gives it.
    type KeyColumn = (LogicalType, fn(i64) -> Value);

    fn hits() -> Table {
        Table::new(
            QualifiedName::new("memory", "main", "hits"),
            vec![
                Field::new("UserID", LogicalType::BigInt),
                Field::new("SearchPhrase", LogicalType::Varchar),
            ],
        )
        .expect("two columns with different names")
    }

    #[test]
    fn a_column_is_found_however_it_is_spelled() {
        let table = hits();
        assert_eq!(table.column_index("userid"), Some(0));
        assert_eq!(table.column_index("SEARCHPHRASE"), Some(1));
        assert_eq!(table.column_index("nope"), None);
    }

    #[test]
    fn two_columns_with_one_name_is_caught() {
        let columns =
            vec![Field::new("a", LogicalType::Integer), Field::new("A", LogicalType::Varchar)];
        let error = duplicate_check(&columns, IdentifierCompare::CaseInsensitive)
            .expect_err("two columns called a");
        // Named after the second of the two and spelled the way it was written there, which is what
        // duckdb v1.4.1 says for `CREATE TABLE t (a INTEGER, A VARCHAR)`.
        assert_eq!(error.to_string(), "Catalog Error: Column with name A already exists!");
        assert_eq!(error.reported_state().as_str(), "42701");
        // The bytes differ, so a PostgreSQL session and the table itself take the two names.
        duplicate_check(&columns, IdentifierCompare::Exact).expect("two names");
        Table::new(QualifiedName::new("memory", "main", "t"), columns).expect("two names");
        let error = Table::new(
            QualifiedName::new("memory", "main", "t"),
            vec![Field::new("a", LogicalType::Integer), Field::new("a", LogicalType::Varchar)],
        )
        .expect_err("two columns called a");
        assert_eq!(error.to_string(), "Catalog Error: Column with name a already exists!");
    }

    #[test]
    fn a_new_table_is_empty_and_typed() {
        let mut table = hits();
        assert!(table.rows().is_empty());
        assert_eq!(table.rows().types(), table.types());
        table
            .rows_mut()
            .append_rows(&[vec![Value::BigInt(1), Value::Varchar("a".to_string())]])
            .expect("a row of the table's own types");
        assert_eq!(table.rows().len(), 1);
    }

    /// A table whose first column refuses nulls and whose second does not.
    fn required() -> Table {
        Table::new(
            QualifiedName::new("memory", "main", "hits"),
            vec![
                Field::required("UserID", LogicalType::BigInt),
                Field::new("SearchPhrase", LogicalType::Varchar),
            ],
        )
        .expect("two columns with different names")
    }

    #[test]
    fn a_null_in_a_not_null_column_is_refused() {
        let mut table = required();
        let error = table
            .append_rows(&[vec![Value::Null, Value::Varchar("a".to_string())]])
            .expect_err("a null in UserID");
        assert_eq!(error.message(), "NOT NULL constraint failed: hits.UserID");
        assert!(table.rows().is_empty(), "the row was kept anyway");
    }

    #[test]
    fn a_null_in_a_column_that_allows_them_is_kept() {
        let mut table = required();
        table.append_rows(&[vec![Value::BigInt(7), Value::Null]]).expect("a null in SearchPhrase");
        assert_eq!(table.rows().len(), 1);
    }

    #[test]
    fn a_chunk_is_checked_through_its_mask() {
        let mut table = required();
        let phrase = Vector::constant(LogicalType::Varchar, Value::Varchar("a".to_string()), 2);
        let good = Chunk::new(vec![
            Vector::from_values(LogicalType::BigInt, &[Value::BigInt(1), Value::BigInt(2)])
                .expect("two ids"),
            phrase.clone(),
        ])
        .expect("two columns of two rows");
        table.append(good).expect("no nulls anywhere");
        let bad = Chunk::new(vec![
            Vector::from_values(LogicalType::BigInt, &[Value::BigInt(1), Value::Null])
                .expect("an id and a null"),
            phrase,
        ])
        .expect("two columns of two rows");
        let error = table.append(bad).expect_err("a null in UserID");
        assert_eq!(error.message(), "NOT NULL constraint failed: hits.UserID");
        assert_eq!(table.rows().len(), 2, "the bad chunk was kept anyway");
    }

    #[test]
    fn a_null_hiding_in_a_constant_is_found() {
        let mut table = required();
        let chunk = Chunk::new(vec![
            Vector::constant(LogicalType::BigInt, Value::Null, 4),
            Vector::constant(LogicalType::Varchar, Value::Varchar("a".to_string()), 4),
        ])
        .expect("two columns of four rows");
        let error = table.append(chunk).expect_err("a constant null in UserID");
        assert_eq!(error.message(), "NOT NULL constraint failed: hits.UserID");
    }

    #[test]
    fn a_null_behind_a_dictionary_code_is_found() {
        let mut table = required();
        let values = Vector::from_values(LogicalType::BigInt, &[Value::BigInt(1), Value::Null])
            .expect("an id and a null");
        let phrase = Vector::constant(LogicalType::Varchar, Value::Varchar("a".to_string()), 3);
        let good = Chunk::new(vec![
            Vector::dictionary(vec![0, 0, 0], values.clone()).expect("three rows"),
            phrase.clone(),
        ])
        .expect("two columns of three rows");
        table.append(good).expect("no row points at the null");
        let bad = Chunk::new(vec![
            Vector::dictionary(vec![0, 1, 0], values).expect("three rows"),
            phrase,
        ])
        .expect("two columns of three rows");
        let error = table.append(bad).expect_err("a null in UserID through its code");
        assert_eq!(error.message(), "NOT NULL constraint failed: hits.UserID");
        assert_eq!(table.rows().len(), 3, "the bad chunk was kept anyway");
    }

    /// Whether the table finds a row by its key, after a lookup has built where its keys are.
    fn finds(table: &Table, key: Value) -> bool {
        match table.point(&[0], &[key], &[0, 1]).expect("readable rows") {
            Some(Point::Found(_)) => true,
            Some(Point::Absent) => false,
            None => panic!("a table keyed on its first column looks rows up by it"),
        }
    }

    /// Rows taken out of a keyed table in memory by number leave every read and the keys, in a
    /// copy that shares its keys with the original, whose rows and keys stay as they were. A key
    /// taken out can be added again, and a delete of most of the rows builds the rest again.
    #[test]
    fn rows_taken_out_by_number_leave_the_reads_and_the_keys() {
        let keys: [KeyColumn; 2] = [
            (LogicalType::BigInt, Value::BigInt),
            (LogicalType::Varchar, |at| Value::Varchar(format!("user{at}"))),
        ];
        let read = |table: &Table| {
            let rows = table.rows();
            let mut keys = Vec::new();
            for at in 0..rows.chunk_count() {
                let chunk = rows.read(at, &[0]).expect("a part");
                let column = chunk.column(0).expect("one column");
                keys.extend((0..chunk.len()).map(|row| column.value_at(row)));
            }
            keys
        };
        for (ty, key) in keys {
            let mut table = Table::new(
                QualifiedName::new("memory", "main", "t"),
                vec![Field::new("k", ty), Field::new("v", LogicalType::Varchar)],
            )
            .expect("two columns");
            table.set_keys(vec![Key { columns: vec![0], primary: true }]).expect("an empty table");
            let rows = |from: i64, to: i64| {
                (from..to)
                    .map(|at| vec![key(at), Value::Varchar(format!("v{at}"))])
                    .collect::<Vec<_>>()
            };
            let keyed = |model: &[i64]| model.iter().map(|&at| key(at)).collect::<Vec<_>>();
            table.append_rows(&rows(0, 5000)).expect("new keys");
            assert!(finds(&table, key(10)));
            let mut copy = table.clone();
            let frame = copy.frame();
            let numbers = [3, 10, 2047, 2048, 4999];
            copy.remove_rows(&numbers, 1).expect("rows of the table");
            assert_ne!(copy.frame(), frame);
            let mut model =
                (0..5000).filter(|at| !numbers.contains(&(*at as u64))).collect::<Vec<i64>>();
            assert_eq!(read(&copy), keyed(&model));
            assert!(!finds(&copy, key(10)) && finds(&copy, key(11)) && finds(&copy, key(4998)));
            assert_eq!(read(&table).len(), 5000);
            assert!(finds(&table, key(10)));
            copy.append_rows(&rows(10, 11)).expect("a key taken out");
            assert!(copy.append_rows(&rows(11, 12)).is_err());
            assert!(table.append_rows(&rows(10, 11)).is_err());
            model.push(10);
            assert!(finds(&copy, key(10)));
            // Out of the rows appended since as well.
            let last = copy.rows().len() as u64 - 1;
            copy.remove_rows(&[0, last], 1).expect("rows of the table");
            model.remove(0);
            model.pop();
            assert_eq!(read(&copy), keyed(&model));
            copy.append_rows(&rows(10, 11)).expect("taken out again");
            model.push(10);
            drop(table);
            copy.settle_keys();
            assert!(copy.append_rows(&rows(10, 11)).is_err());
            // Most of the rows, which builds the ones that stay again.
            let numbers = (0..model.len() as u64).filter(|at| at % 3 != 0).collect::<Vec<_>>();
            copy.remove_rows(&numbers, 1).expect("rows of the table");
            let model = model.iter().step_by(3).copied().collect::<Vec<_>>();
            assert_eq!(read(&copy), keyed(&model));
            assert!(copy.append_rows(&rows(model[1], model[1] + 1)).is_err());
            let free = (0..5000).find(|at| !model.contains(at)).expect("a key taken out");
            copy.append_rows(&rows(free, free + 1)).expect("a key taken out");
        }
    }

    /// Rows taken out by number leave where the keys are built as it was: every key left finds its
    /// row at its number now, a key taken out finds none, a read of a range passes over it, and a
    /// key appended after finds its row, in a copy and without building anything again, while the
    /// original keeps its own.
    #[test]
    fn rows_taken_out_leave_where_the_keys_are_built() {
        let keys: [KeyColumn; 2] = [
            (LogicalType::BigInt, Value::BigInt),
            (LogicalType::Varchar, |at| Value::Varchar(format!("user{at}"))),
        ];
        let order = |left: &Value, right: &Value| match (left, right) {
            (Value::BigInt(left), Value::BigInt(right)) => left.cmp(right),
            (Value::Varchar(left), Value::Varchar(right)) => left.cmp(right),
            _ => panic!("keys of one type"),
        };
        for (ty, key) in keys {
            let mut table = Table::new(
                QualifiedName::new("memory", "main", "t"),
                vec![Field::new("k", ty), Field::new("v", LogicalType::Varchar)],
            )
            .expect("two columns");
            table.set_keys(vec![Key { columns: vec![0], primary: true }]).expect("an empty table");
            let rows = |from: i64, to: i64| {
                (from..to)
                    .map(|at| vec![key(at), Value::Varchar(format!("v{at}"))])
                    .collect::<Vec<_>>()
            };
            let first = |table: &Table, descending: bool| {
                let (reach, bound) =
                    if descending { (Reach::AtMost, key(9999)) } else { (Reach::AtLeast, key(0)) };
                let chunks = table
                    .range(0, (reach, &bound), descending, 30, &[0])
                    .expect("readable rows")
                    .expect("a range by the key");
                chunks
                    .iter()
                    .map(|chunk| chunk.column(0).expect("one column").value_at(0))
                    .collect::<Vec<_>>()
            };
            table.append_rows(&rows(0, 5000)).expect("new keys");
            assert!(finds(&table, key(10)));
            first(&table, false);
            let mut copy = table.clone();
            let mut model = (0..5000).collect::<Vec<i64>>();
            for numbers in [vec![3, 10, 2047, 2048, 4990], vec![0], vec![100, 101, 102]] {
                copy.remove_rows(&numbers, 1).expect("rows of the table");
                for &number in numbers.iter().rev() {
                    model.remove(number as usize);
                }
            }
            copy.append_rows(&rows(10, 11)).expect("a key taken out");
            model.push(10);
            copy.remove_rows(&[model.len() as u64 - 2], 1).expect("a row of the table");
            model.remove(model.len() - 2);
            assert_eq!(copy.points.taken_out(0), Some(10));
            for (number, &at) in model.iter().enumerate() {
                let (spot, chunk) = copy
                    .spot(&[0], &[key(at)], &[1])
                    .expect("readable rows")
                    .expect("a lookup by the key")
                    .expect("a key left");
                assert_eq!(spot.number, number as u64, "key {at}");
                let value = chunk.column(0).expect("one column").value_at(0);
                assert_eq!(value, Value::Varchar(format!("v{at}")));
            }
            for at in (0..5000).filter(|at| !model.contains(at)) {
                assert!(!finds(&copy, key(at)), "key {at} taken out");
            }
            for descending in [false, true] {
                let mut expected = model.iter().map(|&at| key(at)).collect::<Vec<_>>();
                expected.sort_by(order);
                if descending {
                    expected.reverse();
                }
                expected.truncate(30);
                assert_eq!(first(&copy, descending), expected, "descending {descending}");
            }
            assert_eq!(copy.points.taken_out(0), Some(10));
            assert!(finds(&table, key(3)) && finds(&table, key(4990)));
            assert_eq!(table.points.taken_out(0), Some(0));
        }
    }

    /// A copy of a table that appends rows notes their keys in a level of its own and leaves the
    /// original's alone: each finds its own rows and only its own, and the levels settle into one
    /// once the original is gone.
    #[test]
    fn a_copy_notes_the_keys_it_appends_apart_from_the_original() {
        let keys: [KeyColumn; 2] = [
            (LogicalType::BigInt, Value::BigInt),
            (LogicalType::Varchar, |at| Value::Varchar(format!("user{at}"))),
        ];
        for (ty, key) in keys {
            let mut table = Table::new(
                QualifiedName::new("memory", "main", "t"),
                vec![Field::new("k", ty), Field::new("v", LogicalType::Varchar)],
            )
            .expect("two columns");
            table.set_keys(vec![Key { columns: vec![0], primary: true }]).expect("an empty table");
            let rows = |from: i64, to: i64| {
                (from..to)
                    .map(|at| vec![key(at), Value::Varchar(format!("v{at}"))])
                    .collect::<Vec<_>>()
            };
            table.append_rows(&rows(0, 5000)).expect("new keys");
            assert!(finds(&table, key(10)));
            let mut copy = table.clone();
            for from in (5000..8000).step_by(500) {
                copy.append_rows(&rows(from, from + 500)).expect("new keys");
                assert!(finds(&copy, key(from + 499)) && finds(&copy, key(10)));
            }
            assert!(finds(&table, key(10)) && !finds(&table, key(5500)));
            assert!(finds(&copy, key(5500)) && !finds(&copy, key(9000)));
            drop(table);
            copy.settle_keys();
            for at in [0, 4999, 5000, 7999] {
                assert!(finds(&copy, key(at)), "key {at} after settling");
            }
            assert!(!finds(&copy, key(8000)));
            copy.append_rows(&rows(8000, 8100)).expect("new keys");
            assert!(finds(&copy, key(8050)) && finds(&copy, key(3)));
        }
    }

    /// A copy of a table that appends rows keeps the keys in order beside the original's: a read
    /// of a range on either gives its own keys in order, from either end, after appends of many
    /// rows and of one, and after the copy settles.
    #[test]
    fn a_copy_reads_a_range_of_the_keys_it_appends_beside_the_original() {
        let keys: [KeyColumn; 2] = [
            (LogicalType::BigInt, Value::BigInt),
            (LogicalType::Varchar, |at| Value::Varchar(format!("user{at}"))),
        ];
        let order = |left: &Value, right: &Value| match (left, right) {
            (Value::BigInt(left), Value::BigInt(right)) => left.cmp(right),
            (Value::Varchar(left), Value::Varchar(right)) => left.cmp(right),
            _ => panic!("keys of one type"),
        };
        for (ty, key) in keys {
            let mut table = Table::new(
                QualifiedName::new("memory", "main", "t"),
                vec![Field::new("k", ty), Field::new("v", LogicalType::Varchar)],
            )
            .expect("two columns");
            table.set_keys(vec![Key { columns: vec![0], primary: true }]).expect("an empty table");
            // Keys out of order, so that no append adds only keys after every key there is.
            let scattered = |at: i64| key(at * 7919 % 10_007);
            let rows = |from: i64, to: i64| {
                (from..to)
                    .map(|at| vec![scattered(at), Value::Varchar(format!("v{at}"))])
                    .collect::<Vec<_>>()
            };
            let check = |table: &Table, count: i64| {
                let mut all: Vec<Value> = (0..count).map(scattered).collect();
                all.sort_by(order);
                for (bound, descending) in [(key(0), false), (key(5003), false), (key(5003), true)]
                {
                    let reach = if descending { Reach::AtMost } else { Reach::AtLeast };
                    let chunks = table
                        .range(0, (reach, &bound), descending, 20, &[0])
                        .expect("readable rows")
                        .expect("a range by the key");
                    let read: Vec<Value> = chunks
                        .iter()
                        .map(|chunk| chunk.column(0).expect("one column").value_at(0))
                        .collect();
                    let mut expected: Vec<Value> = if descending {
                        all.iter().rev().filter(|at| order(at, &bound).is_le()).cloned().collect()
                    } else {
                        all.iter().filter(|at| order(at, &bound).is_ge()).cloned().collect()
                    };
                    expected.truncate(20);
                    assert_eq!(
                        read, expected,
                        "{count} rows from {bound:?}, descending {descending}"
                    );
                }
            };
            table.append_rows(&rows(0, 3000)).expect("new keys");
            check(&table, 3000);
            let mut copy = table.clone();
            for from in (3000..6000).step_by(250) {
                copy.append_rows(&rows(from, from + 250)).expect("new keys");
                check(&copy, from + 250);
            }
            for at in 6000..6040 {
                copy.append_rows(&rows(at, at + 1)).expect("a new key");
            }
            check(&copy, 6040);
            check(&table, 3000);
            drop(table);
            copy.settle_keys();
            check(&copy, 6040);
            copy.append_rows(&rows(6040, 6100)).expect("new keys");
            check(&copy, 6100);
        }
    }
}
