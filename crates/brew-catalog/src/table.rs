//! Pure SQL table metadata: a name, columns, constraints, indexes, defaults, alterations,
//! persisted constraint serialization/restoration, and revision tracking.

use std::sync::atomic::{AtomicU64, Ordering};

use brew_common::{
    Clustering, DeclaredType, Error, Field, IdentifierCompare, LogicalType, Result, SqlState,
    Value,
};

use crate::catalog::DETACHED;
use crate::constraints::{ForeignKeySpec, IndexSpec, TableConstraints};
use crate::keys::{Constraint, ForeignKey, Identity, Key};
use crate::name::{QualifiedName, same_name};

/// Where table revisions are counted from, one counter for the process.
///
/// One counter rather than one per catalog, because a transaction compares a table in the catalog
/// it took a snapshot of with the same table in the committed catalog, and the two catalogs count
/// their own changes apart from that point on. A number drawn here is never drawn again, so two
/// tables with the same revision are the same version.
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
/// inside [`TableMeta::new`] would report the duplicate after the old table was already gone.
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
#[must_use]
pub fn pg_text(value: &Value) -> String {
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

/// Pure SQL metadata for one table.
#[derive(Debug, Clone)]
pub struct TableMeta {
    name: QualifiedName,
    columns: Vec<Field>,
    /// What `duckdb_tables()` reports as `table_oid`, stamped by the catalog when this goes in.
    oid: i64,
    /// The order the rows are meant to be stored in, if anybody declared one.
    clustering: Option<Clustering>,
    /// The primary key and the unique constraints, checked on every write.
    keys: Vec<Key>,
    /// The `DEFAULT` of each column as the SQL of its expression, or empty when no column has one.
    defaults: Vec<Option<String>>,
    /// The PostgreSQL type each column was declared with, or empty when no column has one.
    types: Vec<Option<DeclaredType>>,
    /// The expression of each generated column as SQL, or empty when no column is one.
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
    order: Vec<Constraint>,
    /// The keys written as constraints of the table, `PRIMARY KEY (a)`, rather than on a column,
    /// by place in `keys`. Only `duckdb_tables().sql` tells the two apart.
    apart: Vec<usize>,
    /// The indexes over it, in the order they were created.
    indexes: Vec<crate::Index>,
    /// The sequences its defaults call `nextval` on, which it depends on the way the pin records it:
    /// a `DROP SEQUENCE` without `CASCADE` is refused while this table is there.
    sequences: Vec<QualifiedName>,
    /// Which version of the table this is, drawn from [`next_revision`] whenever the catalog hands
    /// the table out to be changed. A clone keeps it, so a transaction can tell whether the
    /// committed table is still the one its snapshot holds.
    revision: u64,
}

impl TableMeta {
    /// Fresh table metadata with no constraints or indexes.
    ///
    /// # Errors
    ///
    /// If two columns have the same bytes as their name.
    pub fn new(name: QualifiedName, columns: Vec<Field>) -> Result<Self> {
        duplicate_check(&columns, IdentifierCompare::Exact)?;
        Ok(Self {
            name,
            columns,
            oid: DETACHED,
            clustering: None,
            keys: Vec::new(),
            defaults: Vec::new(),
            types: Vec::new(),
            generated: Vec::new(),
            collations: Vec::new(),
            identities: Vec::new(),
            checks: Vec::new(),
            foreign: Vec::new(),
            order: Vec::new(),
            apart: Vec::new(),
            indexes: Vec::new(),
            sequences: Vec::new(),
            revision: next_revision(),
        })
    }

    /// Restores table metadata from parsed persisted declarations.
    ///
    /// # Errors
    ///
    /// If two columns have the same bytes as their name.
    #[allow(clippy::too_many_arguments)]
    fn restored(
        name: QualifiedName,
        columns: Vec<Field>,
        clustering: Option<Clustering>,
        keys: Vec<Key>,
        indexes: Vec<crate::Index>,
        defaults: Vec<Option<String>>,
        types: Vec<Option<DeclaredType>>,
        generated: Vec<Option<String>>,
        identities: Vec<Option<Identity>>,
        checks: Vec<String>,
        foreign: Vec<ForeignKey>,
        order: Vec<Constraint>,
        apart: Vec<usize>,
    ) -> Result<Self> {
        duplicate_check(&columns, IdentifierCompare::Exact)?;
        Ok(Self {
            name,
            columns,
            oid: DETACHED,
            clustering,
            keys,
            defaults,
            types,
            generated,
            collations: Vec::new(),
            identities,
            checks,
            foreign,
            order,
            apart,
            indexes,
            sequences: Vec::new(),
            revision: next_revision(),
        })
    }

    /// Encodes the keys, foreign keys, defaults, generated expressions, identities, checks,
    /// declared types, constraint ordering, and indexes of this table into a [`TableConstraints`]
    /// snapshot for persistence.
    ///
    /// A foreign key targeting a different schema or catalog is omitted (along with its entry in
    /// `order`), because a single-schema file format has no way to name another schema and a
    /// checkpoint must not refuse to persist rows because of one cross-schema declaration.
    ///
    /// # Errors
    ///
    /// If any column or constraint index exceeds what `u16` can address in a persisted file.
    pub fn to_constraints(&self) -> Result<TableConstraints> {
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
        let mut stored = TableConstraints::default();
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
            stored.foreign.push(ForeignKeySpec {
                columns: places(&foreign.columns)?,
                table: foreign.table.table.clone(),
                referenced: places(&foreign.referenced)?,
            });
        }
        let width = self.columns.len();
        // A generated column keeps its expression where a default would go, marked 7 in the
        // order below, which a build that predates it reads as a default.
        if self.defaults.iter().chain(&self.generated).any(Option::is_some) {
            stored.defaults = self.defaults.clone();
            stored.defaults.resize(width, None);
            for (at, expression) in self.generated.iter().enumerate() {
                if expression.is_some()
                    && let Some(slot) = stored.defaults.get_mut(at)
                {
                    slot.clone_from(expression);
                }
            }
        }
        if self.types.iter().any(Option::is_some) {
            stored.types = self.types.clone();
            stored.types.resize(width, None);
        }
        stored.checks = self.checks.clone();
        // A key is 0, or 4 when it was written apart from its columns, a check 1, a foreign key 2
        // and a `NOT NULL` 3.
        for constraint in &self.order {
            let (kind, at) = match *constraint {
                Constraint::Key(at) if self.apart.contains(&at) => (4, at),
                Constraint::Key(at) => (0, at),
                Constraint::Check(at) => (1, at),
                Constraint::Foreign(at) => match kept.get(at).copied().flatten() {
                    Some(at) => (2, at),
                    None => continue,
                },
                Constraint::NotNull(at) => (3, at),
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
            stored.indexes.push(IndexSpec {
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

    /// Restores [`TableMeta`] from a persisted schema and [`TableConstraints`] snapshot.
    ///
    /// # Errors
    ///
    /// If `columns` contains duplicate column names.
    pub fn from_constraints(
        name: QualifiedName,
        columns: Vec<Field>,
        clustering: Option<Clustering>,
        stored: &TableConstraints,
    ) -> Result<Self> {
        duplicate_check(&columns, IdentifierCompare::Exact)?;
        let (keys, foreign) = restored_keys(&name, stored);
        let (defaults, generated) = restored_generated(stored);
        let types = stored.types.clone();
        let identities = restored_identities(stored, columns.len());
        let checks = stored.checks.clone();
        let order = restored_order(stored);
        let apart = restored_apart(stored);
        let indexes = restored_indexes(stored);
        Self::restored(
            name, columns, clustering, keys, indexes, defaults, types, generated, identities,
            checks, foreign, order, apart,
        )
    }

    /// The number the catalog tables join on, and [`DETACHED`] for a table not in a catalog.
    #[must_use]
    pub fn oid(&self) -> i64 {
        self.oid
    }

    /// Stamps the oid on this table metadata.
    pub fn stamp(&mut self, oid: i64) {
        self.oid = oid;
    }

    /// Stamps an oid on each index, drawn from `next`.
    pub fn stamp_indexes(&mut self, mut next: impl FnMut() -> i64) {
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
    #[must_use]
    pub fn column_index(&self, name: &str) -> Option<usize> {
        self.columns
            .iter()
            .position(|column| column.name == name)
            .or_else(|| self.columns.iter().position(|column| same_name(&column.name, name)))
    }

    /// The order the rows are meant to be stored in, if one was declared.
    #[must_use]
    pub fn clustering(&self) -> Option<&Clustering> {
        self.clustering.as_ref()
    }

    /// Sets the clustering declaration directly without checking column names.
    pub fn set_clustering(&mut self, clustering: Option<Clustering>) {
        self.clustering = clustering;
    }

    /// Declares the order the rows are meant to be stored in, or clears the declaration.
    ///
    /// # Errors
    ///
    /// If the declaration names a column this table does not have, or names one twice.
    pub fn cluster_by(&mut self, clustering: Option<Clustering>) -> Result<()> {
        self.clustering = match clustering {
            None => None,
            Some(asked) => Some(asked.checked(&self.columns)?),
        };
        Ok(())
    }

    /// Which version of the table this is. See the field.
    #[must_use]
    pub fn revision(&self) -> u64 {
        self.revision
    }

    /// Draws a new revision for this table metadata.
    pub fn touch_revision(&mut self) {
        self.revision = next_revision();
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

    /// Appends an index to this table's metadata.
    pub fn push_index_meta(&mut self, index: crate::Index) {
        self.indexes.push(index);
    }

    /// Removes the index at this place in [`Self::indexes`].
    pub fn drop_index_meta(&mut self, at: usize) {
        self.indexes.remove(at);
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
    pub fn set_order(&mut self, order: Vec<Constraint>) {
        self.order = order;
    }

    /// Declares which keys were written as constraints of the table rather than on a column, by
    /// place in [`TableMeta::keys`].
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
    pub fn constraints(&self) -> Vec<Constraint> {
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

    /// Declares the table's keys, marking the columns of any primary key `NOT NULL`.
    ///
    /// # Errors
    ///
    /// If a key names a column the table does not have.
    pub fn apply_keys_meta(&mut self, keys: Vec<Key>) -> Result<()> {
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
        Ok(())
    }

    /// Which of the keys and plain unique indexes, in the order of [`Self::guards`], is over the
    /// columns `key` in any order, and its columns in its own order.
    #[must_use]
    pub fn held_key(&self, key: &[usize]) -> Option<(usize, &[usize])> {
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
    /// [`Self::held_key`] in its order, then the plain indexes that are not unique. Each comes with
    /// its place among them and whether it is a key or a unique index.
    pub fn fronted(&self) -> impl Iterator<Item = (usize, &[usize], bool)> {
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
    #[must_use]
    pub fn front_of(&self, front: &[usize], next: Option<usize>) -> Option<(usize, &[usize], bool)> {
        self.fronted().find(|&(_, held, _)| {
            let width = front.len() + usize::from(next.is_some());
            held.len() >= width
                && held[..front.len()].iter().all(|column| front.contains(column))
                && next.is_none_or(|next| held[front.len()] == next)
        })
    }

    /// Whether a prefix lookup can read the rows whose columns `front` are given, through a key or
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

    /// Every column of a key or a plain index, which a write where the row is leaves alone, since
    /// the keys held for the next read would be wrong.
    #[must_use]
    pub fn keyed(&self) -> Vec<usize> {
        let mut keyed: Vec<usize> =
            self.fronted().flat_map(|(_, held, _)| held.iter().copied()).collect();
        keyed.sort_unstable();
        keyed.dedup();
        keyed
    }

    /// The columns of each key and plain unique index, each in its own order.
    #[must_use]
    pub fn point_keys(&self) -> Vec<&[usize]> {
        let unique = self.indexes.iter().filter(|index| index.unique && index.plain);
        self.keys
            .iter()
            .map(|held| held.columns.as_slice())
            .chain(unique.map(|index| index.columns.as_slice()))
            .collect()
    }

    /// Whether a point lookup can find a row by the columns `key`, given values of their types.
    #[must_use]
    pub fn finds_by(&self, key: &[usize]) -> bool {
        self.held_key(key).is_some()
    }

    /// Whether a range lookup can read the rows in the order of the one column `key`, given a
    /// bound of its type.
    #[must_use]
    pub fn ranges_by(&self, key: usize) -> bool {
        let ranged = self.columns.get(key).is_some_and(|field| {
            matches!(field.ty, LogicalType::Integer | LogicalType::BigInt | LogicalType::Varchar)
        });
        ranged && self.held_key(&[key]).is_some_and(|(_, held)| held == [key])
    }

    /// The column lists of every non-unique plain index on this table, in creation order.
    #[must_use]
    pub fn non_unique_plain_indexes(&self) -> Vec<Vec<usize>> {
        self.indexes
            .iter()
            .filter(|index| !index.unique && index.plain)
            .map(|index| index.columns.clone())
            .collect()
    }

    /// Adds sequences a default now uses to the ones the table depends on.
    fn depend_on(&mut self, sequences: Vec<QualifiedName>) {
        for name in sequences {
            if !self.sequences.contains(&name) {
                self.sequences.push(name);
            }
        }
    }

    /// Applies one `ALTER TABLE` change to this metadata and returns whether the alteration moves
    /// or reshapes row data (`true` for rename, column rename/add/drop, and type change; `false`
    /// for default, `NOT NULL`, and key additions).
    ///
    /// # Errors
    ///
    /// The pin's metadata refusals: a duplicate column name, dropping the last column, dropping a
    /// column referenced by a key or foreign key, dropping `NOT NULL` from a primary key column,
    /// or adding a second primary key or duplicate unique key.
    pub fn alter_meta(&mut self, alteration: crate::Alteration) -> Result<bool> {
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
                    self.order.retain(|held| !matches!(held, Constraint::Check(_)));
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
                    self.order.retain(|&held| held != Constraint::NotNull(column));
                    for held in &mut self.order {
                        if let Constraint::NotNull(at) = held {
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
                self.add_key_meta(columns, primary)?;
                moved = false;
            }
        }
        Ok(moved)
    }

    /// Adds a primary key or unique constraint to this table's metadata.
    ///
    /// # Errors
    ///
    /// If the table already has a primary key, or already has a unique key over the same columns.
    pub fn add_key_meta(&mut self, columns: Vec<usize>, primary: bool) -> Result<()> {
        let names = |columns: &[usize]| {
            columns.iter().map(|&at| self.columns[at].name.as_str()).collect::<Vec<_>>()
        };
        let key = Key { columns, primary };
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
        self.order.push(Constraint::Key(self.keys.len()));
        // The pin writes a key added later apart from its columns, the way `PRIMARY KEY (a)` is.
        self.apart.push(self.keys.len());
        if primary {
            for &column in &key.columns {
                if !self.columns[column].not_null {
                    self.columns[column].not_null = true;
                    self.order.push(Constraint::NotNull(column));
                }
            }
        }
        self.keys.push(key);
        Ok(())
    }
}

/// The keys and foreign keys a table opened from a persisted snapshot was created with.
fn restored_keys(name: &QualifiedName, stored: &TableConstraints) -> (Vec<Key>, Vec<ForeignKey>) {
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

/// The order of a table's constraints out of what [`TableMeta::to_constraints`] wrote, leaving out
/// any kind tag this build does not know.
fn restored_order(stored: &TableConstraints) -> Vec<Constraint> {
    stored
        .order
        .iter()
        .filter_map(|&(kind, at)| {
            let at = usize::from(at);
            match kind {
                0 | 4 => Some(Constraint::Key(at)),
                1 => Some(Constraint::Check(at)),
                2 => Some(Constraint::Foreign(at)),
                3 => Some(Constraint::NotNull(at)),
                _ => None,
            }
        })
        .collect()
}

/// The defaults and the generated expressions [`TableMeta::to_constraints`] wrote down.
fn restored_generated(stored: &TableConstraints) -> (Vec<Option<String>>, Vec<Option<String>>) {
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

/// The identity columns [`TableMeta::to_constraints`] wrote down, one per column, or empty when
/// no column is one.
fn restored_identities(stored: &TableConstraints, width: usize) -> Vec<Option<Identity>> {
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

/// The keys [`TableMeta::to_constraints`] wrote down as written apart from their columns.
fn restored_apart(stored: &TableConstraints) -> Vec<usize> {
    stored.order.iter().filter(|&&(kind, _)| kind == 4).map(|&(_, at)| usize::from(at)).collect()
}

/// A table's indexes out of what [`TableMeta::to_constraints`] wrote, with no oid yet.
fn restored_indexes(stored: &TableConstraints) -> Vec<crate::Index> {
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

#[cfg(test)]
mod tests {
    use brew_common::{DeclaredType, Field, LogicalType, Result};

    use super::TableMeta;
    use crate::catalog::{DEFAULT_CATALOG, DEFAULT_SCHEMA, DETACHED};
    use crate::constraints::TableConstraints;
    use crate::index::Index;
    use crate::keys::{Constraint, ForeignKey, Identity, Key};
    use crate::name::QualifiedName;

    fn sample_columns() -> Vec<Field> {
        vec![
            Field { name: "id".to_owned(), ty: LogicalType::BigInt, not_null: true },
            Field { name: "code".to_owned(), ty: LogicalType::Varchar, not_null: true },
            Field::new("qty", LogicalType::Integer),
            Field::new("total", LogicalType::BigInt),
            Field::new("seq_always", LogicalType::BigInt),
            Field::new("seq_default", LogicalType::BigInt),
            Field::new("parent_id", LogicalType::BigInt),
            Field::new("ext_id", LogicalType::BigInt),
        ]
    }

    #[test]
    fn empty_table_constraints_predicates() -> Result<()> {
        let name = QualifiedName::new(DEFAULT_CATALOG, DEFAULT_SCHEMA, "plain");
        let cols = vec![Field::new("a", LogicalType::Integer)];
        let meta = TableMeta::new(name.clone(), cols.clone())?;

        let stored = meta.to_constraints()?;
        assert!(stored.is_empty());
        assert!(!stored.is_keyed());
        assert!(!stored.is_declared());
        assert!(!stored.is_typed());

        let restored = TableMeta::from_constraints(name, cols, None, &stored)?;
        assert!(restored.keys().is_empty());
        assert!(restored.foreign().is_empty());
        assert!(restored.checks().is_empty());
        assert!(restored.indexes().is_empty());
        assert_eq!(restored.default(0), None);
        assert_eq!(restored.generated(0), None);
        assert_eq!(restored.identity(0), None);
        assert_eq!(restored.declared_type(0), None);
        Ok(())
    }

    #[test]
    fn to_and_from_constraints_round_trip_full_schema() -> Result<()> {
        let name = QualifiedName::new(DEFAULT_CATALOG, DEFAULT_SCHEMA, "orders");
        let cols = sample_columns();
        let mut meta = TableMeta::new(name.clone(), cols.clone())?;

        // PK (inline) + UNIQUE (written apart).
        meta.apply_keys_meta(vec![
            Key { columns: vec![0], primary: true },
            Key { columns: vec![1, 2], primary: false },
        ])?;
        meta.set_apart(vec![1]);

        // One same-schema FK (kept) and two cross-schema/cross-catalog FKs (omitted).
        meta.set_foreign(vec![
            ForeignKey {
                columns: vec![7],
                table: QualifiedName::new(DEFAULT_CATALOG, "other_schema", "ext"),
                referenced: vec![0],
            },
            ForeignKey {
                columns: vec![6],
                table: QualifiedName::new(DEFAULT_CATALOG, DEFAULT_SCHEMA, "parents"),
                referenced: vec![0],
            },
            ForeignKey {
                columns: vec![7],
                table: QualifiedName::new("other_db", DEFAULT_SCHEMA, "ext2"),
                referenced: vec![0],
            },
        ]);

        // Defaults and generated column expression (generated stored in defaults slot with kind 7).
        meta.set_defaults(vec![
            None,
            Some("'NEW'".to_owned()),
            Some("1".to_owned()),
            None,
            None,
            None,
            None,
            None,
        ]);
        meta.set_generated(vec![
            None,
            None,
            None,
            Some("(qty * 10)".to_owned()),
            None,
            None,
            None,
            None,
        ]);

        // Identities: Always (kind 5) and ByDefault (kind 6).
        meta.set_identities(vec![
            None,
            None,
            None,
            None,
            Some(Identity::Always),
            Some(Identity::ByDefault),
            None,
            None,
        ]);

        // CHECK constraints.
        meta.set_checks(vec!["qty > 0".to_owned(), "code <> ''".to_owned()]);

        // Declared PostgreSQL types.
        let varchar_16 = DeclaredType { oid: 1043, typmod: 20 };
        let int8 = DeclaredType { oid: 20, typmod: -1 };
        meta.set_types(vec![
            Some(int8),
            Some(varchar_16),
            None,
            None,
            None,
            None,
            None,
            None,
        ]);

        // Explicit declaration order mixing inline key (0), apart key (4), checks (1),
        // cross-schema FK (dropped), same-schema FK (reindexed 1 -> 0), and NOT NULL (3).
        meta.set_order(vec![
            Constraint::Key(0),
            Constraint::NotNull(1),
            Constraint::Foreign(0), // cross-schema -> omitted
            Constraint::Check(0),
            Constraint::Foreign(1), // same-schema -> remapped to index 0
            Constraint::Key(1),     // apart -> kind 4
            Constraint::Check(1),
            Constraint::Foreign(2), // cross-catalog -> omitted
        ]);

        // Indexes (plain unique + expression index).
        meta.push_index_meta(Index {
            name: "idx_orders_code".to_owned(),
            unique: true,
            columns: vec![1],
            plain: true,
            expressions: "[code]".to_owned(),
            sql: "CREATE UNIQUE INDEX idx_orders_code ON orders (code);".to_owned(),
            oid: 42,
        });
        meta.push_index_meta(Index {
            name: "idx_orders_expr".to_owned(),
            unique: false,
            columns: vec![2],
            plain: false,
            expressions: "[(qty + 1)]".to_owned(),
            sql: "CREATE INDEX idx_orders_expr ON orders ((qty + 1));".to_owned(),
            oid: 43,
        });

        let stored = meta.to_constraints()?;
        assert!(!stored.is_empty());
        assert!(stored.is_keyed());
        assert!(stored.is_declared());
        assert!(stored.is_typed());

        // Verify wire-format encoding details directly.
        assert_eq!(stored.keys, vec![(vec![0], true), (vec![1, 2], false)]);
        assert_eq!(stored.foreign.len(), 1);
        assert_eq!(stored.foreign[0].table, "parents");
        assert_eq!(stored.foreign[0].columns, vec![6]);
        assert_eq!(stored.foreign[0].referenced, vec![0]);
        assert_eq!(stored.defaults[1].as_deref(), Some("'NEW'"));
        assert_eq!(stored.defaults[3].as_deref(), Some("(qty * 10)"));
        assert_eq!(
            stored.order,
            vec![
                (0, 0), // inline PK
                (3, 1), // NOT NULL code
                (1, 0), // CHECK 0
                (2, 0), // same-schema FK reindexed to 0
                (4, 1), // apart UNIQUE key 1
                (1, 1), // CHECK 1
                (5, 4), // identity Always on col 4
                (6, 5), // identity ByDefault on col 5
                (7, 3), // generated expression on col 3
            ]
        );

        // Restore and verify 100% fidelity (minus omitted cross-schema FKs and detached index OIDs).
        let restored = TableMeta::from_constraints(name.clone(), cols, None, &stored)?;
        assert_eq!(restored.oid(), DETACHED);
        assert_eq!(restored.keys(), meta.keys());
        assert!(!restored.written_apart(0));
        assert!(restored.written_apart(1));

        assert_eq!(
            restored.foreign(),
            &[ForeignKey {
                columns: vec![6],
                table: QualifiedName::new(DEFAULT_CATALOG, DEFAULT_SCHEMA, "parents"),
                referenced: vec![0],
            }]
        );

        assert_eq!(restored.default(0), None);
        assert_eq!(restored.default(1), Some("'NEW'"));
        assert_eq!(restored.default(2), Some("1"));
        assert_eq!(restored.default(3), None); // moved into generated, not left in defaults
        assert_eq!(restored.generated(3), Some("(qty * 10)"));
        assert!(restored.has_generated());

        assert_eq!(restored.identity(0), None);
        assert_eq!(restored.identity(4), Some(Identity::Always));
        assert_eq!(restored.identity(5), Some(Identity::ByDefault));

        assert_eq!(restored.checks(), &["qty > 0".to_owned(), "code <> ''".to_owned()]);
        assert_eq!(restored.declared_type(0), Some(int8));
        assert_eq!(restored.declared_type(1), Some(varchar_16));
        assert_eq!(restored.declared_type(2), None);

        assert_eq!(
            restored.constraints(),
            vec![
                Constraint::Key(0),
                Constraint::NotNull(1),
                Constraint::Check(0),
                Constraint::Foreign(0),
                Constraint::Key(1),
                Constraint::Check(1),
                Constraint::NotNull(0), // implied by PK, appended by constraints()
            ]
        );

        assert_eq!(restored.indexes().len(), 2);
        assert_eq!(restored.indexes()[0].name, "idx_orders_code");
        assert!(restored.indexes()[0].unique);
        assert!(restored.indexes()[0].plain);
        assert_eq!(restored.indexes()[0].columns, vec![1]);
        assert_eq!(restored.indexes()[0].oid, DETACHED);
        assert_eq!(restored.indexes()[1].name, "idx_orders_expr");
        assert!(!restored.indexes()[1].unique);
        assert!(!restored.indexes()[1].plain);
        assert_eq!(restored.indexes()[1].expressions, "[(qty + 1)]");
        assert_eq!(restored.indexes()[1].oid, DETACHED);

        // Re-encoding the restored metadata yields the exact same TableConstraints snapshot.
        assert_eq!(restored.to_constraints()?, stored);
        Ok(())
    }

    #[test]
    fn from_constraints_ignores_unknown_order_tags_and_rejects_duplicate_columns() -> Result<()> {
        let name = QualifiedName::new(DEFAULT_CATALOG, DEFAULT_SCHEMA, "compat");
        let cols = vec![Field::new("a", LogicalType::Integer)];
        let stored = TableConstraints {
            order: vec![(99, 0), (3, 0)],
            ..TableConstraints::default()
        };
        let restored = TableMeta::from_constraints(name.clone(), cols, None, &stored)?;
        assert!(restored.constraints().is_empty());

        let dup_cols = vec![
            Field::new("a", LogicalType::Integer),
            Field::new("a", LogicalType::Varchar),
        ];
        assert!(TableMeta::from_constraints(name, dup_cols, None, &stored).is_err());
        Ok(())
    }
}
