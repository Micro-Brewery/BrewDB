//! Pure SQL table metadata: a name, columns, constraints, indexes, defaults, and revision.

mod alter;
mod metadata;

use std::sync::atomic::{AtomicU64, Ordering};

use brew_common::{
    Clustering, DeclaredType, Error, Field, IdentifierCompare, LogicalType, Result, SqlState,
    Value,
};

use crate::catalog::DETACHED;
use crate::keys::{ForeignKey, Identity, Key};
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
    order: Vec<crate::Constraint>,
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

    /// Restores table metadata from persisted declarations.
    ///
    /// # Errors
    ///
    /// If two columns have the same bytes as their name.
    #[allow(clippy::too_many_arguments)]
    pub fn restored(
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
        order: Vec<crate::Constraint>,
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
}
