//! Pure catalog entry, schema, and catalog store traits, live handles backed by [`Catalog`], and
//! the thread-safe [`CatalogManager`].
//!
//! Zero dependency on storage crates: [`TableCatalogEntry`] exposes pure SQL metadata (`schema`
//! and `revision`), [`CatalogStore`] manages schemas without system-table providers, and
//! [`CatalogHandle`] wraps `Arc<RwLock<Catalog>>` directly.

use std::any::Any;
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::{Arc, RwLock};

use brew_common::sequence::Counter;
use brew_common::{Error, Field, Result};

use crate::catalog::{Catalog, Sequence};
use crate::index::Index;
use crate::macros::Macro;
use crate::name::{QualifiedName, same_name};
use crate::table::TableMeta;
use crate::view::View;

/// Lightweight snapshot context passed to catalog lookups and DDL mutations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CatalogSnapshot {
    /// Committed catalog/transaction snapshot revision visible to the caller.
    pub revision: u64,
    /// Whether the caller's transaction is read-only and must reject catalog mutations.
    pub read_only: bool,
}

impl CatalogSnapshot {
    /// Creates a read-write catalog snapshot at `revision`.
    #[must_use]
    pub const fn read_write(revision: u64) -> Self {
        Self { revision, read_only: false }
    }

    /// Creates a read-only catalog snapshot at `revision`.
    #[must_use]
    pub const fn read_only(revision: u64) -> Self {
        Self { revision, read_only: true }
    }
}

/// Category of an entry stored inside a [`SchemaEntry`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum EntryKind {
    /// Base table metadata.
    Table,
    /// SQL view definition.
    View,
    /// Monotonic sequence generator.
    Sequence,
    /// Scalar or table macro.
    Macro,
    /// Secondary or key index.
    Index,
    /// User-defined type alias or enum.
    Type,
    /// Registered function entry.
    Function,
}

/// Base trait for every object registered in a catalog schema.
pub trait CatalogEntry: Any + Debug + Send + Sync {
    /// Entry category.
    fn kind(&self) -> EntryKind;

    /// Stable object identifier used by `duckdb_*` and `pg_catalog` metadata views.
    fn oid(&self) -> i64;

    /// Unqualified entry name.
    fn name(&self) -> &str;

    /// Views this entry as a [`TableCatalogEntry`] if it is a table.
    fn as_table(&self) -> Option<&dyn TableCatalogEntry> {
        None
    }

    /// Views this entry as a [`ViewCatalogEntry`] if it is a view.
    fn as_view(&self) -> Option<&dyn ViewCatalogEntry> {
        None
    }

    /// Views this entry as a [`SequenceCatalogEntry`] if it is a sequence.
    fn as_sequence(&self) -> Option<&dyn SequenceCatalogEntry> {
        None
    }

    /// Views this entry as a [`MacroCatalogEntry`] if it is a macro.
    fn as_macro(&self) -> Option<&dyn MacroCatalogEntry> {
        None
    }

    /// Views this entry as an [`IndexCatalogEntry`] if it is an index.
    fn as_index(&self) -> Option<&dyn IndexCatalogEntry> {
        None
    }
}

/// Pure catalog metadata for a base table.
pub trait TableCatalogEntry: CatalogEntry {
    /// Declared column schema of the table.
    fn schema(&self) -> &[Field];

    /// Current committed metadata revision of this table.
    fn revision(&self) -> u64;
}

/// Catalog metadata for a SQL view.
pub trait ViewCatalogEntry: CatalogEntry {
    /// Canonical SQL definition of the view.
    fn sql(&self) -> &str;

    /// Output column schema of the view.
    fn schema(&self) -> &[Field];
}

/// Catalog metadata for a sequence.
pub trait SequenceCatalogEntry: CatalogEntry {
    /// Advances the sequence and returns the next value.
    ///
    /// # Errors
    /// Returns an error if the sequence is exhausted or locked out.
    fn next_value(&self) -> Result<i64>;
}

/// Catalog metadata for a scalar or table macro.
pub trait MacroCatalogEntry: CatalogEntry {
    /// True if this macro expands to a table relation rather than a scalar expression.
    fn is_table_macro(&self) -> bool;
}

/// Catalog metadata for an index attached to a table.
pub trait IndexCatalogEntry: CatalogEntry {
    /// Target table name this index belongs to.
    fn table_name(&self) -> &str;

    /// Whether this index enforces uniqueness.
    fn is_unique(&self) -> bool;
}

/// One schema inside a [`CatalogStore`], managing visibility and lifecycle of its entries.
pub trait SchemaEntry: Debug + Send + Sync {
    /// Schema name.
    fn name(&self) -> &str;

    /// Stable schema OID.
    fn oid(&self) -> i64;

    /// Looks up a single entry by kind and name visible to `snapshot`.
    ///
    /// # Errors
    /// Returns an error if catalog access fails.
    fn lookup(
        &self,
        snapshot: CatalogSnapshot,
        kind: EntryKind,
        name: &str,
    ) -> Result<Option<Arc<dyn CatalogEntry>>>;

    /// Lists all entries of `kind` visible to `snapshot`.
    ///
    /// # Errors
    /// Returns an error if catalog scanning fails.
    fn list(&self, snapshot: CatalogSnapshot, kind: EntryKind) -> Result<Vec<Arc<dyn CatalogEntry>>>;

    /// Drops an entry from this schema within `snapshot`.
    ///
    /// # Errors
    /// Returns an error if the snapshot/catalog is read-only, the entry is missing (when
    /// `!if_exists`), or it has active dependents.
    fn drop_entry(
        &self,
        snapshot: CatalogSnapshot,
        kind: EntryKind,
        name: &str,
        if_exists: bool,
    ) -> Result<()>;
}

/// Top-level attached database catalog (memory, file, temp, system, or external).
pub trait CatalogStore: Debug + Send + Sync {
    /// Attached catalog name.
    fn name(&self) -> &str;

    /// Stable catalog OID.
    fn oid(&self) -> i64;

    /// Whether this catalog is engine-owned (`system`, `temp`).
    fn is_internal(&self) -> bool;

    /// Whether this catalog was attached read-only.
    fn is_read_only(&self) -> bool;

    /// Looks up a schema by name visible to `snapshot`.
    ///
    /// # Errors
    /// Returns an error if lookup fails.
    fn get_schema(
        &self,
        snapshot: CatalogSnapshot,
        name: &str,
    ) -> Result<Option<Arc<dyn SchemaEntry>>>;

    /// Lists all schemas visible to `snapshot`.
    ///
    /// # Errors
    /// Returns an error if enumeration fails.
    fn list_schemas(&self, snapshot: CatalogSnapshot) -> Result<Vec<Arc<dyn SchemaEntry>>>;

    /// Creates a new schema within `snapshot`.
    ///
    /// # Errors
    /// Returns an error if the catalog or snapshot is read-only or the schema already exists.
    fn create_schema(
        &self,
        snapshot: CatalogSnapshot,
        name: &str,
        if_not_exists: bool,
    ) -> Result<Arc<dyn SchemaEntry>>;

    /// Drops a schema within `snapshot`.
    ///
    /// # Errors
    /// Returns an error if the catalog or snapshot is read-only, the schema is missing, or it is
    /// non-empty.
    fn drop_schema(&self, snapshot: CatalogSnapshot, name: &str, if_exists: bool) -> Result<()>;
}

/// Live [`TableCatalogEntry`] wrapping pure [`TableMeta`] fields.
#[derive(Debug)]
struct TableHandle {
    name: String,
    oid: i64,
    schema: Vec<Field>,
    revision: u64,
}

impl TableHandle {
    #[must_use]
    fn from_meta(meta: &TableMeta) -> Self {
        Self {
            name: meta.name().table.clone(),
            oid: meta.oid(),
            schema: meta.columns().to_vec(),
            revision: meta.revision(),
        }
    }
}

impl CatalogEntry for TableHandle {
    fn kind(&self) -> EntryKind {
        EntryKind::Table
    }

    fn oid(&self) -> i64 {
        self.oid
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn as_table(&self) -> Option<&dyn TableCatalogEntry> {
        Some(self)
    }
}

impl TableCatalogEntry for TableHandle {
    fn schema(&self) -> &[Field] {
        &self.schema
    }

    fn revision(&self) -> u64 {
        self.revision
    }
}

/// Live [`ViewCatalogEntry`] wrapping a catalog [`View`].
#[derive(Debug)]
struct ViewHandle {
    name: String,
    oid: i64,
    sql: String,
    schema: Vec<Field>,
}

impl ViewHandle {
    #[must_use]
    fn from_view(view: &View) -> Self {
        Self {
            name: view.name().table.clone(),
            oid: view.oid(),
            sql: view.sql().to_owned(),
            schema: view.columns(),
        }
    }
}

impl CatalogEntry for ViewHandle {
    fn kind(&self) -> EntryKind {
        EntryKind::View
    }

    fn oid(&self) -> i64 {
        self.oid
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn as_view(&self) -> Option<&dyn ViewCatalogEntry> {
        Some(self)
    }
}

impl ViewCatalogEntry for ViewHandle {
    fn sql(&self) -> &str {
        &self.sql
    }

    fn schema(&self) -> &[Field] {
        &self.schema
    }
}

/// Live [`SequenceCatalogEntry`] wrapping a catalog [`Sequence`].
#[derive(Debug)]
struct SequenceHandle {
    name: String,
    oid: i64,
    counter: Arc<Counter>,
}

impl SequenceHandle {
    #[must_use]
    fn from_sequence(sequence: &Sequence) -> Self {
        Self {
            name: sequence.name().table.clone(),
            oid: sequence.oid(),
            counter: Arc::clone(sequence.counter()),
        }
    }
}

impl CatalogEntry for SequenceHandle {
    fn kind(&self) -> EntryKind {
        EntryKind::Sequence
    }

    fn oid(&self) -> i64 {
        self.oid
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn as_sequence(&self) -> Option<&dyn SequenceCatalogEntry> {
        Some(self)
    }
}

impl SequenceCatalogEntry for SequenceHandle {
    fn next_value(&self) -> Result<i64> {
        self.counter.next()
    }
}

/// Live [`MacroCatalogEntry`] wrapping a catalog [`Macro`].
#[derive(Debug)]
struct MacroHandle {
    name: String,
    oid: i64,
    is_table_macro: bool,
}

impl MacroHandle {
    #[must_use]
    fn from_macro(mac: &Macro) -> Self {
        Self { name: mac.name.table.clone(), oid: mac.oid, is_table_macro: mac.table }
    }
}

impl CatalogEntry for MacroHandle {
    fn kind(&self) -> EntryKind {
        EntryKind::Macro
    }

    fn oid(&self) -> i64 {
        self.oid
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn as_macro(&self) -> Option<&dyn MacroCatalogEntry> {
        Some(self)
    }
}

impl MacroCatalogEntry for MacroHandle {
    fn is_table_macro(&self) -> bool {
        self.is_table_macro
    }
}

/// Live [`IndexCatalogEntry`] wrapping a catalog [`Index`].
#[derive(Debug)]
struct IndexHandle {
    name: String,
    oid: i64,
    table_name: String,
    unique: bool,
}

impl IndexHandle {
    #[must_use]
    fn from_index(index: &Index, table_name: impl Into<String>) -> Self {
        Self {
            name: index.name.clone(),
            oid: index.oid,
            table_name: table_name.into(),
            unique: index.unique,
        }
    }
}

impl CatalogEntry for IndexHandle {
    fn kind(&self) -> EntryKind {
        EntryKind::Index
    }

    fn oid(&self) -> i64 {
        self.oid
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn as_index(&self) -> Option<&dyn IndexCatalogEntry> {
        Some(self)
    }
}

impl IndexCatalogEntry for IndexHandle {
    fn table_name(&self) -> &str {
        &self.table_name
    }

    fn is_unique(&self) -> bool {
        self.unique
    }
}

/// Live [`SchemaEntry`] handle backed by a shared [`Catalog`].
#[derive(Debug)]
struct SchemaHandle {
    catalog: Arc<RwLock<Catalog>>,
    database_name: String,
    schema_name: String,
    oid: i64,
    read_only: bool,
}

impl SchemaHandle {
    fn read_catalog(&self) -> Result<std::sync::RwLockReadGuard<'_, Catalog>> {
        self.catalog.read().map_err(|_| Error::internal("catalog lock poisoned"))
    }

    fn write_catalog(&self) -> Result<std::sync::RwLockWriteGuard<'_, Catalog>> {
        self.catalog.write().map_err(|_| Error::internal("catalog lock poisoned"))
    }
}

impl SchemaEntry for SchemaHandle {
    fn name(&self) -> &str {
        &self.schema_name
    }

    fn oid(&self) -> i64 {
        self.oid
    }

    fn lookup(
        &self,
        _snapshot: CatalogSnapshot,
        kind: EntryKind,
        name: &str,
    ) -> Result<Option<Arc<dyn CatalogEntry>>> {
        let guard = self.read_catalog()?;
        let Some(db) = guard.databases().iter().find(|d| same_name(d.name(), &self.database_name))
        else {
            return Ok(None);
        };
        let Some(schema) = db.schemas().iter().find(|s| same_name(s.name(), &self.schema_name))
        else {
            return Ok(None);
        };
        let found: Option<Arc<dyn CatalogEntry>> = match kind {
            EntryKind::Table => schema
                .tables()
                .iter()
                .find(|t| same_name(&t.name().table, name))
                .map(|t| Arc::new(TableHandle::from_meta(t)) as Arc<dyn CatalogEntry>),
            EntryKind::View => schema
                .views()
                .iter()
                .find(|v| same_name(&v.name().table, name))
                .map(|v| Arc::new(ViewHandle::from_view(v)) as Arc<dyn CatalogEntry>),
            EntryKind::Sequence => schema
                .sequences()
                .iter()
                .find(|s| same_name(&s.name().table, name))
                .map(|s| Arc::new(SequenceHandle::from_sequence(s)) as Arc<dyn CatalogEntry>),
            EntryKind::Macro => schema
                .macros()
                .iter()
                .find(|m| same_name(&m.name.table, name))
                .map(|m| Arc::new(MacroHandle::from_macro(m)) as Arc<dyn CatalogEntry>),
            EntryKind::Index => schema.tables().iter().find_map(|t| {
                t.indexes().iter().find(|i| same_name(&i.name, name)).map(|i| {
                    Arc::new(IndexHandle::from_index(i, t.name().table.clone()))
                        as Arc<dyn CatalogEntry>
                })
            }),
            EntryKind::Type | EntryKind::Function => None,
        };
        Ok(found)
    }

    fn list(
        &self,
        _snapshot: CatalogSnapshot,
        kind: EntryKind,
    ) -> Result<Vec<Arc<dyn CatalogEntry>>> {
        let guard = self.read_catalog()?;
        let Some(db) = guard.databases().iter().find(|d| same_name(d.name(), &self.database_name))
        else {
            return Ok(Vec::new());
        };
        let Some(schema) = db.schemas().iter().find(|s| same_name(s.name(), &self.schema_name))
        else {
            return Ok(Vec::new());
        };
        let entries: Vec<Arc<dyn CatalogEntry>> = match kind {
            EntryKind::Table => schema
                .tables()
                .iter()
                .map(|t| Arc::new(TableHandle::from_meta(t)) as Arc<dyn CatalogEntry>)
                .collect(),
            EntryKind::View => schema
                .views()
                .iter()
                .map(|v| Arc::new(ViewHandle::from_view(v)) as Arc<dyn CatalogEntry>)
                .collect(),
            EntryKind::Sequence => schema
                .sequences()
                .iter()
                .map(|s| Arc::new(SequenceHandle::from_sequence(s)) as Arc<dyn CatalogEntry>)
                .collect(),
            EntryKind::Macro => schema
                .macros()
                .iter()
                .map(|m| Arc::new(MacroHandle::from_macro(m)) as Arc<dyn CatalogEntry>)
                .collect(),
            EntryKind::Index => schema
                .tables()
                .iter()
                .flat_map(|t| {
                    t.indexes().iter().map(|i| {
                        Arc::new(IndexHandle::from_index(i, t.name().table.clone()))
                            as Arc<dyn CatalogEntry>
                    })
                })
                .collect(),
            EntryKind::Type | EntryKind::Function => Vec::new(),
        };
        Ok(entries)
    }

    fn drop_entry(
        &self,
        snapshot: CatalogSnapshot,
        kind: EntryKind,
        name: &str,
        if_exists: bool,
    ) -> Result<()> {
        if self.read_only || snapshot.read_only {
            return Err(Error::invalid_input(
                "cannot drop catalog entry in a read-only catalog/transaction",
            ));
        }
        let mut guard = self.write_catalog()?;
        let qname = QualifiedName::new(&self.database_name, &self.schema_name, name);
        let res = match kind {
            EntryKind::Table => guard.drop_table(&qname),
            EntryKind::View => guard.drop_view(&qname),
            EntryKind::Sequence => guard.drop_sequence(&qname, false),
            EntryKind::Macro => guard.drop_macro(&qname, None),
            EntryKind::Index => {
                guard.drop_index(&[&self.database_name, &self.schema_name, name], if_exists)?;
                Ok(())
            }
            EntryKind::Type | EntryKind::Function => {
                Err(Error::not_implemented("dropping type/function entries via SchemaEntry"))
            }
        };
        match res {
            Ok(()) => Ok(()),
            Err(_) if if_exists => Ok(()),
            Err(err) => Err(err),
        }
    }
}

/// Live [`CatalogStore`] handle exposing one attached database of a shared [`Catalog`].
#[derive(Debug)]
pub struct CatalogHandle {
    catalog: Arc<RwLock<Catalog>>,
    database_name: String,
    oid: i64,
    internal: bool,
    read_only: bool,
}

impl CatalogHandle {
    /// Opens a [`CatalogHandle`] for an attached database in `catalog`.
    ///
    /// # Errors
    /// Returns an error if `database_name` is not attached or the catalog lock is poisoned.
    pub fn open(
        catalog: Arc<RwLock<Catalog>>,
        database_name: &str,
        internal: bool,
        read_only: bool,
    ) -> Result<Self> {
        let oid = {
            let guard = catalog.read().map_err(|_| Error::internal("catalog lock poisoned"))?;
            let db = guard
                .databases()
                .iter()
                .find(|d| same_name(d.name(), database_name))
                .ok_or_else(|| {
                    Error::catalog(format!("Database \"{database_name}\" does not exist"))
                })?;
            db.oid()
        };
        Ok(Self {
            catalog,
            database_name: database_name.to_owned(),
            oid,
            internal,
            read_only,
        })
    }
}

impl CatalogStore for CatalogHandle {
    fn name(&self) -> &str {
        &self.database_name
    }

    fn oid(&self) -> i64 {
        self.oid
    }

    fn is_internal(&self) -> bool {
        self.internal
    }

    fn is_read_only(&self) -> bool {
        self.read_only
    }

    fn get_schema(
        &self,
        _snapshot: CatalogSnapshot,
        name: &str,
    ) -> Result<Option<Arc<dyn SchemaEntry>>> {
        let guard = self.catalog.read().map_err(|_| Error::internal("catalog lock poisoned"))?;
        let Some(db) = guard.databases().iter().find(|d| same_name(d.name(), &self.database_name))
        else {
            return Ok(None);
        };
        let Some(schema) = db.schemas().iter().find(|s| same_name(s.name(), name)) else {
            return Ok(None);
        };
        Ok(Some(Arc::new(SchemaHandle {
            catalog: Arc::clone(&self.catalog),
            database_name: self.database_name.clone(),
            schema_name: schema.name().to_owned(),
            oid: schema.oid(),
            read_only: self.read_only,
        })))
    }

    fn list_schemas(&self, _snapshot: CatalogSnapshot) -> Result<Vec<Arc<dyn SchemaEntry>>> {
        let guard = self.catalog.read().map_err(|_| Error::internal("catalog lock poisoned"))?;
        let Some(db) = guard.databases().iter().find(|d| same_name(d.name(), &self.database_name))
        else {
            return Ok(Vec::new());
        };
        Ok(db
            .schemas()
            .iter()
            .map(|schema| {
                Arc::new(SchemaHandle {
                    catalog: Arc::clone(&self.catalog),
                    database_name: self.database_name.clone(),
                    schema_name: schema.name().to_owned(),
                    oid: schema.oid(),
                    read_only: self.read_only,
                }) as Arc<dyn SchemaEntry>
            })
            .collect())
    }

    fn create_schema(
        &self,
        snapshot: CatalogSnapshot,
        name: &str,
        if_not_exists: bool,
    ) -> Result<Arc<dyn SchemaEntry>> {
        if self.read_only || snapshot.read_only {
            return Err(Error::invalid_input(
                "cannot create schema in a read-only catalog/transaction",
            ));
        }
        {
            let mut guard =
                self.catalog.write().map_err(|_| Error::internal("catalog lock poisoned"))?;
            if let Err(err) = guard.create_schema(&self.database_name, name)
                && !if_not_exists
            {
                return Err(err);
            }
        }
        self.get_schema(snapshot, name)?
            .ok_or_else(|| Error::catalog(format!("Schema \"{name}\" was not found after creation")))
    }

    fn drop_schema(&self, snapshot: CatalogSnapshot, name: &str, if_exists: bool) -> Result<()> {
        if self.read_only || snapshot.read_only {
            return Err(Error::invalid_input(
                "cannot drop schema in a read-only catalog/transaction",
            ));
        }
        let mut guard =
            self.catalog.write().map_err(|_| Error::internal("catalog lock poisoned"))?;
        match guard.drop_schema(&self.database_name, name, false) {
            Ok(()) => Ok(()),
            Err(_) if if_exists => Ok(()),
            Err(err) => Err(err),
        }
    }
}

/// Thread-safe manager tracking attached catalogs.
#[derive(Debug, Default)]
pub struct CatalogManager {
    catalogs: RwLock<BTreeMap<String, Arc<dyn CatalogStore>>>,
}

impl CatalogManager {
    /// Creates an empty catalog manager.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Attaches a catalog under its lowercase name.
    ///
    /// # Panics
    /// Panics if the internal lock is poisoned.
    pub fn attach(&self, catalog: Arc<dyn CatalogStore>) {
        let mut guard = self.catalogs.write().expect("catalog manager lock poisoned");
        guard.insert(catalog.name().to_ascii_lowercase(), catalog);
    }

    /// Detaches a catalog by name, returning it if present.
    ///
    /// # Panics
    /// Panics if the internal lock is poisoned.
    #[must_use]
    pub fn detach(&self, name: &str) -> Option<Arc<dyn CatalogStore>> {
        let mut guard = self.catalogs.write().expect("catalog manager lock poisoned");
        guard.remove(&name.to_ascii_lowercase())
    }

    /// Looks up an attached catalog case-insensitively.
    ///
    /// # Panics
    /// Panics if the internal lock is poisoned.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<Arc<dyn CatalogStore>> {
        let guard = self.catalogs.read().expect("catalog manager lock poisoned");
        guard.get(&name.to_ascii_lowercase()).cloned()
    }

    /// Returns a snapshot of all currently attached catalogs in name order.
    ///
    /// # Panics
    /// Panics if the internal lock is poisoned.
    #[must_use]
    pub fn list(&self) -> Vec<Arc<dyn CatalogStore>> {
        let guard = self.catalogs.read().expect("catalog manager lock poisoned");
        guard.values().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, RwLock};

    use brew_common::sequence::{Counter, Options};
    use brew_common::{Field, LogicalType, Result};

    use super::{CatalogHandle, CatalogManager, CatalogSnapshot, EntryKind};
    use crate::catalog::{Catalog, DEFAULT_CATALOG, DEFAULT_SCHEMA, DETACHED};
    use crate::index::Index;
    use crate::macros::{Macro, Overload, Parameter};
    use crate::name::QualifiedName;
    use crate::view::View;

    #[test]
    fn catalog_manager_exposes_tables_views_sequences_macros_and_indexes() -> Result<()> {
        let mut catalog = Catalog::new();
        let table_name = QualifiedName::new(DEFAULT_CATALOG, DEFAULT_SCHEMA, "items");
        catalog.create_table(
            table_name.clone(),
            vec![
                Field::new("id", LogicalType::BigInt),
                Field::new("label", LogicalType::Varchar),
            ],
        )?;
        let initial_rev = catalog.table(&table_name)?.revision();

        catalog.create_index_meta(
            &table_name,
            Index {
                name: "idx_items_label".to_owned(),
                unique: true,
                columns: vec![1],
                plain: true,
                expressions: "[label]".to_owned(),
                sql: "CREATE UNIQUE INDEX idx_items_label ON items (label);".to_owned(),
                oid: DETACHED,
            },
            false,
        )?;
        let expected_rev = catalog.table(&table_name)?.revision();
        assert!(expected_rev > initial_rev);

        catalog.create_view(View::new(
            QualifiedName::new(DEFAULT_CATALOG, DEFAULT_SCHEMA, "items_v"),
            "SELECT id FROM items".to_owned(),
            "CREATE VIEW items_v AS SELECT id FROM items;".to_owned(),
            Vec::new(),
            vec![Field::new("id", LogicalType::BigInt)],
        ))?;

        let counter = Counter::register(
            "item_seq",
            Options { increment: 1, min: 1, max: i64::MAX, start: 10, cycle: false },
        );
        catalog.create_sequence(
            QualifiedName::new(DEFAULT_CATALOG, DEFAULT_SCHEMA, "item_seq"),
            counter,
            false,
            false,
        )?;

        catalog.create_macro(
            Macro {
                name: QualifiedName::new(DEFAULT_CATALOG, DEFAULT_SCHEMA, "add_one"),
                table: false,
                overloads: vec![Overload {
                    parameters: vec![Parameter {
                        name: "x".to_owned(),
                        ty: None,
                        default: None,
                    }],
                    body: "(x + 1)".to_owned(),
                    aggregating: false,
                }],
                oid: DETACHED,
            },
            false,
            false,
        )?;
        catalog.create_macro(
            Macro {
                name: QualifiedName::new(DEFAULT_CATALOG, DEFAULT_SCHEMA, "items_fn"),
                table: true,
                overloads: vec![Overload {
                    parameters: Vec::new(),
                    body: "SELECT * FROM items".to_owned(),
                    aggregating: false,
                }],
                oid: DETACHED,
            },
            false,
            false,
        )?;

        let shared = Arc::new(RwLock::new(catalog));
        let handle = Arc::new(CatalogHandle::open(shared, DEFAULT_CATALOG, false, false)?);
        let manager = CatalogManager::new();
        manager.attach(handle);

        let snap = CatalogSnapshot::read_write(1);
        let cat = manager.get("MEMORY").expect("case-insensitive catalog lookup");
        assert_eq!(cat.name(), DEFAULT_CATALOG);
        assert!(!cat.is_internal());
        assert!(!cat.is_read_only());

        let main = cat.get_schema(snap, "MAIN")?.expect("main schema");
        assert_eq!(main.name(), DEFAULT_SCHEMA);

        // Table lookup & list.
        let tbl_entry = main.lookup(snap, EntryKind::Table, "ITEMS")?.expect("items table");
        assert_eq!(tbl_entry.kind(), EntryKind::Table);
        let tbl = tbl_entry.as_table().expect("table view");
        assert_eq!(tbl.schema().len(), 2);
        assert_eq!(tbl.revision(), expected_rev);
        assert_eq!(main.list(snap, EntryKind::Table)?.len(), 1);

        // View lookup & list.
        let view_entry = main.lookup(snap, EntryKind::View, "items_v")?.expect("items_v view");
        assert_eq!(view_entry.kind(), EntryKind::View);
        let view = view_entry.as_view().expect("view trait");
        assert_eq!(view.sql(), "SELECT id FROM items");
        assert_eq!(view.schema().len(), 1);
        assert_eq!(main.list(snap, EntryKind::View)?.len(), 1);

        // Sequence lookup, next_value, & list.
        let seq_entry = main.lookup(snap, EntryKind::Sequence, "item_seq")?.expect("sequence");
        assert_eq!(seq_entry.kind(), EntryKind::Sequence);
        let seq = seq_entry.as_sequence().expect("sequence trait");
        assert_eq!(seq.next_value()?, 10);
        assert_eq!(seq.next_value()?, 11);
        assert_eq!(main.list(snap, EntryKind::Sequence)?.len(), 1);

        // Macro lookup & list (scalar and table).
        let scalar = main.lookup(snap, EntryKind::Macro, "add_one")?.expect("scalar macro");
        assert!(!scalar.as_macro().expect("macro trait").is_table_macro());
        let tbl_mac = main.lookup(snap, EntryKind::Macro, "items_fn")?.expect("table macro");
        assert!(tbl_mac.as_macro().expect("macro trait").is_table_macro());
        assert_eq!(main.list(snap, EntryKind::Macro)?.len(), 2);

        // Index lookup & list.
        let idx_entry = main.lookup(snap, EntryKind::Index, "idx_items_label")?.expect("index");
        assert_eq!(idx_entry.kind(), EntryKind::Index);
        let idx = idx_entry.as_index().expect("index trait");
        assert_eq!(idx.table_name(), "items");
        assert!(idx.is_unique());
        assert_eq!(main.list(snap, EntryKind::Index)?.len(), 1);

        // Read-only snapshot refuses mutations.
        let ro_snap = CatalogSnapshot::read_only(1);
        assert!(main.drop_entry(ro_snap, EntryKind::Index, "idx_items_label", false).is_err());

        // Drop each entry kind cleanly.
        main.drop_entry(snap, EntryKind::Index, "idx_items_label", false)?;
        assert!(main.lookup(snap, EntryKind::Index, "idx_items_label")?.is_none());
        main.drop_entry(snap, EntryKind::Index, "idx_items_label", true)?;

        main.drop_entry(snap, EntryKind::View, "items_v", false)?;
        assert!(main.lookup(snap, EntryKind::View, "items_v")?.is_none());

        main.drop_entry(snap, EntryKind::Sequence, "item_seq", false)?;
        assert!(main.lookup(snap, EntryKind::Sequence, "item_seq")?.is_none());

        main.drop_entry(snap, EntryKind::Macro, "add_one", false)?;
        assert!(main.lookup(snap, EntryKind::Macro, "add_one")?.is_none());

        main.drop_entry(snap, EntryKind::Table, "items", false)?;
        assert!(main.lookup(snap, EntryKind::Table, "items")?.is_none());
        main.drop_entry(snap, EntryKind::Table, "items", true)?;
        Ok(())
    }

    #[test]
    fn catalog_manager_schemas_attach_detach_and_read_only() -> Result<()> {
        let mut catalog = Catalog::new();
        catalog.attach("analytics")?;
        let shared = Arc::new(RwLock::new(catalog));

        // Opening an unknown database fails.
        assert!(CatalogHandle::open(Arc::clone(&shared), "missing_db", false, false).is_err());

        let mem = Arc::new(CatalogHandle::open(Arc::clone(&shared), DEFAULT_CATALOG, false, false)?);
        let ro = Arc::new(CatalogHandle::open(Arc::clone(&shared), "analytics", false, true)?);

        let manager = CatalogManager::new();
        manager.attach(mem);
        manager.attach(ro);
        assert_eq!(manager.list().len(), 2);

        let snap = CatalogSnapshot::read_write(1);
        let cat = manager.get(DEFAULT_CATALOG).expect("memory attached");
        assert_eq!(cat.list_schemas(snap)?.len(), 1);

        // Create schema, idempotent with if_not_exists, error without.
        let s = cat.create_schema(snap, "staging", false)?;
        assert_eq!(s.name(), "staging");
        assert_eq!(cat.list_schemas(snap)?.len(), 2);
        assert!(cat.create_schema(snap, "staging", false).is_err());
        let s2 = cat.create_schema(snap, "staging", true)?;
        assert_eq!(s2.oid(), s.oid());

        // Drop schema and if_exists.
        cat.drop_schema(snap, "staging", false)?;
        assert!(cat.get_schema(snap, "staging")?.is_none());
        assert!(cat.drop_schema(snap, "staging", false).is_err());
        cat.drop_schema(snap, "staging", true)?;

        // Read-only catalog refuses schema mutations.
        let ro_cat = manager.get("analytics").expect("analytics attached");
        assert!(ro_cat.is_read_only());
        assert!(ro_cat.create_schema(snap, "denied", false).is_err());
        assert!(ro_cat.drop_schema(snap, DEFAULT_SCHEMA, false).is_err());

        // Detach removes catalog from manager.
        let detached = manager.detach("ANALYTICS").expect("detached analytics");
        assert_eq!(detached.name(), "analytics");
        assert!(manager.get("analytics").is_none());
        assert_eq!(manager.list().len(), 1);
        Ok(())
    }
}
