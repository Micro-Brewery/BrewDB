//! Transactional catalog entry, schema, and catalog traits and live handles backed by
//! [`DatabaseState`] and [`brew_storage::engine::TableStorage`].

use std::any::Any;
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::{Arc, RwLock};

use brew_catalog::{Index, Macro, QualifiedName, Sequence, TableMeta, View, same_name};
use brew_common::sequence::Counter;
use brew_common::{Error, Field, Result};
use brew_storage::engine::{TableStorage, TxnContext};
use brew_storage::system_table::SystemTableProvider;

use crate::state::DatabaseState;

/// Category of an entry stored inside a [`SchemaEntry`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum EntryKind {
    /// Base table backed by a [`TableStorage`].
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

/// Catalog metadata for a base table, delegating all row data and statistics to [`TableStorage`].
pub trait TableCatalogEntry: CatalogEntry {
    /// Declared column schema of the table.
    fn schema(&self) -> &[Field];

    /// Underlying physical storage backend for this table.
    fn storage(&self) -> &dyn TableStorage;

    /// Current committed metadata/data revision of this table.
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

/// One schema inside a [`CatalogStore`], managing transactional visibility of its entries.
pub trait SchemaEntry: Debug + Send + Sync {
    /// Schema name.
    fn name(&self) -> &str;

    /// Stable schema OID.
    fn oid(&self) -> i64;

    /// Looks up a single entry by kind and name visible to `txn`.
    ///
    /// # Errors
    /// Returns an error if catalog access fails.
    fn lookup(
        &self,
        txn: &TxnContext,
        kind: EntryKind,
        name: &str,
    ) -> Result<Option<Arc<dyn CatalogEntry>>>;

    /// Lists all entries of `kind` visible to `txn`.
    ///
    /// # Errors
    /// Returns an error if catalog scanning fails.
    fn list(&self, txn: &TxnContext, kind: EntryKind) -> Result<Vec<Arc<dyn CatalogEntry>>>;

    /// Drops an entry from this schema within `txn`.
    ///
    /// # Errors
    /// Returns an error if the entry is missing (when `!if_exists`) or has active dependents.
    fn drop_entry(
        &self,
        txn: &TxnContext,
        kind: EntryKind,
        name: &str,
        if_exists: bool,
    ) -> Result<()>;
}

/// Top-level attached database catalog (memory, native file, temp, system, or external).
pub trait CatalogStore: Debug + Send + Sync {
    /// Attached catalog name.
    fn name(&self) -> &str;

    /// Stable catalog OID.
    fn oid(&self) -> i64;

    /// Whether this catalog is engine-owned (`system`, `temp`).
    fn is_internal(&self) -> bool;

    /// Whether this catalog was attached read-only.
    fn is_read_only(&self) -> bool;

    /// Looks up a schema by name visible to `txn`.
    ///
    /// # Errors
    /// Returns an error if lookup fails.
    fn get_schema(&self, txn: &TxnContext, name: &str) -> Result<Option<Arc<dyn SchemaEntry>>>;

    /// Lists all schemas visible to `txn`.
    ///
    /// # Errors
    /// Returns an error if enumeration fails.
    fn list_schemas(&self, txn: &TxnContext) -> Result<Vec<Arc<dyn SchemaEntry>>>;

    /// Creates a new schema within `txn`.
    ///
    /// # Errors
    /// Returns an error if the catalog is read-only or the schema already exists.
    fn create_schema(
        &self,
        txn: &TxnContext,
        name: &str,
        if_not_exists: bool,
    ) -> Result<Arc<dyn SchemaEntry>>;

    /// Drops a schema within `txn`.
    ///
    /// # Errors
    /// Returns an error if the catalog is read-only, the schema is missing, or it is non-empty.
    fn drop_schema(&self, txn: &TxnContext, name: &str, if_exists: bool) -> Result<()>;
}

/// Live [`TableCatalogEntry`] backed by a [`TableStorage`] handle.
#[derive(Debug)]
pub(crate) struct TableHandle {
    name: String,
    oid: i64,
    schema: Vec<Field>,
    revision: u64,
    storage: Arc<dyn TableStorage>,
}

impl TableHandle {
    /// Builds a [`TableHandle`] from table metadata and its backing [`TableStorage`].
    #[must_use]
    pub(crate) fn from_parts(meta: &TableMeta, storage: Arc<dyn TableStorage>) -> Self {
        Self {
            name: meta.name().table.clone(),
            oid: meta.oid(),
            schema: meta.columns().to_vec(),
            revision: meta.revision(),
            storage,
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

    fn storage(&self) -> &dyn TableStorage {
        self.storage.as_ref()
    }

    fn revision(&self) -> u64 {
        self.revision
    }
}

/// Live [`ViewCatalogEntry`] wrapping a catalog [`View`].
#[derive(Debug)]
pub(crate) struct ViewHandle {
    name: String,
    oid: i64,
    sql: String,
    schema: Vec<Field>,
}

impl ViewHandle {
    /// Builds a [`ViewHandle`] from a catalog [`View`].
    #[must_use]
    pub(crate) fn from_view(view: &View) -> Self {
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
pub(crate) struct SequenceHandle {
    name: String,
    oid: i64,
    counter: Arc<Counter>,
}

impl SequenceHandle {
    /// Builds a [`SequenceHandle`] from a catalog [`Sequence`].
    #[must_use]
    pub(crate) fn from_sequence(sequence: &Sequence) -> Self {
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
pub(crate) struct MacroHandle {
    name: String,
    oid: i64,
    is_table_macro: bool,
}

impl MacroHandle {
    /// Builds a [`MacroHandle`] from a catalog [`Macro`].
    #[must_use]
    pub(crate) fn from_macro(mac: &Macro) -> Self {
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
pub(crate) struct IndexHandle {
    name: String,
    oid: i64,
    table_name: String,
    unique: bool,
}

impl IndexHandle {
    /// Builds an [`IndexHandle`] from a catalog [`Index`] and its owning table name.
    #[must_use]
    pub(crate) fn from_index(index: &Index, table_name: impl Into<String>) -> Self {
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

/// Live [`SchemaEntry`] handle backed by a shared [`DatabaseState`].
#[derive(Debug)]
pub(crate) struct SchemaHandle {
    state: Arc<RwLock<DatabaseState>>,
    database_name: String,
    schema_name: String,
    oid: i64,
}

impl SchemaHandle {
    fn read_state(&self) -> Result<std::sync::RwLockReadGuard<'_, DatabaseState>> {
        self.state.read().map_err(|_| Error::internal("catalog lock poisoned"))
    }

    fn write_state(&self) -> Result<std::sync::RwLockWriteGuard<'_, DatabaseState>> {
        self.state.write().map_err(|_| Error::internal("catalog lock poisoned"))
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
        _txn: &TxnContext,
        kind: EntryKind,
        name: &str,
    ) -> Result<Option<Arc<dyn CatalogEntry>>> {
        let guard = self.read_state()?;
        let Some(db) =
            guard.catalog.databases().iter().find(|d| same_name(d.name(), &self.database_name))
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
                .and_then(|t| {
                    let storage = guard.table_storage_arc_by_oid(t.oid())?;
                    Some(Arc::new(TableHandle::from_parts(t, storage)) as Arc<dyn CatalogEntry>)
                }),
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

    fn list(&self, _txn: &TxnContext, kind: EntryKind) -> Result<Vec<Arc<dyn CatalogEntry>>> {
        let guard = self.read_state()?;
        let Some(db) =
            guard.catalog.databases().iter().find(|d| same_name(d.name(), &self.database_name))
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
                .filter_map(|t| {
                    let storage = guard.table_storage_arc_by_oid(t.oid())?;
                    Some(Arc::new(TableHandle::from_parts(t, storage)) as Arc<dyn CatalogEntry>)
                })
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
        txn: &TxnContext,
        kind: EntryKind,
        name: &str,
        if_exists: bool,
    ) -> Result<()> {
        if txn.read_only {
            return Err(Error::invalid_input(
                "cannot drop catalog entry in a read-only transaction",
            ));
        }
        let mut guard = self.write_state()?;
        let qname = QualifiedName::new(&self.database_name, &self.schema_name, name);
        let res = match kind {
            EntryKind::Table => guard.drop_table(&qname),
            EntryKind::View => guard.catalog.drop_view(&qname),
            EntryKind::Sequence => guard.drop_sequence(&qname, false),
            EntryKind::Macro => guard.catalog.drop_macro(&qname, None),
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

/// Live [`CatalogStore`] handle exposing one attached database of a shared [`DatabaseState`].
#[derive(Debug)]
pub struct CatalogHandle {
    state: Arc<RwLock<DatabaseState>>,
    database_name: String,
    oid: i64,
    internal: bool,
    read_only: bool,
}

impl CatalogHandle {
    /// Opens a [`CatalogHandle`] for an attached database in `state`.
    ///
    /// # Errors
    /// Returns an error if `database_name` is not attached or the catalog lock is poisoned.
    pub fn open(
        state: Arc<RwLock<DatabaseState>>,
        database_name: &str,
        internal: bool,
        read_only: bool,
    ) -> Result<Self> {
        let oid = {
            let guard = state.read().map_err(|_| Error::internal("catalog lock poisoned"))?;
            let db = guard
                .catalog
                .databases()
                .iter()
                .find(|d| same_name(d.name(), database_name))
                .ok_or_else(|| {
                    Error::catalog(format!("Database \"{database_name}\" does not exist"))
                })?;
            db.oid()
        };
        Ok(Self {
            state,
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

    fn get_schema(&self, _txn: &TxnContext, name: &str) -> Result<Option<Arc<dyn SchemaEntry>>> {
        let guard = self.state.read().map_err(|_| Error::internal("catalog lock poisoned"))?;
        let Some(db) =
            guard.catalog.databases().iter().find(|d| same_name(d.name(), &self.database_name))
        else {
            return Ok(None);
        };
        let Some(schema) = db.schemas().iter().find(|s| same_name(s.name(), name)) else {
            return Ok(None);
        };
        Ok(Some(Arc::new(SchemaHandle {
            state: Arc::clone(&self.state),
            database_name: self.database_name.clone(),
            schema_name: schema.name().to_owned(),
            oid: schema.oid(),
        })))
    }

    fn list_schemas(&self, _txn: &TxnContext) -> Result<Vec<Arc<dyn SchemaEntry>>> {
        let guard = self.state.read().map_err(|_| Error::internal("catalog lock poisoned"))?;
        let Some(db) =
            guard.catalog.databases().iter().find(|d| same_name(d.name(), &self.database_name))
        else {
            return Ok(Vec::new());
        };
        Ok(db
            .schemas()
            .iter()
            .map(|schema| {
                Arc::new(SchemaHandle {
                    state: Arc::clone(&self.state),
                    database_name: self.database_name.clone(),
                    schema_name: schema.name().to_owned(),
                    oid: schema.oid(),
                }) as Arc<dyn SchemaEntry>
            })
            .collect())
    }

    fn create_schema(
        &self,
        txn: &TxnContext,
        name: &str,
        if_not_exists: bool,
    ) -> Result<Arc<dyn SchemaEntry>> {
        if self.read_only || txn.read_only {
            return Err(Error::invalid_input(
                "cannot create schema in a read-only catalog/transaction",
            ));
        }
        {
            let mut guard =
                self.state.write().map_err(|_| Error::internal("catalog lock poisoned"))?;
            if let Err(err) = guard.catalog.create_schema(&self.database_name, name)
                && !if_not_exists
            {
                return Err(err);
            }
        }
        self.get_schema(txn, name)?
            .ok_or_else(|| Error::catalog(format!("Schema \"{name}\" was not found after creation")))
    }

    fn drop_schema(&self, txn: &TxnContext, name: &str, if_exists: bool) -> Result<()> {
        if self.read_only || txn.read_only {
            return Err(Error::invalid_input(
                "cannot drop schema in a read-only catalog/transaction",
            ));
        }
        let mut guard = self.state.write().map_err(|_| Error::internal("catalog lock poisoned"))?;
        match guard.drop_schema(&self.database_name, name, false) {
            Ok(()) => Ok(()),
            Err(_) if if_exists => Ok(()),
            Err(err) => Err(err),
        }
    }
}

/// Thread-safe manager tracking attached catalogs and registered system table providers.
#[derive(Debug, Default)]
pub struct CatalogManager {
    catalogs: RwLock<BTreeMap<String, Arc<dyn CatalogStore>>>,
    system_tables: RwLock<Vec<Arc<dyn SystemTableProvider>>>,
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

    /// Registers a virtual system table provider.
    ///
    /// # Panics
    /// Panics if the internal lock is poisoned.
    pub fn register_system_table(&self, provider: Arc<dyn SystemTableProvider>) {
        let mut guard = self.system_tables.write().expect("system tables lock poisoned");
        guard.push(provider);
    }

    /// Returns a snapshot of all registered system table providers.
    ///
    /// # Panics
    /// Panics if the internal lock is poisoned.
    #[must_use]
    pub fn system_tables(&self) -> Vec<Arc<dyn SystemTableProvider>> {
        let guard = self.system_tables.read().expect("system tables lock poisoned");
        guard.clone()
    }
}

#[cfg(test)]
mod tests {
    use brew_catalog::{DEFAULT_CATALOG, DEFAULT_SCHEMA};
    use brew_common::{LogicalType, Value};
    use brew_storage::datasource::{ScanHints, ScanRequest, SourceStatus};
    use brew_storage::engine::TxnId;
    use brew_vector::{Chunk, Vector};

    use super::*;

    #[test]
    fn catalog_handle_exposes_tables_behind_table_storage() -> Result<()> {
        let mut state = DatabaseState::new();
        let name = QualifiedName::new(DEFAULT_CATALOG, DEFAULT_SCHEMA, "items");
        state.create_table(
            name.clone(),
            vec![
                Field::new("id", LogicalType::BigInt),
                Field::new("label", LogicalType::Varchar),
            ],
        )?;
        state.cask_mut(&name)?.append(Chunk::new(vec![
            Vector::from_values(LogicalType::BigInt, &[Value::BigInt(1), Value::BigInt(2)])?,
            Vector::from_values(
                LogicalType::Varchar,
                &[Value::Varchar("one".into()), Value::Varchar("two".into())],
            )?,
        ])?)?;

        let shared = Arc::new(RwLock::new(state));
        let handle = Arc::new(CatalogHandle::open(shared, DEFAULT_CATALOG, false, false)?);
        let manager = CatalogManager::new();
        manager.attach(handle);

        let txn = TxnContext::read_write(TxnId(1), 0);
        let cat = manager.get(DEFAULT_CATALOG).expect("default catalog attached");
        let main = cat.get_schema(&txn, DEFAULT_SCHEMA)?.expect("main schema");
        let entry = main.lookup(&txn, EntryKind::Table, "ITEMS")?.expect("items table");
        let tbl = entry.as_table().expect("table entry");
        assert_eq!(tbl.schema().len(), 2);
        assert_eq!(tbl.storage().backend_name(), "memory");

        let scan = tbl.storage().create_scan(&txn, &ScanRequest::default())?;
        scan.prepare(&ScanHints::default())?;
        let mut cursor = scan.init_local()?;
        let mut chunk = Chunk::empty(&[]);
        let mut count = 0usize;
        while cursor.next_chunk(&mut chunk)? == SourceStatus::HaveMore {
            count += chunk.len();
        }
        assert_eq!(count, 2);

        main.drop_entry(&txn, EntryKind::Table, "items", false)?;
        assert!(main.lookup(&txn, EntryKind::Table, "items")?.is_none());
        Ok(())
    }
}
