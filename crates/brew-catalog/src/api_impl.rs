//! Live implementations of the [`crate::api`] transactional catalog traits backed by
//! [`crate::Catalog`] and [`brew_storage::api::TableStorage`].

use std::sync::{Arc, RwLock};

use brew_common::sequence::Counter;
use brew_common::{Error, Field, Result};
use brew_storage::api::{TableStorage, TxnContext};

use crate::api::{
    Catalog as CatalogTrait, CatalogEntry, EntryKind, IndexCatalogEntry, MacroCatalogEntry,
    SchemaEntry, SequenceCatalogEntry, TableCatalogEntry, ViewCatalogEntry,
};
use crate::name::{QualifiedName, same_name};
use crate::{Catalog, Index, Macro, Sequence, Table, View};

/// Trait-based [`TableCatalogEntry`] backed by a [`TableStorage`] handle.
#[derive(Debug)]
pub struct TableEntryAdapter {
    name: String,
    oid: i64,
    schema: Vec<Field>,
    revision: u64,
    storage: Arc<dyn TableStorage>,
}

impl TableEntryAdapter {
    /// Builds a [`TableEntryAdapter`] from a catalog [`Table`].
    #[must_use]
    pub fn from_table(table: &Table) -> Self {
        Self {
            name: table.name().table.clone(),
            oid: table.oid(),
            schema: table.columns().to_vec(),
            revision: table.revision(),
            storage: table.as_storage(),
        }
    }
}

impl CatalogEntry for TableEntryAdapter {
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

impl TableCatalogEntry for TableEntryAdapter {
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

/// Trait-based [`ViewCatalogEntry`] wrapping a catalog [`View`].
#[derive(Debug)]
pub struct ViewEntryAdapter {
    name: String,
    oid: i64,
    sql: String,
    schema: Vec<Field>,
}

impl ViewEntryAdapter {
    /// Builds a [`ViewEntryAdapter`] from a catalog [`View`].
    #[must_use]
    pub fn from_view(view: &View) -> Self {
        Self {
            name: view.name().table.clone(),
            oid: view.oid(),
            sql: view.sql().to_owned(),
            schema: view.columns(),
        }
    }
}

impl CatalogEntry for ViewEntryAdapter {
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

impl ViewCatalogEntry for ViewEntryAdapter {
    fn sql(&self) -> &str {
        &self.sql
    }

    fn schema(&self) -> &[Field] {
        &self.schema
    }
}

/// Trait-based [`SequenceCatalogEntry`] wrapping a catalog [`Sequence`].
#[derive(Debug)]
pub struct SequenceEntryAdapter {
    name: String,
    oid: i64,
    counter: Arc<Counter>,
}

impl SequenceEntryAdapter {
    /// Builds a [`SequenceEntryAdapter`] from a catalog [`Sequence`].
    #[must_use]
    pub fn from_sequence(sequence: &Sequence) -> Self {
        Self {
            name: sequence.name().table.clone(),
            oid: sequence.oid(),
            counter: Arc::clone(sequence.counter()),
        }
    }
}

impl CatalogEntry for SequenceEntryAdapter {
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

impl SequenceCatalogEntry for SequenceEntryAdapter {
    fn next_value(&self) -> Result<i64> {
        self.counter.next()
    }
}

/// Trait-based [`MacroCatalogEntry`] wrapping a catalog [`Macro`].
#[derive(Debug)]
pub struct MacroEntryAdapter {
    name: String,
    oid: i64,
    is_table_macro: bool,
}

impl MacroEntryAdapter {
    /// Builds a [`MacroEntryAdapter`] from a catalog [`Macro`].
    #[must_use]
    pub fn from_macro(mac: &Macro) -> Self {
        Self { name: mac.name.table.clone(), oid: mac.oid, is_table_macro: mac.table }
    }
}

impl CatalogEntry for MacroEntryAdapter {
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

impl MacroCatalogEntry for MacroEntryAdapter {
    fn is_table_macro(&self) -> bool {
        self.is_table_macro
    }
}

/// Trait-based [`IndexCatalogEntry`] wrapping a catalog [`Index`].
#[derive(Debug)]
pub struct IndexEntryAdapter {
    name: String,
    oid: i64,
    table_name: String,
    unique: bool,
}

impl IndexEntryAdapter {
    /// Builds an [`IndexEntryAdapter`] from a catalog [`Index`] and its owning table name.
    #[must_use]
    pub fn from_index(index: &Index, table_name: impl Into<String>) -> Self {
        Self {
            name: index.name.clone(),
            oid: index.oid,
            table_name: table_name.into(),
            unique: index.unique,
        }
    }
}

impl CatalogEntry for IndexEntryAdapter {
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

impl IndexCatalogEntry for IndexEntryAdapter {
    fn table_name(&self) -> &str {
        &self.table_name
    }

    fn is_unique(&self) -> bool {
        self.unique
    }
}

/// Live [`SchemaEntry`] adapter backed by a shared [`Catalog`].
#[derive(Debug)]
pub struct SchemaAdapter {
    catalog: Arc<RwLock<Catalog>>,
    database_name: String,
    schema_name: String,
    oid: i64,
}

impl SchemaAdapter {
    fn read_catalog(&self) -> Result<std::sync::RwLockReadGuard<'_, Catalog>> {
        self.catalog.read().map_err(|_| Error::internal("catalog lock poisoned"))
    }

    fn write_catalog(&self) -> Result<std::sync::RwLockWriteGuard<'_, Catalog>> {
        self.catalog.write().map_err(|_| Error::internal("catalog lock poisoned"))
    }
}

impl SchemaEntry for SchemaAdapter {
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
                .map(|t| Arc::new(TableEntryAdapter::from_table(t)) as Arc<dyn CatalogEntry>),
            EntryKind::View => schema
                .views()
                .iter()
                .find(|v| same_name(&v.name().table, name))
                .map(|v| Arc::new(ViewEntryAdapter::from_view(v)) as Arc<dyn CatalogEntry>),
            EntryKind::Sequence => schema
                .sequences()
                .iter()
                .find(|s| same_name(&s.name().table, name))
                .map(|s| Arc::new(SequenceEntryAdapter::from_sequence(s)) as Arc<dyn CatalogEntry>),
            EntryKind::Macro => schema
                .macros()
                .iter()
                .find(|m| same_name(&m.name.table, name))
                .map(|m| Arc::new(MacroEntryAdapter::from_macro(m)) as Arc<dyn CatalogEntry>),
            EntryKind::Index => schema.tables().iter().find_map(|t| {
                t.indexes().iter().find(|i| same_name(&i.name, name)).map(|i| {
                    Arc::new(IndexEntryAdapter::from_index(i, t.name().table.clone()))
                        as Arc<dyn CatalogEntry>
                })
            }),
            EntryKind::Type | EntryKind::Function => None,
        };
        Ok(found)
    }

    fn list(&self, _txn: &TxnContext, kind: EntryKind) -> Result<Vec<Arc<dyn CatalogEntry>>> {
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
                .map(|t| Arc::new(TableEntryAdapter::from_table(t)) as Arc<dyn CatalogEntry>)
                .collect(),
            EntryKind::View => schema
                .views()
                .iter()
                .map(|v| Arc::new(ViewEntryAdapter::from_view(v)) as Arc<dyn CatalogEntry>)
                .collect(),
            EntryKind::Sequence => schema
                .sequences()
                .iter()
                .map(|s| Arc::new(SequenceEntryAdapter::from_sequence(s)) as Arc<dyn CatalogEntry>)
                .collect(),
            EntryKind::Macro => schema
                .macros()
                .iter()
                .map(|m| Arc::new(MacroEntryAdapter::from_macro(m)) as Arc<dyn CatalogEntry>)
                .collect(),
            EntryKind::Index => schema
                .tables()
                .iter()
                .flat_map(|t| {
                    t.indexes().iter().map(|i| {
                        Arc::new(IndexEntryAdapter::from_index(i, t.name().table.clone()))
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
            return Err(Error::invalid_input("cannot drop catalog entry in a read-only transaction"));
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

/// Live [`crate::api::Catalog`] adapter exposing one attached database of a shared [`Catalog`].
#[derive(Debug)]
pub struct CatalogAdapter {
    catalog: Arc<RwLock<Catalog>>,
    database_name: String,
    oid: i64,
    internal: bool,
    read_only: bool,
}

impl CatalogAdapter {
    /// Creates a [`CatalogAdapter`] for an attached database in `catalog`.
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
                .ok_or_else(|| Error::catalog(format!("Database \"{database_name}\" does not exist")))?;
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

impl CatalogTrait for CatalogAdapter {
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
        let guard = self.catalog.read().map_err(|_| Error::internal("catalog lock poisoned"))?;
        let Some(db) = guard.databases().iter().find(|d| same_name(d.name(), &self.database_name))
        else {
            return Ok(None);
        };
        let Some(schema) = db.schemas().iter().find(|s| same_name(s.name(), name)) else {
            return Ok(None);
        };
        Ok(Some(Arc::new(SchemaAdapter {
            catalog: Arc::clone(&self.catalog),
            database_name: self.database_name.clone(),
            schema_name: schema.name().to_owned(),
            oid: schema.oid(),
        })))
    }

    fn list_schemas(&self, _txn: &TxnContext) -> Result<Vec<Arc<dyn SchemaEntry>>> {
        let guard = self.catalog.read().map_err(|_| Error::internal("catalog lock poisoned"))?;
        let Some(db) = guard.databases().iter().find(|d| same_name(d.name(), &self.database_name))
        else {
            return Ok(Vec::new());
        };
        Ok(db
            .schemas()
            .iter()
            .map(|schema| {
                Arc::new(SchemaAdapter {
                    catalog: Arc::clone(&self.catalog),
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
            return Err(Error::invalid_input("cannot create schema in a read-only catalog/transaction"));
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
        self.get_schema(txn, name)?
            .ok_or_else(|| Error::catalog(format!("Schema \"{name}\" was not found after creation")))
    }

    fn drop_schema(&self, txn: &TxnContext, name: &str, if_exists: bool) -> Result<()> {
        if self.read_only || txn.read_only {
            return Err(Error::invalid_input("cannot drop schema in a read-only catalog/transaction"));
        }
        let mut guard = self.catalog.write().map_err(|_| Error::internal("catalog lock poisoned"))?;
        match guard.drop_schema(&self.database_name, name, false) {
            Ok(()) => Ok(()),
            Err(_) if if_exists => Ok(()),
            Err(err) => Err(err),
        }
    }
}

#[cfg(test)]
mod tests {
    use brew_common::{LogicalType, Value};
    use brew_expr::datasource::{ScanHints, ScanRequest, SourceStatus};
    use brew_storage::api::TxnId;
    use brew_vector::{Chunk, Vector};

    use super::*;
    use crate::api::CatalogManager;
    use crate::{DEFAULT_CATALOG, DEFAULT_SCHEMA};

    #[test]
    fn catalog_adapter_exposes_tables_behind_table_storage() -> Result<()> {
        let mut catalog = Catalog::new();
        let name = QualifiedName::new(DEFAULT_CATALOG, DEFAULT_SCHEMA, "items");
        catalog.create_table(
            name.clone(),
            vec![
                Field::new("id", LogicalType::BigInt),
                Field::new("label", LogicalType::Varchar),
            ],
        )?;
        catalog.table_mut(&name)?.append(Chunk::new(vec![
            Vector::from_values(LogicalType::BigInt, &[Value::BigInt(1), Value::BigInt(2)])?,
            Vector::from_values(
                LogicalType::Varchar,
                &[Value::Varchar("one".into()), Value::Varchar("two".into())],
            )?,
        ])?)?;

        let shared = Arc::new(RwLock::new(catalog));
        let adapter = Arc::new(CatalogAdapter::open(shared, DEFAULT_CATALOG, false, false)?);
        let manager = CatalogManager::new();
        manager.attach(adapter);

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
