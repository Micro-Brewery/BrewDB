//! DuckDB-style transactional catalog traits decoupling metadata from physical storage.
//!
//! Upper layers resolve tables, views, sequences, macros, and indexes through [`Catalog`],
//! [`SchemaEntry`], and [`CatalogEntry`] without matching concrete `enum Entry` or `enum Rows`
//! variants. Concrete table storage lives behind [`brew_storage::api::TableStorage`].

use std::any::Any;
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::{Arc, RwLock};

use brew_common::{Field, Result};
use brew_expr::table_function::TableFunction;
use brew_storage::api::{TableStorage, TxnContext};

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

/// One schema inside a [`Catalog`], managing transactional visibility of its entries.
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
pub trait Catalog: Debug + Send + Sync {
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

/// Extension hook allowing subsystems (`brew-catalog`, `brew-functions`, `brew-engine`) to
/// contribute virtual system tables (`duckdb_*`, `pg_catalog.*`, `information_schema.*`) without
/// circular dependencies.
pub trait SystemTableProvider: Debug + Send + Sync {
    /// Target schema name (for example `"main"`, `"pg_catalog"`, or `"information_schema"`).
    fn schema_name(&self) -> &str;

    /// Virtual table or table-function name.
    fn table_name(&self) -> &str;

    /// Table function implementation backing scans of this system table.
    fn table_function(&self) -> Arc<dyn TableFunction>;
}

/// Thread-safe manager tracking attached catalogs and registered system table providers.
#[derive(Debug, Default)]
pub struct CatalogManager {
    catalogs: RwLock<BTreeMap<String, Arc<dyn Catalog>>>,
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
    pub fn attach(&self, catalog: Arc<dyn Catalog>) {
        let mut guard = self.catalogs.write().expect("catalog manager lock poisoned");
        guard.insert(catalog.name().to_ascii_lowercase(), catalog);
    }

    /// Detaches a catalog by name, returning it if present.
    ///
    /// # Panics
    /// Panics if the internal lock is poisoned.
    #[must_use]
    pub fn detach(&self, name: &str) -> Option<Arc<dyn Catalog>> {
        let mut guard = self.catalogs.write().expect("catalog manager lock poisoned");
        guard.remove(&name.to_ascii_lowercase())
    }

    /// Looks up an attached catalog case-insensitively.
    ///
    /// # Panics
    /// Panics if the internal lock is poisoned.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<Arc<dyn Catalog>> {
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
