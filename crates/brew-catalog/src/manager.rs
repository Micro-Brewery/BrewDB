//! Attached catalog manager and virtual system table provider registry.

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::{Arc, RwLock};

use brew_storage::table_function::TableFunction;

use crate::entry::CatalogStore;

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
