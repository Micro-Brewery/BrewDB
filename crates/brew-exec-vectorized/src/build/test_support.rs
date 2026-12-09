//! In-memory test catalog and table resolver helpers for unit tests in `brew-exec-vectorized`.

use std::collections::HashMap;
use std::sync::Arc;

use brew_catalog::{Catalog, QualifiedName, View};
use brew_common::{Error, Field, Result};
use brew_storage::TableResolver;
use brew_storage::engine::TableStorage;
use brew_storage::persisted::PersistedTable;
use brew_storage_cask::CaskTable;

#[derive(Debug, Default)]
pub(crate) struct TestStore {
    catalog: Catalog,
    tables: HashMap<(String, String, String), CaskTable>,
    custom: HashMap<(String, String, String), Arc<dyn TableStorage>>,
}

impl TestStore {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    fn key(catalog: &str, schema: &str, table: &str) -> (String, String, String) {
        (
            catalog.to_ascii_lowercase(),
            schema.to_ascii_lowercase(),
            table.to_ascii_lowercase(),
        )
    }

    pub(crate) fn create_table(
        &mut self,
        name: QualifiedName,
        columns: Vec<Field>,
    ) -> Result<()> {
        let key = Self::key(&name.catalog, &name.schema, &name.table);
        let cask = CaskTable::new(
            name.catalog.clone(),
            name.schema.clone(),
            name.table.clone(),
            columns.clone(),
        )?;
        self.catalog.create_table(name, columns)?;
        self.tables.insert(key, cask);
        Ok(())
    }

    pub(crate) fn create_native_table(
        &mut self,
        reader: Arc<dyn PersistedTable>,
    ) -> Result<()> {
        let name = QualifiedName::new("memory", "main", reader.table_name());
        let key = Self::key(&name.catalog, &name.schema, &name.table);
        let columns = reader.fields().to_vec();
        let cask = CaskTable::from_persisted(
            name.catalog.clone(),
            name.schema.clone(),
            name.table.clone(),
            reader,
            Vec::new(),
            Vec::new(),
        )?;
        self.catalog.create_table(name, columns)?;
        self.tables.insert(key, cask);
        Ok(())
    }

    pub(crate) fn create_view(&mut self, view: View) -> Result<()> {
        self.catalog.create_view(view)
    }

    pub(crate) fn table_mut(&mut self, name: &QualifiedName) -> Result<&mut CaskTable> {
        let key = Self::key(&name.catalog, &name.schema, &name.table);
        self.tables.get_mut(&key).ok_or_else(|| {
            Error::catalog(format!("Table with name {} does not exist!", name.table))
        })
    }

    pub(crate) fn insert_storage(
        &mut self,
        name: QualifiedName,
        storage: Arc<dyn TableStorage>,
    ) -> Result<()> {
        let key = Self::key(&name.catalog, &name.schema, &name.table);
        let columns = storage.schema().to_vec();
        self.catalog.create_table(name, columns)?;
        self.custom.insert(key, storage);
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct TestCatalog<'a>(pub &'a TestStore);

impl<'a> TableResolver<'a> for TestCatalog<'a> {
    fn resolve_table(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
    ) -> Result<&'a dyn TableStorage> {
        let key = TestStore::key(catalog, schema, table);
        if let Some(cask) = self.0.tables.get(&key) {
            return Ok(cask as &'a dyn TableStorage);
        }
        if let Some(custom) = self.0.custom.get(&key) {
            return Ok(custom.as_ref());
        }
        Err(Error::catalog(format!("Table with name {table} does not exist!")))
    }

    fn share(&self) -> Arc<dyn TableResolver<'a> + 'a> {
        Arc::new(*self)
    }
}
