//! Atomic transactional database state coordinating pure SQL catalog metadata
//! ([`brew_catalog::Catalog`]) with abstract table storage ([`Arc<dyn TableStorage>`]).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use brew_catalog::{
    Alteration, Catalog, DEFAULT_SCHEMA, DETACHED, Database as CatalogDatabase, FileStamp, Index,
    Key, QualifiedName, TableMeta, View, same_name,
};
use brew_common::{Clustering, Error, Field, Result, Value};
use brew_storage::engine::TableStorage;
use brew_storage::persisted::{PersistedTable, ViewEntry};
use brew_storage::{Spot, SystemTableProvider, TableResolver};
use brew_storage_native::{CaskTable, KeySpec};
use brew_vector::Chunk;

/// Atomic transactional snapshot pairing SQL metadata with abstract table storage backends.
///
/// - Metadata and table storages commit/rollback together inside `ReadMostly<DatabaseState>`.
/// - `&'a DatabaseState` directly implements [`TableResolver<'a>`] for zero-copy borrowing.
/// - `DatabaseState` directly implements [`SystemTableProvider`].
#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct DatabaseState {
    pub(crate) catalog: Catalog,
    pub(crate) tables: BTreeMap<i64, Arc<dyn TableStorage>>,
}

impl Default for DatabaseState {
    fn default() -> Self {
        Self::new()
    }
}

/// Converts catalog [`Key`] definitions into storage [`KeySpec`] guards.
pub(crate) fn key_specs(keys: &[Key]) -> Vec<KeySpec> {
    keys.iter()
        .map(|key| KeySpec { columns: key.columns.clone(), primary: key.primary })
        .collect()
}

/// Borrows the [`CaskTable`] stored at `oid` mutably with zero-copy copy-on-write semantics.
///
/// Only clones the `CaskTable` when another snapshot shares the same `Arc` (`strong_count > 1`).
fn cask_mut_in<'a>(
    tables: &'a mut BTreeMap<i64, Arc<dyn TableStorage>>,
    oid: i64,
    table_name: &str,
) -> Result<&'a mut CaskTable> {
    let entry = tables
        .get_mut(&oid)
        .ok_or_else(|| Error::catalog(format!("Table with name {table_name} does not exist!")))?;
    if entry.as_any().downcast_ref::<CaskTable>().is_none() {
        return Err(Error::not_implemented("mutation requires CaskTable storage"));
    }
    if Arc::get_mut(entry).is_none() {
        let cloned = entry
            .as_any()
            .downcast_ref::<CaskTable>()
            .expect("checked CaskTable above")
            .clone();
        *entry = Arc::new(cloned);
    }
    let storage = Arc::get_mut(entry).expect("sole owner after COW");
    Ok(storage
        .as_any_mut()
        .downcast_mut::<CaskTable>()
        .expect("checked CaskTable above"))
}

impl DatabaseState {
    /// Fresh in-memory database state with default `memory`, `system`, and `temp` catalogs.
    #[must_use]
    pub fn new() -> Self {
        Self { catalog: Catalog::new(), tables: BTreeMap::new() }
    }

    /// Minimal empty database state used as a placeholder when a connection has no open snapshot.
    #[must_use]
    pub(crate) fn bare() -> Self {
        Self { catalog: Catalog::bare(), tables: BTreeMap::new() }
    }

    /// Borrows the pure SQL catalog metadata.
    #[must_use]
    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    /// Borrows the abstract [`TableStorage`] registered for `name`.
    ///
    /// # Errors
    /// Returns a catalog error if the table does not exist or has no storage entry.
    pub(crate) fn table_storage(&self, name: &QualifiedName) -> Result<&dyn TableStorage> {
        let oid = self.catalog.table(name)?.oid();
        self.tables
            .get(&oid)
            .map(Arc::as_ref)
            .ok_or_else(|| Error::catalog(format!("Table with name {} does not exist!", name.table)))
    }

    /// Returns a shared handle to the [`TableStorage`] registered for `name`.
    ///
    /// # Errors
    /// Returns a catalog error if the table does not exist or has no storage entry.
    pub(crate) fn table_storage_arc(&self, name: &QualifiedName) -> Result<Arc<dyn TableStorage>> {
        let oid = self.catalog.table(name)?.oid();
        self.tables
            .get(&oid)
            .cloned()
            .ok_or_else(|| Error::catalog(format!("Table with name {} does not exist!", name.table)))
    }

    /// Borrows the abstract [`TableStorage`] by table `oid`.
    #[must_use]
    pub(crate) fn table_storage_by_oid(&self, oid: i64) -> Option<&dyn TableStorage> {
        self.tables.get(&oid).map(Arc::as_ref)
    }

    /// Returns a shared handle to the [`TableStorage`] by table `oid`.
    #[must_use]
    pub(crate) fn table_storage_arc_by_oid(&self, oid: i64) -> Option<Arc<dyn TableStorage>> {
        self.tables.get(&oid).cloned()
    }

    /// Borrows the built-in [`CaskTable`] backing `name`, if backed by `CaskTable`.
    ///
    /// # Errors
    /// Returns a catalog error if missing, or `NotImplemented` if backed by an external engine.
    pub(crate) fn cask(&self, name: &QualifiedName) -> Result<&CaskTable> {
        self.table_storage(name)?
            .as_any()
            .downcast_ref::<CaskTable>()
            .ok_or_else(|| Error::not_implemented("operation requires CaskTable storage"))
    }

    /// Borrows the built-in [`CaskTable`] backing `oid`, if present and a `CaskTable`.
    #[must_use]
    pub(crate) fn cask_by_oid(&self, oid: i64) -> Option<&CaskTable> {
        self.tables.get(&oid)?.as_any().downcast_ref::<CaskTable>()
    }

    /// Borrows both [`TableMeta`] and [`CaskTable`] for `name`.
    ///
    /// # Errors
    /// Returns a catalog error if missing, or `NotImplemented` if backed by an external engine.
    pub(crate) fn table_and_cask(&self, name: &QualifiedName) -> Result<(&TableMeta, &CaskTable)> {
        let meta = self.catalog.table(name)?;
        let cask = self
            .tables
            .get(&meta.oid())
            .ok_or_else(|| Error::catalog(format!("Table with name {} does not exist!", name.table)))?
            .as_any()
            .downcast_ref::<CaskTable>()
            .ok_or_else(|| Error::not_implemented("operation requires CaskTable storage"))?;
        Ok((meta, cask))
    }

    /// Borrows [`CaskTable`] mutably via COW by `oid`, without touching catalog generation.
    #[allow(dead_code)]
    pub(crate) fn cask_mut_by_oid(&mut self, oid: i64) -> Result<&mut CaskTable> {
        cask_mut_in(&mut self.tables, oid, "")
    }

    /// Borrows [`TableMeta`] and [`CaskTable`] mutably, bumping catalog generation, table revision,
    /// and key placing (dropping cached point lookups).
    ///
    /// # Errors
    /// Returns an error if the table is missing or not backed by `CaskTable`.
    pub(crate) fn table_mut(&mut self, name: &QualifiedName) -> Result<(&mut TableMeta, &mut CaskTable)> {
        let meta = self.catalog.table_mut(name)?;
        let oid = meta.oid();
        let rev = meta.revision();
        let cask = cask_mut_in(&mut self.tables, oid, &name.table)?;
        cask.touch(rev);
        Ok((meta, cask))
    }

    /// Convenience helper borrowing only the mutable [`CaskTable`] with full mutation touch.
    ///
    /// # Errors
    /// Returns an error if the table is missing or not backed by `CaskTable`.
    pub fn cask_mut(&mut self, name: &QualifiedName) -> Result<&mut CaskTable> {
        self.table_mut(name).map(|(_, cask)| cask)
    }

    /// Borrows [`TableMeta`] and [`CaskTable`] for appending/removing rows while preserving cached
    /// key placings and point lookups.
    ///
    /// # Errors
    /// Returns an error if the table is missing or not backed by `CaskTable`.
    pub(crate) fn table_appending(
        &mut self,
        name: &QualifiedName,
    ) -> Result<(&mut TableMeta, &mut CaskTable)> {
        let meta = self.catalog.table_appending(name)?;
        let oid = meta.oid();
        let rev = meta.revision();
        let cask = cask_mut_in(&mut self.tables, oid, &name.table)?;
        cask.touch_rows(rev);
        Ok((meta, cask))
    }

    /// Borrows [`TableMeta`] and [`CaskTable`] to update cached internal state (such as settling
    /// key runs) without advancing catalog generation or table revision.
    ///
    /// # Errors
    /// Returns an error if the table is missing or not backed by `CaskTable`.
    pub(crate) fn table_noting(
        &mut self,
        name: &QualifiedName,
    ) -> Result<(&mut TableMeta, &mut CaskTable)> {
        let meta = self.catalog.table_noting(name)?;
        let oid = meta.oid();
        let cask = cask_mut_in(&mut self.tables, oid, &name.table)?;
        Ok((meta, cask))
    }

    /// Replaces both metadata and storage of an existing table atomically, bumping catalog
    /// generation while preserving `meta`'s exact revision.
    ///
    /// # Errors
    /// Returns a catalog error if `name` does not exist.
    pub(crate) fn replace_table(
        &mut self,
        name: &QualifiedName,
        meta: TableMeta,
        storage: Arc<dyn TableStorage>,
    ) -> Result<()> {
        let oid = meta.oid();
        let slot = self.catalog.table_mut(name)?;
        *slot = meta;
        self.tables.insert(oid, storage);
        Ok(())
    }

    /// Writes `values` over columns `targets` of the row at `spot` in-place while preserving key
    /// placings and advancing catalog generation and table revision.
    ///
    /// # Errors
    /// Returns an error if the table is missing, not a `CaskTable`, or the row fails validation.
    pub(crate) fn put_row(
        &mut self,
        name: &QualifiedName,
        spot: Spot,
        targets: &[usize],
        values: &[Value],
        row: &Chunk,
    ) -> Result<bool> {
        let (_, cask) = self.table_appending(name)?;
        cask.put_row(spot, targets, values, row)
    }

    /// Whether a `DELETE` from `name` can mark rows gone beside its file without reading kept rows.
    #[must_use]
    pub(crate) fn takes_rows(&self, name: &QualifiedName) -> bool {
        self.cask(name).is_ok_and(CaskTable::takes_rows) && !self.catalog.referenced(name)
    }

    /// Creates an empty built-in [`CaskTable`] and registers its metadata in `self.catalog`.
    ///
    /// # Errors
    /// Returns a catalog error if the schema is missing, the name is taken, or columns duplicate.
    pub fn create_table(&mut self, name: QualifiedName, columns: Vec<Field>) -> Result<()> {
        let meta = TableMeta::new(name.clone(), columns.clone())?;
        let rev = meta.revision();
        let mut cask = CaskTable::new(&name.catalog, &name.schema, &name.table, columns)?;
        cask.set_revision(rev);
        let oid = self.catalog.insert_table_meta(meta)?;
        self.tables.insert(oid, Arc::new(cask));
        Ok(())
    }

    /// Registers an arbitrary [`TableStorage`] implementation under `name`, creating matching
    /// [`TableMeta`] from `storage.schema()`.
    ///
    /// # Errors
    /// Returns a catalog error if the schema is missing, the name is taken, or columns duplicate.
    pub(crate) fn register_table_storage(
        &mut self,
        name: QualifiedName,
        storage: Arc<dyn TableStorage>,
    ) -> Result<i64> {
        let meta = TableMeta::new(name, storage.schema().to_vec())?;
        let oid = self.catalog.insert_table_meta(meta)?;
        self.tables.insert(oid, storage);
        Ok(oid)
    }

    /// Registers a persisted native table in the default catalog's `main` schema.
    ///
    /// # Errors
    /// Returns an error if the name is taken or stored schema/constraints are invalid.
    pub(crate) fn create_native_table(&mut self, reader: Arc<dyn PersistedTable>) -> Result<()> {
        let database = self.catalog.base_catalog().to_string();
        self.create_native_table_in(&database, reader)
    }

    /// Registers a persisted native table in `database`'s `main` schema.
    ///
    /// # Errors
    /// Returns an error if `database` is missing, the name is taken, or stored schema is invalid.
    pub(crate) fn create_native_table_in(
        &mut self,
        database: &str,
        reader: Arc<dyn PersistedTable>,
    ) -> Result<()> {
        let name = QualifiedName::new(database, DEFAULT_SCHEMA, reader.table_name());
        let meta = crate::persistence::codec::restored_meta(name.clone(), reader.as_ref())?;
        let rev = meta.revision();
        let guards = key_specs(&meta.guards());
        let non_unique = meta.non_unique_plain_indexes();
        let mut cask = CaskTable::from_persisted(
            &name.catalog,
            &name.schema,
            &name.table,
            reader,
            guards,
            non_unique,
        )?;
        cask.set_revision(rev);
        let oid = self.catalog.insert_table_meta(meta)?;
        self.tables.insert(oid, Arc::new(cask));
        Ok(())
    }

    /// Registers a persisted native view in the default catalog's `main` schema.
    ///
    /// # Errors
    /// Returns a catalog error if the name is taken.
    #[allow(dead_code)]
    pub(crate) fn create_native_view(&mut self, view: &ViewEntry) -> Result<()> {
        let database = self.catalog.base_catalog().to_string();
        self.create_native_view_in(&database, view)
    }

    /// Registers a persisted native view in `database`'s `main` schema.
    ///
    /// # Errors
    /// Returns a catalog error if `database` is missing or the name is taken.
    pub(crate) fn create_native_view_in(&mut self, database: &str, view: &ViewEntry) -> Result<()> {
        let name = QualifiedName::new(database, DEFAULT_SCHEMA, view.name.clone());
        self.catalog.create_view(View::new(
            name,
            view.sql.clone(),
            view.statement.clone(),
            view.aliases.clone(),
            view.columns.clone(),
        ))
    }

    /// Declares keys on a table, updating both [`TableMeta`] and [`CaskTable`] uniqueness guards.
    ///
    /// # Errors
    /// Returns an error if the table is missing, a key is invalid, or existing rows violate it.
    pub(crate) fn set_keys(&mut self, name: &QualifiedName, keys: Vec<Key>) -> Result<()> {
        let (meta, cask) = self.table_mut(name)?;
        let mut updated = meta.clone();
        updated.apply_keys_meta(keys)?;
        cask.set_guards(
            updated.columns().to_vec(),
            key_specs(&updated.guards()),
            updated.non_unique_plain_indexes(),
        )?;
        *meta = updated;
        Ok(())
    }

    /// Updates clustering on both [`TableMeta`] and [`CaskTable`] (if backed by `CaskTable`).
    ///
    /// # Errors
    /// Returns an error if the table is missing or the clustering names unknown/duplicate columns.
    pub(crate) fn set_clustering(
        &mut self,
        name: &QualifiedName,
        clustering: Option<Clustering>,
    ) -> Result<()> {
        let meta = self.catalog.table_mut(name)?;
        meta.cluster_by(clustering)?;
        let oid = meta.oid();
        let rev = meta.revision();
        let updated = meta.clustering().cloned();
        if let Ok(cask) = cask_mut_in(&mut self.tables, oid, &name.table) {
            cask.set_clustering(updated);
            cask.touch(rev);
        }
        Ok(())
    }

    /// Drops a table from both `catalog` and `tables`.
    ///
    /// # Errors
    /// Returns any catalog refusal (missing table, view mismatch, foreign key holder).
    pub(crate) fn drop_table(&mut self, name: &QualifiedName) -> Result<()> {
        let oid = self.catalog.table(name).ok().map(TableMeta::oid);
        self.catalog.drop_table(name)?;
        if let Some(oid) = oid {
            self.tables.remove(&oid);
        }
        Ok(())
    }

    /// Drops a schema and removes storage entries for every table inside it.
    ///
    /// # Errors
    /// Returns any catalog refusal.
    pub(crate) fn drop_schema(&mut self, catalog: &str, name: &str, cascade: bool) -> Result<()> {
        let oids: Vec<i64> = self
            .catalog
            .tables()
            .filter(|table| {
                same_name(&table.name().catalog, catalog) && same_name(&table.name().schema, name)
            })
            .map(TableMeta::oid)
            .collect();
        self.catalog.drop_schema(catalog, name, cascade)?;
        for oid in oids {
            self.tables.remove(&oid);
        }
        Ok(())
    }

    /// Drops a sequence and, when `cascade` drops dependent tables, removes their storages.
    ///
    /// # Errors
    /// Returns any catalog refusal.
    pub(crate) fn drop_sequence(&mut self, name: &QualifiedName, cascade: bool) -> Result<()> {
        let oids: Vec<i64> = if cascade {
            self.catalog
                .tables()
                .filter(|table| table.sequences().contains(name))
                .map(TableMeta::oid)
                .collect()
        } else {
            Vec::new()
        };
        self.catalog.drop_sequence(name, cascade)?;
        for oid in oids {
            self.tables.remove(&oid);
        }
        Ok(())
    }

    /// Detaches a database and removes storage entries for all of its tables.
    ///
    /// # Errors
    /// Returns any catalog refusal.
    pub(crate) fn detach(&mut self, name: &str) -> Result<CatalogDatabase> {
        let gone = self.catalog.detach(name)?;
        for schema in gone.schemas() {
            for table in schema.tables() {
                self.tables.remove(&table.oid());
            }
        }
        Ok(gone)
    }

    /// Installs a committing transaction's state into the committed state.
    pub(crate) fn install(&mut self, next: Self) {
        self.catalog.install(next.catalog);
        self.tables = next.tables;
    }

    /// Restores a previously saved state on rollback.
    #[allow(dead_code)]
    pub(crate) fn restore(&mut self, before: Self) {
        self.catalog.restore(before.catalog);
        self.tables = before.tables;
    }

    /// Applies one `ALTER TABLE` change (or view rename) across metadata and [`CaskTable`].
    ///
    /// # Errors
    /// Returns any catalog refusal, constraint violation on existing rows, or storage rewrite error,
    /// leaving both `catalog` and `tables` unchanged on failure.
    pub(crate) fn alter(
        &mut self,
        name: &QualifiedName,
        alteration: Alteration,
        rows: Option<Vec<Chunk>>,
        workers: usize,
    ) -> Result<()> {
        let saved_catalog = self.catalog.clone();
        let tables_ref = &self.tables;
        let (table_oid, moved) =
            self.catalog.alter_meta_with(name, alteration, |original, alteration| {
                let cask = tables_ref
                    .get(&original.oid())
                    .and_then(|storage| storage.as_any().downcast_ref::<CaskTable>())
                    .ok_or_else(|| {
                        Error::not_implemented("ALTER TABLE requires CaskTable storage")
                    })?;
                match alteration {
                    Alteration::NotNull { column, set: true } => cask.validate_not_null(*column)?,
                    Alteration::AddKey { columns, primary } => {
                        cask.validate_new_key(columns, *primary)?;
                    }
                    _ => {}
                }
                Ok(())
            })?;
        if table_oid == DETACHED {
            return Ok(());
        }
        let Some(meta) = self.catalog.table_by_oid(table_oid).cloned() else {
            self.catalog = saved_catalog;
            return Err(Error::catalog(format!("Table with name {} does not exist!", name.table)));
        };
        let Some(current) = self
            .tables
            .get(&table_oid)
            .and_then(|storage| storage.as_any().downcast_ref::<CaskTable>())
        else {
            self.catalog = saved_catalog;
            return Err(Error::not_implemented("ALTER TABLE requires CaskTable storage"));
        };
        let mut updated = current.clone();
        updated.set_name(meta.name().table.clone());
        updated.set_columns(meta.columns().to_vec());
        updated.set_clustering(meta.clustering().cloned());
        updated.sync_indexes(key_specs(&meta.guards()), meta.non_unique_plain_indexes());
        updated.touch(meta.revision());
        let rewritten = match rows {
            Some(rows) => {
                updated.reset_seen();
                updated.replace_all(rows, workers)
            }
            None if moved => updated.materialize_if_persisted(workers),
            None => Ok(()),
        };
        if let Err(error) = rewritten {
            self.catalog = saved_catalog;
            return Err(error);
        }
        self.tables.insert(table_oid, Arc::new(updated));
        Ok(())
    }

    /// Creates an index on `table`, validating uniqueness against [`CaskTable`] rows first.
    ///
    /// # Errors
    /// Returns a catalog error if the index name is taken (when `!quiet`) or a constraint error if
    /// existing rows contain duplicates on a unique index.
    pub(crate) fn create_index(
        &mut self,
        table: &QualifiedName,
        index: Index,
        quiet: bool,
    ) -> Result<bool> {
        let already_exists = self.catalog.tables().any(|held| {
            same_name(&held.name().catalog, &table.catalog)
                && same_name(&held.name().schema, &table.schema)
                && held.indexes().iter().any(|existing| same_name(&existing.name, &index.name))
        });
        if already_exists {
            if quiet {
                return Ok(false);
            }
            return Err(Error::catalog(format!(
                "Index with name \"{}\" already exists!",
                index.name
            )));
        }
        if index.unique && index.plain {
            self.cask(table)?.validate_new_key(&index.columns, false)?;
        }
        let Some(oid) = self.catalog.create_index_meta(table, index, quiet)? else {
            return Ok(false);
        };
        let meta = self.catalog.table_by_oid(oid).expect("table exists after create_index_meta");
        let guards = key_specs(&meta.guards());
        let non_unique = meta.non_unique_plain_indexes();
        let rev = meta.revision();
        let table_name = meta.name().table.clone();
        if let Ok(cask) = cask_mut_in(&mut self.tables, oid, &table_name) {
            cask.sync_indexes(guards, non_unique);
            cask.touch(rev);
        }
        Ok(true)
    }

    /// Drops an index by its written name and synchronizes the owning [`CaskTable`].
    ///
    /// # Errors
    /// Returns a catalog error if no index matches and `!quiet`.
    pub(crate) fn drop_index(&mut self, parts: &[&str], quiet: bool) -> Result<bool> {
        let Some(oid) = self.catalog.drop_index_returning(parts, quiet)? else {
            return Ok(false);
        };
        let meta = self.catalog.table_by_oid(oid).expect("table exists after drop_index_returning");
        let guards = key_specs(&meta.guards());
        let non_unique = meta.non_unique_plain_indexes();
        let rev = meta.revision();
        let table_name = meta.name().table.clone();
        if let Ok(cask) = cask_mut_in(&mut self.tables, oid, &table_name) {
            cask.sync_indexes(guards, non_unique);
            cask.touch(rev);
        }
        Ok(true)
    }

    /// Registers a Parquet native mirror, inserting its [`CaskTable`] under the new OID and
    /// removing any replaced mirror's old OID.
    ///
    /// # Errors
    /// Returns an error if restoring metadata or initializing the persisted [`CaskTable`] fails.
    pub(crate) fn add_mirror(
        &mut self,
        path: &str,
        binary_as_string: bool,
        stamp: FileStamp,
        reader: Arc<dyn PersistedTable>,
    ) -> Result<()> {
        let reader_for_meta = Arc::clone(&reader);
        let (oid, replaced) =
            self.catalog.add_mirror_meta(path, binary_as_string, stamp, move |name| {
                crate::persistence::codec::restored_meta(name, reader_for_meta.as_ref())
            })?;
        let meta = self.catalog.table_by_oid(oid).expect("mirror exists after add_mirror_meta");
        let name = meta.name();
        let mut cask = CaskTable::from_persisted(
            &name.catalog,
            &name.schema,
            &name.table,
            reader,
            key_specs(&meta.guards()),
            meta.non_unique_plain_indexes(),
        )?;
        cask.set_revision(meta.revision());
        if let Some(old_oid) = replaced {
            self.tables.remove(&old_oid);
        }
        self.tables.insert(oid, Arc::new(cask));
        Ok(())
    }

    /// Reconciles `self.tables` after direct caller mutation of `self.catalog` via
    /// [`crate::Database::with_catalog_mut`].
    ///
    /// - Removes storage entries for tables dropped from `self.catalog`.
    /// - Creates empty [`CaskTable`] entries for tables added directly to `self.catalog`.
    /// - Synchronizes metadata changes (clustering, columns, name, guards, revision) onto existing
    ///   [`CaskTable`] entries.
    pub(crate) fn reconcile_after_catalog_mut(&mut self) {
        let live: BTreeSet<i64> = self
            .catalog
            .tables()
            .chain(self.catalog.mirrored_tables())
            .map(TableMeta::oid)
            .collect();
        self.tables.retain(|oid, _| live.contains(oid));

        let metas: Vec<TableMeta> = self
            .catalog
            .tables()
            .chain(self.catalog.mirrored_tables())
            .cloned()
            .collect();
        for meta in metas {
            let oid = meta.oid();
            let guards = key_specs(&meta.guards());
            let non_unique = meta.non_unique_plain_indexes();
            if !self.tables.contains_key(&oid) {
                let name = meta.name();
                if let Ok(mut cask) = CaskTable::new(
                    &name.catalog,
                    &name.schema,
                    &name.table,
                    meta.columns().to_vec(),
                ) {
                    cask.set_clustering(meta.clustering().cloned());
                    cask.sync_indexes(guards, non_unique);
                    cask.set_revision(meta.revision());
                    self.tables.insert(oid, Arc::new(cask));
                }
                continue;
            }
            let needs_sync = self.tables.get(&oid).and_then(|s| s.as_any().downcast_ref::<CaskTable>()).is_some_and(
                |cask| {
                    cask.clustering() != meta.clustering()
                        || cask.columns() != meta.columns()
                        || cask.table_name() != meta.name().table
                        || cask.guards() != guards.as_slice()
                        || cask.revision() != meta.revision()
                },
            );
            if needs_sync
                && let Ok(cask) = cask_mut_in(&mut self.tables, oid, &meta.name().table)
            {
                if cask.table_name() != meta.name().table {
                    cask.set_name(meta.name().table.clone());
                }
                if cask.columns() != meta.columns() {
                    cask.set_columns(meta.columns().to_vec());
                }
                if cask.clustering() != meta.clustering() {
                    cask.set_clustering(meta.clustering().cloned());
                }
                if cask.guards() != guards.as_slice() {
                    cask.sync_indexes(guards, non_unique);
                }
                if cask.revision() != meta.revision() {
                    cask.set_revision(meta.revision());
                }
            }
        }
    }
}

impl<'a> TableResolver<'a> for &'a DatabaseState {
    fn resolve_table(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
    ) -> Result<&'a dyn TableStorage> {
        let oid = self.catalog.table(&QualifiedName::new(catalog, schema, table))?.oid();
        self.tables
            .get(&oid)
            .map(Arc::as_ref)
            .ok_or_else(|| Error::catalog(format!("Table with name {table} does not exist!")))
    }

    fn system_tables(&self) -> Option<&dyn SystemTableProvider> {
        Some(*self)
    }

    fn share(&self) -> Arc<dyn TableResolver<'a> + 'a> {
        Arc::new(*self)
    }
}
