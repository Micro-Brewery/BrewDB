//! Atomic transactional database state coordinating pure SQL catalog metadata
//! ([`brew_catalog::Catalog`]) with abstract table storage ([`Arc<dyn TableStorage>`]).

use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};
use std::sync::Arc;

use brew_catalog::{
    Alteration, Catalog, DEFAULT_SCHEMA, DETACHED, Database as CatalogDatabase, FileStamp,
    ForeignKeySpec, Index, IndexSpec, Key, QualifiedName, TableConstraints, TableMeta, View,
    same_name,
};
use brew_common::{Clustering, Error, Field, Result, Value};
use brew_storage::engine::TableStorage;
use brew_storage::persisted::{
    ColumnarSnapshot, Constraints, StoredForeign, StoredIndex, ViewEntry,
};
use brew_storage::{
    KeySpec, RowStorage, RowStorageMut, SystemTableContext, SystemTableProvider, TableResolver,
};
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
    keys.iter().map(|key| KeySpec { columns: key.columns.clone(), primary: key.primary }).collect()
}

/// Maps catalog [`TableConstraints`] (from [`TableMeta::to_constraints`]) into storage
/// [`Constraints`] for checkpoint persistence.
pub(crate) fn storage_constraints_of(meta: &TableMeta) -> Result<Constraints> {
    let tc = meta.to_constraints()?;
    Ok(Constraints {
        keys: tc.keys,
        foreign: tc
            .foreign
            .into_iter()
            .map(|fk| StoredForeign {
                columns: fk.columns,
                table: fk.table,
                referenced: fk.referenced,
            })
            .collect(),
        defaults: tc.defaults,
        checks: tc.checks,
        order: tc.order,
        indexes: tc
            .indexes
            .into_iter()
            .map(|idx| StoredIndex {
                name: idx.name,
                unique: idx.unique,
                plain: idx.plain,
                columns: idx.columns,
                expressions: idx.expressions,
                sql: idx.sql,
            })
            .collect(),
        types: tc.types,
    })
}

/// Whether the backing persisted file for `storage` records the same `NOT NULL` flags and
/// constraints as `meta`. True for pure in-memory tables, which a checkpoint writes whole.
pub(crate) fn declared_is_stored(meta: &TableMeta, storage: &dyn RowStorage) -> Result<bool> {
    let constraints = storage_constraints_of(meta)?;
    Ok(storage.declared_is_stored(meta.columns(), &constraints))
}

/// Restores [`TableMeta`] from a committed [`ColumnarSnapshot`] by mapping storage [`Constraints`]
/// into catalog [`TableConstraints`].
pub(crate) fn restore_meta_from_persisted(
    name: QualifiedName,
    reader: &dyn ColumnarSnapshot,
) -> Result<TableMeta> {
    let stored = reader.constraints();
    let tc = TableConstraints {
        keys: stored.keys.clone(),
        foreign: stored
            .foreign
            .iter()
            .map(|fk| ForeignKeySpec {
                columns: fk.columns.clone(),
                table: fk.table.clone(),
                referenced: fk.referenced.clone(),
            })
            .collect(),
        defaults: stored.defaults.clone(),
        checks: stored.checks.clone(),
        order: stored.order.clone(),
        indexes: stored
            .indexes
            .iter()
            .map(|idx| IndexSpec {
                name: idx.name.clone(),
                unique: idx.unique,
                plain: idx.plain,
                columns: idx.columns.clone(),
                expressions: idx.expressions.clone(),
                sql: idx.sql.clone(),
            })
            .collect(),
        types: stored.types.clone(),
    };
    TableMeta::from_constraints(name, reader.fields().to_vec(), reader.clustering().cloned(), &tc)
}

/// Borrows the [`RowStorageMut`] stored at `oid` mutably with zero-copy copy-on-write semantics.
///
/// Only clones the underlying [`TableStorage`] via [`TableStorage::clone_storage`] when another
/// snapshot shares the same `Arc` (`strong_count > 1`).
fn row_storage_mut_in<'a>(
    tables: &'a mut BTreeMap<i64, Arc<dyn TableStorage>>,
    oid: i64,
    table_name: &str,
) -> Result<&'a mut dyn RowStorageMut> {
    let entry = tables
        .get_mut(&oid)
        .ok_or_else(|| Error::catalog(format!("Table with name {table_name} does not exist!")))?;
    if entry.row_storage().is_none() {
        return Err(Error::not_implemented("mutation requires RowStorage"));
    }
    if Arc::get_mut(entry).is_none() {
        let cloned = entry
            .clone_storage()
            .ok_or_else(|| Error::not_implemented("mutation requires cloneable RowStorage"))?;
        *entry = cloned;
    }
    let storage = Arc::get_mut(entry).expect("sole owner after COW");
    storage
        .row_storage_mut()
        .ok_or_else(|| Error::not_implemented("mutation requires mutable RowStorage"))
}

impl DatabaseState {
    /// Fresh in-memory database state with default `memory`, `system`, and `temp` catalogs.
    #[must_use]
    pub fn new() -> Self {
        Self { catalog: Catalog::new(), tables: BTreeMap::new() }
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
        self.tables.get(&oid).map(Arc::as_ref).ok_or_else(|| {
            Error::catalog(format!("Table with name {} does not exist!", name.table))
        })
    }

    /// Returns a shared handle to the [`TableStorage`] registered for `name`.
    ///
    /// # Errors
    /// Returns a catalog error if the table does not exist or has no storage entry.
    pub(crate) fn table_storage_arc(&self, name: &QualifiedName) -> Result<Arc<dyn TableStorage>> {
        let oid = self.catalog.table(name)?.oid();
        self.tables.get(&oid).cloned().ok_or_else(|| {
            Error::catalog(format!("Table with name {} does not exist!", name.table))
        })
    }

    /// Borrows the abstract [`TableStorage`] by table `oid`.
    #[must_use]
    pub(crate) fn table_storage_by_oid(&self, oid: i64) -> Option<&dyn TableStorage> {
        self.tables.get(&oid).map(Arc::as_ref)
    }

    /// Borrows the built-in [`RowStorage`] backing `name`, if backed by a row storage engine.
    ///
    /// # Errors
    /// Returns a catalog error if missing, or `NotImplemented` if backed by an external engine.
    pub(crate) fn row_storage(&self, name: &QualifiedName) -> Result<&dyn RowStorage> {
        self.table_storage(name)?
            .row_storage()
            .ok_or_else(|| Error::not_implemented("operation requires RowStorage"))
    }

    /// Borrows the built-in [`RowStorage`] backing `oid`, if present and backed by row storage.
    #[must_use]
    pub(crate) fn row_storage_by_oid(&self, oid: i64) -> Option<&dyn RowStorage> {
        self.tables.get(&oid)?.row_storage()
    }

    /// Borrows both [`TableMeta`] and [`RowStorage`] for `name`.
    ///
    /// # Errors
    /// Returns a catalog error if missing, or `NotImplemented` if backed by an external engine.
    pub(crate) fn table_and_storage(
        &self,
        name: &QualifiedName,
    ) -> Result<(&TableMeta, &dyn RowStorage)> {
        let meta = self.catalog.table(name)?;
        let storage = self
            .tables
            .get(&meta.oid())
            .ok_or_else(|| {
                Error::catalog(format!("Table with name {} does not exist!", name.table))
            })?
            .row_storage()
            .ok_or_else(|| Error::not_implemented("operation requires RowStorage"))?;
        Ok((meta, storage))
    }

    /// Borrows [`RowStorageMut`] mutably via COW by `oid`, without touching catalog generation.
    pub(crate) fn row_storage_mut_by_oid(&mut self, oid: i64) -> Result<&mut dyn RowStorageMut> {
        row_storage_mut_in(&mut self.tables, oid, "")
    }

    /// Borrows [`TableMeta`] and [`RowStorageMut`] mutably, bumping catalog generation, table
    /// revision, and key placing (dropping cached point lookups).
    ///
    /// # Errors
    /// Returns an error if the table is missing or not backed by mutable [`RowStorage`].
    pub(crate) fn table_mut(
        &mut self,
        name: &QualifiedName,
    ) -> Result<(&mut TableMeta, &mut dyn RowStorageMut)> {
        let meta = self.catalog.table_mut(name)?;
        let oid = meta.oid();
        let rev = meta.revision();
        let storage = row_storage_mut_in(&mut self.tables, oid, &name.table)?;
        storage.touch(rev);
        Ok((meta, storage))
    }

    /// Convenience helper borrowing only the mutable [`RowStorageMut`] with full mutation touch.
    ///
    /// # Errors
    /// Returns an error if the table is missing or not backed by mutable [`RowStorage`].
    pub fn row_storage_mut(&mut self, name: &QualifiedName) -> Result<&mut dyn RowStorageMut> {
        self.table_mut(name).map(|(_, storage)| storage)
    }

    /// Borrows [`TableMeta`] and [`RowStorageMut`] for appending/removing rows while preserving
    /// cached key placings and point lookups.
    ///
    /// # Errors
    /// Returns an error if the table is missing or not backed by mutable [`RowStorage`].
    pub(crate) fn table_appending(
        &mut self,
        name: &QualifiedName,
    ) -> Result<(&mut TableMeta, &mut dyn RowStorageMut)> {
        let meta = self.catalog.table_appending(name)?;
        let oid = meta.oid();
        let rev = meta.revision();
        let storage = row_storage_mut_in(&mut self.tables, oid, &name.table)?;
        storage.touch_rows(rev);
        Ok((meta, storage))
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

    /// Whether a `DELETE` from `name` can mark rows gone beside its file without reading kept rows.
    #[must_use]
    pub(crate) fn takes_rows(&self, name: &QualifiedName) -> bool {
        self.row_storage(name).is_ok_and(RowStorage::takes_rows) && !self.catalog.referenced(name)
    }

    /// Creates an empty built-in row table via the registered persisted store and registers its
    /// metadata in `self.catalog`.
    ///
    /// # Errors
    /// Returns a catalog error if the schema is missing, the name is taken, or columns duplicate.
    pub fn create_table(&mut self, name: QualifiedName, columns: Vec<Field>) -> Result<()> {
        self.create_table_with(crate::persisted_store().as_ref(), name, columns)
    }

    pub(crate) fn create_table_with(
        &mut self,
        store: &dyn brew_storage::persisted::PersistedDatabaseStore,
        name: QualifiedName,
        columns: Vec<Field>,
    ) -> Result<()> {
        let meta = TableMeta::new(name.clone(), columns.clone())?;
        let rev = meta.revision();
        let mut storage = store.create_table(&name.catalog, &name.schema, &name.table, columns)?;
        if let Some(rs) = Arc::get_mut(&mut storage).and_then(TableStorage::row_storage_mut) {
            rs.set_revision(rev);
        }
        let oid = self.catalog.insert_table_meta(meta)?;
        self.tables.insert(oid, storage);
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

    /// Registers a persisted Cask table in the default catalog's `main` schema.
    ///
    /// # Errors
    /// Returns an error if the name is taken or stored schema/constraints are invalid.
    pub(crate) fn create_snapshot_table(
        &mut self,
        reader: Arc<dyn ColumnarSnapshot>,
    ) -> Result<()> {
        let database = self.catalog.base_catalog().to_string();
        self.create_snapshot_table_in(&database, reader)
    }

    /// Registers a persisted Cask table in `database`'s `main` schema.
    ///
    /// # Errors
    /// Returns an error if `database` is missing, the name is taken, or stored schema is invalid.
    pub(crate) fn create_snapshot_table_in(
        &mut self,
        database: &str,
        reader: Arc<dyn ColumnarSnapshot>,
    ) -> Result<()> {
        let name = QualifiedName::new(database, DEFAULT_SCHEMA, reader.table_name());
        let meta = restore_meta_from_persisted(name.clone(), reader.as_ref())?;
        let rev = meta.revision();
        let guards = key_specs(&meta.guards());
        let non_unique = meta.non_unique_plain_indexes();
        let storage = crate::persisted_store().open_persisted_table(
            &name.catalog,
            &name.schema,
            &name.table,
            reader,
            meta.clustering().cloned(),
            guards,
            non_unique,
            rev,
        )?;
        let oid = self.catalog.insert_table_meta(meta)?;
        self.tables.insert(oid, storage);
        Ok(())
    }

    /// Registers a persisted Cask view in the default catalog's `main` schema.
    ///
    /// # Errors
    /// Returns a catalog error if the name is taken.
    #[allow(dead_code)]
    pub(crate) fn create_snapshot_view(&mut self, view: &ViewEntry) -> Result<()> {
        let database = self.catalog.base_catalog().to_string();
        self.create_snapshot_view_in(&database, view)
    }

    /// Registers a persisted Cask view in `database`'s `main` schema.
    ///
    /// # Errors
    /// Returns a catalog error if `database` is missing or the name is taken.
    pub(crate) fn create_snapshot_view_in(
        &mut self,
        database: &str,
        view: &ViewEntry,
    ) -> Result<()> {
        let name = QualifiedName::new(database, DEFAULT_SCHEMA, view.name.clone());
        self.catalog.create_view(View::new(
            name,
            view.sql.clone(),
            view.statement.clone(),
            view.aliases.clone(),
            view.columns.clone(),
        ))
    }

    /// Declares keys on a table, updating both [`TableMeta`] and [`RowStorageMut`] uniqueness
    /// guards.
    ///
    /// # Errors
    /// Returns an error if the table is missing, a key is invalid, or existing rows violate it.
    pub(crate) fn set_keys(&mut self, name: &QualifiedName, keys: Vec<Key>) -> Result<()> {
        let (meta, storage) = self.table_mut(name)?;
        let mut updated = meta.clone();
        updated.apply_keys_meta(keys)?;
        storage.set_guards(
            updated.columns().to_vec(),
            key_specs(&updated.guards()),
            updated.non_unique_plain_indexes(),
        )?;
        *meta = updated;
        Ok(())
    }

    /// Updates clustering on both [`TableMeta`] and [`RowStorageMut`] (if backed by row storage).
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
        if let Ok(storage) = row_storage_mut_in(&mut self.tables, oid, &name.table) {
            storage.set_clustering(updated);
            storage.touch(rev);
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
    pub(crate) fn detach(
        &mut self,
        name: &str,
        path: &brew_catalog::SearchPath,
    ) -> Result<CatalogDatabase> {
        let active = path.default_catalog().to_owned();
        let gone = self.catalog.detach_from(name, &active)?;
        for schema in gone.schemas() {
            for table in schema.tables() {
                self.tables.remove(&table.oid());
            }
        }
        Ok(gone)
    }

    /// Restores a previously saved state on rollback.
    pub(crate) fn restore(&mut self, before: Self) {
        self.catalog.restore(before.catalog);
        self.tables = before.tables;
    }

    /// Applies one `ALTER TABLE` change (or view rename) across metadata and [`RowStorageMut`].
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
                let storage = tables_ref
                    .get(&original.oid())
                    .and_then(|storage| storage.row_storage())
                    .ok_or_else(|| Error::not_implemented("ALTER TABLE requires RowStorage"))?;
                match alteration {
                    Alteration::NotNull { column, set: true } => {
                        storage.validate_not_null(*column)?;
                    }
                    Alteration::AddKey { columns, primary } => {
                        storage.validate_new_key(columns, *primary)?;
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
        let Some(mut cloned) =
            self.tables.get(&table_oid).and_then(|storage| storage.clone_storage())
        else {
            self.catalog = saved_catalog;
            return Err(Error::not_implemented("ALTER TABLE requires cloneable RowStorage"));
        };
        let Some(updated) = Arc::get_mut(&mut cloned).and_then(TableStorage::row_storage_mut)
        else {
            self.catalog = saved_catalog;
            return Err(Error::not_implemented("ALTER TABLE requires mutable RowStorage"));
        };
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
        self.tables.insert(table_oid, cloned);
        Ok(())
    }

    /// Creates an index on `table`, validating uniqueness against [`RowStorage`] rows first.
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
            self.row_storage(table)?.validate_new_key(&index.columns, false)?;
        }
        let Some(oid) = self.catalog.create_index_meta(table, index, quiet)? else {
            return Ok(false);
        };
        let meta = self.catalog.table_by_oid(oid).expect("table exists after create_index_meta");
        let guards = key_specs(&meta.guards());
        let non_unique = meta.non_unique_plain_indexes();
        let rev = meta.revision();
        let table_name = meta.name().table.clone();
        if let Ok(storage) = row_storage_mut_in(&mut self.tables, oid, &table_name) {
            storage.sync_indexes(guards, non_unique);
            storage.touch(rev);
        }
        Ok(true)
    }

    /// Drops an index by its written name and synchronizes the owning [`RowStorageMut`].
    ///
    /// # Errors
    /// Returns a catalog error if no index matches and `!quiet`.
    pub(crate) fn drop_index(&mut self, name: &QualifiedName, quiet: bool) -> Result<bool> {
        let Some(oid) = self.catalog.drop_index_returning(name, quiet)? else {
            return Ok(false);
        };
        let meta = self.catalog.table_by_oid(oid).expect("table exists after drop_index_returning");
        let guards = key_specs(&meta.guards());
        let non_unique = meta.non_unique_plain_indexes();
        let rev = meta.revision();
        let table_name = meta.name().table.clone();
        if let Ok(storage) = row_storage_mut_in(&mut self.tables, oid, &table_name) {
            storage.sync_indexes(guards, non_unique);
            storage.touch(rev);
        }
        Ok(true)
    }

    /// Registers a Parquet Cask mirror, inserting its storage under the new OID and removing any
    /// replaced mirror's old OID.
    ///
    /// # Errors
    /// Returns an error if restoring metadata or initializing the persisted storage fails.
    pub(crate) fn add_mirror(
        &mut self,
        path: &str,
        binary_as_string: bool,
        stamp: FileStamp,
        reader: Arc<dyn ColumnarSnapshot>,
    ) -> Result<()> {
        let reader_for_meta = Arc::clone(&reader);
        let (oid, replaced) =
            self.catalog.add_mirror_meta(path, binary_as_string, stamp, move |name| {
                restore_meta_from_persisted(name, reader_for_meta.as_ref())
            })?;
        let meta = self.catalog.table_by_oid(oid).expect("mirror exists after add_mirror_meta");
        let name = meta.name();
        let storage = crate::persisted_store().open_persisted_table(
            &name.catalog,
            &name.schema,
            &name.table,
            reader,
            meta.clustering().cloned(),
            key_specs(&meta.guards()),
            meta.non_unique_plain_indexes(),
            meta.revision(),
        )?;
        if let Some(old_oid) = replaced {
            self.tables.remove(&old_oid);
        }
        self.tables.insert(oid, storage);
        Ok(())
    }

    /// Reconciles `self.tables` after direct caller mutation of `self.catalog` via
    /// [`crate::Database::with_catalog_mut`].
    ///
    /// - Removes storage entries for tables dropped from `self.catalog`.
    /// - Creates empty row-storage entries for tables added directly to `self.catalog`.
    /// - Synchronizes metadata changes (clustering, columns, name, guards, revision) onto existing
    ///   row-storage entries.
    pub(crate) fn reconcile_after_catalog_mut(&mut self) -> Result<()> {
        let mut live = BTreeSet::new();
        for meta in self.catalog.tables().chain(self.catalog.mirrored_tables()) {
            let oid = meta.oid();
            live.insert(oid);
            let name = meta.name();
            let guards = key_specs(&meta.guards());
            let non_unique = meta.non_unique_plain_indexes();
            match self.tables.entry(oid) {
                Entry::Vacant(entry) => {
                    let columns = meta.columns().to_vec();
                    #[cfg(test)]
                    let columns = tests::storage_columns(columns);
                    entry.insert(crate::persisted_store().create_table(
                        &name.catalog,
                        &name.schema,
                        &name.table,
                        columns,
                    )?);
                }
                Entry::Occupied(entry) => {
                    // External table storage has no row metadata to synchronize.
                    let Some(rs) = entry.get().row_storage() else { continue };
                    if rs.clustering() == meta.clustering()
                        && rs.columns() == meta.columns()
                        && rs.table_name() == name.table
                        && rs.guards() == guards
                        && rs.non_unique_indexes() == non_unique
                        && rs.revision() == meta.revision()
                    {
                        continue;
                    }
                }
            }
            let rs = row_storage_mut_in(&mut self.tables, oid, &name.table)?;
            if rs.table_name() != name.table {
                rs.set_name(name.table.clone());
            }
            if rs.columns() != meta.columns() {
                rs.set_columns(meta.columns().to_vec());
            }
            if rs.clustering() != meta.clustering() {
                rs.set_clustering(meta.clustering().cloned());
            }
            if rs.guards() != guards || rs.non_unique_indexes() != non_unique {
                rs.sync_indexes(guards, non_unique);
            }
            rs.set_revision(meta.revision());
        }
        self.tables.retain(|oid, _| live.contains(oid));
        Ok(())
    }
}

impl SystemTableProvider for DatabaseState {
    fn query_rows(
        &self,
        name: &str,
        arg: Option<&str>,
        context: SystemTableContext<'_>,
    ) -> Result<Option<(Vec<Field>, Vec<Vec<Value>>)>> {
        let resolver = self;
        brew_system_tables::query_rows(&self.catalog, &resolver, name, arg, context)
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

impl brew_txn::State for DatabaseState {
    fn catalog(&self) -> &Catalog {
        &self.catalog
    }
    fn row_storage_by_oid(&self, oid: i64) -> Option<&dyn RowStorage> {
        self.row_storage_by_oid(oid)
    }
    fn row_storage(&self, name: &QualifiedName) -> Result<&dyn RowStorage> {
        self.row_storage(name)
    }
    fn table_appending(
        &mut self,
        name: &QualifiedName,
    ) -> Result<(&mut TableMeta, &mut dyn RowStorageMut)> {
        self.table_appending(name)
    }
    fn table_mut(
        &mut self,
        name: &QualifiedName,
    ) -> Result<(&mut TableMeta, &mut dyn RowStorageMut)> {
        self.table_mut(name)
    }
    fn replace_table(
        &mut self,
        name: &QualifiedName,
        meta: TableMeta,
        storage: Arc<dyn TableStorage>,
    ) -> Result<()> {
        self.replace_table(name, meta, storage)
    }
    /// Minimal empty database state used as a placeholder when a connection has no open snapshot.
    fn bare() -> Self {
        Self { catalog: Catalog::bare(), tables: BTreeMap::new() }
    }
    /// Returns a shared handle to the [`TableStorage`] by table `oid`.
    fn table_storage_arc_by_oid(&self, oid: i64) -> Option<Arc<dyn TableStorage>> {
        self.tables.get(&oid).cloned()
    }
    /// Borrows [`TableMeta`] and [`RowStorageMut`] to update cached internal state (such as
    /// settling key runs) without advancing catalog generation or table revision.
    ///
    /// # Errors
    /// Returns an error if the table is missing or not backed by mutable [`RowStorage`].
    fn table_noting(
        &mut self,
        name: &QualifiedName,
    ) -> Result<(&mut TableMeta, &mut dyn RowStorageMut)> {
        let meta = self.catalog.table_noting(name)?;
        let oid = meta.oid();
        let storage = row_storage_mut_in(&mut self.tables, oid, &name.table)?;
        Ok((meta, storage))
    }
    /// Installs a committing transaction's state into the committed state.
    fn install(&mut self, next: Self) {
        self.catalog.install(next.catalog);
        self.tables = next.tables;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use brew_catalog::SearchPath;
    use brew_common::LogicalType;
    use std::cell::Cell;

    thread_local! {
        static FAIL_CREATE: Cell<usize> = const { Cell::new(0) };
    }

    // Pass valid metadata through the catalog, then have Cask reject the requested creation.
    pub(super) fn storage_columns(mut columns: Vec<Field>) -> Vec<Field> {
        let remaining = FAIL_CREATE.get();
        if remaining != 0 {
            FAIL_CREATE.set(remaining - 1);
            if remaining == 1 {
                columns.push(columns[0].clone());
            }
        }
        columns
    }

    #[test]
    fn rejected_catalog_storage_preserves_the_old_table_and_view() -> Result<()> {
        #[derive(Debug)]
        struct CallbackResult<'a>(&'a crate::Database, &'a Cell<bool>);

        impl Drop for CallbackResult<'_> {
            fn drop(&mut self) {
                assert!(self.0.shared.instance.writer.try_lock().is_ok());
                self.1.set(true);
            }
        }

        let path =
            std::env::temp_dir().join(format!("brew-catalog-edit-{}.brew", std::process::id()));
        let db = crate::Database::open(path.to_str().unwrap())?;
        db.execute("CREATE TABLE t AS SELECT 42 AS i")?;
        db.execute("CREATE VIEW v AS SELECT i FROM t")?;
        db.execute("CHECKPOINT")?;
        let reader = db.connect();
        let target = reader.load_target(&["t"])?;
        let table = db.try_with_catalog(|c| c.resolve(&SearchPath::EMPTY, &["t"]))??;
        let view = db.try_with_catalog(|c| c.resolve(&SearchPath::EMPTY, &["v"]))??;
        let oid = db.shared.read().catalog.table(&table)?.oid();
        let old = db.shared.read().tables[&oid].clone();
        let mut calls = 0;
        let mut last_oid = 0;
        let dropped = Cell::new(false);
        FAIL_CREATE.set(2);
        let result = db.try_with_catalog_mut(|catalog| {
            calls += 1;
            catalog.drop_view(&view).unwrap();
            catalog.drop_table(&table).unwrap();
            let columns = vec![Field::new("i", LogicalType::Integer)];
            catalog.create_table(table.clone(), columns.clone()).unwrap();
            catalog.create_table(view.clone(), columns).unwrap();
            last_oid = catalog.table(&view).unwrap().oid();
            CallbackResult(&db, &dropped)
        });
        assert_eq!(calls, 1);
        assert!(dropped.get());
        assert_eq!(FAIL_CREATE.get(), 0);
        assert_eq!(result.unwrap_err().message(), "Column with name i already exists!");
        {
            let state = db.shared.read();
            assert_eq!(state.catalog.table(&table)?.oid(), oid);
            assert_eq!(state.tables.len(), 1);
            assert!(Arc::ptr_eq(&old, &state.tables[&oid]));
        }
        drop(old);
        assert_eq!(reader.value("SELECT i FROM v")?, Value::Integer(42));
        reader.load(&target, &[0], vec![vec![Value::Integer(7)]], 1)?;
        drop(reader);
        db.execute("CREATE TABLE after_edit (i INTEGER)")?;
        let state = db.shared.read();
        let next = state.catalog.resolve(&SearchPath::EMPTY, &["after_edit"])?;
        assert!(state.catalog.table(&next)?.oid() > last_oid);
        drop(state);
        db.close()?;
        let reopened = crate::Database::open(path.to_str().unwrap())?;
        assert_eq!(reopened.value("SELECT sum(i) FROM v")?, Value::HugeInt(49));
        reopened.close()?;
        std::fs::remove_file(path)?;
        Ok(())
    }

    #[test]
    fn catalog_edits_restore_indexes_on_failure_and_sync_them_on_success() -> Result<()> {
        let db = crate::Database::new();
        db.execute("CREATE TABLE t (i INTEGER)")?;
        db.execute("CREATE INDEX idx ON t (i)")?;
        let table = QualifiedName::new("memory", "main", "t");
        let index = QualifiedName::new("memory", "main", "idx");
        let other = QualifiedName::new("memory", "main", "other");
        let before = db.shared.read().clone();
        FAIL_CREATE.set(1);
        let error = db
            .try_with_catalog_mut(|catalog| {
                catalog.drop_index(&index, false).unwrap();
                catalog.create_table(other, vec![Field::new("i", LogicalType::Integer)]).unwrap();
            })
            .unwrap_err();
        assert_eq!(error.message(), "Column with name i already exists!");
        assert_eq!(db.shared.read().row_storage(&table)?.non_unique_indexes(), &[vec![0]]);
        assert!(db.try_with_catalog_mut(|catalog| catalog.drop_index(&index, false))??);
        assert!(db.shared.read().row_storage(&table)?.non_unique_indexes().is_empty());
        assert_eq!(before.row_storage(&table)?.non_unique_indexes(), &[vec![0]]);
        Ok(())
    }

    #[test]
    fn catalog_edit_unwind_and_legacy_error_release_the_writer() -> Result<()> {
        use std::panic::{AssertUnwindSafe, catch_unwind};

        let db = crate::Database::new();
        db.execute("CREATE TABLE t AS SELECT 42 AS i")?;
        let table = QualifiedName::new("memory", "main", "t");
        for fail_storage in [true, false] {
            let mut calls = 0;
            let result = catch_unwind(AssertUnwindSafe(|| {
                db.with_catalog_mut(|catalog| {
                    calls += 1;
                    catalog.drop_table(&table).unwrap();
                    if !fail_storage {
                        panic!("interrupted catalog edit");
                    }
                    FAIL_CREATE.set(1);
                    catalog
                        .create_table(table.clone(), vec![Field::new("i", LogicalType::Integer)])
                        .unwrap();
                });
            }));
            assert!(result.is_err());
            assert_eq!(calls, 1);
            assert_eq!(db.value("SELECT i FROM t")?, Value::Integer(42));
        }
        db.execute("INSERT INTO t VALUES (1)")?;
        assert_eq!(db.value("SELECT sum(i) FROM t")?, Value::HugeInt(43));
        Ok(())
    }
}
