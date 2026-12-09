//! Serialization and restoration of [`TableMeta`] constraints, defaults, generated expressions,
//! identities, and indexes for persisted `.brew` files.

use brew_catalog::{
    Constraint, DETACHED, ForeignKey, Identity, Index, QualifiedName, TableMeta, duplicate_check,
    same_name,
};
use brew_common::{Error, IdentifierCompare, Result};
use brew_storage::persisted::{Constraints, PersistedTable, StoredForeign, StoredIndex};
use brew_storage_native::CaskTable;

/// The keys, foreign keys, defaults, checks and indexes of `meta` in the form the file stores them,
/// for a checkpoint to write.
///
/// # Errors
///
/// If a key names a column past what a file can. A foreign key into another schema is left out,
/// since a file of one schema has no way to name it, and so is its place in the order.
pub(crate) fn stored_constraints(meta: &TableMeta) -> Result<Constraints> {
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
    let mut stored = Constraints::default();
    for key in meta.keys() {
        stored.keys.push((places(&key.columns)?, key.primary));
    }
    let name = meta.name();
    let foreign_keys = meta.foreign();
    // Where each foreign key lands among the stored ones, for the order below.
    let mut kept = Vec::with_capacity(foreign_keys.len());
    for foreign in foreign_keys {
        // A file of one schema has no way to name a table in another, and a checkpoint that
        // refused would lose every row to keep one declaration, so this one is left out.
        if !same_name(&foreign.table.schema, &name.schema)
            || !same_name(&foreign.table.catalog, &name.catalog)
        {
            kept.push(None);
            continue;
        }
        kept.push(Some(stored.foreign.len()));
        stored.foreign.push(StoredForeign {
            columns: places(&foreign.columns)?,
            table: foreign.table.table.clone(),
            referenced: places(&foreign.referenced)?,
        });
    }
    let defaults = meta.raw_defaults();
    let generated = meta.raw_generated();
    let width = meta.columns().len();
    // A generated column keeps its expression where a default would go, marked 7 in the
    // order below, which a build that predates it reads as a default.
    if defaults.iter().chain(generated).any(Option::is_some) {
        stored.defaults = defaults.to_vec();
        stored.defaults.resize(width, None);
        for (at, expression) in generated.iter().enumerate() {
            if expression.is_some() {
                stored.defaults[at].clone_from(expression);
            }
        }
    }
    let types = meta.raw_types();
    if types.iter().any(Option::is_some) {
        stored.types = types.to_vec();
        stored.types.resize(width, None);
    }
    stored.checks = meta.checks().to_vec();
    let apart = meta.raw_apart();
    // A key is 0, or 4 when it was written apart from its columns, a check 1, a foreign key 2
    // and a `NOT NULL` 3.
    for constraint in meta.raw_order() {
        let (kind, at) = match *constraint {
            Constraint::Key(at) if apart.contains(&at) => (4, at),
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
    for (at, identity) in meta.raw_identities().iter().enumerate() {
        match identity {
            Some(Identity::Always) => stored.order.push((5, place(at)?)),
            Some(Identity::ByDefault) => stored.order.push((6, place(at)?)),
            None => {}
        }
    }
    for (at, expression) in generated.iter().enumerate() {
        if expression.is_some() {
            stored.order.push((7, place(at)?));
        }
    }
    for index in meta.indexes() {
        stored.indexes.push(StoredIndex {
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

/// Whether the file behind `cask` holds what `meta` is declared with: its keys, defaults, checks,
/// indexes and which columns refuse nulls. True for a table with no file behind it, which a
/// checkpoint writes whole anyway.
///
/// # Errors
///
/// If a declaration names a column past what a file can.
pub(crate) fn declared_is_stored(meta: &TableMeta, cask: &CaskTable) -> Result<bool> {
    let constraints = stored_constraints(meta)?;
    match cask.rows() {
        brew_storage::Rows::Memory(_) => Ok(true),
        brew_storage::Rows::Native(reader)
        | brew_storage::Rows::Grown(reader, _)
        | brew_storage::Rows::Masked(reader, ..) => {
            let stored = reader.fields().iter().map(|field| field.not_null);
            Ok(stored.eq(meta.columns().iter().map(|column| column.not_null))
                && reader.constraints() == &constraints)
        }
    }
}

/// Restores [`TableMeta`] from a committed persisted table reader.
///
/// # Errors
///
/// If the reader's stored schema has duplicate column names.
pub(crate) fn restored_meta(name: QualifiedName, reader: &dyn PersistedTable) -> Result<TableMeta> {
    let columns = reader.fields().to_vec();
    duplicate_check(&columns, IdentifierCompare::Exact)?;
    let clustering = reader.clustering().cloned();
    let stored = reader.constraints();
    let (keys, foreign) = restored(&name, stored);
    let (defaults, generated) = restored_generated(stored);
    let types = stored.types.clone();
    let identities = restored_identities(stored, columns.len());
    let checks = stored.checks.clone();
    let order = restored_order(stored);
    let apart = restored_apart(stored);
    let indexes = restored_indexes(stored);
    TableMeta::restored(
        name,
        columns,
        clustering,
        keys,
        indexes,
        defaults,
        types,
        generated,
        identities,
        checks,
        foreign,
        order,
        apart,
    )
}

/// The keys and foreign keys a table opened from a file was created with.
fn restored(name: &QualifiedName, stored: &Constraints) -> (Vec<brew_catalog::Key>, Vec<ForeignKey>) {
    let places = |columns: &[u16]| columns.iter().map(|&column| usize::from(column)).collect();
    let keys = stored
        .keys
        .iter()
        .map(|(columns, primary)| brew_catalog::Key { columns: places(columns), primary: *primary })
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

/// The order of a table's constraints out of what [`stored_constraints`] wrote, leaving out
/// a kind this build does not know.
fn restored_order(stored: &Constraints) -> Vec<Constraint> {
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

/// The defaults and the generated expressions [`stored_constraints`] wrote down.
fn restored_generated(stored: &Constraints) -> (Vec<Option<String>>, Vec<Option<String>>) {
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

/// The identity columns [`stored_constraints`] wrote down, one per column, or empty when
/// no column is one.
fn restored_identities(stored: &Constraints, width: usize) -> Vec<Option<Identity>> {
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

/// The keys [`stored_constraints`] wrote down as written apart from their columns.
fn restored_apart(stored: &Constraints) -> Vec<usize> {
    stored.order.iter().filter(|&&(kind, _)| kind == 4).map(|&(_, at)| usize::from(at)).collect()
}

/// A table's indexes out of what [`stored_constraints`] wrote, with no oid yet.
fn restored_indexes(stored: &Constraints) -> Vec<Index> {
    stored
        .indexes
        .iter()
        .map(|index| Index {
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
