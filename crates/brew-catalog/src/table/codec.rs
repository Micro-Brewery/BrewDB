//! Serialization and restoration of [`Table`] constraints, defaults, generated expressions,
//! identities, and indexes for persisted files.

use brew_common::{Error, Result};
use brew_storage::persisted::{Constraints, StoredForeign, StoredIndex};

use crate::catalog::DETACHED;
use crate::keys::{ForeignKey, Identity, Key};
use crate::name::{QualifiedName, same_name};

use super::{Rows, Table};

impl Table {
    /// The keys, foreign keys, defaults, checks and indexes in the form the file stores them, for a
    /// checkpoint to write.
    ///
    /// # Errors
    ///
    /// If a key names a column past what a file can. A foreign key into another schema is left out,
    /// since a file of one schema has no way to name it, and so is its place in the order.
    pub fn stored_constraints(&self) -> Result<Constraints> {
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
        for key in &self.keys {
            stored.keys.push((places(&key.columns)?, key.primary));
        }
        // Where each foreign key lands among the stored ones, for the order below.
        let mut kept = Vec::with_capacity(self.foreign.len());
        for foreign in &self.foreign {
            // A file of one schema has no way to name a table in another, and a checkpoint that
            // refused would lose every row to keep one declaration, so this one is left out.
            if !same_name(&foreign.table.schema, &self.name.schema)
                || !same_name(&foreign.table.catalog, &self.name.catalog)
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
        // A generated column keeps its expression where a default would go, marked 7 in the
        // order below, which a build that predates it reads as a default.
        if self.defaults.iter().chain(&self.generated).any(Option::is_some) {
            stored.defaults.clone_from(&self.defaults);
            stored.defaults.resize(self.columns.len(), None);
            for (at, expression) in self.generated.iter().enumerate() {
                if expression.is_some() {
                    stored.defaults[at].clone_from(expression);
                }
            }
        }
        if self.types.iter().any(Option::is_some) {
            stored.types.clone_from(&self.types);
            stored.types.resize(self.columns.len(), None);
        }
        stored.checks.clone_from(&self.checks);
        // A key is 0, or 4 when it was written apart from its columns, a check 1, a foreign key 2
        // and a `NOT NULL` 3.
        for constraint in &self.order {
            let (kind, at) = match *constraint {
                crate::Constraint::Key(at) if self.apart.contains(&at) => (4, at),
                crate::Constraint::Key(at) => (0, at),
                crate::Constraint::Check(at) => (1, at),
                crate::Constraint::Foreign(at) => match kept.get(at).copied().flatten() {
                    Some(at) => (2, at),
                    None => continue,
                },
                crate::Constraint::NotNull(at) => (3, at),
            };
            stored.order.push((kind, place(at)?));
        }
        // An identity column is kept in the same list, 5 for `ALWAYS` and 6 for `BY DEFAULT`, which
        // a build that predates it passes over.
        for (at, identity) in self.identities.iter().enumerate() {
            match identity {
                Some(Identity::Always) => stored.order.push((5, place(at)?)),
                Some(Identity::ByDefault) => stored.order.push((6, place(at)?)),
                None => {}
            }
        }
        for (at, expression) in self.generated.iter().enumerate() {
            if expression.is_some() {
                stored.order.push((7, place(at)?));
            }
        }
        for index in &self.indexes {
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

    /// Whether the file the rows are in holds what this table is declared with, its keys,
    /// defaults, checks, indexes and which columns refuse nulls. True for a table with no file
    /// behind it, which a checkpoint writes whole anyway.
    ///
    /// # Errors
    ///
    /// If a declaration names a column past what a file can.
    pub fn declared_is_stored(&self) -> Result<bool> {
        match &self.rows {
            Rows::Memory(_) => Ok(true),
            Rows::Native(reader) | Rows::Grown(reader, _) | Rows::Masked(reader, ..) => {
                let stored = reader.fields().iter().map(|field| field.not_null);
                Ok(stored.eq(self.columns.iter().map(|column| column.not_null))
                    && reader.constraints() == &self.stored_constraints()?)
            }
        }
    }
}

/// The keys and foreign keys a table opened from a file was created with.
///
/// A foreign key's table is named in the file by name alone and is in the same schema as the table
/// holding it, so the rest of its name is this table's.
pub(super) fn restored(name: &QualifiedName, stored: &Constraints) -> (Vec<Key>, Vec<ForeignKey>) {
    let places = |columns: &[u16]| columns.iter().map(|&column| usize::from(column)).collect();
    let keys = stored
        .keys
        .iter()
        .map(|(columns, primary)| Key { columns: places(columns), primary: *primary })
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

/// The order of a table's constraints out of what [`Table::stored_constraints`] wrote, leaving out
/// a kind this build does not know.
pub(super) fn restored_order(stored: &Constraints) -> Vec<crate::Constraint> {
    stored
        .order
        .iter()
        .filter_map(|&(kind, at)| {
            let at = usize::from(at);
            match kind {
                0 | 4 => Some(crate::Constraint::Key(at)),
                1 => Some(crate::Constraint::Check(at)),
                2 => Some(crate::Constraint::Foreign(at)),
                3 => Some(crate::Constraint::NotNull(at)),
                _ => None,
            }
        })
        .collect()
}

/// The defaults and the generated expressions [`Table::stored_constraints`] wrote down, each one
/// per column or empty when no column has one. A generated column's expression is where its default
/// would be, and the order marks the column 7.
pub(super) fn restored_generated(stored: &Constraints) -> (Vec<Option<String>>, Vec<Option<String>>) {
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

/// The identity columns [`Table::stored_constraints`] wrote down, one per column, or empty when
/// no column is one.
pub(super) fn restored_identities(stored: &Constraints, width: usize) -> Vec<Option<Identity>> {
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

/// The keys [`Table::stored_constraints`] wrote down as written apart from their columns.
pub(super) fn restored_apart(stored: &Constraints) -> Vec<usize> {
    stored.order.iter().filter(|&&(kind, _)| kind == 4).map(|&(_, at)| usize::from(at)).collect()
}

/// A table's indexes out of what [`Table::stored_constraints`] wrote, with no oid yet: the catalog
/// stamps one on each as it takes the table, see [`Table::stamp_indexes`].
pub(super) fn restored_indexes(stored: &Constraints) -> Vec<crate::Index> {
    stored
        .indexes
        .iter()
        .map(|index| crate::Index {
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
