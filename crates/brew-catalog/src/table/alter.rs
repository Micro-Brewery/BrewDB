//! Schema alterations (`ALTER TABLE`) on [`Table`].

use brew_common::{Error, Field, Result};
use brew_vector::Chunk;

use crate::keys::Key;

use super::{Rows, Table};

impl Table {
    /// Makes one change to the table, and with `rows` swaps every row for these, which is the
    /// table as it reads after the change.
    ///
    /// Called on a copy by [`crate::Catalog::alter`], so a refusal part way leaves the table as it
    /// was. The rows of a table read out of a file are brought into memory for a change to its name
    /// or its columns, since the file says the old ones and the next checkpoint writes it again.
    ///
    /// # Errors
    ///
    /// The pin's refusals: a name that is taken, the last column, a column a key or a foreign key
    /// needs, a null in a column that is now `NOT NULL`, and a key the new rows repeat.
    pub(crate) fn alter(
        &mut self,
        alteration: crate::Alteration,
        rows: Option<Vec<Chunk>>,
        workers: usize,
    ) -> Result<()> {
        use crate::Alteration;
        // The binder checks a new name under the rule of the session. This is the check that
        // holds for every session: no two columns with the same bytes.
        let taken = |columns: &[Field], name: &str| {
            if columns.iter().any(|held| held.name == name) {
                return Err(Error::catalog(format!("Column with name \"{name}\" already exists!")));
            }
            Ok(())
        };
        self.defaults.resize(self.columns.len(), None);
        self.types.resize(self.columns.len(), None);
        self.identities.resize(self.columns.len(), None);
        if self.has_generated() {
            self.generated.resize(self.columns.len(), None);
        }
        if !self.collations.is_empty() {
            self.collations.resize(self.columns.len(), None);
        }
        let mut moved = true;
        match alteration {
            Alteration::Rename(to) => self.name.table = to,
            Alteration::RenameColumn { column, to, checks, generated } => {
                taken(&self.columns, &to)?;
                self.columns[column].name = to;
                self.checks = checks;
                if self.has_generated() {
                    self.generated = generated;
                }
            }
            Alteration::AddColumn { field, default, sequences, declared } => {
                taken(&self.columns, &field.name)?;
                self.columns.push(field);
                self.defaults.push(default);
                self.types.push(declared);
                self.identities.push(None);
                if !self.collations.is_empty() {
                    self.collations.push(None);
                }
                if self.has_generated() {
                    self.generated.push(None);
                }
                self.depend_on(sequences);
            }
            Alteration::DropColumn { column, checks, also } => {
                let mut dropped = also;
                dropped.push(column);
                dropped.sort_unstable();
                dropped.dedup();
                if self.columns.len() <= dropped.len() {
                    return Err(Error::catalog(
                        "Cannot drop column: table only has one column remaining!",
                    ));
                }
                // The kept order points at columns and checks by place, and both can move.
                if checks.len() != self.checks.len() {
                    self.order.retain(|held| !matches!(held, crate::Constraint::Check(_)));
                }
                // From the last, so the places of the ones still to go do not move.
                for &column in dropped.iter().rev() {
                    let name = self.columns[column].name.clone();
                    for key in &self.keys {
                        if !key.columns.contains(&column) {
                            continue;
                        }
                        if key.columns.len() == 1 {
                            return Err(Error::catalog(format!(
                                "Cannot drop column \"{name}\" because there is a UNIQUE \
                                 constraint that depends on it"
                            )));
                        }
                        let names: Vec<&str> =
                            key.columns.iter().map(|&at| self.columns[at].name.as_str()).collect();
                        return Err(Error::catalog(format!(
                            "Cannot drop column \"{name}\" because it is referenced in unique \
                             constraint UNIQUE({})",
                            names.join(", ")
                        )));
                    }
                    if self.foreign.iter().any(|foreign| foreign.columns.contains(&column)) {
                        return Err(Error::catalog(format!(
                            "Cannot drop column \"{name}\" because there is a FOREIGN KEY \
                             constraint that depends on it"
                        )));
                    }
                    let shift = |at: &mut usize| {
                        if *at > column {
                            *at -= 1;
                        }
                    };
                    for key in &mut self.keys {
                        key.columns.iter_mut().for_each(shift);
                    }
                    for foreign in &mut self.foreign {
                        foreign.columns.iter_mut().for_each(shift);
                    }
                    self.order.retain(|&held| held != crate::Constraint::NotNull(column));
                    for held in &mut self.order {
                        if let crate::Constraint::NotNull(at) = held {
                            shift(at);
                        }
                    }
                    self.columns.remove(column);
                    self.defaults.remove(column);
                    self.types.remove(column);
                    self.identities.remove(column);
                    if column < self.collations.len() {
                        self.collations.remove(column);
                    }
                    if column < self.generated.len() {
                        self.generated.remove(column);
                    }
                }
                self.checks = checks;
                self.clustering = None;
            }
            Alteration::Default { column, default, sequences } => {
                self.defaults[column] = default;
                self.depend_on(sequences);
                moved = false;
            }
            Alteration::NotNull { column, set: false } => {
                if self.keys.iter().any(|key| key.primary && key.columns.contains(&column)) {
                    return Err(Error::catalog(format!(
                        "column \"{}\" is in a primary key",
                        self.columns[column].name
                    )));
                }
                self.columns[column].not_null = false;
                moved = false;
            }
            Alteration::NotNull { column, set: true } => {
                self.columns[column].not_null = true;
                let all: Vec<usize> = (0..self.columns.len()).collect();
                for at in 0..self.rows.chunk_count() {
                    self.refuse_nulls(&self.rows.read(at, &all)?)?;
                }
                moved = false;
            }
            Alteration::Type { column, ty, declared } => {
                self.columns[column].ty = ty;
                self.types[column] = declared;
                if column < self.collations.len() {
                    self.collations[column] = None;
                }
                self.clustering = None;
            }
            Alteration::AddKey { columns, primary } => {
                self.add_key(columns, primary)?;
                moved = false;
            }
        }
        let rows = match rows {
            Some(rows) => rows,
            None if moved && !matches!(self.rows, Rows::Memory(_)) => {
                let all: Vec<usize> = (0..self.columns.len()).collect();
                let mut held = Vec::with_capacity(self.rows.chunk_count());
                for at in 0..self.rows.chunk_count() {
                    held.push(self.rows.read(at, &all)?);
                }
                held
            }
            None => return Ok(()),
        };
        self.seen = vec![None; self.guards().len()];
        self.replace_all(rows, workers)
    }

    /// Adds a key to a table that already has rows, refusing it the way the pin does when the rows
    /// already break it. No row moves: a checkpoint writes the key and the `NOT NULL` a primary
    /// key brings into the table's directory, beside the rows it already has.
    fn add_key(&mut self, columns: Vec<usize>, primary: bool) -> Result<()> {
        let names = |columns: &[usize]| {
            columns.iter().map(|&at| self.columns[at].name.as_str()).collect::<Vec<_>>()
        };
        // The pin looks at the rows before the keys the table has, so a second primary key over
        // rows that repeat fails on the rows.
        if primary {
            for chunk in 0..self.rows.chunk_count() {
                let chunk = self.rows.read(chunk, &columns)?;
                for at in 0..columns.len() {
                    let vector = chunk.column(at)?;
                    if !vector.never_null() && (0..vector.len()).any(|row| vector.is_null_at(row)) {
                        return Err(Error::constraint(format!(
                            "NOT NULL constraint failed: \"PRIMARY_{}_{}\"",
                            self.name.table,
                            names(&columns).join("_")
                        )));
                    }
                }
            }
        }
        let key = Key { columns, primary };
        if self.stored_keys(&key).is_err() {
            return Err(Error::constraint("Data contains duplicates on indexed column(s)"));
        }
        if primary {
            if let Some(held) = self.keys.iter().find(|key| key.primary) {
                return Err(Error::catalog(format!(
                    "table \"{}\" can have only one primary key: PRIMARY KEY({})",
                    self.name.table,
                    names(&held.columns).join(", ")
                )));
            }
        } else if self.keys.iter().any(|held| !held.primary && held.columns == key.columns) {
            // The pin names the index behind a key after its columns, so a second one over the
            // same columns is a second index of the same name.
            return Err(Error::catalog(format!(
                "an index with that name already exists for this table: UNIQUE_{}_{}",
                self.name.table,
                names(&key.columns).join("_")
            )));
        }
        // The pin lists a key added later after every constraint the table had, and the `NOT
        // NULL` a primary key brings straight after the key.
        self.order = self.constraints();
        self.order.push(crate::Constraint::Key(self.keys.len()));
        // The pin writes a key added later apart from its columns, the way `PRIMARY KEY (a)` is.
        self.apart.push(self.keys.len());
        if primary {
            for &column in &key.columns {
                if !self.columns[column].not_null {
                    self.columns[column].not_null = true;
                    self.order.push(crate::Constraint::NotNull(column));
                }
            }
        }
        self.keys.push(key);
        self.seen = vec![None; self.guards().len()];
        Ok(())
    }
}
