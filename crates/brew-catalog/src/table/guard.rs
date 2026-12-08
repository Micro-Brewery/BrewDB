//! Uniqueness (`Seen`) and `NOT NULL` guard lifecycle and error formatting on [`Table`].

use brew_common::{Error, Result, SqlState, Value};
use brew_vector::Chunk;

use crate::keys::{Key, Seen};
use crate::name::QualifiedName;

use super::Table;

impl Table {
    /// The key sets the table holds once these rows are appended, or the refusal of the first key
    /// they repeat. Builds the set of a key from the rows already held the first time it is asked.
    pub(super) fn appended_keys(&mut self, chunks: &[Chunk], committing: bool) -> Result<Vec<Seen>> {
        let guards = self.guards();
        if guards.is_empty() {
            return Ok(Vec::new());
        }
        // Taken out rather than cloned, so the set is not copied to add a few keys to it. A
        // refusal puts them back as they were. An append that fails after this leaves them out,
        // and the next write builds them again from the rows.
        let mut sets = Vec::with_capacity(guards.len());
        for (at, key) in guards.iter().enumerate() {
            let held = match self.seen[at].take() {
                Some(held) => held,
                None => self.stored_keys(key)?,
            };
            sets.push(held);
        }
        let mut added = Vec::with_capacity(guards.len());
        for (held, key) in sets.iter().zip(&guards) {
            match held.check(chunks, &self.name, key, &self.columns, committing) {
                Ok(keys) => added.push(keys),
                Err(error) => {
                    self.hold_keys(sets);
                    return Err(error);
                }
            }
        }
        for (held, keys) in sets.iter_mut().zip(added) {
            held.extend(keys);
        }
        Ok(sets)
    }

    /// Refuses rows a transaction is adding when a key of theirs is one somebody committed since
    /// its snapshot, `self` being the committed table and `before` the table as the snapshot has
    /// it. The pin fails the statement there, ahead of the commit, which would fail too.
    ///
    /// A key the snapshot held as well is left alone: the transaction's own copy refuses it, unless
    /// the transaction deleted it, and then adding it again is the transaction's to do.
    ///
    /// # Errors
    ///
    /// The pin's duplicate key error, or if the rows cannot be read.
    pub fn refuse_keys_since(&mut self, before: &Table, chunks: &[Chunk]) -> Result<()> {
        let guards = self.guards();
        if self.revision == before.revision || guards.is_empty() || guards != before.guards() {
            return Ok(());
        }
        if self.seen.len() != guards.len() {
            self.seen = vec![None; guards.len()];
        }
        for (at, key) in guards.iter().enumerate() {
            let held = match self.seen[at].take() {
                Some(held) => held,
                None => self.stored_keys(key)?,
            };
            let then = || match before.seen.get(at) {
                Some(Some(then)) => Ok(then.clone()),
                _ => before.stored_keys(key),
            };
            let refused = held.refuse_added(then, chunks, &self.name, key, &self.columns);
            self.seen[at] = Some(held);
            refused?;
        }
        Ok(())
    }

    /// The keys of every row the table holds for `key`, read a part at a time and only from the
    /// key's own columns, so building them holds one part beside the set rather than every column
    /// of every row.
    pub(super) fn stored_keys(&self, key: &Key) -> Result<Seen> {
        let projected = Key { columns: (0..key.columns.len()).collect(), primary: key.primary };
        let fields = key.columns.iter().map(|&at| self.columns[at].clone()).collect::<Vec<_>>();
        let mut seen = Seen::default();
        for chunk in 0..self.rows.chunk_count() {
            let part = self.rows.read(chunk, &key.columns)?;
            seen.absorb(&part, &self.name, &projected, &fields, true)?;
        }
        Ok(seen)
    }

    /// Puts the keys added in runs of their own while a copy of the table shared its key sets back
    /// into one set each, and the same for the row numbers of its keys, which is for once that
    /// copy is gone. Changes nothing a read answers.
    pub fn settle_keys(&mut self) {
        for seen in self.seen.iter_mut().flatten() {
            seen.settle();
        }
        self.points.settle();
    }

    pub(super) fn hold_keys(&mut self, seen: Vec<Seen>) {
        if !seen.is_empty() {
            self.seen = seen.into_iter().map(Some).collect();
        }
    }

    /// Checks a chunk against the `NOT NULL` columns before any of it is kept.
    ///
    /// A table with no such column pays one walk of the column list and touches no data, which is
    /// most tables. A column that does refuse nulls is checked through its validity mask when the
    /// mask is the whole story, which is one word per sixty four rows rather than a read per row.
    /// A dictionary or a constant can hold the null in the body it points at instead, where the
    /// mask cannot see it, so those two are asked value by value.
    pub(super) fn refuse_nulls(&self, chunk: &Chunk) -> Result<()> {
        for (at, column) in self.columns.iter().enumerate() {
            if !column.not_null {
                continue;
            }
            let vector = chunk.column(at)?;
            // Asked through the validity rather than through a value per row. Building a value for
            // every row of every `NOT NULL` column was most of what loading a file cost, and for a
            // string column it copied each row's bytes only to drop them.
            let found = if vector.never_null() {
                None
            } else {
                (0..vector.len()).find(|&row| vector.is_null_at(row))
            };
            if let Some(row) = found {
                return Err(self.null_in(&column.name, &row_of(chunk, row)?));
            }
        }
        Ok(())
    }

    /// The error DuckDB raises when a null reaches a column that refuses them, in the row `row`,
    /// with the text PostgreSQL gives.
    pub(super) fn null_in(&self, column: &str, row: &[Value]) -> Error {
        null_in(&self.name, column, row)
    }
}

/// The error for a null in the column `column` of `table`, which refuses them, in the row `row`.
#[must_use]
pub fn null_in(table: &QualifiedName, column: &str, row: &[Value]) -> Error {
    let values = row.iter().map(pg_text).collect::<Vec<_>>().join(", ");
    Error::constraint(format!("NOT NULL constraint failed: {}.{column}", table.table))
        .state(SqlState::NOT_NULL_VIOLATION)
        .pg(format!(
            "null value in column \"{column}\" of relation \"{}\" violates not-null constraint",
            table.table
        ))
        .detail(format!("Failing row contains ({values})."))
        .table(&table.schema, &table.table)
        .column(column)
}

/// A value as PostgreSQL writes it in the detail of a refused row or key: `null` for a null, `t`
/// or `f` for a boolean, and a float in its shortest form with the default `extra_float_digits`.
pub(crate) fn pg_text(value: &Value) -> String {
    let mut out = Vec::new();
    match value {
        Value::Null => return "null".to_owned(),
        Value::Boolean(true) => return "t".to_owned(),
        Value::Boolean(false) => return "f".to_owned(),
        Value::Float(float) => brew_common::float::format_shortest_f32(*float, &mut out),
        Value::Double(double) => brew_common::float::format_shortest_f64(*double, &mut out),
        value => return value.to_string(),
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// The values of the row `row` of `chunk`, for the detail of an error that refuses it.
pub fn row_of(chunk: &Chunk, row: usize) -> Result<Vec<Value>> {
    chunk.columns().iter().map(|column| Ok(column.value_at(row))).collect()
}
