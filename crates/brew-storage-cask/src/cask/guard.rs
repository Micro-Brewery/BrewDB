//! Uniqueness (`Seen`) and `NOT NULL` guard lifecycle and error formatting on [`CaskTable`].

use brew_common::{Error, Result, Value};
use brew_vector::Chunk;

use brew_storage::RowAccess;
use brew_storage::engine::RowStorage;
use brew_storage::key_set::{KeySpec, Seen, null_in, row_of};

use super::CaskTable;

impl CaskTable {
    /// The key sets the table holds once these rows are appended, or the refusal of the first key
    /// they repeat. Builds the set of a key from the rows already held the first time it is asked.
    pub(super) fn appended_keys(
        &mut self,
        chunks: &[Chunk],
        committing: bool,
    ) -> Result<Vec<Seen>> {
        if self.guards.is_empty() {
            return Ok(Vec::new());
        }
        if self.seen.len() != self.guards.len() {
            self.seen = vec![None; self.guards.len()];
        }
        // Taken out rather than cloned, so the set is not copied to add a few keys to it. A
        // refusal puts them back as they were. An append that fails after this leaves them out,
        // and the next write builds them again from the rows.
        let mut sets = Vec::with_capacity(self.guards.len());
        for at in 0..self.guards.len() {
            let held = match self.seen[at].take() {
                Some(held) => held,
                None => self.stored_keys(&self.guards[at])?,
            };
            sets.push(held);
        }
        let mut added = Vec::with_capacity(self.guards.len());
        for (held, key) in sets.iter().zip(&self.guards) {
            match held.check(chunks, (&self.schema, &self.table), key, &self.columns, committing) {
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
    /// it.
    ///
    /// A key the snapshot held as well is left alone: the transaction's own copy refuses it, unless
    /// the transaction deleted it, and then adding it again is the transaction's to do.
    ///
    /// # Errors
    ///
    /// Returns a duplicate key error, or an error if the rows cannot be read.
    pub fn refuse_keys_since(&mut self, before: &dyn RowStorage, chunks: &[Chunk]) -> Result<()> {
        if self.revision == before.revision()
            || self.guards.is_empty()
            || self.guards.as_slice() != before.guards()
        {
            return Ok(());
        }
        if self.seen.len() != self.guards.len() {
            self.seen = vec![None; self.guards.len()];
        }
        for at in 0..self.guards.len() {
            let held = match self.seen[at].take() {
                Some(held) => held,
                None => self.stored_keys(&self.guards[at])?,
            };
            let key = &self.guards[at];
            let then = || before.guard_seen(at);
            let refused =
                held.refuse_added(then, chunks, (&self.schema, &self.table), key, &self.columns);
            self.seen[at] = Some(held);
            refused?;
        }
        Ok(())
    }

    /// Returns the encoded key set (`Seen`) for guard index `guard_idx`, cloning the cached set
    /// when present or scanning the key columns from stored rows otherwise.
    pub(super) fn guard_seen(&self, guard_idx: usize) -> Result<Seen> {
        let key = self
            .guards
            .get(guard_idx)
            .ok_or_else(|| Error::internal(format!("guard index {guard_idx} out of bounds")))?;
        match self.seen.get(guard_idx) {
            Some(Some(then)) => Ok(then.clone()),
            _ => self.stored_keys(key),
        }
    }

    /// The keys of every row the table holds for `key`, read a part at a time and only from the
    /// key's own columns, so building them holds one part beside the set rather than every column
    /// of every row.
    pub(super) fn stored_keys(&self, key: &KeySpec) -> Result<Seen> {
        let projected = KeySpec { columns: (0..key.columns.len()).collect(), primary: key.primary };
        let fields = key.columns.iter().map(|&at| self.columns[at].clone()).collect::<Vec<_>>();
        let mut seen = Seen::default();
        for chunk in 0..self.rows.chunk_count() {
            let part = self.rows.read(chunk, &key.columns)?;
            seen.absorb(&part, (&self.schema, &self.table), &projected, &fields, true)?;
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
    pub(super) fn refuse_nulls(&self, chunk: &Chunk) -> Result<()> {
        for (at, column) in self.columns.iter().enumerate() {
            if !column.not_null {
                continue;
            }
            let vector = chunk.column(at)?;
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

    /// The error raised when a null reaches a column that refuses them, in the row `row`.
    pub(super) fn null_in(&self, column: &str, row: &[Value]) -> Error {
        null_in(&self.schema, &self.table, column, row)
    }
}
