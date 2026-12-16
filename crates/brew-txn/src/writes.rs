//! Per-table write sets and translation between private and snapshot row numbers.
use crate::journal::Change;
use brew_common::{Error, Field, LogicalType, Result, Value};
use brew_vector::{Chunk, VECTOR_SIZE, Vector};
use std::collections::BTreeSet;

/// What a transaction did to the rows of one table.
#[derive(Debug)]
pub(crate) struct Written {
    /// For each row of the transaction's copy of the table, the snapshot's number for it, or
    /// `u64::MAX` for a row the transaction added. `None` until the transaction deletes a row, and
    /// until then a row below the snapshot's count keeps its number and a row past it is new.
    origin: Option<Vec<u64>>,
    /// Every change in order, or `None` once the transaction did something to the table that is not
    /// an append or a change of rows it can name, after which the commit cannot do it again.
    changes: Option<Vec<Change>>,
    /// Rows appended as values since the last change in `changes`, which come after it.
    ///
    /// A prepared insert hands its rows over as values, and building them into a chunk for each
    /// statement cost a vector for every column of every row, for a list the commit reads only
    /// when somebody else committed to the table since the snapshot. So they are kept as they are
    /// and built into chunks, a vector's worth of rows at a time, when a change of another kind
    /// comes after them or when the commit asks.
    pending: Vec<Vec<Value>>,
    /// The types of the columns of the rows in `pending`.
    types: Vec<LogicalType>,
}

/// A table the transaction has not written yet: no row deleted, and no change that the commit
/// cannot do again.
impl Default for Written {
    fn default() -> Self {
        Self { origin: None, changes: Some(Vec::new()), pending: Vec::new(), types: Vec::new() }
    }
}

impl Written {
    /// Whether everything done to the table was adding rows.
    pub(crate) fn appends(&self) -> bool {
        self.changes
            .as_ref()
            .is_some_and(|changes| changes.iter().all(|change| matches!(change, Change::Insert(_))))
    }

    /// The snapshot's numbers for the rows at `rows` in the transaction's copy, leaving out the
    /// rows the transaction added. `base` is how many rows the table had in the snapshot.
    pub(crate) fn based(&self, rows: &[u64], base: u64) -> BTreeSet<u64> {
        match &self.origin {
            None => rows.iter().copied().filter(|&row| row < base).collect(),
            Some(origin) => rows
                .iter()
                .filter_map(|&row| origin.get(row as usize).copied())
                .filter(|&row| row != u64::MAX)
                .collect(),
        }
    }

    /// Notes rows appended, keeping the chunks themselves rather than a copy, since a copy of a
    /// chunk is a copy of every value in it and the caller has no more use for them.
    pub(crate) fn appended(&mut self, chunks: Vec<Chunk>) {
        self.build_pending();
        let added = chunks.iter().map(Chunk::len).sum::<usize>();
        if let Some(origin) = self.origin.as_mut() {
            origin.extend(std::iter::repeat_n(u64::MAX, added));
        }
        self.inserted(chunks);
    }

    /// Notes rows appended as values, each one value for each of `fields`, of its field's type or
    /// one that widens to it.
    pub(crate) fn appended_values(&mut self, fields: &[Field], rows: Vec<Vec<Value>>) {
        if let Some(origin) = self.origin.as_mut() {
            origin.extend(std::iter::repeat_n(u64::MAX, rows.len()));
        }
        if self.changes.is_none() {
            return;
        }
        if self.pending.is_empty() {
            self.types = fields.iter().map(|field| field.ty.clone()).collect();
        }
        self.pending.extend(rows);
    }

    /// Onto the insert before it when there is one, so a load of one row at a time keeps one list
    /// of rows rather than a change for each.
    fn inserted(&mut self, chunks: Vec<Chunk>) {
        if let Some(changes) = self.changes.as_mut() {
            if let Some(Change::Insert(last)) = changes.last_mut() {
                last.extend(chunks);
            } else {
                changes.push(Change::Insert(chunks));
            }
        }
    }

    /// Builds the rows in `pending` into chunks and notes them as an insert. Rows that will not
    /// build, which a value of a type its column does not take would be, leave the commit unable
    /// to do the transaction again, and it fails as a conflict rather than writing anything else.
    fn build_pending(&mut self) {
        if self.pending.is_empty() {
            return;
        }
        let pending = std::mem::take(&mut self.pending);
        match chunks_of(&self.types, pending) {
            Ok(chunks) => self.inserted(chunks),
            Err(_) => self.changes = None,
        }
    }

    /// Every change in order, or `None` when the commit cannot do them again, for the commit.
    pub(crate) fn into_changes(mut self) -> Option<Vec<Change>> {
        self.build_pending();
        self.changes
    }

    /// Notes the rows at `rows` of the transaction's copy given new values, which are the rows of
    /// `new` in the same order.
    pub(crate) fn updated(&mut self, rows: &[u64], new: &[Chunk]) {
        self.build_pending();
        let Some(changes) = self.changes.as_mut() else { return };
        if new.iter().map(Chunk::len).sum::<usize>() != rows.len() {
            self.changes = None;
            return;
        }
        let mut at = 0;
        for chunk in new {
            let these = &rows[at..at + chunk.len()];
            at += chunk.len();
            changes.push(Change::Update(runs(these), vec![chunk.clone()]));
        }
    }

    /// Notes the rows at `rows` of the transaction's copy, which had `len` rows, taken out.
    pub(crate) fn deleted(&mut self, rows: &[u64], len: usize, base: u64) {
        self.build_pending();
        let origin = self.origin.get_or_insert_with(|| {
            (0..len as u64).map(|row| if row < base { row } else { u64::MAX }).collect()
        });
        let mut gone = rows.iter().copied().peekable();
        let mut at = 0u64;
        origin.retain(|_| {
            let keep = gone.next_if_eq(&at).is_none();
            at += 1;
            keep
        });
        if let Some(changes) = self.changes.as_mut() {
            changes.push(Change::Delete(runs(rows)));
        }
    }

    /// Notes a change the commit could not do again from rows.
    pub(crate) fn opaque(&mut self) {
        self.pending = Vec::new();
        self.changes = None;
    }
}

/// Rows of values as chunks of up to a vector's worth of rows each, the columns of the types
/// `types`.
fn chunks_of(types: &[LogicalType], rows: Vec<Vec<Value>>) -> Result<Vec<Chunk>> {
    let mut chunks = Vec::with_capacity(rows.len().div_ceil(VECTOR_SIZE));
    let mut rows = rows.into_iter().peekable();
    while rows.peek().is_some() {
        let mut columns: Vec<Vec<Value>> =
            types.iter().map(|_| Vec::with_capacity(VECTOR_SIZE)).collect();
        for row in rows.by_ref().take(VECTOR_SIZE) {
            if row.len() != types.len() {
                return Err(Error::internal(
                    "a row appended as values is not as wide as its table",
                ));
            }
            for (column, value) in columns.iter_mut().zip(row) {
                column.push(value);
            }
        }
        let vectors = types
            .iter()
            .zip(&columns)
            .map(|(ty, values)| Vector::from_values(ty.clone(), values))
            .collect::<Result<Vec<_>>>()?;
        chunks.push(Chunk::new(vectors)?);
    }
    Ok(chunks)
}

/// Sorted row numbers as runs of first row and length.
fn runs(rows: &[u64]) -> Vec<(u64, u64)> {
    let mut runs: Vec<(u64, u64)> = Vec::new();
    for &row in rows {
        match runs.last_mut() {
            Some((first, len)) if *first + *len == row => *len += 1,
            _ => runs.push((row, 1)),
        }
    }
    runs
}

/// What a transaction's changes to one table did to the snapshot's rows, by the snapshot's numbers
/// for them.
#[derive(Debug, Default)]
pub(crate) struct Redone {
    /// The rows it took out, in order.
    pub(crate) deleted: Vec<u64>,
    /// The rows it wrote and did not take out afterwards.
    pub(crate) updated: BTreeSet<u64>,
    /// Whether it wrote or took out a row it added itself.
    pub(crate) own: bool,
}

impl Redone {
    /// Follows `changes` from a table of `base` rows, or `None` when they do not fit it.
    pub(crate) fn of(changes: &[Change], base: u64) -> Option<Self> {
        let mut done = Self::default();
        // The copy's rows from the snapshot come first, so a row of the copy is one of them while
        // its number is below how many of them are left.
        for change in changes {
            let (runs, deletes) = match change {
                Change::Insert(_) => continue,
                Change::Update(runs, _) => (runs, false),
                Change::Delete(runs) => (runs, true),
            };
            let left = base - done.deleted.len() as u64;
            let rows = runs.iter().flat_map(|&(first, len)| first..first + len);
            let (theirs, mine): (Vec<u64>, Vec<u64>) = rows.partition(|&row| row < left);
            done.own |= !mine.is_empty();
            let based = based(&theirs, &done.deleted)?;
            if deletes {
                for row in &based {
                    done.updated.remove(row);
                }
                done.deleted.extend(based);
                done.deleted.sort_unstable();
            } else {
                done.updated.extend(based);
            }
        }
        Some(done)
    }
}

/// The snapshot's numbers for the copy's rows `rows`, which rise and are all rows of the snapshot,
/// when the snapshot's rows `deleted`, which rise, are taken out of the copy. `None` if `rows` do
/// not rise.
fn based(rows: &[u64], deleted: &[u64]) -> Option<Vec<u64>> {
    let mut out = Vec::with_capacity(rows.len());
    let mut skipped = 0;
    let mut last = None;
    for &row in rows {
        if last.is_some_and(|last| row <= last) {
            return None;
        }
        last = Some(row);
        let mut number = row + skipped as u64;
        while deleted.get(skipped).is_some_and(|&gone| gone <= number) {
            skipped += 1;
            number += 1;
        }
        out.push(number);
    }
    Some(out)
}
