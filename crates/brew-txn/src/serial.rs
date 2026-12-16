//! Serializable transactions, the ones begun `ISOLATION LEVEL SERIALIZABLE`.
//!
//! Snapshot isolation lets two transactions that each read what the other one writes both commit.
//! That is write skew: two doctors on call each see the other one still on, and both go off. A
//! serializable transaction notes what every query it runs reads, which is the table and the filters
//! the plan puts straight over the scan, and its commit checks those reads against the rows
//! committed since its snapshot. A row somebody else changed that a read picks, as the row was in
//! the snapshot or as it is now, is a row the transaction would not read the same way any more, and
//! the commit fails rather than leave a result that no order of the two could give. This is
//! precision locking done at the commit, the way Neumann, Mühlbauer and Kemper validate
//! serializable MVCC in HyPer. The reads are predicates, so a row added since that a filter picks,
//! a phantom, fails the commit too.
//!
//! What a read notes is never less than the query read and is often more. A filter is every row it
//! picks however few of them the query went on to use, a join or a `LIMIT` above it cuts nothing,
//! and a scan with no filter straight over it reads the whole table. A read or a write of one row by
//! its key notes the key, so the point path keeps its speed. A transaction that is not serializable
//! notes nothing and pays nothing, and neither does the commit of one that wrote nothing, which is
//! serializable at its snapshot as it is: every commit that wrote is placed at its commit, where
//! its reads still hold.

use crate::{Marks, State, merge::by_oid};
use brew_catalog::TableMeta;
use brew_common::{Error, Field, Result, Value};
use brew_expr::ExpressionExecutor;
use brew_storage::RowStorage;
use brew_vector::{Chunk, Selection};
use std::collections::BTreeSet;
use std::sync::{Mutex, PoisonError};

/// A connection accumulates reads only during a serializable transaction.
#[derive(Debug, Default)]
pub struct ReadSet(Mutex<Option<Vec<ReadSetEntry>>>);

impl ReadSet {
    pub(crate) fn begin(&self, serializable: bool) {
        *self.held() = serializable.then(Vec::new);
    }

    pub(crate) fn take(&self) -> Option<Vec<ReadSetEntry>> {
        self.held().take()
    }

    /// Whether this transaction needs read validation.
    pub fn active(&self) -> bool {
        self.held().is_some()
    }

    /// Register a read against the snapshot used by the statement.
    pub fn record(&self, entry: ReadSetEntry) {
        if let Some(reads) = self.held().as_mut() {
            reads.push(entry);
        }
    }

    fn held(&self) -> std::sync::MutexGuard<'_, Option<Vec<ReadSetEntry>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// One access to a stored table. Separate scans may have different scopes.
#[derive(Debug)]
pub struct ReadSetEntry {
    /// Stable catalog identity resolved against the statement snapshot.
    pub oid: i64,
    /// Extent of the access, including potential phantom rows.
    pub scope: ReadScope,
}

impl ReadSetEntry {
    /// Protect all rows, including rows inserted after the snapshot.
    pub fn table(oid: i64) -> Self {
        Self { oid, scope: ReadScope::Table }
    }

    /// A point read also protects a key that was absent from the snapshot.
    pub fn key(table: &TableMeta, key: &[usize], values: Vec<Value>) -> Self {
        let fields = key.iter().map(|&at| table.columns()[at].clone()).collect();
        Self { oid: table.oid(), scope: ReadScope::Key { fields, values } }
    }
}

/// Inputs and immutable expression programs needed to validate a read at commit.
#[derive(Debug)]
pub enum ReadScope {
    Table,
    Key { fields: Vec<Field>, values: Vec<Value> },
    Filtered { fields: Vec<Field>, steps: Vec<ReadStep> },
}

/// Only the projection and filtering prefix through the last row restriction is replayed.
#[derive(Debug)]
pub enum ReadStep {
    Filter(ExpressionExecutor),
    Project(ExpressionExecutor),
}

/// Fails the commit of a serializable transaction when one of its reads picks a row committed since
/// its snapshot. `base` is the snapshot's catalog and `now` the committed one, and `marks` gives
/// the rows each commit since the snapshot updated or deleted in a table, which the registry kept
/// because this transaction was open.
///
/// # Errors
///
/// The serialization failure, or an error reading the rows.
pub(crate) fn check<S: State>(
    reads: &[ReadSetEntry],
    base: &S,
    now: &S,
    marks: impl Fn(i64) -> Vec<Marks>,
) -> Result<()> {
    for read in reads {
        // A table the transaction made itself, which nobody else could change.
        let Some(before_meta) = by_oid(base, read.oid) else { continue };
        let met = match by_oid(now, read.oid) {
            Some(after_meta) if after_meta.revision() == before_meta.revision() => false,
            Some(_) => {
                match (base.row_storage_by_oid(read.oid), now.row_storage_by_oid(read.oid)) {
                    (Some(before), Some(after)) => met(read, before, after, &marks(read.oid))?,
                    _ => true,
                }
            }
            None => true,
        };
        if met {
            return Err(failure());
        }
    }
    Ok(())
}

/// The error a serializable commit fails with, in PostgreSQL's words for it.
pub(crate) fn failure() -> Error {
    Error::transaction(
        "Failed to commit: could not serialize access due to read/write dependencies among \
         transactions",
    )
}

/// Whether the rows of the table changed between `before` and `after` include one `read` picks.
///
/// When every change since kept the rows where they were, the rows to look at are the ones the
/// marks name and the ones added on the end, each as it was and as it is. Otherwise the rows moved
/// and cannot be matched up one for one, and the rows the read picks from each table are compared
/// whole.
fn met(
    read: &ReadSetEntry,
    before: &dyn RowStorage,
    after: &dyn RowStorage,
    marks: &[Marks],
) -> Result<bool> {
    let frame = before.frame();
    let (old, new) = (before.rows().len() as u64, after.rows().len() as u64);
    let placed = after.frame() == frame
        && new >= old
        && marks.iter().all(|marks| !marks.all && marks.frame == frame);
    if !placed {
        return Ok(match (rows_picked(read, before)?, rows_picked(read, after)?) {
            (Some(was), Some(is)) => was != is,
            _ => true,
        });
    }
    let changed: BTreeSet<u64> =
        marks.iter().flat_map(|marks| marks.rows.iter().copied()).collect();
    let was: Vec<u64> = changed.range(..old).copied().collect();
    let is: Vec<u64> = changed
        .range(..new)
        .copied()
        .chain(old..new)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    Ok(picks_any(read, before, &was)? || picks_any(read, after, &is)?)
}

/// Whether `read` picks any of the rows of `table` numbered `rows`, which rise.
fn picks_any(read: &ReadSetEntry, table: &dyn RowStorage, rows: &[u64]) -> Result<bool> {
    if rows.is_empty() {
        return Ok(false);
    }
    let Some(fields) = read.scope.fields() else { return Ok(true) };
    let Some(columns) = columns(fields, table) else { return Ok(true) };
    let types: Vec<_> = fields.iter().map(|field| field.ty.clone()).collect();
    let chunk = table.rows().rows_at(&types, &columns, rows)?;
    // A filter that cannot be worked out over the rows is taken to pick them.
    Ok(read.scope.pick(chunk).is_none_or(|kept| !kept.is_empty()))
}

/// The rows of `table` that `read` picks, as text and sorted, for comparing two tables whose rows
/// are not numbered alike. `None` stands for rows the filter could not be worked out over.
fn rows_picked(read: &ReadSetEntry, table: &dyn RowStorage) -> Result<Option<Vec<String>>> {
    let columns = match read.scope.fields() {
        Some(fields) => match columns(fields, table) {
            Some(columns) => columns,
            None => return Ok(None),
        },
        None => (0..table.columns().len()).collect(),
    };
    let rows = table.rows();
    let mut out = Vec::new();
    for at in 0..rows.chunk_count() {
        let chunk = rows.read(at, &columns)?.settled()?;
        let Some(chunk) = read.scope.pick(chunk) else { return Ok(None) };
        for row in 0..chunk.len() {
            out.push(format!("{:?}", chunk.row(row).collect::<Vec<Value>>()));
        }
    }
    out.sort_unstable();
    Ok(Some(out))
}

/// Positions of the recorded fields in `table`, or `None` when one of them is not there any more
/// as it was.
fn columns(fields: &[Field], table: &dyn RowStorage) -> Option<Vec<usize>> {
    fields
        .iter()
        .map(|field| {
            let at = table.column_index(&field.name)?;
            (table.columns()[at].ty == field.ty).then_some(at)
        })
        .collect()
}

impl ReadScope {
    /// The fields required for validation, or `None` for all of them.
    fn fields(&self) -> Option<&[Field]> {
        match self {
            Self::Table => None,
            Self::Filtered { fields, .. } | Self::Key { fields, .. } => Some(fields),
        }
    }

    /// The rows of `chunk`, which holds the columns of [`Self::fields`], that the read picks.
    /// `None` when that cannot be worked out over them.
    fn pick(&self, chunk: Chunk) -> Option<Chunk> {
        match self {
            Self::Table => Some(chunk),
            Self::Filtered { steps, .. } => {
                let mut chunk = chunk;
                for step in steps {
                    chunk = match step {
                        ReadStep::Filter(filter) => {
                            let selection =
                                filter.evaluate_filter(&chunk, &mut filter.scratch()).ok()?;
                            chunk.compact(&selection).ok()?
                        }
                        ReadStep::Project(project) => {
                            let rows = chunk.len();
                            let mut columns = Vec::with_capacity(project.len());
                            project
                                .evaluate_taking(chunk, &mut project.scratch(), &mut columns)
                                .ok()?;
                            Chunk::with_rows(columns, rows).ok()?
                        }
                    };
                }
                Some(chunk)
            }
            Self::Key { values, .. } => {
                let selection = Selection::from_predicate(chunk.len(), |row| {
                    chunk.row(row).zip(values).all(|(held, value)| same_key(&held, value))
                });
                chunk.compact(&selection).ok()
            }
        }
    }
}

/// Whether a key column holds `value`, with the two integer types alike as the keys have them.
fn same_key(held: &Value, value: &Value) -> bool {
    let int = |value: &Value| match *value {
        Value::Integer(value) => Some(i64::from(value)),
        Value::BigInt(value) => Some(value),
        _ => None,
    };
    match (int(held), int(value)) {
        (Some(held), Some(value)) => held == value,
        (None, None) => held == value && !held.is_null(),
        _ => false,
    }
}
