//! Check for conflicts before projection. Record mutations only after storage accepts them.
use crate::{Coordinator, Marks, State};
use brew_catalog::{DEFAULT_CATALOG, QualifiedName};
use brew_common::{Field, Result, Value};
use brew_vector::Chunk;
use std::borrow::Cow;

/// One atomic row-store mutation. Only owned column batches can outlive
/// the call. A prepared single row can be consumed without materialization.
#[derive(Debug)]
pub enum TableAppend<'a> {
    /// The sealed output of the sink.
    Chunks(Vec<Chunk>),
    /// Classified by ON CONFLICT and recorded with the enclosing mutation.
    Selected(Vec<Chunk>),
    /// An embedding client already has a slice of correctly typed rows.
    Rows(&'a [Vec<Value>]),
    /// A prepared statement's directly bound row.
    Single(&'a [Value]),
}

/// Admitted input awaiting successful RETURNING evaluation and storage mutation.
#[must_use]
#[derive(Debug)]
pub struct PendingAppend<'a, S, F> {
    txn: &'a Coordinator<S, F>,
    name: &'a QualifiedName,
    input: TableAppend<'a>,
}

impl<S: State, F> PendingAppend<'_, S, F> {
    pub fn chunks(&self) -> &[Chunk] {
        match &self.input {
            TableAppend::Chunks(chunks) | TableAppend::Selected(chunks) => chunks,
            _ => &[],
        }
    }

    pub fn apply(self, state: &mut S, workers: usize) -> Result<()> {
        let Self { txn, name, input } = self;
        let (meta, storage) = state.table_appending(name)?;
        match input {
            TableAppend::Selected(chunks) => return storage.append_all(chunks, workers),
            TableAppend::Chunks(chunks) => {
                // Encode before storage consumes the chunks. Keep a copy of the
                // handles only when a snapshot may need them for a rebase.
                let staged = if name.catalog.eq_ignore_ascii_case(DEFAULT_CATALOG) {
                    txn.journal()
                        .as_ref()
                        .map(|j| j.encode(&name.schema, &name.table, meta.columns(), &chunks))
                } else {
                    None
                };
                let noted = txn.transacting().then(|| chunks.clone());
                storage.append_all(chunks, workers)?;
                if let Some(chunks) = noted {
                    txn.wrote(meta.oid(), |written, _| written.appended(chunks));
                }
                if let Some(payload) = staged
                    && let Some(journal) = txn.journal().as_mut()
                {
                    journal.stage(payload);
                }
            }
            TableAppend::Rows(rows) => {
                storage.append_rows(rows)?;
                txn.record_rows(meta, name, || Cow::Borrowed(rows));
            }
            TableAppend::Single(row) => {
                storage.append_row(row)?;
                txn.record_rows(meta, name, || Cow::Owned(vec![row.to_vec()]));
            }
        }
        Ok(())
    }
}

/// Row numbers in the current table, in ascending order. A replacement can also
/// come from a scan whose numbering differs from the table's.
#[derive(Debug)]
pub enum TableDelete<'a> {
    /// Preserve cached key positions while removing a single located row.
    Point(u64),
    /// Mark rows gone beside a persisted file.
    Take(&'a [u64]),
    /// Remove rows without materializing the survivors.
    Remove(&'a [u64]),
    /// Install the survivors checked by the statement.
    Replace { rows: &'a [u64], scanned: usize, kept: Vec<Chunk> },
}

/// A successful mutation of existing rows. Opaque changes require checkpointing.
#[derive(Debug)]
pub enum Mutation<'a> {
    Update { fields: Option<&'a [Field]>, images: &'a [Chunk] },
    Delete { previous_len: usize },
    Opaque,
}

impl<S: State, F> Coordinator<S, F> {
    /// Check conflicts in the original frame before evaluating RETURNING. The
    /// caller holds the same state guard from row selection through installation.
    /// Neither a failed preview nor a failed storage call publishes marks or WAL.
    pub fn delete<T>(
        &self,
        state: &mut S,
        name: &QualifiedName,
        input: TableDelete<'_>,
        may_wait: bool,
        workers: usize,
        preview: impl FnOnce(&S) -> Result<T>,
    ) -> Result<T> {
        let storage = state.row_storage(name)?;
        let previous_len = storage.rows().len();
        let (rows, scanned) = match input {
            TableDelete::Point(ref row) => (std::slice::from_ref(row), previous_len),
            TableDelete::Take(rows) | TableDelete::Remove(rows) => (rows, previous_len),
            TableDelete::Replace { rows, scanned, .. } => (rows, scanned),
        };
        if rows.is_empty() && scanned == previous_len {
            return preview(state);
        }
        let marks = if self.transacting() || self.watched() {
            self.claim(
                state.catalog().table(name)?,
                storage,
                true,
                (rows, scanned),
                None,
                may_wait,
            )?
        } else {
            None
        };
        let result = preview(state)?;
        let (table, storage) = if matches!(input, TableDelete::Point(_)) {
            state.table_appending(name)?
        } else {
            state.table_mut(name)?
        };
        match input {
            TableDelete::Take(_) => storage.take_rows(rows)?,
            TableDelete::Point(_) | TableDelete::Remove(_) => storage.remove_rows(rows, workers)?,
            TableDelete::Replace { kept, .. } => storage.replace_all(kept, workers)?,
        }
        let change = if scanned == previous_len {
            Mutation::Delete { previous_len }
        } else {
            Mutation::Opaque
        };
        self.record_change(table.oid(), name, marks, rows, change);
        Ok(result)
    }

    fn record_rows<'a>(
        &self,
        meta: &brew_catalog::TableMeta,
        name: &QualifiedName,
        values: impl FnOnce() -> Cow<'a, [Vec<Value>]>,
    ) {
        let track = self.transacting();
        let log = self.journals(name);
        if !track && !log {
            return;
        }
        let rows = values();
        if log {
            self.stage_rows(name, meta.columns(), &rows);
        }
        if track {
            self.wrote(meta.oid(), |written, _| {
                written.appended_values(meta.columns(), rows.into_owned())
            });
        }
    }

    pub fn prepare_append<'a>(
        &'a self,
        state: &S,
        name: &'a QualifiedName,
        input: TableAppend<'a>,
    ) -> Result<PendingAppend<'a, S, F>> {
        match &input {
            TableAppend::Chunks(chunks) => self.refuse_keys_since(state, name, chunks)?,
            TableAppend::Rows(rows) if self.transacting() => {
                let refs = rows.iter().map(Vec::as_slice).collect::<Vec<_>>();
                self.refuse_row_keys_since(state, name, &refs)?;
            }
            TableAppend::Single(row) if self.transacting() => {
                self.refuse_row_keys_since(state, name, &[*row])?
            }
            _ => {}
        }
        Ok(PendingAppend { txn: self, name, input })
    }

    /// The enclosing statement already arranged for a checkpoint.
    pub fn opaque(&self, oid: i64) {
        self.wrote(oid, |written, _| written.opaque());
    }

    pub fn record_change(
        &self,
        oid: i64,
        name: &QualifiedName,
        marks: Option<Marks>,
        rows: &[u64],
        change: Mutation<'_>,
    ) {
        if let Some(marks) = marks {
            self.claimed(oid, marks);
        }
        self.wrote(oid, |written, base| match change {
            Mutation::Update { images, .. } => written.updated(rows, images),
            Mutation::Delete { previous_len } => written.deleted(rows, previous_len, base),
            Mutation::Opaque => written.opaque(),
        });
        if !name.catalog.eq_ignore_ascii_case(DEFAULT_CATALOG) {
            return;
        }
        let mut journal = self.journal();
        let Some(journal) = journal.as_mut().filter(|j| j.logs()) else { return };
        let record = match change {
            Mutation::Update { fields: Some(fields), images } => {
                journal.encode_update(&name.schema, &name.table, fields, rows, images)
            }
            Mutation::Update { fields: None, .. } => return,
            Mutation::Delete { .. } => journal.encode_delete(&name.schema, &name.table, rows),
            Mutation::Opaque => None,
        };
        journal.stage(record);
    }
}
