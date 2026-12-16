use crate::{State, writes::Written};
use std::collections::HashMap;

/// A transaction `BEGIN` opened and nothing has closed yet.
#[derive(Debug)]
pub(crate) struct Open<S> {
    /// Whether a statement failed inside it, after which only `COMMIT` and `ROLLBACK` run and both
    /// of them roll back, which is what the pin does.
    pub(crate) aborted: bool,
    /// Whether it was begun `READ ONLY`.
    pub(crate) read_only: bool,
    /// What it took when it first touched the database, and what it has written since.
    pub(crate) snapshot: Option<Snapshot<S>>,
}

impl<S> Open<S> {
    pub(crate) fn new(read_only: bool) -> Self {
        Self { aborted: false, read_only, snapshot: None }
    }
}

/// The part of a transaction that exists once it has touched the database.
#[derive(Debug)]
pub(crate) struct Snapshot<S> {
    /// Its number in the registry.
    pub(crate) id: u64,
    /// The committed database state as it was when the transaction took its copy.
    pub(crate) base: S,
    /// The last revision handed out when it did, so a change committed afterwards can be told from
    /// one committed before.
    pub(crate) at: u64,
    /// What it did to each table it wrote rows of, by oid.
    pub(crate) written: HashMap<i64, Written>,
    /// Whether the commit found the rows it changed under new numbers, so the row numbers in the
    /// records it staged for the log name other rows, see the commit merge.
    pub(crate) renumbered: bool,
}

impl<S: State> Snapshot<S> {
    /// What the transaction wrote to the table `oid`, and how many rows the table had in the
    /// snapshot, none for a table the transaction created.
    pub(crate) fn written(&mut self, oid: i64) -> (&mut Written, u64) {
        let base = self.base.row_storage_by_oid(oid).map_or(0, |rs| rs.rows().len() as u64);
        (self.written.entry(oid).or_default(), base)
    }

    /// The frame and the row count of the table `oid` in the snapshot, if it was there.
    pub(crate) fn before(&self, oid: i64) -> Option<(u64, u64)> {
        self.base.row_storage_by_oid(oid).map(|rs| (rs.frame(), rs.rows().len() as u64))
    }
}
