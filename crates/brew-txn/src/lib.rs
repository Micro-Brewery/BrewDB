//! Transactions, one per connection.
//!
//! A transaction that has touched the database works on its own copy of the catalog, taken when it
//! first read or wrote anything, which is when the pin takes its snapshot too. A copy is cheap
//! because a table's rows are chunks that are shared rather than copied, and only the tables the
//! transaction writes get new ones. Its statements read and write that copy, so nothing it does is
//! seen by another connection until it commits, and nothing another connection commits is seen by
//! it at all.
//!
//! Two transactions that write the same row are told apart when the second one writes it, which is
//! when the pin tells them apart. Every transaction that has written a row it did not add says which
//! rows in the registry, numbered the way its snapshot numbers them, and a write of one of them
//! from anywhere else fails with the pin's conflict text. So does a write of a row somebody changed
//! and committed after the writer's snapshot, which is what keeps this snapshot isolation rather than
//! just locking.
//!
//! The commit puts the transaction's copy back into the committed catalog, in one of three ways.
//! When nothing was committed since the snapshot, the copy is the committed catalog from then on.
//! When other commits changed other tables, the tables this one wrote are put in and theirs are
//! kept. When they changed a table this one wrote too, what this one did to it is done again to the
//! committed table: its appends go on the end, and its updates and deletes land on the same rows, as
//! long as nothing committed since has moved any row to a new number. Anything else fails the commit.
//!
//! A write that meets a row another open transaction holds may wait for it to end rather than fail,
//! for as long as `lock_timeout` says, and the registry says when by wait-die, the rule
//! section 8.4 of the concurrency spec gives: a writer that holds nothing may wait for anyone, an
//! older transaction waits for a younger one, and anything else fails at once. Every wait then goes
//! from older to younger or from a writer nobody can be waiting on, so no cycle forms. When the
//! holder rolls back the write goes ahead, and when it commits the write meets a row committed
//! after its snapshot and fails the way it would have without waiting. Unless it is the first
//! statement of its transaction, which gives up the snapshot it took and runs again with a new one,
//! section 8.7: the client has seen nothing under the old one yet.
//!
//! This is the step before `engine-v4/08-concurrency.md`'s design, which keeps one copy of each row
//! with an undo chain and a lock word in it, and the conflicts it reports are the same ones.

#![forbid(unsafe_code)]

mod coordinator;
pub mod journal;
mod merge;
mod mutation;
mod registry;
mod serial;
mod snapshot;
mod writes;

pub use coordinator::{Access, Coordinator, Manager};
pub use mutation::{PendingAppend, TableAppend, TableDelete, TableUpdate};
pub use registry::Marks;
pub use serial::{ReadScope, ReadSet, ReadSetEntry, ReadStep};

use brew_catalog::{Catalog, QualifiedName, TableMeta};
use brew_common::Result;
use brew_storage::{RowStorage, RowStorageMut, engine::TableStorage};
use std::sync::Arc;

/// A copy-on-write catalog and its table handles. Clones isolate both metadata and rows.
/// The engine supplies the table operations so DDL and backend registration stay outside
/// the transaction protocol.
pub trait State: Clone {
    fn bare() -> Self;
    fn catalog(&self) -> &Catalog;
    fn row_storage_by_oid(&self, oid: i64) -> Option<&dyn RowStorage>;
    fn row_storage(&self, name: &QualifiedName) -> Result<&dyn RowStorage>;
    fn table_storage_arc_by_oid(&self, oid: i64) -> Option<Arc<dyn TableStorage>>;
    fn table_appending(
        &mut self,
        name: &QualifiedName,
    ) -> Result<(&mut TableMeta, &mut dyn RowStorageMut)>;
    fn table_mut(
        &mut self,
        name: &QualifiedName,
    ) -> Result<(&mut TableMeta, &mut dyn RowStorageMut)>;
    fn table_noting(
        &mut self,
        name: &QualifiedName,
    ) -> Result<(&mut TableMeta, &mut dyn RowStorageMut)>;
    fn replace_table(
        &mut self,
        name: &QualifiedName,
        meta: TableMeta,
        storage: Arc<dyn TableStorage>,
    ) -> Result<()>;
    fn install(&mut self, next: Self);
}

/// Where a connection is in a transaction block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transaction {
    /// No `BEGIN` is open. Each statement is its own transaction.
    Idle,
    /// A `BEGIN` is open.
    Open,
    /// A statement failed in the open transaction, and only `COMMIT` or `ROLLBACK` runs until it
    /// ends.
    Aborted,
}
