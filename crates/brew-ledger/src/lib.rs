//! Engine-wide metadata authority. System bindings and opaque managed records
//! can change in one transaction. Storage formats and table actions belong to
//! their owners. See docs/en/design/ledger-txn.md §1.3.

mod memory;
pub mod metrics;
pub use memory::MemoryLedger;

use brew_common::{BrewError, BrewResult, DatabaseId};
use std::{num::NonZeroU64, pin::Pin};

brew_common::define_uuid_v7_id!(
    /// Stable identity of one Ledger transaction. Reuse only with the same
    /// intent when recovering a lost acknowledgement. Revisions order writes.
    TxnId,
    ordered = false
);

/// Storage scope, independent of the types of metadata stored in it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Namespace {
    System,
    Database(DatabaseId),
}

impl Namespace {
    fn validate(self) -> BrewResult<()> {
        if matches!(self, Self::Database(id) if id.is_nil()) {
            return Err(BrewError::invalid_input("nil database ID"));
        }
        Ok(())
    }
}

/// Callers own the encoding of nonempty keys and their values.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Key {
    pub namespace: Namespace,
    pub key: Vec<u8>,
}

impl Key {
    /// Shared validation for point reads and commit conditions.
    pub fn validate(&self) -> BrewResult<()> {
        self.namespace.validate()?;
        if self.key.is_empty() {
            return Err(BrewError::invalid_input("empty metadata key"));
        }
        Ok(())
    }
}

/// Ledger publication order, unrelated to table commit and row sequences.
/// Successful writes strictly increase this value. Gaps are allowed.
/// A persistent ledger must not reuse revisions across restarts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Revision(pub NonZeroU64);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    /// None only for a transaction's unpublished create or replacement.
    pub revision: Option<Revision>,
    pub value: Vec<u8>,
}

/// Read one page in a single namespace, in lexicographic byte order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanOptions {
    pub namespace: Namespace,
    /// Empty selects every key in this namespace.
    pub prefix: Vec<u8>,
    /// Exclusive key bytes. Resume on the same snapshot or transaction.
    pub after: Option<Vec<u8>>,
    pub limit: usize,
}

impl ScanOptions {
    pub fn validate(&self) -> BrewResult<()> {
        self.namespace.validate()?;
        if self.limit == 0 {
            return Err(BrewError::invalid_input("zero scan limit"));
        }
        if let Some(after) = &self.after
            && (after.is_empty() || !after.starts_with(&self.prefix))
        {
            return Err(BrewError::invalid_input("invalid scan continuation"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanResult {
    /// Revision observed atomically with this page. None only before the first commit.
    pub revision: Option<Revision>,
    pub entries: Vec<(Key, Record)>,
    /// Last returned key bytes only if another visible record matches.
    pub next_after: Option<Vec<u8>>,
}

/// Preconditions always refer to the state before the transaction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WriteOp {
    /// Assert absence or an exact version without changing the referenced key.
    Check(Option<Revision>),
    /// None requires absence. Some requires the exact current revision.
    Put {
        expected: Option<Revision>,
        value: Vec<u8>,
    },
    Delete(Revision),
}

impl WriteOp {
    fn expected(&self) -> Option<Revision> {
        match self {
            Self::Check(v) | Self::Put { expected: v, .. } => *v,
            Self::Delete(expected) => Some(*expected),
        }
    }
}

/// Both outcomes are terminal for the original transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
    Committed(Revision),
    Conflict,
}

/// Executor-independent, movable result of one dynamically dispatched Ledger operation.
pub type LedgerFuture<'a, T> = Pin<Box<dyn Future<Output = BrewResult<T>> + Send + 'a>>;

/// Shared by live reads, fixed snapshots and transactions.
pub trait LedgerRead: Send + Sync {
    /// Missing and deleted keys return None.
    fn get<'a>(&'a self, key: &'a Key) -> LedgerFuture<'a, Option<Record>>;
    /// For pagination use the same snapshot or transaction from page one.
    /// Live scans reject continuations. Transactions track the entire prefix.
    fn scan<'a>(&'a self, options: &'a ScanOptions) -> LedgerFuture<'a, ScanResult>;
}

/// A short optimistic transaction. Reads observe the initial snapshot plus staged changes.
/// Dropping without submitting a commit discards the changes.
pub trait LedgerTransaction: LedgerRead {
    /// Fixed snapshot bound, even when the ledger was initially empty.
    fn revision(&self) -> Option<Revision>;
    /// Stage one condition or mutation per key. Conditions refer to the original
    /// state and are evaluated at commit. Any staging error prevents commit.
    fn apply(&mut self, key: Key, op: WriteOp) -> BrewResult<()>;
    /// Requires a mutation. Atomically check conditions and reject changes
    /// since begin to any read or written key or scanned prefix, including phantoms.
    /// Dropping before first poll has no effect. After polling, cancellation,
    /// timeout or a lost reply may leave the outcome unknown. Keep file references
    /// and resolve the original transaction before retrying the same operations.
    fn commit(self: Box<Self>) -> LedgerFuture<'static, Decision>;
    /// Discard all staged operations without recording a decision.
    fn rollback(self: Box<Self>) -> LedgerFuture<'static, ()>;
}

/// Persistent backends must durably publish mutations and decision together
/// before acknowledgement. MemoryLedger provides instance-lifetime visibility only.
pub trait Ledger: LedgerRead {
    fn revision(&self) -> LedgerFuture<'_, Option<Revision>>;
    /// Pin the current view for its handle lifetime.
    fn snapshot(&self) -> LedgerFuture<'_, Box<dyn LedgerRead>>;
    /// A retry must match the original keys, conditions, payloads and read
    /// dependencies. Reuse with a different operation set is invalid.
    fn begin(&self, txn_id: TxnId) -> LedgerFuture<'_, Box<dyn LedgerTransaction>>;
    /// None means unresolved. Never infer rollback or release referenced files.
    fn decision(&self, txn_id: TxnId) -> LedgerFuture<'_, Option<Decision>>;
}
