//! Engine-wide metadata authority. System bindings and opaque managed records
//! can change in one transaction. Storage formats and table actions belong to
//! their owners. See docs/en/design/ledger-txn.md §1.3.

mod memory;
pub use memory::MemoryLedger;

use brew_common::{AttemptId, BrewError, BrewResult, DatabaseId};
use std::{collections::BTreeSet, num::NonZeroU64, pin::Pin};

brew_common::define_uuid_v7_id!(
    /// Stable identity of one record incarnation, independent of its value.
    RecordId, ordered = true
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
/// A read in a retained gap sees the last state at or before the bound.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Revision(pub NonZeroU64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Version {
    pub id: RecordId,
    pub revision: Revision,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    pub version: Version,
    pub value: Vec<u8>,
}

/// Read one page in a single namespace, in lexicographic byte order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanOptions {
    pub namespace: Namespace,
    /// Empty selects every key in this namespace.
    pub prefix: Vec<u8>,
    /// None selects the latest revision on the first page.
    pub at: Option<Revision>,
    /// Exclusive key bytes. Resume with the previous page's revision and prefix.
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
            && (self.at.is_none() || after.is_empty() || !after.starts_with(&self.prefix))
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

/// Preconditions always refer to the state before the entire batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WriteOp {
    /// Assert absence or an exact version without changing the referenced key.
    Check(Option<Version>),
    Create {
        id: RecordId,
        value: Vec<u8>,
    },
    Replace {
        expected: Version,
        value: Vec<u8>,
    },
    Delete(Version),
}

impl WriteOp {
    pub fn expected(&self) -> Option<Version> {
        match self {
            Self::Check(v) => *v,
            Self::Create { .. } => None,
            Self::Replace { expected, .. } | Self::Delete(expected) => Some(*expected),
        }
    }
}

/// A canonical batch binds the attempt to all conditions, identities and bytes.
/// Operation ordering has no effect on retries. Duplicate keys are ambiguous.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WriteBatch {
    attempt: AttemptId,
    ops: Vec<(Key, WriteOp)>,
}

impl WriteBatch {
    pub fn new(attempt: AttemptId, mut ops: Vec<(Key, WriteOp)>) -> BrewResult<Self> {
        if attempt.is_nil() || ops.iter().all(|(_, op)| matches!(op, WriteOp::Check(_))) {
            return Err(BrewError::invalid_input(
                "a commit requires an attempt ID and a mutation",
            ));
        }
        ops.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let mut created = BTreeSet::new();
        for (i, (key, op)) in ops.iter().enumerate() {
            key.validate()?;
            if i > 0 && ops[i - 1].0 == *key {
                return Err(BrewError::invalid_input("duplicate metadata key"));
            }
            if let WriteOp::Create { id, .. } = op
                && (id.is_nil() || !created.insert(*id))
            {
                return Err(BrewError::invalid_input(
                    "invalid or duplicate creation identity",
                ));
            }
            if op.expected().is_some_and(|v| v.id.is_nil()) {
                return Err(BrewError::invalid_input("invalid expected identity"));
            }
        }
        Ok(Self { attempt, ops })
    }
    pub fn attempt(&self) -> AttemptId {
        self.attempt
    }
    pub fn ops(&self) -> &[(Key, WriteOp)] {
        &self.ops
    }
}

/// Both outcomes are terminal for the original attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
    Committed(Revision),
    Conflict,
}

/// Executor-independent, movable result of one dynamically dispatched Ledger operation.
pub type LedgerFuture<'a, T> = Pin<Box<dyn Future<Output = BrewResult<T>> + Send + 'a>>;

/// Serialize validation and publish the decision and mutations atomically.
/// Reusing an attempt ID with a different batch is invalid.
///
/// Persistent backends must make both decision and mutations durable before
/// acknowledgement. An I/O error can leave the outcome unknown.
/// [`MemoryLedger`] guarantees visibility and idempotency only for the lifetime
/// of that instance. It cannot recover decisions after restart.
/// All operations are lazy. Dropping an unpolled write has no effect.
/// Once polled, cancellation, timeout or a lost reply may leave the outcome
/// unknown. Keep the original batch, attempt ID and file references. Consult
/// [`Ledger::decision`] and retry only the identical batch with the same ID.
pub trait Ledger: Send + Sync {
    /// Latest committed revision across namespaces. None until the first success.
    fn revision(&self) -> LedgerFuture<'_, Option<Revision>>;
    /// Validate the key and reject future revisions.
    /// Read the latest value or the last value visible at the supplied revision.
    /// Missing and deleted bindings return None. Unavailable history is an error.
    fn get<'a>(&'a self, key: &'a Key, at: Option<Revision>) -> LedgerFuture<'a, Option<Record>>;
    /// Validate the options and return up to limit visible entries. Reject
    /// future or unavailable revisions. Resume at the returned revision using
    /// next_after and the same namespace and prefix. Scans add no range checks
    /// to a later commit. Writers guarding membership must version it explicitly.
    fn scan<'a>(&'a self, options: &'a ScanOptions) -> LedgerFuture<'a, ScanResult>;
    fn write<'a>(&'a self, batch: &'a WriteBatch) -> LedgerFuture<'a, Decision>;
    /// None means unresolved. Never infer rollback or release referenced files.
    fn decision(&self, attempt: AttemptId) -> LedgerFuture<'_, Option<Decision>>;
}
