//! Engine-wide metadata authority. System bindings and opaque managed records
//! can change in one transaction. Storage formats and table actions belong to
//! their owners. See docs/en/design/metastore-txn.md §1.3.

use brew_common::{AttemptId, BrewError, BrewResult, DatabaseId};
use std::{collections::BTreeSet, num::NonZeroU64};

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

/// Metastore publication order, unrelated to table commit and row sequences.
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
pub struct ScanRequest {
    pub namespace: Namespace,
    /// Empty selects every key in this namespace.
    pub prefix: Vec<u8>,
    /// None selects the latest revision on the first page.
    pub at: Option<Revision>,
    /// Exclusive key bytes. Resume with the previous page's revision and prefix.
    pub after: Option<Vec<u8>>,
    pub limit: usize,
}

impl ScanRequest {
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
pub enum Change {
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

impl Change {
    pub fn expected(&self) -> Option<Version> {
        match self {
            Self::Check(v) => *v,
            Self::Create { .. } => None,
            Self::Replace { expected, .. } | Self::Delete(expected) => Some(*expected),
        }
    }
}

/// A canonical request binds the attempt to all conditions, identities and bytes.
/// Request ordering has no effect on retries. Duplicate keys are ambiguous.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitRequest {
    attempt: AttemptId,
    changes: Vec<(Key, Change)>,
}

impl CommitRequest {
    pub fn new(attempt: AttemptId, mut changes: Vec<(Key, Change)>) -> BrewResult<Self> {
        if attempt.is_nil() || changes.iter().all(|(_, op)| matches!(op, Change::Check(_))) {
            return Err(BrewError::invalid_input(
                "a commit requires an attempt ID and a mutation",
            ));
        }
        changes.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let mut created = BTreeSet::new();
        for (i, (key, op)) in changes.iter().enumerate() {
            key.validate()?;
            if i > 0 && changes[i - 1].0 == *key {
                return Err(BrewError::invalid_input("duplicate metadata key"));
            }
            if let Change::Create { id, .. } = op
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
        Ok(Self { attempt, changes })
    }
    pub fn attempt(&self) -> AttemptId {
        self.attempt
    }
    pub fn changes(&self) -> &[(Key, Change)] {
        &self.changes
    }
}

/// Both outcomes are terminal and recoverable for the original attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
    Committed(Revision),
    Conflict,
}

/// Implementations serialize validation and publication, and acknowledge only
/// after the decision and all changes are durable. Reuse with a different
/// request is invalid. An I/O error can leave the outcome unknown.
pub trait Metastore: Send + Sync {
    /// Latest committed revision across namespaces. None until the first success.
    fn revision(&self) -> BrewResult<Option<Revision>>;
    /// Validate the key and reject future revisions.
    /// Read the latest value or the last value visible at the supplied revision.
    /// Missing and deleted bindings return None. Unavailable history is an error.
    fn read(&self, key: &Key, at: Option<Revision>) -> BrewResult<Option<Record>>;
    /// Validate the request and return up to limit visible entries. Reject
    /// future or unavailable revisions. Resume at the returned revision using
    /// next_after and the same namespace and prefix. Scans add no range checks
    /// to a later commit. Writers guarding membership must version it explicitly.
    fn scan(&self, request: &ScanRequest) -> BrewResult<ScanResult>;
    fn commit(&self, request: &CommitRequest) -> BrewResult<Decision>;
    /// None means unresolved. Never infer rollback or release referenced files.
    fn decision(&self, attempt: AttemptId) -> BrewResult<Option<Decision>>;
}
