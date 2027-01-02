//! Logical table changes shared by managed and standalone catalogs.
use crate::{DataFile, FileSeq, TableId, TableMetadata};
use brew_common::BrewError;
use std::{fmt, str::FromStr, sync::Arc};

brew_common::define_uuid_v7_id!(
    /// Identity of a Cellar transaction, shared by all participating tables.
    /// Retries of the same intent retain this ID. Commit numbers order table versions.
    ///
    /// ```compile_fail
    /// use brew_cellar::TxnId;
    /// let _ = TxnId::new_v7() < TxnId::new_v7();
    /// ```
    TxnId,
    ordered = false
);

/// Catalog-wide outcome of one transaction, shared by all participating tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitStatus {
    /// All changes were published.
    Committed,
    /// Publication was definitively rejected. A fresh transaction is safe.
    Aborted,
    /// No final decision is known. Retain the original transaction and its files.
    Unknown,
}

/// Dense, strictly monotonic per-table commit number (`commit`).
///
/// Increments by exactly `+1` on every published commit. Strictly isolated from
/// [`SequenceNumber`] (`seq`): neither implicit conversion nor comparison between
/// `CommitNumber` and `SequenceNumber` is permitted.
///
/// ```compile_fail
/// use brew_cellar::{CommitNumber, SequenceNumber};
/// let c = CommitNumber::new(1);
/// let s = SequenceNumber::new(1);
/// let _ = c == s;
/// ```
///
/// ```compile_fail
/// use brew_cellar::{CommitNumber, SequenceNumber};
/// let c = CommitNumber::new(1);
/// let _s: SequenceNumber = c.into();
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct CommitNumber(u64);

impl CommitNumber {
    /// Initial commit number before any record is committed.
    pub const ZERO: Self = Self(0);
    /// Maximum representable commit number.
    pub const MAX: Self = Self(u64::MAX);

    #[inline]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    #[inline]
    pub const fn get(self) -> u64 {
        self.0
    }

    #[inline]
    pub const fn next_checked(self) -> Option<Self> {
        self.checked_add(1)
    }

    #[inline]
    pub const fn checked_add(self, rhs: u64) -> Option<Self> {
        match self.0.checked_add(rhs) {
            Some(v) => Some(Self(v)),
            None => None,
        }
    }

    #[inline]
    pub const fn checked_sub(self, rhs: u64) -> Option<Self> {
        match self.0.checked_sub(rhs) {
            Some(v) => Some(Self(v)),
            None => None,
        }
    }
}

impl fmt::Display for CommitNumber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for CommitNumber {
    type Err = BrewError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        s.parse::<u64>()
            .map(Self)
            .map_err(|e| BrewError::invalid_input(format!("invalid CommitNumber `{s}`: {e}")))
    }
}

/// Sparse, strictly monotonic per-table logical sequence number (`seq`).
///
/// Allocated during write buffering for row visibility, deletion vectors, and
/// compaction/bake cutoffs; background maintenance never allocates a new `seq`.
/// Valid committed data rows strictly satisfy `seq > 0` ([`Self::is_valid_row_seq`]);
/// an empty table has high-water mark `SequenceNumber::ZERO` (`0`).
/// Strictly isolated from [`CommitNumber`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct SequenceNumber(i64);

impl SequenceNumber {
    /// Zero sequence number (initial empty table high-water mark; NOT a valid data row `seq`).
    pub const ZERO: Self = Self(0);
    /// Minimum representable sequence number.
    pub const MIN: Self = Self(i64::MIN);
    /// Maximum representable sequence number.
    pub const MAX: Self = Self(i64::MAX);

    #[inline]
    pub const fn new(value: i64) -> Self {
        Self(value)
    }

    #[inline]
    pub const fn get(self) -> i64 {
        self.0
    }

    /// Returns `true` iff this sequence number is a valid positive row/delete sequence (`> 0`).
    #[inline]
    pub const fn is_valid_row_seq(self) -> bool {
        self.0 > 0
    }

    /// Returns `true` iff this sequence number is a valid snapshot high-water mark (`>= 0`).
    #[inline]
    pub const fn is_valid_high_water(self) -> bool {
        self.0 >= 0
    }

    #[inline]
    pub const fn next_checked(self) -> Option<Self> {
        self.checked_add(1)
    }

    #[inline]
    pub const fn checked_add(self, rhs: i64) -> Option<Self> {
        match self.0.checked_add(rhs) {
            Some(v) => Some(Self(v)),
            None => None,
        }
    }

    #[inline]
    pub const fn checked_sub(self, rhs: i64) -> Option<Self> {
        match self.0.checked_sub(rhs) {
            Some(v) => Some(Self(v)),
            None => None,
        }
    }
}

impl fmt::Display for SequenceNumber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for SequenceNumber {
    type Err = BrewError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        s.parse::<i64>()
            .map(Self)
            .map_err(|e| BrewError::invalid_input(format!("invalid SequenceNumber `{s}`: {e}")))
    }
}

/// One change in an atomic table commit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// At most once, before file actions. Applies to all new files.
    SetMetadata(Arc<TableMetadata>),
    /// Append files containing only newly sequenced rows.
    AddFiles(Vec<DataFile>),
    /// Logically delete whole files.
    RemoveFiles(Vec<FileSeq>),
    /// Rewrite live files without allocating row sequences. Each group
    /// preserves its own input sequence bounds. Cannot mix with logical writes.
    ReplaceFiles {
        removed: Vec<FileSeq>,
        added: Vec<DataFile>,
    },
}

/// One accepted table version. The catalog owns publication, fencing and
/// resolution of uncertain transactions. Replay consumes only logical fields.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Commit {
    pub table_id: TableId,
    pub number: CommitNumber,
    pub txn_id: TxnId,
    /// Absolute table high-water mark after this commit.
    pub seq_high_water: SequenceNumber,
    pub actions: Vec<Action>,
}
