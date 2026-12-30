//! Metastore-specific fencing identifiers and Head Log object-key formatting helpers.

use std::fmt;
use std::str::FromStr;

use brew_common::{BrewError, CommitNumber};

/// Monotonic fencing generation for write-unit and maintenance-unit leases.
///
/// Persisted in `head.lease` (and per-unit tables inside `TableState`) as the
/// sole safety fencing authority (Protocol Invariant I3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct LeaseGeneration(u64);

impl LeaseGeneration {
    /// Initial generation before any lease is acquired.
    pub const ZERO: Self = Self(0);
    /// Maximum representable lease generation.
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

impl fmt::Display for LeaseGeneration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for LeaseGeneration {
    type Err = BrewError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        s.parse::<u64>()
            .map(Self)
            .map_err(|e| BrewError::invalid_input(format!("invalid LeaseGeneration `{s}`: {e}")))
    }
}

/// Extension methods formatting [`CommitNumber`] for lexicographically ordered Head Log
/// object keys (`wal/<first_commit>`, `checkpoints/<commit>`).
pub trait CommitNumberExt {
    /// Formats the commit number as a 20-digit zero-padded decimal string.
    fn format_20_digits(self) -> String;
}

impl CommitNumberExt for CommitNumber {
    #[inline]
    fn format_20_digits(self) -> String {
        format!("{:020}", self.get())
    }
}
