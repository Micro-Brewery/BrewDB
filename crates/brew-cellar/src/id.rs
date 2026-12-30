//! Cellar-local storage identifiers (`WriteId` and `FileSeq`).

use std::fmt;
use std::str::FromStr;

use brew_common::{BrewError, define_uuid_v7_id};

define_uuid_v7_id!(
    /// Globally unique write batch identifier naming terminal `.vortex` keys (UUIDv7).
    WriteId,
    ordered = true
);

/// Compact per-table file sequence number assigned when a file enters committed `TableState`.
///
/// Used by 4 KiB PK LSM-SST locators `(FileSeq, RowIdx, seq)` and `FileSeq <-> relative_path` maps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct FileSeq(u64);

impl FileSeq {
    /// Zero sentinel file sequence.
    pub const ZERO: Self = Self(0);
    /// Maximum representable file sequence.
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

impl fmt::Display for FileSeq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for FileSeq {
    type Err = BrewError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        s.parse::<u64>()
            .map(Self)
            .map_err(|e| BrewError::invalid_input(format!("invalid FileSeq `{s}`: {e}")))
    }
}
