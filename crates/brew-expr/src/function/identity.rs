//! Shared identity for expression functions and table functions.

use std::sync::atomic::{AtomicU64, Ordering};

use brew_common::{Error, Result};

/// Process-unique implementation identity, independent of SQL spelling and registry version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FunctionId(u64);

impl FunctionId {
    /// Allocate a unique identity across all function families.
    ///
    /// # Errors
    /// Returns an error on counter exhaustion.
    pub fn allocate() -> Result<Self> {
        static NEXT_ID: AtomicU64 = AtomicU64::new(1);
        NEXT_ID
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map(Self)
            .map_err(|_| Error::internal("function identities exhausted"))
    }

    /// Arena-local execution key. This is an identity token, never an SQL name lookup.
    #[must_use]
    pub fn execution_key(self) -> String {
        format!("__brew_registered_{}", self.0)
    }
}
