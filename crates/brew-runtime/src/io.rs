//! Runtime file open purposes and shared block-cache routing policy.
//!
//! Replaces the old L0 `StorageOwnership::CellarManaged` reverse naming with
//! clean runtime-level concepts (`OpenPurpose` and `CachePolicy`, `runtime.md` §6.1–6.2).

/// Block-cache routing policy enforced by `BufferManager` and `IoManager`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CachePolicy {
    /// Route rereadable block reads through the shared S3-FIFO `BufferManager`.
    SharedCache,
    /// Strictly bypass the shared `BufferManager` and account under caller/query budgets.
    BypassCache,
}

impl CachePolicy {
    #[inline]
    pub const fn uses_shared_buffer_cache(self) -> bool {
        matches!(self, Self::SharedCache)
    }
}

/// Caller-declared purpose when opening a file through `brew_runtime::FileSystem`.
///
/// Determines both pre-flight capability checks and deterministic [`CachePolicy`] routing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OpenPurpose {
    /// Rereadable immutable block reads eligible for the shared S3-FIFO `BufferManager`.
    ReadOnlyBlock,
    /// Durable private writes (final data files, Head Log batches, Checkpoints) bypassing shared cache.
    PrivateDurableWrite,
    /// Ephemeral operator spill files under `QueryBudget`, bypassing shared cache.
    TempSpill,
    /// Unmanaged external raw file scans (`COPY FROM`, `read_parquet`, bare `.vortex`), bypassing shared cache.
    ExternalScan,
}

impl OpenPurpose {
    /// Deterministic shared-cache routing policy for this open purpose.
    #[inline]
    pub const fn cache_policy(self) -> CachePolicy {
        match self {
            Self::ReadOnlyBlock => CachePolicy::SharedCache,
            Self::PrivateDurableWrite | Self::TempSpill | Self::ExternalScan => {
                CachePolicy::BypassCache
            }
        }
    }

    #[inline]
    pub const fn uses_shared_buffer_cache(self) -> bool {
        self.cache_policy().uses_shared_buffer_cache()
    }
}
