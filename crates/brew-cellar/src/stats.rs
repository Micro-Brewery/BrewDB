//! DV-aware Cellar table file summary statistics owned by `brew-cellar`.

/// Cellar table-file summary statistics incorporating Deletion Vector exactness semantics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct CellarFileStats {
    /// Row count recorded for this committed file entry.
    pub row_count: u64,
    /// Optional logical uncompressed byte size.
    pub uncompressed_bytes: Option<u64>,
    /// Physical on-disk byte size of the file.
    pub on_disk_bytes: u64,
    /// `true` iff `row_count` reflects exact live rows (no unapplied DVs, Mem-tier rows, or approximations).
    pub exact: bool,
}
