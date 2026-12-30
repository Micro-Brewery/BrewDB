//! Physical Vortex file statistics owned by `brew-vortex`.
//!
//! Strictly represents physical file metrics without Cellar Deletion Vector `exact` semantics.

/// Physical summary statistics read from or written to a `.vortex` file footer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct VortexFileStats {
    /// Total physical rows encoded in the `.vortex` file (prior to any table-level DVs).
    pub row_count: u64,
    /// Optional total logical uncompressed byte size across columns.
    pub uncompressed_bytes: Option<u64>,
    /// Physical on-disk byte size of the `.vortex` file.
    pub on_disk_bytes: u64,
}
