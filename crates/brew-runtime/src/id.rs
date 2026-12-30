//! Runtime physical file and block-cache identifiers (`FileId` and `BlockId`).

use std::fmt;

use brew_common::{DatabaseId, define_uuid_v7_id};

define_uuid_v7_id!(
    /// Globally unique immutable physical file/object identifier (UUIDv7).
    ///
    /// Used by `FileHandle` physical identity and [`BlockId`] cache keys.
    FileId,
    ordered = true
);

/// Globally unique shared block-cache key (aligned with `workspace.md` §4.1 and `runtime.md` §5.1).
///
/// Combines database identity, file identity, physical version tag (guarding against
/// path reuse), and intra-file block index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BlockId {
    pub database_id: DatabaseId,
    pub file_id: FileId,
    pub version_tag: u64,
    pub block_index: u32,
}

impl BlockId {
    #[inline]
    pub const fn new(
        database_id: DatabaseId,
        file_id: FileId,
        version_tag: u64,
        block_index: u32,
    ) -> Self {
        Self {
            database_id,
            file_id,
            version_tag,
            block_index,
        }
    }
}

impl fmt::Display for BlockId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}:{}:v{}#{}",
            self.database_id, self.file_id, self.version_tag, self.block_index
        )
    }
}
