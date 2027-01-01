//! Logical table changes shared by managed and standalone catalogs.
use crate::{DataFile, FileSeq, TableMetadata};
use brew_common::{AttemptId, CommitNumber, SequenceNumber, TableId};
use std::sync::Arc;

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
/// resolution of uncertain attempts. Replay consumes only logical fields.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Commit {
    pub table_id: TableId,
    pub number: CommitNumber,
    pub attempt_id: AttemptId,
    /// Absolute table high-water mark after this commit.
    pub seq_high_water: SequenceNumber,
    pub actions: Vec<Action>,
}
