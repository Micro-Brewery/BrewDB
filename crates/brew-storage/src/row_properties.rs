use crate::rows::Rows;

use crate::MemoryTable;
use crate::persisted::ColumnarSnapshot;
use brew_common::stat::Provenance;
use std::sync::Arc;

impl Rows {
    /// Rows built from local chunks before their first checkpoint.
    #[must_use]
    pub fn from_memory(rows: MemoryTable) -> Self {
        Self::Memory(rows)
    }

    /// The source of a count returned by [`Self::distinct_values`]. A snapshot
    /// with edits has no whole-table count to report.
    #[must_use]
    pub fn distinct_provenance(&self) -> Option<Provenance> {
        match self {
            Self::Memory(_) => Some(Provenance::Sketch),
            Self::Cask(_) => Some(Provenance::Dictionary),
            Self::Grown(..) | Self::Masked(..) => None,
        }
    }

    /// Rows added after a snapshot, including a zero-length tail after edits.
    /// An unmodified snapshot and a table without a snapshot have no delta.
    #[must_use]
    pub fn appended_rows(&self) -> Option<usize> {
        match self {
            Self::Grown(_, tail) | Self::Masked(_, _, tail) => Some(tail.len()),
            Self::Cask(_) | Self::Memory(_) => None,
        }
    }

    /// The file backing a completed checkpoint. The file can record deleted
    /// rows, so callers requiring an unmodified table must use [`Self::stored`].
    #[must_use]
    pub fn checkpoint_snapshot(&self) -> Option<&Arc<dyn ColumnarSnapshot>> {
        match self {
            Self::Cask(reader) | Self::Masked(reader, ..) => Some(reader),
            Self::Memory(_) | Self::Grown(..) => None,
        }
    }

    /// Bytes kept from the current file when a checkpoint carries a table
    /// forward or extends it. The directory survives in full. Deleted rows
    /// discount the share of data and index bytes that is still live.
    #[must_use]
    pub fn retained_bytes(&self, extending: bool) -> u64 {
        let reader = match self {
            Self::Cask(reader) => reader,
            Self::Masked(reader, _, tail) if tail.is_empty() || extending => reader,
            Self::Grown(reader, _) if extending => reader,
            _ => return 0,
        };
        let (mut held, directory) = reader.storage_footprint();
        if let Some(gone) = self.gone() {
            let rows = reader.row_count().max(1) as u128;
            let left = rows.saturating_sub(gone.total() as u128);
            held = u64::try_from(u128::from(held) * left / rows).unwrap_or(held);
        }
        held.saturating_add(directory)
    }
}
