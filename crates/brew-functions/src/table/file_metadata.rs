//! SQL declarations for whole-file readers, globbing and Parquet metadata.

use crate::TableFunction;
use brew_storage::format::ParquetMetadataKind;

impl TableFunction {
    /// Readers that report file contents or metadata, including the bloom probe.
    pub fn metadata_readers() -> impl Iterator<Item = Self> {
        Self::ALL.iter().copied().filter(|f| f.file_metadata())
    }

    #[must_use]
    pub const fn file_metadata(self) -> bool {
        self.lists_files() || self.is_parquet_metadata() || matches!(self, Self::ParquetBloomProbe)
    }

    #[must_use]
    pub const fn parquet_metadata_kind(self) -> Option<ParquetMetadataKind> {
        match self {
            TableFunction::ParquetMetadata => Some(ParquetMetadataKind::Columns),
            TableFunction::ParquetSchema => Some(ParquetMetadataKind::Schema),
            TableFunction::ParquetKvMetadata => Some(ParquetMetadataKind::KeyValue),
            TableFunction::ParquetFileMetadata => Some(ParquetMetadataKind::File),
            TableFunction::ParquetFullMetadata => Some(ParquetMetadataKind::Full),
            _ => None,
        }
    }
}
