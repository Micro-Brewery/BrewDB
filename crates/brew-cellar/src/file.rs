//! Table-relative metadata of immutable data files.
use crate::TableMetadata;
use brew_common::{BrewError, BrewResult, SequenceNumber};
use std::num::NonZeroU64;

/// Compact table-local file number used by row locators.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[repr(transparent)]
pub struct FileSeq(pub NonZeroU64);

/// Identity of a physical generation of files, independent of commit order.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[repr(transparent)]
pub struct GenerationId(pub NonZeroU64);

/// Description of one immutable file. Its table is implicit in the enclosing metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileEntry {
    pub file_seq: FileSeq,
    pub generation_id: GenerationId,
    pub path: String,
    pub row_count: u64,
    pub byte_size: u64,
    pub min_seq: SequenceNumber,
    pub max_seq: SequenceNumber,
    pub schema_id: u32,
    pub partition_spec_id: u32,
    pub sort_order_id: u32,
    /// In partition field order. None denotes SQL NULL, distinct from empty bytes.
    /// Scalar encodings belong to the partition writer, so this layer only
    /// checks the shape and nullability of these opaque tags.
    pub partition: Vec<Option<Vec<u8>>>,
}

impl FileEntry {
    /// Resolve the exact definitions used at write time, even after evolution.
    pub fn validate(&self, metadata: &TableMetadata) -> BrewResult<()> {
        // Match the relative key grammar of brew-filesystem on every host.
        if self.path.contains(['\\', '\0', ':'])
            || self
                .path
                .split('/')
                .any(|part| matches!(part, "" | "." | ".." | ".brew-fs"))
        {
            return Err(BrewError::invalid_input("invalid table-relative file path"));
        }
        // Row locators address the last row by a zero-based u32 index.
        if self.row_count == 0 || self.row_count > u64::from(u32::MAX) + 1 || self.byte_size == 0 {
            return Err(BrewError::invalid_input(
                "invalid file row count or byte size",
            ));
        }
        if !self.min_seq.is_valid_row_seq() || self.min_seq > self.max_seq {
            return Err(BrewError::invalid_input("invalid file sequence range"));
        }
        let schema = metadata
            .schema(self.schema_id)
            .ok_or_else(|| BrewError::invalid_input("unknown file schema"))?;
        let spec = metadata
            .partition_spec(self.partition_spec_id)
            .ok_or_else(|| BrewError::invalid_input("unknown file partition spec"))?;
        let order = metadata
            .sort_order(self.sort_order_id)
            .ok_or_else(|| BrewError::invalid_input("unknown file sort order"))?;
        spec.validate(schema)?;
        order.validate(schema)?;
        if spec.fields.len() != self.partition.len() {
            return Err(BrewError::invalid_input(
                "partition tag count does not match spec",
            ));
        }
        for (field, tag) in spec.fields.iter().zip(&self.partition) {
            if tag.is_none()
                && schema
                    .column(field.source_id)
                    .is_some_and(|column| !column.field.nullable)
            {
                return Err(BrewError::invalid_input(
                    "null partition tag for non-null source",
                ));
            }
        }
        Ok(())
    }
}
