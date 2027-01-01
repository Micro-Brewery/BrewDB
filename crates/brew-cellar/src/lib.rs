//! Object-native Cellar table storage engine (Layer 2).
//!
//! Independent of SQL parsing, planning, catalog, and heavy external format crates.

mod file;
mod metadata;

pub use file::{FileEntry, FileSeq, GenerationId};
pub use metadata::{
    Column, PartitionField, PartitionSpec, PartitionTransform, SortField, SortOrder, TableFeatures,
    TableMetadata, TableMetadataParts, TableSchema, TtlSpec,
};
