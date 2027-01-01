//! Object-native Cellar table storage engine (Layer 2).
//!
//! Independent of SQL parsing, planning, catalog, and heavy external format crates.

mod data_file;
mod manifest;
mod table_metadata;

pub use data_file::{DataFile, FileSeq, FileSeqRange, GenerationId};
pub use manifest::ManifestRoot;
pub use table_metadata::{
    Column, PartitionField, PartitionSpec, PartitionTransform, SortField, SortOrder, TableFeatures,
    TableMetadata, TableMetadataParts, TableSchema, TtlSpec,
};
