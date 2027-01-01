//! Object-native Cellar table storage engine (Layer 2).
//!
//! Independent of SQL parsing, planning, catalog, and heavy external format crates.

#[cfg(test)]
mod btree;
mod data_file;
mod table_metadata;

pub use data_file::{DataFile, FileSeq, GenerationId};
pub use table_metadata::{
    Column, PartitionField, PartitionSpec, PartitionTransform, SortField, SortOrder, TableFeatures,
    TableMetadata, TableMetadataParts, TableSchema, TtlSpec,
};
