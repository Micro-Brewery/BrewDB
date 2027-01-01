//! Object-native Cellar table storage engine (Layer 2).
//!
//! Independent of SQL parsing, planning, catalog, and heavy external format crates.

mod catalog;
mod commit;
mod data_file;
mod manifest;
mod snapshot;
mod table;
mod table_metadata;
mod table_state;

pub use catalog::{CatalogFuture, CellarCatalog, NamespaceIdent, TableIdent};
pub use commit::{Action, Commit};
pub use data_file::{DataFile, FileSeq, FileSeqRange, GenerationId};
pub use manifest::ManifestRoot;
pub use snapshot::{CommitPinGuard, Snapshot, SnapshotSet};
pub use table::Table;
pub use table_metadata::{
    Column, PartitionField, PartitionSpec, PartitionTransform, SortField, SortOrder, TableFeatures,
    TableMetadata, TableMetadataParts, TableSchema, TtlSpec,
};
pub use table_state::TableState;
