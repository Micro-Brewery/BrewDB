//! Object-native Cellar table storage engine (Layer 2).
//!
//! Independent of SQL parsing, planning, catalog, and heavy external format crates.

mod catalog;
mod commit;
mod data_file;
mod encoding;
mod manifest;
mod manifest_leaf;
pub use manifest_leaf::DataFileRef;
mod snapshot;
mod table;
mod table_metadata;
mod table_state;

pub use catalog::{CatalogFuture, CellarCatalog, NamespaceIdent, TableIdent};
pub use commit::{Action, Commit, CommitNumber, CommitStatus, SequenceNumber, TxnId};
pub use data_file::{DataFile, FileSeq, FileSeqRange, GenerationId};
pub use encoding::{Checkpoint, LeafRef};
pub use manifest::{EncodedManifest, LeafId, ManifestRoot};
pub use snapshot::{CommitPinGuard, Snapshot, SnapshotSet};
pub use table::Table;
pub use table_metadata::{
    Column, ColumnId, PartitionField, PartitionSpec, PartitionTransform, SortField, SortOrder,
    TableFeatures, TableId, TableMetadata, TableMetadataParts, TableSchema, TtlSpec,
};
pub use table_state::TableState;
