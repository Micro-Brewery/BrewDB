//! Shared cross-layer contracts for BrewDB (Layer 0).
//!
//! `brew-common` sits at the bottom of the 5-layer workspace DAG with zero
//! external dependencies. It freezes the shared semantic vocabulary used across
//! storage, execution, catalog, planner, and wire protocols:
//!
//! - [`id`]: 15 strongly-typed stable IDs (UUIDv7 entity IDs, dual numbering
//!   `CommitNumber` vs `SequenceNumber`, `LeaseGeneration`, `FileSeq`,
//!   `ColumnId`, and composite `BlockId`).
//! - [`types`]: Canonical [`LogicalType`] definitions and implicit coercion rules.
//! - [`error`]: Unified [`BrewError`] / [`ErrorKind`] with deterministic
//!   PostgreSQL `SQLSTATE` and BrewTap V1 error-code mappings.
//! - [`buffer_pin`]: Zero-copy read-only cache pin trait [`RawBufferPin`]
//!   decoupling `brew-vector` from `brew-runtime`.
//! - [`read_view`]: Per-table [`TableReadView`], [`ReadView`], [`ViewLag`],
//!   and [`Visibility`] primitives aligned with Cellar `S`/`G`/`T` semantics.
//! - [`mod@format`]: Unified [`FileFormat`], [`StorageOwnership`], [`FileSource`],
//!   and [`FileBasicStats`] metadata.
//! - [`config`]: Configuration primitives ([`StorageLocation`], [`ByteSize`],
//!   [`Ratio`], [`MemoryWatermarks`], [`ConfigScope`]).

pub mod buffer_pin;
pub mod config;
pub mod error;
pub mod format;
pub mod id;
pub mod read_view;
pub mod types;

pub use buffer_pin::{AlignedBytesPin, ArcBytesPin, RawBufferPin};
pub use config::{
    ByteSize, ConfigScope, MemoryWatermarks, Ratio, StorageLocation, validate_vector_chunk_size,
};
pub use error::{BrewError, BrewResult, ErrorKind, ErrorMetadata, ErrorStage};
pub use format::{FileBasicStats, FileFormat, FileSource, StorageOwnership};
pub use id::{
    AttemptId, BlockId, ColumnId, CommitNumber, DatabaseId, FileId, FileSeq, LeaseGeneration,
    QueryId, SchemaId, SequenceNumber, TableId, TxnId, UserId, WriteId,
};
pub use read_view::{
    DEFAULT_HEAD_CONFIRM_TIMEOUT, DEFAULT_RETENTION_WINDOW, DEFAULT_VIEW_LAG, DeleteKind, ReadView,
    TableReadView, ViewLag, Visibility,
};
pub use types::{LogicalType, MAX_DECIMAL128_PRECISION, StructField, TimeUnit};
