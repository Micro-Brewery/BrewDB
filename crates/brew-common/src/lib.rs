//! Shared cross-layer contracts and modular configuration framework for BrewDB (Layer 0).
//!
//! `brew-common` sits at the bottom of the 5-layer workspace DAG with **zero
//! external dependencies** (pure `std`). It follows the LCA (Lowest Common
//! Ancestor) ownership principle: genuinely cross-layer primitives and frameworks
//! live here, while specialized types whose consumers share a higher-layer
//! ancestor live in that LCA crate.
//!
//! - [`id`]: 10 cross-layer strongly-typed stable IDs (lock-free UUIDv7 entity IDs,
//!   `ColumnId`, and strictly isolated dual numbering `CommitNumber` vs `SequenceNumber`).
//! - [`types`]: Canonical [`LogicalType`] definitions and lossless implicit coercion rules.
//! - [`schema`]: Pure logical [`Field`] and [`Schema`] metadata (no mandatory `ColumnId`,
//!   permits duplicate/derived column names; separated from hot-path `brew-vector::Chunk`).
//! - [`error`](mod@error): Unified [`BrewError`] / [`ErrorKind`] (unified `Fenced`) with deterministic
//!   PostgreSQL `SQLSTATE` / BrewTap V1 error-code mappings and preserved `source()` chains.
//! - [`current_thread`]: Value-only synchronous execution identity.
//! - [`logging`]: Process diagnostics, automatic task attribution and bounded asynchronous output.
//! - [`metrics`]: Shared metric handles, descriptors and snapshot collection.
//! - [`config`]: Modular dotted configuration framework (`config_namespace!`,
//!   [`ConfigField`], [`ConfigExtension`], [`Extensions`], [`ConfigOptions`],
//!   6-level [`ConfigSource`] precedence, atomic validation, 4-layer runtime snapshots,
//!   [`TableConfigOverrides`], and canonical [`StorageLocation`], [`ByteSize`], [`Ratio`]).

pub mod config;
pub mod current_thread;
pub mod error;
pub mod id;
pub mod logging;
pub mod metrics;
pub mod schema;
pub mod types;

pub use config::{
    ByteSize, ConfigEntry, ConfigExtension, ConfigExtensionDyn, ConfigField, ConfigMutability,
    ConfigOptions, ConfigSource, ConfigStore, CrossValidatorFn, ENV_VAR_PREFIX, Extensions,
    QueryConfig, Ratio, SessionConfigOverrides, StorageLocation, TableConfigOverrides,
    dotted_key_to_env_var, env_var_to_dotted_key,
};
pub use error::{BrewError, BrewResult, ErrorKind, ErrorMetadata, ErrorStage, is_valid_sqlstate};
pub use id::{
    AttemptId, ColumnId, CommitNumber, DatabaseId, QueryId, SchemaId, SequenceNumber, TableId,
    TxnId, UserId,
};
pub use metrics::{
    Counter, Gauge, Histogram, HistogramSnapshot, MetricDescriptor, MetricKind, MetricSample,
    MetricUnit, MetricValue, MetricsRegistry, MetricsSnapshot,
};
pub use schema::{Field, Schema};
pub use types::{LogicalType, MAX_DECIMAL128_PRECISION, StructField, TimeUnit};
