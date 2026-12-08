//! Database instance ownership, sessions and engine coordination.
//!
//! Database owns one resource set; session owns each connection's mutable state.
//! Transitional services retain direct calls until their listed follow-up task replaces them.
#![forbid(unsafe_code)]

mod adapters;
mod config;
mod connection;
mod database;
mod dialects;
mod embedding;
mod export;
mod foreign;
mod functions;
mod journal;
mod mirror;
mod ordered;
mod prepared;
mod query;
mod recluster;
mod result;
mod serial;
mod session;
mod settings;
mod statements;
mod stream;
#[doc(hidden)]
pub mod syntax;
mod txn;
mod upsert;

pub use adapters::compiled_host::compiled_host;
pub use brew_exec_compiled::Switches;

/// Registers the process-wide default SQL dialect, external format inspector, and persisted
/// database store once so core planner, executor, and engine subsystems remain decoupled from
/// concrete dialect, format, and storage crates.
pub fn ensure_runtime_registered() {
    static REGISTERED: std::sync::Once = std::sync::Once::new();
    REGISTERED.call_once(|| {
        brew_parser::dialect::register_default_dialect(std::sync::Arc::new(
            brew_parser_duckdb::DuckDbDialect::new(),
        ));
        brew_storage::format::register_default_format_inspector(std::sync::Arc::new(
            brew_formats::DefaultFormatInspector,
        ));
        brew_storage::persisted::register_default_persisted_store(std::sync::Arc::new(
            brew_storage_native::NativePersistedStore::new(),
        ));
    });
}

/// Returns the engine's registered [`brew_storage::persisted::PersistedDatabaseStore`].
pub(crate) fn persisted_store() -> std::sync::Arc<dyn brew_storage::persisted::PersistedDatabaseStore> {
    ensure_runtime_registered();
    brew_storage::persisted::default_persisted_store()
        .expect("ensure_runtime_registered registers the default PersistedDatabaseStore")
}
pub use brew_common::{Cancel, Error, Result};
pub use config::{Config, parse_size};
pub use connection::{Connection, LoadTarget, Transaction};
pub use database::Database;
pub use prepared::{Description, Prepared};
pub use result::{Notice, QueryResult};
pub use statements::{Statement, is_complete, statements};
pub use stream::{RowSink, streaming};
/// Every logical optimizer pass in execution order.
#[must_use]
pub fn optimizers() -> Vec<&'static str> {
    brew_logical_planner::optimizer::PASSES.iter().map(|pass| pass.name()).collect()
}

/// SQL statement generator re-exported for embedding harnesses.
pub mod generate {
    pub use brew_parser_duckdb::generate::{Catalog, Generator, Table};
}

/// Native file section inspection/stripping helpers re-exported for embedding tools.
pub mod native {
    pub use brew_storage_native::section::{GRAPH_KINDS, LINK_COUNTS, STATISTICS_KINDS};
    pub use brew_storage_native::strip_sections;
}

/// Types returned by the compatibility Arrow adapter.
pub mod arrow {
    pub use brew_formats::arrow::{Array, DataType, Field, RecordBatch, Schema, TimeUnit};
}
/// Engine measurements.
pub mod metrics {
    pub use brew_common::metrics::{Document, Operator, Pipeline};
}
