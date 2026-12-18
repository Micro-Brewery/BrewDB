//! Database instance ownership, sessions, query execution, transactions, and persistence.
//!
//! Database owns one resource set; session owns each connection's mutable state.
#![forbid(unsafe_code)]

mod appender;
mod checkpoint;
mod command;
mod config;
mod connection;
mod database;
mod dialects;
mod embedding;
mod insert;
pub use appender::Appender;
mod execution;
mod export;
mod foreign;
mod functions;
pub use functions::builtin_functions;
mod mirror;
mod ordered;
mod persistence;
mod prepared;
mod query;
mod query_context;
mod recluster;
mod result;
mod runtime;
mod session;
mod settings;
mod state;
mod statements;
mod stream;
#[doc(hidden)]
pub mod syntax;
mod transaction;
mod upsert;

pub use brew_catalog::{
    CatalogEntry, CatalogHandle, CatalogManager, CatalogSnapshot, CatalogStore, EntryKind,
    IndexCatalogEntry, MacroCatalogEntry, SchemaEntry, SequenceCatalogEntry, TableCatalogEntry,
    ViewCatalogEntry,
};
pub use brew_exec_compiled::Switches;
pub use brew_exec_vectorized::VectorizedScanDriver;
pub use brew_physical_planner::scan_driver;
pub use execution::compile_plan;
#[doc(hidden)]
pub use state::DatabaseState;

/// Register the default SQL dialect. File functions are supplied by the embedding application.
pub fn ensure_runtime_registered() {
    static REGISTERED: std::sync::Once = std::sync::Once::new();
    REGISTERED.call_once(|| {
        brew_parser::dialect::register_default_dialect(std::sync::Arc::new(
            brew_parser_duckdb::DuckDbDialect::new(),
        ));
        #[cfg(test)]
        brew_storage::persisted::register_default_persisted_store(std::sync::Arc::new(
            brew_storage_cask::CaskStore::new(),
        ));
    });
}

/// Returns the engine's registered [`brew_storage::persisted::PersistedDatabaseStore`].
pub(crate) fn persisted_store()
-> std::sync::Arc<dyn brew_storage::persisted::PersistedDatabaseStore> {
    ensure_runtime_registered();
    brew_storage::persisted::default_persisted_store()
        .expect("default PersistedDatabaseStore must be registered before engine use")
}
pub use brew_common::config::{
    ConfigSnapshot, DatabaseConfig, GlobalConfig, QueryConfig, SessionConfig,
};
pub use brew_common::{Cancel, Error, Result};
pub use config::{Config, parse_size};
pub use connection::{Connection, LoadTarget, Transaction};
pub use database::Database;
pub use prepared::{Description, Prepared};
pub use result::{Notice, QueryResult};
pub use runtime::Runtime;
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

/// Types returned by the compatibility Arrow adapter.
pub mod arrow {
    pub use brew_arrow::{Array, DataType, Field, RecordBatch, Schema, TimeUnit};
}
/// Engine measurements.
pub mod metrics {
    pub use brew_common::metrics::{Document, Operator, Pipeline};
}
