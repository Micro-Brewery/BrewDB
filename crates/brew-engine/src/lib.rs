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
pub use adapters::native_query::NativeExtremaValues;
pub use brew_common::{Cancel, Error, Result};
pub use config::{Config, parse_size};
pub use connection::{Connection, LoadTarget, Transaction};
pub use database::Database;
pub use prepared::{Description, Prepared};
pub use result::{Notice, QueryResult};
pub use statements::{Statement, is_complete, statements};
pub use stream::{RowSink, streaming};
/// Types returned by the compatibility Arrow adapter.
pub mod arrow {
    pub use brew_formats::arrow::{Array, DataType, Field, RecordBatch, Schema, TimeUnit};
}
/// Engine measurements.
pub mod metrics {
    pub use brew_common::metrics::{Document, Operator, Pipeline};
}
