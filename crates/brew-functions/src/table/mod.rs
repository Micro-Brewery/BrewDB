//! Table function contracts, SQL declarations, registration and scan implementations.
mod definition;
pub mod entries;
mod execution;
pub mod functions;
mod generate_series;
mod json_walk;
mod metadata;
pub mod pragmas;
mod range;
mod registration;
mod registry;
mod scan;
mod series;
pub mod settings;
mod signature;
mod storage;
pub mod types;
mod unnest;

pub use definition::{
    ReadBindArgs, ReadCatalog, ReplacementScan, TableFunction, TableFunctionArgs,
    TableFunctionBindContext, TableFunctionBindData, TableFunctionSignature, TableFunctionTypes,
    WriteBindArgs, WriteOption, Written,
};
pub use execution::{SeriesSpec, SystemInput, TableExecution};
pub use generate_series::GenerateSeriesTableFunction;
pub use json_walk::json_walk_fields;
pub use metadata::{bind_metadata, create_static_scan, metadata_chunks, metadata_scan};
pub use range::RangeTableFunction;
pub use registration::{builtin_table_function_view, register_builtin_table_functions};
pub use registry::{RegisteredTable, TableDescriptor, TableFunctionView, TableRegistration};
pub use series::{SeriesBindData, SeriesTableScanner, series, series_length, series_steps};
pub use signature::{Columns, Describe, NamedParameter, ResolvedTable, TableDeclaration};
pub use storage::TableFunctionStorage;
