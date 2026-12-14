//! Table function contracts, SQL declarations, registration and scan implementations.
mod catalog;
mod definition;
mod execution;
pub use execution::{SeriesSpec, SystemInput, TableExecution};
mod file_metadata;
mod generate_series;
mod metadata;
mod range;
mod registration;
mod registry;
mod scan;
mod series;
mod signature;
mod storage;

pub(crate) use catalog::catalog_entries;
pub use definition::{
    ReadBindArgs, ReadCatalog, ReplacementScan, TableFunction, TableFunctionArgs,
    TableFunctionBindContext, TableFunctionBindData, TableFunctionSignature, TableFunctionTypes,
    WriteBindArgs, WriteOption, Written,
};
pub use generate_series::GenerateSeriesTableFunction;
pub use metadata::{
    DuckdbFunctionsTableFunction, DuckdbKeywordsTableFunction, DuckdbTypesTableFunction,
    metadata_chunks, metadata_scan,
};
pub use range::RangeTableFunction;
pub(crate) use registration::register_declarations;
pub use registration::{builtin_table_function_view, register_builtin_table_functions};
pub use registry::{RegisteredTable, TableDescriptor, TableFunctionView, TableRegistration};
pub use series::{SeriesBindData, SeriesTableScanner, series_steps};
pub use signature::{
    Columns, FILE_ROW_NUMBER, NamedParameter, ResolvedTable, TableFunction as Builtin,
    codec_metric_fields, content_fields, database_size_fields, describe_fields, device_card_fields,
    dialect_fields, extension_fields, grammar_extension_fields, json_walk_fields,
    keyword_categories, keyword_fields, link_fields, optimizer_fields, platform_fields,
    prepared_statement_fields, resolve_pragma, resolve_table, series, series_length,
    statement_metric_fields, storage_info_fields, strategy_fields, table_info_fields,
    user_agent_fields, variable_fields, version_fields, write_metric_fields,
};
pub use storage::TableFunctionStorage;
