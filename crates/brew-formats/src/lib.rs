//! Unified external format readers, writers, and interchange types (Parquet, CSV, JSON, Arrow)
//! behind [`brew_functions::table_function::TableFunction`] and [`brew_storage::table_scanner::TableScanner`].

#![forbid(unsafe_code)]

pub mod arrow;
pub mod csv;
pub mod file;
pub mod hive;
pub mod json;
pub mod parquet;
pub mod registry;

pub use csv::{Given, Retype};
pub use file::{
    DefaultFormatInspector, Footers, MAIN_FILE, TYPES_SET, content_files, csv_candidates,
    csv_columns, csv_fields, csv_given, csv_types, files, is_file, is_pattern, json_text, open_csv,
    open_parquet, parquet_bloom_excludes, parquet_footer, parquet_footers, parquet_outline,
    union_fields,
};
pub use hive::{
    DEFAULT_PARTITION, Extras, add_extras, encode, encode_value, extras, filename_column,
    hive_value, partitions,
};
pub use registry::{
    CsvBindData, CsvTableFunction, CsvTableScanner, ParquetBindData, ParquetTableFunction,
    ParquetTableScanner, register_builtins,
};
pub use registry::{CsvDataSource, ParquetDataSource};

use parquet::MetadataTable;

/// Maps a Parquet metadata [`brew_functions::TableFunction`] to its [`MetadataTable`] kind.
#[must_use]
pub const fn parquet_metadata_table(
    function: brew_functions::TableFunction,
) -> Option<MetadataTable> {
    match function {
        brew_functions::TableFunction::ParquetMetadata => Some(MetadataTable::Columns),
        brew_functions::TableFunction::ParquetSchema => Some(MetadataTable::Schema),
        brew_functions::TableFunction::ParquetKvMetadata => Some(MetadataTable::KeyValue),
        brew_functions::TableFunction::ParquetFileMetadata => Some(MetadataTable::File),
        brew_functions::TableFunction::ParquetFullMetadata => Some(MetadataTable::Full),
        _ => None,
    }
}
