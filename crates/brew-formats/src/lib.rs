//! Unified external format readers, writers, and interchange types (Parquet, CSV, JSON, Arrow)
//! behind [`brew_functions::table::TableFunction`] and [`brew_storage::table_scanner::TableScanner`].

#![forbid(unsafe_code)]

pub use brew_arrow as arrow;
pub mod csv;
pub mod file;
pub mod hive;
pub mod json;
pub mod parquet;
pub mod registry;

pub use csv::{Given, Retype};
pub use file::{
    Footers, MAIN_FILE, TYPES_SET, content_files, csv_candidates, csv_columns, csv_fields,
    csv_given, csv_types, files, is_file, is_pattern, json_text, open_csv, open_parquet,
    parquet_bloom_excludes, parquet_footer, parquet_footers, parquet_outline, union_fields,
};
pub use hive::{
    DEFAULT_PARTITION, Extras, add_extras, encode, encode_value, extras, filename_column,
    hive_value, partitions,
};
pub use registry::{CsvTableScanner, ParquetTableScanner};
