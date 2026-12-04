//! Unified external format adapters (Parquet, CSV, Arrow) behind [`TableFunction`] and
//! [`CopyFormat`].
//!
//! During `codex/arch-v2`, this crate stands up the single format plugin surface so planning and
//! execution never import `brew-parquet`, `brew-csv`, or `brew-arrow` directly. Existing format
//! implementations consolidate here in Phase 2.

#![forbid(unsafe_code)]

pub mod file;
pub mod hive;

pub use brew_csv::{Given, Retype};
pub use file::{
    Footers, MAIN_FILE, TYPES_SET, content_files, csv_candidates, csv_columns, csv_fields,
    csv_given, csv_types, files, is_file, is_pattern, json_text, open_csv, open_parquet,
    parquet_bloom_excludes, parquet_footer, parquet_footers, parquet_outline, union_fields,
};
pub use hive::{Extras, add_extras, extras, filename_column, hive_value, partitions};

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use brew_common::{Error, Field, Result, Value};
use brew_expr::datasource::{DataSource, ScanRequest};
use brew_expr::table_function::{
    TableFunction, TableFunctionArgs, TableFunctionBindData, TableFunctionRegistry,
};
use brew_io::vfs::SequentialWriter;
use brew_parquet::MetadataTable;
use brew_storage::api::{CopyFormat, CopyWriter};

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

/// Built-in Parquet scan table function (`read_parquet`).
#[derive(Debug, Default, Clone, Copy)]
pub struct ParquetTableFunction;

impl TableFunction for ParquetTableFunction {
    fn name(&self) -> &str {
        "read_parquet"
    }

    fn bind(&self, _args: &TableFunctionArgs) -> Result<Arc<dyn TableFunctionBindData>> {
        Err(Error::not_implemented("read_parquet TableFunction binding migrates in Phase 2"))
    }

    fn create_scan(
        &self,
        _bind_data: &Arc<dyn TableFunctionBindData>,
        _request: &ScanRequest,
    ) -> Result<Arc<dyn DataSource>> {
        Err(Error::not_implemented("read_parquet DataSource scan migrates in Phase 2"))
    }
}

/// Built-in CSV scan table function (`read_csv`).
#[derive(Debug, Default, Clone, Copy)]
pub struct CsvTableFunction;

impl TableFunction for CsvTableFunction {
    fn name(&self) -> &str {
        "read_csv"
    }

    fn bind(&self, _args: &TableFunctionArgs) -> Result<Arc<dyn TableFunctionBindData>> {
        Err(Error::not_implemented("read_csv TableFunction binding migrates in Phase 2"))
    }

    fn create_scan(
        &self,
        _bind_data: &Arc<dyn TableFunctionBindData>,
        _request: &ScanRequest,
    ) -> Result<Arc<dyn DataSource>> {
        Err(Error::not_implemented("read_csv DataSource scan migrates in Phase 2"))
    }
}

/// Built-in Parquet `COPY TO` export format.
#[derive(Debug, Default, Clone, Copy)]
pub struct ParquetCopyFormat;

impl CopyFormat for ParquetCopyFormat {
    fn name(&self) -> &'static str {
        "parquet"
    }

    fn create_writer(
        &self,
        _schema: &[Field],
        _writer: Box<dyn SequentialWriter>,
        _options: &BTreeMap<String, Value>,
    ) -> Result<Box<dyn CopyWriter>> {
        Err(Error::not_implemented("Parquet CopyFormat writer migrates in Phase 2"))
    }
}

/// Built-in CSV `COPY TO` export format.
#[derive(Debug, Default, Clone, Copy)]
pub struct CsvCopyFormat;

impl CopyFormat for CsvCopyFormat {
    fn name(&self) -> &'static str {
        "csv"
    }

    fn create_writer(
        &self,
        _schema: &[Field],
        _writer: Box<dyn SequentialWriter>,
        _options: &BTreeMap<String, Value>,
    ) -> Result<Box<dyn CopyWriter>> {
        Err(Error::not_implemented("CSV CopyFormat writer migrates in Phase 2"))
    }
}

/// Registry of export [`CopyFormat`] implementations.
#[derive(Debug, Default)]
pub struct CopyFormatRegistry {
    formats: RwLock<BTreeMap<String, Arc<dyn CopyFormat>>>,
}

impl CopyFormatRegistry {
    /// Creates an empty format registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers an export format under its lowercase name.
    ///
    /// # Panics
    /// Panics if the registry lock is poisoned.
    pub fn register(&self, format: Arc<dyn CopyFormat>) {
        let mut guard = self.formats.write().expect("copy format registry lock poisoned");
        guard.insert(format.name().to_ascii_lowercase(), format);
    }

    /// Looks up an export format case-insensitively.
    ///
    /// # Panics
    /// Panics if the registry lock is poisoned.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<Arc<dyn CopyFormat>> {
        let guard = self.formats.read().expect("copy format registry lock poisoned");
        guard.get(&name.to_ascii_lowercase()).cloned()
    }
}

/// Registers built-in external format table functions and copy formats into engine registries.
pub fn register_builtins(
    table_functions: &TableFunctionRegistry,
    copy_formats: &CopyFormatRegistry,
) {
    table_functions.register(Arc::new(ParquetTableFunction));
    table_functions.register(Arc::new(CsvTableFunction));
    copy_formats.register(Arc::new(ParquetCopyFormat));
    copy_formats.register(Arc::new(CsvCopyFormat));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registers_builtin_formats() {
        let tables = TableFunctionRegistry::new();
        let copies = CopyFormatRegistry::new();
        register_builtins(&tables, &copies);
        assert!(tables.get("read_parquet").is_some());
        assert!(tables.get("read_csv").is_some());
        assert!(copies.get("PARQUET").is_some());
        assert!(copies.get("csv").is_some());
    }
}
