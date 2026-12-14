//! Built-in table definitions published to each database.
use super::{
    DuckdbFunctionsTableFunction, DuckdbKeywordsTableFunction, DuckdbTypesTableFunction,
    GenerateSeriesTableFunction, RangeTableFunction,
};
use super::{TableFunctionRegistry, TableFunctionView};
use brew_common::Result;
use std::sync::{Arc, OnceLock};

/// Registers all pure in-memory built-in [`crate::table::TableFunction`]
/// implementations (`range`, `generate_series`, `duckdb_keywords`, `duckdb_functions`,
/// `duckdb_types`) into `registry`.
///
/// External file-format table functions (`read_parquet`, `read_csv`) are registered separately by
/// `brew_storage_file::register_builtins`.
///
/// # Errors
/// Returns a registration error on a conflicting builtin.
pub fn register_builtin_table_functions(registry: &TableFunctionRegistry) -> Result<()> {
    registry.register(Arc::new(RangeTableFunction))?;
    registry.register(Arc::new(GenerateSeriesTableFunction))?;
    registry.register(Arc::new(DuckdbKeywordsTableFunction))?;
    registry.register(Arc::new(DuckdbFunctionsTableFunction))?;
    registry.register(Arc::new(DuckdbTypesTableFunction))?;
    Ok(())
}

/// Returns a cached, lock-free [`TableFunctionView`] containing all pure built-in table functions.
///
/// # Panics
/// Panics if built-in SQL declarations contain conflicting names or aliases.
#[must_use]
pub fn builtin_table_function_view() -> TableFunctionView {
    static BUILTIN: OnceLock<TableFunctionView> = OnceLock::new();
    BUILTIN
        .get_or_init(|| {
            let mut registry = TableFunctionRegistry::new();
            register_builtin_table_functions(&registry).expect("valid builtin table functions");
            declare_tables(&mut registry).expect("valid SQL table declarations");
            registry.snapshot()
        })
        .clone()
}

pub(crate) fn declare_tables(registry: &mut TableFunctionRegistry) -> Result<()> {
    for (slot, function) in crate::TableFunction::ALL.iter().enumerate() {
        registry.declare_builtin(slot, function.name(), function.aliases())?;
    }
    Ok(())
}
