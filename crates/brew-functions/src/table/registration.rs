//! Built-in table definitions published to each database.
use super::TableFunctionView;
use super::{
    DuckdbFunctionsTableFunction, DuckdbKeywordsTableFunction, DuckdbTypesTableFunction,
    GenerateSeriesTableFunction, RangeTableFunction,
};
use crate::registry::FunctionRegistry;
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
pub fn register_builtin_table_functions(registry: &mut FunctionRegistry) -> Result<()> {
    registry.register_table_definition(Arc::new(RangeTableFunction))?;
    registry.register_table_definition(Arc::new(GenerateSeriesTableFunction))?;
    registry.register_table_definition(Arc::new(DuckdbKeywordsTableFunction))?;
    registry.register_table_definition(Arc::new(DuckdbFunctionsTableFunction))?;
    registry.register_table_definition(Arc::new(DuckdbTypesTableFunction))?;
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
            let mut registry = FunctionRegistry::default();
            register_builtin_table_functions(&mut registry).expect("valid builtin table functions");
            registry.declare_tables().expect("valid SQL table declarations");
            registry.view().tables().clone()
        })
        .clone()
}

pub(crate) fn declare_tables(registry: &mut TableFunctionView) -> Result<()> {
    for (slot, function) in crate::TableFunction::ALL.iter().enumerate() {
        registry.declare_builtin(slot, function.name(), function.aliases())?;
    }
    Ok(())
}
