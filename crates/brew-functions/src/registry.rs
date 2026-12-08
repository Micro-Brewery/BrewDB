//! Unified built-in function and table-function registry assembly.
//!
//! Single canonical entry point for assembling all four function families (scalar, nested,
//! aggregate, window) into a [`FunctionRegistry`] and all pure built-in table functions into a
//! [`TableFunctionRegistry`].

use std::sync::{Arc, OnceLock};

use brew_common::Result;
use brew_expr::function::{FunctionRegistry, FunctionView};
use brew_storage::table_function::{TableFunctionRegistry, TableFunctionView};

use crate::table_functions::{
    DuckdbFunctionsTableFunction, DuckdbKeywordsTableFunction, DuckdbTypesTableFunction,
    GenerateSeriesTableFunction, RangeTableFunction,
};

/// Registers all built-in scalar, nested, aggregate, and window functions into `registry`,
/// resolving text/nested overload ownership and supplying collection aggregate support.
///
/// # Errors
///
/// Returns an error if any built-in registration conflicts.
pub fn register_all_functions(registry: &mut FunctionRegistry) -> Result<()> {
    crate::aggregate::register_all(registry)?;
    crate::window::register_all(registry)?;
    let mut text = Vec::new();
    crate::scalar::register_with_text(registry, |name, factory| {
        if crate::nested::takes_text_overload(name) {
            text.push((name, factory));
            None
        } else {
            Some(factory)
        }
    })?;
    crate::nested::register_with(
        registry,
        text,
        Some(Arc::new(crate::aggregate::list_aggregate::CollectionAggregate)),
    )?;
    Ok(())
}

/// Returns a cached, lock-free [`FunctionView`] containing all built-in functions.
///
/// # Errors
///
/// Returns an error if built-in function assembly fails.
pub fn builtin_function_view() -> Result<FunctionView> {
    static BUILTIN: OnceLock<FunctionView> = OnceLock::new();
    FunctionView::builtin(&BUILTIN, register_all_functions)
}

/// Registers all pure in-memory built-in [`brew_storage::table_function::TableFunction`]
/// implementations (`range`, `generate_series`, `duckdb_keywords`, `duckdb_functions`,
/// `duckdb_types`) into `registry`.
///
/// External file-format table functions (`read_parquet`, `read_csv`) are registered separately by
/// `brew-formats::register_builtins`.
pub fn register_builtin_table_functions(registry: &TableFunctionRegistry) {
    registry.register(Arc::new(RangeTableFunction));
    registry.register(Arc::new(GenerateSeriesTableFunction));
    registry.register(Arc::new(DuckdbKeywordsTableFunction));
    registry.register(Arc::new(DuckdbFunctionsTableFunction));
    registry.register(Arc::new(DuckdbTypesTableFunction));
}

/// Returns a cached, lock-free [`TableFunctionView`] containing all pure built-in table functions.
#[must_use]
pub fn builtin_table_function_view() -> TableFunctionView {
    static BUILTIN: OnceLock<TableFunctionView> = OnceLock::new();
    BUILTIN
        .get_or_init(|| {
            let registry = TableFunctionRegistry::new();
            register_builtin_table_functions(&registry);
            registry.snapshot()
        })
        .clone()
}
