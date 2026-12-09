//! Instance assembly for function and table-function registries.

use brew_common::Result;
use brew_expr::function::FunctionRegistry;
use brew_storage::table_function::TableFunctionRegistry;

/// Assembles the default scalar, nested, aggregate, and window function registry.
pub(crate) fn builtins() -> Result<FunctionRegistry> {
    let mut registry = FunctionRegistry::default();
    brew_functions::register_all_functions(&mut registry)?;
    Ok(registry)
}

/// Assembles the default table-function registry combining pure in-memory
/// functions from `brew-functions` with external file readers from `brew-formats`.
pub(crate) fn builtin_table_functions() -> TableFunctionRegistry {
    let table_functions = TableFunctionRegistry::new();
    brew_functions::register_builtin_table_functions(&table_functions);
    brew_formats::register_builtins(&table_functions);
    table_functions
}
