//! Instance assembly for function, table-function, and export-format registries.

use brew_common::Result;
use brew_expr::function::FunctionRegistry;
use brew_storage::table_function::TableFunctionRegistry;
use brew_formats::CopyFormatRegistry;

/// Assembles the default scalar, nested, aggregate, and window function registry.
pub(crate) fn builtins() -> Result<FunctionRegistry> {
    let mut registry = FunctionRegistry::default();
    brew_functions::register_all_functions(&mut registry)?;
    Ok(registry)
}

/// Assembles the default table-function and export-format registries combining pure in-memory
/// functions from `brew-functions` with external file readers/writers from `brew-formats`.
pub(crate) fn builtin_table_and_format_registries() -> (TableFunctionRegistry, CopyFormatRegistry) {
    let table_functions = TableFunctionRegistry::new();
    let copy_formats = CopyFormatRegistry::new();
    brew_functions::register_builtin_table_functions(&table_functions);
    brew_formats::register_builtins(&table_functions, &copy_formats);
    (table_functions, copy_formats)
}
