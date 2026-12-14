//! Assemble the instance registry without importing concrete file readers into brew-functions.

use brew_common::Result;
use brew_functions::registry::FunctionRegistry;

/// Compose the database's expression, relation and system functions with its storage providers.
pub fn builtin_functions(
    register_storage: fn(&mut FunctionRegistry) -> Result<()>,
) -> Result<FunctionRegistry> {
    let mut registry =
        FunctionRegistry::builtins(brew_logical_planner::bind::register_table_macros)?;
    brew_system_tables::register_builtins(&mut registry)?;
    register_storage(&mut registry)?;
    Ok(registry)
}
pub(crate) fn builtins() -> Result<FunctionRegistry> {
    #[cfg(test)]
    let install = brew_storage_file::register_builtins;
    #[cfg(not(test))]
    let install = |_: &mut FunctionRegistry| Ok(());
    builtin_functions(install)
}
