//! Assemble the instance registry without importing concrete file readers into brew-functions.

use brew_common::Result;
use brew_functions::registry::FunctionRegistry;

pub(crate) fn builtins() -> Result<FunctionRegistry> {
    FunctionRegistry::builtins(|registry| {
        brew_system_tables::register_builtins(registry)?;
        #[cfg(test)]
        brew_storage_file::register_builtins(registry)?;
        Ok(())
    })
}
