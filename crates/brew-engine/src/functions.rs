//! Assemble the instance registry without importing concrete file readers into brew-functions.

use brew_common::Result;
use brew_functions::registry::FunctionRegistry;

pub(crate) fn builtins() -> Result<FunctionRegistry> {
    #[cfg(test)]
    let functions = FunctionRegistry::builtins(brew_storage_file::register_builtins);
    #[cfg(not(test))]
    let functions = FunctionRegistry::builtins(|_| Ok(()));
    functions
}
