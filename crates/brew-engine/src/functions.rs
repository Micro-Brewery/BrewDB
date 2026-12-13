//! Assemble the instance registry without importing concrete file readers into brew-functions.

use brew_common::Result;
use brew_functions::registry::FunctionSet;

pub(crate) fn builtins() -> Result<FunctionSet> {
    #[cfg(test)]
    let functions = FunctionSet::builtins(brew_storage_file::register_builtins);
    #[cfg(not(test))]
    let functions = FunctionSet::builtins(|_| Ok(()));
    functions
}
