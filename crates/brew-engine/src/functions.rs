//! Assemble the instance registry without importing concrete file readers into brew-functions.

use brew_common::Result;
use brew_functions::registry::FunctionSet;

pub(crate) fn builtins() -> Result<FunctionSet> {
    FunctionSet::builtins(brew_formats::register_builtins)
}
