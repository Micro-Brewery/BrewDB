//! Window assembly; registry storage and identities belong to expr.
use brew_common::Result;
use brew_expr::function::{FunctionRegistry, FunctionView};
use std::sync::{Arc, OnceLock};

pub fn register_all(registry: &mut FunctionRegistry) -> Result<()> {
    for definition in crate::window::signature::definitions() {
        registry.register_window_definition(
            definition.name,
            crate::window::signature::ALIASES,
            Arc::new(crate::window::definition::Definition { definition }),
        )?;
    }
    Ok(())
}
/// Standalone binders receive the same complete family and retain typed leases.
pub fn builtin_functions() -> Result<FunctionView> {
    static VIEW: OnceLock<FunctionView> = OnceLock::new();
    FunctionView::builtin(&VIEW, register_all)
}
