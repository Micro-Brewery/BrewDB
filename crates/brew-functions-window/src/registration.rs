//! Window assembly; registry storage and identities belong to expr.
use brew_common::Result;
use brew_expr::function::{FunctionRegistry, FunctionView};
use std::sync::{Arc, OnceLock};

pub fn register_all(registry: &mut FunctionRegistry) -> Result<()> {
    for definition in crate::signature::definitions() {
        let names = std::iter::once(definition.name)
            .chain(
                crate::signature::ALIASES
                    .iter()
                    .filter(|(_, name)| *name == definition.name)
                    .map(|(alias, _)| *alias),
            )
            .collect::<Vec<_>>();
        registry.register_window_factory(
            &names,
            Arc::new(crate::definition::Definition { definition }),
        )?;
    }
    Ok(())
}
/// Standalone binders receive the same complete family and retain typed leases.
pub fn builtin_functions() -> Result<FunctionView> {
    static VIEW: OnceLock<FunctionView> = OnceLock::new();
    if let Some(view) = VIEW.get() {
        return Ok(view.clone());
    }
    let mut registry = FunctionRegistry::default();
    register_all(&mut registry)?;
    let view = registry.view();
    let _ = VIEW.set(view.clone());
    Ok(VIEW.get().cloned().unwrap_or(view))
}
