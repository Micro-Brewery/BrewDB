//! Instance assembly selects function-family ownership and supplies aggregate capabilities.
use brew_common::Result;
use brew_expr::function::FunctionRegistry;
use std::sync::Arc;
pub(crate) fn builtins() -> Result<FunctionRegistry> {
    let mut registry = FunctionRegistry::default();
    brew_functions_aggregate::register_all(&mut registry)?;
    brew_functions_window::register_all(&mut registry)?;
    let mut text = Vec::new();
    brew_functions_scalar::register_with_text(&mut registry, |name, factory| {
        if brew_functions_nested::takes_text_overload(name) {
            text.push((name, factory));
            None
        } else {
            Some(factory)
        }
    })?;
    brew_functions_nested::register_with(
        &mut registry,
        text,
        Some(Arc::new(brew_functions_aggregate::list_aggregate::CollectionAggregate)),
    )?;
    Ok(registry)
}
