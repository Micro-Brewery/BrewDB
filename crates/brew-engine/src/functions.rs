//! Instance assembly selects function-family ownership and supplies aggregate capabilities.
use brew_common::Result;
use brew_expr::function::FunctionRegistry;
use std::sync::Arc;
pub(crate) fn builtins() -> Result<FunctionRegistry> {
    let mut registry = FunctionRegistry::default();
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
        Some(Arc::new(brew_kernels::list_aggregate::CollectionAggregate)),
    )?;
    Ok(registry)
}
