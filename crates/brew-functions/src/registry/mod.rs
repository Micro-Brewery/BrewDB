//! Function declarations, overload resolution and immutable statement snapshots.
use std::sync::{Arc, OnceLock};

use brew_common::Result;
mod declaration;
mod expression;
mod factory;
pub(crate) mod overload;

pub use declaration::{
    Arity, DeclarationRule, FunctionDefinition, SignatureRule, function_aliases, function_names,
};
pub use expression::{FunctionRegistry, FunctionView};
pub use factory::{
    AggregateFunctionBinding, AggregateFunctionFactory, AggregateOptions, FunctionBindArgs,
    ResolvedSignature, ScalarBindContext, ScalarFunctionBinding, ScalarFunctionFactory,
    WindowFunctionBinding, WindowFunctionFactory,
};
pub use overload::{Registry, RegistryView};

/// Register all built-in expression and table functions in an isolated registry.
/// External file and system declarations are installed by the database assembly.
pub fn register_all_functions(registry: &mut FunctionRegistry) -> Result<()> {
    register_expressions(registry)?;
    crate::register_builtin_table_functions(registry)?;
    registry.register_declarations()
}

/// Register scalar, nested, aggregate, and window functions,
/// resolving text/nested overload ownership and supplying collection aggregate support.
///
/// # Errors
///
/// Returns an error if any built-in registration conflicts.
fn register_expressions(registry: &mut FunctionRegistry) -> Result<()> {
    crate::aggregate::register_all(registry)?;
    crate::window::register_all(registry)?;
    let mut text = Vec::new();
    crate::scalar::register_with_text(registry, |name, factory| {
        if crate::nested::takes_text_overload(name) {
            text.push((name, factory));
            None
        } else {
            Some(factory)
        }
    })?;
    crate::nested::register_with(
        registry,
        text,
        Some(Arc::new(crate::aggregate::list_aggregate::CollectionAggregate)),
    )?;
    Ok(())
}

/// Returns a cached, lock-free [`FunctionView`] containing all built-in functions.
///
/// # Errors
///
/// Returns an error if built-in function assembly fails.
pub fn builtin_function_view() -> Result<FunctionView> {
    static BUILTIN: OnceLock<FunctionView> = OnceLock::new();
    FunctionView::builtin(&BUILTIN, register_all_functions)
}
