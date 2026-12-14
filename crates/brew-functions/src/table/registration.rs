//! Built-in table definitions published to each database.
use super::TableFunctionView;
use super::{GenerateSeriesTableFunction, RangeTableFunction, json_walk::JsonWalk, unnest::Unnest};
use crate::registry::FunctionRegistry;
use brew_common::Result;
use std::sync::{Arc, OnceLock};

/// Register the in-memory series and lateral expansion operators.
/// # Errors
/// Returns a registration error on a conflicting builtin.
pub fn register_builtin_table_functions(registry: &mut FunctionRegistry) -> Result<()> {
    registry.register_table_definition(Arc::new(RangeTableFunction))?;
    registry.register_table_definition(Arc::new(GenerateSeriesTableFunction))?;
    registry.register_table_definition(Arc::new(Unnest))?;
    registry
        .register_table_definition(Arc::new(JsonWalk { name: "json_each", recursive: false }))?;
    registry
        .register_table_definition(Arc::new(JsonWalk { name: "json_tree", recursive: true }))?;
    Ok(())
}

/// Returns a cached, lock-free [`TableFunctionView`] containing all pure built-in table functions.
///
/// # Panics
/// Panics if built-in SQL declarations contain conflicting names or aliases.
#[must_use]
pub fn builtin_table_function_view() -> TableFunctionView {
    static BUILTIN: OnceLock<TableFunctionView> = OnceLock::new();
    BUILTIN
        .get_or_init(|| {
            let mut registry = FunctionRegistry::default();
            register_builtin_table_functions(&mut registry).expect("valid builtin table functions");

            registry.view().tables().clone()
        })
        .clone()
}
