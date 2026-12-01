//! Assembly of canonical scalar families and their aliases.
use crate::scalar::Factory;
use brew_common::Result;
use brew_expr::FunctionRegistry;
use std::sync::Arc;

/// Register the numeric/encoding families. Each factory specializes the final bound signature.
pub fn register_all(registry: &mut FunctionRegistry) -> Result<()> {
    for definition in crate::signature::definitions() {
        let names: Vec<&str> = std::iter::once(definition.name)
            .chain(
                crate::signature::aliases()
                    .iter()
                    .filter(|(_, canonical)| *canonical == definition.name)
                    .map(|(alias, _)| *alias),
            )
            .collect();
        registry.register_scalar_factory(
            &names,
            Arc::new(Factory { name: Arc::from(definition.name) }),
        )?;
    }
    for name in [
        "__brew_widened_add",
        "__brew_widened_subtract",
        "__brew_zero_to_null",
        "__brew_checked_slash",
        "__brew_checked_remainder",
        "__brew_divide",
        "__brew_mod",
        crate::execution::PG_FLOAT_ADD,
        crate::execution::PG_FLOAT_SUBTRACT,
        crate::execution::PG_FLOAT_MULTIPLY,
        crate::execution::PG_FLOAT_DIVIDE,
    ] {
        registry.register_scalar_factory(&[name], Arc::new(Factory { name: Arc::from(name) }))?;
    }
    for name in [
        "sqrt", "ln", "log", "log2", "log10", "sin", "cos", "tan", "cot", "asin", "acos", "atanh",
        "gamma", "lgamma", "pow",
    ] {
        let name = format!("__brew_strict_{name}");
        registry.register_scalar_factory(
            &[&name],
            Arc::new(Factory { name: Arc::from(name.as_str()) }),
        )?;
    }
    for src in crate::pgmath::SOURCES.iter().chain(crate::pgcodec::SOURCES) {
        let name = format!("__brew_pgproc_{src}");
        registry.register_scalar_factory(
            &[&name],
            Arc::new(Factory { name: Arc::from(name.as_str()) }),
        )?;
    }
    Ok(())
}
