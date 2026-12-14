//! Assembly of canonical scalar families and their aliases.
use crate::registry::FunctionRegistry;
use crate::scalar::functions::Factory;
use brew_common::Result;
use std::sync::Arc;

/// Assemble builtin scalar families; each definition owns its signature and batch implementation.
pub fn register_all(registry: &mut FunctionRegistry) -> Result<()> {
    register_with_text(registry, |_, factory| Some(factory))
}
/// Let instance assembly select ownership of shared textual overloads before registration.
pub fn register_with_text(
    registry: &mut FunctionRegistry,
    mut text: impl FnMut(
        &'static str,
        Arc<dyn crate::registry::ScalarFunctionFactory>,
    ) -> Option<Arc<dyn crate::registry::ScalarFunctionFactory>>,
) -> Result<()> {
    crate::scalar::advisory::register_all(registry)?;
    crate::scalar::sleep::register_all(registry)?;
    crate::scalar::sequence::register_all(registry)?;
    crate::scalar::random::register_all(registry)?;
    for definition in crate::scalar::signature::definitions() {
        let numeric = Factory { name: Arc::from(definition.name) };
        let implementation: Arc<dyn crate::registry::ScalarFunctionFactory> =
            if matches!(definition.name, "+" | "-" | "*" | "/" | "isinf" | "isfinite") {
                Arc::new(crate::scalar::overload::NumericOrTemporal {
                    numeric,
                    temporal: crate::scalar::temporal_function::TemporalDefinition {
                        name: definition.name,
                    },
                })
            } else {
                Arc::new(numeric)
            };
        registry.register_scalar_definition(
            definition.name,
            crate::scalar::signature::aliases(),
            implementation,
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
        crate::scalar::execution::PG_FLOAT_ADD,
        crate::scalar::execution::PG_FLOAT_SUBTRACT,
        crate::scalar::execution::PG_FLOAT_MULTIPLY,
        crate::scalar::execution::PG_FLOAT_DIVIDE,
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
    for src in crate::scalar::pg_math::SOURCES.iter().chain(crate::scalar::pg_codec::SOURCES) {
        let name = format!("__brew_pgproc_{src}");
        registry.register_scalar_factory(
            &[&name],
            Arc::new(Factory { name: Arc::from(name.as_str()) }),
        )?;
    }
    // Family modules own their names and evaluator; assembly only installs them.
    for &name in crate::scalar::text_function::NAMES {
        if let Some(definition) =
            text(name, Arc::new(crate::scalar::text_function::TextDefinition { name }))
        {
            register_definition(registry, name, definition)?;
        }
    }
    for &name in crate::scalar::json_function::NAMES {
        register_definition(
            registry,
            name,
            Arc::new(crate::scalar::json_function::JsonDefinition { name }),
        )?;
    }
    for &name in crate::scalar::temporal_function::NAMES {
        register_definition(
            registry,
            name,
            Arc::new(crate::scalar::temporal_function::TemporalDefinition { name }),
        )?;
    }
    for &name in crate::scalar::context::NAMES {
        register_definition(
            registry,
            name,
            Arc::new(crate::scalar::context::ContextDefinition { name }),
        )?;
    }
    use crate::scalar::pg_regexp::Function;
    for function in [
        Function::Match,
        Function::Like,
        Function::First,
        Function::Every,
        Function::Count,
        Function::Instr,
        Function::Substr,
        Function::Replace,
        Function::ReplaceAt,
        Function::SplitArray,
        Function::SplitTable,
        Function::Substring,
    ] {
        let name = function.kernel();
        register_definition(
            registry,
            name,
            Arc::new(crate::scalar::text_function::TextDefinition { name }),
        )?;
    }
    for name in [
        "__brew_pg_to_char",
        "__brew_pg_to_number",
        "__brew_pg_to_timestamp",
        "__brew_pg_to_date",
        "__brew_stamp_seconds",
    ] {
        register_definition(
            registry,
            name,
            Arc::new(crate::scalar::temporal_function::TemporalDefinition { name }),
        )?;
    }
    for name in [
        crate::scalar::pg_json::KERNEL,
        crate::scalar::pg_jsonb_subscript::KERNEL,
        crate::scalar::pg_json_build::LEAF,
        crate::scalar::pg_json_build::TIME,
        crate::scalar::pg_json_build::ARRAY,
        crate::scalar::pg_json_build::RECORD,
    ] {
        register_definition(
            registry,
            name,
            Arc::new(crate::scalar::json_function::JsonDefinition { name }),
        )?;
    }
    let sources: [(&[&'static str], &[&str], crate::scalar::pg_function::Evaluate); 6] = [
        (crate::scalar::pg_date_time::SOURCES, &[], crate::scalar::pg_date_time::call),
        (
            crate::scalar::pg_string::SOURCES,
            crate::scalar::pg_string::NULLS,
            crate::scalar::pg_string::call,
        ),
        (crate::scalar::pg_normalize::SOURCES, &[], crate::scalar::pg_normalize::call),
        (crate::scalar::pg_unicode::SOURCES, &[], crate::scalar::pg_unicode::call),
        (
            crate::scalar::pg_json_build::SOURCES,
            crate::scalar::pg_json_build::NULLS,
            crate::scalar::pg_json_build::call,
        ),
        (
            crate::scalar::pg_json_functions::SOURCES,
            crate::scalar::pg_json_functions::NULLS,
            crate::scalar::pg_json_functions::call,
        ),
    ];
    for (sources, nulls, evaluate) in sources {
        for &source in sources {
            let name = format!("__brew_pgproc_{source}");
            registry.register_scalar_factory(
                &[&name],
                Arc::new(crate::scalar::pg_function::PgDefinition {
                    name: Arc::from(name.as_str()),
                    source,
                    strict: !nulls.contains(&source),
                    evaluate,
                    volatility: crate::scalar::pg_function::volatility(source),
                }),
            )?;
        }
    }
    Ok(())
}

/// A local binding environment for callers using the standalone binder without engine assembly.
pub fn context_functions() -> Result<crate::registry::FunctionView> {
    let mut registry = FunctionRegistry::default();
    crate::scalar::advisory::register_all(&mut registry)?;
    crate::scalar::sleep::register_all(&mut registry)?;
    crate::scalar::sequence::register_all(&mut registry)?;
    crate::scalar::random::register_all(&mut registry)?;
    Ok(registry.view())
}

fn register_definition(
    registry: &mut FunctionRegistry,
    name: &str,
    implementation: Arc<dyn crate::registry::ScalarFunctionFactory>,
) -> Result<()> {
    registry.register_scalar_definition(
        name,
        crate::scalar::family_signature::ALIASES,
        implementation,
    )
}
