//! Assembly of canonical scalar families and their aliases.
use crate::scalar::Factory;
use brew_common::Result;
use brew_expr::function::FunctionRegistry;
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
        Arc<dyn brew_expr::function::ScalarFunctionFactory>,
    ) -> Option<Arc<dyn brew_expr::function::ScalarFunctionFactory>>,
) -> Result<()> {
    crate::advisory::register_all(registry)?;
    crate::sleep::register_all(registry)?;
    crate::sequence::register_all(registry)?;
    crate::random::register_all(registry)?;
    for definition in crate::signature::definitions() {
        let names: Vec<&str> = std::iter::once(definition.name)
            .chain(
                crate::signature::aliases()
                    .iter()
                    .filter(|(_, canonical)| *canonical == definition.name)
                    .map(|(alias, _)| *alias),
            )
            .collect();
        let numeric = Factory { name: Arc::from(definition.name) };
        let implementation: Arc<dyn brew_expr::function::ScalarFunctionFactory> =
            if matches!(definition.name, "+" | "-" | "*" | "/" | "isinf" | "isfinite") {
                Arc::new(crate::overload::NumericOrTemporal {
                    numeric,
                    temporal: crate::temporal_function::TemporalDefinition {
                        name: definition.name,
                    },
                })
            } else {
                Arc::new(numeric)
            };
        registry.register_scalar_factory(&names, implementation)?;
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
    // Family modules own their names and evaluator; assembly only installs them.
    for &name in crate::text_function::NAMES {
        if let Some(definition) =
            text(name, Arc::new(crate::text_function::TextDefinition { name }))
        {
            register_definition(registry, name, definition)?;
        }
    }
    for &name in crate::json_function::NAMES {
        register_definition(
            registry,
            name,
            Arc::new(crate::json_function::JsonDefinition { name }),
        )?;
    }
    for &name in crate::temporal_function::NAMES {
        register_definition(
            registry,
            name,
            Arc::new(crate::temporal_function::TemporalDefinition { name }),
        )?;
    }
    for &name in crate::context::NAMES {
        register_definition(registry, name, Arc::new(crate::context::ContextDefinition { name }))?;
    }
    use crate::pgregexp::Function;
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
            Arc::new(crate::text_function::TextDefinition { name }),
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
            Arc::new(crate::temporal_function::TemporalDefinition { name }),
        )?;
    }
    for name in [
        crate::pgjson::KERNEL,
        crate::pgjsonbsubs::KERNEL,
        crate::pgjsonbuild::LEAF,
        crate::pgjsonbuild::TIME,
        crate::pgjsonbuild::ARRAY,
        crate::pgjsonbuild::RECORD,
    ] {
        register_definition(
            registry,
            name,
            Arc::new(crate::json_function::JsonDefinition { name }),
        )?;
    }
    let sources: [(&[&'static str], &[&str], crate::pg_function::Evaluate); 6] = [
        (crate::pgdatetime::SOURCES, &[], crate::pgdatetime::call),
        (crate::pgstring::SOURCES, crate::pgstring::NULLS, crate::pgstring::call),
        (crate::pgnormalize::SOURCES, &[], crate::pgnormalize::call),
        (crate::pgunicode::SOURCES, &[], crate::pgunicode::call),
        (crate::pgjsonbuild::SOURCES, crate::pgjsonbuild::NULLS, crate::pgjsonbuild::call),
        (crate::pgjsonfuncs::SOURCES, crate::pgjsonfuncs::NULLS, crate::pgjsonfuncs::call),
    ];
    for (sources, nulls, evaluate) in sources {
        for &source in sources {
            let name = format!("__brew_pgproc_{source}");
            registry.register_scalar_factory(
                &[&name],
                Arc::new(crate::pg_function::PgDefinition {
                    name: Arc::from(name.as_str()),
                    source,
                    strict: !nulls.contains(&source),
                    evaluate,
                    volatility: crate::pg_function::volatility(source),
                }),
            )?;
        }
    }
    Ok(())
}

/// A local binding environment for callers using the standalone binder without engine assembly.
pub fn context_functions() -> Result<brew_expr::function::FunctionView> {
    let mut registry = FunctionRegistry::default();
    crate::advisory::register_all(&mut registry)?;
    crate::sleep::register_all(&mut registry)?;
    crate::sequence::register_all(&mut registry)?;
    crate::random::register_all(&mut registry)?;
    Ok(registry.view())
}

fn register_definition(
    registry: &mut FunctionRegistry,
    name: &str,
    implementation: Arc<dyn brew_expr::function::ScalarFunctionFactory>,
) -> Result<()> {
    let names = std::iter::once(name)
        .chain(
            crate::family_signature::ALIASES
                .iter()
                .filter(|(_, canonical)| *canonical == name)
                .map(|(alias, _)| *alias),
        )
        .collect::<Vec<_>>();
    registry.register_scalar_factory(&names, implementation)
}
