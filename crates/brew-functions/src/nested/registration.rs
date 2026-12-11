//! Instance assembly of nested definitions, with explicit capabilities supplied by their owners.
use crate::nested::aggregate::ListAggregate;
use brew_common::Result;
use brew_expr::function::{FunctionRegistry, ScalarFunctionFactory};
use std::sync::Arc;
/// Whether a textual overload should be composed with a nested definition at assembly time.
pub fn takes_text_overload(name: &str) -> bool {
    crate::nested::definition::shared_text(name)
}
pub type TextOverload = (&'static str, Arc<dyn ScalarFunctionFactory>);
pub fn register_all(registry: &mut FunctionRegistry) -> Result<()> {
    register_with(registry, Vec::new(), None)
}
pub fn register_with(
    registry: &mut FunctionRegistry,
    text: Vec<TextOverload>,
    aggregate: Option<Arc<dyn ListAggregate>>,
) -> Result<()> {
    for (at, d) in crate::nested::signature::definitions().iter().enumerate() {
        let text = text.iter().find(|(n, _)| *n == d.name).map(|(_, f)| f.clone());
        registry.register_scalar_definition(
            d.name,
            crate::nested::signature::ALIASES,
            Arc::new(crate::nested::definition::Definition {
                name: d.name,
                signature: Some(at),
                text,
                aggregate: aggregate.clone(),
            }),
        )?;
    }
    for &name in SPECIAL {
        if name == "list_aggr" && aggregate.is_none() {
            continue;
        }
        registry.register_scalar_factory(
            &[name],
            Arc::new(crate::nested::definition::Definition {
                name,
                signature: None,
                text: None,
                aggregate: aggregate.clone(),
            }),
        )?;
    }
    for &source in crate::nested::pgarray::SOURCES {
        let name = format!("__brew_pgproc_{source}");
        registry.register_scalar_factory(
            &[&name],
            Arc::new(crate::nested::pg_function::Definition {
                name: Arc::from(name.as_str()),
                source,
            }),
        )?;
    }
    Ok(())
}
const SPECIAL: &[&str] = &[
    crate::nested::pgarray::ARRAY_FILL,
    crate::nested::pgarray::ARRAY_SUBSCRIPT,
    crate::nested::pgarray::ARRAY_SLICE,
    "list_aggr",
    "map",
    "map_from_entries",
    "map_keys",
    "map_values",
    "map_entries",
    "cardinality",
    "map_extract",
    "map_extract_value",
    "map_contains",
    "map_contains_value",
    "map_contains_entry",
    "map_concat",
    "struct_pack",
    "struct_insert",
    "struct_update",
    "struct_concat",
    "struct_keys",
    "struct_values",
    "struct_contains",
    "struct_position",
    "struct_extract",
    "list_zip",
    "union_value",
    "union_tag",
    "union_extract",
    "pg_quantified_any",
    "pg_quantified_all",
];
