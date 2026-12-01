//! Instance assembly of nested definitions, with explicit capabilities supplied by their owners.
use crate::aggregate::ListAggregate;
use brew_common::Result;
use brew_expr::function::{FunctionRegistry, ScalarFunctionFactory};
use std::sync::Arc;
/// Whether a textual overload should be composed with a nested definition at assembly time.
pub fn takes_text_overload(name: &str) -> bool {
    crate::definition::shared_text(name)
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
    for (at, d) in crate::signature::definitions().iter().enumerate() {
        let names = std::iter::once(d.name)
            .chain(
                crate::signature::ALIASES
                    .iter()
                    .filter(|(_, n)| *n == d.name)
                    .map(|(alias, _)| *alias),
            )
            .collect::<Vec<_>>();
        let text = text.iter().find(|(n, _)| *n == d.name).map(|(_, f)| f.clone());
        registry.register_scalar_factory(
            &names,
            Arc::new(crate::definition::Definition {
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
            Arc::new(crate::definition::Definition {
                name,
                signature: None,
                text: None,
                aggregate: aggregate.clone(),
            }),
        )?;
    }
    for &source in crate::pgarray::SOURCES {
        let name = format!("__brew_pgproc_{source}");
        registry.register_scalar_factory(
            &[&name],
            Arc::new(crate::pg_function::Definition { name: Arc::from(name.as_str()), source }),
        )?;
    }
    Ok(())
}
const SPECIAL: &[&str] = &[
    crate::pgarray::ARRAY_FILL,
    crate::pgarray::ARRAY_SUBSCRIPT,
    crate::pgarray::ARRAY_SLICE,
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
