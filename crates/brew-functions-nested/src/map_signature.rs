//! Map type templates owned beside their implementations; AST and cast construction stay in the binder.
use brew_common::{Error, Field, LogicalType, Result};
use brew_expr::function::Signature;
/// The key and value types of a map, when `ty` is one. A null is a map of nulls to nulls, which is
/// what `map_keys(NULL)` reads it as on the pin.
pub fn parts(ty: &LogicalType) -> Option<(LogicalType, LogicalType)> {
    match ty {
        LogicalType::Map(key, value) => Some(((**key).clone(), (**value).clone())),
        LogicalType::Null => Some((LogicalType::Null, LogicalType::Null)),
        _ => None,
    }
}

/// The element type of a list, or null for a null, which is how `map(NULL, NULL)` binds.
pub fn element(ty: &LogicalType) -> Option<LogicalType> {
    match ty {
        LogicalType::List(element) => Some((**element).clone()),
        LogicalType::Null => Some(LogicalType::Null),
        _ => None,
    }
}

pub fn map_of(key: LogicalType, value: LogicalType) -> LogicalType {
    LogicalType::Map(Box::new(key), Box::new(value))
}

/// The struct one entry of a map is read out as by `map_entries`.
pub fn entry(key: LogicalType, value: LogicalType) -> LogicalType {
    LogicalType::Struct(vec![Field::new("key", key), Field::new("value", value)])
}

/// Resolve type-only map templates after the binder has inserted lookup casts.
/// Field names and values do not participate in these templates.
pub fn resolve(name: &str, arguments: &[LogicalType]) -> Result<Option<Signature>> {
    use LogicalType::*;
    let returns = match (name, arguments) {
        ("map", []) => map_of(Null, Null),
        ("map", [keys, values]) => {
            let (Some(key), Some(value)) = (element(keys), element(values)) else {
                return Ok(None);
            };
            map_of(key, value)
        }
        ("map_from_entries", [List(item)]) => match item.as_ref() {
            Struct(fields) if fields.len() == 2 => {
                map_of(fields[0].ty.clone(), fields[1].ty.clone())
            }
            Null => map_of(Null, Null),
            _ => return Ok(None),
        },
        ("map_from_entries", [Null]) => map_of(Null, Null),
        ("map_keys" | "map_values" | "map_entries" | "cardinality", [map]) => {
            let Some((key, value)) = parts(map) else { return Ok(None) };
            match name {
                "map_keys" => LogicalType::list(key),
                "map_values" => LogicalType::list(value),
                "map_entries" => LogicalType::list(entry(key, value)),
                _ => UBigInt,
            }
        }
        ("map_extract" | "map_extract_value" | "map_contains" | "map_contains_value", [map, _])
        | ("map_contains_entry", [map, _, _]) => {
            let Some((_, value)) = parts(map) else { return Ok(None) };
            match name {
                "map_extract" => LogicalType::list(value),
                "map_extract_value" => value,
                _ => Boolean,
            }
        }
        ("map_concat", _) => {
            let mut returns = None;
            for ty in arguments {
                if *ty == Null {
                    continue;
                }
                if !matches!(ty, Map(..)) {
                    return Ok(None);
                }
                match &returns {
                    None => returns = Some(ty.clone()),
                    Some(first) if first != ty => {
                        return Err(Error::invalid_input(format!(
                            "'value' type of map differs between arguments, expected '{first}', found '{ty}' instead"
                        )));
                    }
                    Some(_) => {}
                }
            }
            returns.unwrap_or_else(|| map_of(Null, Null))
        }
        _ => return Ok(None),
    };
    Ok(Some(Signature { arguments: arguments.to_vec(), returns }))
}
