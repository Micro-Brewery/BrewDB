//! Named VARIANT functions; casts live in functions-common.
use brew_common::variant::{self, kind};
use brew_common::{Error, LogicalType, Result, Value};
/// `variant_typeof`, `variant_extract` and `variant_comparator`, and nothing for any other name.
///
/// A key or a position the variant does not have is a null, and so is a key asked of an array or
/// a position asked of an object. The pin types a top level null as its null kind, so
/// `variant_typeof(NULL)` is `VARIANT_NULL` and not a null.
///
/// # Errors
///
/// Position zero, since positions count from one.
pub(crate) fn call(name: &str, args: &[Value]) -> Result<Option<Value>> {
    let answer = match (name, args) {
        ("variant_typeof", [Value::Null]) => {
            Value::Varchar(variant::kind_name(kind::NULL).to_string())
        }
        ("variant_typeof", [Value::Variant(held)]) => Value::Varchar(variant::type_name(held)),
        ("variant_comparator", [Value::Variant(held)]) => Value::Blob(variant::sort_key_of(held)),
        ("variant_extract", [Value::Variant(held), Value::Varchar(key)]) => {
            variant::field(held, key).map_or(Value::Null, |child| Value::Variant(child.to_vec()))
        }
        ("variant_extract", [Value::Variant(_), Value::UInteger(0)]) => {
            return Err(Error::binder(
                "Extracting index 0 from VARIANT(ARRAY) is invalid, indexes are 1-based",
            ));
        }
        ("variant_extract", [Value::Variant(held), Value::UInteger(index)]) => {
            variant::element(held, *index as usize - 1)
                .map_or(Value::Null, |child| Value::Variant(child.to_vec()))
        }
        (
            "variant_keys"
            | "variant_type"
            | "variant_exists"
            | "variant_array_length"
            | "variant_extract_string",
            [Value::Variant(held), rest @ ..],
        ) => match rest {
            [] => read(name, held, "")?,
            [Value::Varchar(path)] => read(name, held, path)?,
            [Value::List { values, .. }] => {
                let mut answers = Vec::with_capacity(values.len());
                for path in values {
                    let Value::Varchar(path) = path else { return Ok(Some(Value::Null)) };
                    answers.push(read(name, held, path)?);
                }
                let element = match name {
                    "variant_keys" => LogicalType::List(Box::new(LogicalType::Varchar)),
                    "variant_exists" => LogicalType::Boolean,
                    "variant_array_length" => LogicalType::UBigInt,
                    _ => LogicalType::Varchar,
                };
                Value::List { element, values: answers }
            }
            _ => Value::Null,
        },
        ("variant_contains", [Value::Variant(haystack), Value::Variant(needle)]) => {
            Value::Boolean(contains(haystack, needle))
        }
        // Every object already holds its keys in byte order, which is all this puts right.
        ("variant_normalize", [Value::Variant(held)]) => Value::Variant(held.clone()),
        (
            "variant_typeof"
            | "variant_comparator"
            | "variant_extract"
            | "variant_keys"
            | "variant_type"
            | "variant_exists"
            | "variant_array_length"
            | "variant_extract_string"
            | "variant_contains"
            | "variant_normalize",
            _,
        ) => Value::Null,
        _ => return Ok(None),
    };
    Ok(Some(answer))
}

/// What one of the functions that take a path answers for one path.
///
/// A path is a single key matched exactly, and the empty path is the variant itself, so `'a.b'` is
/// the key `a.b` and not `b` inside `a`. A key that is not there is a null, while a key holding
/// the null kind is there.
fn read(name: &str, held: &[u8], path: &str) -> Result<Value> {
    let found = if path.is_empty() { Some(held) } else { variant::field(held, path) };
    if name == "variant_exists" {
        return Ok(Value::Boolean(found.is_some()));
    }
    let Some(found) = found else { return Ok(Value::Null) };
    Ok(match name {
        "variant_keys" => Value::List {
            element: LogicalType::Varchar,
            values: variant::entries(found)
                .into_iter()
                .map(|(key, _)| Value::Varchar(key.to_string()))
                .collect(),
        },
        "variant_type" => Value::Varchar(variant::kind_name(variant::kind_of(found)).to_string()),
        "variant_array_length" => Value::UBigInt(variant::children(found).len() as u64),
        _ => match variant::kind_of(found) {
            kind::NULL => Value::Null,
            kind::ARRAY | kind::OBJECT => {
                Value::Varchar(brew_functions_common::json::variant_document(found)?)
            }
            _ => Value::Varchar(variant::unwrapped(found).to_string()),
        },
    })
}

/// Whether the needle is somewhere in the haystack: the haystack itself, or an element of an array
/// or the value of a key in an object anywhere inside it. Keys are never searched.
fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    matches(haystack, needle)
        || match variant::kind_of(haystack) {
            kind::ARRAY => variant::children(haystack).iter().any(|child| contains(child, needle)),
            kind::OBJECT => {
                variant::entries(haystack).iter().any(|(_, child)| contains(child, needle))
            }
            _ => false,
        }
}

/// Whether the needle matches the haystack where it stands.
///
/// An object matches when each of the needle's keys is in the haystack and matches there, and an
/// array matches when each of the needle's elements matches some element of the haystack, the
/// same one any number of times, so `[1]` holds `[1, 1]`. Two scalars match when they sort as one
/// value, which makes `1` and `1.0` the same and `1` and `1::DOUBLE` not, the way the pin
/// compares them. A scalar never matches an array or an object.
fn matches(haystack: &[u8], needle: &[u8]) -> bool {
    match (variant::kind_of(haystack), variant::kind_of(needle)) {
        (kind::OBJECT, kind::OBJECT) => {
            let held = variant::entries(haystack);
            variant::entries(needle).iter().all(|(key, wanted)| {
                held.iter().any(|(name, child)| name == key && matches(child, wanted))
            })
        }
        (kind::ARRAY, kind::ARRAY) => {
            let held = variant::children(haystack);
            variant::children(needle)
                .iter()
                .all(|wanted| held.iter().any(|child| matches(child, wanted)))
        }
        (kind::OBJECT | kind::ARRAY, _) | (_, kind::OBJECT | kind::ARRAY) => false,
        _ => variant::sort_key_of(haystack) == variant::sort_key_of(needle),
    }
}
