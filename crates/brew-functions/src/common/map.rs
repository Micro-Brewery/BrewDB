//! Typed map construction and key validation shared with casts.
use crate::common::compare;
use brew_common::{Error, LogicalType, Result, Value};
use std::cmp::Ordering;
fn same(one: &Value, other: &Value) -> Result<bool> {
    Ok(compare::order(one, other)? == Ordering::Equal)
}
/// A map of these pairs, refused if a key is null or appears twice.
pub fn build(entries: Vec<(Value, Value)>, returns: &LogicalType) -> Result<Value> {
    let LogicalType::Map(key, value) = returns else {
        return Err(Error::internal(format!("a map call returning {returns}")));
    };
    if entries.iter().any(|(key, _)| key.is_null()) {
        return Err(Error::invalid_input("Map keys can not be NULL."));
    }
    if entries.len() <= 32 {
        for (at, (key, _)) in entries.iter().enumerate() {
            for (earlier, _) in &entries[..at] {
                if same(earlier, key)? {
                    return Err(Error::invalid_input("Map keys must be unique."));
                }
            }
        }
    } else {
        let mut keys: Vec<&Value> = entries.iter().map(|(key, _)| key).collect();
        let mut failed = None;
        keys.sort_by(|a, b| {
            compare::order(a, b).unwrap_or_else(|error| {
                failed = Some(error);
                Ordering::Equal
            })
        });
        if let Some(error) = failed {
            return Err(error);
        }
        for pair in keys.windows(2) {
            if same(pair[0], pair[1])? {
                return Err(Error::invalid_input("Map keys must be unique."));
            }
        }
    }
    Ok(Value::Map { key: key.clone(), value: value.clone(), entries })
}
