//! Shared literal conversions used by registered configuration keys.
use super::text_of;
use crate::{Error, Result, Value, parse_size};
/// A byte count a value names, in either of the two ways somebody writes one.
///
/// `8MB` goes through the same parser `memory_limit` uses, so a unit means here what it means
/// there. A plain number is a count of bytes, which is the spelling a test writes and the one a
/// number with no unit can only mean.
///
/// # Errors
///
/// For text that is neither, and for a negative number.
pub fn size_of(value: &Value, name: &str) -> Result<u64> {
    if let Value::Varchar(text) = value
        && text.contains(|character: char| character.is_ascii_alphabetic())
    {
        return parse_size(text.trim());
    }
    let count = integer_of(value, "UBIGINT")?;
    u64::try_from(count)
        .map_err(|_| Error::invalid_input(format!("{name} cannot be {count}, it is a byte count")))
}

/// A value cast to a boolean by the same spellings DuckDB's boolean cast accepts.
pub fn boolean_of(value: &Value) -> Result<bool> {
    let converted = match value {
        Value::Boolean(value) => Some(*value),
        Value::TinyInt(value) => Some(*value != 0),
        Value::SmallInt(value) => Some(*value != 0),
        Value::Integer(value) => Some(*value != 0),
        Value::BigInt(value) => Some(*value != 0),
        Value::HugeInt(value) => Some(*value != 0),
        Value::UTinyInt(value) => Some(*value != 0),
        Value::USmallInt(value) => Some(*value != 0),
        Value::UInteger(value) => Some(*value != 0),
        Value::UBigInt(value) => Some(*value != 0),
        Value::Varchar(text) => match text.to_ascii_lowercase().as_str() {
            "true" | "t" | "yes" | "y" | "1" => Some(true),
            "false" | "f" | "no" | "n" | "0" => Some(false),
            _ => None,
        },
        _ => None,
    };
    converted.ok_or_else(|| {
        Error::invalid_input(format!(
            "Failed to cast value: Could not convert string '{}' to BOOL",
            text_of(value)
        ))
    })
}

/// The whole number a value names, with the pin's type name in the sentence when it is not one.
pub fn integer_of(value: &Value, wanted: &str) -> Result<i128> {
    Ok(match value {
        Value::TinyInt(count) => i128::from(*count),
        Value::SmallInt(count) => i128::from(*count),
        Value::Integer(count) => i128::from(*count),
        Value::BigInt(count) => i128::from(*count),
        Value::HugeInt(count) => *count,
        Value::UTinyInt(count) => i128::from(*count),
        Value::USmallInt(count) => i128::from(*count),
        Value::UInteger(count) => i128::from(*count),
        Value::UBigInt(count) => i128::from(*count),
        Value::Varchar(text) => text.trim().parse::<i128>().map_err(|_| {
            Error::invalid_input(format!(
                "Failed to cast value: Could not convert string '{text}' to {wanted}"
            ))
        })?,
        other => {
            return Err(Error::invalid_input(format!(
                "Failed to cast value: Could not convert {} to {wanted}",
                other.logical_type()
            )));
        }
    })
}
