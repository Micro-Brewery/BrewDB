//! Shared numeric range diagnostics; no SQL dispatch or function state.
use brew_common::{Error, LogicalType, SqlState, Value};
/// Arithmetic operation shared by numeric overflow diagnostics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    Add,
    Subtract,
    Multiply,
    Divide,
    Modulo,
}

impl Op {
    pub fn word(self) -> &'static str {
        match self {
            Self::Add => "addition",
            Self::Subtract => "subtraction",
            Self::Multiply => "multiplication",
            Self::Divide => "division",
            Self::Modulo => "modulo",
        }
    }

    pub fn symbol(self) -> &'static str {
        match self {
            Self::Add => "+",
            Self::Subtract => "-",
            Self::Multiply => "*",
            Self::Divide => "//",
            Self::Modulo => "%",
        }
    }
}

/// The overflow message, which is DuckDB's sentence down to the punctuation on the end.
///
/// There is more shape to it than there looks. The type is the physical integer rather than the SQL
/// name, a decimal prints its operands unscaled, an integer ends the sentence on `!` and a decimal
/// on `;`, a decimal subtraction is called `subtract` where everything else is called by the noun,
/// and a decimal multiplication ends on a hint instead of punctuation. All of it was measured
/// against the pinned binary, and every arithmetic message in the engine comes through here so
/// there is one place to keep it right.
pub fn overflow(op: Op, ty: &LogicalType, left: &Value, right: &Value) -> Error {
    let decimal = matches!(ty, LogicalType::Decimal { .. });
    let (left, right) = if decimal {
        (unscaled(left), unscaled(right))
    } else {
        (left.to_string(), right.to_string())
    };
    let word = if decimal && matches!(op, Op::Subtract) { "subtract" } else { op.word() };
    let error = Error::out_of_range(format!(
        "Overflow in {word} of {} ({left} {} {right}){}",
        ty.physical_name(),
        op.symbol(),
        ending(op, ty)
    ));
    integer_range(error, ty)
}

/// `error` with the text and the SQLSTATE of PostgreSQL for an integer result past the range of
/// `ty`, such as `22003 integer out of range` of `int4pl`. A type that PostgreSQL does not have
/// keeps the error as it is.
pub fn integer_range(error: Error, ty: &LogicalType) -> Error {
    let name = match ty {
        LogicalType::SmallInt => "smallint",
        LogicalType::Integer => "integer",
        LogicalType::BigInt => "bigint",
        _ => return error,
    };
    error.state(SqlState::NUMERIC_VALUE_OUT_OF_RANGE).pg(format!("{name} out of range")).unplaced()
}

/// The digits a decimal holds, rather than the number it means.
///
/// Upstream says `(999999999999 * 999999999999)` for a pair of DECIMAL(38,2) values, so the point
/// is gone from the operands the same way the scale is gone from the type name.
fn unscaled(value: &Value) -> String {
    match value {
        Value::Decimal { unscaled, .. } => unscaled.to_string(),
        other => other.to_string(),
    }
}

/// What the sentence ends on.
///
/// A decimal multiplication ends on advice rather than punctuation, and which advice depends on
/// whether there is a wider decimal to move to. At 38 digits there is not one, so the only way out
/// is to give up scale.
fn ending(op: Op, ty: &LogicalType) -> &'static str {
    let Some(width) = ty.decimal_storage() else {
        return "!";
    };
    match op {
        Op::Multiply if width == 38 => {
            ". You might want to add an explicit cast to a decimal with a smaller scale."
        }
        Op::Multiply => ". You might want to add an explicit cast to a bigger decimal.",
        _ => ";",
    }
}

/// `float_overflow_error`.
pub fn pg_overflow() -> Error {
    Error::out_of_range("value out of range: overflow")
        .state(SqlState::NUMERIC_VALUE_OUT_OF_RANGE)
        .unplaced()
}
