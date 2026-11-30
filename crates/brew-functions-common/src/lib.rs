//! Shared conversions, comparisons, selections and batch helpers.
//! No SQL name registry, function-family dispatch or instance state lives here.
#![forbid(unsafe_code)]
use brew_common::{Result, Value};
use brew_vector::Vector;
/// Apply a checked value operation, preserving constant batches and skipping nulls.
/// Native/encoded specialization remains with each migrating function family.
pub fn checked_unary(input: &Vector, op: impl Fn(Value) -> Result<Value>) -> Result<Vector> {
    let apply = |v: Value| if v.is_null() { Ok(v) } else { op(v) };
    if let Some(value) = input.constant_value() {
        return Ok(Vector::constant(
            input.logical_type().clone(),
            apply(value.clone())?,
            input.len(),
        ));
    }
    let values =
        (0..input.len()).map(|row| apply(input.value_at(row))).collect::<Result<Vec<_>>>()?;
    Vector::from_values(input.logical_type().clone(), &values)
}

/// Checked signed unary operation over native and dictionary/selection runs. No Value is built
/// on the successful native path. Other representations retain their existing value fallback.
pub fn checked_signed_unary(
    input: &Vector,
    op32: impl Fn(i32) -> Option<i32> + Copy,
    op64: impl Fn(i64) -> Option<i64> + Copy,
    overflow: impl Fn(Value) -> brew_common::Error + Copy,
) -> Result<Vector> {
    fn native(
        input: &Vector,
        data: &brew_vector::Data,
        at: impl Fn(usize) -> usize,
        op32: impl Fn(i32) -> Option<i32> + Copy,
        op64: impl Fn(i64) -> Option<i64> + Copy,
        overflow: impl Fn(Value) -> brew_common::Error + Copy,
    ) -> Result<Option<Vector>> {
        let validity = if input.never_null() {
            brew_vector::Validity::AllValid
        } else if input.own_nulls().is_some() {
            input.validity().clone()
        } else {
            brew_vector::Validity::from_iter(input.len(), |row| !input.is_null_at(row))
        };
        macro_rules! run {
            ($variant:ident, $op:ident) => {{
                let brew_vector::Data::$variant(values) = data else { return Ok(None) };
                let mut out = vec![0; input.len()];
                for (row, output) in out.iter_mut().enumerate() {
                    if validity.is_valid(row) {
                        *output =
                            $op(values[at(row)]).ok_or_else(|| overflow(input.value_at(row)))?;
                    }
                }
                Ok(Some(
                    Vector::flat(
                        input.logical_type().clone(),
                        brew_vector::Data::$variant(out.into()),
                    )?
                    .with_validity(validity),
                ))
            }};
        }
        match data {
            brew_vector::Data::Int32(_) => run!(Int32, op32),
            brew_vector::Data::Int64(_) => run!(Int64, op64),
            _ => Ok(None),
        }
    }
    if input.constant_value().is_some() {
        return checked_unary(input, |value| match value {
            Value::Integer(n) => {
                op32(n).map(Value::Integer).ok_or_else(|| overflow(Value::Integer(n)))
            }
            Value::BigInt(n) => {
                op64(n).map(Value::BigInt).ok_or_else(|| overflow(Value::BigInt(n)))
            }
            _ => Err(brew_common::Error::internal("signed batch helper used with a non-integer")),
        });
    }
    if let Some(data) = input.data()
        && let Some(answer) = native(input, data, |row| row, op32, op64, overflow)?
    {
        return Ok(answer);
    }
    if let Some((codes, values)) = input.positions()
        && let Some(data) = values.data()
        && let Some(answer) = native(input, data, |row| codes[row] as usize, op32, op64, overflow)?
    {
        return Ok(answer);
    }
    checked_unary(input, |value| match value {
        Value::Integer(n) => op32(n).map(Value::Integer).ok_or_else(|| overflow(Value::Integer(n))),
        Value::BigInt(n) => op64(n).map(Value::BigInt).ok_or_else(|| overflow(Value::BigInt(n))),
        _ => Err(brew_common::Error::internal("signed batch helper used with a non-integer")),
    })
}

pub mod cast;
pub mod compare;
pub mod fallback;
pub mod json;
pub mod logic;
pub mod map;
pub mod membership;
pub mod nested_text;
pub mod number;
pub mod peel;
pub mod prepare;
pub mod select;
pub mod shape;
pub mod sortkey;
pub mod temporal;
pub mod variant;

pub use cast::{
    cast, cast_in_time_zone, cast_value, cast_value_in_time_zone, percentage, plain_timestamp,
    row_count,
};
pub use compare::{
    Bound, Comparison, compare, compare_prepared, compare_values, mask_against, mask_selection,
    mask_within, order, order_with_nulls, rank_at, rank_within, refine, refine_prepared,
    select_against_rank, select_prepared, select_range,
};
pub use fallback::Kernel;
pub use logic::{Connective, combine, is_true};
pub use membership::{Members, in_set, select_in};
pub use peel::{Found, Lookup};
pub use prepare::Held;
pub use select::{refine as refine_flags, selection};
