//! Row selection for value windows. The caller supplies the frame order and exclusions.
use crate::window::kind::{Looks, Picks};
use brew_common::{Error, FunctionRules, Result, SqlState, Value};

/// Traverse row identities directly. The backend supplies exclusions and borrowed value access;
/// frame construction stays lazy so nth_value validates its count before any ordering work.
pub fn picked<V: std::borrow::Borrow<Value>, I: DoubleEndedIterator<Item = usize>>(
    pick: Picks,
    count: Option<&Value>,
    rules: FunctionRules,
    ignore_nulls: bool,
    rows: impl FnOnce() -> Result<I>,
    excluded: impl Fn(usize) -> bool,
    value: impl Fn(usize) -> V,
) -> Result<Value> {
    let wanted = match pick {
        Picks::First => Some(1),
        Picks::Last => None,
        Picks::Nth => {
            let written =
                count.ok_or_else(|| Error::internal("nth_value has no position argument"))?;
            if written.is_null() {
                return Ok(Value::Null);
            }
            let count = written
                .as_i64()
                .ok_or_else(|| Error::invalid_input("Argument for nth_value must be a number"))?;
            if count <= 0 && rules == FunctionRules::Postgres {
                return Err(Error::invalid_input(
                    "argument of nth_value must be greater than zero",
                )
                .state(SqlState::INVALID_ARGUMENT_FOR_NTH_VALUE)
                .unplaced());
            }
            if count <= 0 {
                return Ok(Value::Null);
            }
            Some(usize::try_from(count).unwrap_or(usize::MAX))
        }
    };
    // Count/null validation precedes frame ordering and its possible errors.
    let rows = rows()?;
    if wanted.is_none() {
        for row in rows.rev() {
            if excluded(row) {
                continue;
            }
            let value = value(row);
            let value = value.borrow();
            if ignore_nulls && value.is_null() {
                continue;
            }
            return Ok(value.clone());
        }
        return Ok(Value::Null);
    }
    let mut seen = 0;
    for row in rows {
        if excluded(row) {
            continue;
        }
        let value = value(row);
        let value = value.borrow();
        if ignore_nulls && value.is_null() {
            continue;
        }
        seen += 1;
        if wanted == Some(seen) {
            return Ok(value.clone());
        }
    }
    Ok(Value::Null)
}
/// Read an offset on the current row. A null offset produces a null, independently of default.
#[inline(always)]
pub fn offset(name: &str, written: Option<&Value>) -> Result<Option<i64>> {
    match written {
        None => Ok(Some(1)),
        Some(value) if value.is_null() => Ok(None),
        Some(value) => value
            .as_i64()
            .map(Some)
            .ok_or_else(|| Error::invalid_input(format!("Argument for {name} must be a number"))),
    }
}
/// Locate a value in partition order without copying/materializing its column.
pub fn shifted_row(
    look: Looks,
    at: usize,
    count: i64,
    length: usize,
    ignore_nulls: bool,
    is_null: impl Fn(usize) -> bool,
) -> Option<usize> {
    let back = match look {
        Looks::Back => count >= 0,
        Looks::Forward => count < 0,
    };
    let steps = usize::try_from(count.unsigned_abs()).unwrap_or(usize::MAX);
    if !ignore_nulls {
        return if back {
            at.checked_sub(steps)
        } else {
            at.checked_add(steps).filter(|&row| row < length)
        };
    }
    let mut left = steps;
    let mut row = at;
    while left > 0 {
        row = if back {
            row.checked_sub(1)?
        } else {
            row.checked_add(1).filter(|&row| row < length)?
        };
        if is_null(row) {
            continue;
        }
        left -= 1;
    }
    Some(row)
}
/// Count from a backend-selected position for a call with its own order keys.
#[inline]
pub fn shifted_target(look: Looks, from: i64, offset: i64) -> Result<i64> {
    match look {
        Looks::Forward => from.checked_add(offset).ok_or_else(|| {
            Error::out_of_range(format!("Overflow in addition of INT64 ({from} + {offset})!"))
        }),
        Looks::Back => from.checked_sub(offset).ok_or_else(|| {
            Error::out_of_range(format!("Overflow in subtraction of INT64 ({from} - {offset})!"))
        }),
    }
}
