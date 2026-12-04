//! Shared interval field arithmetic and rounding.
use crate::common::arithmetic::{Op, overflow};
use crate::common::cast;
use crate::common::temporal::MICROS_PER_DAY;
use brew_common::{Error, LogicalType, Result, SqlState, Value};

/// Two intervals added or taken apart, which is field by field and not by length.
///
/// The order over intervals says a month is thirty days, but the arithmetic does not, because the
/// three fields mean different things once a date is involved. `INTERVAL '1 month' + INTERVAL '30
/// days'` is one month and thirty days and not two months.
///
/// The two directions fail differently, which was measured rather than assumed. Addition reports
/// the plain integer overflow, naming the physical type and the two counts, and subtraction has a
/// sentence of its own that names the field instead.
pub fn combine(left: &Value, right: &Value, subtract: bool) -> Result<Value> {
    let (
        Value::Interval { months: a_months, days: a_days, micros: a_micros },
        Value::Interval { months: b_months, days: b_days, micros: b_micros },
    ) = (left, right)
    else {
        return Err(Error::internal(format!("{left} and {right} are not two intervals")));
    };
    if subtract {
        return Ok(Value::Interval {
            months: a_months.checked_sub(*b_months).ok_or_else(|| short("months"))?,
            days: a_days.checked_sub(*b_days).ok_or_else(|| short("days"))?,
            micros: a_micros.checked_sub(*b_micros).ok_or_else(|| short("micros"))?,
        });
    }
    let whole = |a: i32, b: i32| {
        a.checked_add(b).ok_or_else(|| {
            overflow(Op::Add, &LogicalType::Integer, &Value::Integer(a), &Value::Integer(b))
                .state(SqlState::DATETIME_FIELD_OVERFLOW)
                .pg("interval out of range")
        })
    };
    Ok(Value::Interval {
        months: whole(*a_months, *b_months)?,
        days: whole(*a_days, *b_days)?,
        micros: a_micros.checked_add(*b_micros).ok_or_else(|| {
            overflow(
                Op::Add,
                &LogicalType::BigInt,
                &Value::BigInt(*a_micros),
                &Value::BigInt(*b_micros),
            )
        })?,
    })
}

/// An interval times a number or divided by one.
///
/// There are two multiplications and one division. A whole number multiplies the three fields as
/// they are and nothing moves between them, so `INTERVAL '1 month' * 3` is three months. A number
/// with a point in it goes through `spread`, and dividing always does, which is why
/// `INTERVAL '1 month' / 3` is ten days rather than nothing at all.
///
/// # Errors
///
/// If a field does not fit what holds it, in one of the three sentences upstream has for it.
pub fn scaled(left: &Value, right: &Value, divide: bool) -> Result<Value> {
    let (months, days, micros, factor) = match (left, right) {
        (Value::Interval { months, days, micros }, factor)
        | (factor, Value::Interval { months, days, micros }) => (*months, *days, *micros, factor),
        _ => return Err(Error::internal(format!("{left} and {right} are not a scale"))),
    };
    match factor {
        Value::BigInt(count) => whole(months, days, micros, *count),
        Value::Double(factor) => spread(months, days, micros, *factor, divide),
        other => Err(Error::internal(format!("{other} does not scale an interval"))),
    }
}

/// An interval times a whole number, which is three multiplications and no arithmetic between them.
///
/// The count arrives as a `BIGINT` because that is what the overload takes, and the first thing
/// upstream does with it is narrow it to the width a month count is held in, so a factor of ten
/// billion is a cast failure and not an overflow.
fn whole(months: i32, days: i32, micros: i64, count: i64) -> Result<Value> {
    let count = cast::narrow(count)?;
    let field = |value: i32| {
        value.checked_mul(count).ok_or_else(|| {
            overflow(
                Op::Multiply,
                &LogicalType::Integer,
                &Value::Integer(value),
                &Value::Integer(count),
            )
        })
    };
    Ok(Value::Interval {
        months: field(months)?,
        days: field(days)?,
        micros: micros.checked_mul(i64::from(count)).ok_or_else(|| {
            overflow(
                Op::Multiply,
                &LogicalType::BigInt,
                &Value::BigInt(micros),
                &Value::BigInt(i64::from(count)),
            )
        })?,
    })
}

/// An interval scaled by a double, where what is left over on a field moves down to the next one.
///
/// The lengths the leftovers move at are the ones the order over intervals uses, thirty days to a
/// month and twenty four hours to a day, so half of a month is fifteen days and a third of a day is
/// eight hours. Neither is a calendar answer and both are upstream's.
///
/// The month leftover is the one piece of this that is not plain arithmetic. Upstream turns it into
/// a whole number of millionths of a day before it becomes microseconds, so `INTERVAL '1 month' / 7`
/// is `4 days 06:51:25.6896` and not the `06:51:25.714286` the exact division would give. The day
/// leftover has no such step, which is why `INTERVAL '3 days' / 7` does end in `.571429`. It reads
/// like a mistake upstream, and it is copied here on purpose, because a query that answers one way
/// on one engine and another way on the other is the bug we are paid to not have.
///
/// The microseconds round half to even at the end, so half a microsecond is none and two and a half
/// are two.
#[expect(
    clippy::cast_precision_loss,
    reason = "upstream scales in a double as well, so the same digits go missing on both engines"
)]
fn spread(months: i32, days: i32, micros: i64, factor: f64, divide: bool) -> Result<Value> {
    let apply = |field: f64| if divide { field / factor } else { field * factor };
    let months = apply(f64::from(months));
    let days = apply(f64::from(days));
    let micros = apply(micros as f64);
    let millionths = (months.fract() * 30.0 * 1e6).round_ties_even();
    let day = MICROS_PER_DAY as f64;
    let spilled = millionths * (day / 1e6) + days.fract() * day;
    let carried = (spilled / day).trunc();
    Ok(Value::Interval {
        months: field(months.trunc(), divide)?,
        days: field(days.trunc() + carried, divide)?,
        micros: moment(micros + spilled - carried * day, divide)?,
    })
}

/// The sentence for a subtraction that leaves a field with no room, which names the field.
fn short(field: &str) -> Error {
    Error::out_of_range(format!("Interval {field} subtraction out of range"))
}

/// A whole double back into a month or a day count.
#[expect(clippy::cast_possible_truncation, reason = "the range is checked before the cast")]
fn field(value: f64, divide: bool) -> Result<i32> {
    if value >= f64::from(i32::MIN) && value <= f64::from(i32::MAX) {
        Ok(value as i32)
    } else {
        Err(too_big(divide))
    }
}

/// The same for the microseconds, where the top of the range is written out because `i64::MAX` as a
/// double is the power of two above it and a cast at that value saturates rather than failing.
#[expect(clippy::cast_possible_truncation, reason = "the range is checked before the cast")]
fn moment(value: f64, divide: bool) -> Result<i64> {
    const LIMIT: f64 = 9_223_372_036_854_775_808.0;
    let value = value.round_ties_even();
    if (-LIMIT..LIMIT).contains(&value) { Ok(value as i64) } else { Err(too_big(divide)) }
}

/// One sentence each for the two operators, and the punctuation on the end of them is upstream's.
fn too_big(divide: bool) -> Error {
    if divide {
        Error::out_of_range("Overflow in INTERVAL division")
    } else {
        Error::out_of_range("Overflow in multiplication of INTERVAL.")
    }
}
