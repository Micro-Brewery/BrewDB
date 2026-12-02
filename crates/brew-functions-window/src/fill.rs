//! Linear interpolation over a caller-ordered partition, retaining the native rounding rules.
use brew_common::{LogicalType, Result, Value};

/// The backend supplies row order and values; no sort or frame operator lives here.
pub fn fill<V: std::borrow::Borrow<Value>>(
    length: usize,
    walk: &[usize],
    returns: &LogicalType,
    value: impl Fn(usize) -> V,
    key: impl Fn(usize) -> Option<f64>,
) -> Result<Vec<Value>> {
    let mut out: Vec<Value> = (0..length).map(|row| value(row).borrow().clone()).collect();
    let keys: Vec<Option<f64>> = walk.iter().map(|&row| key(row)).collect();
    let Some(first) = keys.iter().position(Option::is_some) else {
        return Ok(out);
    };
    let last =
        keys[first..].iter().position(Option::is_none).map_or(keys.len(), |past| first + past);
    let anchors: Vec<(usize, f64, f64)> = (first..last)
        .filter_map(|at| Some((at, keys[at]?, placement(value(walk[at]).borrow())?)))
        .collect();
    if anchors.is_empty() {
        return Ok(out);
    }
    let mut behind = 0;
    for at in first..last {
        while behind < anchors.len() && anchors[behind].0 <= at {
            behind += 1;
        }
        let row = walk[at];
        if !out[row].is_null() {
            continue;
        }
        // `behind` now counts the anchors before this row, so the pair is the one on each side
        // when there is one on each side, and the two nearest on the one side when there is not.
        let (from, to) = match (behind.checked_sub(1), behind < anchors.len()) {
            (Some(before), true) => (before, behind),
            (Some(before), false) => (before.saturating_sub(1), before),
            (None, _) => (0, usize::min(1, anchors.len() - 1)),
        };
        let (_, x0, y0) = anchors[from];
        let (_, x1, y1) = anchors[to];
        out[row] = blended(y0, y1, gradient(keys[at].unwrap_or(x0), x0, x1), returns);
    }
    Ok(out)
}

/// Where a value sits on the number line that `fill` interpolates over, or nothing when it cannot
/// be an anchor.
///
/// This is the value as it is stored and not as it reads, so a `DECIMAL(10,2)` gives its unscaled
/// integer and a `DATE` gives its day count. Both sides of the ratio are measured the same way and
/// the scale cancels, so nothing is lost by it and the arithmetic stays where upstream puts it. A
/// null is not an anchor and neither is a NaN or an infinity, since a line through one of those
/// leads nowhere.
#[inline(always)]
pub fn placement(value: &Value) -> Option<f64> {
    let number = match *value {
        Value::TinyInt(held) => f64::from(held),
        Value::SmallInt(held) => f64::from(held),
        Value::Integer(held) => f64::from(held),
        Value::BigInt(held) => held as f64,
        Value::HugeInt(held) => held as f64,
        Value::UTinyInt(held) => f64::from(held),
        Value::USmallInt(held) => f64::from(held),
        Value::UInteger(held) => f64::from(held),
        Value::UBigInt(held) => held as f64,
        Value::UHugeInt(held) => held as f64,
        Value::Float(held) => f64::from(held),
        Value::Double(held) => held,
        Value::Decimal { unscaled, .. } => unscaled as f64,
        Value::Date(held) => f64::from(held),
        Value::Time(held)
        | Value::TimeTz(held)
        | Value::Timestamp(held)
        | Value::TimestampTz(held)
        | Value::TimestampS(held)
        | Value::TimestampMs(held)
        | Value::TimestampNs(held)
        | Value::TimeNs(held)
        | Value::TimestampTzNs(held) => held as f64,
        _ => return None,
    };
    number.is_finite().then_some(number)
}

/// How far along the line from `x0` to `x1` the key `x` sits, which is 0 at the first and 1 at the
/// second and outside that range on either side of them.
///
/// Two keys in the same place have no line between them and answer 0, which makes the first of the
/// two values the answer. A spread wide enough to overflow a double is measured again with both
/// ends divided by the larger of them, which upstream does as well and which keeps the ratio when
/// the difference itself will not fit.
#[inline]
pub fn gradient(x: f64, x0: f64, x1: f64) -> f64 {
    let mut den = x1 - x0;
    if den == 0.0 {
        return 0.0;
    }
    let mut num = x - x0;
    if !den.is_finite() {
        let scale = x0.abs().max(x1.abs());
        num = x / scale - x0 / scale;
        den = x1 / scale - x0 / scale;
    }
    num / den
}

/// The point at `d` along the line from `y0` to `y1`, as a value of the type the call returns.
///
/// Between the two ends the answer is truncated toward zero and past them it is rounded, which
/// looks arbitrary and is measured: upstream interpolates with a lossy cast and extrapolates by
/// casting the distance it travels, and the two casts round differently. A result the type cannot
/// hold is null rather than an error, which is upstream's answer too.
///
/// One deliberate difference from the pinned binary lives here. Upstream extrapolates by putting
/// the smaller of the two values first and negating the distance with it, comparing the values
/// rather than the keys they are ordered by, so its line runs the wrong way for any column that
/// falls as the key rises and for every descending `ORDER BY`. This reads the line in the direction
/// the keys give it, which agrees with upstream wherever the values rise and disagrees where they
/// fall. Upstream's own tests cover only the rising case, so nothing in the corpus pins the values
/// this differs on.
#[inline]
pub fn blended(y0: f64, y1: f64, d: f64, returns: &LogicalType) -> Value {
    if matches!(*returns, LogicalType::Float | LogicalType::Double) {
        // Written out this way and not as `y0 + (y1 - y0) * d`, which is the same line and not the
        // same double: upstream weighs the two ends against each other and the last bit of the
        // answer follows from that, so `fill(1.0 .. 2.0)` a third of the way along is
        // 1.3333333333333335 there and 1.3333333333333333 the other way.
        let number = y0 * (1.0 - d) + y1 * d;
        return match *returns {
            LogicalType::Float => Value::Float(number as f32),
            _ => Value::Double(number),
        };
    }
    let delta = y1 - y0;
    let number = if (0.0..=1.0).contains(&d) {
        (y0 + delta * d).trunc()
    } else {
        let offset = (delta.abs() * d.abs()).round();
        if (delta >= 0.0) == (d >= 0.0) { y0 + offset } else { y0 - offset }
    };
    seated(number, returns)
}

/// A number the line arrived at, put back into the type it came from, or null when it does not fit.
#[inline]
fn seated(number: f64, returns: &LogicalType) -> Value {
    // A double outside this range has no `i128` to round to at all, and the cast below saturates
    // rather than refusing, so the range is checked before the cast and not after it.
    if !number.is_finite() || number.abs() >= 1.701_411_834_604_692_3e38 {
        return Value::Null;
    }
    let whole = number as i128;
    let fits = |low: i128, high: i128| (low..=high).contains(&whole);
    match *returns {
        LogicalType::TinyInt if fits(i128::from(i8::MIN), i128::from(i8::MAX)) => {
            Value::TinyInt(whole as i8)
        }
        LogicalType::SmallInt if fits(i128::from(i16::MIN), i128::from(i16::MAX)) => {
            Value::SmallInt(whole as i16)
        }
        LogicalType::Integer if fits(i128::from(i32::MIN), i128::from(i32::MAX)) => {
            Value::Integer(whole as i32)
        }
        LogicalType::BigInt if fits(i128::from(i64::MIN), i128::from(i64::MAX)) => {
            Value::BigInt(whole as i64)
        }
        LogicalType::HugeInt => Value::HugeInt(whole),
        LogicalType::UTinyInt if fits(0, i128::from(u8::MAX)) => Value::UTinyInt(whole as u8),
        LogicalType::USmallInt if fits(0, i128::from(u16::MAX)) => Value::USmallInt(whole as u16),
        LogicalType::UInteger if fits(0, i128::from(u32::MAX)) => Value::UInteger(whole as u32),
        LogicalType::UBigInt if fits(0, i128::from(u64::MAX)) => Value::UBigInt(whole as u64),
        LogicalType::UHugeInt if whole >= 0 => Value::UHugeInt(whole as u128),
        LogicalType::Decimal { width, scale } if digits(whole) <= u32::from(width) => {
            Value::Decimal { unscaled: whole, width, scale }
        }
        LogicalType::Date if fits(i128::from(i32::MIN), i128::from(i32::MAX)) => {
            Value::Date(whole as i32)
        }
        _ if !fits(i128::from(i64::MIN), i128::from(i64::MAX)) => Value::Null,
        LogicalType::Time => Value::Time(whole as i64),
        LogicalType::TimeTz => Value::TimeTz(whole as i64),
        LogicalType::Timestamp => Value::Timestamp(whole as i64),
        LogicalType::TimestampS => Value::TimestampS(whole as i64),
        LogicalType::TimestampMs => Value::TimestampMs(whole as i64),
        LogicalType::TimestampNs => Value::TimestampNs(whole as i64),
        LogicalType::TimeNs => Value::TimeNs(whole as i64),
        LogicalType::TimestampTzNs => Value::TimestampTzNs(whole as i64),
        LogicalType::TimestampTz => Value::TimestampTz(whole as i64),
        // Every type the binder lets through is above, so this is the overflow arm for the ones
        // that named a range and missed it.
        _ => Value::Null,
    }
}

/// How many decimal digits an unscaled value takes, which is what a `DECIMAL` width counts.
#[inline]
fn digits(unscaled: i128) -> u32 {
    let mut left = unscaled.unsigned_abs();
    let mut counted = 1;
    while left >= 10 {
        left /= 10;
        counted += 1;
    }
    counted
}
