//! Temporal vector specializations and row calculations owned by scalar functions.
use crate::common::batch::{finish, over_valid};
use crate::common::number::{approximate, integral, pow10};
use crate::common::shape::{first, identity, nulls_of, single};
use crate::common::{by_form, cast, hash};
use crate::scalar::date_time::{self, Count, Part};
use crate::scalar::execution::divided_by_zero;
use brew_common::{Error, LogicalType, Result, Value, civil_from_days, days_from_civil};
use brew_expr::function::Written;
use brew_vector::{Data, Form, Validity, Vector};
pub fn made_date<A: Fn(usize) -> usize>(
    data: &Data,
    at: A,
    base: Validity,
    rows: usize,
    returns: &LogicalType,
) -> Result<Option<Vector>> {
    let (Data::Int32(days), LogicalType::Date) = (data, returns) else {
        return Ok(None);
    };
    let out: Vec<i32> = (0..rows).map(|index| days[at(index)]).collect();
    finish(returns, Data::Int32(out.into()), base.normalize(rows))
}

pub fn made_timestamp<A: Fn(usize) -> usize>(
    data: &Data,
    at: A,
    base: Validity,
    rows: usize,
    returns: &LogicalType,
) -> Result<Option<Vector>> {
    let (Data::Int64(millis), LogicalType::Timestamp) = (data, returns) else {
        return Ok(None);
    };
    let mut out = vec![0i64; rows];
    let validity = over_valid(rows, base, |index| {
        out[index] = micros_of_millis(millis[at(index)])?;
        Ok(())
    })?;
    finish(returns, Data::Int64(out.into()), validity)
}

pub fn made_interval<A: Fn(usize) -> usize>(
    name: &str,
    data: &Data,
    at: A,
    base: Validity,
    rows: usize,
    returns: &LogicalType,
) -> Result<Option<Vector>> {
    if returns != &LogicalType::Interval {
        return Ok(None);
    }
    let unit = date_time::Unit::of(name)?;
    match data {
        Data::Float64(counts) => {
            counted(rows, base, returns, |index| unit.count(Count::Real(counts[at(index)])))
        }
        Data::Int64(counts) => counted(rows, base, returns, |index| {
            unit.count(Count::Whole(i128::from(counts[at(index)])))
        }),
        Data::Int32(counts) => counted(rows, base, returns, |index| {
            unit.count(Count::Whole(i128::from(counts[at(index)])))
        }),
        _ => Ok(None),
    }
}

pub fn counted(
    rows: usize,
    base: Validity,
    returns: &LogicalType,
    make: impl Fn(usize) -> Result<(i32, i32, i64)>,
) -> Result<Option<Vector>> {
    let mut out = vec![(0, 0, 0); rows];
    let validity = over_valid(rows, base, |index| {
        out[index] = make(index)?;
        Ok(())
    })?;
    finish(returns, Data::Interval(out.into()), validity)
}

pub fn micros_of_millis(millis: i64) -> Result<i64> {
    millis.checked_mul(1_000).ok_or_else(|| {
        Error::conversion("Could not convert Timestamp(MS) to Timestamp(US)".to_owned())
    })
}

pub fn shift_of(
    subtract: bool,
    left: &Vector,
    right: &Vector,
    returns: &LogicalType,
) -> Result<Option<Vector>> {
    let stamped = |ty: &LogicalType| {
        matches!(ty, LogicalType::Timestamp | LogicalType::TimestampTz) && ty == returns
    };
    let interval = |ty: &LogicalType| matches!(ty, LogicalType::Interval);
    let (one, other) = (left.logical_type(), right.logical_type());
    let stamp_first = if stamped(one) && interval(other) {
        true
    } else if !subtract && interval(one) && stamped(other) {
        false
    } else {
        return Ok(None);
    };
    by_form!(left, right, shift_runs, subtract, stamp_first, left, right, returns)
}

pub fn stamp_seconds(stamp: i64, count: i64) -> Result<i64> {
    const EXACT: u64 = (1 << 53) / date_time::MICROS_PER_SECOND.unsigned_abs();
    if count.unsigned_abs() <= EXACT {
        return date_time::nudged_stamp(stamp, count * date_time::MICROS_PER_SECOND);
    }
    #[expect(clippy::cast_precision_loss, reason = "the double is what the cast would have made")]
    let (_, _, micros) = date_time::interval("to_seconds", Count::Real(count as f64))?;
    date_time::nudged_stamp(stamp, micros)
}

pub fn stamp_seconds_of(
    stamp: &Vector,
    count: &Vector,
    returns: &LogicalType,
) -> Result<Option<Vector>> {
    if returns != &LogicalType::Timestamp || stamp.logical_type() != &LogicalType::Timestamp {
        return Ok(None);
    }
    let opened = opened_integer(count)?;
    let count = opened.as_ref().unwrap_or(count);
    by_form!(stamp, count, stamp_seconds_runs, stamp, count, returns)
}

fn opened_integer(side: &Vector) -> Result<Option<Vector>> {
    let readable = side.data().is_some()
        || side.constant_value().is_some()
        || side.positions().is_some_and(|(_, values)| values.data().is_some());
    if readable || !side.logical_type().is_integer() {
        return Ok(None);
    }
    side.opened().map(Some)
}

fn stamp_seconds_quick(out: &mut [i64], row: impl Fn(usize) -> (i64, i64)) -> bool {
    const EXACT: i64 = (1 << 53) / date_time::MICROS_PER_SECOND;
    let held = date_time::OLDEST_TIMESTAMP..=date_time::NEWEST_TIMESTAMP;
    let mut wild = false;
    for (index, slot) in out.iter_mut().enumerate() {
        let (stamp, count) = row(index);
        let (moved, over) = stamp.overflowing_add(count.wrapping_mul(date_time::MICROS_PER_SECOND));
        wild |= over
            | !(-EXACT..=EXACT).contains(&count)
            | !held.contains(&stamp)
            | !held.contains(&moved);
        *slot = moved;
    }
    !wild
}

fn stamp_seconds_runs<S, C>(
    stamps: &Data,
    at_stamp: S,
    counts: &Data,
    at_count: C,
    stamp: &Vector,
    count: &Vector,
    returns: &LogicalType,
) -> Result<Option<Vector>>
where
    S: Fn(usize) -> usize,
    C: Fn(usize) -> usize,
{
    let Data::Int64(stamps) = stamps else {
        return Ok(None);
    };
    let rows = stamp.len();
    let base = nulls_of(stamp).and(&nulls_of(count), rows);
    let mut out = vec![0i64; rows];
    macro_rules! over {
        ($counts:expr) => {
            if matches!(base, Validity::AllValid)
                && stamp_seconds_quick(&mut out, |index| {
                    (stamps[at_stamp(index)], i64::from($counts[at_count(index)]))
                })
            {
                Validity::AllValid
            } else {
                over_valid(rows, base, |index| {
                    let seconds = i64::from($counts[at_count(index)]);
                    out[index] = stamp_seconds(stamps[at_stamp(index)], seconds)?;
                    Ok(())
                })?
            }
        };
    }
    let validity = match counts {
        Data::Int64(counts) => over!(counts),
        Data::Int32(counts) => over!(counts),
        Data::Int16(counts) => over!(counts),
        Data::Int8(counts) => over!(counts),
        Data::UInt32(counts) => over!(counts),
        Data::UInt16(counts) => over!(counts),
        Data::UInt8(counts) => over!(counts),
        _ => return Ok(None),
    };
    finish(returns, Data::Int64(out.into()), validity)
}

pub fn count_of(
    subtract: bool,
    left: &Vector,
    right: &Vector,
    returns: &LogicalType,
) -> Result<Option<Vector>> {
    if returns != &LogicalType::Date {
        return Ok(None);
    }
    let date_first = match (left.logical_type(), right.logical_type()) {
        (LogicalType::Date, LogicalType::Integer) => true,
        (LogicalType::Integer, LogicalType::Date) if !subtract => false,
        _ => return Ok(None),
    };
    let (opened_left, opened_right) = (opened_integer(left)?, opened_integer(right)?);
    let left = opened_left.as_ref().unwrap_or(left);
    let right = opened_right.as_ref().unwrap_or(right);
    by_form!(left, right, count_runs, subtract, date_first, left, right, returns)
}

#[expect(
    clippy::too_many_arguments,
    reason = "two sides with an index each, the direction, which side is the date, and the \
              vectors and type the answer is built from"
)]
fn count_runs<L, R>(
    one: &Data,
    at_left: L,
    other: &Data,
    at_right: R,
    subtract: bool,
    date_first: bool,
    left: &Vector,
    right: &Vector,
    returns: &LogicalType,
) -> Result<Option<Vector>>
where
    L: Fn(usize) -> usize,
    R: Fn(usize) -> usize,
{
    let (Data::Int32(one), Data::Int32(other)) = (one, other) else {
        return Ok(None);
    };
    let rows = left.len();
    let base = nulls_of(left).and(&nulls_of(right), rows);
    let mut out = vec![0i32; rows];
    let validity = over_valid(rows, base, |index| {
        let (day, count) = if date_first {
            (one[at_left(index)], other[at_right(index)])
        } else {
            (other[at_right(index)], one[at_left(index)])
        };
        let count = i64::from(count);
        out[index] = date_time::shifted_days(day, 0, if subtract { -count } else { count })?;
        Ok(())
    })?;
    finish(returns, Data::Int32(out.into()), validity)
}

#[expect(
    clippy::too_many_arguments,
    reason = "two sides with an index each, the direction, which side is the timestamp, and the \
              vectors and type the answer is built from"
)]
fn shift_runs<L, R>(
    one: &Data,
    at_left: L,
    other: &Data,
    at_right: R,
    subtract: bool,
    stamp_first: bool,
    left: &Vector,
    right: &Vector,
    returns: &LogicalType,
) -> Result<Option<Vector>>
where
    L: Fn(usize) -> usize,
    R: Fn(usize) -> usize,
{
    let rows = left.len();
    let base = nulls_of(left).and(&nulls_of(right), rows);
    let out = match (stamp_first, one, other) {
        (true, Data::Int64(stamps), Data::Interval(intervals)) => {
            shifted(stamps, at_left, intervals, at_right, subtract, base, rows)?
        }
        (false, Data::Interval(intervals), Data::Int64(stamps)) => {
            shifted(stamps, at_right, intervals, at_left, subtract, base, rows)?
        }
        _ => return Ok(None),
    };
    let (out, validity) = out;
    finish(returns, Data::Int64(out.into()), validity)
}

fn shifted<S, I>(
    stamps: &[i64],
    at_stamp: S,
    intervals: &[(i32, i32, i64)],
    at_interval: I,
    subtract: bool,
    base: Validity,
    rows: usize,
) -> Result<(Vec<i64>, Validity)>
where
    S: Fn(usize) -> usize,
    I: Fn(usize) -> usize,
{
    let sign = if subtract { -1 } else { 1 };
    let mut out = vec![0i64; rows];
    let validity = over_valid(rows, base, |index| {
        let (months, days, micros) = intervals[at_interval(index)];
        out[index] = date_time::shifted_stamp(
            stamps[at_stamp(index)],
            i64::from(months) * sign,
            i64::from(days) * sign,
            i128::from(micros) * i128::from(sign),
        )?;
        Ok(())
    })?;
    Ok((out, validity))
}

pub fn date_of(
    name: &str,
    spec: &Vector,
    when: &Vector,
    returns: &LogicalType,
    rows: usize,
) -> Result<Option<Vector>> {
    let Some(Value::Varchar(spelling)) = spec.constant_value() else {
        return Ok(None);
    };
    let truncating = name == "date_trunc";
    // A truncation keeps the type it was given, and a part is a bigint or the double the two
    // fractional parts make it. Anything else is a cast the binder put there, which the row at a
    // time path handles and counts.
    if truncating {
        // A date truncates to the date or to its midnight, which is what the binder asks for.
        let midnight =
            *returns == LogicalType::Timestamp && *when.logical_type() == LogicalType::Date;
        if returns != when.logical_type() && !midnight {
            return Ok(None);
        }
    } else if !matches!(returns, LogicalType::BigInt | LogicalType::Double) {
        return Ok(None);
    }
    let part = Part::parse(spelling)?;
    // An interval has no calendar in it, so it has fewer parts than a date does, and the check is
    // here rather than in the loop because it is the same answer on every row.
    let part = match when.logical_type() {
        LogicalType::Interval if !truncating => part.of_an_interval(spelling)?,
        _ => part,
    };
    let base = nulls_of(when).and(&nulls_of(spec), rows);
    match when.form() {
        Form::Flat => {
            let Some(data) = when.data() else {
                return Ok(None);
            };
            if holds_infinity(data) {
                return Ok(None);
            }
            date_runs(part, data, identity, base, rows, returns, when, truncating)
        }
        Form::Dictionary | Form::Rle => {
            let Some((codes, values)) = when.positions() else {
                return Ok(None);
            };
            if codes.len() < rows {
                return Ok(None);
            }
            let Some(data) = values.data() else {
                return Ok(None);
            };
            if holds_infinity(data) {
                return Ok(None);
            }
            let at = move |index: usize| codes[index] as usize;
            date_runs(part, data, at, base, rows, returns, when, truncating)
        }
        // No constant arm, because the part is constant in every query that reaches this at all and
        // a constant date under a constant part is one row of work that `call` has already done.
        _ => Ok(None),
    }
}

fn holds_infinity(data: &Data) -> bool {
    match data {
        Data::Int32(days) => days.iter().any(|&day| date_time::infinite_day(day)),
        Data::Int64(micros) => micros.iter().any(|&stamp| date_time::infinite_stamp(stamp)),
        _ => false,
    }
}

fn clock<const PERIOD: i64, const UNIT: i64>(
    micros: &[i64],
    at: &impl Fn(usize) -> usize,
    base: Validity,
    out: &mut [i64],
) -> Result<Validity> {
    over_valid(out.len(), base, |index| {
        out[index] = micros[at(index)].rem_euclid(PERIOD) / UNIT;
        Ok(())
    })
}

fn floored<const UNIT: i64>(
    micros: &[i64],
    at: &impl Fn(usize) -> usize,
    base: Validity,
    out: &mut [i64],
) -> Result<Validity> {
    over_valid(out.len(), base, |index| {
        let value = micros[at(index)];
        out[index] = value - value.rem_euclid(UNIT);
        Ok(())
    })
}

#[expect(
    clippy::too_many_arguments,
    reason = "the part, the days or microseconds and their mapping, the nulls, the row count, the \
              type of the answer, the vector whose type picks the arm and which of the two \
              functions this is"
)]
fn date_runs<A: Fn(usize) -> usize>(
    part: Part,
    data: &Data,
    at: A,
    base: Validity,
    rows: usize,
    returns: &LogicalType,
    when: &Vector,
    truncating: bool,
) -> Result<Option<Vector>> {
    // A part that is read rather than truncated comes back as the type the binder decided, which is
    // a double when the part carries a fraction and a double as well when the specifier was not a
    // constant it could look at. So the reading arms come in pairs.
    let doubled = *returns == LogicalType::Double && !truncating;
    match (when.logical_type(), data, truncating) {
        (LogicalType::Date, Data::Int32(days), false) if doubled => {
            let mut out = vec![0f64; rows];
            let validity = over_valid(rows, base, |index| {
                out[index] = part.double_of_days(days[at(index)])?;
                Ok(())
            })?;
            finish(returns, Data::Float64(out.into()), validity)
        }
        (LogicalType::Timestamp, Data::Int64(micros), false) if doubled => {
            let mut out = vec![0f64; rows];
            let validity = over_valid(rows, base, |index| {
                out[index] = part.double_of_micros(micros[at(index)])?;
                Ok(())
            })?;
            finish(returns, Data::Float64(out.into()), validity)
        }
        (LogicalType::Interval, Data::Interval(fields), false) if doubled => {
            let mut out = vec![0f64; rows];
            let validity = over_valid(rows, base, |index| {
                let (months, days, micros) = fields[at(index)];
                out[index] = part.double_of_interval(months, days, micros)?;
                Ok(())
            })?;
            finish(returns, Data::Float64(out.into()), validity)
        }
        (LogicalType::Date, Data::Int32(days), false) => {
            let mut out = vec![0i64; rows];
            // The dates read out once into a column of their own, which both passes then go
            // through in order. The years under a null are worked out with the rest, since they
            // cannot fail, and then put back to the zero every other path leaves there.
            let read: Vec<i32> = if part == Part::Year {
                (0..rows).map(|index| days[at(index)]).collect()
            } else {
                Vec::new()
            };
            let validity = if part == Part::Year
                && let Some(years) = Years::over(read.iter().copied())
            {
                years.fill(&read, &mut out);
                match &base {
                    Validity::AllValid => {}
                    Validity::AllInvalid => out.fill(0),
                    Validity::Mask(mask) => {
                        for (index, year) in out.iter_mut().enumerate() {
                            if !mask.get(index) {
                                *year = 0;
                            }
                        }
                    }
                }
                if rows == 0 { Validity::AllValid } else { base.normalize(rows) }
            } else {
                over_valid(rows, base, |index| {
                    out[index] = part.of_days(days[at(index)])?;
                    Ok(())
                })?
            };
            finish(returns, Data::Int64(out.into()), validity)
        }
        (LogicalType::Date, Data::Int32(days), true) if *returns == LogicalType::Timestamp => {
            let mut out = vec![0i64; rows];
            let validity = over_valid(rows, base, |index| {
                out[index] = date_time::checked_midnight(part.truncate_days(days[at(index)])?)?;
                Ok(())
            })?;
            finish(returns, Data::Int64(out.into()), validity)
        }
        (LogicalType::Date, Data::Int32(days), true) => {
            let mut out = vec![0i32; rows];
            let validity = over_valid(rows, base, |index| {
                out[index] = part.truncate_days(days[at(index)])?;
                Ok(())
            })?;
            finish(returns, Data::Int32(out.into()), validity)
        }
        (LogicalType::Timestamp, Data::Int64(micros), false) => {
            let mut out = vec![0i64; rows];
            let validity = match part {
                Part::Hour => {
                    clock::<{ date_time::MICROS_PER_DAY }, { date_time::MICROS_PER_HOUR }>(
                        micros, &at, base, &mut out,
                    )?
                }
                Part::Minute => clock::<
                    { date_time::MICROS_PER_HOUR },
                    { date_time::MICROS_PER_MINUTE },
                >(micros, &at, base, &mut out)?,
                Part::Second => clock::<
                    { date_time::MICROS_PER_MINUTE },
                    { date_time::MICROS_PER_SECOND },
                >(micros, &at, base, &mut out)?,
                _ => over_valid(rows, base, |index| {
                    out[index] = part.of_micros(micros[at(index)])?;
                    Ok(())
                })?,
            };
            finish(returns, Data::Int64(out.into()), validity)
        }
        (LogicalType::Timestamp, Data::Int64(micros), true) => {
            let mut out = vec![0i64; rows];
            let validity = match part {
                Part::Microsecond => floored::<1>(micros, &at, base, &mut out)?,
                Part::Millisecond => floored::<1_000>(micros, &at, base, &mut out)?,
                Part::Second | Part::Epoch => {
                    floored::<{ date_time::MICROS_PER_SECOND }>(micros, &at, base, &mut out)?
                }
                Part::Minute => {
                    floored::<{ date_time::MICROS_PER_MINUTE }>(micros, &at, base, &mut out)?
                }
                Part::Hour => {
                    floored::<{ date_time::MICROS_PER_HOUR }>(micros, &at, base, &mut out)?
                }
                _ => over_valid(rows, base, |index| {
                    out[index] = part.truncate_micros(micros[at(index)])?;
                    Ok(())
                })?,
            };
            finish(returns, Data::Int64(out.into()), validity)
        }
        (LogicalType::Interval, Data::Interval(fields), false) => {
            let mut out = vec![0i64; rows];
            let validity = over_valid(rows, base, |index| {
                let (months, days, micros) = fields[at(index)];
                out[index] = part.of_interval(months, days, micros)?;
                Ok(())
            })?;
            finish(returns, Data::Int64(out.into()), validity)
        }
        (LogicalType::Interval, Data::Interval(fields), true) => {
            let mut out = vec![(0i32, 0i32, 0i64); rows];
            let validity = over_valid(rows, base, |index| {
                let (months, days, micros) = fields[at(index)];
                out[index] = part.truncate_interval(months, days, micros)?;
                Ok(())
            })?;
            finish(returns, Data::Interval(out.into()), validity)
        }
        _ => Ok(None),
    }
}

fn clock_part(part: Part, micros: i64, doubled: bool) -> Value {
    let whole = match part {
        Part::Epoch if doubled => return Value::Double(micros as f64 / 1_000_000.0),
        Part::Hour => micros / 3_600_000_000,
        Part::Minute => micros / 60_000_000 % 60,
        Part::Second => micros / 1_000_000 % 60,
        Part::Epoch => micros / 1_000_000,
        Part::Millisecond => micros / 1_000 % 60_000,
        Part::Microsecond => micros % 60_000_000,
        _ => 0,
    };
    if doubled { Value::Double(whole as f64) } else { Value::BigInt(whole) }
}

pub fn date_value(name: &str, spec: &Value, when: &Value, returns: &LogicalType) -> Result<Value> {
    let Value::Varchar(spelling) = spec else {
        return Err(Error::internal(format!("{name} of a {} part", spec.logical_type())));
    };
    let part = Part::parse(spelling)?;
    // An infinity has no calendar fields, so every part of it is null and truncating it leaves it
    // where it is. The part is still parsed first, so a misspelled one is refused the same way.
    let infinite = match when {
        Value::Date(days) => date_time::infinite_day(*days),
        Value::Timestamp(micros) | Value::TimestampTz(micros) => date_time::infinite_stamp(*micros),
        _ => false,
    };
    // A date truncated for a timestamp answer is its midnight, the infinities included, and a
    // midnight past the end of the timestamps is refused.
    let midnight = |days: i32| match returns {
        LogicalType::Timestamp => date_time::checked_midnight(days).map(Value::Timestamp),
        _ => Ok(Value::Date(days)),
    };
    if infinite {
        return Ok(match (name == "date_trunc", when) {
            (true, Value::Date(days)) => midnight(*days)?,
            (true, _) => when.clone(),
            (false, _) => Value::Null,
        });
    }
    let doubled = *returns == LogicalType::Double;
    // A nanosecond time answers the parts a time does from its microseconds, cut rather than
    // rounded, which is how the pin gets 86399.999999 for the epoch of 23:59:59.999999999.
    if let Value::TimeNs(nanos) = when
        && name != "date_trunc"
    {
        let timed = matches!(
            part,
            Part::Hour
                | Part::Minute
                | Part::Second
                | Part::Millisecond
                | Part::Microsecond
                | Part::Epoch
                | Part::Timezone
                | Part::TimezoneHour
                | Part::TimezoneMinute
        );
        if !timed {
            return Err(Error::not_implemented(format!(
                "\"time_ns\" units \"{spelling}\" not recognized"
            )));
        }
        return Ok(clock_part(part, nanos / 1_000, doubled));
    }
    // A time of day is read as the moment it is on the first day of 1970, which gives the pin's
    // answer for the six parts a time has. The rest are refused in the pin's words, since a time
    // is on no day at all.
    // A zoned time answers the same six from its own time of day, read where it was written, and
    // the three zone parts from its offset, which is `-19800`, `-5` and `-30` for `-05:30`.
    if let Value::TimeTz(key) = when
        && name != "date_trunc"
    {
        let micros = brew_common::time_tz::micros(*key);
        let offset = i64::from(brew_common::time_tz::offset(*key));
        let whole = match part {
            Part::Epoch if doubled => {
                return Ok(Value::Double(micros as f64 / 1_000_000.0));
            }
            Part::Hour => micros / 3_600_000_000,
            Part::Minute => micros / 60_000_000 % 60,
            Part::Second => micros / 1_000_000 % 60,
            Part::Millisecond => micros / 1_000 % 60_000,
            Part::Microsecond => micros % 60_000_000,
            Part::Timezone => offset,
            Part::TimezoneHour => offset / 3_600,
            Part::TimezoneMinute => offset / 60 % 60,
            _ => {
                return Err(Error::not_implemented(format!(
                    "\"time with time zone\" units \"{spelling}\" not recognized"
                )));
            }
        };
        return Ok(if doubled { Value::Double(whole as f64) } else { Value::BigInt(whole) });
    }
    let when = &match when {
        Value::Time(micros) if name != "date_trunc" => {
            let timed = matches!(
                part,
                Part::Hour
                    | Part::Minute
                    | Part::Second
                    | Part::Millisecond
                    | Part::Microsecond
                    | Part::Epoch
                    | Part::Timezone
                    | Part::TimezoneHour
                    | Part::TimezoneMinute
            );
            if !timed {
                return Err(Error::not_implemented(format!(
                    "\"time\" units \"{spelling}\" not recognized"
                )));
            }
            return Ok(clock_part(part, *micros, doubled));
        }
        other => other.clone(),
    };
    match (name == "date_trunc", when) {
        (false, Value::Date(days)) if doubled => part.double_of_days(*days).map(Value::Double),
        (false, Value::Timestamp(micros) | Value::TimestampTz(micros)) if doubled => {
            part.double_of_micros(*micros).map(Value::Double)
        }
        (false, Value::Interval { months, days, micros }) if doubled => part
            .of_an_interval(spelling)?
            .double_of_interval(*months, *days, *micros)
            .map(Value::Double),
        (false, Value::Date(days)) => part.of_days(*days).map(Value::BigInt),
        (false, Value::Timestamp(micros) | Value::TimestampTz(micros)) => {
            part.of_micros(*micros).map(Value::BigInt)
        }
        (false, Value::Interval { months, days, micros }) => {
            part.of_an_interval(spelling)?.of_interval(*months, *days, *micros).map(Value::BigInt)
        }
        (true, Value::Date(days)) => part.truncate_days(*days).and_then(midnight),
        (true, Value::Timestamp(micros)) => part.truncate_micros(*micros).map(Value::Timestamp),
        // The truncation comes back zoned, because `date_trunc` answers the type it was handed and
        // the plan holds that type next to the value. Which moment it lands on is the calendar's
        // question and so is the session time zone's, the same as the shift in `date_time`.
        (true, Value::TimestampTz(micros)) => part.truncate_micros(*micros).map(Value::TimestampTz),
        (true, Value::Interval { months, days, micros }) => {
            let (months, days, micros) = part.truncate_interval(*months, *days, *micros)?;
            Ok(Value::Interval { months, days, micros })
        }
        // DuckDB has overloads for a time and for a timestamp with a time zone as well, and refuses
        // anything else at binding. This refuses the same set a step later, because the signature
        // table has one row per name and no way to say which types the row accepts.
        _ => Err(Error::binder(format!(
            "No function matches the given name and argument types '{name}(VARCHAR, {})'. You might need to add explicit type casts.",
            when.logical_type()
        ))),
    }
}

pub fn made_date_value(days: &Value) -> Result<Value> {
    let Some(days) = days.as_i64() else {
        return Err(Error::internal(format!("make_date of a {}", days.logical_type())));
    };
    let fitted = i32::try_from(days)
        .map_err(|_| Error::conversion(format!("Date out of range: {days} days")))?;
    Ok(Value::Date(fitted))
}

pub fn made_civil_value(year: &Value, month: &Value, day: &Value) -> Result<Value> {
    let (Some(year), Some(month), Some(day)) = (year.as_i64(), month.as_i64(), day.as_i64()) else {
        return Err(Error::internal("make_date of something that is not three numbers"));
    };
    let out_of_range = || Error::conversion(format!("Date out of range: {year}-{month}-{day}"));
    let (fitted, month, day) = match (i32::try_from(year), u32::try_from(month), u32::try_from(day))
    {
        (Ok(year), Ok(month), Ok(day)) => (year, month, day),
        _ => return Err(out_of_range()),
    };
    if !(1..=12).contains(&month) || day == 0 {
        return Err(out_of_range());
    }
    let days = days_from_civil(fitted, month, day);
    // The two ends of the range are the infinities, so a date that lands on one is out of range.
    if date_time::infinite_day(days) || civil_from_days(days) != (fitted, month, day) {
        return Err(out_of_range());
    }
    Ok(Value::Date(days))
}

pub fn interval_value(name: &str, count: &Value) -> Result<Value> {
    let count = match count {
        Value::Double(real) => Count::Real(*real),
        other => match integral(other) {
            Some(whole) => Count::Whole(whole),
            None => return Err(Error::internal(format!("{name} of a {}", other.logical_type()))),
        },
    };
    let (months, days, micros) = date_time::interval(name, count)?;
    Ok(Value::Interval { months, days, micros })
}

pub fn truncated(value: &Value) -> Result<Value> {
    match value {
        Value::Float(real) => Ok(Value::Float(real.trunc())),
        Value::Double(real) => Ok(Value::Double(real.trunc())),
        Value::Decimal { unscaled, width, scale } => {
            let step = pow10(*scale);
            Ok(Value::Decimal { unscaled: unscaled / step * step, width: *width, scale: *scale })
        }
        _ if integral(value).is_some() => Ok(value.clone()),
        _ => Err(Error::not_implemented(format!("trunc of a {}", value.logical_type()))),
    }
}

pub fn made_timestamp_value(millis: &Value) -> Result<Value> {
    let Some(millis) = millis.as_i64() else {
        return Err(Error::internal(format!("epoch_ms of a {}", millis.logical_type())));
    };
    micros_of_millis(millis).map(Value::Timestamp)
}
pub fn value(
    name: &str,
    args: &[Value],
    returns: &LogicalType,
    written: Written<'_>,
) -> Result<Value> {
    if args.iter().any(Value::is_null) {
        return Ok(Value::Null);
    }
    if let ("__brew_stamp_seconds", [Value::Timestamp(stamp), count]) = (name, args) {
        return stamp_seconds(*stamp, count.as_i64().unwrap_or_default()).map(Value::Timestamp);
    }
    if let ("isinf" | "isfinite", [value]) = (name, args) {
        let infinite = match value {
            Value::Date(day) => date_time::infinite_day(*day),
            Value::Timestamp(stamp) | Value::TimestampTz(stamp) => {
                date_time::infinite_stamp(*stamp)
            }
            _ => return Err(Error::internal("non-temporal infinity test")),
        };
        return Ok(Value::Boolean(infinite == (name == "isinf")));
    }
    match (name, args) {
        ("-", [only @ Value::Interval { .. }]) => date_time::negated(only),
        ("not", [only]) => match only.as_bool() {
            Some(held) => Ok(Value::Boolean(!held)),
            None => Err(Error::internal(format!("not of a {}", only.logical_type()))),
        },
        // Date arithmetic is above the numeric arithmetic because the two share a spelling, and
        // it is the argument types that tell them apart, the same way the signature does it.
        ("+" | "-", [left, right]) if date_time::is_shift(left, right) => {
            date_time::shift(left, right, name == "-")
        }
        ("+" | "-", [left @ Value::Interval { .. }, right @ Value::Interval { .. }]) => {
            date_time::combine(left, right, name == "-")
        }
        ("+" | "-", [left, right]) if date_time::is_counted(left, right) => {
            date_time::counted(left, right, name == "-")
        }
        ("-", [left @ Value::Date(_), right @ Value::Date(_)])
        | ("-", [left @ Value::Timestamp(_), right @ Value::Timestamp(_)])
        | ("-", [left @ Value::TimestampTz(_), right @ Value::TimestampTz(_)]) => {
            date_time::apart(left, right)
        }
        ("+", [left, right]) if date_time::is_joined(left, right) => date_time::joined(left, right),
        // The zero divisor is caught here rather than inside the scaling, because this is where
        // the written expression is and the sentence names the expression rather than the values.
        ("/", [left, right])
            if date_time::is_scale(left, right) && approximate(right) == Some(0.0) =>
        {
            // The symbol is a single slash and not [`Op::Divide`]'s double one, since this is
            // the one division by zero `/` reports rather than answering an infinity.
            Err(divided_by_zero(written, "/", left, right))
        }
        ("*" | "/", [left, right]) if date_time::is_scale(left, right) => {
            date_time::scaled(left, right, name == "/")
        }
        ("date_part", [Value::List { values, .. }, when]) => {
            let LogicalType::Struct(fields) = returns else {
                return Err(Error::internal(format!("date_part of a list returning {returns}")));
            };
            let mut parts = Vec::with_capacity(fields.len());
            for (spec, field) in values.iter().zip(fields) {
                parts.push((field.name.clone(), date_value(name, spec, when, &field.ty)?));
            }
            Ok(Value::Struct(parts))
        }
        ("date_part" | "date_trunc", [spec, when]) => date_value(name, spec, when, returns),
        ("age", [later, earlier]) => date_time::age(later, earlier),
        ("trunc", [only]) => truncated(only),
        (_, [count]) if date_time::is_interval(name) => interval_value(name, count),
        ("make_date", [Value::Struct(fields)]) => {
            let field = |wanted: &str| {
                fields.iter().find(|(name, _)| name.eq_ignore_ascii_case(wanted)).map(|(_, v)| v)
            };
            let (Some(year), Some(month), Some(day)) =
                (field("year"), field("month"), field("day"))
            else {
                return Err(Error::internal("make_date of a struct without a year, month and day"));
            };
            if [year, month, day].iter().any(|value| value.is_null()) {
                return Ok(Value::Null);
            }
            // The fields are read as INTEGERs, so one too wide for that is refused as the cast.
            for value in [year, month, day] {
                cast::narrow(value.as_i64().unwrap_or_default())?;
            }
            made_civil_value(year, month, day)
        }
        ("make_date", [days]) => made_date_value(days),
        ("make_date", [year, month, day]) => made_civil_value(year, month, day),
        ("dayname" | "monthname" | "last_day" | "nanosecond" | "epoch_us" | "epoch_ns", [when]) => {
            date_time::read_off(name, when)
        }
        ("epoch_ms", [when]) if *returns == LogicalType::BigInt => date_time::read_off(name, when),
        ("strftime", [left, right]) => crate::scalar::strftime::value(left, right),
        ("time_bucket", [_, _] | [_, _, _]) => crate::scalar::time_bucket::value(args),
        (
            "make_time" | "make_timestamp" | "make_timestamp_ns" | "make_timestamp_ms"
            | "make_timestamptz" | "to_timestamp",
            _,
        ) => crate::scalar::make_time::value(name, args),
        ("normalized_interval", [Value::Interval { months, days, micros }]) => {
            Ok(hash::normalized_interval(*months, *days, *micros))
        }
        ("date_diff" | "datediff" | "date_sub" | "datesub", [part, start, end]) => {
            crate::scalar::date_diff::value(name, part, start, end)
        }
        ("strptime" | "try_strptime", [text, format]) => {
            crate::scalar::strptime::value(text, format, returns, name == "strptime")
        }
        ("epoch_ms", [millis]) => made_timestamp_value(millis),
        _ => Err(Error::not_implemented(format!(
            "the {name} temporal function with {} arguments",
            args.len()
        ))),
    }
}

pub fn call<V: AsRef<Vector>>(
    name: &str,
    args: &[V],
    returns: &LogicalType,
    written: Written<'_>,
) -> Result<Vector> {
    let rows = args.first().map_or(0, |v| v.as_ref().len());
    if rows == 0 {
        return Vector::from_values(returns.clone(), &[]);
    }
    if matches!(
        name,
        "strftime"
            | "date_diff"
            | "datediff"
            | "date_sub"
            | "datesub"
            | "strptime"
            | "try_strptime"
    ) {
        let refs: Vec<&Vector> = args.iter().map(AsRef::as_ref).collect();
        if name == "strftime"
            && let Some(v) = crate::scalar::strftime::vectorized(&refs, rows)?
        {
            return Ok(v);
        }
        if matches!(name, "date_diff" | "datediff" | "date_sub" | "datesub")
            && let Some(v) = crate::scalar::date_diff::vectorized(name, &refs, returns, rows)?
        {
            return Ok(v);
        }
        if matches!(name, "strptime" | "try_strptime")
            && let Some(v) =
                crate::scalar::strptime::vectorized(&refs, returns, name == "strptime", rows)?
        {
            return Ok(v);
        }
    }
    if args.iter().all(|v| v.as_ref().form() == Form::Constant) {
        let values = args.iter().map(|v| v.as_ref().try_value_at(0)).collect::<Result<Vec<_>>>()?;
        return Ok(Vector::constant(
            returns.clone(),
            value(name, &values, returns, written)?,
            rows,
        ));
    }
    if let Some(answer) = specialized(name, args, returns, rows)? {
        return Ok(answer);
    }
    let left = args.first().map_or(Form::Flat, |v| v.as_ref().form());
    crate::common::fallback::record(
        crate::common::fallback::Kernel::Scalar,
        left,
        args.get(1).map_or(left, |v| v.as_ref().form()),
    );
    let mut output = Vec::with_capacity(rows);
    let mut row = Vec::with_capacity(args.len());
    // row at a time: this is the original counted value fallback for unspecialized layouts.
    for at in 0..rows {
        row.clear();
        for arg in args {
            row.push(arg.as_ref().try_value_at(at)?);
        }
        output.push(value(name, &row, returns, written)?);
    }
    Vector::from_values(returns.clone(), &output)
}
fn specialized<V: AsRef<Vector>>(
    name: &str,
    args: &[V],
    returns: &LogicalType,
    rows: usize,
) -> Result<Option<Vector>> {
    if let [left, right] = args {
        let (left, right) = (left.as_ref(), right.as_ref());
        if matches!(name, "+" | "-") {
            if let Some(v) = shift_of(name == "-", left, right, returns)? {
                return Ok(Some(v));
            }
            if let Some(v) = count_of(name == "-", left, right, returns)? {
                return Ok(Some(v));
            }
        }
        if name == "__brew_stamp_seconds" {
            return stamp_seconds_of(left, right, returns);
        }
        if matches!(name, "date_part" | "date_trunc") {
            return date_of(name, left, right, returns, rows);
        }
    }
    let [arg] = args else {
        return Ok(None);
    };
    let arg = arg.as_ref();
    let base = nulls_of(arg);
    let on = |data: &Data, at: fn(usize) -> usize| {
        unary_data(name, data, at, base.clone(), rows, returns)
    };
    match arg.form() {
        Form::Flat => match arg.data() {
            Some(data) => on(data, identity),
            None => Ok(None),
        },
        Form::Dictionary | Form::Rle => {
            let Some((codes, values)) = arg.positions() else {
                return Ok(None);
            };
            if codes.len() < rows {
                return Ok(None);
            }
            let Some(data) = values.data() else {
                return Ok(None);
            };
            unary_data(name, data, |i| codes[i] as usize, base, rows, returns)
        }
        _ => Ok(None),
    }
}
fn unary_data<A: Fn(usize) -> usize>(
    name: &str,
    data: &Data,
    at: A,
    base: Validity,
    rows: usize,
    returns: &LogicalType,
) -> Result<Option<Vector>> {
    match name {
        "make_date" => made_date(data, at, base, rows, returns),
        "epoch_ms" if *returns == LogicalType::Timestamp => {
            made_timestamp(data, at, base, rows, returns)
        }
        name if date_time::is_interval(name) => made_interval(name, data, at, base, rows, returns),
        _ => Ok(None),
    }
}

struct Years {
    first: i64,
    starts: Vec<i32>,
}
impl Years {
    /// The most new year days a run is compared against before the arithmetic is cheaper.
    const MOST: usize = 16;

    /// `None` for no dates, or dates that span more years than [`Self::MOST`] allows. The dates
    /// under a null are read as well, which only widens the span.
    fn over(days: impl Iterator<Item = i32>) -> Option<Self> {
        let (low, high) =
            days.fold((i32::MAX, i32::MIN), |(low, high), day| (low.min(day), high.max(day)));
        if low > high {
            return None;
        }
        let (first, _, _) = civil_from_days(low);
        let (last, _, _) = civil_from_days(high);
        if usize::try_from(last - first).ok()? > Self::MOST {
            return None;
        }
        let starts = (first + 1..=last).map(|year| days_from_civil(year, 1, 1)).collect();
        Some(Self { first: i64::from(first), starts })
    }

    /// The year of each of `days`, which have to be the dates this was made over, into `out`.
    ///
    /// One pass over the rows for each new year day rather than one pass over the new year days
    /// for each row, so the inner loop is a compare and an add across the column with nothing
    /// carried from one row to the next, which is the shape that goes into vector registers. A row
    /// at a time was 44 instructions a row on q09 and this is a few for each year the dates span.
    fn fill(&self, days: &[i32], out: &mut [i64]) {
        out.fill(self.first);
        for &start in &self.starts {
            for (year, &day) in out.iter_mut().zip(days) {
                *year += i64::from(day >= start);
            }
        }
    }
}

pub fn owns(name: &str, args: &[Value]) -> bool {
    matches!(
        name,
        "date_part"
            | "date_trunc"
            | "age"
            | "make_date"
            | "epoch_ms"
            | "strftime"
            | "time_bucket"
            | "timezone"
            | "make_time"
            | "make_timestamp"
            | "make_timestamp_ns"
            | "make_timestamp_ms"
            | "make_timestamptz"
            | "to_timestamp"
            | "normalized_interval"
            | "date_diff"
            | "datediff"
            | "date_sub"
            | "datesub"
            | "strptime"
            | "try_strptime"
            | "dayname"
            | "monthname"
            | "last_day"
            | "nanosecond"
            | "epoch_us"
            | "epoch_ns"
            | "to_years"
            | "to_months"
            | "to_quarters"
            | "to_decades"
            | "to_centuries"
            | "to_millennia"
            | "to_days"
            | "to_weeks"
            | "to_hours"
            | "to_minutes"
            | "to_microseconds"
            | "to_seconds"
            | "to_milliseconds"
    ) || (matches!(name, "+" | "-" | "*" | "/" | "isinf" | "isfinite")
        && args.iter().any(|v| {
            matches!(
                v,
                Value::Date(_)
                    | Value::Timestamp(_)
                    | Value::TimestampTz(_)
                    | Value::Interval { .. }
                    | Value::Time(_)
                    | Value::TimeTz(_)
            )
        }))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn the_year_of_a_date_is_read_off_the_new_year_days() {
        let days: Vec<i32> =
            (-800..5000).step_by(7).chain([-731, -366, -365, -1, 0, 364, 365]).collect();
        let years = Years::over(days.iter().copied()).expect("a span this short has its years");
        let mut out = vec![0; days.len()];
        years.fill(&days, &mut out);
        for (&day, &year) in days.iter().zip(&out) {
            assert_eq!(year, Part::Year.of_days(day).expect("a date"), "day {day}");
        }
        assert!(Years::over(std::iter::empty()).is_none());
        assert!(Years::over([0, 365 * 40].into_iter()).is_none());
    }
}
