//! Scalar range and generate_series over integers and calendar intervals.
use crate::common::number::integral;
pub use crate::common::series::{MAX_SERIES, Stepping};
use crate::common::series::{series_length, too_long};
use crate::scalar::date_time;
use brew_common::{Error, LogicalType, Result, Value};
use brew_vector::{Buffer, Data, Validity, Vector};
pub fn moment_steps(
    inclusive: bool,
    start: i64,
    end: i64,
    interval: (i32, i32, i64),
) -> Result<Stepping> {
    crate::common::series::moment_steps(inclusive, start, end, interval, date_time::shifted_stamp)
}

fn entry(offset: usize) -> Result<u32> {
    u32::try_from(offset)
        .map_err(|_| Error::out_of_range(format!("a list child of {offset} elements")))
}
pub(crate) fn value(name: &str, args: &[Value], returns: &LogicalType) -> Option<Result<Value>> {
    if !matches!(name, "range" | "generate_series") {
        return None;
    }
    let LogicalType::List(element) = returns else {
        return Some(Err(Error::internal(format!("a list function returning {returns}"))));
    };
    Some(
        ranged(name == "generate_series", args)
            .map(|values| Value::List { element: (**element).clone(), values }),
    )
}
pub(crate) fn vectorized<V: AsRef<Vector>>(
    name: &str,
    args: &[V],
    returns: &LogicalType,
    rows: usize,
) -> Result<Option<Vector>> {
    if matches!(name, "range" | "generate_series") {
        series(name == "generate_series", args, returns, rows)
    } else {
        Ok(None)
    }
}
fn ranged(inclusive: bool, args: &[Value]) -> Result<Vec<Value>> {
    if let [start, stop, Value::Interval { months, days, micros }] = args {
        return stepped(inclusive, start, stop, (*months, *days, *micros));
    }
    let whole = |value: &Value| {
        integral(value)
            .and_then(|held| i64::try_from(held).ok())
            .ok_or_else(|| Error::internal(format!("a range over a {}", value.logical_type())))
    };
    let (start, stop, step) = match args {
        [stop] => (0, whole(stop)?, 1),
        [start, stop] => (whole(start)?, whole(stop)?, 1),
        [start, stop, step] => (whole(start)?, whole(stop)?, whole(step)?),
        _ => return Err(Error::internal(format!("a range over {} arguments", args.len()))),
    };
    let count = series_length(start, stop, step, inclusive)?;
    // Every value is between the start and the stop, both of which are BIGINTs, so none of these
    // can leave the type.
    let mut at = start;
    let mut values = Vec::with_capacity(count);
    // row at a time: this is the scalar form of range for one constant call, which hands back a
    // list value, and the vector form over columns writes its child directly without this loop.
    for _ in 0..count {
        values.push(Value::BigInt(at));
        at = at.wrapping_add(step);
    }
    Ok(values)
}

fn stepped(
    inclusive: bool,
    start: &Value,
    stop: &Value,
    interval: (i32, i32, i64),
) -> Result<Vec<Value>> {
    let moment = |value: &Value| match value {
        Value::Timestamp(stamp) | Value::TimestampTz(stamp) => Ok(*stamp),
        other => Err(Error::internal(format!("a range from a {}", other.logical_type()))),
    };
    let mut stamps = Vec::new();
    crate::common::series::step_stamps(
        inclusive,
        moment(start)?,
        moment(stop)?,
        interval,
        &mut stamps,
        date_time::shifted_stamp,
    )?;
    let zoned = matches!(start, Value::TimestampTz(_));
    Ok(stamps
        .into_iter()
        .map(|stamp| if zoned { Value::TimestampTz(stamp) } else { Value::Timestamp(stamp) })
        .collect())
}

fn series<V: AsRef<Vector>>(
    inclusive: bool,
    args: &[V],
    returns: &LogicalType,
    rows: usize,
) -> Result<Option<Vector>> {
    if let [start, stop, step] = args
        && step.as_ref().logical_type() == &LogicalType::Interval
    {
        return timed(inclusive, [start.as_ref(), stop.as_ref(), step.as_ref()], returns, rows);
    }
    if args.iter().any(|arg| arg.as_ref().logical_type() != &LogicalType::BigInt) {
        return Ok(None);
    }
    // flatten: the loop below reads each row's start, stop and step as plain i64 values, and the
    // arguments are three scalars a row, small next to the series written for them.
    let flat: Vec<Vector> = args.iter().map(|arg| arg.as_ref().flatten()).collect::<Result<_>>()?;
    let mut columns = Vec::with_capacity(flat.len());
    for vector in &flat {
        let Some(Data::Int64(values)) = vector.data() else {
            return Ok(None);
        };
        columns.push((values.as_slice(), vector.validity().live()));
    }
    // Every row is counted before anything is written, so the child is allocated once at its full
    // length and never moved while it grows.
    let mut runs = Vec::with_capacity(rows);
    let mut live = vec![true; rows];
    let mut total = 0_usize;
    for (row, live) in live.iter_mut().enumerate() {
        let mut held = [0_i64; 3];
        for (at, (values, valid)) in columns.iter().enumerate() {
            match values.get(row) {
                Some(&value) if valid.at(row) => held[at] = value,
                _ => *live = false,
            }
        }
        let (start, stop, step) = match columns.len() {
            1 => (0, held[0], 1),
            2 => (held[0], held[1], 1),
            _ => (held[0], held[1], held[2]),
        };
        let count = if *live { series_length(start, stop, step, inclusive)? } else { 0 };
        runs.push((start, step, count));
        total += count;
    }
    let mut entries = Vec::with_capacity(rows);
    let mut child = Vec::with_capacity(total);
    for &(start, step, count) in &runs {
        entries.push((entry(child.len())?, entry(count)?));
        // Every value taken is between the start and the stop, both BIGINTs, so neither the product
        // nor the sum can leave the type for any of them.
        let steps = i64::try_from(count).map_err(|_| too_long())?;
        child.extend((0..steps).map(|at| start.wrapping_add(at.wrapping_mul(step))));
    }
    let child = Vector::flat(LogicalType::BigInt, Data::Int64(Buffer::from(child)))?;
    let validity = Validity::from_iter(rows, |row| live[row]).normalize(rows);
    Ok(Some(Vector::list(entries, child)?.with_validity(validity)))
}

fn timed(
    inclusive: bool,
    args: [&Vector; 3],
    returns: &LogicalType,
    rows: usize,
) -> Result<Option<Vector>> {
    let LogicalType::List(element) = returns else {
        return Ok(None);
    };
    if args[..2].iter().any(|arg| arg.logical_type() != &**element) {
        return Ok(None);
    }
    let [start, stop, step] = args.map(Vector::flatten);
    let (start, stop, step) = (start?, stop?, step?);
    let (Some(Data::Int64(starts)), Some(Data::Int64(stops)), Some(Data::Interval(steps))) =
        (start.data(), stop.data(), step.data())
    else {
        return Ok(None);
    };
    let (starts, stops, steps) = (starts.as_slice(), stops.as_slice(), steps.as_slice());
    let lives = [start.validity().live(), stop.validity().live(), step.validity().live()];
    let mut entries = Vec::with_capacity(rows);
    let mut child = Vec::new();
    let mut live = vec![true; rows];
    for row in 0..rows {
        let at = entry(child.len())?;
        let held = (starts.get(row), stops.get(row), steps.get(row));
        let (Some(&from), Some(&to), Some(&interval)) = held else {
            return Ok(None);
        };
        if lives.iter().any(|live| !live.at(row)) {
            entries.push((at, 0));
            live[row] = false;
            continue;
        }
        let count = crate::common::series::step_stamps(
            inclusive,
            from,
            to,
            interval,
            &mut child,
            date_time::shifted_stamp,
        )?;
        entries.push((at, entry(count)?));
    }
    let child = Vector::flat((**element).clone(), Data::Int64(Buffer::from(child)))?;
    let validity = Validity::from_iter(rows, |row| live[row]).normalize(rows);
    Ok(Some(Vector::list(entries, child)?.with_validity(validity)))
}
