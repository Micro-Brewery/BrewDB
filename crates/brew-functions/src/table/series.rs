use super::scan::{ExactRowStatistics, projection_indices};
use super::{Columns, ResolvedTable, SeriesSpec, TableDeclaration, TableExecution};
use super::{TableFunctionArgs, TableFunctionBindData};
use crate::common::cast_value_in_time_zone;
use crate::scalar::series::{Stepping, moment_steps};
use crate::scalar::zoned::zoned_steps;
use brew_common::{Error, Field, LogicalType, Result, SessionTimeZone, SqlState, Value};
use brew_storage::table_scanner::{
    LocalScanCursor, MorselPlan, ScanCapabilities, ScanHints, ScanRequest, ScanStatus,
    TableScanner, TableStatistics,
};
use brew_vector::{Chunk, Data, VECTOR_SIZE, Vector};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Resolve arguments that have already been cast to the selected overload. A lateral
/// call does this per input row, a standalone scan once per execution.
///
/// # Errors
/// Reports invalid bounds and steps before producing any rows for the call.
pub fn series_steps(
    function: SeriesSpec,
    mut args: impl ExactSizeIterator<Item = Value>,
    time_zone: SessionTimeZone,
) -> Result<Option<Stepping>> {
    let (start, stop, step) = match (args.next(), args.next(), args.next(), args.next()) {
        (Some(stop), None, None, None) => (Value::BigInt(0), stop, Value::BigInt(1)),
        (Some(start), Some(stop), None, None) => (start, stop, Value::BigInt(1)),
        (Some(start), Some(stop), Some(step), None) => (start, stop, step),
        _ => return Err(Error::internal("expected one to three bound series arguments")),
    };
    if start.is_null() || stop.is_null() || step.is_null() {
        return Ok(None);
    }
    if matches!(step, Value::Interval { .. }) {
        return moments(function, &start, &stop, &step, time_zone);
    }
    let (Value::BigInt(start), Value::BigInt(stop), Value::BigInt(step)) = (start, stop, step)
    else {
        return Err(Error::internal("expected BIGINT arguments for an integer series"));
    };
    let count = series_length(function, start, stop, step)?;
    Ok(Some(Stepping::Even { start, step, count }))
}

/// The moments a `range` or `generate_series` call over dates or timestamps gives, or `None` when an
/// argument is null, which is no rows at all.
///
/// The bounds are checked here and not in the kernel because the table form refuses them in its
/// own words, as binder errors, and refuses a zero interval where the list form answers empty.
///
/// # Errors
///
/// An infinite bound, a zero interval, one with mixed signs, and a series past 2^32 moments.
fn moments(
    function: SeriesSpec,
    start: &Value,
    stop: &Value,
    step: &Value,
    time_zone: SessionTimeZone,
) -> Result<Option<Stepping>> {
    let zoned = matches!(start, Value::TimestampTz(_));
    let moment = |value: &Value| match value {
        Value::Timestamp(stamp) | Value::TimestampTz(stamp) => Ok(Some(*stamp)),
        Value::Null => Ok(None),
        other => Err(Error::internal(format!("a range of moments from a {other}"))),
    };
    let (Some(start), Some(stop), Value::Interval { months, days, micros }) =
        (moment(start)?, moment(stop)?, step)
    else {
        return Ok(None);
    };
    if [start, stop].iter().any(|&stamp| stamp == i64::MAX || stamp == -i64::MAX) {
        return Err(Error::binder("RANGE with infinite bounds is not supported"));
    }
    let forward = *months > 0 || *days > 0 || *micros > 0;
    let backward = *months < 0 || *days < 0 || *micros < 0;
    if !forward && !backward {
        return Err(Error::binder("interval cannot be 0!")
            .state(SqlState::INVALID_PARAMETER_VALUE)
            .pg("step size cannot equal zero")
            .unplaced());
    }
    if forward && backward {
        return Err(Error::binder(
            "RANGE with composite interval that has mixed signs is not supported",
        ));
    }
    let interval = (*months, *days, *micros);
    if zoned {
        return zoned_steps(function.inclusive, start, stop, interval, time_zone).map(Some);
    }
    moment_steps(function.inclusive, start, stop, interval).map(Some)
}

/// Bound state for independent executions of a table series.
#[derive(Debug)]
pub struct SeriesBindData {
    function: SeriesSpec,
    schema: Vec<Field>,
    steps: Arc<Stepping>,
    stats: ExactRowStatistics,
}

impl SeriesBindData {
    /// Bind the evaluated arguments of a selected SQL overload in its execution time zone.
    ///
    /// # Errors
    /// Propagates errors from [`series_steps`].
    pub fn evaluated(
        function: SeriesSpec,
        ty: LogicalType,
        args: impl ExactSizeIterator<Item = Value>,
        time_zone: SessionTimeZone,
    ) -> Result<Self> {
        let steps = series_steps(function, args, time_zone)?.unwrap_or(Stepping::Even {
            start: 0,
            step: 1,
            count: 0,
        });
        Ok(Self {
            function,
            schema: vec![Field::new(function.name, ty)],
            stats: ExactRowStatistics { rows: steps.len() as u64 },
            steps: Arc::new(steps),
        })
    }

    /// First integer or timestamp in microseconds, zero for an empty calendar sequence.
    #[must_use]
    pub fn start(&self) -> i64 {
        match self.steps.as_ref() {
            Stepping::Even { start, .. } => *start,
            Stepping::Listed(values) => values.first().copied().unwrap_or(0),
        }
    }

    /// Increment for a fixed-step sequence, zero for a calendar sequence with variable steps.
    #[must_use]
    pub fn step(&self) -> i64 {
        match self.steps.as_ref() {
            Stepping::Even { step, .. } => *step,
            Stepping::Listed(_) => 0,
        }
    }

    /// Total number of rows before limiting the scan.
    #[must_use]
    pub fn count(&self) -> usize {
        self.steps.len()
    }

    /// Open a fresh scan without sharing the next offset with another execution.
    ///
    /// # Errors
    /// Reports a projection outside the bound schema.
    pub fn scanner(&self, request: &ScanRequest) -> Result<SeriesTableScanner> {
        let (_, schema) = projection_indices(&self.schema, request)?;
        let total_rows = self
            .count()
            .min(request.limit.and_then(|n| usize::try_from(n).ok()).unwrap_or(usize::MAX));
        Ok(SeriesTableScanner {
            name: self.function.name,
            shared: Arc::new(SeriesScanShared {
                steps: Arc::clone(&self.steps),
                ty: self.schema[0].ty.clone(),
                total_rows,
                next_offset: AtomicUsize::new(0),
                projection_width: schema.len(),
                preserve_order: request.preserve_order,
            }),
            schema,
        })
    }
}

impl TableFunctionBindData for SeriesBindData {
    fn schema(&self) -> &[Field] {
        &self.schema
    }
    fn statistics(&self) -> Option<&dyn TableStatistics> {
        Some(&self.stats)
    }
}

#[derive(Debug)]
struct SeriesScanShared {
    steps: Arc<Stepping>,
    ty: LogicalType,
    total_rows: usize,
    next_offset: AtomicUsize,
    projection_width: usize,
    preserve_order: bool,
}

impl SeriesScanShared {
    fn read(&self, offset: usize, count: usize) -> Result<Chunk> {
        let end = offset
            .checked_add(count)
            .filter(|&end| end <= self.total_rows)
            .ok_or_else(|| Error::internal("range outside series scan"))?;
        if self.projection_width == 0 {
            return Chunk::with_rows(Vec::new(), count);
        }
        let mut values = Vec::with_capacity(count);
        self.steps.append_range(offset..end, &mut values);
        let column = Vector::flat(self.ty.clone(), Data::Int64(values.into()))?;
        Chunk::with_rows(vec![column; self.projection_width], count)
    }
}

/// Parallel integer and calendar series. SQL claims explicit ranges and direct callers use cursors.
#[derive(Debug)]
pub struct SeriesTableScanner {
    name: &'static str,
    schema: Vec<Field>,
    shared: Arc<SeriesScanShared>,
}

impl SeriesTableScanner {
    /// Number of rows available after LIMIT.
    #[must_use]
    pub fn rows(&self) -> usize {
        self.shared.total_rows
    }

    /// Read a range already claimed by a scheduler.
    ///
    /// # Errors
    /// Reports invalid bounds or a vector construction failure.
    pub fn read_range(&self, offset: usize, count: usize) -> Result<Chunk> {
        self.shared.read(offset, count)
    }
}

#[derive(Debug)]
struct SeriesScanCursor {
    shared: Arc<SeriesScanShared>,
}

impl LocalScanCursor for SeriesScanCursor {
    fn next_chunk(&mut self, out: &mut Chunk) -> Result<ScanStatus> {
        let total = self.shared.total_rows;
        let Ok(offset) =
            self.shared.next_offset.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |next| {
                (next < total).then(|| next.saturating_add(VECTOR_SIZE))
            })
        else {
            return Ok(ScanStatus::Finished);
        };
        *out = self.shared.read(offset, (total - offset).min(VECTOR_SIZE))?;
        Ok(ScanStatus::HaveMore)
    }
}

impl TableScanner for SeriesTableScanner {
    fn name(&self) -> &'static str {
        self.name
    }

    fn schema(&self) -> &[Field] {
        &self.schema
    }

    fn capabilities(&self) -> ScanCapabilities {
        ScanCapabilities {
            projection_pushdown: true,
            filter_pushdown: false,
            limit_pushdown: true,
            late_materialization: false,
            emits_row_ids: false,
            preserves_order: true,
        }
    }

    fn prepare(&self, hints: &ScanHints) -> Result<MorselPlan> {
        self.shared.next_offset.store(0, Ordering::Relaxed);
        let morsel_count = self.shared.total_rows.div_ceil(VECTOR_SIZE);
        let max_threads = if self.shared.preserve_order {
            1
        } else {
            hints.max_threads.max(1).min(morsel_count.max(1))
        };
        Ok(MorselPlan {
            morsel_count: Some(morsel_count),
            estimated_rows: Some(self.shared.total_rows as u64),
            max_threads,
        })
    }

    fn init_local(&self) -> Result<Box<dyn LocalScanCursor>> {
        Ok(Box::new(SeriesScanCursor { shared: Arc::clone(&self.shared) }))
    }
}

pub(super) fn bind_series(
    args: &TableFunctionArgs,
    function: SeriesSpec,
    time_zone: SessionTimeZone,
) -> Result<Arc<dyn TableFunctionBindData>> {
    for name in args.named.keys() {
        crate::table::NamedParameter::lookup(declaration(function), function.name, name)?;
    }
    let types: Vec<_> = args.positional.iter().map(Value::logical_type).collect();
    let resolved = resolve(function.name, &types)?;
    let values = args
        .positional
        .iter()
        .zip(&resolved.arguments)
        .map(|(arg, ty)| cast_value_in_time_zone(arg, ty, false, Some(time_zone)))
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(SeriesBindData::evaluated(
        function,
        resolved.arguments[0].clone(),
        values.into_iter(),
        time_zone,
    )?))
}

pub(super) fn create_series_scan(
    function: SeriesSpec,
    bind_data: &Arc<dyn TableFunctionBindData>,
    request: &ScanRequest,
) -> Result<Arc<dyn TableScanner>> {
    let bound = bind_data
        .downcast_ref::<SeriesBindData>()
        .filter(|bound| bound.function == function)
        .ok_or_else(|| Error::internal("series received mismatched bind data"))?;
    Ok(Arc::new(bound.scanner(request)?))
}

pub(super) fn declaration(spec: SeriesSpec) -> TableDeclaration {
    TableDeclaration {
        overloads: &[&["BIGINT"], &["BIGINT", "BIGINT"], &["BIGINT", "BIGINT", "BIGINT"]],
        ..TableDeclaration::new(spec.name, TableExecution::Series(spec))
    }
}
pub(super) fn resolve(function: &'static str, arguments: &[LogicalType]) -> Result<ResolvedTable> {
    let arity = arguments.len();
    if !(1..=3).contains(&arity) {
        return Err(Error::binder(format!(
            "Table function {}() takes between 1 and 3 arguments, {arity} were given",
            function
        )));
    }
    let moment = |ty: &LogicalType| {
        matches!(
            ty,
            LogicalType::Date
                | LogicalType::Timestamp
                | LogicalType::TimestampTz
                | LogicalType::Null
        )
    };
    let timed = |ty: &LogicalType| {
        matches!(
            ty,
            LogicalType::Date
                | LogicalType::Timestamp
                | LogicalType::TimestampTz
                | LogicalType::Interval
        )
    };
    if arguments.iter().any(timed) {
        let [start, stop, LogicalType::Interval | LogicalType::Null] = arguments else {
            return Err(no_series(function, arguments));
        };
        if !moment(start) || !moment(stop) {
            return Err(no_series(function, arguments));
        }
        let zoned = *start == LogicalType::TimestampTz || *stop == LogicalType::TimestampTz;
        let ty = if zoned { LogicalType::TimestampTz } else { LogicalType::Timestamp };
        return Ok(ResolvedTable {
            function,
            arguments: vec![ty.clone(), ty.clone(), LogicalType::Interval],
            columns: Columns::Fixed(vec![Field::new(function, ty)]),
        });
    }
    Ok(ResolvedTable {
        function,
        arguments: vec![LogicalType::BigInt; arity],
        columns: Columns::Fixed(vec![Field::new(function, LogicalType::BigInt)]),
    })
}
/// The pin's refusal of a `range` or `generate_series` call with a date or an interval in it that
/// fits neither the whole number overloads nor the moment one, with its five candidates.
fn no_series(function: &'static str, arguments: &[LogicalType]) -> Error {
    let name = function;
    // Quoted on the pin for both names, not only for the one that is a keyword.
    let spelled = format!("\"{name}\"");
    let written: Vec<String> = arguments.iter().map(ToString::to_string).collect();
    Error::binder(format!(
        "No function matches the given name and argument types '{name}({})'. You might need to \
         add explicit type casts.\n\tCandidate functions:\n\t{spelled}(BIGINT)\n\t{spelled}(BIGINT, \
         BIGINT)\n\t{spelled}(BIGINT, BIGINT, BIGINT)\n\t{spelled}(TIMESTAMP, TIMESTAMP, INTERVAL)\n\t\
         {spelled}(TIMESTAMP WITH TIME ZONE, TIMESTAMP WITH TIME ZONE, INTERVAL)\n",
        written.join(", ")
    ))
}
/// The values `start`, `stop` and `step` produce, in order.
///
/// Whole rather than an iterator because the caller wants them in a vector to build a vector out
/// of, and because the count is known up front, which is what keeps a three million row `range`
/// from growing a `Vec` twenty times on the way there.
///
/// A step of zero is an error and is the one case that is not simply an empty result. Everything
/// else that produces nothing produces nothing: a start past a stop with a positive step, a start
/// before a stop with a negative one, and the two of them equal under `range`.
///
/// # Errors
///
/// When the step is zero, with DuckDB's own wording.
pub fn series(function: SeriesSpec, start: i64, stop: i64, step: i64) -> Result<Vec<i64>> {
    let count = series_length(function, start, stop, step)?;
    let mut out = Vec::with_capacity(count);
    let mut at = start;
    for _ in 0..count {
        out.push(at);
        // The count was worked out from the same three numbers, so this cannot pass the stop, and
        // a saturating add is what keeps a step near the end of the range from wrapping into a
        // value on the wrong side of it rather than stopping.
        at = at.saturating_add(step);
    }
    Ok(out)
}

/// How many values the series has, without producing any of them.
///
/// The executor wants this and not the values. `range(100000000)` is a hundred row chunks a
/// hundred thousand times over, and building the whole run first to find out how long it is would
/// be eight hundred megabytes for a query whose answer is one number.
///
/// This is also where the step is checked, so the check happens once rather than in each of the
/// two callers.
///
/// # Errors
///
/// When the step is zero, with DuckDB's own wording, and with PostgreSQL's in a PostgreSQL session.
pub fn series_length(function: SeriesSpec, start: i64, stop: i64, step: i64) -> Result<usize> {
    if step == 0 {
        return Err(Error::binder("interval cannot be 0!")
            .state(SqlState::INVALID_PARAMETER_VALUE)
            .pg("step size cannot equal zero")
            .unplaced());
    }
    Ok(length(function, start, stop, step))
}

/// How many values the series has.
///
/// In `i128` because `range(-9223372036854775808, 9223372036854775807)` is a legal call whose
/// length does not fit in an `i64`, and a length that overflows into a negative is a `Vec` capacity
/// that panics rather than a query that fails.
fn length(function: SeriesSpec, start: i64, stop: i64, step: i64) -> usize {
    let start = i128::from(start);
    let stop = i128::from(stop);
    let step = i128::from(step);
    let span = if function.inclusive {
        if step > 0 { stop - start + 1 } else { stop - start - 1 }
    } else {
        stop - start
    };
    if (span > 0) != (step > 0) {
        return 0;
    }
    // Rounding away from zero, since a span of five over a step of two is three values and not two.
    let count = (span + step - step.signum()) / step;
    usize::try_from(count).unwrap_or(usize::MAX)
}
