use super::scan::{ExactRowStatistics, projection_indices};
use super::{TableFunctionArgs, TableFunctionBindData};
use crate::TableFunction as Builtin;
use crate::common::cast_value_in_time_zone;
use crate::kernels::{Stepping, moment_steps, zoned_steps};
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
    function: Builtin,
    mut args: impl ExactSizeIterator<Item = Value>,
    time_zone: SessionTimeZone,
) -> Result<Option<Stepping>> {
    if !matches!(function, Builtin::Range | Builtin::GenerateSeries) {
        return Err(Error::internal("expected a series function"));
    }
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
    let count = crate::series_length(function, start, stop, step)?;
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
    function: Builtin,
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
        return zoned_steps(function.inclusive(), start, stop, interval, time_zone).map(Some);
    }
    moment_steps(function.inclusive(), start, stop, interval).map(Some)
}

/// Bound state for independent executions of a table series.
#[derive(Debug)]
pub struct SeriesBindData {
    function: Builtin,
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
        function: Builtin,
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
            schema: vec![Field::new(function.name(), ty)],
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
            name: self.function.name(),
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
    function: Builtin,
    time_zone: SessionTimeZone,
) -> Result<Arc<dyn TableFunctionBindData>> {
    for name in args.named.keys() {
        crate::table::NamedParameter::lookup(function, function.name(), name)?;
    }
    let types: Vec<_> = args.positional.iter().map(Value::logical_type).collect();
    let resolved = function.resolve(function.name(), &types)?;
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
    function: Builtin,
    bind_data: &Arc<dyn TableFunctionBindData>,
    request: &ScanRequest,
) -> Result<Arc<dyn TableScanner>> {
    let bound = bind_data
        .downcast_ref::<SeriesBindData>()
        .filter(|bound| bound.function == function)
        .ok_or_else(|| Error::internal("series received mismatched bind data"))?;
    Ok(Arc::new(bound.scanner(request)?))
}
