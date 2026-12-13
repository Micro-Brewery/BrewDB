//! Built-in pure in-memory [`TableFunction`] implementations backed by [`TableScanner`].
//!
//! The file readers registered by `brew-formats` use [`crate::file_scan`] and share the
//! same [`brew_storage::table_function::TableFunctionRegistry`].

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use brew_common::{
    Error, Field, LogicalType, Provenance, Result, SessionTimeZone, SqlState, Stat, Value,
};
use brew_storage::table_function::{
    TableFunction, TableFunctionArgs, TableFunctionBindContext, TableFunctionBindData,
};
use brew_storage::table_scanner::{
    LocalScanCursor, MorselPlan, ScanCapabilities, ScanHints, ScanRequest, ScanStatus,
    TableScanner, TableStatistics,
};
use brew_vector::{Chunk, Data, VECTOR_SIZE, Vector};

use crate::TableFunction as Builtin;
use crate::common::cast_value_in_time_zone;
use crate::functioncatalog::{
    FUNCTION_CATALOG, FUNCTION_SCHEMA, function_entries, function_fields,
};
use crate::kernels::{Stepping, moment_steps, zoned_steps};
use crate::table::{keyword_categories, keyword_fields};
use crate::typecatalog::{TYPE_NAMES, type_category, type_fields, type_size};

#[derive(Debug, Clone)]
struct ExactRowStatistics {
    rows: u64,
}

impl TableStatistics for ExactRowStatistics {
    fn row_count(&self) -> Option<Stat<u64>> {
        Some(Stat::exact(self.rows, Provenance::RowCount))
    }
}

pub(crate) fn projection_indices(
    schema: &[Field],
    request: &ScanRequest,
) -> Result<(Vec<usize>, Vec<Field>)> {
    if request.count_only {
        return Ok((Vec::new(), Vec::new()));
    }
    let requested = &request.columns;
    let indices = if requested.is_empty() {
        (0..schema.len()).collect::<Vec<_>>()
    } else {
        for &idx in requested {
            if idx >= schema.len() {
                return Err(Error::invalid_input(format!(
                    "table function column index {idx} out of bounds for schema of {} columns",
                    schema.len()
                )));
            }
        }
        requested.to_vec()
    };
    let projected = indices.iter().map(|&idx| schema[idx].clone()).collect();
    Ok((indices, projected))
}

// ---------------------------------------------------------------------------
// range / generate_series
// ---------------------------------------------------------------------------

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
        // A valid run can cross zero even if step * offset exceeds i64.
        let values = match self.steps.as_ref() {
            Stepping::Even { step, .. } => {
                let mut at = self.steps.at(offset);
                let mut values = Vec::with_capacity(count);
                for _ in 0..count {
                    values.push(at);
                    at = at.wrapping_add(*step);
                }
                values
            }
            Stepping::Listed(values) => values[offset..end].to_vec(),
        };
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

fn bind_series(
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

fn create_series_scan(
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

/// Built-in half-open integer and timestamp series generator (`range(stop)` / `range(start, stop[, step])`).
#[derive(Debug, Default, Clone, Copy)]
pub struct RangeTableFunction;

impl TableFunction for RangeTableFunction {
    fn name(&self) -> &str {
        "range"
    }

    fn description(&self) -> &str {
        "Generate a half-open series of integers or timestamps"
    }

    fn supports_projection_pushdown(&self) -> bool {
        true
    }

    fn supports_limit_pushdown(&self) -> bool {
        true
    }

    fn bind(&self, args: &TableFunctionArgs) -> Result<Arc<dyn TableFunctionBindData>> {
        bind_series(args, Builtin::Range, SessionTimeZone::default())
    }

    fn bind_with_context(
        &self,
        args: &TableFunctionArgs,
        context: TableFunctionBindContext<'_>,
    ) -> Result<Arc<dyn TableFunctionBindData>> {
        bind_series(args, Builtin::Range, context.session.session_time_zone())
    }

    fn create_scan(
        &self,
        bind_data: &Arc<dyn TableFunctionBindData>,
        request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>> {
        create_series_scan(Builtin::Range, bind_data, request)
    }
}

/// Built-in inclusive integer and timestamp series generator (`generate_series(stop)` / `generate_series(start, stop[, step])`).
#[derive(Debug, Default, Clone, Copy)]
pub struct GenerateSeriesTableFunction;

impl TableFunction for GenerateSeriesTableFunction {
    fn name(&self) -> &str {
        "generate_series"
    }

    fn description(&self) -> &str {
        "Generate an inclusive series of integers or timestamps"
    }

    fn supports_projection_pushdown(&self) -> bool {
        true
    }

    fn supports_limit_pushdown(&self) -> bool {
        true
    }

    fn bind(&self, args: &TableFunctionArgs) -> Result<Arc<dyn TableFunctionBindData>> {
        bind_series(args, Builtin::GenerateSeries, SessionTimeZone::default())
    }

    fn bind_with_context(
        &self,
        args: &TableFunctionArgs,
        context: TableFunctionBindContext<'_>,
    ) -> Result<Arc<dyn TableFunctionBindData>> {
        bind_series(args, Builtin::GenerateSeries, context.session.session_time_zone())
    }

    fn create_scan(
        &self,
        bind_data: &Arc<dyn TableFunctionBindData>,
        request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>> {
        create_series_scan(Builtin::GenerateSeries, bind_data, request)
    }
}

// ---------------------------------------------------------------------------
// In-memory metadata table functions (duckdb_keywords / duckdb_functions / duckdb_types)
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct StaticRowsBindData {
    schema: Vec<Field>,
    chunks: Vec<Chunk>,
    stats: ExactRowStatistics,
}

impl TableFunctionBindData for StaticRowsBindData {
    fn schema(&self) -> &[Field] {
        &self.schema
    }

    fn statistics(&self) -> Option<&dyn TableStatistics> {
        Some(&self.stats)
    }
}

#[derive(Debug)]
struct MemoryTableShared {
    chunks: Vec<Chunk>,
    projection: Vec<usize>,
    limit: Option<u64>,
    next_chunk: AtomicUsize,
    emitted: AtomicU64,
}

#[derive(Debug)]
struct MetadataTableScanner {
    name: &'static str,
    schema: Vec<Field>,
    estimated_rows: u64,
    shared: Arc<MemoryTableShared>,
}

#[derive(Debug)]
struct MemoryTableCursor {
    shared: Arc<MemoryTableShared>,
}

impl LocalScanCursor for MemoryTableCursor {
    fn next_chunk(&mut self, out: &mut Chunk) -> Result<ScanStatus> {
        loop {
            if let Some(limit) = self.shared.limit
                && self.shared.emitted.load(Ordering::Relaxed) >= limit
            {
                return Ok(ScanStatus::Finished);
            }
            let idx = self.shared.next_chunk.fetch_add(1, Ordering::Relaxed);
            let Some(chunk) = self.shared.chunks.get(idx) else {
                return Ok(ScanStatus::Finished);
            };
            if chunk.is_empty() {
                continue;
            }
            let projected_cols: Vec<Vector> =
                self.shared.projection.iter().map(|&c| chunk.columns()[c].clone()).collect();
            let projected = Chunk::with_rows(projected_cols, chunk.len())?;
            let Some(limit) = self.shared.limit else {
                *out = projected;
                return Ok(ScanStatus::HaveMore);
            };
            let len = projected.len() as u64;
            let prev = self.shared.emitted.fetch_add(len, Ordering::Relaxed);
            if prev >= limit {
                return Ok(ScanStatus::Finished);
            }
            let keep = (limit - prev).min(len) as usize;
            if keep == projected.len() {
                *out = projected;
            } else {
                *out = projected.select(&brew_vector::Selection::identity(keep))?;
            }
            return Ok(ScanStatus::HaveMore);
        }
    }
}

impl TableScanner for MetadataTableScanner {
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

    fn prepare(&self, _hints: &ScanHints) -> Result<MorselPlan> {
        self.shared.next_chunk.store(0, Ordering::Relaxed);
        self.shared.emitted.store(0, Ordering::Relaxed);
        Ok(MorselPlan {
            morsel_count: Some(self.shared.chunks.len()),
            estimated_rows: Some(self.estimated_rows),
            max_threads: 1,
        })
    }

    fn init_local(&self) -> Result<Box<dyn LocalScanCursor>> {
        Ok(Box::new(MemoryTableCursor { shared: Arc::clone(&self.shared) }))
    }
}

fn require_zero_args(args: &TableFunctionArgs, fn_name: &str) -> Result<()> {
    if !args.positional.is_empty() || !args.named.is_empty() {
        return Err(Error::invalid_input(format!("{fn_name} takes no arguments")));
    }
    Ok(())
}

/// Turn metadata into projected vectors. Zero columns must still emit rows.
///
/// # Errors
/// Reports invalid row widths, projections or values.
pub fn metadata_chunks(
    name: &str,
    schema: &[Field],
    rows: &[Vec<Value>],
    projection: &[usize],
) -> Result<Vec<Chunk>> {
    if let Some(row) = rows.iter().find(|row| row.len() != schema.len()) {
        return Err(Error::internal(format!(
            "{name}() has {} columns and built a row of {}",
            schema.len(),
            row.len()
        )));
    }
    if projection.iter().any(|&index| index >= schema.len()) {
        return Err(Error::internal("invalid metadata projection"));
    }
    rows.chunks(VECTOR_SIZE)
        .map(|slice| {
            let mut columns = Vec::with_capacity(projection.len());
            for &index in projection {
                let values: Vec<_> = slice.iter().map(|r| r[index].clone()).collect();
                columns.push(Vector::from_values(schema[index].ty.clone(), &values)?);
            }
            Chunk::with_rows(columns, slice.len())
        })
        .collect()
}

fn rows_to_chunks(schema: &[Field], rows: &[Vec<Value>]) -> Result<Vec<Chunk>> {
    metadata_chunks("metadata", schema, rows, &(0..schema.len()).collect::<Vec<_>>())
}

pub(crate) fn metadata_scan(
    name: &'static str,
    schema: &[Field],
    rows: &[Vec<Value>],
    request: &ScanRequest,
) -> Result<Arc<dyn TableScanner>> {
    let (projection, output) = projection_indices(schema, request)?;
    let chunks = metadata_chunks(name, schema, rows, &projection)?;
    Ok(metadata_scanner(
        name,
        (0..output.len()).collect(),
        output,
        chunks,
        rows.len() as u64,
        request.limit,
    ))
}

fn create_static_scan(
    source_name: &'static str,
    bind_data: &Arc<dyn TableFunctionBindData>,
    request: &ScanRequest,
) -> Result<Arc<dyn TableScanner>> {
    let bound = bind_data
        .downcast_ref::<StaticRowsBindData>()
        .ok_or_else(|| Error::internal(format!("{source_name} received mismatched bind data")))?;
    let (projection, projected_schema) = projection_indices(&bound.schema, request)?;
    Ok(metadata_scanner(
        source_name,
        projection,
        projected_schema,
        bound.chunks.clone(),
        bound.stats.rows,
        request.limit,
    ))
}

fn metadata_scanner(
    source_name: &'static str,
    projection: Vec<usize>,
    projected_schema: Vec<Field>,
    chunks: Vec<Chunk>,
    total: u64,
    limit: Option<u64>,
) -> Arc<dyn TableScanner> {
    let estimated_rows = limit.map_or(total, |l| total.min(l));
    Arc::new(MetadataTableScanner {
        name: source_name,
        schema: projected_schema,
        estimated_rows,
        shared: Arc::new(MemoryTableShared {
            chunks,
            projection,
            limit,
            next_chunk: AtomicUsize::new(0),
            emitted: AtomicU64::new(0),
        }),
    })
}

/// Built-in SQL keyword metadata table function (`duckdb_keywords()`).
#[derive(Debug, Default, Clone, Copy)]
pub struct DuckdbKeywordsTableFunction;

impl TableFunction for DuckdbKeywordsTableFunction {
    fn name(&self) -> &str {
        "duckdb_keywords"
    }

    fn description(&self) -> &str {
        "List all SQL keywords recognized by the parser and their categories"
    }

    fn supports_projection_pushdown(&self) -> bool {
        true
    }

    fn bind(&self, args: &TableFunctionArgs) -> Result<Arc<dyn TableFunctionBindData>> {
        require_zero_args(args, "duckdb_keywords")?;
        let schema = keyword_fields();
        let mut rows = Vec::new();
        for (word, classes) in brew_common::generated::keywords::KEYWORDS {
            for category in keyword_categories(classes) {
                rows.push(vec![
                    Value::Varchar(word.to_string()),
                    Value::Varchar(category.to_string()),
                ]);
            }
        }
        let count = rows.len() as u64;
        let chunks = rows_to_chunks(&schema, &rows)?;
        Ok(Arc::new(StaticRowsBindData {
            schema,
            chunks,
            stats: ExactRowStatistics { rows: count },
        }))
    }

    fn create_scan(
        &self,
        bind_data: &Arc<dyn TableFunctionBindData>,
        request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>> {
        create_static_scan("duckdb_keywords", bind_data, request)
    }
}

/// Built-in function catalog metadata table function (`duckdb_functions()`).
#[derive(Debug, Default, Clone, Copy)]
pub struct DuckdbFunctionsTableFunction;

impl TableFunction for DuckdbFunctionsTableFunction {
    fn name(&self) -> &str {
        "duckdb_functions"
    }

    fn description(&self) -> &str {
        "List built-in scalar, aggregate, window, and table functions"
    }

    fn supports_projection_pushdown(&self) -> bool {
        true
    }

    fn bind(&self, args: &TableFunctionArgs) -> Result<Arc<dyn TableFunctionBindData>> {
        require_zero_args(args, "duckdb_functions")?;
        let schema = function_fields();
        let empty_tags = Value::Map {
            key: Box::new(LogicalType::Varchar),
            value: Box::new(LogicalType::Varchar),
            entries: Vec::new(),
        };
        let mut rows = Vec::new();
        for entry in function_entries() {
            let params = Value::List {
                element: LogicalType::Varchar,
                values: entry.parameters.into_iter().map(Value::Varchar).collect(),
            };
            let param_types = Value::List {
                element: LogicalType::Varchar,
                values: entry.parameter_types.into_iter().map(Value::Varchar).collect(),
            };
            rows.push(vec![
                Value::Varchar(FUNCTION_CATALOG.to_string()),
                Value::Null,
                Value::Varchar(FUNCTION_SCHEMA.to_string()),
                Value::Varchar(entry.name.to_string()),
                entry.alias_of.map_or(Value::Null, |a| Value::Varchar(a.to_string())),
                Value::Varchar(entry.function_type.to_string()),
                Value::Null,
                Value::Null,
                empty_tags.clone(),
                entry.return_type.map_or(Value::Null, |r| Value::Varchar(r.to_string())),
                params,
                param_types,
                entry.varargs.map_or(Value::Null, |v| Value::Varchar(v.to_string())),
                Value::Null,
                entry.has_side_effects.map_or(Value::Null, Value::Boolean),
                Value::Boolean(true),
                Value::Null,
                Value::Null,
                Value::Null,
                entry.stability.map_or(Value::Null, |s| Value::Varchar(s.to_string())),
                Value::Null,
            ]);
        }
        let count = rows.len() as u64;
        let chunks = rows_to_chunks(&schema, &rows)?;
        Ok(Arc::new(StaticRowsBindData {
            schema,
            chunks,
            stats: ExactRowStatistics { rows: count },
        }))
    }

    fn create_scan(
        &self,
        bind_data: &Arc<dyn TableFunctionBindData>,
        request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>> {
        create_static_scan("duckdb_functions", bind_data, request)
    }
}

/// Built-in type catalog metadata table function (`duckdb_types()`).
#[derive(Debug, Default, Clone, Copy)]
pub struct DuckdbTypesTableFunction;

impl TableFunction for DuckdbTypesTableFunction {
    fn name(&self) -> &str {
        "duckdb_types"
    }

    fn description(&self) -> &str {
        "List built-in SQL data types and modifier signatures"
    }

    fn supports_projection_pushdown(&self) -> bool {
        true
    }

    fn bind(&self, args: &TableFunctionArgs) -> Result<Arc<dyn TableFunctionBindData>> {
        require_zero_args(args, "duckdb_types")?;
        let schema = type_fields();
        let empty_tags = Value::Map {
            key: Box::new(LogicalType::Varchar),
            value: Box::new(LogicalType::Varchar),
            entries: Vec::new(),
        };
        let mut rows = Vec::new();
        for entry in TYPE_NAMES {
            let size = type_size(entry.logical_type).map_or(Value::Null, Value::BigInt);
            let category =
                type_category(entry.logical_type).map_or(Value::Null, |c| Value::Varchar(c.into()));
            for (sig_idx, sig) in entry.signatures.iter().enumerate() {
                let oid = if sig_idx == 0 {
                    entry.oid.map_or(Value::Null, Value::BigInt)
                } else {
                    Value::Null
                };
                let params = Value::List {
                    element: LogicalType::Varchar,
                    values: sig.iter().map(|(n, _)| Value::Varchar((*n).to_string())).collect(),
                };
                let param_types = Value::List {
                    element: LogicalType::Varchar,
                    values: sig.iter().map(|(_, t)| Value::Varchar((*t).to_string())).collect(),
                };
                rows.push(vec![
                    Value::Varchar("system".into()),
                    Value::Null,
                    Value::Varchar("main".into()),
                    Value::Null,
                    oid,
                    Value::Varchar(entry.name.to_string()),
                    size.clone(),
                    Value::Varchar(entry.logical_type.to_string()),
                    category.clone(),
                    Value::Null,
                    empty_tags.clone(),
                    Value::Boolean(true),
                    Value::Null,
                    Value::Null,
                    params,
                    param_types,
                    entry.varargs.map_or(Value::Null, |v| Value::Varchar(v.to_string())),
                ]);
            }
        }
        let count = rows.len() as u64;
        let chunks = rows_to_chunks(&schema, &rows)?;
        Ok(Arc::new(StaticRowsBindData {
            schema,
            chunks,
            stats: ExactRowStatistics { rows: count },
        }))
    }

    fn create_scan(
        &self,
        bind_data: &Arc<dyn TableFunctionBindData>,
        request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>> {
        create_static_scan("duckdb_types", bind_data, request)
    }
}

pub use SeriesTableScanner as SeriesDataSource;
