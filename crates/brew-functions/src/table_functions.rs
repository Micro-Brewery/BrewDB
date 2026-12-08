//! Built-in pure in-memory [`TableFunction`] implementations backed by [`DataSource`].
//!
//! File-format readers (`read_parquet`, `read_csv`) live in `brew-formats` and register into the
//! same [`TableFunctionRegistry`], keeping `brew-functions` free of filesystem and I/O concerns.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use brew_common::{Error, Field, LogicalType, Provenance, Result, Stat, Value};
use brew_storage::datasource::{
    DataSource, LocalScanCursor, MorselPlan, ScanCapabilities, ScanHints, ScanRequest,
    SourceStatus, TableStatistics,
};
use brew_storage::table_function::{TableFunction, TableFunctionArgs, TableFunctionBindData};
use brew_vector::{Chunk, VECTOR_SIZE, Vector};

use crate::common::series::series_length;
use crate::functioncatalog::{
    FUNCTION_CATALOG, FUNCTION_SCHEMA, function_entries, function_fields,
};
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

fn as_i64(value: &Value, fn_name: &str) -> Result<i64> {
    match value {
        Value::TinyInt(v) => Ok(i64::from(*v)),
        Value::SmallInt(v) => Ok(i64::from(*v)),
        Value::Integer(v) => Ok(i64::from(*v)),
        Value::BigInt(v) => Ok(*v),
        Value::UTinyInt(v) => Ok(i64::from(*v)),
        Value::USmallInt(v) => Ok(i64::from(*v)),
        Value::UInteger(v) => Ok(i64::from(*v)),
        Value::UBigInt(v) => i64::try_from(*v).map_err(|_| {
            Error::invalid_input(format!("{fn_name} integer argument out of i64 range"))
        }),
        _ => Err(Error::invalid_input(format!("{fn_name} expects integer arguments"))),
    }
}

fn projection_indices(schema: &[Field], requested: &[usize]) -> Result<(Vec<usize>, Vec<Field>)> {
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

/// Bound state for [`RangeTableFunction`] and [`GenerateSeriesTableFunction`].
#[derive(Debug)]
pub struct SeriesBindData {
    schema: Vec<Field>,
    start: i64,
    step: i64,
    count: usize,
    stats: ExactRowStatistics,
}

impl SeriesBindData {
    /// Starting value of the integer series.
    #[must_use]
    pub fn start(&self) -> i64 {
        self.start
    }

    /// Increment between consecutive values.
    #[must_use]
    pub fn step(&self) -> i64 {
        self.step
    }

    /// Total number of rows in the series.
    #[must_use]
    pub fn count(&self) -> usize {
        self.count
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
    start: i64,
    step: i64,
    total_rows: usize,
    next_offset: AtomicUsize,
    projection_width: usize,
}

/// Streaming parallel [`DataSource`] emitting integer series chunks of [`STANDARD_VECTOR_SIZE`].
#[derive(Debug)]
pub struct SeriesDataSource {
    name: &'static str,
    schema: Vec<Field>,
    shared: Arc<SeriesScanShared>,
}

#[derive(Debug)]
struct SeriesScanCursor {
    shared: Arc<SeriesScanShared>,
}

impl LocalScanCursor for SeriesScanCursor {
    fn next_chunk(&mut self, out: &mut Chunk) -> Result<SourceStatus> {
        let offset = self.shared.next_offset.fetch_add(VECTOR_SIZE, Ordering::Relaxed);
        if offset >= self.shared.total_rows {
            return Ok(SourceStatus::Finished);
        }
        let len = (self.shared.total_rows - offset).min(VECTOR_SIZE);
        let mut values = Vec::with_capacity(len);
        for i in 0..len {
            let pos = i64::try_from(offset + i).unwrap_or(i64::MAX);
            values.push(Value::BigInt(
                self.shared.start.wrapping_add(pos.wrapping_mul(self.shared.step)),
            ));
        }
        let col = Vector::from_values(LogicalType::BigInt, &values)?;
        let cols = (0..self.shared.projection_width).map(|_| col.clone()).collect();
        *out = Chunk::new(cols)?;
        Ok(SourceStatus::HaveMore)
    }
}

impl DataSource for SeriesDataSource {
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
        let max_threads = hints.max_threads.max(1).min(morsel_count.max(1));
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

fn bind_integer_series(
    args: &TableFunctionArgs,
    fn_name: &str,
    inclusive: bool,
) -> Result<Arc<dyn TableFunctionBindData>> {
    if !args.named.is_empty() {
        return Err(Error::invalid_input(format!("{fn_name} does not accept named arguments")));
    }
    let (start, stop, step) = match args.positional.as_slice() {
        [stop] => {
            if stop.is_null() {
                (0, 0, 0)
            } else {
                (0, as_i64(stop, fn_name)?, 1)
            }
        }
        [start, stop] => {
            if start.is_null() || stop.is_null() {
                (0, 0, 0)
            } else {
                (as_i64(start, fn_name)?, as_i64(stop, fn_name)?, 1)
            }
        }
        [start, stop, step] => {
            if start.is_null() || stop.is_null() || step.is_null() {
                (0, 0, 0)
            } else {
                (as_i64(start, fn_name)?, as_i64(stop, fn_name)?, as_i64(step, fn_name)?)
            }
        }
        _ => {
            return Err(Error::invalid_input(format!(
                "{fn_name} expects 1 to 3 integer arguments, got {}",
                args.positional.len()
            )));
        }
    };
    let count = series_length(start, stop, step, inclusive)?;
    Ok(Arc::new(SeriesBindData {
        schema: vec![Field::new(fn_name, LogicalType::BigInt)],
        start,
        step,
        count,
        stats: ExactRowStatistics { rows: count as u64 },
    }))
}

fn create_series_scan(
    source_name: &'static str,
    bind_data: &Arc<dyn TableFunctionBindData>,
    request: &ScanRequest,
) -> Result<Arc<dyn DataSource>> {
    let bound = bind_data
        .downcast_ref::<SeriesBindData>()
        .ok_or_else(|| Error::internal(format!("{source_name} received mismatched bind data")))?;
    let (projection, projected_schema) = projection_indices(&bound.schema, &request.columns)?;
    let total_rows = match request.limit {
        Some(limit) => bound.count.min(usize::try_from(limit).unwrap_or(usize::MAX)),
        None => bound.count,
    };
    Ok(Arc::new(SeriesDataSource {
        name: source_name,
        schema: projected_schema,
        shared: Arc::new(SeriesScanShared {
            start: bound.start,
            step: bound.step,
            total_rows,
            next_offset: AtomicUsize::new(0),
            projection_width: projection.len(),
        }),
    }))
}

/// Built-in half-open integer series generator (`range(stop)` / `range(start, stop[, step])`).
#[derive(Debug, Default, Clone, Copy)]
pub struct RangeTableFunction;

impl TableFunction for RangeTableFunction {
    fn name(&self) -> &str {
        "range"
    }

    fn description(&self) -> &str {
        "Generate a half-open series of BIGINT values"
    }

    fn supports_projection_pushdown(&self) -> bool {
        true
    }

    fn bind(&self, args: &TableFunctionArgs) -> Result<Arc<dyn TableFunctionBindData>> {
        bind_integer_series(args, "range", false)
    }

    fn create_scan(
        &self,
        bind_data: &Arc<dyn TableFunctionBindData>,
        request: &ScanRequest,
    ) -> Result<Arc<dyn DataSource>> {
        create_series_scan("range", bind_data, request)
    }
}

/// Built-in inclusive integer series generator (`generate_series(stop)` / `generate_series(start, stop[, step])`).
#[derive(Debug, Default, Clone, Copy)]
pub struct GenerateSeriesTableFunction;

impl TableFunction for GenerateSeriesTableFunction {
    fn name(&self) -> &str {
        "generate_series"
    }

    fn description(&self) -> &str {
        "Generate a closed (inclusive) series of BIGINT values"
    }

    fn supports_projection_pushdown(&self) -> bool {
        true
    }

    fn bind(&self, args: &TableFunctionArgs) -> Result<Arc<dyn TableFunctionBindData>> {
        bind_integer_series(args, "generate_series", true)
    }

    fn create_scan(
        &self,
        bind_data: &Arc<dyn TableFunctionBindData>,
        request: &ScanRequest,
    ) -> Result<Arc<dyn DataSource>> {
        create_series_scan("generate_series", bind_data, request)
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
struct MemoryTableDataSource {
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
    fn next_chunk(&mut self, out: &mut Chunk) -> Result<SourceStatus> {
        loop {
            if let Some(limit) = self.shared.limit
                && self.shared.emitted.load(Ordering::Relaxed) >= limit
            {
                return Ok(SourceStatus::Finished);
            }
            let idx = self.shared.next_chunk.fetch_add(1, Ordering::Relaxed);
            let Some(chunk) = self.shared.chunks.get(idx) else {
                return Ok(SourceStatus::Finished);
            };
            if chunk.is_empty() {
                continue;
            }
            let projected_cols: Vec<Vector> =
                self.shared.projection.iter().map(|&c| chunk.columns()[c].clone()).collect();
            let projected = Chunk::new(projected_cols)?;
            let Some(limit) = self.shared.limit else {
                *out = projected;
                return Ok(SourceStatus::HaveMore);
            };
            let len = projected.len() as u64;
            let prev = self.shared.emitted.fetch_add(len, Ordering::Relaxed);
            if prev >= limit {
                return Ok(SourceStatus::Finished);
            }
            let keep = (limit - prev).min(len) as usize;
            if keep == projected.len() {
                *out = projected;
            } else {
                *out = projected.select(&brew_vector::Selection::identity(keep))?;
            }
            return Ok(SourceStatus::HaveMore);
        }
    }
}

impl DataSource for MemoryTableDataSource {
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

fn rows_to_chunks(schema: &[Field], rows: &[Vec<Value>]) -> Result<Vec<Chunk>> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let mut chunks = Vec::new();
    for slice in rows.chunks(VECTOR_SIZE) {
        let mut columns = Vec::with_capacity(schema.len());
        for (col_idx, field) in schema.iter().enumerate() {
            let values: Vec<Value> = slice.iter().map(|r| r[col_idx].clone()).collect();
            columns.push(Vector::from_values(field.ty.clone(), &values)?);
        }
        chunks.push(Chunk::new(columns)?);
    }
    Ok(chunks)
}

fn create_static_scan(
    source_name: &'static str,
    bind_data: &Arc<dyn TableFunctionBindData>,
    request: &ScanRequest,
) -> Result<Arc<dyn DataSource>> {
    let bound = bind_data
        .downcast_ref::<StaticRowsBindData>()
        .ok_or_else(|| Error::internal(format!("{source_name} received mismatched bind data")))?;
    let (projection, projected_schema) = projection_indices(&bound.schema, &request.columns)?;
    let total = bound.stats.rows;
    let estimated_rows = request.limit.map_or(total, |l| total.min(l));
    Ok(Arc::new(MemoryTableDataSource {
        name: source_name,
        schema: projected_schema,
        estimated_rows,
        shared: Arc::new(MemoryTableShared {
            chunks: bound.chunks.clone(),
            projection,
            limit: request.limit,
            next_chunk: AtomicUsize::new(0),
            emitted: AtomicU64::new(0),
        }),
    }))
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
    ) -> Result<Arc<dyn DataSource>> {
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
    ) -> Result<Arc<dyn DataSource>> {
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
    ) -> Result<Arc<dyn DataSource>> {
        create_static_scan("duckdb_types", bind_data, request)
    }
}
