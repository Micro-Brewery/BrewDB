use super::scan::{ExactRowStatistics, projection_indices};
use super::{
    TableFunction, TableFunctionArgs, TableFunctionBindData, keyword_categories, keyword_fields,
};
use crate::functioncatalog::{
    FUNCTION_CATALOG, FUNCTION_SCHEMA, function_entries, function_fields,
};
use crate::typecatalog::{TYPE_NAMES, type_category, type_fields, type_size};
use brew_common::{Error, Field, LogicalType, Result, Value};
use brew_storage::table_scanner::{
    LocalScanCursor, MorselPlan, ScanCapabilities, ScanHints, ScanRequest, ScanStatus,
    TableScanner, TableStatistics,
};
use brew_vector::{Chunk, VECTOR_SIZE, Vector};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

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

/// Build metadata rows after validating the projection. The callback sees
/// which fields are needed and can skip expensive unrequested payloads.
/// Rows keep their full width, including placeholders for skipped fields.
///
/// # Errors
/// Reports invalid projections, materialization errors or malformed rows.
pub fn metadata_scan(
    name: &'static str,
    schema: &[Field],
    request: &ScanRequest,
    materialize: impl FnOnce(&[Field]) -> Result<Vec<Vec<Value>>>,
) -> Result<Arc<dyn TableScanner>> {
    let (projection, output) = projection_indices(schema, request)?;
    let rows = materialize(&output)?;
    let chunks = metadata_chunks(name, schema, &rows, &projection)?;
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
    fn declaration(&self) -> Option<super::TableDeclaration> {
        Some(super::TableDeclaration {
            capture_catalog: false,
            ..super::TableDeclaration::new(
                "duckdb_keywords",
                super::TableExecution::System(super::SystemInput::None),
            )
        })
    }
    fn resolve_sql(&self, _: &str, arguments: &[LogicalType]) -> Result<super::ResolvedTable> {
        let function = "duckdb_keywords";
        if !arguments.is_empty() {
            return Err(nothing_at_all(function, arguments));
        }
        Ok(super::ResolvedTable {
            function,
            arguments: vec![],
            columns: super::Columns::Fixed(keyword_fields()),
        })
    }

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

    fn create_scanner(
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
    fn declaration(&self) -> Option<super::TableDeclaration> {
        Some(super::TableDeclaration {
            capture_catalog: true,
            ..super::TableDeclaration::new(
                "duckdb_functions",
                super::TableExecution::System(super::SystemInput::None),
            )
        })
    }
    fn resolve_sql(&self, _: &str, arguments: &[LogicalType]) -> Result<super::ResolvedTable> {
        let function = "duckdb_functions";
        if !arguments.is_empty() {
            return Err(nothing_at_all(function, arguments));
        }
        Ok(super::ResolvedTable {
            function,
            arguments: vec![],
            columns: super::Columns::Fixed(function_fields()),
        })
    }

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

    fn create_scanner(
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
    fn declaration(&self) -> Option<super::TableDeclaration> {
        Some(super::TableDeclaration {
            capture_catalog: false,
            ..super::TableDeclaration::new(
                "duckdb_types",
                super::TableExecution::System(super::SystemInput::None),
            )
        })
    }
    fn resolve_sql(&self, _: &str, arguments: &[LogicalType]) -> Result<super::ResolvedTable> {
        let function = "duckdb_types";
        if !arguments.is_empty() {
            return Err(nothing_at_all(function, arguments));
        }
        Ok(super::ResolvedTable {
            function,
            arguments: vec![],
            columns: super::Columns::Fixed(type_fields()),
        })
    }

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

    fn create_scanner(
        &self,
        bind_data: &Arc<dyn TableFunctionBindData>,
        request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>> {
        create_static_scan("duckdb_types", bind_data, request)
    }
}

fn nothing_at_all(function: &'static str, arguments: &[LogicalType]) -> Error {
    let written: Vec<String> = arguments.iter().map(ToString::to_string).collect();
    let name = function;
    Error::binder(format!(
        "No function matches the given name and argument types '{name}({})'. You might need to \
         add explicit type casts.\n\tCandidate functions:\n\t\"{name}\"()\n",
        written.join(", ")
    ))
}
