//! Materialized batches for small metadata scans.
use super::TableFunctionBindData;
use super::scan::{ExactRowStatistics, projection_indices};
use brew_common::{Error, Field, Result, Value};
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

/// Materialize a small, reusable table with exact cardinality.
pub fn bind_metadata(
    schema: Vec<Field>,
    rows: &[Vec<Value>],
) -> Result<Arc<dyn TableFunctionBindData>> {
    let chunks =
        metadata_chunks("metadata", &schema, rows, &(0..schema.len()).collect::<Vec<_>>())?;
    Ok(Arc::new(StaticRowsBindData {
        schema,
        chunks,
        stats: ExactRowStatistics { rows: rows.len() as u64 },
    }))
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

/// Build a scanner over immutable metadata batches.
pub fn create_static_scan(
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
