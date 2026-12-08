//! Native single-file columnar [`StorageEngine`], [`AttachedStorage`], [`TableStorage`],
//! [`DataSource`], [`RowLookup`], and [`ExactAggregate`] implementation over [`Catalog`] and
//! [`Reader`].

use std::any::Any;
use std::ops::Range as StdRange;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use brew_common::bounds::{Bound, Frequencies, Zones};
use brew_common::{Clustering, ColumnFacts, Error, Field, Provenance, Result, Stat, Value};
use brew_storage::datasource::{
    ColumnStatistics, DataSource, LocalScanCursor, MorselPlan, ScanCapabilities, ScanHints,
    ScanRequest, SourceStatus, TableStatistics,
};
use brew_io::vfs::Location;
use brew_storage::engine::{
    AttachedStorage, ExactAggregate, ExactAggregateOp, RowLookup, StorageEngine, StorageOptions,
    TableStorage, TableWriter, TxnContext,
};
use brew_storage::persisted::{
    Constraints, FrequencyCodes, FrequencyOccurrences, FrequencyPrefix, GoneRows, PersistedTable,
    StoredPart,
};
use brew_storage::{Probe, Range};
use brew_vector::encoding::sequence::Sequence;
use brew_vector::{Chunk, Selection, Vector};

use crate::{Catalog, Reader};

/// Native columnar table storage backed by a [`Reader`].
#[derive(Debug)]
pub struct NativeTableStorage {
    reader: Arc<Reader>,
    stats: NativeTableStatistics,
}

impl NativeTableStorage {
    /// Wraps an opened native [`Reader`] behind [`TableStorage`].
    #[must_use]
    pub fn new(reader: Arc<Reader>) -> Self {
        let stats = NativeTableStatistics { reader: Arc::clone(&reader) };
        Self { reader, stats }
    }

    /// Returns the underlying native [`Reader`] for specialized native fast paths.
    #[must_use]
    pub fn reader(&self) -> &Arc<Reader> {
        &self.reader
    }
}

#[derive(Debug)]
struct NativeTableStatistics {
    reader: Arc<Reader>,
}

impl TableStatistics for NativeTableStatistics {
    fn row_count(&self) -> Option<Stat<u64>> {
        Some(Stat::exact(self.reader.table().rows() as u64, Provenance::RowCount))
    }

    fn column_statistics(&self, column: &str) -> Option<ColumnStatistics> {
        let fields = self.reader.table().fields();
        let col_idx = fields.iter().position(|f| f.name.eq_ignore_ascii_case(column))?;
        let null_count =
            self.reader.null_count(col_idx).ok().map(|n| Stat::exact(n, Provenance::NullCount));
        let distinct_count = self
            .reader
            .distinct_values(col_idx)
            .ok()
            .flatten()
            .map(|d| Stat::exact(d, Provenance::Sketch));
        Some(ColumnStatistics {
            null_count,
            distinct_count,
            min: None,
            max: None,
            is_sorted_asc: false,
        })
    }

    fn zones(&self) -> Option<Arc<dyn Zones>> {
        Some(Arc::new(crate::zones::Stripes::new((*self.reader).clone())))
    }

    fn frequencies(&self) -> Option<Arc<dyn Frequencies>> {
        Some(Arc::new(crate::zones::Common::new((*self.reader).clone())))
    }

    fn column_facts(&self) -> Option<Arc<ColumnFacts>> {
        Some(crate::zones::facts(&self.reader))
    }
}

#[derive(Debug)]
struct NativeExactAggregate {
    reader: Arc<Reader>,
}

impl ExactAggregate for NativeExactAggregate {
    fn evaluate(&self, op: ExactAggregateOp) -> Option<Value> {
        match op {
            ExactAggregateOp::CountStar => Some(Value::BigInt(self.reader.table().rows() as i64)),
            ExactAggregateOp::CountColumn(col) => {
                let nulls = self.reader.null_count(col).ok()?;
                let total = self.reader.table().rows() as u64;
                Some(Value::BigInt(total.saturating_sub(nulls) as i64))
            }
            ExactAggregateOp::Sum(col) => {
                let (sum, count) = self.reader.exact_sum(col).ok()??;
                if count == 0 { Some(Value::Null) } else { Some(Value::HugeInt(sum)) }
            }
            ExactAggregateOp::CountDistinct(col) => {
                let distinct = self.reader.distinct_values(col).ok()??;
                Some(Value::BigInt(distinct as i64))
            }
            ExactAggregateOp::Min(_) | ExactAggregateOp::Max(_) => None,
        }
    }
}

#[derive(Debug)]
struct NativeRowLookup {
    reader: Arc<Reader>,
    part_starts: Vec<u64>,
}

impl NativeRowLookup {
    fn new(reader: Arc<Reader>) -> Self {
        let mut part_starts = Vec::with_capacity(reader.parts() + 1);
        let mut offset = 0u64;
        part_starts.push(0);
        for part in 0..reader.parts() {
            offset += reader.part_rows(part) as u64;
            part_starts.push(offset);
        }
        Self { reader, part_starts }
    }

    fn locate(&self, row_id: u64) -> Option<(usize, u32)> {
        let idx = self.part_starts.partition_point(|&start| start <= row_id);
        let part = idx.checked_sub(1)?;
        if part >= self.reader.parts() {
            return None;
        }
        let local = row_id - self.part_starts[part];
        if local >= self.reader.part_rows(part) as u64 {
            return None;
        }
        u32::try_from(local).ok().map(|pos| (part, pos))
    }
}

impl RowLookup for NativeRowLookup {
    fn fetch(&self, row_ids: &[u64], columns: &[usize], out: &mut Chunk) -> Result<()> {
        let fields = self.reader.table().fields();
        let types: Vec<_> = columns
            .iter()
            .map(|&c| {
                fields
                    .get(c)
                    .map(|f| f.ty.clone())
                    .ok_or_else(|| Error::invalid_input(format!("column index {c} out of bounds")))
            })
            .collect::<Result<Vec<_>>>()?;
        if row_ids.is_empty() {
            *out = Chunk::empty(&types);
            return Ok(());
        }

        // Group requested row IDs by part while preserving caller order.
        let mut col_values: Vec<Vec<Value>> =
            (0..columns.len()).map(|_| vec![Value::Null; row_ids.len()]).collect();
        let mut by_part: std::collections::BTreeMap<usize, Vec<(u32, usize)>> =
            std::collections::BTreeMap::new();
        for (out_idx, &rid) in row_ids.iter().enumerate() {
            let (part, pos) = self.locate(rid).ok_or_else(|| {
                Error::invalid_input(format!("row id {rid} out of range for native table"))
            })?;
            by_part.entry(part).or_default().push((pos, out_idx));
        }

        for (part, mut requests) in by_part {
            requests.sort_unstable_by_key(|&(pos, _)| pos);
            let mut unique_positions: Vec<u32> = Vec::with_capacity(requests.len());
            for &(pos, _) in &requests {
                if unique_positions.last() != Some(&pos) {
                    unique_positions.push(pos);
                }
            }
            let chunk = self.reader.read_rows(part, columns, &unique_positions, false)?;
            for &(pos, out_idx) in &requests {
                let row_in_chunk = unique_positions
                    .binary_search(&pos)
                    .map_err(|_| Error::internal("missing row position in fetched chunk"))?;
                for col in 0..columns.len() {
                    col_values[col][out_idx] = chunk.value_at(row_in_chunk, col);
                }
            }
        }

        let vectors = types
            .into_iter()
            .zip(col_values)
            .map(|(ty, vals)| Vector::from_values(ty, &vals))
            .collect::<Result<Vec<_>>>()?;
        *out = Chunk::new(vectors)?;
        Ok(())
    }
}

#[derive(Debug)]
struct NativeDataSource {
    schema: Vec<Field>,
    columns: Vec<usize>,
    reader: Arc<Reader>,
    next_part: Arc<AtomicUsize>,
    part_count: usize,
    limit: Option<u64>,
    emitted: Arc<AtomicU64>,
}

#[derive(Debug)]
struct NativeScanCursor {
    columns: Vec<usize>,
    reader: Arc<Reader>,
    next_part: Arc<AtomicUsize>,
    part_count: usize,
    limit: Option<u64>,
    emitted: Arc<AtomicU64>,
}

impl LocalScanCursor for NativeScanCursor {
    fn next_chunk(&mut self, out: &mut Chunk) -> Result<SourceStatus> {
        loop {
            if let Some(limit) = self.limit
                && self.emitted.load(Ordering::Relaxed) >= limit
            {
                return Ok(SourceStatus::Finished);
            }
            let part = self.next_part.fetch_add(1, Ordering::Relaxed);
            if part >= self.part_count {
                return Ok(SourceStatus::Finished);
            }
            let chunk = self.reader.read(part, &self.columns)?;
            if chunk.is_empty() {
                continue;
            }
            if let Some(limit) = self.limit {
                let prev = self.emitted.fetch_add(chunk.len() as u64, Ordering::Relaxed);
                if prev >= limit {
                    return Ok(SourceStatus::Finished);
                }
                let remaining = (limit - prev) as usize;
                if chunk.len() > remaining {
                    *out = chunk.select(&Selection::identity(remaining))?;
                    return Ok(SourceStatus::HaveMore);
                }
            }
            *out = chunk;
            return Ok(SourceStatus::HaveMore);
        }
    }
}

impl DataSource for NativeDataSource {
    fn name(&self) -> &'static str {
        "native_scan"
    }

    fn schema(&self) -> &[Field] {
        &self.schema
    }

    fn capabilities(&self) -> ScanCapabilities {
        ScanCapabilities {
            projection_pushdown: true,
            filter_pushdown: true,
            limit_pushdown: true,
            late_materialization: true,
            emits_row_ids: true,
            preserves_order: true,
        }
    }

    fn prepare(&self, hints: &ScanHints) -> Result<MorselPlan> {
        let rows = self.reader.table().rows() as u64;
        let max_threads = hints.max_threads.max(1).min(self.part_count.max(1));
        Ok(MorselPlan {
            morsel_count: Some(self.part_count),
            estimated_rows: Some(rows),
            max_threads,
        })
    }

    fn init_local(&self) -> Result<Box<dyn LocalScanCursor>> {
        Ok(Box::new(NativeScanCursor {
            columns: self.columns.clone(),
            reader: Arc::clone(&self.reader),
            next_part: Arc::clone(&self.next_part),
            part_count: self.part_count,
            limit: self.limit,
            emitted: Arc::clone(&self.emitted),
        }))
    }
}

impl TableStorage for NativeTableStorage {
    fn backend_name(&self) -> &'static str {
        "native"
    }

    fn schema(&self) -> &[Field] {
        self.reader.table().fields()
    }

    fn revision(&self) -> u64 {
        self.reader.table().generation()
    }

    fn statistics(&self) -> &dyn TableStatistics {
        &self.stats
    }

    fn capabilities(&self) -> ScanCapabilities {
        ScanCapabilities {
            projection_pushdown: true,
            filter_pushdown: true,
            limit_pushdown: true,
            late_materialization: true,
            emits_row_ids: true,
            preserves_order: true,
        }
    }

    fn create_scan(&self, _txn: &TxnContext, request: &ScanRequest) -> Result<Arc<dyn DataSource>> {
        let fields = self.reader.table().fields();
        let columns = if request.columns.is_empty() {
            (0..fields.len()).collect()
        } else {
            for &col in &request.columns {
                if col >= fields.len() {
                    return Err(Error::invalid_input(format!(
                        "projected column index {col} out of bounds for schema width {}",
                        fields.len()
                    )));
                }
            }
            request.columns.clone()
        };
        let projected_schema = columns.iter().map(|&col| fields[col].clone()).collect();
        let part_count = self.reader.parts();
        Ok(Arc::new(NativeDataSource {
            schema: projected_schema,
            columns,
            reader: Arc::clone(&self.reader),
            next_part: Arc::new(AtomicUsize::new(0)),
            part_count,
            limit: request.limit,
            emitted: Arc::new(AtomicU64::new(0)),
        }))
    }

    fn create_writer(&self, _txn: &TxnContext) -> Result<Box<dyn TableWriter>> {
        Err(Error::not_implemented("native incremental TableWriter migrates in Phase 3"))
    }

    fn row_lookup(&self) -> Option<Arc<dyn RowLookup>> {
        Some(Arc::new(NativeRowLookup::new(Arc::clone(&self.reader))))
    }

    fn exact_aggregate(&self) -> Option<Arc<dyn ExactAggregate>> {
        Some(Arc::new(NativeExactAggregate { reader: Arc::clone(&self.reader) }))
    }
}

/// An opened native database file container.
#[derive(Debug)]
pub struct NativeAttachedStorage {
    location: Location,
    read_only: bool,
    catalog: Option<Catalog>,
}

impl NativeAttachedStorage {
    /// Opens a table stored inside this native container as a [`TableStorage`].
    ///
    /// # Errors
    /// Returns an error if the container has no opened catalog or the table cannot be opened.
    pub fn open_table(&self, table_name: &str) -> Result<Arc<dyn TableStorage>> {
        let catalog = self.catalog.as_ref().ok_or_else(|| {
            Error::invalid_input(format!(
                "native storage at `{}` has not been initialized on disk",
                self.location.as_str()
            ))
        })?;
        let reader = Arc::new(catalog.table(table_name)?);
        Ok(Arc::new(NativeTableStorage::new(reader)))
    }
}

impl AttachedStorage for NativeAttachedStorage {
    fn engine_name(&self) -> &'static str {
        "native"
    }

    fn location(&self) -> &Location {
        &self.location
    }

    fn is_read_only(&self) -> bool {
        self.read_only
    }

    fn create_table(
        &self,
        _txn: &TxnContext,
        schema_name: &str,
        table_name: &str,
        _columns: &[Field],
    ) -> Result<Arc<dyn TableStorage>> {
        Err(Error::not_implemented(format!(
            "native storage table creation for `{schema_name}.{table_name}` migrates in Phase 3"
        )))
    }

    fn drop_table(&self, _txn: &TxnContext, schema_name: &str, table_name: &str) -> Result<()> {
        Err(Error::not_implemented(format!(
            "native storage table drop for `{schema_name}.{table_name}` migrates in Phase 3"
        )))
    }

    fn checkpoint(&self) -> Result<()> {
        Ok(())
    }
}

/// Native columnar file storage engine factory.
#[derive(Debug, Default, Clone, Copy)]
pub struct NativeStorageEngine;

impl NativeStorageEngine {
    /// Creates a new native storage engine instance.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl StorageEngine for NativeStorageEngine {
    fn name(&self) -> &'static str {
        "native"
    }

    fn open(&self, options: &StorageOptions) -> Result<Arc<dyn AttachedStorage>> {
        let catalog = match options.location.local_path() {
            Some(path) if path.exists() => Some(Catalog::open(&path)?),
            _ => None,
        };
        Ok(Arc::new(NativeAttachedStorage {
            location: options.location.clone(),
            read_only: options.read_only,
            catalog,
        }))
    }
}

/// Downcasts a [`PersistedTable`] handle to its underlying native [`Reader`], if backed by
/// `brew-storage-native`.
#[must_use]
pub fn native_reader(table: &dyn PersistedTable) -> Option<&Reader> {
    table.downcast_ref::<Reader>()
}

impl PersistedTable for Reader {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn to_table_storage(&self) -> Arc<dyn TableStorage> {
        Arc::new(NativeTableStorage::new(Arc::new(self.clone())))
    }

    fn table_name(&self) -> &str {
        self.table().name()
    }

    fn fields(&self) -> &[Field] {
        self.table().fields()
    }

    fn row_count(&self) -> usize {
        self.table().rows()
    }

    fn clustering(&self) -> Option<&Clustering> {
        self.table().clustering()
    }

    fn constraints(&self) -> &Constraints {
        self.table().constraints()
    }

    fn parts(&self) -> usize {
        self.parts()
    }

    fn part_rows(&self, part: usize) -> usize {
        self.part_rows(part)
    }

    fn stripe_parts(&self) -> Vec<StdRange<usize>> {
        self.stripe_parts()
    }

    fn stripe_rows(&self, stripe: usize) -> usize {
        self.stripe_rows(stripe)
    }

    fn keep_stripes(&self, stripes: usize) {
        self.keep_stripes(stripes);
    }

    fn gone(&self) -> Option<&GoneRows> {
        self.gone()
    }

    fn held_whole(&self, column: usize) -> Option<Arc<Vector>> {
        self.held_whole(column)
    }

    fn hold_whole(&self, column: usize, vector: &Arc<Vector>) {
        self.hold_whole(column, vector);
    }

    fn stored_parts(&self, column: usize) -> Result<Vec<StoredPart>> {
        self.stored(column)
    }

    fn read_part(&self, part: usize, columns: &[usize]) -> Result<Chunk> {
        self.read(part, columns)
    }

    fn read_part_sparse(&self, part: usize, columns: &[usize]) -> Result<Chunk> {
        self.read_sparse(part, columns)
    }

    fn read_rows(
        &self,
        part: usize,
        columns: &[usize],
        positions: &[u32],
        whole: bool,
    ) -> Result<Chunk> {
        self.read_rows(part, columns, positions, whole)
    }

    fn rows_holding(
        &self,
        part: usize,
        column: usize,
        sequences: &[Sequence],
        negated: bool,
    ) -> Result<Option<Vec<u32>>> {
        self.rows_holding(part, column, sequences, negated)
    }

    fn rows_equal(
        &self,
        part: usize,
        column: usize,
        literals: &[&[u8]],
    ) -> Result<Option<Vec<u32>>> {
        self.rows_equal(part, column, literals)
    }

    fn skips(&self, part: usize, probes: &[Probe]) -> bool {
        self.skips(part, probes)
    }

    fn certain(&self, part: usize, probes: &[Probe]) -> bool {
        self.certain(part, probes)
    }

    fn ruled_by(&self, part: usize, column: usize, rule: &dyn Fn(&Range) -> bool) -> bool {
        self.ruled_by(part, column, rule)
    }

    fn part_range(&self, part: usize, column: usize) -> Option<Range> {
        self.part_range(part, column)
    }

    fn stripe_skips(&self, stripe: usize, probes: &[Probe]) -> bool {
        self.stripe_skips(stripe, probes)
    }

    fn stripe_ruled_by(&self, stripe: usize, column: usize, rule: &dyn Fn(&Range) -> bool) -> bool {
        self.stripe_ruled_by(stripe, column, rule)
    }

    fn top_frequencies(&self, column: usize, top: usize) -> Result<Option<Vec<(Value, u64)>>> {
        self.top_frequencies(column, top)
    }

    fn exact_frequencies(&self, column: usize) -> Result<Option<Vec<(Value, u64)>>> {
        self.exact_frequencies(column)
    }

    fn frequency_prefix(&self, column: usize) -> Result<Option<FrequencyPrefix>> {
        self.frequency_prefix(column)
    }

    fn frequency_occurrences(&self, column: usize) -> Result<Option<FrequencyOccurrences>> {
        self.frequency_occurrences(column)
    }

    fn frequency_codes(&self, column: usize) -> Result<Option<FrequencyCodes>> {
        self.frequency_codes(column)
    }

    fn distinct_values(&self, column: usize) -> Result<Option<u64>> {
        self.distinct_values(column)
    }

    fn null_count(&self, column: usize) -> Result<u64> {
        self.null_count(column)
    }

    fn text_extremes(&self, column: usize) -> Result<Option<(Value, Value)>> {
        self.text_extremes(column)
    }

    fn exact_extremes(&self, column: usize) -> Result<Option<(Bound, Bound)>> {
        self.exact_extremes(column)
    }

    fn exact_sum(&self, column: usize) -> Result<Option<(i128, u64)>> {
        self.exact_sum(column)
    }

    fn gone_sums(
        &self,
        gone: &GoneRows,
        before: Option<&GoneRows>,
    ) -> Result<Vec<Option<(i128, u64)>>> {
        self.gone_sums(gone, before)
    }

    fn zones(&self) -> Arc<dyn Zones> {
        Arc::new(crate::Stripes::new(self.clone()))
    }

    fn frequencies(&self) -> Arc<dyn Frequencies> {
        Arc::new(crate::Common::new(self.clone()))
    }

    fn distincts(&self) -> Vec<(String, Stat<u64>)> {
        crate::distincts(self).unwrap_or_default()
    }

    fn facts(&self) -> Arc<ColumnFacts> {
        crate::facts(self)
    }

    fn ascending(&self) -> Vec<String> {
        crate::ascending(self)
    }

    fn widths(&self) -> Vec<(String, u64)> {
        crate::widths(self)
    }

    fn usable_section_head(&self, kind: &[u8; 8], id: u64, len: usize) -> Option<Vec<u8>> {
        let table = self.table();
        let held = table
            .sections()
            .iter()
            .find(|held| held.kind == *kind && held.id == id)
            .filter(|held| held.usable(table.generation()))?;
        self.payload_head(held, len).ok()
    }

    fn usable_section_payload(&self, kind: &[u8; 8], id: u64) -> Option<Vec<u8>> {
        let table = self.table();
        let held = table
            .sections()
            .iter()
            .find(|held| held.kind == *kind && held.id == id)
            .filter(|held| held.usable(table.generation()))?;
        self.payload(held).ok()
    }

    fn holds_key_map(&self, column: usize) -> bool {
        crate::graph::holds_key_map(self, column)
    }

    fn holds_identity_key_map(&self, column: usize) -> bool {
        crate::graph::holds_identity_key_map(self, column)
    }

    fn shared_key_map(&self, column: usize) -> Option<Arc<brew_storage::graph_model::KeyMap>> {
        crate::graph::shared_key_map(self, column)
    }

    fn key_map(&self, column: usize) -> Option<brew_storage::graph_model::KeyMap> {
        crate::graph::key_map(self, column)
    }

    fn refused_key_map(&self, column: usize) -> Option<(brew_storage::graph_model::Form, u64)> {
        crate::graph::refused_key_map(self, column)
    }

    fn link_parent(&self, column: usize) -> Option<(String, usize)> {
        crate::graph::link_parent(self, column)
    }

    fn adjacency_parent(&self, column: usize) -> Option<(String, usize)> {
        crate::graph::adjacency_parent(self, column)
    }

    fn stored_degrees(&self, column: usize) -> Option<brew_storage::graph_model::Degrees> {
        crate::graph::stored_degrees(self, column)
    }

    fn stored_spans(&self, column: usize) -> Vec<brew_storage::graph_model::Span> {
        crate::graph::stored_spans(self, column)
    }

    fn stored_relationships(&self) -> Vec<(usize, String, usize)> {
        crate::graph::stored_relationships(self)
    }

    fn refused_link(&self, column: usize) -> Option<(brew_storage::graph_model::link::Form, u64)> {
        crate::graph::refused_link(self, column)
    }

    fn shared_link(
        &self,
        parent: &dyn PersistedTable,
        edge: &brew_storage::graph_model::Edge,
    ) -> Option<Arc<brew_storage::graph_model::Link>> {
        let parent = native_reader(parent)?;
        crate::graph::shared_link(self, parent, edge)
    }

    fn stored_link(
        &self,
        parent: &dyn PersistedTable,
        edge: &brew_storage::graph_model::Edge,
    ) -> Option<brew_storage::graph_model::Link> {
        let parent = native_reader(parent)?;
        crate::graph::stored_link(self, parent, edge)
    }

    fn shared_adjacency(
        &self,
        parent: &dyn PersistedTable,
        edge: &brew_storage::graph_model::Edge,
    ) -> Option<Arc<brew_storage::graph_model::Adjacency>> {
        let parent = native_reader(parent)?;
        crate::graph::shared_adjacency(self, parent, edge)
    }

    fn stored_link_counts(
        &self,
        parent: &dyn PersistedTable,
        edge: &brew_storage::graph_model::Edge,
    ) -> Option<brew_storage::graph_model::Counts> {
        let parent = native_reader(parent)?;
        crate::graph::stored_link_counts(self, parent, edge)
    }

    fn measured_link_counts(
        &self,
        parent: &dyn PersistedTable,
        edge: &brew_storage::graph_model::Edge,
    ) -> Option<(u64, u64)> {
        let parent = native_reader(parent)?;
        crate::graph::measured_counts(self, parent, edge)
    }

    fn has_run_projection(&self, order_column: usize, group_column: usize) -> Result<bool> {
        self.has_run_projection(order_column, group_column)
    }

    fn grouped_distinct_run_projection(
        &self,
        order_column: usize,
        group_column: usize,
        limit: usize,
        workers: usize,
    ) -> Result<Option<Vec<(i32, u64)>>> {
        self.grouped_distinct_run_projection_with_workers(
            order_column,
            group_column,
            limit,
            workers,
        )
    }

    fn open_run_projection(
        &self,
        order_column: usize,
        group_column: usize,
    ) -> Result<Option<Arc<dyn brew_storage::persisted::RunProjectionScanner>>> {
        Ok(self
            .owned_run_projection_scan(order_column, group_column)?
            .map(|scan| Arc::new(scan) as Arc<dyn brew_storage::persisted::RunProjectionScanner>))
    }

    fn posting_rows_for(
        &self,
        column: usize,
        sparse_ratio: usize,
        match_codes: &dyn Fn(&Arc<Vector>) -> Option<Vec<u32>>,
    ) -> Option<brew_storage::graph_model::Rids> {
        let rows = self.table().rows();
        let dictionary = self.global_dictionary(column).ok()??;
        if dictionary.len().saturating_mul(crate::postings::FEWEST_ROWS_PER_VALUE) > rows {
            return None;
        }
        let index = self.value_rows(column)?;
        if dictionary.len() != index.values()
            || index
                .held(&[])
                .is_none_or(|whole| whole.saturating_mul(sparse_ratio as u64) > index.rows())
        {
            return None;
        }
        let codes = match_codes(&dictionary)?;
        let held = index.held(&codes)?;
        if held.saturating_mul(sparse_ratio as u64) > index.rows() {
            return None;
        }
        index.rows_of(self, &codes).ok()
    }
}

#[cfg(test)]
mod tests {
    use brew_common::LogicalType;
    use brew_storage::engine::TxnId;

    use super::*;
    use crate::Writer;

    #[test]
    fn native_table_storage_scans_fetches_rows_and_evaluates_exact_aggregates() {
        let dir = std::env::temp_dir().join(format!(
            "brew-storage-native-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).expect("mkdir");
        let path = dir.join("sample.brew");

        let fields = vec![
            Field::new("id", LogicalType::BigInt),
            Field::new("name", LogicalType::Varchar),
        ];
        let chunk = Chunk::new(vec![
            Vector::from_values(
                LogicalType::BigInt,
                &[Value::BigInt(10), Value::BigInt(20), Value::BigInt(30)],
            )
            .expect("ids"),
            Vector::from_values(
                LogicalType::Varchar,
                &[
                    Value::Varchar("alpha".into()),
                    Value::Varchar("beta".into()),
                    Value::Varchar("gamma".into()),
                ],
            )
            .expect("names"),
        ])
        .expect("chunk");

        let mut writer = Writer::create(&path, "items", fields).expect("writer");
        writer.append(&chunk).expect("append");
        writer.finish().expect("finish");

        let catalog = Catalog::open(&path).expect("catalog open");
        let reader = Arc::new(catalog.table("items").expect("table open"));
        let storage = NativeTableStorage::new(reader);

        assert_eq!(storage.backend_name(), "native");
        assert_eq!(
            storage.statistics().row_count(),
            Some(Stat::exact(3, Provenance::RowCount))
        );

        let exact = storage.exact_aggregate().expect("exact aggregate");
        assert_eq!(exact.evaluate(ExactAggregateOp::CountStar), Some(Value::BigInt(3)));
        assert_eq!(exact.evaluate(ExactAggregateOp::Sum(0)), Some(Value::HugeInt(60)));

        let lookup = storage.row_lookup().expect("row lookup");
        let mut fetched = Chunk::empty(&[LogicalType::Varchar]);
        lookup.fetch(&[2, 0], &[1], &mut fetched).expect("fetch");
        assert_eq!(fetched.len(), 2);
        assert_eq!(fetched.value_at(0, 0), Value::Varchar("gamma".into()));
        assert_eq!(fetched.value_at(1, 0), Value::Varchar("alpha".into()));

        let txn = TxnContext::read_only(TxnId(1), 1);
        let source = storage
            .create_scan(&txn, &ScanRequest { columns: vec![0], limit: Some(2), ..Default::default() })
            .expect("scan");
        let plan = source.prepare(&ScanHints::default()).expect("prepare");
        assert_eq!(plan.estimated_rows, Some(3));
        let mut cursor = source.init_local().expect("cursor");
        let mut out = Chunk::empty(&[LogicalType::BigInt]);
        assert_eq!(cursor.next_chunk(&mut out).expect("next"), SourceStatus::HaveMore);
        assert_eq!(out.len(), 2);
        assert_eq!(out.value_at(0, 0), Value::BigInt(10));
        assert_eq!(out.value_at(1, 0), Value::BigInt(20));
        assert_eq!(cursor.next_chunk(&mut out).expect("done"), SourceStatus::Finished);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
