//! Cask single-file columnar [`StorageEngine`], [`AttachedStorage`], [`TableStorage`],
//! [`TableScanner`], [`RowLookup`], and [`ExactAggregate`] implementation over [`Catalog`] and
//! [`Reader`].

use std::any::Any;
use std::collections::BTreeMap;
use std::ops::Range as StdRange;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use brew_common::bounds::{Bound, Frequencies, Zones};
use brew_common::{Clustering, ColumnFacts, Error, Field, Provenance, Result, Stat, Value};
use brew_io::vfs::Location;
use brew_storage::engine::{
    AttachedStorage, ExactAggregate, ExactAggregateOp, RowLookup, StorageEngine, StorageOptions,
    TableStorage, TableWriter, TxnContext,
};
use brew_storage::persisted::{
    Constraints, FrequencyCodes, FrequencyOccurrences, FrequencyPrefix, GoneRows, PersistedTable,
    StoredPart,
};
use brew_storage::table_scanner::{
    ColumnStatistics, LocalScanCursor, MorselPlan, ScanCapabilities, ScanHints, ScanRequest,
    ScanStatus, TableScanner, TableStatistics,
};
use brew_storage::{Probe, Range};
use brew_vector::encoding::sequence::Sequence;
use brew_vector::{Chunk, Selection, Vector};

use crate::{Catalog, Reader, Writer};

/// Cask columnar table storage backed by a [`Reader`].
#[derive(Debug)]
pub struct CaskTableStorage {
    reader: Arc<Reader>,
    stats: CaskTableStatistics,
}

impl CaskTableStorage {
    /// Wraps an opened Cask [`Reader`] behind [`TableStorage`].
    #[must_use]
    pub fn new(reader: Arc<Reader>) -> Self {
        let stats = CaskTableStatistics { reader: Arc::clone(&reader) };
        Self { reader, stats }
    }

    /// Returns the underlying Cask [`Reader`] for specialized fast paths.
    #[must_use]
    pub fn reader(&self) -> &Arc<Reader> {
        &self.reader
    }
}

#[derive(Debug)]
struct CaskTableStatistics {
    reader: Arc<Reader>,
}

impl TableStatistics for CaskTableStatistics {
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
struct CaskExactAggregate {
    reader: Arc<Reader>,
}

impl ExactAggregate for CaskExactAggregate {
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
struct CaskRowLookup {
    reader: Arc<Reader>,
    part_starts: Vec<u64>,
}

impl CaskRowLookup {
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

impl RowLookup for CaskRowLookup {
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
        let mut by_part: BTreeMap<usize, Vec<(u32, usize)>> = BTreeMap::new();
        for (out_idx, &rid) in row_ids.iter().enumerate() {
            let (part, pos) = self.locate(rid).ok_or_else(|| {
                Error::invalid_input(format!("row id {rid} out of range for Cask table"))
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
            let indices = requests
                .iter()
                .map(|&(pos, _)| {
                    unique_positions
                        .binary_search(&pos)
                        .map_err(|_| Error::internal("missing row position in fetched chunk"))
                })
                .collect::<Result<Vec<_>>>()?;
            for (column, output) in chunk.columns().iter().zip(&mut col_values) {
                let picked = column.try_values_visited(&indices)?;
                for ((_, at), value) in requests.iter().zip(picked) {
                    output[*at] = value;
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
struct CaskTableScanner {
    schema: Vec<Field>,
    columns: Vec<usize>,
    reader: Arc<Reader>,
    next_part: Arc<AtomicUsize>,
    part_count: usize,
    limit: Option<u64>,
    emitted: Arc<AtomicU64>,
}

#[derive(Debug)]
struct CaskScanCursor {
    columns: Vec<usize>,
    reader: Arc<Reader>,
    next_part: Arc<AtomicUsize>,
    part_count: usize,
    limit: Option<u64>,
    emitted: Arc<AtomicU64>,
}

impl LocalScanCursor for CaskScanCursor {
    fn next_chunk(&mut self, out: &mut Chunk) -> Result<ScanStatus> {
        loop {
            if let Some(limit) = self.limit
                && self.emitted.load(Ordering::Relaxed) >= limit
            {
                return Ok(ScanStatus::Finished);
            }
            let part = self.next_part.fetch_add(1, Ordering::Relaxed);
            if part >= self.part_count {
                return Ok(ScanStatus::Finished);
            }
            let chunk = self.reader.read(part, &self.columns)?;
            if chunk.is_empty() {
                continue;
            }
            if let Some(limit) = self.limit {
                let prev = self.emitted.fetch_add(chunk.len() as u64, Ordering::Relaxed);
                if prev >= limit {
                    return Ok(ScanStatus::Finished);
                }
                let remaining = (limit - prev) as usize;
                if chunk.len() > remaining {
                    *out = chunk.select(&Selection::identity(remaining))?;
                    return Ok(ScanStatus::HaveMore);
                }
            }
            *out = chunk;
            return Ok(ScanStatus::HaveMore);
        }
    }
}

impl TableScanner for CaskTableScanner {
    fn name(&self) -> &'static str {
        "cask_scan"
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
        Ok(Box::new(CaskScanCursor {
            columns: self.columns.clone(),
            reader: Arc::clone(&self.reader),
            next_part: Arc::clone(&self.next_part),
            part_count: self.part_count,
            limit: self.limit,
            emitted: Arc::clone(&self.emitted),
        }))
    }
}

/// Transactional incremental [`TableWriter`] backed by Cask [`Writer::extend`] and
/// [`Writer::restate_dropping`].
#[derive(Debug)]
struct CaskTableWriter {
    path: PathBuf,
    reader: Arc<Reader>,
    appended: Vec<Chunk>,
    deleted_rows: Vec<u64>,
}

impl CaskTableWriter {
    fn new(path: PathBuf, reader: Arc<Reader>) -> Self {
        Self { path, reader, appended: Vec::new(), deleted_rows: Vec::new() }
    }

    fn build_gone_rows(&self) -> Result<Option<GoneRows>> {
        if self.deleted_rows.is_empty() {
            return Ok(self.reader.gone().cloned());
        }
        let mut by_part: BTreeMap<usize, Vec<u64>> = BTreeMap::new();
        if let Some(existing) = self.reader.gone() {
            for (part, words) in &existing.parts {
                by_part.insert(*part, words.to_vec());
            }
        }
        let mut part_starts = Vec::with_capacity(self.reader.parts() + 1);
        let mut offset = 0u64;
        part_starts.push(0);
        for part in 0..self.reader.parts() {
            offset += self.reader.part_rows(part) as u64;
            part_starts.push(offset);
        }
        for &rid in &self.deleted_rows {
            let part = match part_starts.binary_search(&rid) {
                Ok(idx) => idx,
                Err(idx) => idx.saturating_sub(1),
            };
            if part >= self.reader.parts() {
                return Err(Error::invalid_input(format!(
                    "row id {rid} out of range for table `{}` ({} rows)",
                    self.reader.table().name(),
                    self.reader.table().rows()
                )));
            }
            let local = (rid - part_starts[part]) as usize;
            let part_rows = self.reader.part_rows(part);
            let words_needed = part_rows.div_ceil(64);
            let words = by_part.entry(part).or_insert_with(|| vec![0u64; words_needed]);
            if words.len() < words_needed {
                words.resize(words_needed, 0);
            }
            words[local / 64] |= 1u64 << (local % 64);
        }
        let mut total = 0usize;
        let parts = by_part
            .into_iter()
            .map(|(part, words)| {
                let count: u32 = words.iter().map(|w| w.count_ones()).sum();
                total = total.saturating_add(count as usize);
                (part, words.into_boxed_slice())
            })
            .collect();
        let mut gone = self.reader.gone().cloned().unwrap_or_default();
        gone.parts = parts;
        gone.total = total;
        gone.sums.clear();
        Ok(Some(gone))
    }
}

impl TableWriter for CaskTableWriter {
    fn append(&mut self, chunk: &Chunk) -> Result<u64> {
        let expected = self.reader.table().fields().len();
        if chunk.columns().len() != expected {
            return Err(Error::invalid_input(format!(
                "column count mismatch: expected {expected}, got {}",
                chunk.columns().len()
            )));
        }
        let rows = chunk.len() as u64;
        if rows > 0 {
            self.appended.push(chunk.clone());
        }
        Ok(rows)
    }

    fn delete_rows(&mut self, row_ids: &[u64]) -> Result<u64> {
        self.deleted_rows.extend_from_slice(row_ids);
        Ok(row_ids.len() as u64)
    }

    fn update_rows(&mut self, _row_ids: &[u64], _chunk: &Chunk) -> Result<u64> {
        Err(Error::not_implemented(
            "in-place row-id update via CaskTableWriter is not yet implemented",
        ))
    }

    fn finish(self: Box<Self>) -> Result<()> {
        let table_name = self.reader.table().name().to_owned();
        let gone = self.build_gone_rows()?;
        if !self.appended.is_empty() {
            let fields = self.reader.table().fields().to_vec();
            let mut writer = Writer::extend(&self.path, &table_name, fields)?;
            if let Some(marks) = gone {
                writer = writer.with_marks(vec![(table_name, marks)]);
            }
            for chunk in &self.appended {
                writer.append(chunk)?;
            }
            writer.finish()?;
            return Ok(());
        }
        if !self.deleted_rows.is_empty() {
            let catalog = Catalog::open(&self.path)?;
            let views: Vec<_> = catalog.views().cloned().collect();
            let anchor = catalog.log_anchor().cloned();
            let marks = gone.map(|g| vec![(table_name, g)]).unwrap_or_default();
            Writer::restate_dropping(&self.path, &views, anchor.as_ref(), &marks, &[])?;
        }
        Ok(())
    }

    fn abort(self: Box<Self>) -> Result<()> {
        Ok(())
    }
}

impl TableStorage for CaskTableStorage {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn backend_name(&self) -> &'static str {
        "cask"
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

    fn create_scanner(
        &self,
        _txn: &TxnContext,
        request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>> {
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
        Ok(Arc::new(CaskTableScanner {
            schema: projected_schema,
            columns,
            reader: Arc::clone(&self.reader),
            next_part: Arc::new(AtomicUsize::new(0)),
            part_count,
            limit: request.limit,
            emitted: Arc::new(AtomicU64::new(0)),
        }))
    }

    fn create_writer(&self, txn: &TxnContext) -> Result<Box<dyn TableWriter>> {
        if txn.read_only {
            return Err(Error::invalid_input(
                "cannot create table writer in a read-only transaction",
            ));
        }
        let path = self.reader.path().ok_or_else(|| {
            Error::invalid_input("Cask table has no backing file path for incremental writes")
        })?;
        Ok(Box::new(CaskTableWriter::new(path.to_path_buf(), Arc::clone(&self.reader))))
    }

    fn row_lookup(&self) -> Option<Arc<dyn RowLookup>> {
        Some(Arc::new(CaskRowLookup::new(Arc::clone(&self.reader))))
    }

    fn exact_aggregate(&self) -> Option<Arc<dyn ExactAggregate>> {
        Some(Arc::new(CaskExactAggregate { reader: Arc::clone(&self.reader) }))
    }
}

/// An opened Cask database file container.
#[derive(Debug)]
pub struct CaskAttachedStorage {
    location: Location,
    read_only: bool,
    catalog: Option<Catalog>,
}

impl CaskAttachedStorage {
    /// Opens a table stored inside this Cask container as a [`TableStorage`].
    ///
    /// # Errors
    /// Returns an error if the container has no opened catalog or the table cannot be opened.
    pub fn open_table(&self, table_name: &str) -> Result<Arc<dyn TableStorage>> {
        let catalog = self.catalog.as_ref().ok_or_else(|| {
            Error::invalid_input(format!(
                "cask storage at `{}` has not been initialized on disk",
                self.location.as_str()
            ))
        })?;
        let reader = Arc::new(catalog.table(table_name)?);
        Ok(Arc::new(CaskTableStorage::new(reader)))
    }
}

impl AttachedStorage for CaskAttachedStorage {
    fn engine_name(&self) -> &'static str {
        "cask"
    }

    fn location(&self) -> &Location {
        &self.location
    }

    fn is_read_only(&self) -> bool {
        self.read_only
    }

    fn create_table(
        &self,
        txn: &TxnContext,
        _schema_name: &str,
        table_name: &str,
        columns: &[Field],
    ) -> Result<Arc<dyn TableStorage>> {
        if self.read_only || txn.read_only {
            return Err(Error::invalid_input(format!(
                "cannot create table `{table_name}` on read-only Cask storage"
            )));
        }
        let path = self.location.local_path().ok_or_else(|| {
            Error::invalid_input(format!(
                "Cask storage location `{}` is not a local filesystem path",
                self.location.as_str()
            ))
        })?;
        let writer = if path.exists() {
            Writer::open(&path, table_name, columns.to_vec())?
        } else {
            Writer::create(&path, table_name, columns.to_vec())?
        };
        writer.finish()?;
        let catalog = Catalog::open(&path)?;
        let reader = Arc::new(catalog.table(table_name)?);
        Ok(Arc::new(CaskTableStorage::new(reader)))
    }

    fn drop_table(&self, txn: &TxnContext, _schema_name: &str, table_name: &str) -> Result<()> {
        if self.read_only || txn.read_only {
            return Err(Error::invalid_input(format!(
                "cannot drop table `{table_name}` on read-only Cask storage"
            )));
        }
        let path = self.location.local_path().ok_or_else(|| {
            Error::invalid_input(format!(
                "Cask storage location `{}` is not a local filesystem path",
                self.location.as_str()
            ))
        })?;
        if !path.exists() {
            return Ok(());
        }
        let catalog = Catalog::open(&path)?;
        let views: Vec<_> = catalog.views().cloned().collect();
        let anchor = catalog.log_anchor().cloned();
        Writer::restate_dropping(&path, &views, anchor.as_ref(), &[], &[table_name.to_owned()])
    }

    fn checkpoint(&self) -> Result<()> {
        Ok(())
    }
}

/// Cask columnar file storage engine factory.
#[derive(Debug, Default, Clone, Copy)]
pub struct CaskStorageEngine;

impl CaskStorageEngine {
    /// Creates a new Cask storage engine instance.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl StorageEngine for CaskStorageEngine {
    fn name(&self) -> &'static str {
        "cask"
    }

    fn open(&self, options: &StorageOptions) -> Result<Arc<dyn AttachedStorage>> {
        let catalog = match options.location.local_path() {
            Some(path) if path.exists() => Some(Catalog::open(&path)?),
            _ => None,
        };
        Ok(Arc::new(CaskAttachedStorage {
            location: options.location.clone(),
            read_only: options.read_only,
            catalog,
        }))
    }
}

/// Downcasts a [`PersistedTable`] handle to its underlying Cask [`Reader`], if backed by
/// `brew-storage-cask`.
#[must_use]
pub fn cask_reader(table: &dyn PersistedTable) -> Option<&Reader> {
    table.downcast_ref::<Reader>()
}

impl PersistedTable for Reader {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn to_table_storage(&self) -> Arc<dyn TableStorage> {
        Arc::new(CaskTableStorage::new(Arc::new(self.clone())))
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
        let parent = cask_reader(parent)?;
        crate::graph::shared_link(self, parent, edge)
    }

    fn stored_link(
        &self,
        parent: &dyn PersistedTable,
        edge: &brew_storage::graph_model::Edge,
    ) -> Option<brew_storage::graph_model::Link> {
        let parent = cask_reader(parent)?;
        crate::graph::stored_link(self, parent, edge)
    }

    fn shared_adjacency(
        &self,
        parent: &dyn PersistedTable,
        edge: &brew_storage::graph_model::Edge,
    ) -> Option<Arc<brew_storage::graph_model::Adjacency>> {
        let parent = cask_reader(parent)?;
        crate::graph::shared_adjacency(self, parent, edge)
    }

    fn stored_link_counts(
        &self,
        parent: &dyn PersistedTable,
        edge: &brew_storage::graph_model::Edge,
    ) -> Option<brew_storage::graph_model::Counts> {
        let parent = cask_reader(parent)?;
        crate::graph::stored_link_counts(self, parent, edge)
    }

    fn measured_link_counts(
        &self,
        parent: &dyn PersistedTable,
        edge: &brew_storage::graph_model::Edge,
    ) -> Option<(u64, u64)> {
        let parent = cask_reader(parent)?;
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

    fn carries_links(&self) -> bool {
        crate::graph::carries_links(self)
    }

    fn filed(&self) -> Option<brew_storage::persisted::Filed> {
        Some(self.filed())
    }

    fn storage_footprint(&self) -> (u64, u64) {
        let layout = self.layout();
        (layout.columns_total().saturating_add(layout.indexes), layout.directory)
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
    fn cask_table_storage_scans_fetches_rows_and_evaluates_exact_aggregates() {
        let dir = std::env::temp_dir().join(format!(
            "brew-storage-cask-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).expect("mkdir");
        let path = dir.join("sample.brew");

        let fields =
            vec![Field::new("id", LogicalType::BigInt), Field::new("name", LogicalType::Varchar)];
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
        let storage = CaskTableStorage::new(reader);

        assert_eq!(CaskStorageEngine::new().name(), "cask");
        assert_eq!(storage.backend_name(), "cask");
        assert_eq!(storage.statistics().row_count(), Some(Stat::exact(3, Provenance::RowCount)));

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
            .create_scanner(
                &txn,
                &ScanRequest { columns: vec![0], limit: Some(2), ..Default::default() },
            )
            .expect("scan");
        assert_eq!(source.name(), "cask_scan");
        let plan = source.prepare(&ScanHints::default()).expect("prepare");
        assert_eq!(plan.estimated_rows, Some(3));
        let mut cursor = source.init_local().expect("cursor");
        let mut out = Chunk::empty(&[LogicalType::BigInt]);
        assert_eq!(cursor.next_chunk(&mut out).expect("next"), ScanStatus::HaveMore);
        assert_eq!(out.len(), 2);
        assert_eq!(out.value_at(0, 0), Value::BigInt(10));
        assert_eq!(out.value_at(1, 0), Value::BigInt(20));
        assert_eq!(cursor.next_chunk(&mut out).expect("done"), ScanStatus::Finished);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn cask_table_writer_appends_deletes_and_attached_storage_manages_tables() {
        let dir = std::env::temp_dir().join(format!(
            "brew-storage-cask-writer-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).expect("mkdir");
        let path = dir.join("managed.brew");

        let engine = CaskStorageEngine::new();
        let attached = engine
            .open(&StorageOptions {
                location: Location::new(path.to_string_lossy().into_owned()),
                read_only: false,
                memory_limit: None,
            })
            .expect("open");
        let txn = TxnContext::read_write(TxnId(1), 1);
        let fields = vec![Field::new("id", LogicalType::BigInt)];
        let table = attached.create_table(&txn, "main", "nums", &fields).expect("create_table");

        let mut writer = table.create_writer(&txn).expect("create_writer");
        let chunk = Chunk::new(vec![
            Vector::from_values(
                LogicalType::BigInt,
                &[Value::BigInt(1), Value::BigInt(2), Value::BigInt(3)],
            )
            .expect("vec"),
        ])
        .expect("chunk");
        assert_eq!(writer.append(&chunk).expect("append"), 3);
        writer.finish().expect("finish");

        let reopened = Catalog::open(&path).expect("reopen").table("nums").expect("table");
        assert_eq!(reopened.table().rows(), 3);
        assert!(reopened.filed() != (0, None));
        let (data_bytes, dir_bytes) = PersistedTable::storage_footprint(&reopened);
        assert!(data_bytes > 0 && dir_bytes > 0);

        let storage2 = CaskTableStorage::new(Arc::new(reopened));
        let mut del_writer = storage2.create_writer(&txn).expect("delete writer");
        assert_eq!(del_writer.delete_rows(&[1]).expect("delete row 1"), 1);
        del_writer.finish().expect("finish delete");

        let after_delete = Catalog::open(&path).expect("reopen2").table("nums").expect("table2");
        assert_eq!(after_delete.gone().map(|g| g.total), Some(1));

        attached.drop_table(&txn, "main", "nums").expect("drop_table");
        let after_drop = Catalog::open(&path).expect("reopen3");
        assert!(after_drop.table("nums").is_err());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
