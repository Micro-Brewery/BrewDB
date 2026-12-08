//! Real [`TableFunction`], [`DataSource`], and [`CopyFormat`] implementations for Parquet and CSV.

use std::collections::BTreeMap;
use std::io::{self, Write};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};

use brew_common::{Error, Field, LogicalType, Provenance, Result, Stat, Value};
use brew_storage::datasource::{
    DataSource, LocalScanCursor, MorselPlan, ScanCapabilities, ScanHints, ScanRequest,
    SourceStatus, TableStatistics,
};
use brew_storage::table_function::{
    TableFunction, TableFunctionArgs, TableFunctionBindData, TableFunctionRegistry,
};
use brew_functions::common::cast::cast_value;
use brew_io::vfs::SequentialWriter;
use brew_storage::engine::{CopyFormat, CopyWriter};
use brew_vector::compress::Codec;
use brew_vector::{Chunk, Selection};

use crate::csv::{Given, Reader as CsvReader};
use crate::file::{csv_given, files, open_csv, open_parquet};
use crate::parquet::{Reader as ParquetReader, Writer as ParquetWriter};

/// Default row-group target size for [`ParquetCopyFormat`].
const DEFAULT_PARQUET_ROW_GROUP_ROWS: usize = 122_880;

fn extract_paths(args: &TableFunctionArgs, fn_name: &str) -> Result<Vec<String>> {
    let first = args.positional.first().ok_or_else(|| {
        Error::invalid_input(format!("{fn_name} requires a file path or list of file paths"))
    })?;
    let patterns: Vec<&str> = match first {
        Value::Varchar(path) => vec![path.as_str()],
        Value::List { values, .. } => {
            if values.is_empty() {
                return Err(Error::invalid_input(format!(
                    "{fn_name} file list must contain at least one path"
                )));
            }
            let mut out = Vec::with_capacity(values.len());
            for v in values {
                match v {
                    Value::Varchar(s) => out.push(s.as_str()),
                    _ => {
                        return Err(Error::invalid_input(format!(
                            "{fn_name} file list entries must be VARCHAR"
                        )));
                    }
                }
            }
            out
        }
        _ => {
            return Err(Error::invalid_input(format!(
                "{fn_name} expects a VARCHAR path or VARCHAR[] list of paths"
            )));
        }
    };

    let mut resolved = Vec::new();
    for pattern in patterns {
        resolved.extend(files(pattern)?);
    }
    if resolved.is_empty() {
        return Err(Error::io(format!("{fn_name} matched no files")));
    }
    Ok(resolved)
}

fn projection_indices(schema: &[Field], requested: &[usize]) -> Result<(Vec<usize>, Vec<Field>)> {
    let indices = if requested.is_empty() {
        (0..schema.len()).collect::<Vec<_>>()
    } else {
        for &idx in requested {
            if idx >= schema.len() {
                return Err(Error::invalid_input(format!(
                    "scan column index {idx} out of bounds for schema of {} columns",
                    schema.len()
                )));
            }
        }
        requested.to_vec()
    };
    let projected = indices.iter().map(|&idx| schema[idx].clone()).collect();
    Ok((indices, projected))
}

fn apply_limit(chunk: Chunk, limit: Option<u64>, emitted: &AtomicU64) -> Result<Option<Chunk>> {
    let Some(max_rows) = limit else {
        return Ok(Some(chunk));
    };
    let len = chunk.len() as u64;
    if len == 0 {
        return Ok(Some(chunk));
    }
    let prev = emitted.fetch_add(len, Ordering::Relaxed);
    if prev >= max_rows {
        return Ok(None);
    }
    let keep = (max_rows - prev).min(len) as usize;
    if keep == chunk.len() {
        return Ok(Some(chunk));
    }
    let sel = Selection::identity(keep);
    Ok(Some(chunk.select(&sel)?))
}

#[derive(Debug, Clone)]
struct ParquetTableStatistics {
    total_rows: Option<u64>,
}

impl TableStatistics for ParquetTableStatistics {
    fn row_count(&self) -> Option<Stat<u64>> {
        self.total_rows.map(|rows| Stat::exact(rows, Provenance::RowCount))
    }
}

/// Bound state for [`ParquetTableFunction`].
#[derive(Debug)]
pub struct ParquetBindData {
    paths: Vec<String>,
    schema: Vec<Field>,
    stats: ParquetTableStatistics,
}

impl ParquetBindData {
    /// Returns the expanded list of Parquet files bound to this scan.
    #[must_use]
    pub fn paths(&self) -> &[String] {
        &self.paths
    }
}

impl TableFunctionBindData for ParquetBindData {
    fn schema(&self) -> &[Field] {
        &self.schema
    }

    fn statistics(&self) -> Option<&dyn TableStatistics> {
        Some(&self.stats)
    }
}

#[derive(Debug, Clone, Copy)]
struct ParquetMorsel {
    file_index: usize,
    row_group: usize,
}

#[derive(Debug)]
struct ParquetScanShared {
    readers: Vec<Arc<ParquetReader>>,
    projection: Vec<usize>,
    morsels: Vec<ParquetMorsel>,
    next_morsel: AtomicUsize,
    limit: Option<u64>,
    emitted_rows: AtomicU64,
}

/// Parallel row-group-morsel [`DataSource`] backed by [`crate::parquet::Reader`].
#[derive(Debug)]
pub struct ParquetDataSource {
    schema: Vec<Field>,
    estimated_rows: Option<u64>,
    shared: Arc<ParquetScanShared>,
}

impl ParquetDataSource {
    /// Builds a [`ParquetDataSource`] over one or more Parquet files.
    ///
    /// # Errors
    /// Returns an error if any file cannot be opened or the requested projection is invalid.
    pub fn open(paths: &[String], schema: &[Field], request: &ScanRequest) -> Result<Self> {
        let (projection, projected_schema) = projection_indices(schema, &request.columns)?;
        let mut readers = Vec::with_capacity(paths.len());
        let mut morsels = Vec::new();
        let mut total_rows = Some(0u64);

        for (file_index, path) in paths.iter().enumerate() {
            let reader = open_parquet(path)?;
            let rg_count = reader.metadata().row_groups.len();
            total_rows = match (total_rows, reader.rows()) {
                (Some(acc), Some(r)) => acc.checked_add(r),
                _ => None,
            };
            readers.push(Arc::new(reader));
            for row_group in 0..rg_count {
                morsels.push(ParquetMorsel { file_index, row_group });
            }
        }

        let estimated_rows = match (total_rows, request.limit) {
            (Some(rows), Some(lim)) => Some(rows.min(lim)),
            (Some(rows), None) => Some(rows),
            (None, Some(lim)) => Some(lim),
            (None, None) => None,
        };

        Ok(Self {
            schema: projected_schema,
            estimated_rows,
            shared: Arc::new(ParquetScanShared {
                readers,
                projection,
                morsels,
                next_morsel: AtomicUsize::new(0),
                limit: request.limit,
                emitted_rows: AtomicU64::new(0),
            }),
        })
    }
}

#[derive(Debug)]
struct ParquetScanCursor {
    shared: Arc<ParquetScanShared>,
    current: Option<ParquetReader>,
}

impl LocalScanCursor for ParquetScanCursor {
    fn next_chunk(&mut self, out: &mut Chunk) -> Result<SourceStatus> {
        loop {
            if let Some(limit) = self.shared.limit
                && self.shared.emitted_rows.load(Ordering::Relaxed) >= limit
            {
                self.current = None;
                return Ok(SourceStatus::Finished);
            }

            if let Some(reader) = self.current.as_mut() {
                if let Some(chunk) = reader.next_chunk()? {
                    if let Some(trimmed) =
                        apply_limit(chunk, self.shared.limit, &self.shared.emitted_rows)?
                    {
                        *out = trimmed;
                        return Ok(SourceStatus::HaveMore);
                    }
                    self.current = None;
                    return Ok(SourceStatus::Finished);
                }
                self.current = None;
            }

            let idx = self.shared.next_morsel.fetch_add(1, Ordering::Relaxed);
            let Some(&morsel) = self.shared.morsels.get(idx) else {
                return Ok(SourceStatus::Finished);
            };
            let mut reader =
                self.shared.readers[morsel.file_index].split(morsel.row_group..morsel.row_group + 1)?;
            reader.project(&self.shared.projection)?;
            self.current = Some(reader);
        }
    }
}

impl DataSource for ParquetDataSource {
    fn name(&self) -> &'static str {
        "parquet_scan"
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
            preserves_order: false,
        }
    }

    fn prepare(&self, hints: &ScanHints) -> Result<MorselPlan> {
        self.shared.next_morsel.store(0, Ordering::Relaxed);
        self.shared.emitted_rows.store(0, Ordering::Relaxed);
        let morsel_count = self.shared.morsels.len();
        let max_threads = hints.max_threads.max(1).min(morsel_count.max(1));
        Ok(MorselPlan {
            morsel_count: Some(morsel_count),
            estimated_rows: self.estimated_rows,
            max_threads,
        })
    }

    fn init_local(&self) -> Result<Box<dyn LocalScanCursor>> {
        Ok(Box::new(ParquetScanCursor { shared: Arc::clone(&self.shared), current: None }))
    }
}

/// Built-in Parquet scan table function (`read_parquet`).
#[derive(Debug, Default, Clone, Copy)]
pub struct ParquetTableFunction;

impl TableFunction for ParquetTableFunction {
    fn name(&self) -> &str {
        "read_parquet"
    }

    fn aliases(&self) -> &[&str] {
        &["parquet_scan"]
    }

    fn description(&self) -> &str {
        "Read one or more Parquet files"
    }

    fn supports_projection_pushdown(&self) -> bool {
        true
    }

    fn bind(&self, args: &TableFunctionArgs) -> Result<Arc<dyn TableFunctionBindData>> {
        let paths = extract_paths(args, "read_parquet")?;
        let first = open_parquet(&paths[0])?;
        let schema = first.fields();
        let mut total_rows = first.rows();
        for path in &paths[1..] {
            let reader = open_parquet(path)?;
            total_rows = match (total_rows, reader.rows()) {
                (Some(acc), Some(r)) => acc.checked_add(r),
                _ => None,
            };
        }
        Ok(Arc::new(ParquetBindData {
            paths,
            schema,
            stats: ParquetTableStatistics { total_rows },
        }))
    }

    fn create_scan(
        &self,
        bind_data: &Arc<dyn TableFunctionBindData>,
        request: &ScanRequest,
    ) -> Result<Arc<dyn DataSource>> {
        let bound = bind_data
            .downcast_ref::<ParquetBindData>()
            .ok_or_else(|| Error::internal("read_parquet received mismatched TableFunctionBindData"))?;
        Ok(Arc::new(ParquetDataSource::open(&bound.paths, &bound.schema, request)?))
    }
}

/// Bound state for [`CsvTableFunction`].
#[derive(Debug)]
pub struct CsvBindData {
    paths: Vec<String>,
    given: Given,
    schema: Vec<Field>,
}

impl CsvBindData {
    /// Returns the expanded list of CSV files bound to this scan.
    #[must_use]
    pub fn paths(&self) -> &[String] {
        &self.paths
    }
}

impl TableFunctionBindData for CsvBindData {
    fn schema(&self) -> &[Field] {
        &self.schema
    }
}

#[derive(Debug)]
struct CsvScanShared {
    paths: Vec<String>,
    given: Given,
    projection: Vec<usize>,
    next_file: AtomicUsize,
    limit: Option<u64>,
    emitted_rows: AtomicU64,
}

/// Multi-file [`DataSource`] backed by [`crate::csv::Reader`].
#[derive(Debug)]
pub struct CsvDataSource {
    schema: Vec<Field>,
    shared: Arc<CsvScanShared>,
}

impl CsvDataSource {
    /// Builds a [`CsvDataSource`] over one or more CSV files.
    ///
    /// # Errors
    /// Returns an error if the requested projection is out of bounds.
    pub fn new(
        paths: Vec<String>,
        given: Given,
        schema: &[Field],
        request: &ScanRequest,
    ) -> Result<Self> {
        let (projection, projected_schema) = projection_indices(schema, &request.columns)?;
        Ok(Self {
            schema: projected_schema,
            shared: Arc::new(CsvScanShared {
                paths,
                given,
                projection,
                next_file: AtomicUsize::new(0),
                limit: request.limit,
                emitted_rows: AtomicU64::new(0),
            }),
        })
    }
}

#[derive(Debug)]
struct CsvScanCursor {
    shared: Arc<CsvScanShared>,
    current: Option<CsvReader>,
}

impl LocalScanCursor for CsvScanCursor {
    fn next_chunk(&mut self, out: &mut Chunk) -> Result<SourceStatus> {
        loop {
            if let Some(limit) = self.shared.limit
                && self.shared.emitted_rows.load(Ordering::Relaxed) >= limit
            {
                self.current = None;
                return Ok(SourceStatus::Finished);
            }

            if let Some(reader) = self.current.as_mut() {
                if let Some(chunk) = reader.next_chunk()? {
                    if let Some(trimmed) =
                        apply_limit(chunk, self.shared.limit, &self.shared.emitted_rows)?
                    {
                        *out = trimmed;
                        return Ok(SourceStatus::HaveMore);
                    }
                    self.current = None;
                    return Ok(SourceStatus::Finished);
                }
                self.current = None;
            }

            let idx = self.shared.next_file.fetch_add(1, Ordering::Relaxed);
            let Some(path) = self.shared.paths.get(idx) else {
                return Ok(SourceStatus::Finished);
            };
            let mut reader = open_csv(path, self.shared.given.clone())?;
            reader.project(&self.shared.projection)?;
            self.current = Some(reader);
        }
    }
}

impl DataSource for CsvDataSource {
    fn name(&self) -> &'static str {
        "csv_scan"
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
            preserves_order: false,
        }
    }

    fn prepare(&self, hints: &ScanHints) -> Result<MorselPlan> {
        self.shared.next_file.store(0, Ordering::Relaxed);
        self.shared.emitted_rows.store(0, Ordering::Relaxed);
        let file_count = self.shared.paths.len();
        let max_threads = hints.max_threads.max(1).min(file_count.max(1));
        Ok(MorselPlan {
            morsel_count: Some(file_count),
            estimated_rows: self.shared.limit,
            max_threads,
        })
    }

    fn init_local(&self) -> Result<Box<dyn LocalScanCursor>> {
        Ok(Box::new(CsvScanCursor { shared: Arc::clone(&self.shared), current: None }))
    }
}

/// Built-in CSV scan table function (`read_csv`).
#[derive(Debug, Default, Clone, Copy)]
pub struct CsvTableFunction;

impl TableFunction for CsvTableFunction {
    fn name(&self) -> &str {
        "read_csv"
    }

    fn aliases(&self) -> &[&str] {
        &["read_csv_auto"]
    }

    fn description(&self) -> &str {
        "Read one or more CSV files"
    }

    fn supports_projection_pushdown(&self) -> bool {
        true
    }

    fn bind(&self, args: &TableFunctionArgs) -> Result<Arc<dyn TableFunctionBindData>> {
        let paths = extract_paths(args, "read_csv")?;
        let named_refs: Vec<(&str, Value)> =
            args.named.iter().map(|(k, v)| (k.as_str(), v.clone())).collect();
        let given = csv_given(&named_refs)?;
        let reader = open_csv(&paths[0], given.clone())?;
        let schema = reader.fields();
        Ok(Arc::new(CsvBindData { paths, given, schema }))
    }

    fn create_scan(
        &self,
        bind_data: &Arc<dyn TableFunctionBindData>,
        request: &ScanRequest,
    ) -> Result<Arc<dyn DataSource>> {
        let bound = bind_data
            .downcast_ref::<CsvBindData>()
            .ok_or_else(|| Error::internal("read_csv received mismatched TableFunctionBindData"))?;
        Ok(Arc::new(CsvDataSource::new(
            bound.paths.clone(),
            bound.given.clone(),
            &bound.schema,
            request,
        )?))
    }
}

#[derive(Debug)]
struct SequentialWriteAdapter {
    inner: Box<dyn SequentialWriter>,
}

impl Write for SequentialWriteAdapter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.inner.write(buf).map_err(|e| io::Error::other(e.to_string()))?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn parse_parquet_codec(options: &BTreeMap<String, Value>) -> Result<Codec> {
    let Some(val) = options
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("compression") || k.eq_ignore_ascii_case("codec"))
        .map(|(_, v)| v)
    else {
        return Ok(Codec::Snappy);
    };
    let Value::Varchar(name) = val else {
        return Err(Error::invalid_input("Parquet compression option must be a string"));
    };
    match name.to_ascii_lowercase().as_str() {
        "uncompressed" | "none" => Ok(Codec::Uncompressed),
        "snappy" => Ok(Codec::Snappy),
        "gzip" => Ok(Codec::Gzip),
        "zstd" => Ok(Codec::Zstd),
        "lz4" | "lz4_raw" => Ok(Codec::Lz4Raw),
        other => Err(Error::invalid_input(format!("Unsupported Parquet compression codec: {other}"))),
    }
}

fn parse_row_group_size(options: &BTreeMap<String, Value>) -> Result<usize> {
    let Some(val) = options
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("row_group_size"))
        .map(|(_, v)| v)
    else {
        return Ok(DEFAULT_PARQUET_ROW_GROUP_ROWS);
    };
    let n = match val {
        Value::BigInt(n) if *n > 0 => usize::try_from(*n).unwrap_or(usize::MAX),
        Value::Integer(n) if *n > 0 => usize::try_from(*n).unwrap_or(usize::MAX),
        Value::UBigInt(n) if *n > 0 => usize::try_from(*n).unwrap_or(usize::MAX),
        _ => {
            return Err(Error::invalid_input("row_group_size must be a positive integer"));
        }
    };
    Ok(n)
}

#[derive(Debug)]
struct ParquetCopyWriter {
    writer: ParquetWriter<SequentialWriteAdapter>,
    buffered: Vec<Chunk>,
    buffered_rows: usize,
    row_group_size: usize,
    total_rows: u64,
}

impl CopyWriter for ParquetCopyWriter {
    fn write_chunk(&mut self, chunk: &Chunk) -> Result<()> {
        if chunk.is_empty() {
            return Ok(());
        }
        self.total_rows += chunk.len() as u64;
        self.buffered_rows += chunk.len();
        self.buffered.push(chunk.clone());
        if self.buffered_rows >= self.row_group_size {
            self.writer.write_group(&self.buffered)?;
            self.buffered.clear();
            self.buffered_rows = 0;
        }
        Ok(())
    }

    fn finish(mut self: Box<Self>) -> Result<u64> {
        if !self.buffered.is_empty() {
            self.writer.write_group(&self.buffered)?;
            self.buffered.clear();
        }
        let adapter = self.writer.finish()?;
        adapter.inner.finish()?;
        Ok(self.total_rows)
    }
}

/// Built-in Parquet `COPY TO` export format.
#[derive(Debug, Default, Clone, Copy)]
pub struct ParquetCopyFormat;

impl CopyFormat for ParquetCopyFormat {
    fn name(&self) -> &'static str {
        "parquet"
    }

    fn create_writer(
        &self,
        schema: &[Field],
        writer: Box<dyn SequentialWriter>,
        options: &BTreeMap<String, Value>,
    ) -> Result<Box<dyn CopyWriter>> {
        let codec = parse_parquet_codec(options)?;
        let row_group_size = parse_row_group_size(options)?;
        let pq_writer =
            ParquetWriter::new(SequentialWriteAdapter { inner: writer }, schema, codec, "brewdb")?;
        Ok(Box::new(ParquetCopyWriter {
            writer: pq_writer,
            buffered: Vec::new(),
            buffered_rows: 0,
            row_group_size,
            total_rows: 0,
        }))
    }
}

#[derive(Debug)]
struct CsvCopyWriter {
    writer: Box<dyn SequentialWriter>,
    delim: u8,
    quote: u8,
    nullstr: String,
    total_rows: u64,
    line_buf: Vec<u8>,
}

impl CsvCopyWriter {
    fn push_field(&mut self, text: &str, force_quote: bool) {
        let needs_quote = force_quote
            || text
                .as_bytes()
                .iter()
                .any(|&b| b == self.delim || b == self.quote || b == b'\n' || b == b'\r');
        if !needs_quote {
            self.line_buf.extend_from_slice(text.as_bytes());
            return;
        }
        self.line_buf.push(self.quote);
        for &b in text.as_bytes() {
            if b == self.quote {
                self.line_buf.push(self.quote);
            }
            self.line_buf.push(b);
        }
        self.line_buf.push(self.quote);
    }
}

impl CopyWriter for CsvCopyWriter {
    fn write_chunk(&mut self, chunk: &Chunk) -> Result<()> {
        let rows = chunk.len();
        let cols = chunk.columns().len();
        for row in 0..rows {
            self.line_buf.clear();
            for col in 0..cols {
                if col > 0 {
                    self.line_buf.push(self.delim);
                }
                let val = chunk.value_at(row, col);
                if val.is_null() {
                    self.line_buf.extend_from_slice(self.nullstr.as_bytes());
                } else {
                    let as_text = match cast_value(&val, &LogicalType::Varchar, false)? {
                        Value::Varchar(s) => s,
                        other => other.to_string(),
                    };
                    let force_quote = as_text == self.nullstr;
                    self.push_field(&as_text, force_quote);
                }
            }
            self.line_buf.push(b'\n');
            self.writer.write(&self.line_buf)?;
        }
        self.total_rows += rows as u64;
        Ok(())
    }

    fn finish(self: Box<Self>) -> Result<u64> {
        let total = self.total_rows;
        self.writer.finish()?;
        Ok(total)
    }
}

fn single_byte_option(options: &BTreeMap<String, Value>, keys: &[&str], default: u8) -> Result<u8> {
    let Some((_, val)) =
        options.iter().find(|(k, _)| keys.iter().any(|key| k.eq_ignore_ascii_case(key)))
    else {
        return Ok(default);
    };
    let Value::Varchar(s) = val else {
        return Err(Error::invalid_input("CSV punctuation option must be a single-byte string"));
    };
    match s.as_bytes() {
        [b] => Ok(*b),
        _ => Err(Error::invalid_input("CSV punctuation option must be exactly 1 byte")),
    }
}

/// Built-in CSV `COPY TO` export format.
#[derive(Debug, Default, Clone, Copy)]
pub struct CsvCopyFormat;

impl CopyFormat for CsvCopyFormat {
    fn name(&self) -> &'static str {
        "csv"
    }

    fn create_writer(
        &self,
        schema: &[Field],
        writer: Box<dyn SequentialWriter>,
        options: &BTreeMap<String, Value>,
    ) -> Result<Box<dyn CopyWriter>> {
        let delim = single_byte_option(options, &["delim", "sep", "delimiter"], b',')?;
        let quote = single_byte_option(options, &["quote"], b'"')?;
        let header = options
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("header"))
            .map(|(_, v)| match v {
                Value::Boolean(b) => Ok(*b),
                _ => Err(Error::invalid_input("CSV header option must be a boolean")),
            })
            .transpose()?
            .unwrap_or(true);
        let nullstr = options
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("nullstr") || k.eq_ignore_ascii_case("null"))
            .map(|(_, v)| match v {
                Value::Varchar(s) => Ok(s.clone()),
                _ => Err(Error::invalid_input("CSV nullstr option must be a string")),
            })
            .transpose()?
            .unwrap_or_default();

        let mut csv_writer = CsvCopyWriter {
            writer,
            delim,
            quote,
            nullstr,
            total_rows: 0,
            line_buf: Vec::with_capacity(256),
        };

        if header && !schema.is_empty() {
            csv_writer.line_buf.clear();
            for (idx, field) in schema.iter().enumerate() {
                if idx > 0 {
                    csv_writer.line_buf.push(csv_writer.delim);
                }
                csv_writer.push_field(&field.name, false);
            }
            csv_writer.line_buf.push(b'\n');
            csv_writer.writer.write(&csv_writer.line_buf)?;
        }

        Ok(Box::new(csv_writer))
    }
}

/// Registry of export [`CopyFormat`] implementations.
#[derive(Debug, Default)]
pub struct CopyFormatRegistry {
    formats: RwLock<BTreeMap<String, Arc<dyn CopyFormat>>>,
}

impl CopyFormatRegistry {
    /// Creates an empty format registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers an export format under its lowercase name.
    ///
    /// # Panics
    /// Panics if the registry lock is poisoned.
    pub fn register(&self, format: Arc<dyn CopyFormat>) {
        let mut guard = self.formats.write().expect("copy format registry lock poisoned");
        guard.insert(format.name().to_ascii_lowercase(), format);
    }

    /// Looks up an export format case-insensitively.
    ///
    /// # Panics
    /// Panics if the registry lock is poisoned.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<Arc<dyn CopyFormat>> {
        let guard = self.formats.read().expect("copy format registry lock poisoned");
        guard.get(&name.to_ascii_lowercase()).cloned()
    }
}

/// Registers built-in external format table functions and copy formats into engine registries.
pub fn register_builtins(
    table_functions: &TableFunctionRegistry,
    copy_formats: &CopyFormatRegistry,
) {
    table_functions.register(Arc::new(ParquetTableFunction));
    table_functions.register(Arc::new(CsvTableFunction));
    copy_formats.register(Arc::new(ParquetCopyFormat));
    copy_formats.register(Arc::new(CsvCopyFormat));
}

#[cfg(test)]
mod tests {
    use super::*;
    use brew_io::RealFilesystem;
    use brew_io::vfs::{FileSystem, IoContext, LocalFileSystem, Location};
    use brew_vector::Vector;

    fn temp_path(suffix: &str) -> std::path::PathBuf {
        let mut p = std::env::temp_dir();
        let pid = std::process::id();
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        p.push(format!("brew_formats_adapter_{pid}_{n}_{suffix}"));
        p
    }

    #[test]
    fn registers_builtin_formats() {
        let tables = TableFunctionRegistry::new();
        let copies = CopyFormatRegistry::new();
        register_builtins(&tables, &copies);
        assert!(tables.get("read_parquet").is_some());
        assert!(tables.get("parquet_scan").is_some());
        assert!(tables.get("read_csv").is_some());
        assert!(tables.get("read_csv_auto").is_some());
        let snapshot = tables.snapshot();
        assert!(snapshot.contains("parquet_scan"));
        assert!(snapshot.contains("read_csv_auto"));
        assert!(copies.get("PARQUET").is_some());
        assert!(copies.get("csv").is_some());
    }

    #[test]
    fn parquet_copy_format_and_table_function_round_trip() -> Result<()> {
        let path = temp_path("roundtrip.parquet");
        let loc = Location::from(path.as_path());
        let fs = LocalFileSystem::new(Arc::new(RealFilesystem::new()));

        let schema = vec![
            Field::new("id", LogicalType::BigInt),
            Field::new("name", LogicalType::Varchar),
        ];
        let chunk = Chunk::new(vec![
            Vector::from_values(
                LogicalType::BigInt,
                &[Value::BigInt(10), Value::BigInt(20), Value::BigInt(30)],
            )?,
            Vector::from_values(
                LogicalType::Varchar,
                &[Value::Varchar("alpha".into()), Value::Null, Value::Varchar("gamma".into())],
            )?,
        ])?;

        let writer_handle = fs.open_writer(&loc, &IoContext::default())?;
        let mut copy_writer =
            ParquetCopyFormat.create_writer(&schema, writer_handle, &BTreeMap::new())?;
        copy_writer.write_chunk(&chunk)?;
        let written = copy_writer.finish()?;
        assert_eq!(written, 3);

        let args = TableFunctionArgs {
            positional: vec![Value::Varchar(path.to_string_lossy().into_owned())],
            named: BTreeMap::new(),
        };
        let bound = ParquetTableFunction.bind(&args)?;
        assert_eq!(bound.schema().len(), 2);
        assert_eq!(bound.statistics().and_then(|s| s.row_count()).and_then(|s| s.value().copied()), Some(3));

        let req = ScanRequest { columns: vec![1, 0], limit: Some(2), ..ScanRequest::default() };
        let source = ParquetTableFunction.create_scan(&bound, &req)?;
        assert_eq!(source.schema()[0].name, "name");
        assert_eq!(source.schema()[1].name, "id");

        let plan = source.prepare(&ScanHints { max_threads: 2, ..ScanHints::default() })?;
        assert_eq!(plan.estimated_rows, Some(2));
        let mut cursor = source.init_local()?;
        let mut out = Chunk::empty(&[]);
        let mut rows = Vec::new();
        while cursor.next_chunk(&mut out)? == SourceStatus::HaveMore {
            for r in 0..out.len() {
                rows.push((out.value_at(r, 0), out.value_at(r, 1)));
            }
        }
        assert_eq!(
            rows,
            vec![
                (Value::Varchar("alpha".into()), Value::BigInt(10)),
                (Value::Null, Value::BigInt(20)),
            ]
        );

        let _ = std::fs::remove_file(&path);
        Ok(())
    }

    #[test]
    fn csv_copy_format_and_table_function_round_trip() -> Result<()> {
        let path = temp_path("roundtrip.csv");
        let loc = Location::from(path.as_path());
        let fs = LocalFileSystem::new(Arc::new(RealFilesystem::new()));

        let schema = vec![
            Field::new("id", LogicalType::BigInt),
            Field::new("note", LogicalType::Varchar),
        ];
        let chunk = Chunk::new(vec![
            Vector::from_values(LogicalType::BigInt, &[Value::BigInt(1), Value::BigInt(2)])?,
            Vector::from_values(
                LogicalType::Varchar,
                &[Value::Varchar("hello;world".into()), Value::Varchar("ok".into())],
            )?,
        ])?;

        let mut opts = BTreeMap::new();
        opts.insert("delim".into(), Value::Varchar(";".into()));
        let writer_handle = fs.open_writer(&loc, &IoContext::default())?;
        let mut copy_writer = CsvCopyFormat.create_writer(&schema, writer_handle, &opts)?;
        copy_writer.write_chunk(&chunk)?;
        let written = copy_writer.finish()?;
        assert_eq!(written, 2);

        let mut named = BTreeMap::new();
        named.insert("delim".into(), Value::Varchar(";".into()));
        named.insert("header".into(), Value::Boolean(true));
        let args = TableFunctionArgs {
            positional: vec![Value::Varchar(path.to_string_lossy().into_owned())],
            named,
        };
        let bound = CsvTableFunction.bind(&args)?;
        assert_eq!(bound.schema().len(), 2);

        let req = ScanRequest { columns: vec![1], ..ScanRequest::default() };
        let source = CsvTableFunction.create_scan(&bound, &req)?;
        source.prepare(&ScanHints::default())?;
        let mut cursor = source.init_local()?;
        let mut out = Chunk::empty(&[]);
        let mut notes = Vec::new();
        while cursor.next_chunk(&mut out)? == SourceStatus::HaveMore {
            for r in 0..out.len() {
                notes.push(out.value_at(r, 0));
            }
        }
        assert_eq!(
            notes,
            vec![Value::Varchar("hello;world".into()), Value::Varchar("ok".into())]
        );

        let _ = std::fs::remove_file(&path);
        Ok(())
    }
}
