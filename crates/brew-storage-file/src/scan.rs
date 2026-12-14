//! An immutable input relation and the per-execution scanner built from it.
//! File decoding, including row-group pruning and splitting, is shared with the
//! standalone readers. Binding here supplies the schema and virtual columns.

use crate::functions::bind::enabled;
use brew_common::bounds::Zones;
use brew_common::metrics::Counters;
use brew_common::{Error, Field, LogicalType, Result, Stat, Value};
pub use brew_formats::file::work::positions;
use brew_formats::file::work::{FileInput, FileScan, Slot};
use brew_formats::file::{CSV, FileFormat, FormatKind, json_text};
use brew_formats::hive;
use brew_functions::kernels::json::scan;
use brew_storage::engine::{TableStorage, TxnContext};
use brew_storage::format::FILE_ROW_NUMBER;
use brew_storage::format::Given;
use brew_storage::table_scanner::{
    LocalScanCursor, MorselPlan, ScanCapabilities, ScanHints, ScanRequest, ScanStatus,
    TableScanner, TableStatistics,
};
use brew_vector::Chunk;
use std::any::Any;
use std::sync::Arc;

/// Resolved input paths, schema and options. Every execution receives a fresh work queue.
#[derive(Debug, Clone)]
pub struct FileTableStorage {
    name: &'static str,
    input: FileInput,
    pub(crate) settings: Vec<(&'static str, Value)>,
    pub rows: Stat<u64>,
    pub distincts: Vec<(String, Stat<u64>)>,
    pub zones: Option<Arc<dyn Zones>>,
}

impl FileTableStorage {
    /// Restore settled settings from a textual plan without opening a file.
    ///
    /// # Errors
    /// Reports invalid options or a missing JSON schema.
    pub fn bind(
        format: &'static dyn FileFormat,
        name: &'static str,
        json_kind: Option<scan::Function>,
        paths: Vec<String>,
        fields: Vec<Field>,
        named: &[(&str, Value)],
    ) -> Result<Self> {
        let given =
            if format.kind() == FormatKind::Csv { CSV.csv_given(named)? } else { Given::default() };
        if (format.kind() == FormatKind::Json) != json_kind.is_some() {
            return Err(Error::internal("JSON reader and file format disagree"));
        }
        let json = json_kind.map(|kind| json_options(kind, named)).transpose()?;
        Ok(Self::resolved(format, name, paths, fields, named, given, json))
    }

    /// Retain typed options and column origins chosen during schema inference.
    pub(crate) fn resolved(
        format: &'static dyn FileFormat,
        name: &'static str,
        paths: Vec<String>,
        fields: Vec<Field>,
        named: &[(&str, Value)],
        mut given: Given,
        json: Option<(scan::Options, scan::Settled)>,
    ) -> Self {
        if format.kind() == FormatKind::Parquet {
            given.union_by_name = enabled(named, "union_by_name");
        }
        // JSON emits its own filename column.
        let slots = slots(&fields, if json.is_some() { &[] } else { named }, &paths);
        let input = FileInput {
            format,
            paths,
            fields,
            slots,
            can_have_nan: enabled(named, "can_have_nan"),
            given,
            json: json.map(Arc::new),
        };
        Self {
            name,
            input,
            settings: Vec::new(),
            rows: Stat::Unknown,
            distincts: Vec::new(),
            zones: None,
        }
    }

    /// The codec chosen for this invocation.
    #[must_use]
    pub fn format(&self) -> &'static dyn FileFormat {
        self.input.format
    }

    /// The paths after glob expansion.
    #[must_use]
    pub fn paths(&self) -> &[String] {
        &self.input.paths
    }

    /// Add the row ordinal used by a late fetch without changing the shared binding.
    #[must_use]
    pub fn with_row_number(&self) -> Self {
        let mut storage = self.clone();
        storage.input.fields.push(Field::required(FILE_ROW_NUMBER.to_owned(), LogicalType::BigInt));
        storage.input.slots.push(Slot::Number);
        storage
    }

    /// # Errors
    /// Reports invalid projections or files that changed since binding.
    pub fn scan(
        &self,
        request: &ScanRequest,
        counters: Option<Arc<Counters>>,
    ) -> Result<FileTableScanner> {
        Ok(FileTableScanner {
            name: self.name,
            scan: self.input.scan(request, self.rows, counters)?,
        })
    }
}

impl TableStatistics for FileTableStorage {
    fn row_count(&self) -> Option<Stat<u64>> {
        self.rows.is_known().then_some(self.rows)
    }
    fn distincts(&self) -> Vec<(String, Stat<u64>)> {
        self.distincts.clone()
    }
    fn zones(&self) -> Option<Arc<dyn Zones>> {
        self.zones.clone()
    }
}

impl TableStorage for FileTableStorage {
    fn file_access(&self) -> Option<&dyn brew_storage::table_scanner::FileAccess> {
        Some(self)
    }
    fn input_paths(&self) -> Option<&[String]> {
        Some(self.paths())
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
    fn table_name(&self) -> &str {
        self.name
    }
    fn backend_name(&self) -> &'static str {
        "file"
    }
    fn schema(&self) -> &[Field] {
        &self.input.fields
    }
    fn revision(&self) -> u64 {
        0
    }
    fn statistics(&self) -> &dyn TableStatistics {
        self
    }
    fn capabilities(&self) -> ScanCapabilities {
        file_capabilities(self.format().kind())
    }
    fn create_scanner(
        &self,
        _txn: &TxnContext,
        request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>> {
        Ok(Arc::new(self.scan(request, None)?))
    }
}

fn file_capabilities(kind: FormatKind) -> ScanCapabilities {
    ScanCapabilities {
        projection_pushdown: true,
        filter_pushdown: kind == FormatKind::Parquet,
        ..ScanCapabilities::default()
    }
}

/// One execution of a bound file relation. Explicit partitions and local cursors
/// claim work from the same queue.
#[derive(Debug, Clone)]
pub struct FileTableScanner {
    name: &'static str,
    scan: FileScan,
}

impl brew_storage::table_scanner::PartitionScanner for FileTableScanner {
    fn partition(&self) -> Option<(u64, u64)> {
        self.scan.partition()
    }
    fn partitions(&self, threads: usize) -> Option<usize> {
        self.scan.partitions(threads)
    }
    fn gather(&self, rows: usize) {
        self.scan.gather(rows);
    }
    /// # Errors
    /// Propagates file access and decoding errors.
    fn read_partition(&self, index: u64, out: &mut Chunk) -> Result<ScanStatus> {
        self.scan.read_partition(index, out)
    }
    fn skipped_groups(&self) -> usize {
        self.scan.skipped_groups()
    }
}

impl TableScanner for FileTableScanner {
    fn name(&self) -> &'static str {
        self.name
    }
    fn schema(&self) -> &[Field] {
        self.scan.schema()
    }
    fn capabilities(&self) -> ScanCapabilities {
        self.scan.capabilities()
    }
    fn prepare(&self, hints: &ScanHints) -> Result<MorselPlan> {
        self.scan.prepare(hints)
    }
    fn init_local(&self) -> Result<Box<dyn LocalScanCursor>> {
        self.scan.init_local()
    }
}

/// Infer JSON columns and remember how to read them on every execution.
pub(crate) fn json_schema(
    options: &scan::Options,
    paths: &[String],
) -> Result<(Vec<Field>, scan::Settled)> {
    scan::bind(options, paths, &mut |path| json_text(path, options.compression))
}

fn json_options(
    kind: scan::Function,
    written: &[(&str, Value)],
) -> Result<(scan::Options, scan::Settled)> {
    let settled = written
        .iter()
        .find_map(|(name, value)| match value {
            Value::Varchar(text) if *name == scan::SETTLED => Some(text.as_str()),
            _ => None,
        })
        .ok_or_else(|| Error::internal("a JSON read planned without its settlement"))?;
    let settled = scan::Settled::from_written(settled)?;
    Ok((scan::Options::parse(kind, written, None)?, settled))
}
/// Where each of the fields `produced` comes from, given the options the binder settled.
///
/// The binder writes `hive_partitioning=true` and `filename='<column>'` into the options when it
/// adds those columns and leaves them out otherwise, see `brew_formats::hive`. A partition key
/// is found by name whatever its place, since a key that is also a column of the file took that
/// column's place. Only an explicit row-number option marks an ordinal.
fn slots(produced: &[Field], named: &[(&str, Value)], paths: &[String]) -> Vec<Slot> {
    let numbered = enabled(named, FILE_ROW_NUMBER);
    let mut filename = None;
    let mut keys = Vec::new();
    for (name, value) in named {
        match (*name, value) {
            ("filename", Value::Varchar(column)) => filename = Some(column.as_str()),
            ("hive_partitioning", Value::Boolean(true)) => {
                keys = paths
                    .first()
                    .map(|path| hive::partitions(path))
                    .unwrap_or_default()
                    .into_keys()
                    .collect();
            }
            _ => {}
        }
    }
    let mut slots: Vec<Slot> = produced
        .iter()
        .map(|field| {
            if let Some(key) = keys.iter().find(|key| key.eq_ignore_ascii_case(&field.name)) {
                Slot::Hive(key.clone())
            } else if numbered && field.name == FILE_ROW_NUMBER {
                Slot::Number
            } else if filename.is_some_and(|column| column.eq_ignore_ascii_case(&field.name)) {
                Slot::Filename
            } else {
                Slot::File(0)
            }
        })
        .collect();
    let mut next = 0;
    for slot in &mut slots {
        if *slot == Slot::File(0) {
            *slot = Slot::File(next);
            next += 1;
        }
    }
    slots
}

impl brew_storage::table_scanner::FileAccess for FileTableStorage {
    fn settings(&self) -> &[(&'static str, Value)] {
        &self.settings
    }

    fn with_row_number(&self) -> Option<Arc<dyn TableStorage>> {
        (self.format().kind() == FormatKind::Parquet && self.paths().len() == 1)
            .then(|| Arc::new(self.with_row_number()) as Arc<dyn TableStorage>)
    }

    fn open_rows(
        &self,
        wanted: &[Field],
    ) -> Result<Box<dyn brew_storage::table_scanner::FileRows>> {
        use brew_formats::file::{FileReader, ReadOptions};
        let [path] = self.paths() else {
            return Err(Error::internal("late fetch requires one file"));
        };
        let FileReader::Parquet(mut reader) =
            self.format().open_reader(path, ReadOptions::Parquet)?
        else {
            return Err(Error::internal("file reader does not support row access"));
        };
        reader.project(&positions(false, wanted, &reader.fields(), path, None)?)?;
        reader.as_string(&wanted.iter().map(|f| f.ty == LogicalType::Varchar).collect::<Vec<_>>());
        Ok(Box::new(ProjectedRows(reader)))
    }

    fn partitions(
        &self,
        request: &ScanRequest,
        counters: Option<Arc<Counters>>,
    ) -> Result<Box<dyn brew_storage::table_scanner::PartitionScanner>> {
        Ok(Box::new(self.scan(request, counters)?))
    }
}

#[derive(Debug)]
struct ProjectedRows(Box<dyn brew_storage::format::ParquetFileReader>);

impl brew_storage::table_scanner::FileRows for ProjectedRows {
    fn rows_at(&mut self, rows: &[u64]) -> Result<Chunk> {
        self.0.rows_at(rows)
    }
    fn bytes_read(&self) -> u64 {
        self.0.bytes_read()
    }
}
