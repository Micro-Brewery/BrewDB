//! Shared file table storage and partitioned scanner. The format inspector supplies codecs,
//! the execution backend owns scheduling and runtime join filters.
use crate::common::cast;
use crate::file_bind::enabled;
use crate::kernels::json::scan;
use crate::{FILE_ROW_NUMBER, TableFunction};
use brew_common::bounds::{Bound, Op, Test, Zones};
use brew_common::metrics::Counters;
use brew_common::{Error, Field, LogicalType, Result, Stat, Value};
use brew_storage::engine::{TableStorage, TxnContext};
use brew_storage::format::{
    CsvFileReader, CsvFileSplit, CsvPartReader, FileCompression, FormatInspector, Given,
    ParquetFileReader,
};
use brew_storage::table_scanner::{
    LocalScanCursor, MorselPlan, ScanCapabilities, ScanHints, ScanRequest, ScanStatus,
    TableScanner, TableStatistics,
};
use brew_vector::{Chunk, Data, Selection, Vector};
use std::any::Any;
use std::collections::{BTreeMap, HashMap};
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// Fully resolved file list, schema and options. No reader or worker state survives an execution.
#[derive(Debug, Clone)]
pub struct FileTableStorage {
    inspector: &'static dyn FormatInspector,
    function: TableFunction,
    paths: Vec<String>,
    fields: Vec<Field>,
    given: Given,
    json: Option<Arc<(scan::Options, scan::Settled)>>,
    slots: Vec<Slot>,
    can_have_nan: bool,
    pub rows: Stat<u64>,
    pub distincts: Vec<(String, Stat<u64>)>,
    pub zones: Option<Arc<dyn Zones>>,
}

impl FileTableStorage {
    /// Restore a textual plan or standalone binding from settled settings without opening a reader.
    ///
    /// # Errors
    /// Reports invalid format options or a missing JSON schema.
    pub fn bind(
        inspector: &'static dyn FormatInspector,
        function: TableFunction,
        paths: Vec<String>,
        fields: Vec<Field>,
        named: &[(&str, Value)],
    ) -> Result<Self> {
        let given = if function == TableFunction::ReadCsv {
            inspector.csv_given(named)?
        } else {
            Given::default()
        };
        let json = function.json().map(|kind| json_options(kind, named)).transpose()?;
        if json.is_none()
            && !matches!(function, TableFunction::ReadCsv | TableFunction::ReadParquet)
        {
            return Err(Error::internal("a non-reader was bound as file storage"));
        }
        Ok(Self::resolved(inspector, function, paths, fields, named, given, json))
    }

    /// Keep the typed options and column origins chosen during inference. The settings in
    /// the logical plan are for display and serialization, never replayed by a worker.
    pub(crate) fn resolved(
        inspector: &'static dyn FormatInspector,
        function: TableFunction,
        paths: Vec<String>,
        fields: Vec<Field>,
        named: &[(&str, Value)],
        mut given: Given,
        json: Option<(scan::Options, scan::Settled)>,
    ) -> Self {
        if function == TableFunction::ReadParquet {
            given.union_by_name = enabled(named, "union_by_name");
        }
        // The JSON reader emits its own filename column.
        let slots = slots(inspector, &fields, if json.is_some() { &[] } else { named }, &paths);
        Self {
            inspector,
            function,
            paths,
            fields,
            slots,
            can_have_nan: enabled(named, "can_have_nan"),
            given,
            json: json.map(Arc::new),
            rows: Stat::Unknown,
            distincts: Vec::new(),
            zones: None,
        }
    }

    /// Bind a CSV for which the caller has already parsed format options.
    ///
    /// # Errors
    /// Propagates invalid CSV options.
    pub fn csv(
        inspector: &'static dyn FormatInspector,
        paths: Vec<String>,
        fields: Vec<Field>,
        given: Given,
    ) -> Result<Self> {
        Ok(Self::resolved(inspector, TableFunction::ReadCsv, paths, fields, &[], given, None))
    }

    /// The paths after glob expansion.
    #[must_use]
    pub fn paths(&self) -> &[String] {
        &self.paths
    }

    /// Add the row ordinal used by a late fetch without changing the shared binding.
    #[must_use]
    pub fn with_row_number(&self) -> Self {
        let mut storage = self.clone();
        storage.fields.push(Field::required(FILE_ROW_NUMBER.to_owned(), LogicalType::BigInt));
        storage.slots.push(Slot::Number);
        storage
    }

    /// # Errors
    /// Reports invalid projections or files that changed since binding.
    pub fn scan(
        &self,
        request: &ScanRequest,
        counters: Option<Arc<Counters>>,
    ) -> Result<FileTableScanner> {
        let work = FileWork::new(self, request, counters)?;
        Ok(FileTableScanner { work: Arc::new(work) })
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
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
    fn table_name(&self) -> &str {
        self.function.name()
    }
    fn backend_name(&self) -> &'static str {
        "file"
    }
    fn schema(&self) -> &[Field] {
        &self.fields
    }
    fn revision(&self) -> u64 {
        0
    }
    fn statistics(&self) -> &dyn TableStatistics {
        self
    }
    fn capabilities(&self) -> ScanCapabilities {
        file_capabilities(self.function)
    }
    fn create_scanner(
        &self,
        _txn: &TxnContext,
        request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>> {
        Ok(Arc::new(self.scan(request, None)?))
    }
}

fn file_capabilities(function: TableFunction) -> ScanCapabilities {
    ScanCapabilities {
        projection_pushdown: true,
        filter_pushdown: function == TableFunction::ReadParquet,
        ..ScanCapabilities::default()
    }
}

/// Both execution modes share the same work queue. The SQL scheduler claims partitions
/// explicitly while a standalone local cursor claims its next partition when drained.
#[derive(Debug, Clone)]
pub struct FileTableScanner {
    work: Arc<FileWork>,
}

impl FileTableScanner {
    pub fn partition(&self) -> Option<(u64, u64)> {
        self.work.partition()
    }
    pub fn partitions(&self, threads: usize) -> Option<usize> {
        self.work.partitions(threads)
    }
    pub fn gather(&self, rows: usize) {
        self.work.gather(rows);
    }
    /// # Errors
    /// Propagates file access and decoding errors.
    pub fn read_partition(&self, index: u64, out: &mut Chunk) -> Result<ScanStatus> {
        self.work.read(index, out)
    }
    #[must_use]
    pub fn skipped_groups(&self) -> usize {
        self.work.cutting.lock().unwrap_or_else(std::sync::PoisonError::into_inner).skipped
    }
}

impl TableScanner for FileTableScanner {
    fn name(&self) -> &'static str {
        self.work.function.name()
    }
    fn schema(&self) -> &[Field] {
        &self.work.schema
    }
    fn capabilities(&self) -> ScanCapabilities {
        file_capabilities(self.work.function)
    }
    fn prepare(&self, hints: &ScanHints) -> Result<MorselPlan> {
        self.gather(hints.target_morsel_rows);
        let threads = if self.work.preserve_order { 1 } else { hints.max_threads.max(1) };
        let count = self.partitions(threads);
        Ok(MorselPlan {
            morsel_count: count,
            estimated_rows: self.work.estimated_rows,
            max_threads: count.unwrap_or(threads).max(1).min(threads),
        })
    }
    fn init_local(&self) -> Result<Box<dyn LocalScanCursor>> {
        Ok(Box::new(FileCursor { scanner: self.clone(), current: None }))
    }
}

#[derive(Debug)]
struct FileCursor {
    scanner: FileTableScanner,
    current: Option<u64>,
}

impl LocalScanCursor for FileCursor {
    fn next_chunk(&mut self, out: &mut Chunk) -> Result<ScanStatus> {
        loop {
            if self.current.is_none() {
                self.current = self.scanner.partition().map(|(index, _)| index);
            }
            let Some(index) = self.current else { return Ok(ScanStatus::Finished) };
            match self.scanner.read_partition(index, out)? {
                ScanStatus::Finished => self.current = None,
                status => return Ok(status),
            }
        }
    }
}

fn poisoned<T>(_: T) -> Error {
    Error::internal("a thread panicked while reading a file")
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

/// Mutable work queue shared by the cursors of a single execution.
#[derive(Debug)]
struct FileWork {
    inspector: &'static dyn FormatInspector,
    schema: Vec<Field>,
    estimated_rows: Option<u64>,
    limit: Option<u64>,
    emitted: AtomicU64,
    preserve_order: bool,
    function: TableFunction,
    paths: Vec<String>,
    given: Given,
    /// What a JSON read's parameters say and how its bind settled, and `None` for any other read.
    json: Option<Arc<(scan::Options, scan::Settled)>>,
    wanted: Vec<Field>,
    /// Whether one of the columns the scan produces is the row's ordinal inside its own file.
    ///
    /// `file_row_number=True`, which is a column no file holds and the scan counts. Where it goes
    /// is in [`Self::slots`], and this is what a file being cut into ranges has to ask, since a
    /// range cannot know how many rows came before it.
    numbered: bool,
    /// Where each produced column comes from, and empty when every one is the file column at the
    /// same place, which is every scan with no ordinal, no filename and no partitions.
    slots: Vec<Slot>,
    /// The comparisons a row group's bounds can be checked against before it is handed out.
    ///
    /// Handed over in terms of this scan's own output positions, because that is what the filter
    /// above it is written in terms of and what the builder can read without knowing which file is
    /// open, and kept in terms of [`Self::wanted`]. [`Self::advance`] turns them into the file's
    /// column numbers, once per file, since two files of one glob are allowed to hold the same
    /// columns in a different order.
    ///
    /// Empty when there is no filter above the scan, when the filter has no conjunct a bound can
    /// answer, or when the source is a CSV, and empty means every row group is handed out, which is
    /// what every scan did before this existed.
    tests: Vec<(usize, Op, Bound)>,
    /// Whether a float column may hold NaN beside the bounds the file gives it, which is
    /// `can_have_nan` and keeps a row group a NaN would pass. See the Parquet group statistics.
    can_have_nan: bool,
    /// How far through the file list the cutting has got, and the file it is in the middle of.
    cutting: Mutex<Cutting>,
    /// What each morsel handed out covers, by partition index.
    ///
    /// The outer lock is held for a lookup and a clone of one handle, and the read that follows
    /// holds the inner one, so two threads reading two row groups never wait for each other. The
    /// entries stay after their morsel is drained, because they are three words and a dropped
    /// reader once the rows are out and because a driver is allowed to ask again.
    open: Mutex<HashMap<u64, Arc<Mutex<Piece>>>>,
    counters: Option<Arc<Counters>>,
}

/// How many rows a scan aims to put in one morsel.
///
/// A morsel is the unit of work a thread takes, so it decides two things at once: how many threads
/// can be busy at all, and how evenly the last round of work divides among them. A row group is the
/// obvious unit and it is the wrong size for both. DuckDB writes a hundred and twenty two thousand
/// rows into one, so the million row ClickBench file has nine, and nine pieces of work is nine busy
/// threads on a machine with thirty two and one straggler deciding when everybody is finished.
///
/// Thirty two thousand is measured rather than picked. The same suite over copies of that file
/// written with different row group sizes runs in 898 ms on nine groups, 749 on thirty one and 768
/// on sixty one, all at eight threads, and at thirty two threads the nine group file is slower than
/// it was at eight while the thirty one group file is faster again at 676.
///
/// Whether a row group is cut at all is [`morsel_rows`], which asks the file how long its pages are
/// first, because a morsel cannot start inside a page for free.
const MORSEL_ROWS: usize = 32_768;

/// The rows a run of whole row groups is gathered up to, or zero when groups are being cut instead
/// or the sink asked for nothing.
///
/// A file written with small row groups is as common as one written with large ones: the ClickBench
/// ten million row sample is 1,203 groups of about eight thousand rows, and anything written by a
/// streaming job or a Spark stage with many small tasks looks the same. Handed out one group at a
/// time, every morsel pays a split of the reader, a registration and a hand over at the sink, and a
/// load into a Cask file pays far more, because that sink never lets a stripe span two morsels.
/// It writes eight thousand row stripes one at a time behind the writer's lock, and loading the
/// sample took 73.6 s against 22.2 s for the same rows in 81 groups, with 1,203 writes waiting a
/// summed 961 s. A sink requests larger partitions via [`FileTableScanner::gather`]. Groups
/// are gathered until the next would take the run past what it asked for, and never so far that
/// there are fewer morsels than threads. A group that large or larger is handed out alone.
///
/// A query over the file asks for nothing and is cut as it always was. Gathering the same sample
/// for queries made the ClickBench set 6 to 14% slower on 32 threads, measured and not explained
/// yet, though fewer and larger morsels leaving threads idle at the end of a scan is the suspect.
fn gather_rows(reader: &FileReader, cut: usize, threads: usize, asked: usize) -> usize {
    let FileReader::Parquet(parquet) = reader else { return 0 };
    if cut != 0 || asked == 0 {
        return 0;
    }
    let total = (0..parquet.row_group_count())
        .map(|at| group_rows(parquet.as_ref(), at))
        .fold(0_usize, usize::saturating_add);
    gather_target(total, threads, asked)
}

/// The arithmetic of [`gather_rows`]: a share of the file for every thread, and no more than the
/// sink asked for.
fn gather_target(total: usize, threads: usize, asked: usize) -> usize {
    (total / threads.max(1)).min(asked)
}

/// How many row groups the run starting with a group of `first` rows takes, `later` being the rows
/// of the groups after it that may join.
///
/// Always at least the first. The next joins only if the run stays within `gather` rows with it, so
/// a run never grows past the target by more than its first group.
fn gathered(first: usize, later: impl Iterator<Item = usize>, gather: usize) -> usize {
    let mut total = first;
    let mut taken = 1;
    for rows in later {
        match total.checked_add(rows) {
            Some(next) if next <= gather => {
                total = next;
                taken += 1;
            }
            _ => break,
        }
    }
    taken
}

/// How many times what a morsel wastes it has to read before the cutting is worth doing.
///
/// A morsel that starts inside a page pays for that page decoded twice, once by the morsel that ends
/// in it and once by the morsel that starts in it. The columns of a row group do not break their
/// pages in the same places, so a boundary costs one page of every column read, and holding a
/// morsel's first pages against the bytes it goes on to read is what says whether that is a rounding
/// error or the whole read.
///
/// Four is the smallest number that still refuses the file DuckDB writes, where the first page of a
/// chunk is the whole chunk and the waste is not a quarter but everything. A page a quarter of a
/// morsel long is measured to be worth cutting anyway: the ClickBench suite over a copy of the file
/// written with 64 KB pages runs in 770 ms at thirty two threads against 909 uncut.
///
/// Asking in bytes rather than in rows matters, and asking in rows is what this did first and got
/// wrong. A column with four distinct values packs a whole row group into one page of two bit
/// dictionary indices, so the longest page of a file measured in rows is always the cheapest column
/// in it, and a file of small pages was refused because of the one column that cost nothing to read.
const FINE: u64 = 4;

/// How many rows one morsel of a row group covers, or zero to hand out whole row groups.
///
/// Two things have to be true before a row group is worth cutting, and on the files this engine is
/// measured against neither of them is.
///
/// There have to be threads with nothing to do. A file of nine row groups already keeps eight
/// threads busy, so cutting it costs the cutting and buys nothing, and the cut is made exactly fine
/// enough to give every thread a piece rather than as fine as it will go.
///
/// The pages have to be small. A morsel steps over whole pages for free but decodes the page its
/// first row sits in, so a page as long as a row group means a group cut four ways is a group
/// decoded four times. DuckDB writes exactly that, one page per column chunk, and cutting its files
/// anyway is a measured disaster: the suite at one thread went from 2.9 seconds to 5.9 with the scan
/// reading, decompressing and decoding four times the bytes for the same answers.
fn morsel_rows(reader: &FileReader, groups: usize, threads: usize) -> usize {
    let FileReader::Parquet(parquet) = reader else { return 0 };
    if groups == 0 || threads <= groups {
        return 0;
    }
    let page = parquet.page_bytes().unwrap_or(u64::MAX);
    cut_rows(page, parquet.chunk_bytes(), group_rows(parquet.as_ref(), 0), groups, threads)
}

/// The arithmetic of [`morsel_rows`], with the file already asked its questions.
///
/// `page` is what a morsel reads before it reads a row it wants, `whole` what reading the group it
/// is part of costs, and `rows` how many rows that group holds, all over the projected columns.
fn cut_rows(page: u64, whole: u64, rows: usize, groups: usize, threads: usize) -> usize {
    if groups == 0 || threads <= groups || rows == 0 || page == 0 {
        return 0;
    }
    let cut = rows.div_ceil(threads.div_ceil(groups)).max(MORSEL_ROWS);
    let taking = u64::try_from(cut.min(rows)).unwrap_or(u64::MAX);
    let each = whole / u64::try_from(rows).unwrap_or(u64::MAX) * taking;
    if page.saturating_mul(FINE) > each { 0 } else { cut }
}

/// The rows of the next morsel of a row group of `rows` rows, `part` of which are handed out.
///
/// Even pieces rather than full ones and a remainder, because the remainder is the piece everybody
/// else waits for. A group of a hundred and twenty three thousand rows is four morsels of thirty one
/// thousand rather than three of thirty two thousand and one of twenty five.
///
/// An empty range means the group is done, and a group of no rows is done straight away, which is
/// what stops a file with an empty row group in it from being cut forever.
fn next_piece(rows: usize, part: usize, target: usize) -> Range<usize> {
    let each = rows.div_ceil(parts(rows, target));
    let upto = part.saturating_add(each).min(rows);
    part.min(upto)..upto
}

/// How many morsels a row group of `rows` rows is cut into, which is one when `target` is zero.
fn parts(rows: usize, target: usize) -> usize {
    if target == 0 {
        return 1;
    }
    rows.div_ceil(target).max(1)
}

/// How many rows the row group at `at` holds, or none if it is not a group this file has.
fn group_rows(reader: &dyn ParquetFileReader, at: usize) -> usize {
    usize::try_from(reader.row_group_rows(at)).unwrap_or(usize::MAX)
}

/// Decides how finely the file being cut is worth cutting, and how many morsels that comes to.
///
/// Called when a file is opened and again when the scheduler says how many threads it has, which
/// happens in that order on the first file and the other way round on the rest. Both are cheap: the
/// page size is read once per file and the rest is arithmetic over the footer.
fn aim(cutting: &mut Cutting) {
    let Some(reader) = cutting.reader.as_ref() else { return };
    cutting.cut = morsel_rows(reader, cutting.groups, cutting.threads);
    cutting.gather = gather_rows(reader, cutting.cut, cutting.threads, cutting.asked);
    cutting.pieces = pieces(reader, cutting.cut, cutting.gather);
}

/// How many morsels a whole file comes to, which is what the scheduler answers with.
fn pieces(reader: &FileReader, target: usize, gather: usize) -> usize {
    let FileReader::Parquet(reader) = reader else { return 1 };
    let rows: Vec<usize> =
        (0..reader.row_group_count()).map(|at| group_rows(reader.as_ref(), at)).collect();
    morsels_of(&rows, target, gather)
}

/// How many morsels groups of these sizes come to, cut to `target` rows or gathered up to `gather`.
fn morsels_of(rows: &[usize], target: usize, gather: usize) -> usize {
    if gather == 0 {
        return rows.iter().map(|&group| parts(group, target)).sum::<usize>().max(1);
    }
    let mut at = 0;
    let mut morsels = 0;
    while let Some(&first) = rows.get(at) {
        at += gathered(first, rows[at + 1..].iter().copied(), gather);
        morsels += 1;
    }
    morsels.max(1)
}

/// Where the cutting has got to.
///
/// One file's worth of morsels is cut at a time, and the reader the Parquet splits come off is kept
/// for as long as that file has row groups left to hand out.
#[derive(Debug)]
struct Cutting {
    /// A failed partition has been issued. Its worker owns the only copy of the error.
    failed: bool,
    /// How many files have been opened, which is the next one to open.
    at: usize,
    /// The reader the file being cut is read through, `None` between files.
    reader: Option<FileReader>,
    /// The next row group of that file to hand out, and one past its last.
    group: usize,
    groups: usize,
    /// How many rows of that row group have been handed out already.
    ///
    /// A row group is cut into several morsels when it is large enough to be worth cutting, so the
    /// cutting sits inside a group as well as between them. Zero whenever the next morsel starts a
    /// group, which is every morsel of a file whose groups are small.
    part: usize,
    /// How many rows one morsel of a row group of this file covers, or zero for whole row groups.
    ///
    /// Worked out when the file is opened and again when the scheduler says how many threads it has,
    /// because whether cutting a group pays depends on the page size the writer chose and on there
    /// being a thread with nothing else to do.
    cut: usize,
    /// How many rows a run of small whole row groups is gathered up to, or zero when groups are
    /// being cut rather than gathered. See [`gather_rows`].
    gather: usize,
    /// How many rows the sink asked a morsel to hold, or zero when it asked for nothing, which is
    /// every sink but a load. Kept across files, since it is asked once and every file is aimed.
    asked: usize,
    /// How many threads the scheduler said it would lend, which is one until it says otherwise.
    ///
    /// the scheduler is asked before any instance starts and is given the ceiling, so this is
    /// set by the time the cutting matters. One until then, which means no cutting, because a scan
    /// nobody told is a scan that should not be inventing work.
    threads: usize,
    /// How many morsels the whole of the file being cut comes to.
    ///
    /// Worked out once when the file is opened, because the scheduler is asked before any of
    /// them is handed out and it is asked to decide how many instances of a pipeline to build.
    pieces: usize,
    /// [`FileWork::tests`] against the column numbers of the file being cut.
    skipping: Vec<Test>,
    /// How many row groups the bounds have ruled out so far, over every file of the scan.
    ///
    /// Nothing downstream needs this. It is here because a pruning that silently stops working
    /// costs time and nothing else, so the tests read it to prove groups are actually being
    /// skipped rather than read and filtered.
    skipped: usize,
    /// The ordinal in that file of the first row of the next morsel, which is what
    /// `file_row_number` counts from and what keeps that column right whatever order the morsels
    /// are read in.
    row: i64,
    /// How many morsels have been handed out, which is the next one's index.
    given: u64,
    /// The CSV file being cut, once it has been cut into ranges, and the next range to hand out.
    ///
    /// The reader it was opened with is inside it, so [`Cutting::reader`] is `None` while it is set.
    split: Option<(Arc<dyn CsvFileSplit>, usize)>,
    /// [`Piece::missing`] for the file being cut.
    missing: Vec<usize>,
}

/// What one morsel covers, and the reader open on it.
#[derive(Debug)]
struct Piece {
    /// Which of the scan's paths, so that a column that will not cast names the file it came from.
    file: usize,
    /// The reader, taken away once it has no more chunks in it.
    reader: Option<FileReader>,
    /// What went wrong cutting this morsel, if anything.
    ///
    /// [`FileTableScanner::partition`] returns an `Option`. If a later file fails to open,
    /// its partition carries the error until the worker reads it.
    failure: Option<Error>,
    /// The ordinal in the file of the next row this morsel produces.
    row: i64,
    /// The places in [`FileWork::wanted`] of the columns this file does not have, which are null in
    /// every row. Only a read with `union_by_name` has any.
    missing: Vec<usize>,
}

impl Piece {
    /// A morsel that covers nothing and carries `error`.
    fn failed(file: usize, error: Error) -> Self {
        Self { file, reader: None, failure: Some(error), row: 0, missing: Vec::new() }
    }
}

impl FileWork {
    fn new(
        storage: &FileTableStorage,
        request: &ScanRequest,
        counters: Option<Arc<Counters>>,
    ) -> Result<Self> {
        let inspector = storage.inspector;
        let function = storage.function;
        let paths = storage.paths.clone();
        let given = storage.given.clone();
        let json = storage.json.clone();
        let indices = if request.columns.is_empty() && !request.count_only {
            (0..storage.fields.len()).collect()
        } else {
            request.columns.clone()
        };
        let produced = indices
            .iter()
            .map(|&id| {
                storage.fields.get(id).cloned().ok_or_else(|| {
                    Error::invalid_input(format!("scan column index {id} out of bounds"))
                })
            })
            .collect::<Result<Vec<_>>>()?;
        // Project by stable source ID. Only physical columns consume positions in the reader.
        let mut physical = Vec::with_capacity(indices.len());
        let slots = indices
            .iter()
            .map(|&id| match &storage.slots[id] {
                Slot::File(source) => {
                    let slot = Slot::File(physical.len());
                    physical.push(*source);
                    slot
                }
                virtual_column => virtual_column.clone(),
            })
            .collect::<Vec<_>>();
        let can_have_nan = storage.can_have_nan;
        let tests = request.filters.iter().filter_map(|test| {
            let at = indices.iter().position(|&id| id == test.column)?;
            Some((at, test.op, test.value.clone()))
        });
        let numbered = slots.contains(&Slot::Number);
        let wanted: Vec<Field> = produced
            .iter()
            .zip(&slots)
            .filter(|(_, slot)| matches!(slot, Slot::File(_)))
            .map(|(field, _)| field.clone())
            .collect();
        // The tests are written against what the scan produces and the file is asked about its
        // own columns, so a test on a column no file holds is dropped, which reads every row group
        // and is what a scan with no test does.
        let tests = tests
            .filter_map(|(at, op, bound)| match slots.get(at)? {
                Slot::File(column) => Some((*column, op, bound)),
                _ => None,
            })
            .collect();
        let plain = slots.iter().enumerate().all(|(at, slot)| *slot == Slot::File(at));
        let scan = Self {
            function,
            paths,
            given,
            json,
            wanted,
            numbered,
            slots: if plain { Vec::new() } else { slots },
            schema: produced,
            inspector,
            limit: request.limit,
            emitted: AtomicU64::new(0),
            preserve_order: request.preserve_order,
            estimated_rows: storage
                .rows
                .value()
                .map(|&rows| request.limit.map_or(rows, |limit| rows.min(limit))),
            tests,
            can_have_nan,
            cutting: Mutex::new(Cutting {
                failed: false,
                at: 0,
                reader: None,
                group: 0,
                groups: 0,
                part: 0,
                cut: 0,
                gather: 0,
                asked: 0,
                threads: 1,
                pieces: 1,
                skipping: Vec::new(),
                skipped: 0,
                row: 0,
                given: 0,
                split: None,
                missing: Vec::new(),
            }),
            open: Mutex::new(HashMap::new()),
            counters,
        };
        // The first file is opened now rather than on the first read, so that a file that has gone
        // missing since binding is reported where a caller is still asking a question about this
        // scan rather than in the middle of a result.
        {
            let mut cutting = scan.cutting.lock().map_err(poisoned)?;
            scan.advance(&mut cutting, Some(physical))?;
        }
        Ok(scan)
    }

    /// Opens the next file and projects it, or leaves the reader empty at the end of the list.
    fn advance(&self, cutting: &mut Cutting, physical: Option<Vec<usize>>) -> Result<()> {
        cutting.reader = None;
        cutting.split = None;
        cutting.row = 0;
        cutting.group = 0;
        cutting.groups = 0;
        cutting.part = 0;
        cutting.cut = 0;
        cutting.gather = 0;
        cutting.pieces = 1;
        cutting.skipping = Vec::new();
        cutting.missing = Vec::new();
        let Some(path) = self.paths.get(cutting.at) else { return Ok(()) };
        let mut reader = FileReader::open(
            self.inspector,
            self.function,
            path,
            self.given.clone(),
            self.json.as_ref(),
        )?;
        let fields = reader.fields();
        // Where each wanted column is in the file, or `None` for one it does not have, which only
        // a read by name allows.
        let main = self.given.main.as_deref().or(self.paths.first().map(String::as_str));
        let first = main.filter(|main| main != path);
        let held: Vec<Option<usize>> = if self.given.union_by_name {
            self.wanted
                .iter()
                .map(|field| named_column(&fields, &field.name, path, str::eq_ignore_ascii_case))
                .collect::<Result<_>>()?
        } else if first.is_none()
            && let Some(ids) = physical
            && ids
                .iter()
                .zip(&self.wanted)
                .all(|(&id, field)| fields.get(id).is_some_and(|source| source.name == field.name))
        {
            // In the source file the bound IDs distinguish even equally named columns.
            // Other files in the glob can reorder columns, as can a replacement file.
            ids.into_iter().map(Some).collect()
        } else {
            positions(self.inspector, self.function, &self.wanted, &fields, path, first)?
                .into_iter()
                .map(Some)
                .collect()
        };
        let present: Vec<usize> = held.iter().filter_map(|at| *at).collect();
        reader.project(&present)?;
        if present.len() == held.len() {
            reader.settle(&self.wanted)?;
        } else {
            let wanted: Vec<Field> = (self.wanted.iter().zip(&held))
                .filter(|(_, at)| at.is_some())
                .map(|(field, _)| field.clone())
                .collect();
            reader.settle(&wanted)?;
            cutting.missing = (held.iter().enumerate())
                .filter(|(_, at)| at.is_none())
                .map(|(at, _)| at)
                .collect();
        }
        cutting.groups = reader.row_groups();
        cutting.skipping = self
            .tests
            .iter()
            .filter_map(|(at, op, value)| {
                Some(Test { column: (*held.get(*at)?)?, op: *op, value: value.clone() })
            })
            .collect();
        cutting.reader = Some(reader);
        cutting.at += 1;
        aim(cutting);
        self.divide(cutting);
        Ok(())
    }

    /// Cuts the CSV file being read into ranges, when it is long enough and there are threads to
    /// read them on.
    ///
    /// Not when the query wants `file_row_number`, since a range has no way to know how many rows
    /// came before it short of reading them, and the number is the one thing the column is for.
    fn divide(&self, cutting: &mut Cutting) {
        if cutting.threads <= 1 || self.numbered {
            return;
        }
        let size = self.inspector.csv_split_size();
        match cutting.reader.take() {
            Some(FileReader::Csv(reader)) if reader.ranges(size) > 1 => {
                let ranges = reader.ranges(size);
                let split = reader.into_split(ranges);
                cutting.pieces = split.ranges();
                cutting.split = Some((split, 0));
            }
            other => cutting.reader = other,
        }
    }

    /// The next morsel's worth of the file being cut, or `None` when that file has none left.
    ///
    /// A Parquet file gives one per row group and takes a split of the reader it was opened with. A
    /// CSV file that was cut into ranges gives one per range, and one that was not gives one, which
    /// takes the reader itself.
    fn cut(&self, cutting: &mut Cutting) -> Result<Option<Piece>> {
        let file = cutting.at.saturating_sub(1);
        if let Some((split, next)) = cutting.split.as_mut() {
            if *next == split.ranges() {
                return Ok(None);
            }
            let part = split.part(*next);
            *next += 1;
            return Ok(Some(Piece {
                file,
                reader: Some(FileReader::Part(part)),
                failure: None,
                row: 0,
                missing: cutting.missing.clone(),
            }));
        }
        if let Some(FileReader::Parquet(reader)) = cutting.reader.as_ref() {
            // Row groups the filter above this scan has already ruled out are stepped over here
            // rather than handed out and thrown away downstream, which is the whole point: the data
            // pages of a skipped group are never read, never decompressed and never decoded. The row
            // counter still moves, because a later group's rows keep the numbers the file gives them.
            while cutting.group < cutting.groups {
                if !reader.skips_group(cutting.group, &cutting.skipping, self.can_have_nan) {
                    break;
                }
                cutting.row = cutting.row.saturating_add(reader.row_group_rows(cutting.group));
                cutting.group += 1;
                cutting.skipped = cutting.skipped.saturating_add(1);
                if let Some(counters) = &self.counters {
                    counters.part_pruned();
                }
            }
        }
        let piece = match cutting.reader.as_ref() {
            Some(FileReader::Parquet(reader)) if cutting.group < cutting.groups => {
                let at = cutting.group;
                let rows = group_rows(reader.as_ref(), at);
                // A run of small groups goes out as one morsel. It stops at a group the filter
                // rules out, which the loop above steps over when the next morsel is cut.
                let taken = if cutting.part == 0 && cutting.gather > rows {
                    let later = (at + 1..cutting.groups)
                        .take_while(|&group| {
                            !reader.skips_group(group, &cutting.skipping, self.can_have_nan)
                        })
                        .map(|group| group_rows(reader.as_ref(), group));
                    gathered(rows, later, cutting.gather)
                } else {
                    1
                };
                if taken > 1 {
                    let covered = (at..at + taken)
                        .map(|group| group_rows(reader.as_ref(), group))
                        .fold(0_usize, usize::saturating_add);
                    if let Some(counters) = &self.counters {
                        for _ in 0..taken {
                            counters.part_read();
                        }
                    }
                    let split = reader.split_groups(at..at + taken)?;
                    cutting.group = at + taken;
                    let row = cutting.row;
                    cutting.row =
                        cutting.row.saturating_add(i64::try_from(covered).unwrap_or(i64::MAX));
                    return Ok(Some(Piece {
                        file,
                        reader: Some(FileReader::Parquet(split)),
                        failure: None,
                        row,
                        missing: cutting.missing.clone(),
                    }));
                }
                let piece = next_piece(rows, cutting.part, cutting.cut);
                // Once per row group and not once per piece, so that the two counts on the
                // operator row are both in row groups and a reader can add them up.
                if piece.start == 0
                    && let Some(counters) = &self.counters
                {
                    counters.part_read();
                }
                let split = reader.split_rows(at, piece.clone())?;
                if piece.end >= rows {
                    cutting.group += 1;
                    cutting.part = 0;
                } else {
                    cutting.part = piece.end;
                }
                let row = cutting.row;
                cutting.row = cutting
                    .row
                    .saturating_add(i64::try_from(piece.end - piece.start).unwrap_or(i64::MAX));
                Piece {
                    file,
                    reader: Some(FileReader::Parquet(split)),
                    failure: None,
                    row,
                    missing: cutting.missing.clone(),
                }
            }
            Some(FileReader::Csv(_) | FileReader::Json(_)) => Piece {
                file,
                reader: cutting.reader.take(),
                failure: None,
                row: 0,
                missing: cutting.missing.clone(),
            },
            // Either the row groups of the file being cut have all been handed out, or there is no
            // file being cut at all, and both mean the same thing to the caller.
            _ => return Ok(None),
        };
        Ok(Some(piece))
    }

    /// Registers a morsel's worth of work and hands back the morsel that covers it.
    fn hand(&self, cutting: &mut Cutting, piece: Piece) -> Option<(u64, u64)> {
        let index = cutting.given;
        cutting.given += 1;
        let covers = u64::from(piece.failure.is_none());
        self.open.lock().ok()?.insert(index, Arc::new(Mutex::new(piece)));
        Some((index, covers))
    }

    /// What the morsel of this index covers.
    fn piece(&self, index: u64) -> Result<Arc<Mutex<Piece>>> {
        let open = self.open.lock().map_err(poisoned)?;
        open.get(&index)
            .map(Arc::clone)
            .ok_or_else(|| Error::internal(format!("a file scan was read at morsel {index}")))
    }

    /// The chunk with the columns no file holds put in among the file's, in the order the scan
    /// produces them.
    ///
    /// Built rather than read. The row numbers are a run, and the reason that is a loop over a
    /// range rather than a sequence vector is that the scan's consumer is free to slice or gather
    /// the chunk and a flat column survives both without a case. The filename and the partition
    /// values are the same for every row of a file, so each is one value held once.
    fn place(&self, chunk: Chunk, piece: &mut Piece) -> Result<Chunk> {
        let rows = chunk.len();
        let path = self.paths.get(piece.file).map_or("", String::as_str);
        let found = if self.slots.iter().any(|slot| matches!(slot, Slot::Hive(_))) {
            self.inspector.hive_partitions(path)
        } else {
            BTreeMap::new()
        };
        let types = self.schema.iter().map(|field| field.ty.clone());
        let mut columns = Vec::with_capacity(self.slots.len());
        for (slot, ty) in self.slots.iter().zip(types) {
            columns.push(match slot {
                Slot::File(at) => chunk.column(*at)?.clone(),
                Slot::Number => {
                    let first = piece.row;
                    let mut data = Vec::with_capacity(rows);
                    for at in 0..rows {
                        data.push(first.saturating_add(i64::try_from(at).unwrap_or(i64::MAX)));
                    }
                    Vector::flat(LogicalType::BigInt, Data::Int64(data.into()))?
                }
                Slot::Filename => Vector::constant(ty, Value::Varchar(path.to_string()), rows),
                Slot::Hive(key) => {
                    let text = found.get(key).map_or("", String::as_str);
                    let value = self.inspector.hive_value(key, text, &ty)?;
                    Vector::constant(ty, value, rows)
                }
            });
        }
        piece.row = piece.row.saturating_add(i64::try_from(rows).unwrap_or(i64::MAX));
        Chunk::with_rows(columns, rows)
    }

    /// The chunk with a column of nulls put in for each wanted column the file does not have.
    fn fill(&self, chunk: Chunk, piece: &Piece) -> Result<Chunk> {
        let rows = chunk.len();
        let mut held = chunk.into_columns().into_iter();
        let mut columns = Vec::with_capacity(self.wanted.len());
        for (at, field) in self.wanted.iter().enumerate() {
            if piece.missing.contains(&at) {
                columns.push(Vector::constant(field.ty.clone(), Value::Null, rows));
            } else {
                columns.push(held.next().ok_or_else(|| Error::internal("a short file chunk"))?);
            }
        }
        Chunk::with_rows(columns, rows)
    }

    /// The chunk with every column in the type the first file gave it.
    ///
    /// Almost always nothing, because almost always every file has the same schema, and the check is
    /// a type comparison per column per chunk rather than per row.
    ///
    /// `file` is which of the scan's paths this chunk came out of, and the only thing it is for is
    /// naming that file if a column will not cast.
    fn conform(&self, chunk: Chunk, file: usize) -> Result<Chunk> {
        let rows = chunk.len();
        let settled = self.wanted.iter().enumerate().all(|(at, field)| {
            chunk.column(at).is_ok_and(|column| column.logical_type() == &field.ty)
        });
        if settled {
            return Ok(chunk);
        }
        let mut columns = Vec::with_capacity(self.wanted.len());
        for (at, field) in self.wanted.iter().enumerate() {
            let column = chunk.column(at)?;
            if column.logical_type() == &field.ty {
                columns.push(column.clone());
                continue;
            }
            let error = match cast(column, &field.ty, false) {
                Ok(column) => {
                    columns.push(column);
                    continue;
                }
                Err(error) => error,
            };
            // A column of nothing but nulls is null in any type, which is how the pin reads a file
            // that wrote a column without the nesting another file of a `union_by_name` gave it.
            if (0..rows).all(|row| column.is_null_at(row)) {
                columns.push(Vector::constant(field.ty.clone(), Value::Null, rows));
                continue;
            }
            let path = self.paths.get(file).map_or("", String::as_str);
            return Err(Error::conversion(format!(
                "Error while reading file \"{path}\": failed to cast column \"{}\" from type {} \
                 to {}: {}",
                field.name,
                column.logical_type(),
                field.ty,
                error.message()
            )));
        }
        Chunk::with_rows(columns, rows)
    }
}

impl FileWork {
    fn partition(&self) -> Option<(u64, u64)> {
        if self.limit.is_some_and(|limit| self.emitted.load(Ordering::Relaxed) >= limit) {
            return None;
        }
        let mut cutting = self.cutting.lock().ok()?;
        if cutting.failed {
            return None;
        }
        let piece = loop {
            match self.cut(&mut cutting) {
                Ok(Some(piece)) => break piece,
                Ok(None) => {}
                Err(error) => break Piece::failed(cutting.at.saturating_sub(1), error),
            }
            if cutting.at >= self.paths.len() {
                return None;
            }
            if let Err(error) = self.advance(&mut cutting, None) {
                break Piece::failed(cutting.at, error);
            }
        };
        cutting.failed = piece.failure.is_some();
        self.hand(&mut cutting, piece)
    }

    /// The first file's morsels, taken as what every file in the list looks like.
    ///
    /// The first file is already open, because opening it is how a scan reports a file that has
    /// gone missing since it was bound, so what its row groups come to is there to be read without
    /// opening anything. The rest are assumed to match, which is right for a directory written by
    /// one writer and is the case worth being right about. A CSV file is cut into ranges here, now
    /// that the number of threads is known, so a list of CSV files is as many morsels as the first
    /// file has ranges for every file.
    fn partitions(&self, threads: usize) -> Option<usize> {
        let mut cutting = self.cutting.lock().ok()?;
        cutting.threads = threads;
        aim(&mut cutting);
        self.divide(&mut cutting);
        Some(cutting.pieces.max(1).saturating_mul(self.paths.len().max(1)))
    }

    /// Remembered for [`aim`], which the scheduler calls next.
    fn gather(&self, rows: usize) {
        if let Ok(mut cutting) = self.cutting.lock() {
            cutting.asked = rows;
        }
    }

    fn read(&self, index: u64, out: &mut Chunk) -> Result<ScanStatus> {
        let piece = self.piece(index)?;
        let mut piece = piece.lock().map_err(poisoned)?;
        if let Some(error) = piece.failure.take() {
            return Err(error);
        }
        loop {
            if self.limit.is_some_and(|limit| self.emitted.load(Ordering::Relaxed) >= limit) {
                piece.reader = None;
                return Ok(ScanStatus::Finished);
            }
            let file = piece.file;
            let Some(reader) = piece.reader.as_mut() else {
                return Ok(ScanStatus::Finished);
            };
            let before = reader.bytes_read();
            let next = reader.next_chunk()?;
            if let Some(counters) = &self.counters {
                counters.read(reader.bytes_read().saturating_sub(before));
            }
            let Some(chunk) = next else {
                // A file that is empty gives no chunk rather than an empty one, so this is not the
                // place that skips it. Taking the reader away and going round again is.
                piece.reader = None;
                continue;
            };
            let chunk = if piece.missing.is_empty() { chunk } else { self.fill(chunk, &piece)? };
            let mut chunk = self.conform(chunk, file)?;
            if !self.slots.is_empty() {
                chunk = self.place(chunk, &mut piece)?;
            }
            let Some(chunk) = apply_limit(chunk, self.limit, &self.emitted)? else {
                piece.reader = None;
                return Ok(ScanStatus::Finished);
            };
            *out = chunk;
            return Ok(ScanStatus::HaveMore);
        }
    }
}

/// An open reader for one file or CSV part. Parquet projects physical columns,
/// CSV skips conversions for unused fields, and JSON uses the schema settled at bind time.
/// CSV parts inherit the projection of their parent file in [`FileWork::divide`].
#[derive(Debug)]
enum FileReader {
    Parquet(Box<dyn ParquetFileReader>),
    Csv(Box<dyn CsvFileReader>),
    Json(Box<JsonReader>),
    Part(Box<dyn CsvPartReader>),
}

impl FileReader {
    /// Opens `path` with the reader `function` names.
    fn open(
        inspector: &dyn FormatInspector,
        function: TableFunction,
        path: &str,
        given: Given,
        json: Option<&Arc<(scan::Options, scan::Settled)>>,
    ) -> Result<Self> {
        if let Some(json) = json {
            return Ok(Self::Json(Box::new(JsonReader::open(inspector, path, Arc::clone(json))?)));
        }
        match function {
            TableFunction::ReadCsv => Ok(Self::Csv(inspector.open_csv_reader(path, given)?)),
            _ => Ok(Self::Parquet(inspector.open_parquet_reader(path)?)),
        }
    }

    /// The columns the file holds, in the order it holds them.
    fn fields(&self) -> Vec<Field> {
        match self {
            Self::Parquet(reader) => reader.fields(),
            Self::Csv(reader) => reader.fields(),
            Self::Json(reader) => reader.fields(),
            Self::Part(_) => Vec::new(),
        }
    }

    /// Reads only these columns, by position in the file, in this order.
    fn project(&mut self, columns: &[usize]) -> Result<()> {
        match self {
            Self::Parquet(reader) => reader.project(columns),
            Self::Csv(reader) => reader.project(columns),
            Self::Json(_) => Ok(()),
            Self::Part(_) => Err(cut_already()),
        }
    }

    /// Tells the file the types the whole read settled on, where that is a thing to say.
    ///
    /// It is one thing for Parquet and everything for CSV. A Parquet file states its types and the
    /// first file's are the read's, so a later file that disagrees is read as what it holds and cast
    /// by [`FileWork::conform`]. The exception is a byte array column the plan wants as text, which
    /// is `binary_as_string` arriving as the answer it produced rather than as a flag of its own,
    /// and which is a rename rather than a conversion. A CSV file has no types of its own, only the
    /// ones a sample of it suggested, and the read's came from combining the samples of every file,
    /// so this replaces the suggestion before a row is parsed rather than converting twice.
    fn settle(&mut self, wanted: &[Field]) -> Result<()> {
        match self {
            Self::Parquet(reader) => {
                let text: Vec<bool> =
                    wanted.iter().map(|field| field.ty == LogicalType::Varchar).collect();
                reader.as_string(&text);
                Ok(())
            }
            Self::Csv(reader) => {
                let types: Vec<LogicalType> = wanted.iter().map(|field| field.ty.clone()).collect();
                reader.retype(&types)
            }
            Self::Json(reader) => reader.settle(wanted),
            Self::Part(_) => Err(cut_already()),
        }
    }

    /// The next chunk, or `None` at the end of the file.
    fn next_chunk(&mut self) -> Result<Option<Chunk>> {
        match self {
            Self::Parquet(reader) => reader.next_chunk(),
            Self::Csv(reader) => reader.next_chunk(),
            Self::Json(reader) => reader.next_chunk(),
            Self::Part(part) => part.next_chunk(),
        }
    }

    /// How many row groups the file has, which is how many morsels it is worth.
    ///
    /// Zero for CSV, which has none, and whose morsels are its ranges.
    fn row_groups(&self) -> usize {
        match self {
            Self::Parquet(reader) => reader.row_group_count(),
            Self::Csv(_) | Self::Json(_) | Self::Part(_) => 0,
        }
    }

    /// Bytes of the file read so far, which for Parquet is the compressed column bytes.
    fn bytes_read(&self) -> u64 {
        match self {
            Self::Parquet(reader) => reader.bytes_read(),
            Self::Csv(reader) => reader.bytes_read(),
            Self::Json(reader) => reader.bytes,
            Self::Part(part) => part.bytes_read(),
        }
    }
}

/// One JSON file being read.
///
/// The file is read whole when it is opened, which is what the pin's reader does with any file
/// that fits its buffer, and taken apart a chunk of documents at a time. Its columns are the ones
/// the bind settled on rather than anything in the file, so a later file of a set is read into the
/// first one's columns, and a document that does not fit them is the pin's transform error.
#[derive(Debug)]
struct JsonReader {
    path: String,
    text: Arc<str>,
    json: Arc<(scan::Options, scan::Settled)>,
    reading: Option<scan::Reading>,
    bytes: u64,
}

fn json_compression(options: &scan::Options) -> FileCompression {
    match options.compression {
        scan::Compression::Auto => FileCompression::Auto,
        scan::Compression::None => FileCompression::None,
        scan::Compression::Gzip => FileCompression::Gzip,
        scan::Compression::Zstd => FileCompression::Zstd,
    }
}

/// Infer the JSON columns and remember how to read them on every execution.
///
/// # Errors
/// Reports invalid documents and sampling or I/O failures.
pub(crate) fn json_schema(
    inspector: &dyn FormatInspector,
    options: &scan::Options,
    paths: &[String],
) -> Result<(Vec<Field>, scan::Settled)> {
    let compression = json_compression(options);
    scan::bind(options, paths, &mut |path| inspector.json_text(path, compression))
}

impl JsonReader {
    fn open(
        inspector: &dyn FormatInspector,
        path: &str,
        json: Arc<(scan::Options, scan::Settled)>,
    ) -> Result<Self> {
        let compression = json_compression(&json.0);
        let text: Arc<str> = Arc::from(inspector.json_text(path, compression)?);
        let bytes = text.len() as u64;
        Ok(Self { path: path.to_string(), text, json, reading: None, bytes })
    }

    /// The columns the bind settled on, by name, and the file's name when the call asked for it.
    /// Their types are the plan's to say.
    fn fields(&self) -> Vec<Field> {
        let (options, settled) = &*self.json;
        settled
            .names
            .iter()
            .chain(&options.filename)
            .map(|name| Field::new(name.clone(), LogicalType::Json))
            .collect()
    }

    fn settle(&mut self, wanted: &[Field]) -> Result<()> {
        let (options, settled) = &*self.json;
        let text = Arc::clone(&self.text);
        self.reading = Some(scan::Reading::new(&self.path, text, options, settled, wanted)?);
        Ok(())
    }

    fn next_chunk(&mut self) -> Result<Option<Chunk>> {
        match &mut self.reading {
            Some(reading) => reading.next_chunk(),
            None => Err(Error::internal("a JSON file was read before its columns were settled")),
        }
    }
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

/// What asking a range of a CSV file to be something other than read comes to, which is a scan
/// that cut a file before it finished opening it.
fn cut_already() -> Error {
    Error::internal("a range of a CSV file was reshaped after the file was cut")
}
/// Where each column a file scan produces comes from.
#[derive(Debug, Clone, PartialEq)]
enum Slot {
    /// The file column at this place in [`FileWork::wanted`].
    File(usize),
    /// The row's ordinal inside its own file, which `file_row_number` asks for.
    Number,
    /// The path of the file the row came out of, which `filename` asks for.
    Filename,
    /// The value of this partition key in the path of the file the row came out of.
    Hive(String),
}

/// Where each of the fields `produced` comes from, given the options the binder settled.
///
/// The binder writes `hive_partitioning=true` and `filename='<column>'` into the options when it
/// adds those columns and leaves them out otherwise, see `brew_formats::hive`. A partition key
/// is found by name whatever its place, since a key that is also a column of the file took that
/// column's place. Only an explicit row-number option marks an ordinal.
fn slots(
    inspector: &dyn FormatInspector,
    produced: &[Field],
    named: &[(&str, Value)],
    paths: &[String],
) -> Vec<Slot> {
    let numbered = enabled(named, FILE_ROW_NUMBER);
    let mut filename = None;
    let mut keys = Vec::new();
    for (name, value) in named {
        match (*name, value) {
            ("filename", Value::Varchar(column)) => filename = Some(column.as_str()),
            ("hive_partitioning", Value::Boolean(true)) => {
                keys = paths
                    .first()
                    .map(|path| inspector.hive_partitions(path))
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

fn named_column(
    fields: &[Field],
    name: &str,
    path: &str,
    matches: impl Fn(&str, &str) -> bool,
) -> Result<Option<usize>> {
    let mut candidates = fields.iter().enumerate().filter(|(_, field)| matches(&field.name, name));
    let first = candidates.next().map(|(at, _)| at);
    if candidates.next().is_some() {
        return Err(Error::invalid_input(format!(
            "Column \"{name}\" is ambiguous in file \"{path}\""
        )));
    }
    Ok(first)
}

/// Where in `held` each of `wanted` is, by name.
///
/// `first` is the file the schema came from, and is `None` when `path` is that file. The two say
/// different things about a missing column and DuckDB writes both: the first file is the one the
/// plan was bound against, so a column missing from it means the file was replaced since, while a
/// column missing from a later one means the files in the set do not agree with each other.
///
/// The disagreement is worded by whichever reader found it, because the two readers in DuckDB are
/// two pieces of code that each wrote their own sentence and a compatibility test that compares
/// output compares all of it. For CSV the binder only sniffed the first few files, so a file after
/// those is where a read of files that do not agree finds out.
pub fn positions(
    inspector: &dyn FormatInspector,
    function: TableFunction,
    wanted: &[Field],
    held: &[Field],
    path: &str,
    first: Option<&str>,
) -> Result<Vec<usize>> {
    // The pin holds a CSV file to the names and to types that go into the read's, and lists
    // everything that does not fit.
    if matches!(function, TableFunction::ReadCsv)
        && let Some(first) = first
    {
        inspector.csv_check_agreement(first, path, wanted, held)?;
    }
    let mut positions = Vec::with_capacity(wanted.len());
    for field in wanted {
        let at = named_column(held, &field.name, path, str::eq)?.ok_or_else(|| {
            let Some(first) = first else {
                return Error::io(format!(
                    "File \"{path}\" does not have a column named \"{}\"",
                    field.name
                ));
            };
            let candidates: Vec<&str> = held.iter().map(|column| column.name.as_str()).collect();
            Error::invalid_input(format!(
                "Failed to read file \"{path}\": schema mismatch in glob: column \"{}\" was read \
                 from the original file \"{first}\", but could not be found in file \
                 \"{path}\".\nCandidate names: {}\nIf you are trying to read files with different \
                 schemas, try setting union_by_name=True",
                field.name,
                candidates.join(", ")
            ))
        })?;
        positions.push(at);
    }
    Ok(positions)
}

#[cfg(test)]
mod tests {
    use super::{cut_rows, gather_target, gathered, morsels_of, next_piece, parts};
    const LOAD: usize = 131_072;

    /// Every morsel a row group of `rows` rows is cut into, by asking for them the way `cut` does.
    fn cutting(rows: usize, target: usize) -> Vec<std::ops::Range<usize>> {
        let mut out = Vec::new();
        let mut part = 0;
        loop {
            let piece = next_piece(rows, part, target);
            if piece.is_empty() {
                return out;
            }
            part = piece.end;
            out.push(piece);
            assert!(out.len() <= rows + 1, "cutting {rows} rows into {target} did not terminate");
        }
    }

    /// The cutting of a row group, driven directly because every committed fixture is smaller than
    /// one morsel and so cannot be cut into more than one.
    #[test]
    fn the_morsels_of_a_row_group_tile_it_once_each() {
        for rows in [1, 2, 7, 9, 10, 100, 4_095, 4_096, 4_097, 122_880, 123_554] {
            for target in [1, 2, 3, 300, 4_096, 32_768] {
                let pieces = cutting(rows, target);
                assert_eq!(pieces.len(), parts(rows, target), "{rows} rows in morsels of {target}");
                let mut at = 0;
                for piece in &pieces {
                    assert_eq!(piece.start, at, "{rows} rows in morsels of {target}");
                    assert!(piece.len() <= target, "{rows} rows in morsels of {target}");
                    at = piece.end;
                }
                assert_eq!(at, rows, "{rows} rows in morsels of {target}");
            }
        }
    }

    /// Even morsels rather than full ones and a remainder, because the remainder is the morsel every
    /// other thread waits for.
    #[test]
    fn a_row_group_is_cut_into_even_morsels() {
        // A DuckDB row group in four, which is 30889 rows three times and 30887 once rather than
        // 32768 three times and 25250 once.
        let pieces = cutting(123_554, 32_768);
        assert_eq!(pieces.len(), 4);
        let longest = pieces.iter().map(std::ops::Range::len).max().expect("four morsels");
        let shortest = pieces.iter().map(std::ops::Range::len).min().expect("four morsels");
        assert_eq!(longest, 30_889);
        assert_eq!(shortest, 30_887);
        assert!(longest - shortest < pieces.len(), "morsels of {longest} and {shortest} rows");
    }

    /// The common case, which is every row group of every file small enough not to be worth cutting.
    #[test]
    fn a_row_group_no_larger_than_a_morsel_is_one_morsel() {
        assert_eq!(cutting(2_048, 32_768), vec![0..2_048]);
        assert_eq!(cutting(32_768, 32_768), vec![0..32_768]);
        assert_eq!(parts(2_048, 32_768), 1);
    }

    /// What stops a file with an empty row group in it from being cut forever. The group is counted
    /// as one morsel by `parts` and handed out as none, which is the safe way round because the
    /// count is only ever used to decide how many copies of a pipeline to build.
    #[test]
    fn an_empty_row_group_is_no_morsels() {
        assert!(next_piece(0, 0, 32_768).is_empty());
        assert_eq!(cutting(0, 32_768), Vec::new());
        assert_eq!(cutting(0, 0), Vec::new());
    }

    /// Groups join a run while it stays within the target, and a group as large as the target is
    /// never joined to anything.
    #[test]
    fn small_row_groups_are_gathered_up_to_the_target_and_large_ones_are_left_alone() {
        assert_eq!(gathered(8_000, [8_000, 8_000, 8_000].into_iter(), 20_000), 2);
        assert_eq!(gathered(8_000, [8_000; 40].into_iter(), LOAD), 16);
        assert_eq!(gathered(122_880, [122_880].into_iter(), LOAD), 1, "a DuckDB file");
        assert_eq!(gathered(8_000, [200_000, 8_000].into_iter(), LOAD), 1);
        assert_eq!(gathered(8_000, std::iter::empty(), LOAD), 1);
        assert_eq!(gathered(0, [0, 0].into_iter(), 0), 3, "empty groups cost nothing to join");
    }

    /// The ClickBench sample: 1,203 groups of about eight thousand rows. At thirty two threads it
    /// comes to about eighty morsels, the same as the ten million rows DuckDB writes in 81 groups,
    /// and never to fewer morsels than threads.
    #[test]
    fn the_clickbench_sample_is_gathered_into_as_many_morsels_as_duckdb_writes_groups() {
        let rows = vec![8_312; 1_203];
        let total: usize = rows.iter().sum();
        assert_eq!(morsels_of(&rows, 0, 0), 1_203, "one a group without gathering");
        assert_eq!(gather_target(total, 32, 0), 0, "a query asks for nothing");
        let gather = gather_target(total, 32, LOAD);
        assert_eq!(gather, LOAD);
        assert_eq!(morsels_of(&rows, 0, gather), 1_203_usize.div_ceil(15));
        let many = gather_target(total, 1_000, LOAD);
        assert!(morsels_of(&rows, 0, many) >= 1_000.min(rows.len()) / 2, "threads are kept busy");
        assert_eq!(gather_target(total, 2_000, LOAD), 4_999, "a share each, below a group");
        assert_eq!(morsels_of(&rows, 0, gather_target(total, 2_000, LOAD)), 1_203);
    }

    /// A file whose pages are as long as its row groups, which is every file DuckDB writes. The cut
    /// is turned off rather than made small, because a morsel that starts inside a page decodes that
    /// page whole and then throws most of it away.
    #[test]
    fn a_row_group_that_is_not_worth_cutting_is_one_morsel() {
        assert_eq!(cutting(123_554, 0), vec![0..123_554]);
        assert_eq!(parts(123_554, 0), 1);
        assert_eq!(parts(0, 0), 1);
    }

    /// How finely a file is cut, as a function of the threads there are to keep busy. Driven through
    /// the arithmetic rather than through a scan, because a committed fixture is one row group of
    /// 2048 rows and the question is about a file of nine groups of a hundred and twenty thousand.
    #[test]
    fn a_file_is_cut_only_as_finely_as_there_are_threads_to_want_it() {
        // A million rows in nine row groups, which is what DuckDB writes, with pages small enough
        // that cutting is allowed at all.
        // Sixty four threads want eight pieces of each group and get four, because `MORSEL_ROWS` is
        // the floor on how small a piece is worth being whatever the machine has.
        let rows = 123_554;
        let whole = 12_355_400;
        for (threads, wanted) in [(1, 1), (8, 1), (9, 1), (16, 2), (32, 4), (64, 4)] {
            let cut = cut_rows(1024, whole, rows, 9, threads);
            assert_eq!(parts(rows, cut), wanted, "{threads} threads over nine row groups");
        }
    }

    /// The other half of the rule. However many threads are waiting, a file whose first page costs
    /// a morsel more than a quarter of what the morsel reads is handed out a row group at a time.
    #[test]
    fn a_file_of_coarse_pages_is_not_cut_however_many_threads_there_are() {
        // A hundred bytes a row, so the finest morsel this rule makes of a group of 123_554 rows is
        // `MORSEL_ROWS` rows and 3_276_800 bytes, a quarter of which is 819_200.
        let rows = 123_554;
        let whole = 12_355_400;
        assert_eq!(cut_rows(whole, whole, rows, 9, 64), 0, "one page per chunk, as DuckDB writes");
        assert_eq!(cut_rows(819_201, whole, rows, 9, 64), 0);
        assert_eq!(cut_rows(0, whole, rows, 9, 64), 0);
        assert_eq!(cut_rows(1024, 0, rows, 9, 64), 0, "a group of no bytes is never worth cutting");
        // The largest first page the rule lets through at the finest cut it makes.
        assert!(cut_rows(819_200, whole, rows, 9, 64) > 0);
    }
}
