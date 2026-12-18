//! Storage-agnostic contracts and metadata transfer types for persisted columnar tables.
//!
//! Living in `brew-storage` (Rank 3) allows `brew-catalog` (Rank 4) and `brew-storage-cask`
//! (Rank 4) to remain equal sibling crates with zero dependency on each other, while preserving
//! Cask fast paths (zone-map pruning, frequency synopses, sealed key runs, and
//! sparse row reads) across the catalog seam.

use std::any::Any;
use std::fmt::Debug;
use std::ops::Range as StdRange;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use brew_common::bounds::{Bound, Frequencies, Zones};
use brew_common::stat::Stat;
use brew_common::{
    Clustering, ColumnFacts, DeclaredType, Error, Field, LogicalType, Result, Value,
};
use brew_io::Filesystem;
use brew_vector::encoding::sequence::Sequence;
use brew_vector::{Chunk, Vector};

use crate::MemoryTable;
use crate::engine::{TableStorage, TableWriter, WriteContext, WriteWorkers};
use crate::graph_model::{self, Adjacency, Degrees, Edge, KeyMap, Link, Rids, Span};
use crate::key_set::KeySpec;
use crate::zone::{Probe, Range};

/// Section kind tag for sealed key-index runs (`BREWKI1\0`).
pub const KEY_RUNS_SECTION: &[u8; 8] = b"BREWKI1\0";

/// Where a persisted table's directory and gone-rows record sit inside its backing file.
///
/// A commit that rewrites a table or marks additional rows deleted publishes a new offset pair,
/// allowing readers and checkpoints to tell whether an in-memory handle still matches disk.
pub type Filed = (u64, Option<u64>);

/// Where WAL replay of one lane starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct LaneStart {
    /// Segment sequence number.
    pub sequence: u64,
    /// Byte offset inside that segment.
    pub offset: u64,
}

/// Durable WAL anchor recorded inside a persisted database snapshot.
///
/// Every commit at or below [`Self::durable`] is already reflected in the persisted snapshot;
/// replay begins at [`Self::lanes`] and skips commits at or below the durable cut or in
/// [`Self::voids`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LogAnchor {
    /// Database identifier matching segment headers in this database's WAL.
    pub database: u64,
    /// Durable commit cut already persisted in the snapshot.
    pub durable: u64,
    /// Starting segment and offset for each WAL lane.
    pub lanes: Vec<LaneStart>,
    /// Sorted timestamps above [`Self::durable`] that were lost and must never be replayed.
    pub voids: Vec<u64>,
}

impl LogAnchor {
    /// Whether a commit at timestamp `ts` should be replayed (above the durable cut and not void).
    #[must_use]
    pub fn replays(&self, ts: u64) -> bool {
        ts > self.durable && self.voids.binary_search(&ts).is_err()
    }
}

/// Maximum byte budget a load's global dictionaries may consume before demoting columns.
#[must_use]
pub fn dictionary_budget(limit: Option<u64>) -> u64 {
    limit.map_or(u64::MAX, |limit| limit / 4)
}

/// Validates a database `BLOCK_SIZE` option (power of two in `[16384, 262144]`).
///
/// # Errors
/// Returns [`Error::invalid_input`] if `size` is out of bounds or not a power of two.
pub fn check_block_size(size: u64) -> Result<()> {
    const SMALLEST: u64 = 16_384;
    const LARGEST: u64 = 262_144;
    if !size.is_power_of_two() {
        return Err(Error::invalid_input(format!(
            "the block size must be a power of two, got {size}"
        )));
    }
    if size < SMALLEST {
        return Err(Error::invalid_input(format!(
            "the block size must be greater or equal than the minimum block size of {SMALLEST}, \
             got {size}"
        )));
    }
    if size > LARGEST {
        return Err(Error::invalid_input(format!(
            "the block size must be lesser or equal than the maximum block size of {LARGEST}, \
             got {size}"
        )));
    }
    Ok(())
}

/// Creates a unique scratch sibling path beside `path` for atomic snapshot publication, removing
/// any stale scratch file left behind by an earlier crashed run of this process.
///
/// # Errors
/// Returns an I/O error if removing a stale scratch file fails.
pub fn scratch_path(path: &Path) -> Result<PathBuf> {
    let temporary = path.with_extension(format!("{}.tmp", std::process::id()));
    if temporary.exists() {
        brew_io::RealFilesystem::new().remove(&temporary)?;
    }
    Ok(temporary)
}

/// Returns the parent directory of `path`, or `"."` for a bare file name.
#[must_use]
pub fn parent_dir(path: &Path) -> &Path {
    path.parent().filter(|dir| !dir.as_os_str().is_empty()).unwrap_or(Path::new("."))
}

/// Atomically publishes a written temporary file over `path` and fsyncs its parent directory.
///
/// # Errors
/// Returns an I/O error if renaming or directory sync fails.
pub fn atomic_publish(fs: &dyn Filesystem, temporary: &Path, path: &Path) -> Result<()> {
    fs.rename(temporary, path)?;
    fs.sync_dir(parent_dir(path))
}

/// The values one column's frequency synopsis lists, with a bound on everything it left out.
#[derive(Debug, Clone)]
pub struct FrequencyPrefix {
    /// Every value the synopsis lists, with the number of rows holding it, count descending.
    pub entries: Vec<(Value, u64)>,
    /// How many rows the most common value outside the list holds, and zero for a complete list.
    pub omitted_max: u64,
}

/// Sparse row ordinals covered by a numeric frequency candidate set.
#[derive(Debug, Clone, PartialEq)]
pub struct FrequencyOccurrences {
    /// Upper bound for the frequency of every value absent from the fetched rows.
    pub omitted_max: u64,
    /// Table-wide row ordinals in ascending order.
    pub ordinals: Vec<u64>,
    /// The retained heavy-hitter values named by `anchor_indices`.
    pub anchors: Vec<Value>,
    /// The index in `anchors` at each ordinal, or empty for a legacy directory.
    pub anchor_indices: Vec<u16>,
}

/// A dictionary column's synopsis by code.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrequencyCodes {
    /// The code of every listed value, `None` for a null, with the number of rows holding it.
    pub entries: Vec<(Option<u32>, u64)>,
    /// How many rows the most common value outside the list holds.
    pub omitted_max: u64,
}

/// Exact grouped counts for a pair of values, in descending count order.
pub type PairFrequencyCounts = Vec<(Vec<Value>, u64)>;

/// Legacy host aggregate entry retained for catalog/executor compatibility.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostEntry {
    /// Host name string.
    pub host: String,
    /// Row count for this host.
    pub count: u64,
    /// Sum of byte lengths for this host.
    pub bytes_sum: i128,
    /// Minimum URL string for this host.
    pub minimum: String,
}

/// Persisted table constraints, defaults, checks, indexes, and declared types.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Constraints {
    /// Each key's columns, and whether it is the primary key rather than a unique one.
    pub keys: Vec<(Vec<u16>, bool)>,
    /// Each foreign key.
    pub foreign: Vec<StoredForeign>,
    /// Each column's `DEFAULT`, one per column, or empty when no column has one.
    pub defaults: Vec<Option<String>>,
    /// Each `CHECK` constraint, in the order written.
    pub checks: Vec<String>,
    /// The order the constraints were written in, each a kind and a place among its kind.
    pub order: Vec<(u8, u16)>,
    /// Each index, in the order created.
    pub indexes: Vec<StoredIndex>,
    /// Each column's declared PostgreSQL type, one per column, or empty when no column has one.
    pub types: Vec<Option<DeclaredType>>,
}

impl Constraints {
    /// Whether there is nothing here, which is what writes no block.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        !self.is_keyed() && !self.is_declared() && !self.is_typed()
    }

    /// Whether a column has a declared type.
    #[must_use]
    pub fn is_typed(&self) -> bool {
        self.types.iter().any(Option::is_some)
    }

    /// Whether there is a key or a foreign key.
    #[must_use]
    pub fn is_keyed(&self) -> bool {
        !self.keys.is_empty() || !self.foreign.is_empty()
    }

    /// Whether there is any default, check, order entry, or index.
    #[must_use]
    pub fn is_declared(&self) -> bool {
        self.defaults.iter().any(Option::is_some)
            || !self.checks.is_empty()
            || !self.order.is_empty()
            || !self.indexes.is_empty()
    }
}

/// One `CREATE INDEX`, as persisted in storage metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredIndex {
    /// The index name.
    pub name: String,
    /// Whether it is a `UNIQUE` index.
    pub unique: bool,
    /// Whether every element is a bare column.
    pub plain: bool,
    /// The columns it reads.
    pub columns: Vec<u16>,
    /// What `duckdb_indexes()` reports as `expressions`.
    pub expressions: String,
    /// The statement written back out.
    pub sql: String,
}

/// One `FOREIGN KEY`, as persisted in storage metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredForeign {
    /// The columns of this table.
    pub columns: Vec<u16>,
    /// The table it points at.
    pub table: String,
    /// The columns of that table, paired with `columns` one for one.
    pub referenced: Vec<u16>,
}

/// The rows deleted or patched in a persisted table since its base snapshot was written.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct GoneRows {
    /// Each part that lost a row, rising, with its deletion bitmap words.
    pub parts: Vec<(usize, Box<[u64]>)>,
    /// How many rows are gone in all.
    pub total: usize,
    /// For each column, the sum and the non-null count of the values the gone rows held.
    pub sums: Vec<Option<(i128, u64)>>,
    /// The rows an `UPDATE` wrote over rows of the table, by part, rising.
    pub patches: Vec<PatchedRows>,
    /// For each column, whether an update wrote it.
    pub touched: Vec<bool>,
}

impl GoneRows {
    /// Whether an update wrote any row.
    #[must_use]
    pub fn is_patched(&self) -> bool {
        !self.touched.is_empty()
    }

    /// The deletion bitmap words of part `part`, when it lost any rows.
    #[must_use]
    pub fn bits(&self, part: usize) -> Option<&[u64]> {
        self.parts.binary_search_by_key(&part, |(at, _)| *at).ok().map(|at| &self.parts[at].1[..])
    }
}

/// The rows an `UPDATE` wrote into one part of a committed table.
#[derive(Debug, Clone, PartialEq)]
pub struct PatchedRows {
    /// The part index.
    pub part: usize,
    /// The row slots within the part replaced by the new rows, rising.
    pub slots: Vec<u32>,
    /// Every column of the new rows, one value for each of `slots` in the same order.
    pub columns: Vec<Vector>,
}

/// Parallel scanner over a covering run-projection section stored by a persisted table.
pub trait RunProjectionScanner: Debug + Send + Sync {
    /// Number of pages in the covering projection.
    fn pages(&self) -> usize;

    /// Scans one disjoint page partition on a worker thread.
    ///
    /// # Errors
    /// Returns an error if reading or decoding the partition fails.
    fn scan_partition(&self, part: usize, parts: usize) -> Result<Box<dyn Any + Send>>;

    /// Merges scanned partitions in page order and returns `(group_key, distinct_count)` pairs.
    ///
    /// # Errors
    /// Returns an error if partition verification or aggregation fails.
    fn finish_partitions(
        &self,
        parts: Vec<Box<dyn Any + Send>>,
        limit: usize,
    ) -> Result<Vec<(i32, u64)>>;
}

/// One persisted view definition in storage metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ViewEntry {
    /// The view's unqualified name.
    pub name: String,
    /// The query SQL body.
    pub sql: String,
    /// The full `CREATE VIEW` statement text.
    pub statement: String,
    /// Explicit column aliases.
    pub aliases: Vec<String>,
    /// Cached output columns from the last bind.
    pub columns: Vec<Field>,
}

/// Physical storage metadata for one encoded part of one column.
#[derive(Debug, Clone)]
pub struct StoredPart {
    /// Which stripe the part belongs to.
    pub stripe: usize,
    /// Which part of that stripe it is, counting from zero inside the stripe.
    pub part: usize,
    /// The table-wide row number the part starts at.
    pub row: usize,
    /// How many rows it holds.
    pub rows: usize,
    /// Human-readable encoding descriptor (for example `DICT(PACKED, PACKED)`).
    pub encoding: String,
    /// Stored byte length of the part.
    pub bytes: u64,
    /// File offset where the column page holding this part starts.
    pub page: u64,
    /// Byte offset inside that page where this part starts.
    pub offset: u64,
    /// Minimum value in the part, if stored.
    pub low: Option<Value>,
    /// Maximum value in the part, if stored.
    pub high: Option<Value>,
    /// Null count in the part, if stored.
    pub nulls: Option<usize>,
}

/// An immutable version of a columnar table, including its declared schema and checkpoint metadata.
/// A consumer that needs only one capability can borrow that trait directly from the snapshot.
pub trait ColumnarSnapshot:
    Any
    + SnapshotRead
    + SnapshotPruning
    + SnapshotAggregates
    + SnapshotStatistics
    + SnapshotIndexes
    + SnapshotLinks
    + SnapshotProjections
{
    /// Upcasts to [`Any`] for zero-cost backend downcasting in higher layers (`brew-exec`, `brew-engine`).
    fn as_any(&self) -> &dyn Any;

    /// Unqualified persisted table name.
    fn table_name(&self) -> &str;

    /// Declared column schema in SQL order.
    fn fields(&self) -> &[Field];

    /// Total committed row count in the base persisted snapshot (before `gone` masks).
    fn row_count(&self) -> usize;

    /// Declared clustering order, if any.
    fn clustering(&self) -> Option<&Clustering>;

    /// Persisted constraints, defaults, checks, indexes, and declared types.
    fn constraints(&self) -> &Constraints;

    /// Persisted deletion and patch overlay, if any.
    fn gone(&self) -> Option<&GoneRows>;

    /// Location pair `(directory_offset, gone_rows_offset)` identifying this table's committed
    /// version in its backing file, if file-backed.
    fn filed(&self) -> Option<Filed> {
        None
    }

    /// Storage byte footprint `(columns_and_indexes_bytes, directory_bytes)` from the committed
    /// directory metadata without reading data pages.
    fn storage_footprint(&self) -> (u64, u64) {
        (0, 0)
    }
}

/// Column and row access by part, together with the stripe layout and retained vectors.
pub trait SnapshotRead: Debug + Send + Sync {
    /// Number of independently readable parts.
    fn parts(&self) -> usize;

    /// Number of rows stored in `part`.
    fn part_rows(&self, part: usize) -> usize;

    /// Part-index ranges grouped by stripe.
    fn stripe_parts(&self) -> Vec<StdRange<usize>>;

    /// Row count of `stripe`.
    fn stripe_rows(&self, stripe: usize) -> usize;

    /// Hint for how many stripes to retain in cache.
    fn keep_stripes(&self, stripes: usize);

    /// Cached whole-column vector if previously materialized and held.
    fn held_whole(&self, column: usize) -> Option<Arc<Vector>>;

    /// Stores a whole-column vector in the reader cache.
    fn hold_whole(&self, column: usize, vector: &Arc<Vector>);

    /// Physical part metadata for `column`.
    ///
    /// # Errors
    /// Returns an error if metadata cannot be read.
    fn stored_parts(&self, column: usize) -> Result<Vec<StoredPart>>;

    /// Reads `columns` of `part`.
    ///
    /// # Errors
    /// Returns an error if decoding or I/O fails.
    fn read_part(&self, part: usize, columns: &[usize]) -> Result<Chunk>;

    /// Reads `columns` of `part` optimized for sparse/narrow scans.
    ///
    /// # Errors
    /// Returns an error if decoding or I/O fails.
    fn read_part_sparse(&self, part: usize, columns: &[usize]) -> Result<Chunk>;

    /// Reads selected row `positions` within `part` for `columns`.
    ///
    /// # Errors
    /// Returns an error if decoding or I/O fails.
    fn read_rows(
        &self,
        part: usize,
        columns: &[usize],
        positions: &[u32],
        whole: bool,
    ) -> Result<Chunk>;

    /// Evaluates string substring/gram filters over `part` and `column`, returning matching local row slots.
    ///
    /// # Errors
    /// Returns an error if reading auxiliary sketches fails.
    fn rows_holding(
        &self,
        part: usize,
        column: usize,
        sequences: &[Sequence],
        negated: bool,
    ) -> Result<Option<Vec<u32>>>;

    /// Evaluates byte-slice equality filters over `part` and `column`, returning matching local row slots.
    ///
    /// # Errors
    /// Returns an error if reading auxiliary indexes fails.
    fn rows_equal(
        &self,
        part: usize,
        column: usize,
        literals: &[&[u8]],
    ) -> Result<Option<Vec<u32>>>;
}

/// Proofs from stored bounds that let a scan skip parts, stripes or predicate evaluation.
pub trait SnapshotPruning: Debug + Send + Sync {
    /// Returns true if `part` can be skipped for `probes`.
    fn skips(&self, part: usize, probes: &[Probe]) -> bool;

    /// Returns true if every row in `part` satisfies `probes`.
    fn certain(&self, part: usize, probes: &[Probe]) -> bool;

    /// Returns true if `part` is ruled out by `rule` on `column`'s stored range.
    fn ruled_by(&self, part: usize, column: usize, rule: &dyn Fn(&Range) -> bool) -> bool;

    /// Stored range synopsis for `part` and `column`, if available.
    fn part_range(&self, part: usize, column: usize) -> Option<Range>;

    /// Returns true if `stripe` can be skipped for `probes`.
    fn stripe_skips(&self, stripe: usize, probes: &[Probe]) -> bool;

    /// Returns true if `stripe` is ruled out by `rule` on `column`'s stored range.
    fn stripe_ruled_by(&self, stripe: usize, column: usize, rule: &dyn Fn(&Range) -> bool) -> bool;
}

/// Certified aggregates and frequency summaries for the rows covered by a snapshot.
pub trait SnapshotAggregates: Debug + Send + Sync {
    /// Exact leading value frequencies, count descending.
    ///
    /// # Errors
    /// Returns an error if reading synopses fails.
    fn top_frequencies(&self, column: usize, top: usize) -> Result<Option<Vec<(Value, u64)>>>;

    /// Complete exact value frequencies if certified.
    ///
    /// # Errors
    /// Returns an error if reading synopses fails.
    fn exact_frequencies(&self, column: usize) -> Result<Option<Vec<(Value, u64)>>>;

    /// Certified leading frequency prefix with upper bound on omitted values.
    ///
    /// # Errors
    /// Returns an error if reading synopses fails.
    fn frequency_prefix(&self, column: usize) -> Result<Option<FrequencyPrefix>>;

    /// Sparse row ordinals covered by a numeric frequency candidate set.
    ///
    /// # Errors
    /// Returns an error if reading synopses fails.
    fn frequency_occurrences(&self, column: usize) -> Result<Option<FrequencyOccurrences>>;

    /// Dictionary column frequency synopsis by code.
    ///
    /// # Errors
    /// Returns an error if reading synopses fails.
    fn frequency_codes(&self, column: usize) -> Result<Option<FrequencyCodes>>;

    /// Exact distinct non-null count if certified.
    ///
    /// # Errors
    /// Returns an error if reading synopses fails.
    fn distinct_values(&self, column: usize) -> Result<Option<u64>>;

    /// Exact null count for `column`.
    ///
    /// # Errors
    /// Returns an error if reading metadata fails.
    fn null_count(&self, column: usize) -> Result<u64>;

    /// Certified minimum and maximum string values for `column`.
    ///
    /// # Errors
    /// Returns an error if reading metadata fails.
    fn text_extremes(&self, column: usize) -> Result<Option<(Value, Value)>>;

    /// Certified exact bounds for `column`.
    ///
    /// # Errors
    /// Returns an error if reading metadata fails.
    fn exact_extremes(&self, column: usize) -> Result<Option<(Bound, Bound)>>;

    /// Certified exact integer sum and non-null count for `column`.
    ///
    /// # Errors
    /// Returns an error if reading metadata fails.
    fn exact_sum(&self, column: usize) -> Result<Option<(i128, u64)>>;

    /// Computes per-column sums and non-null counts for `gone` rows relative to `before`.
    ///
    /// # Errors
    /// Returns an error if reading gone rows fails.
    fn gone_sums(
        &self,
        gone: &GoneRows,
        before: Option<&GoneRows>,
    ) -> Result<Vec<Option<(i128, u64)>>>;
}

/// Planner estimates and column properties from one snapshot.
pub trait SnapshotStatistics: Debug + Send + Sync {
    /// Zone-map synopsis view for the planner.
    fn zones(&self) -> Arc<dyn Zones>;

    /// Frequency synopsis view for the planner.
    fn frequencies(&self) -> Arc<dyn Frequencies>;

    /// Per-column distinct value stats `(column_name, Stat<u64>)`.
    fn distincts(&self) -> Vec<(String, Stat<u64>)>;

    /// Whole-table column facts snapshot.
    fn facts(&self) -> Arc<ColumnFacts>;

    /// Column names certified non-decreasing and non-null in row order.
    fn ascending(&self) -> Vec<String>;

    /// Average byte width per string column `(column_name, width)`.
    fn widths(&self) -> Vec<(String, u64)>;
}

/// Stored sections, key maps and per-value posting lists.
pub trait SnapshotIndexes: Debug + Send + Sync {
    /// Reads the leading `len` bytes of a usable auxiliary section `(kind, id)`, if present.
    fn usable_section_head(&self, kind: &[u8; 8], id: u64, len: usize) -> Option<Vec<u8>>;

    /// Reads the full payload of a usable auxiliary section `(kind, id)`, if present.
    fn usable_section_payload(&self, kind: &[u8; 8], id: u64) -> Option<Vec<u8>>;

    /// Whether a usable key map section exists for `column` (or packed pair).
    fn holds_key_map(&self, _column: usize) -> bool {
        false
    }

    /// Whether a usable identity-form key map section exists for `column`.
    fn holds_identity_key_map(&self, _column: usize) -> bool {
        false
    }

    /// Returns a shared decoded [`KeyMap`] for `column`, if present and usable.
    fn shared_key_map(&self, _column: usize) -> Option<Arc<KeyMap>> {
        None
    }

    /// Reads a freshly decoded [`KeyMap`] for `column`, if present and usable.
    fn key_map(&self, _column: usize) -> Option<KeyMap> {
        None
    }

    /// Returns `(form, bytes)` when a key map build for `column` was refused by budget.
    fn refused_key_map(&self, _column: usize) -> Option<(graph_model::Form, u64)> {
        None
    }

    /// Resolves exact matching row IDs from a per-value posting index on `column` when the
    /// matching rows are sparser than `1 / sparse_ratio`.
    fn posting_rows_for(
        &self,
        _column: usize,
        _sparse_ratio: usize,
        _match_codes: &dyn Fn(&Arc<Vector>) -> Option<Vec<u32>>,
    ) -> Option<Rids> {
        None
    }
}

/// Relationships between snapshots, including forward links and reverse adjacency indexes.
pub trait SnapshotLinks: Debug + Send + Sync {
    /// Returns `(parent_table_name, parent_column)` if a stored forward link covers `column`.
    fn link_parent(&self, _column: usize) -> Option<(String, usize)> {
        None
    }

    /// Returns `(parent_table_name, parent_column)` if a stored adjacency section covers `column`.
    fn adjacency_parent(&self, _column: usize) -> Option<(String, usize)> {
        None
    }

    /// Returns stored degree statistics for `column`, if present.
    fn stored_degrees(&self, _column: usize) -> Option<Degrees> {
        None
    }

    /// Returns stored cross-table column spans recorded for `column`.
    fn stored_spans(&self, _column: usize) -> Vec<Span> {
        Vec::new()
    }

    /// Lists `(child_column, parent_table_name, parent_column)` for all stored relationships.
    fn stored_relationships(&self) -> Vec<(usize, String, usize)> {
        Vec::new()
    }

    /// Returns `(form, bytes)` when a link build for `column` was refused by budget.
    fn refused_link(&self, _column: usize) -> Option<(graph_model::link::Form, u64)> {
        None
    }

    /// Returns a shared decoded forward [`Link`] bound to `parent` along `edge`.
    fn shared_link(&self, _parent: &dyn ColumnarSnapshot, _edge: &Edge) -> Option<Arc<Link>> {
        None
    }

    /// Reads a decoded forward [`Link`] bound to `parent` along `edge`.
    fn stored_link(&self, _parent: &dyn ColumnarSnapshot, _edge: &Edge) -> Option<Link> {
        None
    }

    /// Returns a shared decoded [`Adjacency`] index bound to `parent` along `edge`.
    fn shared_adjacency(
        &self,
        _parent: &dyn ColumnarSnapshot,
        _edge: &Edge,
    ) -> Option<Arc<Adjacency>> {
        None
    }

    /// Returns stored link header counts bound to `parent` along `edge`.
    fn stored_link_counts(
        &self,
        _parent: &dyn ColumnarSnapshot,
        _edge: &Edge,
    ) -> Option<graph_model::Counts> {
        None
    }

    /// Returns measured `(children, matched_children)` counts bound to `parent` along `edge`.
    fn measured_link_counts(
        &self,
        _parent: &dyn ColumnarSnapshot,
        _edge: &Edge,
    ) -> Option<(u64, u64)> {
        None
    }

    /// Whether this persisted table carries any stored forward-link or adjacency sections.
    fn carries_links(&self) -> bool {
        false
    }
}

/// Covering run projections for grouped distinct counts.
pub trait SnapshotProjections: Debug + Send + Sync {
    /// Whether a covering run projection exists for `(order_column, group_column)`.
    ///
    /// # Errors
    /// Returns an error if probing projection metadata fails.
    fn has_run_projection(&self, _order_column: usize, _group_column: usize) -> Result<bool> {
        Ok(false)
    }

    /// Evaluates grouped distinct counts from a covering run projection using `workers` threads.
    ///
    /// # Errors
    /// Returns an error if scanning the projection fails.
    fn grouped_distinct_run_projection(
        &self,
        _order_column: usize,
        _group_column: usize,
        _limit: usize,
        _workers: usize,
    ) -> Result<Option<Vec<(i32, u64)>>> {
        Ok(None)
    }

    /// Opens a parallel covering run-projection scanner for `(order_column, group_column)`.
    ///
    /// # Errors
    /// Returns an error if opening the projection fails.
    fn open_run_projection(
        &self,
        _order_column: usize,
        _group_column: usize,
    ) -> Result<Option<Arc<dyn RunProjectionScanner>>> {
        Ok(None)
    }
}

impl dyn ColumnarSnapshot {
    /// Downcasts to a concrete persisted backend (such as `brew_storage_cask::Reader`).
    #[must_use]
    pub fn downcast_ref<T: ColumnarSnapshot>(&self) -> Option<&T> {
        self.as_any().downcast_ref::<T>()
    }
}

/// Section attachment payload stored alongside a persisted table.
#[derive(Debug, Clone)]
pub struct SectionAttachment {
    /// 8-byte section kind tag (for example [`KEY_RUNS_SECTION`]).
    pub kind: [u8; 8],
    /// Section identifier within `kind`.
    pub id: u64,
    /// Backend-defined bit flags for this section.
    pub flags: u32,
    /// Byte length of the section header prefix.
    pub header_bytes: u32,
    /// Opaque section payload bytes.
    pub bytes: Vec<u8>,
}

/// Streaming content hash builder used for deterministic cache and mirror file naming.
pub trait ContentHasher: Debug + Send {
    /// Absorbs `bytes` into the running content hash.
    fn update(&mut self, bytes: &[u8]);
    /// Finalizes and returns the 128-bit content hash.
    fn finish(self: Box<Self>) -> u128;
}

/// Shared page-cache handle owned by a database instance.
pub trait PersistedPageCache: Debug + Send + Sync {
    /// Downcasts to the concrete page-cache type inside the owning storage backend.
    fn as_any(&self) -> &dyn Any;
    /// Marks the upcoming statement as the last statement of a one-shot process.
    fn last_statement(&self);
    /// Informs the cache which `(table, column)` pairs will be read more than once in the next
    /// statement so their decoded pages remain resident across scans.
    fn rereads(&self, columns: &[(&str, &str)]);
    /// Creates a child cache sharing statement-lifetime flags with this cache.
    fn following(&self) -> Arc<dyn PersistedPageCache>;
}

/// Read-only handle to an opened persisted database catalog file.
pub trait PersistedCatalog: Debug + Send + Sync {
    /// Names of all committed tables in this catalog file.
    fn names(&self) -> Vec<String>;
    /// Opens a single committed table as a [`ColumnarSnapshot`].
    ///
    /// # Errors
    /// Returns an error if the table does not exist or its metadata is corrupt.
    fn table(&self, name: &str) -> Result<Arc<dyn ColumnarSnapshot>>;
    /// Committed view, sequence, and user-type metadata entries.
    fn views(&self) -> Vec<ViewEntry>;
    /// Committed WAL anchor recorded in the catalog file, if present.
    fn log_anchor(&self) -> Option<LogAnchor>;
    /// Location pair `(directory_offset, gone_rows_offset)` for `name`, if present.
    fn filed(&self, name: &str) -> Option<Filed>;
    /// Committed row count for `name`, if present.
    fn table_rows(&self, name: &str) -> Option<usize>;
    /// Total committed storage bytes held by `name` in the file.
    ///
    /// # Errors
    /// Returns an error if reading the table's metadata fails.
    fn held_bytes(&self, name: &str) -> Result<u64>;
}

/// Multi-table batch / checkpoint writer producing an atomic persisted snapshot generation.
pub trait PersistedBatchWriter: Debug + Send {
    /// Closes the current table and begins writing a fresh table into the same generation.
    ///
    /// # Errors
    /// Returns an error if flushing the previous table or opening the next fails.
    fn next_table(&mut self, name: String, fields: Vec<Field>) -> Result<()>;
    /// Closes the current table and begins extending an existing table in place.
    ///
    /// # Errors
    /// Returns an error if flushing the previous table or preparing the extension fails.
    fn next_extend(&mut self, name: String, fields: Vec<Field>) -> Result<()>;
    /// Closes the current table and begins replacing an existing table in place.
    ///
    /// # Errors
    /// Returns an error if flushing the previous table or opening the replacement fails.
    fn next_replace(&mut self, name: String, fields: Vec<Field>) -> Result<()>;
    /// Declares physical clustering metadata for the table currently being written.
    ///
    /// # Errors
    /// Returns an error if the clustering declaration is invalid for the table schema.
    fn declare(&mut self, clustering: Clustering) -> Result<()>;
    /// Attaches table constraints, defaults, checks, and indexes to the current table.
    ///
    /// # Errors
    /// Returns an error if the constraints cannot be encoded.
    fn constrain(&mut self, constraints: Constraints) -> Result<()>;
    /// Appends a chunk of rows to the table currently being written.
    ///
    /// # Errors
    /// Returns an error if encoding or writing fails.
    fn append(&mut self, chunk: &Chunk) -> Result<()>;
    /// Sets the committed view/sequence/type metadata entries for this generation.
    fn set_views(&mut self, views: Vec<ViewEntry>);
    /// Sets the durable WAL anchor recorded with this generation.
    fn set_log_anchor(&mut self, anchor: LogAnchor);
    /// Sets deletion/patch marks carried forward for unmodified tables in this generation.
    fn set_marks(&mut self, marks: Vec<(String, GoneRows)>);
    /// Marks tables to omit from this generation.
    fn set_dropped(&mut self, dropped: Vec<String>);
    /// Caps memory spent on global dictionaries during this write generation.
    fn set_dictionary_cap(&mut self, cap: u64);
    /// Atomically publishes every table written in this generation.
    ///
    /// # Errors
    /// Returns an error if flushing, syncing, or slot publication fails.
    fn finish(self: Box<Self>) -> Result<()>;
}

/// Parameters for opening a parallel streaming table load writer.
#[derive(Debug, Clone)]
pub struct StreamWriteSpec {
    /// Target database file path.
    pub target: PathBuf,
    /// Table name being loaded.
    pub table_name: String,
    /// Table column schema.
    pub fields: Vec<Field>,
    /// Optional physical clustering order declared on the table.
    pub clustering: Option<Clustering>,
    /// Table constraints and declarations persisted alongside the table.
    pub constraints: Constraints,
    /// Optional database memory limit used to cap dictionary memory.
    pub memory_limit: Option<u64>,
    /// `true` to write a new sibling temporary file and atomically rename over `target`; `false`
    /// to append a new generation in place inside an existing database file.
    pub create_new_file: bool,
}

/// Publication of a database load. A visible generation must be installed even
/// if the last durability barrier failed. It is never safe to replay the input.
#[derive(Debug)]
pub enum LoadPublication {
    /// The staged snapshot is now durable.
    Published,
    /// The generation is visible but its durability could not be confirmed.
    SyncFailed(Error),
    /// An attempted switch could not be verified. Stop using this instance.
    Unknown(Error),
    /// A legacy stream writer published without preparing a snapshot.
    Reopen,
}

/// Parallel database load, owned by the coordinator until publication.
pub trait PersistedLoad: Debug + Send {
    /// Workers for the physical Insert sink.
    fn workers(&self) -> Option<Arc<dyn WriteWorkers>>;

    /// Prepare a private installation from the exact generation being written
    /// before making it visible. Persist the supplied catalog entries (including
    /// current sequence counters) with that generation. Legacy stream writers
    /// request a reopen and leave catalog updates to the checkpoint.
    ///
    /// # Errors
    /// Consumes and cleans up the pending write on error.
    fn finish(
        self: Box<Self>,
        context: &WriteContext<'_>,
        views: Vec<ViewEntry>,
        stage: &mut dyn FnMut(Arc<dyn ColumnarSnapshot>) -> Result<()>,
    ) -> Result<LoadPublication>;

    /// Release an unpublished load.
    fn abort(self: Box<Self>);
}

#[derive(Debug)]
struct StreamLoad(Box<dyn TableWriter>);

impl PersistedLoad for StreamLoad {
    fn workers(&self) -> Option<Arc<dyn WriteWorkers>> {
        self.0.workers()
    }

    fn finish(
        self: Box<Self>,
        context: &WriteContext<'_>,
        _: Vec<ViewEntry>,
        _: &mut dyn FnMut(Arc<dyn ColumnarSnapshot>) -> Result<()>,
    ) -> Result<LoadPublication> {
        let result = self.0.finish_with_result(context)?;
        if result.rows != context.rows {
            return Ok(LoadPublication::Unknown(Error::internal(
                "published row count differs from Insert input",
            )));
        }
        Ok(LoadPublication::Reopen)
    }

    fn abort(self: Box<Self>) {
        let _ = self.0.abort();
    }
}

/// Pending text-sketch (trigram/posting) work prepared against a persisted catalog snapshot.
pub trait PendingTextSketches: Debug + Send {
    /// Table names whose text sketches need rebuilding.
    fn tables(&self) -> &[String];
    /// Executes the pending sketch builds on disk.
    ///
    /// # Errors
    /// Returns an error if reading pages or attaching sections fails.
    fn build(self: Box<Self>) -> Result<()>;
}

/// Storage-agnostic database-file persistence backend contract.
///
/// Implemented by concrete storage engines (such as `brew-storage-cask`) and registered once at
/// composition time so `brew-engine` orchestrates recovery, checkpoints, maintenance, and loads
/// strictly through `brew-storage` abstractions.
pub trait PersistedDatabaseStore: Debug + Send + Sync {
    /// Whether `ty` can be persisted by this storage backend.
    fn stores_type(&self, ty: &LogicalType) -> bool;
    /// Whether `ty` supports graph key-map indexing.
    fn is_mappable_key_type(&self, ty: &LogicalType) -> bool;
    /// Encodes a single or composite key-column index list into the backend's key identifier.
    fn key_of(&self, columns: &[usize]) -> Option<usize>;
    /// Creates a new shared page cache with an optional byte budget.
    fn new_page_cache(&self, budget_bytes: Option<usize>) -> Arc<dyn PersistedPageCache>;
    /// Creates a streaming content hasher for mirror/cache file naming.
    fn new_content_hasher(&self) -> Box<dyn ContentHasher>;
    /// Opens an existing persisted database file as a read-only [`PersistedCatalog`].
    ///
    /// # Errors
    /// Returns an error if the file cannot be opened or its catalog header is invalid.
    fn open_catalog(
        &self,
        path: &Path,
        cache: Option<&dyn PersistedPageCache>,
    ) -> Result<Box<dyn PersistedCatalog>>;
    /// Writes a valid empty database file carrying only `views` and an optional WAL `anchor`.
    ///
    /// # Errors
    /// Returns an error if creating or syncing the file fails.
    fn write_empty(
        &self,
        path: &Path,
        views: &[ViewEntry],
        anchor: Option<&LogAnchor>,
    ) -> Result<()>;
    /// Starts a fresh database file writer with `table` as its first table.
    ///
    /// # Errors
    /// Returns an error if creating the file fails.
    fn begin_create(
        &self,
        path: &Path,
        table: String,
        fields: Vec<Field>,
    ) -> Result<Box<dyn PersistedBatchWriter>>;
    /// Opens an existing database file writer to add a new `table`.
    ///
    /// # Errors
    /// Returns an error if opening the file fails.
    fn begin_open(
        &self,
        path: &Path,
        table: String,
        fields: Vec<Field>,
    ) -> Result<Box<dyn PersistedBatchWriter>>;
    /// Opens an existing database file writer to extend `table` in place.
    ///
    /// # Errors
    /// Returns an error if opening the file or matching the table fails.
    fn begin_extend(
        &self,
        path: &Path,
        table: String,
        fields: Vec<Field>,
    ) -> Result<Box<dyn PersistedBatchWriter>>;
    /// Opens an existing database file writer to replace `table` in place.
    ///
    /// # Errors
    /// Returns an error if opening the file fails.
    fn begin_replace(
        &self,
        path: &Path,
        table: String,
        fields: Vec<Field>,
    ) -> Result<Box<dyn PersistedBatchWriter>>;
    /// Whether `table` in `path` can be extended in place with `rows` new rows.
    ///
    /// # Errors
    /// Returns an error if inspecting the committed file fails.
    fn can_extend(
        &self,
        path: &Path,
        table: &str,
        fields: &[Field],
        rows: usize,
        marked: bool,
    ) -> Result<bool>;
    /// Updates stored constraints and NOT NULL flags for `table` in place.
    ///
    /// # Errors
    /// Returns an error if restating constraints fails.
    fn restate_constraints(
        &self,
        path: &Path,
        table: &str,
        constraints: Constraints,
        not_null: &[bool],
    ) -> Result<bool>;
    /// Commits updated views, WAL anchor, deletion marks, and dropped tables without rewriting data.
    ///
    /// # Errors
    /// Returns an error if publishing the new generation fails.
    fn restate_dropping(
        &self,
        path: &Path,
        views: &[ViewEntry],
        anchor: Option<&LogAnchor>,
        marks: &[(String, GoneRows)],
        dropped: &[String],
    ) -> Result<()>;
    /// Records the current storage device card inside `path`.
    ///
    /// # Errors
    /// Returns an error if reading or updating the file fails.
    fn keep_device_card(&self, path: &Path) -> Result<()>;
    /// Attaches opaque auxiliary sections (such as sealed key runs) to `table` in `path`.
    ///
    /// # Errors
    /// Returns an error if attaching the sections fails.
    fn attach_sections(
        &self,
        path: &Path,
        table: &str,
        attachments: &[SectionAttachment],
    ) -> Result<()>;
    /// Builds graph key maps over `columns` of `table` in `path`.
    ///
    /// # Errors
    /// Returns an error if building or writing key maps fails.
    fn build_key_maps(&self, path: &Path, table: &str, columns: &[usize]) -> Result<()>;
    /// Builds graph forward links for `edges` in `path`.
    ///
    /// # Errors
    /// Returns an error if building or writing links fails.
    fn build_links(&self, path: &Path, edges: &[Edge]) -> Result<()>;
    /// Inspects `path` and prepares pending text-sketch (trigram/posting) rebuild work.
    ///
    /// # Errors
    /// Returns an error if opening the catalog fails.
    fn prepare_text_sketches(
        &self,
        path: &Path,
        cache: &dyn PersistedPageCache,
    ) -> Result<Box<dyn PendingTextSketches>>;
    /// Starts a persisted database load. Existing stores can publish through
    /// their stream writer and reopen through this same store.
    ///
    /// # Errors
    /// Returns an error if the writer cannot be initialized.
    fn open_load(&self, spec: StreamWriteSpec) -> Result<Box<dyn PersistedLoad>> {
        Ok(Box::new(StreamLoad(self.open_stream_writer(spec)?)))
    }

    /// Opens a parallel streaming load writer for bulk table ingestion.
    ///
    /// # Errors
    /// Returns an error if initializing the writer or scratch file fails.
    fn open_stream_writer(&self, spec: StreamWriteSpec) -> Result<Box<dyn TableWriter>>;

    /// Creates a new empty in-memory row table storage.
    ///
    /// # Errors
    /// Returns an error if the column schema contains duplicate column names.
    fn create_table(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
        columns: Vec<Field>,
    ) -> Result<Arc<dyn TableStorage>>;

    /// Creates a row table storage initialized with the given [`MemoryTable`].
    ///
    /// # Errors
    /// Returns an error if the column schema contains duplicate column names.
    fn table_from_rows(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
        columns: Vec<Field>,
        rows: MemoryTable,
    ) -> Result<Arc<dyn TableStorage>>;

    /// Opens a row table storage backed by a committed [`ColumnarSnapshot`] snapshot.
    ///
    /// # Errors
    /// Returns an error if the schema has duplicate columns or the persisted overlay cannot be
    /// initialized.
    #[allow(clippy::too_many_arguments)]
    fn open_persisted_table(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
        reader: Arc<dyn ColumnarSnapshot>,
        clustering: Option<Clustering>,
        guards: Vec<KeySpec>,
        non_unique_indexes: Vec<Vec<usize>>,
        revision: u64,
    ) -> Result<Arc<dyn TableStorage>>;
}

static DEFAULT_PERSISTED_STORE: OnceLock<Arc<dyn PersistedDatabaseStore>> = OnceLock::new();

/// Registers the process-wide default [`PersistedDatabaseStore`] implementation.
pub fn register_default_persisted_store(store: Arc<dyn PersistedDatabaseStore>) {
    let _ = DEFAULT_PERSISTED_STORE.set(store);
}

/// Returns the registered default [`PersistedDatabaseStore`], or an error if none was registered.
///
/// # Errors
/// Returns an internal error if the embedding runtime has not registered a persisted store yet.
pub fn default_persisted_store() -> Result<Arc<dyn PersistedDatabaseStore>> {
    DEFAULT_PERSISTED_STORE.get().cloned().ok_or_else(|| {
        Error::internal("no default PersistedDatabaseStore has been registered by the engine")
    })
}
