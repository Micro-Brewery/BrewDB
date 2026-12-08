//! Storage-agnostic contracts and metadata transfer types for persisted columnar tables.
//!
//! Living in `brew-storage` (Rank 3) allows `brew-catalog` (Rank 4) and `brew-storage-native`
//! (Rank 4) to remain equal sibling crates with zero dependency on each other, while preserving
//! zero-overhead native fast paths (zone-map pruning, frequency synopses, sealed key runs, and
//! sparse row reads) across the catalog seam.

use std::any::Any;
use std::fmt::Debug;
use std::ops::Range as StdRange;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use brew_common::bounds::{Bound, Frequencies, Zones};
use brew_common::stat::Stat;
use brew_common::{Clustering, ColumnFacts, DeclaredType, Error, Field, Result, Value};
use brew_io::Filesystem;
use brew_vector::encoding::sequence::Sequence;
use brew_vector::{Chunk, Vector};

use crate::engine::TableStorage;
use crate::graph_model::{self, Adjacency, Degrees, Edge, KeyMap, Link, Rids, Span};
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

/// Storage-agnostic persisted columnar table contract consumed by `brew-catalog`.
///
/// Implemented by `brew-storage-native::Reader` (and any future persisted columnar storage format).
pub trait PersistedTable: Any + Debug + Send + Sync {
    /// Upcasts to [`Any`] for zero-cost backend downcasting in higher layers (`brew-exec`, `brew-engine`).
    fn as_any(&self) -> &dyn Any;

    /// Wraps this persisted table as a [`TableStorage`] for trait-based catalog and scan execution.
    fn to_table_storage(&self) -> Arc<dyn TableStorage>;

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

    /// Persisted deletion and patch overlay, if any.
    fn gone(&self) -> Option<&GoneRows>;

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
    fn shared_link(&self, _parent: &dyn PersistedTable, _edge: &Edge) -> Option<Arc<Link>> {
        None
    }

    /// Reads a decoded forward [`Link`] bound to `parent` along `edge`.
    fn stored_link(&self, _parent: &dyn PersistedTable, _edge: &Edge) -> Option<Link> {
        None
    }

    /// Returns a shared decoded [`Adjacency`] index bound to `parent` along `edge`.
    fn shared_adjacency(
        &self,
        _parent: &dyn PersistedTable,
        _edge: &Edge,
    ) -> Option<Arc<Adjacency>> {
        None
    }

    /// Returns stored link header counts bound to `parent` along `edge`.
    fn stored_link_counts(
        &self,
        _parent: &dyn PersistedTable,
        _edge: &Edge,
    ) -> Option<graph_model::Counts> {
        None
    }

    /// Returns measured `(children, matched_children)` counts bound to `parent` along `edge`.
    fn measured_link_counts(
        &self,
        _parent: &dyn PersistedTable,
        _edge: &Edge,
    ) -> Option<(u64, u64)> {
        None
    }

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

    /// Whether this persisted table carries any stored forward-link or adjacency sections.
    fn carries_links(&self) -> bool {
        false
    }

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

impl dyn PersistedTable {
    /// Downcasts to a concrete persisted backend (such as `brew_storage_native::Reader`).
    #[must_use]
    pub fn downcast_ref<T: PersistedTable>(&self) -> Option<&T> {
        self.as_any().downcast_ref::<T>()
    }
}
