//! Storage engine, table storage, write path, and optional fast-path capability contracts.
//!
//! Upper layers (`brew-catalog`, `brew-plan`, `brew-exec`, `brew-qc`) interact exclusively with
//! these traits rather than concrete memory or Cask file structures. High-performance Cask
//! paths (late materialization row lookup, certified metadata aggregation, foreign-key RID link
//! joins) are exposed as optional capability traits so zero performance is lost behind the seam.

use std::any::Any;
use std::fmt::Debug;
use std::sync::Arc;

use crate::key_set::{KeySpec, Seen};
use crate::memory::MemoryTable;
use crate::persisted::{ColumnarSnapshot, Constraints, StoredPart};
use crate::points::{Point, Reach, Spot};
use crate::rows::RowAccess;
use crate::system_table::SystemTableProvider;
use crate::table_scanner::{ScanCapabilities, ScanRequest, TableScanner, TableStatistics};
use brew_common::{Clustering, Field, Result, Value};
use brew_io::vfs::Location;
use brew_vector::Chunk;

/// Unique identifier for a database transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TxnId(pub u64);

/// Read/write transaction snapshot context threaded through storage and catalog operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TxnContext {
    /// Identifier of the active transaction.
    pub id: TxnId,
    /// Snapshot revision visible to this transaction.
    pub snapshot_revision: u64,
    /// Whether this transaction is read-only.
    pub read_only: bool,
}

impl TxnContext {
    /// Creates a read-only snapshot context.
    #[must_use]
    pub const fn read_only(id: TxnId, snapshot_revision: u64) -> Self {
        Self { id, snapshot_revision, read_only: true }
    }

    /// Creates a read-write transaction context.
    #[must_use]
    pub const fn read_write(id: TxnId, snapshot_revision: u64) -> Self {
        Self { id, snapshot_revision, read_only: false }
    }
}

/// Configuration used when opening an attached storage backend via [`StorageEngine::open`].
#[derive(Debug, Clone)]
pub struct StorageOptions {
    /// Target database location (file path, `:memory:`, or object-store URI).
    pub location: Location,
    /// Open in read-only mode.
    pub read_only: bool,
    /// Optional memory budget override in bytes.
    pub memory_limit: Option<usize>,
}

/// Random-access row fetch capability supporting late materialization and RID-based joins.
pub trait RowLookup: Debug + Send + Sync {
    /// Materializes `columns` for each row identifier in `row_ids` into `out`.
    ///
    /// # Errors
    /// Returns an error if any row identifier cannot be read or decoded.
    fn fetch(&self, row_ids: &[u64], columns: &[usize], out: &mut Chunk) -> Result<()>;
}

/// Aggregate operation eligible for certified metadata-only evaluation without scanning rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExactAggregateOp {
    /// `COUNT(*)` over live rows.
    CountStar,
    /// `COUNT(col)` over non-null values of column index.
    CountColumn(usize),
    /// `SUM(col)` for certified exact integer sums.
    Sum(usize),
    /// `MIN(col)` from exact column bounds.
    Min(usize),
    /// `MAX(col)` from exact column bounds.
    Max(usize),
    /// `COUNT(DISTINCT col)` from exact frequency/distinct metadata.
    CountDistinct(usize),
}

/// Optional capability allowing storage backends with certified summaries to answer aggregates in O(1).
pub trait ExactAggregate: Debug + Send + Sync {
    /// Returns an exact aggregate result if certified metadata proves it without scanning rows.
    fn evaluate(&self, op: ExactAggregateOp) -> Option<Value>;
}

/// Optional capability exposing pre-indexed key-to-RID mappings for link joins.
pub trait KeyRelation: Debug + Send + Sync {
    /// Name of the declared key relationship or index.
    fn name(&self) -> &str;

    /// Resolves foreign/join keys in `keys` into target row identifiers appended to `out_rids`.
    ///
    /// # Errors
    /// Returns an error if key lookup fails.
    fn resolve_rids(&self, keys: &Chunk, out_rids: &mut Vec<u64>) -> Result<()>;
}

/// Optional capability exposing keyed point, range, prefix, and spot lookups on a [`TableStorage`].
pub trait PointLookup: Debug + Send + Sync {
    /// Looks up the single row matching `(key, values)`, projecting `columns`.
    ///
    /// # Errors
    /// Returns an error if the backing rows cannot be read.
    fn point(&self, key: &[usize], values: &[Value], columns: &[usize]) -> Result<Option<Point>>;

    /// Reads up to `limit` rows in key order on the given side of `bound`, projecting `columns`.
    ///
    /// # Errors
    /// Returns an error if the backing rows cannot be read.
    fn range(
        &self,
        key: usize,
        bound: (Reach, &Value),
        descending: bool,
        limit: usize,
        columns: &[usize],
    ) -> Result<Option<Vec<Chunk>>>;

    /// Reads rows matching a leading key prefix `front`, with optional `bound` and `order`.
    ///
    /// # Errors
    /// Returns an error if the backing rows cannot be read.
    fn prefix(
        &self,
        front: (&[usize], &[Value]),
        bound: Option<(usize, Reach, &Value)>,
        order: Option<(usize, bool)>,
        limits: (usize, usize),
        columns: &[usize],
    ) -> Result<Option<Vec<Chunk>>>;

    /// Looks up the single row matching `(key, values)` together with its physical [`Spot`].
    ///
    /// # Errors
    /// Returns an error if the backing rows cannot be read.
    fn spot(
        &self,
        key: &[usize],
        values: &[Value],
        columns: &[usize],
    ) -> Result<Option<Option<(Spot, Chunk)>>>;
}

/// Optional capability exposing Brew's columnar [`RowAccess`] handle (in-memory chunks, persisted
/// stripes, grown tails, or masked deletes/updates) together with read-only metadata, key/index
/// introspection, and constraint validation without coupling core planner, executor, or engine
/// crates to concrete storage implementations.
pub trait RowStorage: PointLookup + Debug + Send + Sync {
    /// Returns the underlying columnar [`RowAccess`] representation.
    fn rows(&self) -> &dyn RowAccess;

    /// Whether this storage supports masked in-place deletes and updates without reading full rows.
    fn supports_masked_writes(&self) -> bool {
        false
    }

    /// Unqualified table name owned by this storage.
    fn table_name(&self) -> &str;

    /// Column schema in order.
    fn columns(&self) -> &[Field];

    /// Finds a column index by name, preferring an exact byte match over a case-insensitive match.
    fn column_index(&self, name: &str) -> Option<usize> {
        self.columns().iter().position(|column| column.name == name).or_else(|| {
            self.columns().iter().position(|column| column.name.eq_ignore_ascii_case(name))
        })
    }

    /// Monotonic revision number stamped on mutations.
    fn revision(&self) -> u64;

    /// Current row-numbering frame; preserved by appends and in-place updates, changed when rows
    /// shift.
    fn frame(&self) -> u64;

    /// Key-placing epoch; preserved when every key stays in its row, bumped when keys move.
    fn placed(&self) -> u64;

    /// Rows appended since the backing file was last written whole.
    fn drift(&self) -> usize;

    /// Declared physical clustering order, if any.
    fn clustering(&self) -> Option<&Clustering>;

    /// Whether the declared clustering matches the persisted file's recorded clustering.
    fn clustering_is_stored(&self) -> bool;

    /// Whether the persisted file records the table's declared clustering, ignoring tail appends.
    fn file_declares_clustering(&self) -> bool;

    /// Whether the persisted file records the same `NOT NULL` flags (`columns`) and `constraints`.
    /// Returns `true` for pure in-memory tables, which a checkpoint writes whole.
    fn declared_is_stored(&self, columns: &[Field], constraints: &Constraints) -> bool;

    /// Storage part encoding and statistics metadata for one column (for `pragma_storage_info`).
    ///
    /// # Errors
    /// Returns an error if `column` is out of bounds or a stored page cannot be read.
    fn stored_parts(&self, column: usize) -> Result<Vec<StoredPart>>;

    /// Active uniqueness guards (primary/unique keys followed by plain unique indexes).
    fn guards(&self) -> &[KeySpec];

    /// Plain non-unique indexes for prefix and keyed lookups.
    fn non_unique_indexes(&self) -> &[Vec<usize>];

    /// Whether a `DELETE` or patched `UPDATE` can mark/patch rows beside the backing file without
    /// rewriting kept rows.
    fn takes_rows(&self) -> bool;

    /// The columns of each key and plain unique index, in guard order, used for sealed key runs.
    fn point_keys(&self) -> Vec<&[usize]>;

    /// Whether [`PointLookup::point`] can find a row by `key`.
    fn finds_by(&self, key: &[usize]) -> bool;

    /// Whether [`PointLookup::range`] can read rows in the order of single column `key`.
    fn ranges_by(&self, key: usize) -> bool;

    /// Whether [`PointLookup::prefix`] can read rows matching leading columns `front` (and optional
    /// next column `next`).
    fn reads_front(&self, front: &[usize], next: Option<usize>) -> bool;

    /// Reads the rows named by `numbers` (strictly increasing) with `values` overlaid into
    /// `targets`.
    ///
    /// # Errors
    /// Returns an error if the table is not backed by a persisted file, a row number is out of
    /// bounds, or reading a part fails.
    fn patched_rows(
        &self,
        numbers: &[u64],
        targets: &[usize],
        values: &[Chunk],
    ) -> Result<Vec<Chunk>>;

    /// Validates that no existing row holds a `NULL` in `column`.
    ///
    /// # Errors
    /// Returns a `NOT NULL` constraint error naming the first offending row, or an error if rows
    /// cannot be read.
    fn validate_not_null(&self, column: usize) -> Result<()>;

    /// Validates existing rows before adding a new `PRIMARY KEY` or `UNIQUE` key/index over
    /// `columns`.
    ///
    /// # Errors
    /// Returns a constraint error if `primary` is true and any row has a `NULL` in `columns`, or
    /// if existing rows contain duplicate keys.
    fn validate_new_key(&self, columns: &[usize], primary: bool) -> Result<()>;

    /// Returns the encoded key set (`Seen`) for guard index `guard_idx` (using the cached set if
    /// already built, or scanning the key columns from rows otherwise).
    ///
    /// # Errors
    /// Returns an error if `guard_idx` is out of bounds or scanning rows fails.
    fn guard_seen(&self, guard_idx: usize) -> Result<Seen>;
}

/// Mutable columnar row-table capability supporting transactional writes, constraint validation,
/// snapshot rebinding, and metadata synchronization without naming concrete storage types.
pub trait RowStorageMut: RowStorage + PointLookup {
    /// Returns the mutable in-memory append buffer backing this table.
    fn rows_mut(&mut self) -> &mut MemoryTable;

    /// Appends a single chunk, enforcing `NOT NULL` and uniqueness guards.
    ///
    /// # Errors
    /// Returns an error if the chunk schema mismatches or a constraint is violated.
    fn append(&mut self, chunk: Chunk) -> Result<()>;

    /// Appends all chunks, computing statistics on up to `workers` threads.
    ///
    /// # Errors
    /// Returns an error if any chunk violates `NOT NULL` or uniqueness constraints.
    fn append_all(&mut self, chunks: Vec<Chunk>, workers: usize) -> Result<()>;

    /// Appends rows added by a committing transaction into the committed table.
    ///
    /// # Errors
    /// Returns an error if any chunk violates `NOT NULL` or uniqueness constraints.
    fn append_committing(&mut self, chunks: Vec<Chunk>, workers: usize) -> Result<()>;

    /// Appends a single row of values, enforcing `NOT NULL` and uniqueness guards.
    ///
    /// # Errors
    /// Returns an error if the row width/types mismatch or a constraint is violated.
    fn append_row(&mut self, row: &[Value]) -> Result<()>;

    /// Appends multiple rows of values, enforcing `NOT NULL` and uniqueness guards.
    ///
    /// # Errors
    /// Returns an error if any row mismatches or violates a constraint.
    fn append_rows(&mut self, rows: &[Vec<Value>]) -> Result<()>;

    /// Writes `values` over `targets` of the row at `spot` in place, returning whether the fast
    /// in-place update succeeded.
    ///
    /// # Errors
    /// Returns an error if `NOT NULL` is violated or `spot` is out of bounds.
    fn put_row(
        &mut self,
        spot: Spot,
        targets: &[usize],
        values: &[Value],
        row: &Chunk,
    ) -> Result<bool>;

    /// Writes replacement `rows` over the ascending row `numbers` in place, returning whether all
    /// rows could be updated in place.
    ///
    /// # Errors
    /// Returns an error if row counts mismatch, a number is out of bounds, or `NOT NULL` fails.
    fn put_rows(&mut self, numbers: &[u64], rows: &[Chunk]) -> Result<bool>;

    /// Marks the ascending row `numbers` as deleted beside a persisted file without rewriting kept
    /// rows.
    ///
    /// # Errors
    /// Returns an error if [`RowStorage::takes_rows`] is false or a row number is out of bounds.
    fn take_rows(&mut self, numbers: &[u64]) -> Result<()>;

    /// Removes the ascending row `numbers` regardless of backing storage, updating key guards and
    /// point caches.
    ///
    /// # Errors
    /// Returns an error if a row number is out of bounds or not strictly increasing.
    fn remove_rows(&mut self, numbers: &[u64], workers: usize) -> Result<()>;

    /// Patches the ascending row `numbers` with full replacement `rows` (`targets` being the
    /// changed columns) beside a persisted file.
    ///
    /// # Errors
    /// Returns an error if [`RowStorage::takes_rows`] is false, a number is out of bounds, or
    /// `NOT NULL` is violated.
    fn patch_rows(&mut self, numbers: &[u64], targets: &[usize], rows: &[Chunk]) -> Result<()>;

    /// Replaces all rows of the table with `chunks`, validating constraints and advancing the row
    /// frame.
    ///
    /// # Errors
    /// Returns an error if any chunk violates `NOT NULL` or uniqueness constraints.
    fn replace_all(&mut self, chunks: Vec<Chunk>, workers: usize) -> Result<()>;

    /// Replaces all rows with `chunks` in the same order while preserving the current row frame.
    ///
    /// # Errors
    /// Returns an error if `chunks` has fewer rows than the table or violates a constraint.
    fn update_all(&mut self, chunks: Vec<Chunk>, workers: usize) -> Result<()>;

    /// Temporarily swaps `chunks` in as the table's rows and returns the previous [`RowAccess`] handle
    /// (used for `RETURNING` and `CHECK` evaluation).
    ///
    /// # Errors
    /// Returns an error if any chunk does not match the table schema.
    fn stand_in(&mut self, chunks: Vec<Chunk>, workers: usize) -> Result<Box<dyn RowAccess>>;

    /// Restores the [`RowAccess`] handle previously returned by [`Self::stand_in`].
    fn put_back(&mut self, rows: Box<dyn RowAccess>) -> Result<()>;

    /// Replaces an empty mutable table with its newly committed persisted snapshot.
    ///
    /// # Errors
    /// Returns an error if rows are already present or the persisted schema differs.
    fn commit_snapshot(&mut self, reader: Arc<dyn ColumnarSnapshot>) -> Result<()>;

    /// Rebinds this table to a committed persisted snapshot holding the same schema and row count.
    ///
    /// # Errors
    /// Returns an error if the persisted schema or row count differs.
    fn rebind_snapshot(&mut self, reader: Arc<dyn ColumnarSnapshot>) -> Result<()>;

    /// Refuses rows in `chunks` whose key exists in `self` (committed) and did not exist in
    /// `before` (transaction snapshot).
    ///
    /// # Errors
    /// Returns a duplicate-key constraint error, or an error if scanning rows fails.
    fn refuse_keys_since(&mut self, before: &dyn RowStorage, chunks: &[Chunk]) -> Result<()>;

    /// Consolidates split uniqueness key runs and point-lookup delta entries once snapshots drop.
    fn settle_keys(&mut self);

    /// Drops cached uniqueness key sets so they are rebuilt lazily on the next write.
    fn reset_seen(&mut self);

    /// Materializes a persisted table's rows into memory (for `ALTER TABLE` renames/rewrites).
    ///
    /// # Errors
    /// Returns an error if reading persisted chunks or rebuilding in-memory rows fails.
    fn materialize_if_persisted(&mut self, workers: usize) -> Result<()>;

    /// Updates [`RowStorage::drift`] after a checkpoint.
    fn set_drift(&mut self, drift: usize);

    /// Adopts `frame` as the row-numbering frame for a rebased table preserving row positions.
    fn renumber_as(&mut self, frame: u64);

    /// Sets the revision number so catalog metadata and storage remain in lockstep.
    fn set_revision(&mut self, revision: u64);

    /// Renames the unqualified table name.
    fn set_name(&mut self, table: String);

    /// Updates the declared clustering order.
    fn set_clustering(&mut self, clustering: Option<Clustering>);

    /// Replaces the column schema metadata.
    fn set_columns(&mut self, columns: Vec<Field>);

    /// Synchronizes guard and non-unique index definitions, clearing cached key sets and points.
    fn sync_indexes(&mut self, guards: Vec<KeySpec>, non_unique_indexes: Vec<Vec<usize>>);

    /// Updates columns, guards, and non-unique indexes, marking primary key columns `NOT NULL` and
    /// validating existing rows against every guard.
    ///
    /// # Errors
    /// Returns an error if a key column is out of bounds or existing rows violate any guard.
    fn set_guards(
        &mut self,
        columns: Vec<Field>,
        guards: Vec<KeySpec>,
        non_unique_indexes: Vec<Vec<usize>>,
    ) -> Result<()>;

    /// Sets `revision`, advances key placing, and drops cached point lookups.
    fn touch(&mut self, revision: u64);

    /// Sets `revision` while keeping the current key placing and point lookups.
    fn touch_rows(&mut self, revision: u64);
}

/// Execution facts used when publishing a buffered write.
#[derive(Debug, Clone, Copy)]
pub struct WriteContext<'a> {
    /// Total reported by successful calls to [`TableWriter::append`].
    pub rows: u64,
    /// Maximum worker count available to this statement.
    pub max_threads: usize,
    /// Statement cancellation and deadline, still active while flushing data.
    pub cancel: &'a brew_common::Cancel,
}

/// The effects of a completed write, including any requested output details.
#[derive(Debug, Default, PartialEq)]
pub struct WriteResult {
    pub rows: u64,
    pub output: Option<WriteOutput>,
}

/// Optional details requested by the caller. An empty list retains the requested result shape.
#[derive(Debug, PartialEq)]
pub enum WriteOutput {
    /// The names of the files published by this writer, in output order.
    Files(Vec<String>),
    /// Per-file statistics and partition values.
    Stats(Vec<WrittenFile>),
}

/// One published file with its encoder statistics and optional partition keys.
#[derive(Debug, PartialEq)]
pub struct WrittenFile {
    pub path: String,
    pub stats: crate::format::WrittenFileStats,
    pub partition: Option<Vec<(String, Value)>>,
}

/// Scheduling requirements for one statement's write workers.
#[derive(Debug, Clone, Copy, Default)]
pub struct WriteCapabilities {
    /// Workers may receive independent parts of the input concurrently.
    pub parallel: bool,
    /// Preserve source partition boundaries when packing small batches.
    pub keeps_morsels: bool,
    /// Preferred number of rows in a source partition, or zero for no preference.
    pub gather_rows: usize,
}

/// Private input owned by one worker until it joins the statement.
pub trait LocalTableWriter: Debug + Send {
    /// Start a source partition. Ordered writers may ignore the boundary.
    ///
    /// # Errors
    /// Returns any error flushing the previous partition.
    fn start_morsel(&mut self, _index: u64) -> Result<()> {
        Ok(())
    }
    /// Accept one complete batch into private state.
    ///
    /// # Errors
    /// Returns validation, memory or storage failures.
    fn push(&mut self, chunk: Chunk) -> Result<()>;
    /// Join this worker's state without publishing its rows.
    ///
    /// # Errors
    /// Returns any error flushing or merging private state.
    fn finish(self: Box<Self>) -> Result<()>;
}

/// The input side of a write. Only the statement owner may publish it.
pub trait WriteWorkers: Debug + Send + Sync {
    /// Scheduling requirements, fixed for the lifetime of this write.
    fn capabilities(&self) -> WriteCapabilities {
        WriteCapabilities::default()
    }
    /// Create one independent worker.
    fn local(self: Arc<Self>) -> Box<dyn LocalTableWriter>;
}

/// Transactional write handle for inserting, deleting, or updating rows in a [`TableStorage`].
pub trait TableWriter: Debug + Send {
    /// Optional worker factory for this write. A caller uses either worker
    /// input or serial append, then publishes through the same finish call.
    fn workers(&self) -> Option<Arc<dyn WriteWorkers>> {
        None
    }

    /// Appends a batch of rows and returns the number of rows written.
    ///
    /// # Errors
    /// Returns an error if schema validation, constraint checks, or storage writes fail.
    fn append(&mut self, chunk: &Chunk) -> Result<u64>;

    /// Transfer an input batch to a writer that may retain it until publication.
    /// Writers that encode immediately can use the borrowed implementation.
    ///
    /// # Errors
    /// Returns the same errors as [`Self::append`].
    fn append_owned(&mut self, chunk: Chunk) -> Result<u64> {
        self.append(&chunk)
    }

    /// Marks the given row identifiers as deleted and returns the number of rows deleted.
    ///
    /// # Errors
    /// Returns an error if deletion fails or is unsupported.
    fn delete_rows(&mut self, row_ids: &[u64]) -> Result<u64>;

    /// Updates the given row identifiers with replacement values and returns the updated row count.
    ///
    /// # Errors
    /// Returns an error if update fails or is unsupported.
    fn update_rows(&mut self, row_ids: &[u64], chunk: &Chunk) -> Result<u64>;

    /// Finalizes buffered writes for transaction commit.
    ///
    /// # Errors
    /// Returns an error if flushing or durability checks fail.
    fn finish(self: Box<Self>) -> Result<()>;

    /// Publishes the write and reports its effects. Existing writers commit via
    /// [`Self::finish`] and return the accumulated append count. Writers producing
    /// additional details can override this entry point.
    ///
    /// # Errors
    /// If publishing fails, the writer must clean up any pending output before returning.
    fn finish_with_result(self: Box<Self>, context: &WriteContext<'_>) -> Result<WriteResult> {
        self.finish()?;
        Ok(WriteResult { rows: context.rows, output: None })
    }

    /// Aborts uncommitted writes made through this writer.
    ///
    /// # Errors
    /// Returns an error if rollback cleanup fails.
    fn abort(self: Box<Self>) -> Result<()>;
}

/// Unified table storage contract replacing concrete `enum Rows` branching in `brew-catalog`.
pub trait TableStorage: Debug + Send + Sync {
    /// Upcasts to [`Any`] for backend-specific downcasting.
    fn as_any(&self) -> &dyn Any;

    /// Mutably upcasts to [`Any`] for backend-specific in-place downcasting (e.g., COW mutation
    /// via `Arc::get_mut`).
    fn as_any_mut(&mut self) -> &mut dyn Any;

    /// Storage backend name (for example `"memory"` or `"cask"`).
    fn backend_name(&self) -> &'static str;

    /// Owning catalog (database) name, if attached to a catalog.
    fn catalog_name(&self) -> &str {
        ""
    }

    /// Owning schema name, if attached to a catalog.
    fn schema_name(&self) -> &str {
        ""
    }

    /// Unqualified table name, if attached to a catalog.
    fn table_name(&self) -> &str {
        ""
    }

    /// Column schema owned by this table storage.
    fn schema(&self) -> &[Field];

    /// Case-insensitive column index lookup by column name.
    fn column_index(&self, name: &str) -> Option<usize> {
        self.schema().iter().position(|field| field.name.eq_ignore_ascii_case(name))
    }

    /// Monotonic revision number incremented on committed mutations.
    fn revision(&self) -> u64;

    /// Read-only statistics and synopses available to the optimizer and physical planner.
    fn statistics(&self) -> &dyn TableStatistics;

    /// Pushdown and ordering capabilities supported during scans.
    fn capabilities(&self) -> ScanCapabilities;

    /// Classify a comparison without opening a scanner. Legacy pruning is always advisory.
    fn filter_pushdown(
        &self,
        _test: &brew_common::bounds::Test,
    ) -> crate::table_scanner::FilterPushdown {
        if self.capabilities().filter_pushdown {
            crate::table_scanner::FilterPushdown::Inexact
        } else {
            crate::table_scanner::FilterPushdown::Unsupported
        }
    }

    /// Creates a scan [`TableScanner`] for the given transaction snapshot and scan request.
    ///
    /// # Errors
    /// Returns an error if column projection or filter pushdown cannot be bound.
    fn create_scanner(
        &self,
        txn: &TxnContext,
        request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>>;

    /// Opens a transactional writer for mutating rows. Read-only relations reject writes by default.
    ///
    /// # Errors
    /// Returns an error if the table or transaction is read-only.
    fn create_writer(&self, _txn: &TxnContext) -> Result<Box<dyn TableWriter>> {
        Err(brew_common::Error::transaction("cannot write to a read-only table"))
    }

    /// Whether to open the writer before scheduling input to obtain its
    /// worker factory. Otherwise it opens lazily on the first accepted row.
    /// Deferred writes always use the serial append interface.
    fn supports_parallel_write(&self) -> bool {
        false
    }

    /// Expanded paths for serializing a bound scan without repeating discovery.
    fn input_paths(&self) -> Option<&[String]> {
        None
    }

    /// Optional partition scheduling and late materialization.
    fn file_access(&self) -> Option<&dyn crate::table_scanner::FileAccess> {
        None
    }

    /// Optional random-access row lookup capability for late materialization.
    fn row_lookup(&self) -> Option<Arc<dyn RowLookup>> {
        None
    }

    /// Optional metadata-only exact aggregation capability.
    fn exact_aggregate(&self) -> Option<Arc<dyn ExactAggregate>> {
        None
    }

    /// Optional key-to-RID relation lookup capability for link joins.
    fn key_relation(&self, _name: &str) -> Option<Arc<dyn KeyRelation>> {
        None
    }

    /// Optional keyed point, range, prefix, and spot lookup capability.
    fn point_lookup(&self) -> Option<&dyn PointLookup> {
        None
    }

    /// Optional access by chunk or row ordinal for late materialization and summaries.
    fn row_access(&self) -> Option<&dyn RowAccess> {
        self.row_storage().map(RowStorage::rows)
    }

    /// Optional columnar [`RowStorage`] capability for vectorized scan/fetch fast paths.
    fn row_storage(&self) -> Option<&dyn RowStorage> {
        None
    }

    /// Optional mutable columnar [`RowStorageMut`] capability for in-place and copy-on-write row
    /// mutations.
    fn row_storage_mut(&mut self) -> Option<&mut dyn RowStorageMut> {
        None
    }

    /// Clones this storage handle into a fresh owned [`Arc<dyn TableStorage>`] for copy-on-write
    /// snapshot isolation without naming concrete storage types.
    fn clone_storage(&self) -> Option<Arc<dyn TableStorage>> {
        None
    }
}

/// Read-only table and virtual system-table lookup contract implemented by the coordinating
/// engine and shared across binding and execution backends.
pub trait TableResolver<'a>: Debug + Send + Sync {
    /// Resolves a three-part table identifier `(catalog, schema, table)` to its [`TableStorage`].
    ///
    /// # Errors
    /// Returns a catalog error if the database, schema, or table does not exist.
    fn resolve_table(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
    ) -> Result<&'a dyn TableStorage>;

    /// Borrow the column access capability for a table resolved in this view.
    /// Statement resolvers may reuse this borrow across statistics, scans and Fetch.
    fn row_access(&self, table: &'a dyn TableStorage) -> Option<&'a dyn RowAccess> {
        table.row_access()
    }

    /// Snapshot shared by scanners opened through this resolver. Standalone resolvers
    /// without a transaction keep the detached, read-only context.
    fn scan_context(&self) -> TxnContext {
        TxnContext::read_only(TxnId(0), 0)
    }

    /// Optional [`SystemTableProvider`] serving catalog-backed virtual metadata tables.
    fn system_tables(&self) -> Option<&dyn SystemTableProvider> {
        None
    }

    /// Clones a shared handle for recursive CTE rounds executed after query construction.
    fn share(&self) -> Arc<dyn TableResolver<'a> + 'a>;
}

/// One opened database storage container (memory or persisted Cask file).
pub trait AttachedStorage: Debug + Send + Sync {
    /// Storage engine name.
    fn engine_name(&self) -> &'static str;

    /// Backing location of this storage container.
    fn location(&self) -> &Location;

    /// Whether this storage container was opened read-only.
    fn is_read_only(&self) -> bool;

    /// Creates a new stored table backing inside this database.
    ///
    /// # Errors
    /// Returns an error if the storage is read-only or creation fails.
    fn create_table(
        &self,
        txn: &TxnContext,
        schema_name: &str,
        table_name: &str,
        columns: &[Field],
    ) -> Result<Arc<dyn TableStorage>>;

    /// Drops a stored table backing from this database.
    ///
    /// # Errors
    /// Returns an error if the storage is read-only or deletion fails.
    fn drop_table(&self, txn: &TxnContext, schema_name: &str, table_name: &str) -> Result<()>;

    /// Flushes WAL state and compacts storage into a durable checkpoint.
    ///
    /// # Errors
    /// Returns an error if checkpointing fails.
    fn checkpoint(&self) -> Result<()>;
}

/// Pluggable storage engine factory (for example Memory, Cask columnar, or future formats).
pub trait StorageEngine: Debug + Send + Sync {
    /// Canonical engine identifier (for example `"memory"` or `"cask"`).
    fn name(&self) -> &'static str;

    /// Opens or initializes an [`AttachedStorage`] instance.
    ///
    /// # Errors
    /// Returns an error if the database file or location cannot be opened.
    fn open(&self, options: &StorageOptions) -> Result<Arc<dyn AttachedStorage>>;
}

/// Transaction coordinator contract managing snapshots, commit ordering, and rollbacks.
pub trait TxnManager: Debug + Send + Sync {
    /// Starts a new transaction snapshot.
    ///
    /// # Errors
    /// Returns an error if transaction state cannot be initialized.
    fn begin(&self, read_only: bool) -> Result<TxnContext>;

    /// Commits a transaction.
    ///
    /// # Errors
    /// Returns a serialization or I/O error if commit fails.
    fn commit(&self, txn: TxnContext) -> Result<()>;

    /// Aborts a transaction and discards uncommitted changes.
    ///
    /// # Errors
    /// Returns an error if rollback cleanup fails.
    fn rollback(&self, txn: TxnContext) -> Result<()>;
}
