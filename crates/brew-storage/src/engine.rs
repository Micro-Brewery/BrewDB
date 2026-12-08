//! Storage engine, table storage, write path, and optional fast-path capability contracts.
//!
//! Upper layers (`brew-catalog`, `brew-plan`, `brew-exec`, `brew-qc`) interact exclusively with
//! these traits rather than concrete memory or native file structures. High-performance native
//! paths (late materialization row lookup, certified metadata aggregation, foreign-key RID link
//! joins) are exposed as optional capability traits so zero performance is lost behind the seam.

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::Arc;

use brew_common::{Field, Result, Value};
use crate::datasource::{DataSource, ScanCapabilities, ScanRequest, TableStatistics};
use brew_io::vfs::{Location, SequentialWriter};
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

/// Transactional write handle for inserting, deleting, or updating rows in a [`TableStorage`].
pub trait TableWriter: Debug + Send {
    /// Appends a batch of rows and returns the number of rows written.
    ///
    /// # Errors
    /// Returns an error if schema validation, constraint checks, or storage writes fail.
    fn append(&mut self, chunk: &Chunk) -> Result<u64>;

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

    /// Aborts uncommitted writes made through this writer.
    ///
    /// # Errors
    /// Returns an error if rollback cleanup fails.
    fn abort(self: Box<Self>) -> Result<()>;
}

/// Unified table storage contract replacing concrete `enum Rows` branching in `brew-catalog`.
pub trait TableStorage: Debug + Send + Sync {
    /// Storage backend name (for example `"memory"` or `"native"`).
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

    /// Optional direct access to backing [`crate::rows::Rows`] storage for zero-overhead scans,
    /// zone-map pruning, link joins, and certified aggregates.
    fn rows(&self) -> Option<&crate::rows::Rows> {
        None
    }

    /// Monotonic revision number incremented on committed mutations.
    fn revision(&self) -> u64;

    /// Read-only statistics and synopses available to the optimizer and physical planner.
    fn statistics(&self) -> &dyn TableStatistics;

    /// Pushdown and ordering capabilities supported during scans.
    fn capabilities(&self) -> ScanCapabilities;

    /// Creates a scan [`DataSource`] for the given transaction snapshot and scan request.
    ///
    /// # Errors
    /// Returns an error if column projection or filter pushdown cannot be bound.
    fn create_scan(&self, txn: &TxnContext, request: &ScanRequest) -> Result<Arc<dyn DataSource>>;

    /// Opens a transactional writer for mutating rows.
    ///
    /// # Errors
    /// Returns an error if the table or transaction is read-only.
    fn create_writer(&self, txn: &TxnContext) -> Result<Box<dyn TableWriter>>;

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
}

/// One opened database storage container (memory or persisted native file).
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

/// Pluggable storage engine factory (for example Memory, Native columnar, or future formats).
pub trait StorageEngine: Debug + Send + Sync {
    /// Canonical engine identifier (for example `"memory"` or `"native"`).
    fn name(&self) -> &'static str;

    /// Opens or initializes an [`AttachedStorage`] instance.
    ///
    /// # Errors
    /// Returns an error if the database file or location cannot be opened.
    fn open(&self, options: &StorageOptions) -> Result<Arc<dyn AttachedStorage>>;
}

/// Streaming writer used by `COPY TO` export formats (Parquet, CSV, JSON, Arrow).
pub trait CopyWriter: Debug + Send {
    /// Encodes and writes one chunk of rows to the underlying output stream.
    ///
    /// # Errors
    /// Returns an error if serialization or I/O fails.
    fn write_chunk(&mut self, chunk: &Chunk) -> Result<()>;

    /// Finalizes footers/trailers and commits the output stream, returning total rows written.
    ///
    /// # Errors
    /// Returns an error if finalization or flush fails.
    fn finish(self: Box<Self>) -> Result<u64>;
}

/// Pluggable export format contract for `COPY ... TO`.
pub trait CopyFormat: Debug + Send + Sync {
    /// Format identifier (for example `"parquet"` or `"csv"`).
    fn name(&self) -> &'static str;

    /// Creates a [`CopyWriter`] writing into `writer` with format-specific options.
    ///
    /// # Errors
    /// Returns an error if options or schema types are unsupported by this format.
    fn create_writer(
        &self,
        schema: &[Field],
        writer: Box<dyn SequentialWriter>,
        options: &BTreeMap<String, Value>,
    ) -> Result<Box<dyn CopyWriter>>;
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
