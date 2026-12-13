//! TableScanner and TableStatistics contracts shared across storage, formats, planning, and execution.
//!
//! Living at rank 2 inside `brew-storage` guarantees that `brew-pipeline`, `brew-functions`,
//! `brew-storage-cask`, `brew-formats`, `brew-catalog`, `brew-logical-planner`,
//! `brew-physical-planner`, and both execution backends all speak the exact same scan and
//! statistics abstractions without circular dependencies.

use std::fmt::Debug;
use std::sync::Arc;

use brew_common::bounds::{Frequencies, Test, Zones};
use brew_common::{ColumnFacts, Field, Result, Stat, Value};
use brew_vector::Chunk;

/// Statistics summary for a single column.
#[derive(Debug, Clone, Default)]
pub struct ColumnStatistics {
    /// Number of null values, if known.
    pub null_count: Option<Stat<u64>>,
    /// Distinct value count, if known.
    pub distinct_count: Option<Stat<u64>>,
    /// Minimum value, if known.
    pub min: Option<Value>,
    /// Maximum value, if known.
    pub max: Option<Value>,
    /// Whether the column is certified ascending.
    pub is_sorted_asc: bool,
}

/// Read-only statistics interface exposed by stored tables and external data sources.
pub trait TableStatistics: Debug + Send + Sync {
    /// Total row count of the table or data source, if known.
    fn row_count(&self) -> Option<Stat<u64>> {
        None
    }

    /// Column-level statistics by column name, if known.
    fn column_statistics(&self, _column: &str) -> Option<ColumnStatistics> {
        None
    }

    /// Optional per-part zone maps for range pruning.
    fn zones(&self) -> Option<Arc<dyn Zones>> {
        None
    }

    /// Optional frequency synopses for equality selectivity and top-value shortcuts.
    fn frequencies(&self) -> Option<Arc<dyn Frequencies>> {
        None
    }

    /// Optional whole-table column facts snapshot.
    fn column_facts(&self) -> Option<Arc<ColumnFacts>> {
        None
    }

    /// Named per-column distinct counts when whole-table [`Self::column_facts`] are unavailable.
    fn distincts(&self) -> Vec<(String, Stat<u64>)> {
        Vec::new()
    }

    /// Names of columns known to be stored in ascending order.
    fn ascending(&self) -> Vec<String> {
        Vec::new()
    }

    /// Average encoded byte width per variable-width column, when known.
    fn widths(&self) -> Vec<(String, u64)> {
        Vec::new()
    }
}

/// Capabilities declared by a [`TableScanner`] or [`crate::engine::TableStorage`] for scan pushdown negotiation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ScanCapabilities {
    /// Supports reading only the requested column indices.
    pub projection_pushdown: bool,
    /// Supports pruning or evaluating pushed filter expressions during scanning.
    pub filter_pushdown: bool,
    /// Supports early termination at a row limit.
    pub limit_pushdown: bool,
    /// Supports late materialization via row-id emission and random lookup.
    pub late_materialization: bool,
    /// Supports emitting stable row identifiers alongside payload columns.
    pub emits_row_ids: bool,
    /// Can preserve natural storage order when requested.
    pub preserves_order: bool,
}

/// A source's guarantee for one comparison on an original schema column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilterPushdown {
    /// Do not send the comparison to this source.
    Unsupported,
    /// The source may prune rows. SQL must still evaluate the comparison.
    Inexact,
    /// The source applies SQL comparison and null semantics before projection and limit.
    Exact,
}

/// Logical scan parameters negotiated with a storage backend or table function.
#[derive(Debug, Clone, Default)]
pub struct ScanRequest {
    /// Emit row counts without payload columns. An older scanner may still return its full schema.
    pub count_only: bool,
    /// Original column positions in output order. Empty means all columns unless count_only is set.
    pub columns: Vec<usize>,
    /// Storage-level range/equality predicate tests pushed down into the scan for pruning.
    pub filters: Vec<Test>,
    /// Optional row limit hint.
    pub limit: Option<u64>,
    /// Whether the scan must emit row identifiers for late materialization or DML.
    pub emit_row_ids: bool,
    /// Whether natural order must be preserved.
    pub preserve_order: bool,
}

/// Execution-time hints supplied once during [`TableScanner::prepare`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScanHints {
    /// Maximum worker threads the scheduler may assign to this scan.
    pub max_threads: usize,
    /// Target rows per morsel requested by downstream sinks (0 means no preference).
    pub target_morsel_rows: usize,
    /// Relative work weight of the downstream pipeline per row.
    pub pipeline_weight: usize,
}

impl Default for ScanHints {
    fn default() -> Self {
        Self { max_threads: 1, target_morsel_rows: 0, pipeline_weight: 1 }
    }
}

/// Immutable parallel work plan returned by [`TableScanner::prepare`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MorselPlan {
    /// Known number of morsels, if finite and countable up front.
    pub morsel_count: Option<usize>,
    /// Estimated row count after pruning, if known.
    pub estimated_rows: Option<u64>,
    /// Recommended concurrency bounded by both source work and [`ScanHints::max_threads`].
    pub max_threads: usize,
}

/// Progress outcome of pulling one chunk from a [`LocalScanCursor`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanStatus {
    /// A chunk was produced (it may be empty if filtered out); continue polling.
    HaveMore,
    /// This worker cursor has no more morsels to read.
    Finished,
    /// Waiting on asynchronous I/O or external backpressure before resuming.
    Blocked,
}

/// Per-worker mutable scan cursor owned exclusively by one execution thread.
pub trait LocalScanCursor: Debug + Send {
    /// Fills `out` with the next chunk of rows from the source.
    ///
    /// # Errors
    /// Returns an error if reading, decoding, or evaluating pushed filters fails.
    fn next_chunk(&mut self, out: &mut Chunk) -> Result<ScanStatus>;
}

/// Shared scan state for one invocation. Each worker owns its own local cursor.
pub trait TableScanner: Debug + Send + Sync {
    /// Diagnostic name of the source (for example `"cask_scan"` or `"parquet_scan"`).
    fn name(&self) -> &'static str;

    /// Output schema produced by this scan.
    fn schema(&self) -> &[Field];

    /// Pushdown and ordering capabilities supported by this source.
    fn capabilities(&self) -> ScanCapabilities {
        ScanCapabilities::default()
    }

    /// Explicit one-time preparation phase (zone-map pruning, morsel partitioning, metadata setup).
    ///
    /// Keeping preparation explicit prevents side effects inside thread-count queries.
    ///
    /// # Errors
    /// Returns an error if preparation or metadata pruning fails.
    fn prepare(&self, hints: &ScanHints) -> Result<MorselPlan>;

    /// Creates thread-local scan state for one worker thread.
    ///
    /// # Errors
    /// Returns an error if worker cursor initialization fails.
    fn init_local(&self) -> Result<Box<dyn LocalScanCursor>>;
}

/// Partitioned files allow the scheduler to claim work and to gather late columns
/// without knowing the format or the concrete storage implementation.
pub trait FileAccess: Debug + Send + Sync {
    /// Resolved options in plan order, including any schema inferred during binding.
    fn settings(&self) -> &[(&'static str, Value)];

    /// A single file whose physical ordinals are stable can support a late lookup.
    fn with_row_number(&self) -> Option<Arc<dyn crate::engine::TableStorage>>;

    /// # Errors
    /// Reports a changed file or a projection that cannot be satisfied.
    fn open_rows(&self, wanted: &[Field]) -> Result<Box<dyn FileRows>>;

    /// # Errors
    /// Reports invalid projections and inaccessible files.
    fn partitions(
        &self,
        request: &ScanRequest,
        counters: Option<Arc<brew_common::metrics::Counters>>,
    ) -> Result<Box<dyn PartitionScanner>>;
}

/// A projected reader opened by one late materialization worker.
pub trait FileRows: Debug + Send {
    /// # Errors
    /// Reports invalid row numbers and decoding errors.
    fn rows_at(&mut self, rows: &[u64]) -> Result<Chunk>;
    fn bytes_read(&self) -> u64;
}

/// The executor owns scheduling and runtime filters. The scanner owns partition state.
pub trait PartitionScanner: TableScanner {
    fn partition(&self) -> Option<(u64, u64)>;
    fn partitions(&self, threads: usize) -> Option<usize>;
    fn gather(&self, rows: usize);
    /// # Errors
    /// Reports any failure opening or decoding a partition.
    fn read_partition(&self, index: u64, out: &mut Chunk) -> Result<ScanStatus>;
    fn skipped_groups(&self) -> usize;
}
