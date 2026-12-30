//! Read-only [`TableReadView`], [`ReadView`], [`ViewLag`], and [`Visibility`] contracts.
//!
//! Aligned with Cellar's Cayenne-based read path (`docs/zh/design/metastore-txn.md` §6
//! and `docs/zh/design/query-engine.md` §4.3):
//! - Freshness `S` (default 1 s, linearizable `0`), Head confirmation timeout `G` (10 s),
//!   and retention window `T` (1 h) are measured from when the confirming `GET head`
//!   was **issued** (`confirmed_at`), never from response arrival.
//! - Effective safe read window is `T - max(S, G)` (Protocol Invariant I7); queries
//!   crossing the deadline fail deterministically with [`crate::ErrorKind::QueryExpired`].
//! - Multi-table [`ReadView`] holds independent per-table confirmed snapshots and
//!   explicitly does **not** promise cross-table atomic snapshot isolation.

use std::collections::BTreeMap;
use std::fmt;
use std::time::{Duration, Instant};

use crate::error::BrewError;
use crate::id::{CommitNumber, SequenceNumber, TableId};

/// Default replica view freshness lag `S` (1 second).
pub const DEFAULT_VIEW_LAG: Duration = Duration::from_secs(1);

/// Default Head confirmation timeout `G` (10 seconds).
pub const DEFAULT_HEAD_CONFIRM_TIMEOUT: Duration = Duration::from_secs(10);

/// Default retired-object retention window `T` (1 hour).
pub const DEFAULT_RETENTION_WINDOW: Duration = Duration::from_secs(3600);

/// Replica read freshness configuration (`S`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ViewLag {
    /// Bounded-staleness read accepting a Head confirmed within `Duration` (`S > 0`).
    Bounded(Duration),
    /// Strictly linearizable read (`S = 0`), mandatory for write-statement read paths.
    Linearizable,
}

impl ViewLag {
    /// Returns the freshness bound as a `Duration` (`Duration::ZERO` for linearizable).
    #[inline]
    pub const fn as_duration(self) -> Duration {
        match self {
            Self::Bounded(d) => d,
            Self::Linearizable => Duration::ZERO,
        }
    }

    /// Returns `true` if strictly linearizable (`S == 0`).
    #[inline]
    pub const fn is_linearizable(self) -> bool {
        match self {
            Self::Linearizable => true,
            Self::Bounded(d) => d.is_zero(),
        }
    }
}

impl Default for ViewLag {
    fn default() -> Self {
        Self::Bounded(DEFAULT_VIEW_LAG)
    }
}

/// Deletion vector visibility semantics relative to a row's logical `seq`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DeleteKind {
    /// Key-based deletion vector: hides versions strictly older than `delete_seq` (`row_seq < delete_seq`, Invariant I9).
    Key,
    /// Position-based deletion vector: hides the targeted physical row at `row_seq <= delete_seq`.
    Position,
}

/// Read-only visibility predicate shared across storage scanners and catalog readers.
pub trait Visibility: Send + Sync + fmt::Debug {
    /// High-water sequence number visible in this view.
    fn seq_high_water(&self) -> SequenceNumber;

    /// Returns `true` if a change carrying `seq` is visible in this view.
    #[inline]
    fn is_seq_visible(&self, seq: SequenceNumber) -> bool {
        seq <= self.seq_high_water()
    }

    /// Determines whether a row written at `row_seq` is visible given an optional
    /// deletion vector entry `(delete_seq, kind)`.
    #[inline]
    fn is_row_visible(
        &self,
        row_seq: SequenceNumber,
        deleted_at: Option<(SequenceNumber, DeleteKind)>,
    ) -> bool {
        if !self.is_seq_visible(row_seq) {
            return false;
        }
        let Some((del_seq, kind)) = deleted_at else {
            return true;
        };
        if !self.is_seq_visible(del_seq) {
            // Deletion occurred after this snapshot's high-water mark.
            return true;
        }
        match kind {
            DeleteKind::Key => !(row_seq < del_seq),
            DeleteKind::Position => !(row_seq <= del_seq),
        }
    }

    /// Batch visibility check writing results into `out_visible` (panics if lengths differ).
    fn filter_visible_seqs(&self, seqs: &[SequenceNumber], out_visible: &mut [bool]) {
        assert_eq!(
            seqs.len(),
            out_visible.len(),
            "seqs and out_visible must have identical lengths"
        );
        let hw = self.seq_high_water();
        for (slot, &seq) in out_visible.iter_mut().zip(seqs.iter()) {
            *slot = seq <= hw;
        }
    }
}

/// Confirmed per-table read snapshot boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableReadView {
    pub table_id: TableId,
    pub commit: CommitNumber,
    pub seq_high_water: SequenceNumber,
    pub view_lag: ViewLag,
    /// Monotonic instant when the confirming `GET head` request was **issued**.
    pub confirmed_at: Instant,
    /// Head confirmation timeout `G` (default 10 s).
    pub head_confirm_timeout: Duration,
    /// Retired-data retention window `T` (default 1 h).
    pub retention_window: Duration,
}

impl TableReadView {
    /// Creates a table read view using default `G = 10 s` and `T = 1 h`.
    pub fn new(
        table_id: TableId,
        commit: CommitNumber,
        seq_high_water: SequenceNumber,
        view_lag: ViewLag,
        confirmed_at: Instant,
    ) -> Self {
        Self {
            table_id,
            commit,
            seq_high_water,
            view_lag,
            confirmed_at,
            head_confirm_timeout: DEFAULT_HEAD_CONFIRM_TIMEOUT,
            retention_window: DEFAULT_RETENTION_WINDOW,
        }
    }

    /// Overrides the retention window `T` and Head confirmation timeout `G` (useful for tests/config).
    pub fn with_timeouts(
        mut self,
        head_confirm_timeout: Duration,
        retention_window: Duration,
    ) -> Self {
        self.head_confirm_timeout = head_confirm_timeout;
        self.retention_window = retention_window;
        self
    }

    /// Computes the guaranteed safe read window `T - max(S, G)` (Protocol Invariant I7).
    #[inline]
    pub fn effective_retention(&self) -> Duration {
        let guard = self.view_lag.as_duration().max(self.head_confirm_timeout);
        self.retention_window.saturating_sub(guard)
    }

    /// Returns the absolute monotonic deadline after which reads must fail with `QueryExpired`.
    #[inline]
    pub fn deadline(&self) -> Instant {
        self.confirmed_at + self.effective_retention()
    }

    /// Returns `true` if `now` is strictly past the safe read deadline.
    #[inline]
    pub fn is_expired_at(&self, now: Instant) -> bool {
        now > self.deadline()
    }

    /// Validates that this read view has not exceeded its retention deadline at `now`.
    pub fn check_not_expired(&self, now: Instant) -> Result<(), BrewError> {
        if self.is_expired_at(now) {
            let elapsed = now.saturating_duration_since(self.confirmed_at);
            return Err(BrewError::query_expired(
                self.table_id,
                format!(
                    "table {} read view at commit {} expired (elapsed {:?} > effective retention {:?})",
                    self.table_id,
                    self.commit,
                    elapsed,
                    self.effective_retention()
                ),
            ));
        }
        Ok(())
    }
}

impl Visibility for TableReadView {
    #[inline]
    fn seq_high_water(&self) -> SequenceNumber {
        self.seq_high_water
    }
}

/// Per-query collection of independently confirmed per-table read views.
///
/// **Consistency boundary**: Each table is confirmed against its own Head Log.
/// `ReadView` intentionally does **not** guarantee cross-table atomic snapshot isolation.
#[derive(Debug, Clone, Default)]
pub struct ReadView {
    tables: BTreeMap<TableId, TableReadView>,
}

impl ReadView {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers or replaces the confirmed read view for a table.
    pub fn insert(&mut self, view: TableReadView) -> Option<TableReadView> {
        self.tables.insert(view.table_id, view)
    }

    #[inline]
    pub fn get(&self, table_id: TableId) -> Option<&TableReadView> {
        self.tables.get(&table_id)
    }

    #[inline]
    pub fn contains(&self, table_id: TableId) -> bool {
        self.tables.contains_key(&table_id)
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.tables.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.tables.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&TableId, &TableReadView)> {
        self.tables.iter()
    }

    /// Checks every registered table view against `now`, returning `QueryExpired` on the first expired table.
    pub fn check_all_not_expired(&self, now: Instant) -> Result<(), BrewError> {
        for view in self.tables.values() {
            view.check_not_expired(now)?;
        }
        Ok(())
    }
}
