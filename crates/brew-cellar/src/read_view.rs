//! Cellar per-table [`TableReadView`], multi-table [`ReadView`], [`Visibility`],
//! [`DeleteKind`], RAII [`CommitPinGuard`], and injectable [`MonotonicClock`].
//!
//! Aligned with `docs/zh/design/metastore-txn.md` §6, `docs/zh/design/cellar.md` §4.2,
//! and `docs/zh/design/query-engine.md` §4.3:
//! - Valid committed data rows strictly require `row_seq > 0` (`SequenceNumber::is_valid_row_seq`).
//! - Multi-DV overlays prune strictly to `0 < del_seq <= seq_high_water` to find the maximum
//!   effective `del_seq` inside the snapshot (preventing future tombstones from masking earlier deletes).
//! - Both [`DeleteKind::Key`] and [`DeleteKind::Position`] hide every row with
//!   `row_seq <= effective_del_seq` (aligned with `query-engine.md` §4.3; re-inserts draw strictly
//!   higher `row_seq > effective_del_seq`).
//! - [`TableReadView`] keeps all fields private, enforces `T > max(S, G)`, precomputes `deadline`
//!   with `checked_add` (never panicking on overflow), and expires at `now >= deadline`.
//! - [`ReadView`] enforces per-table `pin_once` (no silent snapshot clobbering), caches
//!   `earliest_deadline` for O(1) per-Morsel checks, and holds RAII [`CommitPinGuard`] handles.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use brew_common::{BrewError, CommitNumber, SequenceNumber, TableId};
use brew_txn::ViewLag;

/// Default Head confirmation timeout `G` (10 seconds).
pub const DEFAULT_HEAD_CONFIRM_TIMEOUT: Duration = Duration::from_secs(10);

/// Default retired-object retention window `T` (1 hour).
pub const DEFAULT_RETENTION_WINDOW: Duration = Duration::from_secs(3600);

/// Monotonic timestamp in nanoseconds from an injectable boot-time clock source.
///
/// Using an explicit nanosecond newtype instead of raw `std::time::Instant` lets Linux
/// production bindings use `CLOCK_BOOTTIME` (counting across host suspend) and lets
/// deterministic/Stateright tests inject virtual clocks with exact overflow control.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct MonotonicInstant(u64);

impl MonotonicInstant {
    pub const ZERO: Self = Self(0);
    pub const MAX: Self = Self(u64::MAX);

    #[inline]
    pub const fn from_nanos(nanos: u64) -> Self {
        Self(nanos)
    }

    #[inline]
    pub const fn from_secs(secs: u64) -> Option<Self> {
        match secs.checked_mul(1_000_000_000) {
            Some(ns) => Some(Self(ns)),
            None => None,
        }
    }

    #[inline]
    pub const fn as_nanos(self) -> u64 {
        self.0
    }

    /// Overflow-checked addition of a [`Duration`]. Returns `None` if the result exceeds `u64::MAX` ns.
    #[inline]
    pub fn checked_add(self, duration: Duration) -> Option<Self> {
        let delta_ns = u64::try_from(duration.as_nanos()).ok()?;
        self.0.checked_add(delta_ns).map(Self)
    }

    /// Saturating elapsed duration since `earlier`.
    #[inline]
    pub const fn saturating_duration_since(self, earlier: Self) -> Duration {
        Duration::from_nanos(self.0.saturating_sub(earlier.0))
    }
}

/// Injectable monotonic clock abstraction (boot-time clock in production, virtual clock in tests).
pub trait MonotonicClock: Send + Sync + fmt::Debug {
    fn now(&self) -> MonotonicInstant;
}

/// Default process monotonic clock anchored to construction time.
#[derive(Debug)]
pub struct SystemMonotonicClock {
    origin: Instant,
}

impl SystemMonotonicClock {
    pub fn new() -> Self {
        Self {
            origin: Instant::now(),
        }
    }
}

impl Default for SystemMonotonicClock {
    fn default() -> Self {
        Self::new()
    }
}

impl MonotonicClock for SystemMonotonicClock {
    fn now(&self) -> MonotonicInstant {
        let elapsed = self.origin.elapsed().as_nanos();
        let clamped = u64::try_from(elapsed).unwrap_or(u64::MAX);
        MonotonicInstant::from_nanos(clamped)
    }
}

/// Deterministic atomic virtual clock for unit tests and protocol simulations.
#[derive(Debug)]
pub struct ManualClock {
    now_ns: AtomicU64,
}

impl ManualClock {
    pub const fn new(initial: MonotonicInstant) -> Self {
        Self {
            now_ns: AtomicU64::new(initial.as_nanos()),
        }
    }

    pub fn set(&self, instant: MonotonicInstant) {
        self.now_ns.store(instant.as_nanos(), Ordering::SeqCst);
    }

    pub fn advance(&self, delta: Duration) -> Result<MonotonicInstant, BrewError> {
        let delta_ns = u64::try_from(delta.as_nanos()).map_err(|_| {
            BrewError::invalid_input(format!("ManualClock advance duration overflow: {delta:?}"))
        })?;
        let prev = self.now_ns.load(Ordering::SeqCst);
        let next = prev
            .checked_add(delta_ns)
            .ok_or_else(|| BrewError::invalid_input("ManualClock timestamp overflow on advance"))?;
        self.now_ns.store(next, Ordering::SeqCst);
        Ok(MonotonicInstant::from_nanos(next))
    }
}

impl MonotonicClock for ManualClock {
    fn now(&self) -> MonotonicInstant {
        MonotonicInstant::from_nanos(self.now_ns.load(Ordering::SeqCst))
    }
}

/// RAII commit-pin guard registered when a [`TableReadView`] is created.
///
/// Dropping the guard invokes its release callback so Cellar / `BufferManager` can
/// release cached retired blocks once no active scan pins an older `commit`.
pub struct CommitPinGuard {
    table_id: TableId,
    commit: CommitNumber,
    on_release: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl CommitPinGuard {
    /// Creates a commit-pin guard with an optional release hook.
    pub fn new(
        table_id: TableId,
        commit: CommitNumber,
        on_release: Option<Arc<dyn Fn() + Send + Sync>>,
    ) -> Self {
        Self {
            table_id,
            commit,
            on_release,
        }
    }

    /// Creates a no-op pin guard (useful for standalone snapshot tests).
    pub fn detached(table_id: TableId, commit: CommitNumber) -> Self {
        Self::new(table_id, commit, None)
    }

    #[inline]
    pub const fn table_id(&self) -> TableId {
        self.table_id
    }

    #[inline]
    pub const fn commit(&self) -> CommitNumber {
        self.commit
    }
}

impl Drop for CommitPinGuard {
    fn drop(&mut self) {
        if let Some(hook) = self.on_release.take() {
            hook();
        }
    }
}

impl fmt::Debug for CommitPinGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CommitPinGuard")
            .field("table_id", &self.table_id)
            .field("commit", &self.commit)
            .finish()
    }
}

/// Deletion vector kind recorded for a row.
///
/// Both [`Self::Key`] and [`Self::Position`] hide every row with `row_seq <= effective_del_seq`
/// (aligned with `docs/zh/design/query-engine.md` §4.3 and `cellar.md` §4.2), where
/// `effective_del_seq` is the maximum applicable delete sequence satisfying
/// `0 < del_seq <= seq_high_water`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DeleteKind {
    /// Key-based deletion vector (e.g. merged `delete_<uuidv7>.arrow` or inline key DV).
    Key,
    /// Position-based deletion vector targeting a specific `(FileSeq, RowIdx)`.
    Position,
}

/// Single deletion vector event associated with a row or key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DeleteEvent {
    pub seq: SequenceNumber,
    pub kind: DeleteKind,
}

impl DeleteEvent {
    #[inline]
    pub const fn key(seq: SequenceNumber) -> Self {
        Self {
            seq,
            kind: DeleteKind::Key,
        }
    }

    #[inline]
    pub const fn position(seq: SequenceNumber) -> Self {
        Self {
            seq,
            kind: DeleteKind::Position,
        }
    }
}

/// File/Part-level fast-path classification avoiding per-row sequence checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RangeVisibility {
    /// Every row in `[min_seq, max_seq]` is valid (`> 0`) and `<= seq_high_water`.
    AllVisible,
    /// No row in `[min_seq, max_seq]` can be visible in this snapshot.
    NoneVisible,
    /// The range straddles the visibility boundary; per-row filtering is required.
    Mixed,
}

/// Visibility overlay decision for current-transaction private write buffers (RYOW)
/// and unresolved cross-table 2PC `Prepare` records.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OverlayDecision {
    /// Row is explicitly visible (e.g. written by the current transaction's private RYOW buffer).
    Visible,
    /// Row is explicitly hidden (e.g. deleted in current transaction's RYOW buffer or part of an unresolved 2PC `Prepare`).
    Hidden,
    /// Overlay does not decide this row; defer to committed snapshot `seq_high_water` + DVs.
    DeferToSnapshot,
}

/// Reserved transaction-overlay visibility hook for RYOW private write buffers and
/// unresolved 2PC `Prepare` masking (`metastore-txn.md` §7, `query-engine.md` §4.3).
pub trait OverlayVisibility: Send + Sync + fmt::Debug {
    fn decide_row(&self, row_seq: SequenceNumber) -> OverlayDecision;
}

/// Zero-overhead concrete watermark predicate for hot-path vectorized scanning.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(transparent)]
pub struct SeqWatermark(SequenceNumber);

impl SeqWatermark {
    /// Constructs a validated watermark (`seq_high_water >= 0`).
    pub fn try_new(seq_high_water: SequenceNumber) -> Result<Self, BrewError> {
        if !seq_high_water.is_valid_high_water() {
            return Err(BrewError::invalid_input(format!(
                "seq_high_water must be >= 0, got {seq_high_water}"
            )));
        }
        Ok(Self(seq_high_water))
    }

    #[inline]
    pub const fn high_water(self) -> SequenceNumber {
        self.0
    }

    /// Returns `true` iff `seq` is a valid positive sequence (`> 0`) visible at or before high water.
    #[inline]
    pub const fn is_valid_seq_visible(self, seq: SequenceNumber) -> bool {
        seq.is_valid_row_seq() && seq.get() <= self.0.get()
    }

    /// File/Part fast-path classification using `[min_seq, max_seq]` footer metadata.
    #[inline]
    pub const fn classify_seq_range(
        self,
        min_seq: SequenceNumber,
        max_seq: SequenceNumber,
    ) -> RangeVisibility {
        if min_seq.get() > max_seq.get() {
            return RangeVisibility::NoneVisible;
        }
        if max_seq.get() <= 0 || min_seq.get() > self.0.get() {
            RangeVisibility::NoneVisible
        } else if min_seq.get() > 0 && max_seq.get() <= self.0.get() {
            RangeVisibility::AllVisible
        } else {
            RangeVisibility::Mixed
        }
    }

    /// Prunes a slice of deletion events strictly to `0 < del_seq <= seq_high_water` and
    /// returns the maximum effective deletion sequence inside this snapshot.
    #[inline]
    pub fn effective_delete_seq(self, delete_events: &[DeleteEvent]) -> Option<SequenceNumber> {
        let hw = self.0.get();
        let mut max_del: Option<i64> = None;
        for ev in delete_events {
            let s = ev.seq.get();
            if s > 0 && s <= hw {
                max_del = Some(match max_del {
                    Some(cur) => cur.max(s),
                    None => s,
                });
            }
        }
        max_del.map(SequenceNumber::new)
    }

    /// Determines whether a row at `row_seq` is visible given all overlapping deletion events.
    ///
    /// - Rejects invalid rows (`row_seq <= 0`) and rows above `seq_high_water`.
    /// - Prunes `delete_events` to `0 < del_seq <= seq_high_water` first so a post-snapshot
    ///   tombstone never masks an earlier in-snapshot delete.
    /// - Hides every row with `row_seq <= effective_del_seq` for both `Key` and `Position` DVs.
    #[inline]
    pub fn is_row_visible(self, row_seq: SequenceNumber, delete_events: &[DeleteEvent]) -> bool {
        if !self.is_valid_seq_visible(row_seq) {
            return false;
        }
        match self.effective_delete_seq(delete_events) {
            Some(del_seq) => row_seq.get() > del_seq.get(),
            None => true,
        }
    }

    /// Evaluates visibility with an optional RYOW / unresolved-2PC overlay before consulting
    /// the committed snapshot watermark and deletion vectors.
    #[inline]
    pub fn is_row_visible_with_overlay(
        self,
        row_seq: SequenceNumber,
        delete_events: &[DeleteEvent],
        overlay: Option<&dyn OverlayVisibility>,
    ) -> bool {
        if let Some(ov) = overlay {
            match ov.decide_row(row_seq) {
                OverlayDecision::Visible => return true,
                OverlayDecision::Hidden => return false,
                OverlayDecision::DeferToSnapshot => {}
            }
        }
        self.is_row_visible(row_seq, delete_events)
    }

    /// Vectorized 64-bit word bitmap filter directly composable with `brew_vector::Selection`.
    ///
    /// Writes 1 bit per row (`bit i` in `out_words[i / 64]` is `1` iff `0 < seqs[i] <= hw`),
    /// zero-clears unused tail bits, and returns the count of visible rows.
    pub fn filter_seqs_into_bitmap(
        self,
        seqs: &[SequenceNumber],
        out_words: &mut [u64],
    ) -> Result<usize, BrewError> {
        let needed_words = seqs.len().div_ceil(64);
        if out_words.len() < needed_words {
            return Err(BrewError::invalid_input(format!(
                "out_words length {} is smaller than required {} words for {} rows",
                out_words.len(),
                needed_words,
                seqs.len()
            )));
        }

        let hw = self.0.get();
        let mut visible_count = 0usize;

        for (word_idx, chunk) in seqs.chunks(64).enumerate() {
            let mut word = 0u64;
            for (bit, &seq) in chunk.iter().enumerate() {
                let s = seq.get();
                if s > 0 && s <= hw {
                    word |= 1u64 << bit;
                    visible_count += 1;
                }
            }
            out_words[word_idx] = word;
        }
        for extra in &mut out_words[needed_words..] {
            *extra = 0;
        }

        Ok(visible_count)
    }

    /// Batch 64-bit bitmap filter combining row sequences with per-row overlapping DVs.
    pub fn filter_rows_with_deletes_into_bitmap(
        self,
        seqs: &[SequenceNumber],
        deletes_per_row: &[&[DeleteEvent]],
        out_words: &mut [u64],
    ) -> Result<usize, BrewError> {
        if seqs.len() != deletes_per_row.len() {
            return Err(BrewError::invalid_input(format!(
                "seqs length ({}) must equal deletes_per_row length ({})",
                seqs.len(),
                deletes_per_row.len()
            )));
        }
        let needed_words = seqs.len().div_ceil(64);
        if out_words.len() < needed_words {
            return Err(BrewError::invalid_input(format!(
                "out_words length {} is smaller than required {} words for {} rows",
                out_words.len(),
                needed_words,
                seqs.len()
            )));
        }

        let mut visible_count = 0usize;
        for (word_idx, (seq_chunk, del_chunk)) in
            seqs.chunks(64).zip(deletes_per_row.chunks(64)).enumerate()
        {
            let mut word = 0u64;
            for (bit, (&row_seq, &dels)) in seq_chunk.iter().zip(del_chunk.iter()).enumerate() {
                if self.is_row_visible(row_seq, dels) {
                    word |= 1u64 << bit;
                    visible_count += 1;
                }
            }
            out_words[word_idx] = word;
        }
        for extra in &mut out_words[needed_words..] {
            *extra = 0;
        }

        Ok(visible_count)
    }
}

/// Read-only visibility predicate shared across Cellar storage scanners and catalog readers.
pub trait Visibility: Send + Sync + fmt::Debug {
    /// Concrete zero-overhead watermark for this visibility scope.
    fn watermark(&self) -> SeqWatermark;

    #[inline]
    fn seq_high_water(&self) -> SequenceNumber {
        self.watermark().high_water()
    }

    #[inline]
    fn is_seq_visible(&self, seq: SequenceNumber) -> bool {
        self.watermark().is_valid_seq_visible(seq)
    }

    #[inline]
    fn classify_seq_range(
        &self,
        min_seq: SequenceNumber,
        max_seq: SequenceNumber,
    ) -> RangeVisibility {
        self.watermark().classify_seq_range(min_seq, max_seq)
    }

    #[inline]
    fn is_row_visible(&self, row_seq: SequenceNumber, delete_events: &[DeleteEvent]) -> bool {
        self.watermark().is_row_visible(row_seq, delete_events)
    }

    #[inline]
    fn is_row_visible_with_overlay(
        &self,
        row_seq: SequenceNumber,
        delete_events: &[DeleteEvent],
        overlay: Option<&dyn OverlayVisibility>,
    ) -> bool {
        self.watermark()
            .is_row_visible_with_overlay(row_seq, delete_events, overlay)
    }

    #[inline]
    fn filter_seqs_into_bitmap(
        &self,
        seqs: &[SequenceNumber],
        out_words: &mut [u64],
    ) -> Result<usize, BrewError> {
        self.watermark().filter_seqs_into_bitmap(seqs, out_words)
    }
}

impl Visibility for SeqWatermark {
    #[inline]
    fn watermark(&self) -> SeqWatermark {
        *self
    }
}

/// Confirmed per-table read snapshot boundary with private invariant-checked fields
/// and an RAII [`CommitPinGuard`].
///
/// Direct construction with invalid fields is impossible:
/// ```compile_fail
/// use brew_cellar::TableReadView;
/// use brew_common::{CommitNumber, SequenceNumber, TableId};
/// fn bad(v: &mut TableReadView) {
///     v.seq_high_water = SequenceNumber::new(-1);
/// }
/// ```
#[derive(Debug)]
pub struct TableReadView {
    table_id: TableId,
    commit: CommitNumber,
    watermark: SeqWatermark,
    view_lag: ViewLag,
    confirmed_at: MonotonicInstant,
    head_confirm_timeout: Duration,
    retention_window: Duration,
    effective_retention: Duration,
    deadline: MonotonicInstant,
    _commit_pin: CommitPinGuard,
}

impl TableReadView {
    /// Creates a validated per-table read view using default `G = 10 s` and `T = 1 h`.
    pub fn try_new(
        table_id: TableId,
        commit: CommitNumber,
        seq_high_water: SequenceNumber,
        view_lag: ViewLag,
        confirmed_at: MonotonicInstant,
        commit_pin: CommitPinGuard,
    ) -> Result<Self, BrewError> {
        Self::try_with_timeouts(
            table_id,
            commit,
            seq_high_water,
            view_lag,
            confirmed_at,
            DEFAULT_HEAD_CONFIRM_TIMEOUT,
            DEFAULT_RETENTION_WINDOW,
            commit_pin,
        )
    }

    /// Creates a validated per-table read view with explicit `G` and `T` bounds.
    ///
    /// Enforces:
    /// - `!table_id.is_nil()` and `commit_pin` matches `(table_id, commit)`;
    /// - `seq_high_water >= 0`;
    /// - `retention_window > max(view_lag, head_confirm_timeout)` (Invariant I7, V2);
    /// - `confirmed_at + effective_retention` does not overflow [`MonotonicInstant`].
    #[allow(clippy::too_many_arguments)]
    pub fn try_with_timeouts(
        table_id: TableId,
        commit: CommitNumber,
        seq_high_water: SequenceNumber,
        view_lag: ViewLag,
        confirmed_at: MonotonicInstant,
        head_confirm_timeout: Duration,
        retention_window: Duration,
        commit_pin: CommitPinGuard,
    ) -> Result<Self, BrewError> {
        if table_id.is_nil() {
            return Err(BrewError::invalid_input(
                "TableReadView table_id must not be nil",
            ));
        }
        if commit_pin.table_id() != table_id || commit_pin.commit() != commit {
            return Err(BrewError::invalid_input(format!(
                "CommitPinGuard ({}, commit {}) does not match TableReadView ({table_id}, commit {commit})",
                commit_pin.table_id(),
                commit_pin.commit()
            )));
        }
        let watermark = SeqWatermark::try_new(seq_high_water)?;

        let guard = view_lag.as_duration().max(head_confirm_timeout);
        if retention_window <= guard {
            return Err(BrewError::invalid_input(format!(
                "retention_window ({retention_window:?}) must be strictly greater than max(S={:?}, G={head_confirm_timeout:?})",
                view_lag.as_duration()
            )));
        }
        let effective_retention = retention_window - guard;
        let deadline = confirmed_at.checked_add(effective_retention).ok_or_else(|| {
            BrewError::invalid_input(format!(
                "TableReadView deadline overflow: confirmed_at={confirmed_at:?} + effective_retention={effective_retention:?}"
            ))
        })?;

        Ok(Self {
            table_id,
            commit,
            watermark,
            view_lag,
            confirmed_at,
            head_confirm_timeout,
            retention_window,
            effective_retention,
            deadline,
            _commit_pin: commit_pin,
        })
    }

    #[inline]
    pub const fn table_id(&self) -> TableId {
        self.table_id
    }

    #[inline]
    pub const fn commit(&self) -> CommitNumber {
        self.commit
    }

    #[inline]
    pub const fn seq_high_water(&self) -> SequenceNumber {
        self.watermark.high_water()
    }

    #[inline]
    pub const fn view_lag(&self) -> ViewLag {
        self.view_lag
    }

    #[inline]
    pub const fn confirmed_at(&self) -> MonotonicInstant {
        self.confirmed_at
    }

    #[inline]
    pub const fn head_confirm_timeout(&self) -> Duration {
        self.head_confirm_timeout
    }

    #[inline]
    pub const fn retention_window(&self) -> Duration {
        self.retention_window
    }

    /// Guaranteed positive safe read window `T - max(S, G)` (Protocol Invariant I7).
    #[inline]
    pub const fn effective_retention(&self) -> Duration {
        self.effective_retention
    }

    /// Precomputed monotonic expiration deadline (`confirmed_at + effective_retention`).
    #[inline]
    pub const fn deadline(&self) -> MonotonicInstant {
        self.deadline
    }

    /// Returns `true` iff `now` has reached or passed the deadline (`[confirmed_at, deadline)`).
    #[inline]
    pub const fn is_expired_at(&self, now: MonotonicInstant) -> bool {
        now.as_nanos() >= self.deadline.as_nanos()
    }

    /// Validates that this read view has not reached its retention deadline at `now`.
    pub fn check_not_expired(&self, now: MonotonicInstant) -> Result<(), BrewError> {
        if self.is_expired_at(now) {
            let elapsed = now.saturating_duration_since(self.confirmed_at);
            return Err(BrewError::query_expired(
                self.table_id,
                format!(
                    "table {} read view at commit {} expired (elapsed {:?} >= effective retention {:?})",
                    self.table_id, self.commit, elapsed, self.effective_retention
                ),
            ));
        }
        Ok(())
    }
}

impl Visibility for TableReadView {
    #[inline]
    fn watermark(&self) -> SeqWatermark {
        self.watermark
    }
}

/// Per-query / per-transaction collection of independently confirmed per-table read views.
///
/// Guarantees:
/// - **Pin-once per table**: once a `TableId` is pinned, subsequent conflicting registrations
///   are rejected rather than silently clobbering the snapshot (preserving self-join and
///   in-transaction repeatable-read consistency).
/// - **O(1) per-Morsel expiry check**: caches `earliest_deadline` across all pinned tables.
/// - **Consistency boundary**: intentionally does **not** promise cross-table atomic snapshot isolation.
#[derive(Debug, Default)]
pub struct ReadView {
    tables: Vec<(TableId, Arc<TableReadView>)>,
    earliest_deadline: Option<MonotonicInstant>,
}

impl ReadView {
    pub fn new() -> Self {
        Self::default()
    }

    /// Pins a table's read view once; rejects duplicate registration for the same `TableId`
    /// with [`brew_common::ErrorKind::AlreadyExists`] so an existing snapshot is never clobbered.
    pub fn pin_once(&mut self, view: Arc<TableReadView>) -> Result<&Arc<TableReadView>, BrewError> {
        let table_id = view.table_id();
        match self.tables.binary_search_by_key(&table_id, |(id, _)| *id) {
            Ok(_) => Err(BrewError::already_exists(format!(
                "table {table_id} is already pinned in this ReadView; refusing to overwrite snapshot"
            ))),
            Err(idx) => {
                let d = view.deadline();
                self.earliest_deadline = Some(match self.earliest_deadline {
                    Some(cur) => cur.min(d),
                    None => d,
                });
                self.tables.insert(idx, (table_id, view));
                Ok(&self.tables[idx].1)
            }
        }
    }

    /// Returns the already-pinned read view for `table_id`, or lazily constructs and pins it once.
    pub fn get_or_pin<F>(
        &mut self,
        table_id: TableId,
        constructor: F,
    ) -> Result<&Arc<TableReadView>, BrewError>
    where
        F: FnOnce() -> Result<Arc<TableReadView>, BrewError>,
    {
        if let Ok(idx) = self.tables.binary_search_by_key(&table_id, |(id, _)| *id) {
            return Ok(&self.tables[idx].1);
        }
        let view = constructor()?;
        if view.table_id() != table_id {
            return Err(BrewError::invalid_input(format!(
                "get_or_pin expected table {table_id}, constructor returned {}",
                view.table_id()
            )));
        }
        self.pin_once(view)
    }

    #[inline]
    pub fn get(&self, table_id: TableId) -> Option<&Arc<TableReadView>> {
        self.tables
            .binary_search_by_key(&table_id, |(id, _)| *id)
            .ok()
            .map(|idx| &self.tables[idx].1)
    }

    #[inline]
    pub fn contains(&self, table_id: TableId) -> bool {
        self.tables
            .binary_search_by_key(&table_id, |(id, _)| *id)
            .is_ok()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.tables.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.tables.is_empty()
    }

    #[inline]
    pub fn earliest_deadline(&self) -> Option<MonotonicInstant> {
        self.earliest_deadline
    }

    pub fn iter(&self) -> impl Iterator<Item = (TableId, &Arc<TableReadView>)> {
        self.tables.iter().map(|(id, v)| (*id, v))
    }

    /// O(1) fast-path expiration check across all pinned tables, returning `QueryExpired`
    /// carrying the offending `TableId` once any table reaches its deadline.
    pub fn check_all_not_expired(&self, now: MonotonicInstant) -> Result<(), BrewError> {
        if let Some(earliest) = self.earliest_deadline
            && now < earliest
        {
            return Ok(());
        }
        for (_, view) in &self.tables {
            view.check_not_expired(now)?;
        }
        Ok(())
    }
}
