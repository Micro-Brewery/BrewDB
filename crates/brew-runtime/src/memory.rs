//! Hierarchical 3-level memory manager with `ThreadLocalSlab`, atomic `transfer_to`,
//! 4-stage watermarks (`75% / 85% / 92%`), `8% ReservedHeadroom`, and `SpillHandle` coordination.
//!
//! Aligned with `docs/zh/design/runtime.md` §4 and §8 (#3, #4).

use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock, Weak};
use std::time::{Duration, Instant};

use brew_common::{BrewError, QueryId};

use crate::config::{MemoryManagerConfig, MemoryOptions, MemoryWatermarks};

/// Four-stage engine memory pressure classification (`docs/zh/design/runtime.md` §4.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MemoryPressure {
    /// `< 75%` (default): normal operation with elastic thread-local slab caching.
    Normal,
    /// `75%..85%` (default): stops idle borrowing and triggers 3-step low-cost reclaim.
    Soft,
    /// `85%..92%` (default): triggers active cross-query `SpillHandle` reclamation.
    Hard,
    /// `>= 92%` (default): normal allocations are rejected after bounded wait;
    /// remaining `8%` `ReservedHeadroom` is exclusively reserved for `CriticalCommit`.
    Critical,
}

/// Budget domain within the 3-level `EngineBudget → PoolBudget → QueryBudget` tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BudgetDomain {
    /// Per-query execution budget (child of [`BudgetDomain::QueryPool`]).
    Query(QueryId),
    /// Aggregate query-pool budget governing all concurrent [`BudgetDomain::Query`] nodes.
    QueryPool,
    /// Shared `BufferManager` rereadable block cache pool.
    BufferManager,
    /// MetaStore Head Log, Checkpoint Pack encoding, and Mem-tier write buffer pool.
    MetaStore,
    /// `IoManager` 4 KiB aligned page buffers and bounded streaming channels.
    IoBuffer,
    /// Background Compaction / TTL / GC / System Log Writer pool.
    Background,
}

/// Allocation priority distinguishing normal execution from survival-critical paths.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AllocationPriority {
    /// Subject to the `92%` hard watermark; strictly forbidden from encroaching on `ReservedHeadroom`.
    Normal,
    /// System-reserved priority for transaction commit, flush, MetaStore sync, and crash recovery;
    /// permitted to allocate from the trailing `8%` `ReservedHeadroom`.
    CriticalCommit,
}

impl AllocationPriority {
    /// Semantic alias highlighting system-reserved access to `ReservedHeadroom`.
    pub const SYSTEM_RESERVED: Self = Self::CriticalCommit;
}

/// Ordered 3-step low-cost reclamation stages executed at the `75%` soft watermark (`runtime.md` §4.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum SoftReclaimStage {
    /// Step 1: Shrink `IoManager` asynchronous readahead windows.
    ShrinkReadahead = 0,
    /// Step 2: Evict unpinned clean blocks from `BufferManager` S3-FIFO.
    EvictBufferCache = 1,
    /// Step 3: Flush reclaimable write buffers (e.g. Cellar Mem-tier).
    FlushWriteBuffers = 2,
}

/// Low-cost reclamation callback invoked in strict [`SoftReclaimStage`] order at `>= 75%` pressure.
pub trait SoftReclaimHook: Send + Sync {
    /// Ordered stage this hook belongs to.
    fn stage(&self) -> SoftReclaimStage;

    /// Attempts to free up to `target_bytes` and returns the number of bytes actually freed.
    fn reclaim(&self, target_bytes: usize) -> usize;
}

/// RAII handle that automatically unregisters a [`SoftReclaimHook`] when dropped.
pub struct SoftReclaimGuard {
    engine: Arc<EngineBudgetInner>,
    id: u64,
}

impl fmt::Debug for SoftReclaimGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SoftReclaimGuard")
            .field("id", &self.id)
            .finish()
    }
}

impl Drop for SoftReclaimGuard {
    fn drop(&mut self) {
        let mut hooks = self
            .engine
            .soft_reclaim_hooks
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        hooks.retain(|entry| entry.id != self.id);
    }
}

/// Reclamation request dispatched to a spillable operator's [`SpillHandle`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReclaimRequest {
    /// Target number of bytes to spill/free.
    pub target_bytes: usize,
    /// Escalating urgency (`1` at `Hard` / `85%`, `2` at `Critical` / `92%` or per-query cap).
    pub urgency: u8,
}

/// Callback registered by spillable operators on their owning [`MemoryTracker`] (`QueryBudget`).
pub trait SpillHandle: Send + Sync {
    /// Approximate bytes currently spillable by this operator.
    fn spillable_bytes(&self) -> usize;

    /// Requests the operator to spill and release memory (synchronously or at its next safe point).
    fn request_reclaim(&self, req: ReclaimRequest);
}

/// RAII handle that automatically unregisters a [`SpillHandle`] when dropped.
pub struct SpillHandleGuard {
    budget: Arc<MemoryTracker>,
    id: u64,
}

impl fmt::Debug for SpillHandleGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SpillHandleGuard")
            .field("domain", &self.budget.domain)
            .field("id", &self.id)
            .finish()
    }
}

impl Drop for SpillHandleGuard {
    fn drop(&mut self) {
        let mut handles = self
            .budget
            .spill_handles
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        handles.retain(|entry| entry.id != self.id);
    }
}

struct SoftReclaimEntry {
    id: u64,
    hook: Arc<dyn SoftReclaimHook>,
}

struct SpillHandleEntry {
    id: u64,
    handle: Arc<dyn SpillHandle>,
}

/// Counters for a budget subtree or one explicitly instrumented operator.
#[derive(Debug, Default)]
struct AllocationCounters {
    live: AtomicUsize,
    peak: AtomicUsize,
    allocated: AtomicU64,
    freed: AtomicU64,
    transferred_in: AtomicU64,
    transferred_out: AtomicU64,
}

/// Byte counters sampled independently. At quiescence live = allocated + in - freed - out.
/// Capacity is the requested layout size, excluding allocator overhead and metadata.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct AllocationStats {
    pub live_bytes: usize,
    pub peak_bytes: usize,
    pub allocated_bytes: u64,
    pub freed_bytes: u64,
    pub transferred_in_bytes: u64,
    pub transferred_out_bytes: u64,
}

impl AllocationCounters {
    fn snapshot(&self) -> AllocationStats {
        AllocationStats {
            live_bytes: self.live.load(Ordering::Relaxed),
            peak_bytes: self.peak.load(Ordering::Relaxed),
            allocated_bytes: self.allocated.load(Ordering::Relaxed),
            freed_bytes: self.freed.load(Ordering::Relaxed),
            transferred_in_bytes: self.transferred_in.load(Ordering::Relaxed),
            transferred_out_bytes: self.transferred_out.load(Ordering::Relaxed),
        }
    }

    fn acquire(&self, bytes: usize, counter: &AtomicU64) {
        let live = self.live.fetch_add(bytes, Ordering::Relaxed) + bytes;
        if live > self.peak.load(Ordering::Relaxed) {
            self.peak.fetch_max(live, Ordering::Relaxed);
        }
        counter.fetch_add(bytes as u64, Ordering::Relaxed);
    }

    fn release(&self, bytes: usize, counter: &AtomicU64) {
        let previous = self.live.fetch_sub(bytes, Ordering::Relaxed);
        debug_assert!(previous >= bytes);
        counter.fetch_add(bytes as u64, Ordering::Relaxed);
    }
}

/// Point-in-time snapshot of a single [`MemoryTracker`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BudgetSnapshot {
    pub domain: BudgetDomain,
    pub limit_bytes: usize,
    pub used_bytes: usize,
    pub peak_used_bytes: usize,
    pub managed: AllocationStats,
}

/// Point-in-time observability snapshot of the entire [`MemoryManager`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryMetricsSnapshot {
    pub engine_limit_bytes: usize,
    pub soft_limit_bytes: usize,
    pub spill_limit_bytes: usize,
    pub hard_limit_bytes: usize,
    pub reserved_headroom_bytes: usize,
    pub used_bytes: usize,
    pub peak_used_bytes: usize,
    pub managed: AllocationStats,
    pub headroom_used_bytes: usize,
    pub pressure: MemoryPressure,
    pub active_queries: usize,
    pub soft_reclaim_triggers_total: u64,
    pub spill_triggers_total: u64,
    pub spilled_bytes_total: u64,
    pub reclaimed_bytes_total: u64,
    pub hard_limit_rejects_total: u64,
    pub global_cas_ops_total: u64,
    pub pools: Vec<BudgetSnapshot>,
}

struct EngineBudgetInner {
    limit_bytes: usize,
    slab_bytes: usize,
    default_query_limit_bytes: AtomicUsize,
    reclaim_timeout_ms: AtomicU64,
    watermarks: RwLock<MemoryWatermarks>,

    used_bytes: AtomicUsize,
    peak_used_bytes: AtomicUsize,
    managed: AllocationCounters,

    soft_reclaim_triggers_total: AtomicU64,
    spill_triggers_total: AtomicU64,
    spilled_bytes_total: AtomicU64,
    reclaimed_bytes_total: AtomicU64,
    hard_limit_rejects_total: AtomicU64,
    global_cas_ops_total: AtomicU64,

    next_hook_id: AtomicU64,
    soft_reclaim_hooks: RwLock<Vec<SoftReclaimEntry>>,
    active_queries: RwLock<HashMap<QueryId, Weak<MemoryTracker>>>,

    reclaim_mutex: Mutex<()>,
    reclaim_cvar: Condvar,
}

impl fmt::Debug for EngineBudgetInner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EngineBudgetInner")
            .field("limit_bytes", &self.limit_bytes)
            .field("used_bytes", &self.used_bytes.load(Ordering::Relaxed))
            .field(
                "peak_used_bytes",
                &self.peak_used_bytes.load(Ordering::Relaxed),
            )
            .field("slab_bytes", &self.slab_bytes)
            .finish()
    }
}

impl EngineBudgetInner {
    #[inline]
    fn watermarks(&self) -> MemoryWatermarks {
        *self
            .watermarks
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    #[inline]
    fn hard_limit_bytes(&self) -> usize {
        self.watermarks().hard_limit_bytes(self.limit_bytes)
    }

    #[inline]
    fn soft_limit_bytes(&self) -> usize {
        self.watermarks().soft_limit_bytes(self.limit_bytes)
    }

    #[inline]
    fn spill_limit_bytes(&self) -> usize {
        self.watermarks().spill_limit_bytes(self.limit_bytes)
    }

    #[inline]
    fn reserved_headroom_bytes(&self) -> usize {
        self.watermarks().reserved_headroom_bytes(self.limit_bytes)
    }

    #[inline]
    fn pressure(&self) -> MemoryPressure {
        let used = self.used_bytes.load(Ordering::Acquire);
        self.watermarks().pressure_for(used, self.limit_bytes)
    }

    #[inline]
    fn ceiling_for(&self, priority: AllocationPriority) -> usize {
        match priority {
            AllocationPriority::Normal => self.hard_limit_bytes(),
            AllocationPriority::CriticalCommit => self.limit_bytes,
        }
    }

    fn try_add_bytes(&self, delta: usize, priority: AllocationPriority) -> Result<(), BrewError> {
        if delta == 0 {
            return Ok(());
        }
        let ceiling = self.ceiling_for(priority);
        let mut curr = self.used_bytes.load(Ordering::Acquire);
        loop {
            let next = curr.checked_add(delta).ok_or_else(|| {
                BrewError::memory_limit_exceeded(format!(
                    "memory reservation overflow: used={curr}, delta={delta}, limit={ceiling}"
                ))
            })?;
            if next > ceiling {
                return Err(BrewError::memory_limit_exceeded(format!(
                    "engine memory limit exceeded ({priority:?}): requested={delta}, used={curr}, ceiling={ceiling}, engine_limit={}",
                    self.limit_bytes
                )));
            }
            self.global_cas_ops_total.fetch_add(1, Ordering::Relaxed);
            match self.used_bytes.compare_exchange_weak(
                curr,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    update_peak(&self.peak_used_bytes, next);
                    return Ok(());
                }
                Err(observed) => curr = observed,
            }
        }
    }

    /// Attempts to borrow a speculative `ThreadLocalSlab` batch ONLY if it stays strictly below
    /// the `Soft` watermark so slab caching never pushes pressure past 75%.
    fn try_add_slab_speculative(&self, borrow: usize) -> bool {
        if borrow == 0 {
            return true;
        }
        let soft_limit = self.soft_limit_bytes();
        let mut curr = self.used_bytes.load(Ordering::Acquire);
        loop {
            let Some(next) = curr.checked_add(borrow) else {
                return false;
            };
            if next >= soft_limit {
                return false;
            }
            self.global_cas_ops_total.fetch_add(1, Ordering::Relaxed);
            match self.used_bytes.compare_exchange_weak(
                curr,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    update_peak(&self.peak_used_bytes, next);
                    return true;
                }
                Err(observed) => curr = observed,
            }
        }
    }

    fn sub_bytes(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        self.global_cas_ops_total.fetch_add(1, Ordering::Relaxed);
        let prev = self.used_bytes.fetch_sub(bytes, Ordering::AcqRel);
        debug_assert!(
            prev >= bytes,
            "engine memory ledger underflow: prev={prev}, sub={bytes}"
        );
        self.notify_reclaim_waiters();
    }

    fn notify_reclaim_waiters(&self) {
        let _guard = self
            .reclaim_mutex
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.reclaim_cvar.notify_all();
    }

    /// Runs registered [`SoftReclaimHook`]s in strict `ShrinkReadahead → EvictBufferCache → FlushWriteBuffers` order.
    fn run_soft_reclaim(&self, target_bytes: usize) -> usize {
        if target_bytes == 0 {
            return 0;
        }
        let mut hooks: Vec<Arc<dyn SoftReclaimHook>> = {
            let guard = self
                .soft_reclaim_hooks
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.iter().map(|e| Arc::clone(&e.hook)).collect()
        };
        if hooks.is_empty() {
            return 0;
        }
        hooks.sort_by_key(|h| h.stage());
        self.soft_reclaim_triggers_total
            .fetch_add(1, Ordering::Relaxed);

        let mut reclaimed_total = 0usize;
        for hook in hooks {
            let remaining = target_bytes.saturating_sub(reclaimed_total);
            if remaining == 0 {
                break;
            }
            let freed = hook.reclaim(remaining);
            reclaimed_total = reclaimed_total.saturating_add(freed);
        }
        if reclaimed_total > 0 {
            self.reclaimed_bytes_total
                .fetch_add(reclaimed_total as u64, Ordering::Relaxed);
        }
        reclaimed_total
    }

    /// Dispatches cross-query [`ReclaimRequest`]s ranked by excess over fair share (`used / fair_share`).
    fn trigger_cross_query_spill(&self, target_bytes: usize, urgency: u8) -> bool {
        let queries: Vec<Arc<MemoryTracker>> = {
            let guard = self
                .active_queries
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.values().filter_map(Weak::upgrade).collect()
        };
        if queries.is_empty() {
            return false;
        }

        let active_count = queries.len().max(1);
        let fair_share = (self.hard_limit_bytes() / active_count).max(1);

        let mut candidates: Vec<(f64, usize, Arc<MemoryTracker>)> = queries
            .into_iter()
            .filter_map(|node| {
                let spillable = node.total_spillable_bytes();
                if spillable == 0 {
                    return None;
                }
                let used = node.used_bytes();
                let excess_ratio = (used as f64) / (fair_share as f64);
                Some((excess_ratio, spillable, node))
            })
            .collect();

        if candidates.is_empty() {
            return false;
        }

        candidates.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| b.1.cmp(&a.1)));

        self.spill_triggers_total.fetch_add(1, Ordering::Relaxed);

        let mut remaining = target_bytes.max(1);
        let mut dispatched = false;
        for (_, spillable, node) in candidates {
            if remaining == 0 {
                break;
            }
            let ask = remaining.min(spillable).max(1);
            if node.dispatch_local_spill(ask, urgency) {
                dispatched = true;
            }
            remaining = remaining.saturating_sub(ask);
        }
        dispatched
    }

    fn live_query_count(&self) -> usize {
        let guard = self
            .active_queries
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.values().filter(|w| w.strong_count() > 0).count()
    }
}

#[inline]
fn update_peak(peak: &AtomicUsize, candidate: usize) {
    let mut prev = peak.load(Ordering::Relaxed);
    while candidate > prev {
        match peak.compare_exchange_weak(prev, candidate, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(observed) => prev = observed,
        }
    }
}

/// Pool, query or optional statistics-only operator in the memory budget tree.
pub struct MemoryTracker {
    engine: Arc<EngineBudgetInner>,
    parent: Option<Arc<MemoryTracker>>,
    domain: BudgetDomain,
    limit_bytes: Option<AtomicUsize>,
    used_bytes: AtomicUsize,
    peak_used_bytes: AtomicUsize,
    managed: AllocationCounters,
    spill_handles: RwLock<Vec<SpillHandleEntry>>,
}

impl fmt::Debug for MemoryTracker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryTracker")
            .field("domain", &self.domain)
            .field("limit_bytes", &self.limit_bytes())
            .field("used_bytes", &self.used_bytes.load(Ordering::Relaxed))
            .field(
                "peak_used_bytes",
                &self.peak_used_bytes.load(Ordering::Relaxed),
            )
            .finish()
    }
}

impl MemoryTracker {
    /// Managed capacities attributed to this node, including its children.
    pub fn allocation_stats(&self) -> AllocationStats {
        self.managed.snapshot()
    }

    /// An operator has no cap of its own. Sibling operators share their
    /// parent's slab, limits and spill registry. There is only one optional
    /// statistics level, so calling this on a leaf makes another sibling.
    pub fn operator_tracker(self: &Arc<Self>) -> Arc<Self> {
        let parent = self.limit_owner();
        Self::new(self.engine.clone(), Some(parent.clone()), self.domain, None)
    }

    fn limit_owner(self: &Arc<Self>) -> &Arc<Self> {
        if self.limit_bytes.is_some() {
            self
        } else {
            self.parent.as_ref().expect("operator has a budget parent")
        }
    }

    fn path(&self) -> impl Iterator<Item = &Self> {
        std::iter::successors(Some(self), |node| node.parent.as_deref())
    }

    fn exclusive_path<'a>(&'a self, other: &'a Self) -> impl Iterator<Item = &'a Self> {
        self.path()
            .filter(move |node| !other.path().any(|n| std::ptr::eq(n, *node)))
    }

    fn counters(&self) -> impl Iterator<Item = &AllocationCounters> {
        self.path()
            .map(|node| &node.managed)
            .chain([&self.engine.managed])
    }

    pub(crate) fn record_allocation(&self, bytes: usize) {
        for stats in self.counters() {
            stats.acquire(bytes, &stats.allocated);
        }
    }

    pub(crate) fn record_free(&self, bytes: usize) {
        for stats in self.counters() {
            stats.release(bytes, &stats.freed);
        }
    }

    pub(crate) fn transfer_allocation(&self, target: &Self, bytes: usize) {
        for node in self.exclusive_path(target) {
            node.managed.release(bytes, &node.managed.transferred_out);
        }
        for node in target.exclusive_path(self) {
            node.managed.acquire(bytes, &node.managed.transferred_in);
        }
    }

    // The parent has already admitted the exact reservation or slab.
    fn add_operator_bytes(&self, bytes: usize) {
        if self.limit_bytes.is_none() {
            let used = self.used_bytes.fetch_add(bytes, Ordering::Relaxed) + bytes;
            update_peak(&self.peak_used_bytes, used);
        }
    }

    fn new(
        engine: Arc<EngineBudgetInner>,
        parent: Option<Arc<MemoryTracker>>,
        domain: BudgetDomain,
        limit_bytes: Option<usize>,
    ) -> Arc<Self> {
        Arc::new(Self {
            engine,
            parent,
            domain,
            limit_bytes: limit_bytes.map(AtomicUsize::new),
            used_bytes: AtomicUsize::new(0),
            peak_used_bytes: AtomicUsize::new(0),
            managed: AllocationCounters::default(),
            spill_handles: RwLock::new(Vec::new()),
        })
    }

    /// Returns this node's [`BudgetDomain`].
    #[inline]
    pub fn domain(&self) -> BudgetDomain {
        self.domain
    }

    /// Current byte limit. Operator leaves report the parent limit.
    #[inline]
    pub fn limit_bytes(&self) -> usize {
        match &self.limit_bytes {
            Some(limit) => limit.load(Ordering::Acquire),
            None => self
                .parent
                .as_ref()
                .expect("operator has a budget parent")
                .limit_bytes(),
        }
    }

    /// Updates this node's byte limit (must be `> 0`).
    pub fn set_limit_bytes(&self, limit_bytes: usize) -> Result<(), BrewError> {
        if limit_bytes == 0 {
            return Err(BrewError::invalid_input("budget limit_bytes must be > 0"));
        }
        let limit = self.limit_bytes.as_ref().ok_or_else(|| {
            BrewError::invalid_input("operator trackers inherit their budget limit")
        })?;
        limit.store(limit_bytes, Ordering::Release);
        Ok(())
    }

    /// Returns bytes currently accounted to this budget node.
    #[inline]
    pub fn used_bytes(&self) -> usize {
        self.used_bytes.load(Ordering::Acquire)
    }

    /// Returns peak bytes observed on this budget node.
    #[inline]
    pub fn peak_used_bytes(&self) -> usize {
        self.peak_used_bytes.load(Ordering::Relaxed)
    }

    /// Returns a point-in-time [`BudgetSnapshot`].
    pub fn snapshot(&self) -> BudgetSnapshot {
        BudgetSnapshot {
            domain: self.domain,
            limit_bytes: self.limit_bytes(),
            used_bytes: self.used_bytes(),
            peak_used_bytes: self.peak_used_bytes(),
            managed: self.allocation_stats(),
        }
    }

    /// Creates an empty [`MemoryReservation`] bound to this budget node.
    pub fn empty_reservation(self: &Arc<Self>, priority: AllocationPriority) -> MemoryReservation {
        MemoryReservation {
            tracker: Arc::clone(self),
            reserved_bytes: 0,
            priority,
        }
    }

    /// Reserves `bytes` at [`AllocationPriority::Normal`].
    pub fn reserve(self: &Arc<Self>, bytes: usize) -> Result<MemoryReservation, BrewError> {
        self.reserve_with_priority(bytes, AllocationPriority::Normal)
    }

    /// Reserves `bytes` with explicit [`AllocationPriority`].
    pub fn reserve_with_priority(
        self: &Arc<Self>,
        bytes: usize,
        priority: AllocationPriority,
    ) -> Result<MemoryReservation, BrewError> {
        let mut res = self.empty_reservation(priority);
        res.try_grow(bytes)?;
        Ok(res)
    }

    /// Reserves `bytes` at [`AllocationPriority::Normal`], triggering soft reclaim and
    /// `SpillHandle` reclamation and waiting up to `timeout` if needed.
    pub fn reserve_or_reclaim(
        self: &Arc<Self>,
        bytes: usize,
        timeout: Duration,
    ) -> Result<MemoryReservation, BrewError> {
        let mut res = self.empty_reservation(AllocationPriority::Normal);
        res.grow_or_reclaim(bytes, timeout)?;
        Ok(res)
    }

    /// Reserves `bytes` using the engine's configured default reclaim timeout.
    pub fn reserve_or_reclaim_default(
        self: &Arc<Self>,
        bytes: usize,
    ) -> Result<MemoryReservation, BrewError> {
        let timeout = Duration::from_millis(self.engine.reclaim_timeout_ms.load(Ordering::Relaxed));
        self.reserve_or_reclaim(bytes, timeout)
    }

    /// Registers a [`SpillHandle`] on this budget node (typically a `QueryBudget`).
    ///
    /// Dropping the returned [`SpillHandleGuard`] automatically unregisters the handle.
    pub fn register_spill_handle(
        self: &Arc<Self>,
        handle: Arc<dyn SpillHandle>,
    ) -> SpillHandleGuard {
        let id = self.engine.next_hook_id.fetch_add(1, Ordering::Relaxed);
        let mut guard = self
            .limit_owner()
            .spill_handles
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.push(SpillHandleEntry { id, handle });
        SpillHandleGuard {
            budget: Arc::clone(self.limit_owner()),
            id,
        }
    }

    /// Records bytes spilled to external storage by an operator under this budget.
    pub fn record_spilled_bytes(&self, bytes: usize) {
        if bytes > 0 {
            self.engine
                .spilled_bytes_total
                .fetch_add(bytes as u64, Ordering::Relaxed);
            self.engine
                .reclaimed_bytes_total
                .fetch_add(bytes as u64, Ordering::Relaxed);
        }
    }

    fn total_spillable_bytes(&self) -> usize {
        let guard = self
            .spill_handles
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.iter().fold(0usize, |acc, e| {
            acc.saturating_add(e.handle.spillable_bytes())
        })
    }

    fn dispatch_local_spill(&self, target_bytes: usize, urgency: u8) -> bool {
        let mut handles: Vec<(usize, Arc<dyn SpillHandle>)> = {
            let guard = self
                .spill_handles
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard
                .iter()
                .filter_map(|e| {
                    let s = e.handle.spillable_bytes();
                    (s > 0).then(|| (s, Arc::clone(&e.handle)))
                })
                .collect()
        };
        if handles.is_empty() {
            return false;
        }
        handles.sort_by_key(|a| std::cmp::Reverse(a.0));

        let mut remaining = target_bytes.max(1);
        for (spillable, handle) in handles {
            if remaining == 0 {
                break;
            }
            let ask = remaining.min(spillable).max(1);
            handle.request_reclaim(ReclaimRequest {
                target_bytes: ask,
                urgency,
            });
            remaining = remaining.saturating_sub(ask);
        }
        true
    }

    pub(crate) fn attach_error_context(&self, err: BrewError) -> BrewError {
        match self.domain {
            BudgetDomain::Query(qid) => err.with_query_id(qid),
            _ => err,
        }
    }

    fn try_add_local(&self, delta: usize) -> Result<(), BrewError> {
        if delta == 0 {
            return Ok(());
        }
        let limit = self.limit_bytes();
        let mut curr = self.used_bytes.load(Ordering::Acquire);
        loop {
            let next = curr.checked_add(delta).ok_or_else(|| {
                self.attach_error_context(BrewError::memory_limit_exceeded(format!(
                    "budget overflow on {:?}: used={curr}, delta={delta}, limit={limit}",
                    self.domain
                )))
            })?;
            if next > limit {
                return Err(self.attach_error_context(BrewError::memory_limit_exceeded(format!(
                    "budget limit exceeded on {:?}: requested={delta}, used={curr}, limit={limit}",
                    self.domain
                ))));
            }
            match self.used_bytes.compare_exchange_weak(
                curr,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    update_peak(&self.peak_used_bytes, next);
                    return Ok(());
                }
                Err(observed) => curr = observed,
            }
        }
    }

    fn sub_local(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let prev = self.used_bytes.fetch_sub(bytes, Ordering::AcqRel);
        debug_assert!(
            prev >= bytes,
            "budget {:?} underflow: prev={prev}, sub={bytes}",
            self.domain
        );
    }

    /// Reserves `delta` bytes directly across Engine → Parent Pool (if any) → Self.
    fn try_reserve_global(
        &self,
        delta: usize,
        priority: AllocationPriority,
    ) -> Result<(), BrewError> {
        if delta == 0 {
            return Ok(());
        }
        self.engine
            .try_add_bytes(delta, priority)
            .map_err(|e| self.attach_error_context(e))?;

        if let Some(parent) = &self.parent
            && let Err(err) = parent.try_add_local(delta)
        {
            self.engine.sub_bytes(delta);
            return Err(self.attach_error_context(err));
        }

        if let Err(err) = self.try_add_local(delta) {
            if let Some(parent) = &self.parent {
                parent.sub_local(delta);
            }
            self.engine.sub_bytes(delta);
            return Err(err);
        }

        Ok(())
    }

    /// Attempts a speculative `ThreadLocalSlab` borrow across Engine (below soft watermark) → Parent → Self.
    fn try_reserve_slab_speculative(&self, borrow: usize) -> bool {
        if !self.engine.try_add_slab_speculative(borrow) {
            return false;
        }
        if let Some(parent) = &self.parent
            && parent.try_add_local(borrow).is_err()
        {
            self.engine.sub_bytes(borrow);
            return false;
        }
        if self.try_add_local(borrow).is_err() {
            if let Some(parent) = &self.parent {
                parent.sub_local(borrow);
            }
            self.engine.sub_bytes(borrow);
            return false;
        }
        true
    }

    /// Releases `bytes` directly across Self → Parent Pool (if any) → Engine.
    fn release_global(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        self.sub_local(bytes);
        if let Some(parent) = &self.parent {
            parent.sub_local(bytes);
        }
        self.engine.sub_bytes(bytes);
    }

    /// Runs best-effort watermark-driven maintenance after a successful reservation.
    fn check_post_reserve_pressure(&self, delta: usize) {
        match self.engine.pressure() {
            MemoryPressure::Normal => {}
            MemoryPressure::Soft => {
                let target = self
                    .engine
                    .used_bytes
                    .load(Ordering::Acquire)
                    .saturating_sub(self.engine.soft_limit_bytes())
                    .max(delta);
                let _ = self.engine.run_soft_reclaim(target);
            }
            MemoryPressure::Hard | MemoryPressure::Critical => {
                let target = self
                    .engine
                    .used_bytes
                    .load(Ordering::Acquire)
                    .saturating_sub(self.engine.spill_limit_bytes())
                    .max(delta);
                let freed = self.engine.run_soft_reclaim(target);
                let still_needed = target.saturating_sub(freed);
                if still_needed > 0 {
                    let urgency = if self.engine.pressure() == MemoryPressure::Critical {
                        2
                    } else {
                        1
                    };
                    let _ = self.engine.trigger_cross_query_spill(still_needed, urgency);
                }
            }
        }
    }
}

/// Per-thread lock-free reservation slab (`512 KiB` default, `docs/zh/design/runtime.md` §4.2).
///
/// Eliminates global atomic CAS contention for frequent small `try_grow`/`shrink` operations,
/// flushes deterministically on explicit [`flush_current_thread_slab`], on [`crate::WorkerLease`]
/// exit, and automatically when the owning OS thread exits (`Drop`).
struct ThreadLocalSlab {
    active_budget: Option<Arc<MemoryTracker>>,
    cached_bytes: usize,
    slab_size: usize,
}

impl ThreadLocalSlab {
    const fn new() -> Self {
        Self {
            active_budget: None,
            cached_bytes: 0,
            slab_size: 0,
        }
    }

    fn flush(&mut self) {
        if let Some(budget) = self.active_budget.take() {
            let bytes = std::mem::take(&mut self.cached_bytes);
            self.slab_size = 0;
            if bytes > 0 {
                budget.release_global(bytes);
            }
        } else {
            self.cached_bytes = 0;
            self.slab_size = 0;
        }
    }

    fn try_reserve(&mut self, budget: &Arc<MemoryTracker>, delta: usize) -> Result<(), BrewError> {
        let slab_size = budget.engine.slab_bytes;
        let fast_threshold = slab_size / 2;

        // Large allocations or non-normal pressure bypass slab caching.
        if delta > fast_threshold || slab_size == 0 {
            return budget.try_reserve_global(delta, AllocationPriority::Normal);
        }

        // Switch active budget if the thread moved to a different QueryBudget/PoolBudget.
        let same_budget = self
            .active_budget
            .as_ref()
            .is_some_and(|active| Arc::ptr_eq(active, budget));
        if !same_budget {
            self.flush();
            self.active_budget = Some(Arc::clone(budget));
            self.slab_size = slab_size;
        }

        // Lock-free fast path: satisfy directly from local cached bytes (zero global atomics).
        if self.cached_bytes >= delta {
            self.cached_bytes -= delta;
            return Ok(());
        }

        // Slow path: try a speculative batch refill (`slab_size`) if engine pressure is Normal
        // and adding `slab_size` stays strictly below the 75% soft watermark.
        let borrow = slab_size.max(delta);
        if budget.try_reserve_slab_speculative(borrow) {
            self.cached_bytes += borrow - delta;
            return Ok(());
        }

        // Near watermark or tight per-query budget: borrow only the exact deficit needed.
        let deficit = delta - self.cached_bytes;
        budget.try_reserve_global(deficit, AllocationPriority::Normal)?;
        self.cached_bytes = 0;
        Ok(())
    }

    fn release(&mut self, budget: &Arc<MemoryTracker>, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let slab_size = budget.engine.slab_bytes;
        let fast_threshold = slab_size / 2;

        // Under Soft/Hard/Critical pressure, immediately return bytes to global ledger so
        // waiting reclaimers observe freed capacity with zero hoarding.
        if bytes > fast_threshold
            || slab_size == 0
            || budget.engine.pressure() != MemoryPressure::Normal
        {
            // Also flush any cached bytes on this budget when pressure rises.
            if self
                .active_budget
                .as_ref()
                .is_some_and(|active| Arc::ptr_eq(active, budget))
                && budget.engine.pressure() != MemoryPressure::Normal
            {
                self.flush();
            }
            budget.release_global(bytes);
            return;
        }

        let same_budget = self
            .active_budget
            .as_ref()
            .is_some_and(|active| Arc::ptr_eq(active, budget));
        if !same_budget {
            budget.release_global(bytes);
            return;
        }

        self.cached_bytes = self.cached_bytes.saturating_add(bytes);
        let high_water = slab_size.saturating_mul(2);
        if self.cached_bytes > high_water {
            self.cached_bytes -= slab_size;
            budget.release_global(slab_size);
        }
    }
}

impl Drop for ThreadLocalSlab {
    fn drop(&mut self) {
        self.flush();
    }
}

thread_local! {
    static THREAD_LOCAL_SLAB: RefCell<ThreadLocalSlab> = const { RefCell::new(ThreadLocalSlab::new()) };
}

/// Flushes any bytes cached in the current OS thread's `ThreadLocalSlab` back to the global ledger.
pub fn flush_current_thread_slab() {
    let _ = THREAD_LOCAL_SLAB.try_with(|cell| {
        if let Ok(mut slab) = cell.try_borrow_mut() {
            slab.flush();
        }
    });
}

/// Returns the number of pre-borrowed bytes currently cached in the current thread's `ThreadLocalSlab`.
pub fn current_thread_slab_cached_bytes() -> usize {
    THREAD_LOCAL_SLAB
        .try_with(|cell| cell.borrow().cached_bytes)
        .unwrap_or(0)
}

/// RAII memory reservation handle bound to a pool, query or operator [`MemoryTracker`].
///
/// Guarantees 100% deterministic ledger return on [`Self::release`] or [`Drop`], lock-free
/// small-delta growth/shrink via `ThreadLocalSlab`, and zero-spike atomic ownership transfer
/// via [`Self::transfer_to`] / [`Self::transfer_bytes_to`].
#[derive(Debug)]
pub struct MemoryReservation {
    tracker: Arc<MemoryTracker>,
    reserved_bytes: usize,
    priority: AllocationPriority,
}

impl MemoryReservation {
    pub fn tracker(&self) -> &Arc<MemoryTracker> {
        &self.tracker
    }

    /// Bytes currently held by this reservation.
    #[inline]
    pub fn reserved_bytes(&self) -> usize {
        self.reserved_bytes
    }

    /// Owning [`BudgetDomain`].
    #[inline]
    pub fn domain(&self) -> BudgetDomain {
        self.tracker.domain
    }

    /// Allocation priority of this reservation.
    #[inline]
    pub fn priority(&self) -> AllocationPriority {
        self.priority
    }

    /// Attempts to grow this reservation by `delta` bytes without blocking.
    ///
    /// Fails with [`brew_common::ErrorKind::ResourceExhausted`] (`SQLSTATE 53200`) if either
    /// the local budget, parent pool, or engine ceiling would be exceeded; existing reserved
    /// bytes remain untouched on failure.
    pub fn try_grow(&mut self, delta: usize) -> Result<(), BrewError> {
        if delta == 0 {
            return Ok(());
        }

        let budget = self.tracker.limit_owner();
        match self.priority {
            AllocationPriority::Normal => {
                let res = THREAD_LOCAL_SLAB.try_with(|cell| {
                    if let Ok(mut slab) = cell.try_borrow_mut() {
                        slab.try_reserve(budget, delta)
                    } else {
                        budget.try_reserve_global(delta, AllocationPriority::Normal)
                    }
                });
                match res {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => {
                        // Flush our own thread-local slab in case this thread was holding idle
                        // slack from the same or another budget, then retry once.
                        flush_current_thread_slab();
                        budget
                            .try_reserve_global(delta, AllocationPriority::Normal)
                            .map_err(|_| err)?;
                    }
                    Err(_) => {
                        budget.try_reserve_global(delta, AllocationPriority::Normal)?;
                    }
                }
            }
            AllocationPriority::CriticalCommit => {
                budget.try_reserve_global(delta, AllocationPriority::CriticalCommit)?;
            }
        }

        self.tracker.add_operator_bytes(delta);
        self.reserved_bytes = self.reserved_bytes.saturating_add(delta);
        self.tracker.check_post_reserve_pressure(delta);
        Ok(())
    }

    /// Grows this reservation by `delta` bytes, coordinating soft reclaim (`75%`) and
    /// `SpillHandle` reclamation (`85%` / `92%` / per-query limit) up to `timeout`.
    ///
    /// Never over-commits: returns `Ok(())` only after sufficient bytes are actually freed
    /// and reserved. Returns [`brew_common::ErrorKind::ResourceExhausted`] (`SQLSTATE 53200`)
    /// if `timeout` expires without freeing enough capacity.
    pub fn grow_or_reclaim(&mut self, delta: usize, timeout: Duration) -> Result<(), BrewError> {
        if delta == 0 {
            return Ok(());
        }
        if self.try_grow(delta).is_ok() {
            return Ok(());
        }

        flush_current_thread_slab();
        if self.try_grow(delta).is_ok() {
            return Ok(());
        }

        let deadline = Instant::now() + timeout;
        let budget = self.tracker.limit_owner().clone();
        let engine = &budget.engine;

        loop {
            // 1. Always attempt low-cost 3-step soft reclaim if engine is constrained.
            let engine_ceiling = engine.ceiling_for(self.priority);
            let engine_used = engine.used_bytes.load(Ordering::Acquire);
            let engine_constrained = engine_used.saturating_add(delta) > engine_ceiling;

            if engine_constrained {
                let deficit = engine_used
                    .saturating_add(delta)
                    .saturating_sub(engine_ceiling);
                let _ = engine.run_soft_reclaim(deficit);
            }

            // 2. Dispatch SpillHandle reclaim: local query first if per-query limit is hit,
            //    otherwise cross-query ranked by excess over fair share.
            let local_constrained =
                budget.used_bytes().saturating_add(delta) > budget.limit_bytes();
            if local_constrained {
                let deficit = budget
                    .used_bytes()
                    .saturating_add(delta)
                    .saturating_sub(budget.limit_bytes());
                engine.spill_triggers_total.fetch_add(1, Ordering::Relaxed);
                let _ = budget.dispatch_local_spill(deficit, 2);
            } else if engine_constrained {
                let deficit = engine
                    .used_bytes
                    .load(Ordering::Acquire)
                    .saturating_add(delta)
                    .saturating_sub(engine_ceiling);
                if deficit > 0 {
                    let _ = engine.trigger_cross_query_spill(deficit, 2);
                }
            }

            // 3. Re-attempt immediately in case hooks/spill handles released synchronously.
            if self.try_grow(delta).is_ok() {
                return Ok(());
            }

            // 4. Bounded wait on reclaim condition variable until another thread frees memory.
            let now = Instant::now();
            if now >= deadline {
                engine
                    .hard_limit_rejects_total
                    .fetch_add(1, Ordering::Relaxed);
                return Err(budget.attach_error_context(
                    BrewError::memory_limit_exceeded(format!(
                        "memory reclaim timed out after {}ms on {:?}: requested={delta}, budget_used={}/{}, engine_used={}/{}",
                        timeout.as_millis(),
                        budget.domain,
                        budget.used_bytes(),
                        budget.limit_bytes(),
                        engine.used_bytes.load(Ordering::Acquire),
                        engine_ceiling,
                    )),
                ));
            }

            let wait_slice = deadline
                .saturating_duration_since(now)
                .min(crate::constants::memory::RECLAIM_WAIT_STEP);
            let guard = engine
                .reclaim_mutex
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let _ = engine
                .reclaim_cvar
                .wait_timeout(guard, wait_slice)
                .unwrap_or_else(|poisoned| poisoned.into_inner());

            if self.try_grow(delta).is_ok() {
                return Ok(());
            }
        }
    }

    /// Returns `bytes` from this reservation back to its owning budget.
    pub fn shrink(&mut self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        debug_assert!(
            bytes <= self.reserved_bytes,
            "cannot shrink {bytes} bytes from reservation holding {}",
            self.reserved_bytes
        );
        let to_release = bytes.min(self.reserved_bytes);
        self.reserved_bytes -= to_release;
        self.return_bytes(to_release);
    }

    /// Releases all remaining bytes held by this reservation immediately.
    pub fn release(&mut self) {
        let remaining = std::mem::take(&mut self.reserved_bytes);
        if remaining > 0 {
            self.return_bytes(remaining);
        }
    }

    /// Atomically transfers ownership and accounting of all bytes in this reservation to `target`.
    ///
    /// Guarantees **strictly zero transient doubling or fluctuation** on `EngineBudget.used_bytes`:
    /// `EngineBudget.used_bytes` is never incremented or decremented during same-engine transfer.
    /// On failure (e.g. `target` budget limit exceeded), `self` remains completely unchanged.
    pub fn transfer_to(&mut self, target: &Arc<MemoryTracker>) -> Result<(), BrewError> {
        if Arc::ptr_eq(&self.tracker, target) {
            return Ok(());
        }
        if !Arc::ptr_eq(&self.tracker.engine, &target.engine) {
            return Err(BrewError::invalid_input(
                "cannot transfer MemoryReservation across different MemoryManager instances",
            ));
        }

        let bytes = self.reserved_bytes;
        if bytes == 0 {
            self.tracker = Arc::clone(target);
            return Ok(());
        }

        transfer_accounting(&self.tracker, target, bytes)?;
        self.tracker = Arc::clone(target);
        Ok(())
    }

    /// Atomically splits `bytes` out of this reservation into a new [`MemoryReservation`]
    /// owned by `target`, with **zero transient spike** on `EngineBudget.used_bytes`.
    pub fn transfer_bytes_to(
        &mut self,
        bytes: usize,
        target: &Arc<MemoryTracker>,
    ) -> Result<MemoryReservation, BrewError> {
        if bytes > self.reserved_bytes {
            return Err(BrewError::invalid_input(format!(
                "cannot transfer {bytes} bytes from reservation holding {} bytes",
                self.reserved_bytes
            )));
        }
        if !Arc::ptr_eq(&self.tracker.engine, &target.engine) {
            return Err(BrewError::invalid_input(
                "cannot transfer MemoryReservation across different MemoryManager instances",
            ));
        }
        if bytes == 0 {
            return Ok(target.empty_reservation(self.priority));
        }

        if !Arc::ptr_eq(&self.tracker, target) {
            transfer_accounting(&self.tracker, target, bytes)?;
        }
        self.reserved_bytes -= bytes;

        Ok(MemoryReservation {
            tracker: Arc::clone(target),
            reserved_bytes: bytes,
            priority: self.priority,
        })
    }

    fn return_bytes(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        if self.tracker.limit_bytes.is_none() {
            self.tracker.sub_local(bytes);
        }
        let budget = self.tracker.limit_owner();
        match self.priority {
            AllocationPriority::Normal => {
                let handled = THREAD_LOCAL_SLAB.try_with(|cell| {
                    if let Ok(mut slab) = cell.try_borrow_mut() {
                        slab.release(budget, bytes);
                        true
                    } else {
                        false
                    }
                });
                if !matches!(handled, Ok(true)) {
                    budget.release_global(bytes);
                }
            }
            AllocationPriority::CriticalCommit => {
                budget.release_global(bytes);
            }
        }
    }
}

impl Drop for MemoryReservation {
    fn drop(&mut self) {
        self.release();
    }
}

/// Transfers `bytes` of accounting from `source` to `target` within the SAME `EngineBudget`
/// without ever touching `EngineBudget.used_bytes` (zero transient doubling/spike).
fn transfer_accounting(
    source: &Arc<MemoryTracker>,
    target: &Arc<MemoryTracker>,
    bytes: usize,
) -> Result<(), BrewError> {
    let from = source.limit_owner();
    let to = target.limit_owner();
    // At most two capped nodes below the engine. All common ancestors
    // retain the same charge, even when one endpoint is the query pool.
    let mut charged: Option<&MemoryTracker> = None;
    for node in to.exclusive_path(from) {
        if let Err(err) = node.try_add_local(bytes) {
            if let Some(previous) = charged {
                previous.sub_local(bytes);
            }
            return Err(target.attach_error_context(err));
        }
        charged = Some(node);
    }
    target.add_operator_bytes(bytes);
    if source.limit_bytes.is_none() {
        source.sub_local(bytes);
    }
    for node in from.exclusive_path(to) {
        node.sub_local(bytes);
    }
    Ok(())
}

/// Unified single-node memory manager implementing the 3-level budget tree,
/// `ThreadLocalSlab`, atomic `transfer_to`, 4-stage watermarks, `8% ReservedHeadroom`,
/// and `SpillHandle` reclamation (`docs/zh/design/runtime.md` §4).
#[derive(Debug, Clone)]
pub struct MemoryManager {
    engine: Arc<EngineBudgetInner>,
    query_pool: Arc<MemoryTracker>,
    buffer_manager_pool: Arc<MemoryTracker>,
    meta_store_pool: Arc<MemoryTracker>,
    io_buffer_pool: Arc<MemoryTracker>,
    background_pool: Arc<MemoryTracker>,
}

impl MemoryManager {
    /// Engine-wide managed capacities, independent of reservation slab balances.
    pub fn allocation_stats(&self) -> AllocationStats {
        self.engine.managed.snapshot()
    }

    /// Constructs a validated [`MemoryManager`] from [`MemoryManagerConfig`].
    pub fn new(cfg: MemoryManagerConfig) -> Result<Self, BrewError> {
        cfg.validate()?;

        let engine = Arc::new(EngineBudgetInner {
            limit_bytes: cfg.engine_limit_bytes,
            slab_bytes: cfg.thread_slab_bytes,
            default_query_limit_bytes: AtomicUsize::new(cfg.default_query_limit_bytes),
            reclaim_timeout_ms: AtomicU64::new(cfg.reclaim_timeout.as_millis() as u64),
            watermarks: RwLock::new(cfg.watermarks),
            used_bytes: AtomicUsize::new(0),
            peak_used_bytes: AtomicUsize::new(0),
            managed: AllocationCounters::default(),
            soft_reclaim_triggers_total: AtomicU64::new(0),
            spill_triggers_total: AtomicU64::new(0),
            spilled_bytes_total: AtomicU64::new(0),
            reclaimed_bytes_total: AtomicU64::new(0),
            hard_limit_rejects_total: AtomicU64::new(0),
            global_cas_ops_total: AtomicU64::new(0),
            next_hook_id: AtomicU64::new(1),
            soft_reclaim_hooks: RwLock::new(Vec::new()),
            active_queries: RwLock::new(HashMap::new()),
            reclaim_mutex: Mutex::new(()),
            reclaim_cvar: Condvar::new(),
        });

        let limit = cfg.engine_limit_bytes;
        let query_pool = MemoryTracker::new(
            Arc::clone(&engine),
            None,
            BudgetDomain::QueryPool,
            Some(limit),
        );
        let buffer_manager_pool = MemoryTracker::new(
            Arc::clone(&engine),
            None,
            BudgetDomain::BufferManager,
            Some(limit),
        );
        let meta_store_pool = MemoryTracker::new(
            Arc::clone(&engine),
            None,
            BudgetDomain::MetaStore,
            Some(limit),
        );
        let io_buffer_pool = MemoryTracker::new(
            Arc::clone(&engine),
            None,
            BudgetDomain::IoBuffer,
            Some(limit),
        );
        let background_pool = MemoryTracker::new(
            Arc::clone(&engine),
            None,
            BudgetDomain::Background,
            Some(limit),
        );

        Ok(Self {
            engine,
            query_pool,
            buffer_manager_pool,
            meta_store_pool,
            io_buffer_pool,
            background_pool,
        })
    }

    /// Constructs a [`MemoryManager`] directly from a [`MemoryOptions`].
    pub fn from_options(cfg: &MemoryOptions, available_bytes: usize) -> Result<Self, BrewError> {
        Self::new(cfg.memory_manager_config(available_bytes)?)
    }

    /// Returns the Level-2 [`MemoryTracker`] (`PoolBudget`) for a system pool domain.
    pub fn pool_budget(&self, domain: BudgetDomain) -> Result<Arc<MemoryTracker>, BrewError> {
        match domain {
            BudgetDomain::QueryPool => Ok(Arc::clone(&self.query_pool)),
            BudgetDomain::BufferManager => Ok(Arc::clone(&self.buffer_manager_pool)),
            BudgetDomain::MetaStore => Ok(Arc::clone(&self.meta_store_pool)),
            BudgetDomain::IoBuffer => Ok(Arc::clone(&self.io_buffer_pool)),
            BudgetDomain::Background => Ok(Arc::clone(&self.background_pool)),
            BudgetDomain::Query(qid) => self.query_budget(qid).ok_or_else(|| {
                BrewError::not_found(format!("query budget for {qid} does not exist"))
            }),
        }
    }

    /// Configures the byte cap for a Level-2 `PoolBudget`.
    pub fn set_pool_limit(
        &self,
        domain: BudgetDomain,
        limit_bytes: usize,
    ) -> Result<(), BrewError> {
        if matches!(domain, BudgetDomain::Query(_)) {
            return Err(BrewError::invalid_input(
                "use MemoryTracker::set_limit_bytes on a QueryBudget instead of set_pool_limit",
            ));
        }
        let pool = self.pool_budget(domain)?;
        pool.set_limit_bytes(limit_bytes)
    }

    /// Creates (or returns an existing live) Level-3 `QueryBudget` parented under `QueryPool`.
    pub fn create_query_budget(
        &self,
        query_id: QueryId,
        limit_bytes: Option<usize>,
    ) -> Result<Arc<MemoryTracker>, BrewError> {
        let effective_limit = match limit_bytes {
            Some(0) => {
                return Err(BrewError::invalid_input(
                    "per-query memory limit_bytes must be > 0",
                ));
            }
            Some(limit) => limit,
            None => self
                .engine
                .default_query_limit_bytes
                .load(Ordering::Relaxed)
                .min(self.engine.hard_limit_bytes().max(1)),
        };

        let mut queries = self
            .engine
            .active_queries
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // Lazily prune dead weak entries to prevent map growth across long uptimes.
        queries.retain(|_, weak| weak.strong_count() > 0);

        if let Some(existing) = queries.get(&query_id).and_then(Weak::upgrade) {
            return Ok(existing);
        }

        let node = MemoryTracker::new(
            Arc::clone(&self.engine),
            Some(Arc::clone(&self.query_pool)),
            BudgetDomain::Query(query_id),
            Some(effective_limit),
        );
        queries.insert(query_id, Arc::downgrade(&node));
        Ok(node)
    }

    /// Looks up a currently live `QueryBudget` by [`QueryId`].
    pub fn query_budget(&self, query_id: QueryId) -> Option<Arc<MemoryTracker>> {
        let queries = self
            .engine
            .active_queries
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        queries.get(&query_id).and_then(Weak::upgrade)
    }

    /// Explicitly unregisters a `QueryBudget` from active tracking.
    pub fn remove_query_budget(&self, query_id: QueryId) {
        let mut queries = self
            .engine
            .active_queries
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        queries.remove(&query_id);
    }

    /// Registers a low-cost [`SoftReclaimHook`] executed in [`SoftReclaimStage`] order at `>= 75%`.
    pub fn register_soft_reclaim_hook(&self, hook: Arc<dyn SoftReclaimHook>) -> SoftReclaimGuard {
        let id = self.engine.next_hook_id.fetch_add(1, Ordering::Relaxed);
        let mut hooks = self
            .engine
            .soft_reclaim_hooks
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        hooks.push(SoftReclaimEntry { id, hook });
        SoftReclaimGuard {
            engine: Arc::clone(&self.engine),
            id,
        }
    }

    /// Dynamically updates the 4-stage [`MemoryWatermarks`] after validating invariant V1.
    pub fn update_watermarks(&self, watermarks: MemoryWatermarks) -> Result<(), BrewError> {
        watermarks.validate()?;
        let mut guard = self
            .engine
            .watermarks
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = watermarks;
        Ok(())
    }

    /// Flushes the calling OS thread's `ThreadLocalSlab` back to the global ledger.
    pub fn flush_current_thread_slab() {
        flush_current_thread_slab();
    }

    /// Total hard byte ceiling of `EngineBudget` (including `ReservedHeadroom`).
    #[inline]
    pub fn limit_bytes(&self) -> usize {
        self.engine.limit_bytes
    }

    /// Hard watermark byte ceiling for `Normal` allocations (`92%` by default).
    #[inline]
    pub fn hard_limit_bytes(&self) -> usize {
        self.engine.hard_limit_bytes()
    }

    /// Bytes protected as `ReservedHeadroom` (`8%` by default) for `CriticalCommit`.
    #[inline]
    pub fn reserved_headroom_bytes(&self) -> usize {
        self.engine.reserved_headroom_bytes()
    }

    /// Total bytes currently accounted across all pools, queries, and active slabs.
    #[inline]
    pub fn used_bytes(&self) -> usize {
        self.engine.used_bytes.load(Ordering::Acquire)
    }

    /// Peak total bytes ever accounted on `EngineBudget`.
    #[inline]
    pub fn peak_used_bytes(&self) -> usize {
        self.engine.peak_used_bytes.load(Ordering::Relaxed)
    }

    /// Bytes currently consumed inside the `ReservedHeadroom` zone above the hard watermark.
    #[inline]
    pub fn headroom_used_bytes(&self) -> usize {
        self.used_bytes()
            .saturating_sub(self.engine.hard_limit_bytes())
    }

    /// Current 4-stage [`MemoryPressure`] classification.
    #[inline]
    pub fn pressure(&self) -> MemoryPressure {
        self.engine.pressure()
    }

    /// Current active [`MemoryWatermarks`].
    #[inline]
    pub fn watermarks(&self) -> MemoryWatermarks {
        self.engine.watermarks()
    }

    /// Captures a complete point-in-time observability snapshot.
    pub fn metrics_snapshot(&self) -> MemoryMetricsSnapshot {
        let used = self.used_bytes();
        let wm = self.engine.watermarks();
        let limit = self.engine.limit_bytes;
        let hard = wm.hard_limit_bytes(limit);
        MemoryMetricsSnapshot {
            engine_limit_bytes: limit,
            soft_limit_bytes: wm.soft_limit_bytes(limit),
            spill_limit_bytes: wm.spill_limit_bytes(limit),
            hard_limit_bytes: hard,
            reserved_headroom_bytes: wm.reserved_headroom_bytes(limit),
            used_bytes: used,
            peak_used_bytes: self.peak_used_bytes(),
            managed: self.allocation_stats(),
            headroom_used_bytes: used.saturating_sub(hard),
            pressure: wm.pressure_for(used, limit),
            active_queries: self.engine.live_query_count(),
            soft_reclaim_triggers_total: self
                .engine
                .soft_reclaim_triggers_total
                .load(Ordering::Relaxed),
            spill_triggers_total: self.engine.spill_triggers_total.load(Ordering::Relaxed),
            spilled_bytes_total: self.engine.spilled_bytes_total.load(Ordering::Relaxed),
            reclaimed_bytes_total: self.engine.reclaimed_bytes_total.load(Ordering::Relaxed),
            hard_limit_rejects_total: self.engine.hard_limit_rejects_total.load(Ordering::Relaxed),
            global_cas_ops_total: self.engine.global_cas_ops_total.load(Ordering::Relaxed),
            pools: vec![
                self.query_pool.snapshot(),
                self.buffer_manager_pool.snapshot(),
                self.meta_store_pool.snapshot(),
                self.io_buffer_pool.snapshot(),
                self.background_pool.snapshot(),
            ],
        }
    }
}
