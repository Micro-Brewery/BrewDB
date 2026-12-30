//! One reservation and allocation tree. The manager coordinates admission,
//! while every owner retains the path needed to release its own bytes.

use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock, Weak};
use std::time::{Duration, Instant};

use brew_common::{BrewError, ConfigExtension, QueryId};

use crate::config::MemoryManagerConfig;

/// Four-stage engine memory pressure classification (`docs/zh/design/runtime.md` §4.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MemoryPressure {
    /// `< 75%` (default): normal operation with elastic thread-local slab caching.
    Normal,
    /// `75%..85%` (default): stops idle borrowing and triggers 3-step low-cost reclaim.
    Reclaim,
    /// `85%..92%` (default): triggers active cross-query `SpillHandle` reclamation.
    Spill,
    /// `>= 92%` (default): normal allocations are rejected after bounded wait;
    /// remaining `8%` `ReservedHeadroom` is exclusively reserved for `CriticalCommit`.
    Critical,
}

/// Built-in memory pools. Each has exactly one tracker in its manager.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MemoryPool {
    Queries,
    BufferManager,
    MetaStore,
    IoBuffer,
    Background,
}

/// Attribution in the tracker tree. Operator identity is the tracker itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MemoryScope {
    Engine,
    Pool(MemoryPool),
    Query(QueryId),
    Operator,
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
    manager: Weak<MemoryManager>,
    hook: Arc<dyn SoftReclaimHook>,
}

impl fmt::Debug for SoftReclaimGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SoftReclaimGuard").finish_non_exhaustive()
    }
}

impl Drop for SoftReclaimGuard {
    fn drop(&mut self) {
        if let Some(manager) = self.manager.upgrade() {
            unregister(&manager.soft_reclaim_hooks, &self.hook);
        }
    }
}

/// Reclamation request dispatched to a spillable operator's [`SpillHandle`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReclaimRequest {
    /// Target number of bytes to spill/free.
    pub target_bytes: usize,
    /// Escalating urgency (`1` at `Spill` / `85%`, `2` at `Critical` / `92%` or per-query cap).
    pub urgency: u8,
}

/// Callback registered by spillable operators on their owning [`MemoryTracker`] (`query tracker`).
pub trait SpillHandle: Send + Sync {
    /// Approximate bytes currently spillable by this operator.
    fn spillable_bytes(&self) -> usize;

    /// Requests the operator to spill and release memory (synchronously or at its next safe point).
    fn request_reclaim(&self, req: ReclaimRequest);
}

/// RAII handle that automatically unregisters a [`SpillHandle`] when dropped.
pub struct SpillHandleGuard {
    tracker: Arc<MemoryTracker>,
    handle: Arc<dyn SpillHandle>,
}

impl fmt::Debug for SpillHandleGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SpillHandleGuard")
            .field("scope", &self.tracker.scope)
            .finish()
    }
}

impl Drop for SpillHandleGuard {
    fn drop(&mut self) {
        unregister(&self.tracker.spill_handles, &self.handle);
    }
}

// Guards keep callbacks alive. Registries cannot retain a callback that
// itself holds a reservation or manager. Take strong references for dispatch
// and release the lock before entering user code, including spillable_bytes.
fn unregister<T: ?Sized>(registry: &RwLock<Vec<Weak<T>>>, handle: &Arc<T>) {
    let mut entries = registry.write().unwrap_or_else(|e| e.into_inner());
    if let Some(pos) = entries
        .iter()
        .position(|entry| entry.ptr_eq(&Arc::downgrade(handle)))
    {
        entries.swap_remove(pos);
    }
}

fn callbacks<T: ?Sized>(registry: &RwLock<Vec<Weak<T>>>) -> Vec<Arc<T>> {
    registry
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .filter_map(Weak::upgrade)
        .collect()
}

// A thread picks a stripe once, even outside WorkerPool. Collisions are safe.
// The stripe owns no credit and needs no flush on thread exit or task migration.
thread_local! {
    static ALLOCATION_WRITER: usize = {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        NEXT.fetch_add(1, Ordering::Relaxed)
    };
}

#[repr(align(64))]
#[derive(Debug, Default)]
struct AllocationShard {
    allocated: AtomicU64,
    freed: AtomicU64,
    transferred_in: AtomicU64,
    transferred_out: AtomicU64,
}

/// Byte counters sampled independently. At quiescence live = allocated + in - freed - out.
/// Capacity is the requested layout size, excluding allocator overhead and metadata.
/// Concurrent samples can mix different instants and must never drive admission.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct AllocationStats {
    pub live_bytes: usize,
    pub allocated_bytes: u64,
    pub freed_bytes: u64,
    pub transferred_in_bytes: u64,
    pub transferred_out_bytes: u64,
}

struct AllocationCounters(Box<[AllocationShard]>);

impl AllocationCounters {
    fn new(scope: MemoryScope) -> Self {
        use crate::constants::memory::{QUERY_SHARDS, SHARED_SHARDS};
        let count = match scope {
            MemoryScope::Engine | MemoryScope::Pool(_) => SHARED_SHARDS,
            MemoryScope::Query(_) => QUERY_SHARDS,
            MemoryScope::Operator => 1,
        };
        Self((0..count).map(|_| AllocationShard::default()).collect())
    }

    fn shard(&self, writer: usize) -> &AllocationShard {
        &self.0[writer & (self.0.len() - 1)]
    }

    fn snapshot(&self) -> AllocationStats {
        let mut stats = AllocationStats::default();
        for shard in &self.0 {
            stats.allocated_bytes = stats
                .allocated_bytes
                .wrapping_add(shard.allocated.load(Ordering::Relaxed));
            stats.freed_bytes = stats
                .freed_bytes
                .wrapping_add(shard.freed.load(Ordering::Relaxed));
            stats.transferred_in_bytes = stats
                .transferred_in_bytes
                .wrapping_add(shard.transferred_in.load(Ordering::Relaxed));
            stats.transferred_out_bytes = stats
                .transferred_out_bytes
                .wrapping_add(shard.transferred_out.load(Ordering::Relaxed));
        }
        // A remote free can have no matching allocation in its stripe. Sum first,
        // preserving the counters' modulo arithmetic over long process lifetimes.
        // Clamp a transient negative sample instead of reporting exabytes.
        let live = stats
            .allocated_bytes
            .wrapping_add(stats.transferred_in_bytes)
            .wrapping_sub(stats.freed_bytes)
            .wrapping_sub(stats.transferred_out_bytes) as i64;
        stats.live_bytes = usize::try_from(live.max(0)).unwrap_or(usize::MAX);
        stats
    }
}

/// Point-in-time snapshot of a single [`MemoryTracker`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryTrackerSnapshot {
    pub scope: MemoryScope,
    pub limit_bytes: Option<usize>,
    pub reserved_bytes: usize,
    pub peak_reserved_bytes: usize,
    pub managed: AllocationStats,
}

/// Point-in-time observability snapshot of the entire [`MemoryManager`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryMetricsSnapshot {
    pub root: MemoryTrackerSnapshot,
    pub soft_limit_bytes: usize,
    pub spill_limit_bytes: usize,
    pub hard_limit_bytes: usize,
    pub reserved_headroom_bytes: usize,
    pub headroom_used_bytes: usize,
    pub pressure: MemoryPressure,
    pub active_queries: usize,
    pub soft_reclaim_triggers_total: u64,
    pub spill_triggers_total: u64,
    pub spilled_bytes_total: u64,
    pub reclaimed_bytes_total: u64,
    pub hard_limit_rejects_total: u64,
    pub root_updates_total: u64,
    pub pools: Vec<MemoryTrackerSnapshot>,
}

/// Owns admission policy, pools and weak registrations. A tracker keeps its
/// ancestors alive independently so releasing credit never requires a manager.
pub struct MemoryManager {
    root: Arc<MemoryTracker>,
    pools: [Arc<MemoryTracker>; 5],
    slab_bytes: usize,
    config: RwLock<MemoryManagerConfig>,
    soft_reclaim_triggers_total: AtomicU64,
    spill_triggers_total: AtomicU64,
    spilled_bytes_total: AtomicU64,
    reclaimed_bytes_total: AtomicU64,
    hard_limit_rejects_total: AtomicU64,
    root_updates_total: AtomicU64,

    soft_reclaim_hooks: RwLock<Vec<Weak<dyn SoftReclaimHook>>>,
    active_queries: RwLock<HashMap<QueryId, Weak<MemoryTracker>>>,

    #[cfg(feature = "keg")]
    last_cache_cleanup: Mutex<Option<(Instant, MemoryPressure)>>,
    reclaim_mutex: Mutex<()>,
    reclaim_cvar: Condvar,
}

impl fmt::Debug for MemoryManager {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryManager")
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl MemoryManager {
    pub fn engine_limit_bytes(&self) -> usize {
        self.root
            .limit_bytes()
            .expect("engine has a configured limit")
    }

    /// Read one consistent version and release the lock before callbacks.
    pub fn config(&self) -> MemoryManagerConfig {
        self.config
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn pressure(&self) -> MemoryPressure {
        self.config()
            .pressure_for(self.root.reserved_bytes(), self.engine_limit_bytes())
    }

    fn ceiling_for(&self, priority: AllocationPriority, config: &MemoryManagerConfig) -> usize {
        let limit = self.engine_limit_bytes();
        match priority {
            AllocationPriority::Normal => config.hard_limit_bytes(limit),
            AllocationPriority::CriticalCommit => limit,
        }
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
        let mut hooks = callbacks(&self.soft_reclaim_hooks);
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
    fn trigger_cross_query_spill(
        &self,
        target_bytes: usize,
        urgency: u8,
        hard_limit: usize,
    ) -> bool {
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
        let fair_share = (hard_limit / active_count).max(1);

        let mut candidates: Vec<(f64, usize, Arc<MemoryTracker>)> = queries
            .into_iter()
            .filter_map(|node| {
                let spillable = node.total_spillable_bytes();
                if spillable == 0 {
                    return None;
                }
                let used = node.reserved_bytes();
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

    // Process mappings have no logical owner. Keep this out of every
    // reclaimed-byte total, admission decision and spill target.
    #[cfg(feature = "keg")]
    fn clean_mapping_cache(&self, pressure: MemoryPressure, target: usize, before: Option<usize>) {
        use crate::KegAllocator;
        if pressure == MemoryPressure::Normal {
            return;
        }
        let cached = KegAllocator::cached_bytes();
        if cached == 0 {
            return;
        }
        {
            let mut last = self
                .last_cache_cleanup
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            // Coalesce repeated maintenance within one reclaim wait step.
            // Escalation and mappings returned by callbacks get a fresh pass.
            if last.is_some_and(|(when, level)| {
                pressure <= level
                    && when.elapsed() < crate::constants::memory::RECLAIM_WAIT_STEP
                    && before.is_none_or(|old| cached <= old)
            }) {
                return;
            }
            *last = Some((Instant::now(), pressure));
        }
        match pressure {
            MemoryPressure::Reclaim => {
                KegAllocator::trim(target);
            }
            MemoryPressure::Spill | MemoryPressure::Critical => {
                KegAllocator::purge();
            }
            MemoryPressure::Normal => {}
        }
    }

    /// Runs best-effort watermark-driven maintenance after a successful reservation.
    fn check_post_reserve_pressure(&self, delta: usize, config: &MemoryManagerConfig) {
        let used = self.root.reserved_bytes();
        let limit = self.engine_limit_bytes();
        let pressure = config.pressure_for(used, limit);
        let threshold = match pressure {
            MemoryPressure::Normal => return,
            MemoryPressure::Reclaim => config.soft_limit_bytes(limit),
            MemoryPressure::Spill | MemoryPressure::Critical => config.spill_limit_bytes(limit),
        };
        let target = used.saturating_sub(threshold).max(delta);
        #[cfg(feature = "keg")]
        let before = crate::KegAllocator::cached_bytes();
        let freed = self.run_soft_reclaim(target);
        if pressure >= MemoryPressure::Spill && freed < target {
            let urgency = if pressure == MemoryPressure::Critical {
                2
            } else {
                1
            };
            self.trigger_cross_query_spill(target - freed, urgency, config.hard_limit_bytes(limit));
        }
        #[cfg(feature = "keg")]
        self.clean_mapping_cache(pressure, target, Some(before));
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

#[derive(Clone, Copy)]
enum Admission<'a> {
    Reserve(&'a MemoryManager, usize),
    Refill(&'a MemoryManager, usize),
    Transfer(&'a MemoryTracker),
}

/// One accounting node, from the engine root to an optional operator leaf.
pub struct MemoryTracker {
    manager: Weak<MemoryManager>,
    parent: Option<Arc<MemoryTracker>>,
    scope: MemoryScope,
    limit_bytes: Option<AtomicUsize>,
    reserved_bytes: AtomicUsize,
    peak_reserved_bytes: AtomicUsize,
    managed: AllocationCounters,
    spill_handles: RwLock<Vec<Weak<dyn SpillHandle>>>,
}

impl fmt::Debug for MemoryTracker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryTracker")
            .field("scope", &self.scope)
            .field("limit_bytes", &self.limit_bytes())
            .field(
                "reserved_bytes",
                &self.reserved_bytes.load(Ordering::Relaxed),
            )
            .field(
                "peak_reserved_bytes",
                &self.peak_reserved_bytes.load(Ordering::Relaxed),
            )
            .finish()
    }
}

impl MemoryTracker {
    /// Managed capacities attributed to this node, including its children.
    pub fn allocation_stats(&self) -> AllocationStats {
        self.managed.snapshot()
    }

    /// A statistics-only leaf shares its parent's slab and spill handles.
    pub fn operator_tracker(self: &Arc<Self>) -> Arc<Self> {
        self.slab_owner().child(MemoryScope::Operator, None)
    }

    fn slab_owner(self: &Arc<Self>) -> &Arc<Self> {
        if self.scope == MemoryScope::Operator {
            self.parent.as_ref().expect("operator has a parent")
        } else {
            self
        }
    }

    pub fn parent(&self) -> Option<&Arc<Self>> {
        self.parent.as_ref()
    }

    fn manager(&self) -> Result<Arc<MemoryManager>, BrewError> {
        self.manager.upgrade().ok_or_else(|| {
            self.attach_error_context(BrewError::cancelled("memory manager has shut down"))
        })
    }

    fn path(&self) -> impl Iterator<Item = &Self> {
        std::iter::successors(Some(self), |node| node.parent.as_deref())
    }

    fn until<'a>(&'a self, stop: Option<&'a Self>) -> impl Iterator<Item = &'a Self> {
        self.path()
            .take_while(move |node| !stop.is_some_and(|end| std::ptr::eq(*node, end)))
    }

    pub(crate) fn record_allocation(&self, bytes: usize) {
        let writer = ALLOCATION_WRITER.with(|id| *id);
        for node in self.path() {
            node.managed
                .shard(writer)
                .allocated
                .fetch_add(bytes as u64, Ordering::Relaxed);
        }
    }

    pub(crate) fn record_free(&self, bytes: usize) {
        let writer = ALLOCATION_WRITER.with(|id| *id);
        for node in self.path() {
            node.managed
                .shard(writer)
                .freed
                .fetch_add(bytes as u64, Ordering::Relaxed);
        }
    }

    fn child(self: &Arc<Self>, scope: MemoryScope, limit: Option<usize>) -> Arc<Self> {
        Self::new(self.manager.clone(), Some(self.clone()), scope, limit)
    }

    fn new(
        manager: Weak<MemoryManager>,
        parent: Option<Arc<Self>>,
        scope: MemoryScope,
        limit: Option<usize>,
    ) -> Arc<Self> {
        Arc::new(Self {
            manager,
            parent,
            scope,
            limit_bytes: limit.map(AtomicUsize::new),
            reserved_bytes: AtomicUsize::new(0),
            peak_reserved_bytes: AtomicUsize::new(0),
            managed: AllocationCounters::new(scope),
            spill_handles: RwLock::new(Vec::new()),
        })
    }

    pub fn scope(&self) -> MemoryScope {
        self.scope
    }

    /// Local cap only. An operator has no independent limit.
    pub fn limit_bytes(&self) -> Option<usize> {
        self.limit_bytes
            .as_ref()
            .map(|limit| limit.load(Ordering::Acquire))
    }

    /// Change a pool or query cap. The engine ceiling is frozen at startup.
    pub fn set_limit_bytes(&self, bytes: usize) -> Result<(), BrewError> {
        if bytes == 0 || self.scope == MemoryScope::Engine {
            return Err(BrewError::invalid_input(
                "only positive pool and query limits are mutable",
            ));
        }
        let limit = self
            .limit_bytes
            .as_ref()
            .ok_or_else(|| BrewError::invalid_input("operator trackers have no local limit"))?;
        limit.store(bytes, Ordering::Release);
        Ok(())
    }

    /// Returns bytes currently accounted to this tracker.
    #[inline]
    pub fn reserved_bytes(&self) -> usize {
        self.reserved_bytes.load(Ordering::Acquire)
    }

    /// Returns peak bytes observed on this tracker.
    #[inline]
    pub fn peak_reserved_bytes(&self) -> usize {
        self.peak_reserved_bytes.load(Ordering::Relaxed)
    }

    /// Returns a point-in-time [`MemoryTrackerSnapshot`].
    pub fn snapshot(&self) -> MemoryTrackerSnapshot {
        MemoryTrackerSnapshot {
            scope: self.scope,
            limit_bytes: self.limit_bytes(),
            reserved_bytes: self.reserved_bytes(),
            peak_reserved_bytes: self.peak_reserved_bytes(),
            managed: self.allocation_stats(),
        }
    }

    /// Creates an empty [`MemoryReservation`] bound to this tracker.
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
        self.reserve_or_reclaim(bytes, self.manager()?.config().reclaim_timeout())
    }

    /// Registers a [`SpillHandle`] on this tracker (typically a `query tracker`).
    ///
    /// Dropping the returned [`SpillHandleGuard`] automatically unregisters the handle.
    pub fn register_spill_handle(
        self: &Arc<Self>,
        handle: Arc<dyn SpillHandle>,
    ) -> SpillHandleGuard {
        let tracker = self.slab_owner().clone();
        tracker
            .spill_handles
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .push(Arc::downgrade(&handle));
        SpillHandleGuard { tracker, handle }
    }

    pub fn record_spilled_bytes(&self, bytes: usize) {
        if let Some(manager) = self.manager.upgrade() {
            manager
                .spilled_bytes_total
                .fetch_add(bytes as u64, Ordering::Relaxed);
            manager
                .reclaimed_bytes_total
                .fetch_add(bytes as u64, Ordering::Relaxed);
        }
    }

    fn total_spillable_bytes(&self) -> usize {
        callbacks(&self.spill_handles)
            .iter()
            .fold(0usize, |acc, h| acc.saturating_add(h.spillable_bytes()))
    }

    fn dispatch_local_spill(&self, target_bytes: usize, urgency: u8) -> bool {
        let mut handles: Vec<_> = callbacks(&self.spill_handles)
            .into_iter()
            .filter_map(|h| {
                let bytes = h.spillable_bytes();
                (bytes > 0).then_some((bytes, h))
            })
            .collect();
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
        match self.path().find_map(|node| match node.scope {
            MemoryScope::Query(id) => Some(id),
            _ => None,
        }) {
            Some(id) => err.with_query_id(id),
            None => err,
        }
    }

    // One admission walk for direct charges, speculative credit and transfers.
    // A prefix is provisional until every ancestor accepts the same amount.
    fn charge(&self, bytes: usize, admission: Admission<'_>) -> Result<(), BrewError> {
        let stop = match admission {
            Admission::Transfer(common) => Some(common),
            _ => None,
        };
        for node in self.until(stop) {
            let limit = if node.parent.is_none() {
                let (Admission::Reserve(manager, ceiling) | Admission::Refill(manager, ceiling)) =
                    admission
                else {
                    unreachable!("common ancestor excludes root")
                };
                manager.root_updates_total.fetch_add(1, Ordering::Relaxed);
                ceiling
            } else {
                node.limit_bytes().unwrap_or(usize::MAX)
            };
            let result =
                node.reserved_bytes
                    .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                        current.checked_add(bytes).filter(|next| *next <= limit)
                    });
            match result {
                Ok(old) => update_peak(&node.peak_reserved_bytes, old + bytes),
                Err(used) => {
                    self.release_until(bytes, Some(node));
                    // A hard root denial can precede any successful pressure
                    // transition. Speculative slab misses are not admissions.
                    #[cfg(feature = "keg")]
                    if node.parent.is_none()
                        && let Admission::Reserve(manager, _) = admission
                    {
                        manager.clean_mapping_cache(MemoryPressure::Critical, bytes, None);
                    }
                    return Err(self.attach_error_context(BrewError::memory_limit_exceeded(format!(
                        "memory limit exceeded on {:?}: requested={bytes}, reserved={used}, limit={limit}",node.scope
                    ))));
                }
            }
        }
        Ok(())
    }

    fn release_until(&self, bytes: usize, stop: Option<&Self>) {
        for node in self.until(stop) {
            let old = node.reserved_bytes.fetch_sub(bytes, Ordering::AcqRel);
            debug_assert!(old >= bytes);
            if node.parent.is_none()
                && let Some(manager) = node.manager.upgrade()
            {
                manager.root_updates_total.fetch_add(1, Ordering::Relaxed);
                manager.notify_reclaim_waiters();
            }
        }
    }

    fn transfer(&self, target: &Self, bytes: usize, managed: bool) -> Result<(), BrewError> {
        let common = self
            .path()
            .find(|a| target.path().any(|b| std::ptr::eq(*a, b)))
            .ok_or_else(|| BrewError::invalid_input("cannot transfer between engines"))?;
        if bytes == 0 || std::ptr::eq(self, target) {
            return Ok(());
        }
        target.charge(bytes, Admission::Transfer(common))?;
        if managed {
            let writer = ALLOCATION_WRITER.with(|id| *id);
            for node in self.until(Some(common)) {
                node.managed
                    .shard(writer)
                    .transferred_out
                    .fetch_add(bytes as u64, Ordering::Relaxed);
            }
            for node in target.until(Some(common)) {
                node.managed
                    .shard(writer)
                    .transferred_in
                    .fetch_add(bytes as u64, Ordering::Relaxed);
            }
        }
        self.release_until(bytes, Some(common));
        Ok(())
    }
}

/// Per-thread reservation slab (`512 KiB` default, `docs/zh/design/runtime.md` §4.2).
///
/// Amortizes root counter updates for frequent small `try_grow`/`shrink` operations,
/// flushes deterministically on explicit [`flush_current_thread_slab`], on [`crate::WorkerLease`]
/// exit, and automatically when the owning OS thread exits (`Drop`).
struct ThreadLocalSlab {
    tracker: Option<Arc<MemoryTracker>>,
    cached_bytes: usize,
}

impl ThreadLocalSlab {
    const fn new() -> Self {
        Self {
            tracker: None,
            cached_bytes: 0,
        }
    }

    fn flush(&mut self) {
        if let Some(tracker) = self.tracker.take() {
            let bytes = std::mem::take(&mut self.cached_bytes);
            if bytes != 0 {
                tracker.release_until(bytes, None);
            }
        }
    }

    fn matches(&self, tracker: &Arc<MemoryTracker>) -> bool {
        self.tracker
            .as_ref()
            .is_some_and(|active| Arc::ptr_eq(active, tracker))
    }

    fn try_reserve(
        &mut self,
        tracker: &Arc<MemoryTracker>,
        manager: &MemoryManager,
        config: &MemoryManagerConfig,
        delta: usize,
    ) -> Result<(), BrewError> {
        if !self.matches(tracker) {
            self.flush();
            self.tracker = Some(tracker.clone());
        }
        if self.cached_bytes >= delta {
            self.cached_bytes -= delta;
        } else if tracker
            .charge(
                manager.slab_bytes,
                Admission::Refill(
                    manager,
                    config
                        .soft_limit_bytes(manager.engine_limit_bytes())
                        .saturating_sub(1),
                ),
            )
            .is_ok()
        {
            self.cached_bytes += manager.slab_bytes - delta;
        } else {
            tracker.charge(
                delta - self.cached_bytes,
                Admission::Reserve(
                    manager,
                    config.hard_limit_bytes(manager.engine_limit_bytes()),
                ),
            )?;
            self.cached_bytes = 0;
        }
        Ok(())
    }

    fn release(&mut self, tracker: &Arc<MemoryTracker>, bytes: usize) -> bool {
        // Remote drops usually have no local credit. Only upgrade the
        // manager here when a matching slab can actually reuse the bytes.
        if !self.matches(tracker) {
            return false;
        }
        let Some(manager) = tracker.manager.upgrade() else {
            return false;
        };
        if manager.pressure() != MemoryPressure::Normal {
            self.flush();
            return false;
        }
        if bytes > manager.slab_bytes / 2 {
            return false;
        }
        self.cached_bytes += bytes;
        if self.cached_bytes > manager.slab_bytes.saturating_mul(2) {
            self.cached_bytes -= manager.slab_bytes;
            tracker.release_until(manager.slab_bytes, None);
        }
        true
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
        .try_with(|cell| cell.try_borrow().map_or(0, |slab| slab.cached_bytes))
        .unwrap_or(0)
}

/// RAII reservation bound to one [`MemoryTracker`].
///
/// [`Self::release`] and Drop return credit through the slab or directly.
/// [`Self::transfer_to`] and [`Self::transfer_bytes_to`] leave shared ancestors untouched.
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

        let manager = self.tracker.manager()?;
        let owner = self.tracker.slab_owner();
        let config = manager.config();
        let direct = || {
            owner.charge(
                delta,
                Admission::Reserve(&manager, manager.ceiling_for(self.priority, &config)),
            )
        };
        let result =
            if self.priority == AllocationPriority::Normal && delta <= manager.slab_bytes / 2 {
                THREAD_LOCAL_SLAB
                    .try_with(|cell| {
                        cell.try_borrow_mut().map_or_else(
                            |_| direct(),
                            |mut slab| slab.try_reserve(owner, &manager, &config, delta),
                        )
                    })
                    .unwrap_or_else(|_| direct())
            } else {
                direct()
            };
        if let Err(err) = result {
            if current_thread_slab_cached_bytes() == 0 {
                return Err(err);
            }
            flush_current_thread_slab();
            direct()?;
        }
        if !Arc::ptr_eq(owner, &self.tracker) {
            let prev = self
                .tracker
                .reserved_bytes
                .fetch_add(delta, Ordering::Relaxed);
            update_peak(&self.tracker.peak_reserved_bytes, prev + delta);
        }
        self.reserved_bytes += delta;
        manager.check_post_reserve_pressure(delta, &config);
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
        let manager = self.tracker.manager()?;
        if self.try_grow(delta).is_ok() {
            return Ok(());
        }
        let tracker = self.tracker.slab_owner().clone();
        let start = Instant::now();
        loop {
            let config = manager.config();
            let hard = config.hard_limit_bytes(manager.engine_limit_bytes());
            let ceiling = manager.ceiling_for(self.priority, &config);
            let used = manager.root.reserved_bytes();
            let deficit = used.saturating_add(delta).saturating_sub(ceiling);
            #[cfg(feature = "keg")]
            let before = crate::KegAllocator::cached_bytes();
            if deficit > 0 {
                manager.run_soft_reclaim(deficit);
            }
            if let Some((node, short)) = tracker.until(Some(&manager.root)).find_map(|node| {
                let short = node
                    .reserved_bytes()
                    .saturating_add(delta)
                    .saturating_sub(node.limit_bytes()?);
                (short > 0).then_some((node, short))
            }) {
                if node.scope == MemoryScope::Pool(MemoryPool::Queries) {
                    manager.trigger_cross_query_spill(short, 2, hard);
                } else {
                    manager.spill_triggers_total.fetch_add(1, Ordering::Relaxed);
                    node.dispatch_local_spill(short, 2);
                }
            } else {
                let remaining = manager
                    .root
                    .reserved_bytes()
                    .saturating_add(delta)
                    .saturating_sub(ceiling);
                if remaining > 0 {
                    manager.trigger_cross_query_spill(remaining, 2, hard);
                }
            }

            // Reclaim callbacks may have just returned additional physical
            // mappings. Preserve the pressure that prompted the request.
            #[cfg(feature = "keg")]
            {
                let pressure = if deficit > 0 {
                    MemoryPressure::Critical
                } else {
                    config.pressure_for(used, manager.engine_limit_bytes())
                };
                manager.clean_mapping_cache(pressure, delta, Some(before));
            }

            // Re-attempt immediately in case hooks/spill handles released synchronously.
            if self.try_grow(delta).is_ok() {
                return Ok(());
            }

            // Bounded wait on reclaim condition variable until another thread frees memory.
            let remaining = timeout.saturating_sub(start.elapsed());
            if remaining.is_zero() {
                manager
                    .hard_limit_rejects_total
                    .fetch_add(1, Ordering::Relaxed);
                return Err(tracker.attach_error_context(BrewError::memory_limit_exceeded(format!(
                    "memory reclaim timed out after {timeout:?} on {:?}: requested={delta}, engine_reserved={}/{ceiling}",
                    tracker.scope, manager.root.reserved_bytes()
                ))));
            }
            let wait_slice = remaining.min(crate::constants::memory::RECLAIM_WAIT_STEP);
            let guard = manager
                .reclaim_mutex
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let _ = manager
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
    /// Guarantees **strictly zero transient doubling or fluctuation** on `root.reserved_bytes`:
    /// `root.reserved_bytes` is never incremented or decremented during same-engine transfer.
    /// On failure (e.g. `target` budget limit exceeded), `self` remains completely unchanged.
    pub fn transfer_to(&mut self, target: &Arc<MemoryTracker>) -> Result<(), BrewError> {
        self.transfer(target, false)
    }

    pub(crate) fn transfer(
        &mut self,
        target: &Arc<MemoryTracker>,
        managed: bool,
    ) -> Result<(), BrewError> {
        self.tracker
            .transfer(target, self.reserved_bytes, managed)?;
        self.tracker = target.clone();
        Ok(())
    }

    /// Atomically splits `bytes` out of this reservation into a new [`MemoryReservation`]
    /// owned by `target`, with **zero transient spike** on `root.reserved_bytes`.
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
        self.tracker.transfer(target, bytes, false)?;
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
        let owner = self.tracker.slab_owner();
        if !Arc::ptr_eq(owner, &self.tracker) {
            self.tracker.release_until(bytes, Some(owner));
        }
        if self.priority == AllocationPriority::Normal
            && THREAD_LOCAL_SLAB
                .try_with(|cell| {
                    cell.try_borrow_mut()
                        .is_ok_and(|mut slab| slab.release(owner, bytes))
                })
                .unwrap_or(false)
        {
            return;
        }
        owner.release_until(bytes, None);
    }
}

impl Drop for MemoryReservation {
    fn drop(&mut self) {
        self.release();
    }
}

impl MemoryManager {
    /// The host supplies its available memory. Use usize::MAX when only
    /// the configured byte ceiling should apply.
    pub fn new(cfg: MemoryManagerConfig, available_bytes: usize) -> Result<Arc<Self>, BrewError> {
        let limit = cfg.engine_limit_bytes(available_bytes)?;
        let slab_bytes = cfg.thread_slab_bytes.as_usize()?;
        Ok(Arc::new_cyclic(|manager| {
            let root = MemoryTracker::new(manager.clone(), None, MemoryScope::Engine, Some(limit));
            let pools = [
                MemoryPool::Queries,
                MemoryPool::BufferManager,
                MemoryPool::MetaStore,
                MemoryPool::IoBuffer,
                MemoryPool::Background,
            ]
            .map(|pool| root.child(MemoryScope::Pool(pool), Some(limit)));
            Self {
                root,
                pools,
                slab_bytes,
                config: RwLock::new(cfg),
                soft_reclaim_triggers_total: AtomicU64::new(0),
                spill_triggers_total: AtomicU64::new(0),
                spilled_bytes_total: AtomicU64::new(0),
                reclaimed_bytes_total: AtomicU64::new(0),
                hard_limit_rejects_total: AtomicU64::new(0),
                root_updates_total: AtomicU64::new(0),
                soft_reclaim_hooks: RwLock::new(Vec::new()),
                active_queries: RwLock::new(HashMap::new()),
                #[cfg(feature = "keg")]
                last_cache_cleanup: Mutex::new(None),
                reclaim_mutex: Mutex::new(()),
                reclaim_cvar: Condvar::new(),
            }
        }))
    }

    pub fn root_tracker(&self) -> &Arc<MemoryTracker> {
        &self.root
    }

    pub fn pool_tracker(&self, pool: MemoryPool) -> Arc<MemoryTracker> {
        self.pools
            .iter()
            .find(|node| node.scope == MemoryScope::Pool(pool))
            .expect("built-in pool")
            .clone()
    }

    /// Reuse an active tracker for the same query identity.
    pub fn create_query_tracker(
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
            None => {
                let config = self.config();
                config
                    .default_query_limit_bytes
                    .as_usize()?
                    .min(config.hard_limit_bytes(self.engine_limit_bytes()).max(1))
            }
        };

        let mut queries = self
            .active_queries
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // Lazily prune dead weak entries to prevent map growth across long uptimes.
        queries.retain(|_, weak| weak.strong_count() > 0);

        if let Some(existing) = queries.get(&query_id).and_then(Weak::upgrade) {
            return Ok(existing);
        }

        let node = self
            .pool_tracker(MemoryPool::Queries)
            .child(MemoryScope::Query(query_id), Some(effective_limit));
        queries.insert(query_id, Arc::downgrade(&node));
        Ok(node)
    }

    /// Looks up a currently live `query tracker` by [`QueryId`].
    pub fn query_tracker(&self, query_id: QueryId) -> Option<Arc<MemoryTracker>> {
        let queries = self
            .active_queries
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        queries.get(&query_id).and_then(Weak::upgrade)
    }

    /// Explicitly unregisters a `query tracker` from active tracking.
    pub fn remove_query_tracker(&self, query_id: QueryId) {
        let mut queries = self
            .active_queries
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        queries.remove(&query_id);
    }

    /// Registers a low-cost [`SoftReclaimHook`] executed in [`SoftReclaimStage`] order at `>= 75%`.
    pub fn register_soft_reclaim_hook(
        self: &Arc<Self>,
        hook: Arc<dyn SoftReclaimHook>,
    ) -> SoftReclaimGuard {
        self.soft_reclaim_hooks
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .push(Arc::downgrade(&hook));
        SoftReclaimGuard {
            manager: Arc::downgrade(self),
            hook,
        }
    }

    /// Publish a complete validated runtime.memory namespace atomically.
    pub fn update_config(&self, config: MemoryManagerConfig) -> Result<(), BrewError> {
        config.validate()?;
        let mut current = self.config.write().unwrap_or_else(|e| e.into_inner());
        if config.limit_bytes != current.limit_bytes
            || config.limit_ratio != current.limit_ratio
            || config.thread_slab_bytes != current.thread_slab_bytes
        {
            return Err(BrewError::invalid_input(
                "memory limits and thread slab size are frozen at startup",
            ));
        }
        *current = config;
        Ok(())
    }

    /// Sample the root and built-in pools from one ledger snapshot. Query and
    /// operator identities stay out of engine metric labels.
    pub fn register_metrics(
        self: &Arc<Self>,
        registry: &mut brew_common::MetricsRegistry,
    ) -> brew_common::BrewResult<()> {
        use brew_common::{
            MetricDescriptor,
            MetricKind::{Counter, Gauge},
            MetricUnit::{Bytes, Count},
            MetricValue,
        };
        let metric = MetricDescriptor::new;
        let mut descriptors = vec![
            metric(
                "memory.reclaim_limit_bytes",
                "Reclaim threshold",
                Gauge,
                Bytes,
            ),
            metric("memory.spill_limit_bytes", "Spill threshold", Gauge, Bytes),
            metric(
                "memory.hard_limit_bytes",
                "Normal admission limit",
                Gauge,
                Bytes,
            ),
            metric(
                "memory.reserved_headroom_bytes",
                "Reserved critical headroom",
                Gauge,
                Bytes,
            ),
            metric(
                "memory.headroom_used_bytes",
                "Used critical headroom",
                Gauge,
                Bytes,
            ),
            metric(
                "memory.pressure",
                "Pressure level from normal (0) to critical (3)",
                Gauge,
                Count,
            ),
            metric("memory.active_queries", "Live query trackers", Gauge, Count),
            metric(
                "memory.reclaim_triggers_total",
                "Soft reclaim triggers",
                Counter,
                Count,
            ),
            metric(
                "memory.spill_triggers_total",
                "Spill triggers",
                Counter,
                Count,
            ),
            metric(
                "memory.spilled_bytes_total",
                "Spilled bytes",
                Counter,
                Bytes,
            ),
            metric(
                "memory.reclaimed_bytes_total",
                "Logical bytes reclaimed",
                Counter,
                Bytes,
            ),
            metric(
                "memory.hard_limit_rejects_total",
                "Hard limit rejections",
                Counter,
                Count,
            ),
            metric(
                "memory.root_updates_total",
                "Root budget updates",
                Counter,
                Count,
            ),
        ];
        let pools = self.pools.iter().map(|p| match p.scope {
            MemoryScope::Pool(MemoryPool::Queries) => "queries",
            MemoryScope::Pool(MemoryPool::BufferManager) => "buffer_manager",
            MemoryScope::Pool(MemoryPool::MetaStore) => "metastore",
            MemoryScope::Pool(MemoryPool::IoBuffer) => "io_buffer",
            MemoryScope::Pool(MemoryPool::Background) => "background",
            _ => unreachable!("built-in memory pool"),
        });
        for domain in std::iter::once("engine").chain(pools) {
            descriptors.extend(
                [
                    metric(
                        "memory.limit_bytes",
                        "Configured domain limit",
                        Gauge,
                        Bytes,
                    ),
                    metric(
                        "memory.reserved_bytes",
                        "Reserved capacity including slab credit",
                        Gauge,
                        Bytes,
                    ),
                    metric(
                        "memory.peak_reserved_bytes",
                        "Peak reserved capacity",
                        Gauge,
                        Bytes,
                    ),
                    metric("memory.used_bytes", "Live managed capacity", Gauge, Bytes),
                    metric(
                        "memory.allocated_bytes_total",
                        "Managed capacity allocated",
                        Counter,
                        Bytes,
                    ),
                    metric(
                        "memory.freed_bytes_total",
                        "Managed capacity freed",
                        Counter,
                        Bytes,
                    ),
                    metric(
                        "memory.transferred_in_bytes_total",
                        "Managed capacity transferred in",
                        Counter,
                        Bytes,
                    ),
                    metric(
                        "memory.transferred_out_bytes_total",
                        "Managed capacity transferred out",
                        Counter,
                        Bytes,
                    ),
                ]
                .map(|d| d.with_label("domain", domain)),
            );
        }
        let weak = Arc::downgrade(self);
        registry.register_batch(descriptors, move || {
            let s = weak.upgrade()?.metrics_snapshot();
            let mut values = vec![
                MetricValue::Gauge(s.soft_limit_bytes as i128),
                MetricValue::Gauge(s.spill_limit_bytes as i128),
                MetricValue::Gauge(s.hard_limit_bytes as i128),
                MetricValue::Gauge(s.reserved_headroom_bytes as i128),
                MetricValue::Gauge(s.headroom_used_bytes as i128),
                MetricValue::Gauge(s.pressure as i128),
                MetricValue::Gauge(s.active_queries as i128),
                MetricValue::Counter(s.soft_reclaim_triggers_total),
                MetricValue::Counter(s.spill_triggers_total),
                MetricValue::Counter(s.spilled_bytes_total),
                MetricValue::Counter(s.reclaimed_bytes_total),
                MetricValue::Counter(s.hard_limit_rejects_total),
                MetricValue::Counter(s.root_updates_total),
            ];
            for s in std::iter::once(&s.root).chain(&s.pools) {
                values.extend([
                    MetricValue::Gauge(s.limit_bytes.expect("engine and pools have limits") as i128),
                    MetricValue::Gauge(s.reserved_bytes as i128),
                    MetricValue::Gauge(s.peak_reserved_bytes as i128),
                    MetricValue::Gauge(s.managed.live_bytes as i128),
                    MetricValue::Counter(s.managed.allocated_bytes),
                    MetricValue::Counter(s.managed.freed_bytes),
                    MetricValue::Counter(s.managed.transferred_in_bytes),
                    MetricValue::Counter(s.managed.transferred_out_bytes),
                ]);
            }
            Some(values)
        })
    }

    pub fn metrics_snapshot(&self) -> MemoryMetricsSnapshot {
        let root = self.root.snapshot();
        let used = root.reserved_bytes;
        let wm = self.config();
        let limit = self.engine_limit_bytes();
        let hard = wm.hard_limit_bytes(limit);
        MemoryMetricsSnapshot {
            root,
            soft_limit_bytes: wm.soft_limit_bytes(limit),
            spill_limit_bytes: wm.spill_limit_bytes(limit),
            hard_limit_bytes: hard,
            reserved_headroom_bytes: wm.reserved_headroom_bytes(limit),
            headroom_used_bytes: used.saturating_sub(hard),
            pressure: wm.pressure_for(used, limit),
            active_queries: self.live_query_count(),
            soft_reclaim_triggers_total: self.soft_reclaim_triggers_total.load(Ordering::Relaxed),
            spill_triggers_total: self.spill_triggers_total.load(Ordering::Relaxed),
            spilled_bytes_total: self.spilled_bytes_total.load(Ordering::Relaxed),
            reclaimed_bytes_total: self.reclaimed_bytes_total.load(Ordering::Relaxed),
            hard_limit_rejects_total: self.hard_limit_rejects_total.load(Ordering::Relaxed),
            root_updates_total: self.root_updates_total.load(Ordering::Relaxed),
            pools: self.pools.iter().map(|pool| pool.snapshot()).collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aggregate_before_subtracting_remote_frees_and_handle_wraparound() {
        let counters = AllocationCounters::new(MemoryScope::Engine);
        let a = counters.shard(0);
        let b = counters.shard(1);
        assert!(!std::ptr::eq(a, b));
        assert!(std::ptr::eq(a, counters.shard(counters.0.len())));
        b.freed.store(100, Ordering::Relaxed);
        // A reader that missed the allocation must not report a huge gauge.
        assert_eq!(counters.snapshot().live_bytes, 0);
        a.allocated.store(112, Ordering::Relaxed);
        assert_eq!(counters.snapshot().live_bytes, 12);
        a.allocated.store(u64::MAX, Ordering::Relaxed);
        b.allocated.store(5, Ordering::Relaxed);
        b.freed.store(u64::MAX - 3, Ordering::Relaxed);
        assert_eq!(counters.snapshot().live_bytes, 8);
    }
}
