//! Sharded S3-FIFO rereadable block cache (`BufferManager`), [`BlockId`], and read-only [`CachedBlockPin`].
//!
//! Aligned with `docs/zh/design/runtime.md` §5, §7, and §8 (#5, #6).
//!
//! Key architectural invariants:
//! - **Zero `brew-vector` dependency**: [`CachedBlockPin`] (`Send + Sync + 'static`) exposes only
//!   read-only [`CachedBlockPin::as_bytes`], [`AsRef<[u8]>`], [`CachedBlockPin::block_id`], and
//!   automatic unpin on [`Drop`]; downstream `brew-vortex` / `brew-cellar` bridge it into `Buffer::Pinned`.
//! - **64–256 sharded concurrent hash table**: routes [`BlockId`] via `mix64` across power-of-2
//!   independent shards; cache hits take only a shard read lock and perform lock-free atomic
//!   saturating frequency increments (`0..=3`) with zero list mutation.
//! - **Per-shard S3-FIFO (`Small 10%` / `Main 90%` / `Ghost`)**: one-hit sequential cold scans
//!   pass through the 10% `Small` FIFO and never pollute the 90% `Main` working set; blocks
//!   evicted from `Small` with `freq == 0` leave fingerprints in `Ghost` so warm blocks re-entering
//!   promote directly into `Main`.
//! - **Pinned blocks are never evicted**: any resident block with `pin_count > 0` is skipped during
//!   both normal S3-FIFO eviction and `MemoryManager` soft-reclaim sweeps.
//! - **Per-`QueryId` deduplicated pin cap**: pinning the same `BlockId` multiple times within one
//!   `QueryId` counts its byte size only once against that query's pin ceiling; exceeding the ceiling
//!   deterministically returns [`BrewError`] (`ErrorKind::ResourceExhausted` / `SQLSTATE 53200`).
//! - **Single-flight miss coalescing**: concurrent misses for the same `BlockId` share one backend
//!   load instead of amplifying duplicate I/O.
//! - **`MemoryManager` integration**: resident blocks hold `MemoryPool::BufferManager`
//!   [`MemoryReservation`]s, and a [`SoftReclaimHook`] (`SoftReclaimStage::EvictBufferCache`)
//!   evicts unpinned blocks on demand under memory pressure.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicU8, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock, Weak};

use brew_common::ConfigExtension;
use brew_common::{BrewError, DatabaseId, QueryId};

use crate::config::BufferManagerConfig;
use crate::fs::{CachePolicy, FileHandle, FileId, FileIdentity};
use crate::io::{IoManager, IoPriority};
use crate::memory::{
    MemoryManager, MemoryPool, MemoryReservation, MemoryTracker, SoftReclaimGuard, SoftReclaimHook,
    SoftReclaimStage,
};

// S3-FIFO uses a saturating two-bit reuse counter and distinct queue state tags.
const MAX_S3FIFO_FREQ: u8 = 3;
const QUEUE_SMALL: u8 = 0;
const QUEUE_MAIN: u8 = 1;
const QUEUE_EVICTED: u8 = 2;

/// Globally unique shared block cache identifier (`docs/zh/design/runtime.md` §5.1).
///
/// Combines `(db_id, file_id, file_version, block_index)` so cross-database, cross-file,
/// and same-path file-replacement collisions are impossible.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BlockId {
    /// Owning database identifier.
    pub db_id: DatabaseId,
    /// Immutable physical file identifier.
    pub file_id: FileId,
    /// Monotonic physical version tag guarding against same-path replacement.
    pub file_version: u64,
    /// Logical block index within the physical file.
    pub block_index: u32,
}

impl BlockId {
    /// Constructs a new [`BlockId`].
    #[inline]
    pub const fn new(
        db_id: DatabaseId,
        file_id: FileId,
        file_version: u64,
        block_index: u32,
    ) -> Self {
        Self {
            db_id,
            file_id,
            file_version,
            block_index,
        }
    }

    /// Constructs a [`BlockId`] from a bound [`FileIdentity`] and `block_index`.
    #[inline]
    pub const fn from_file_identity(identity: FileIdentity, block_index: u32) -> Self {
        Self {
            db_id: identity.db_id,
            file_id: identity.file_id,
            file_version: identity.file_version,
            block_index,
        }
    }

    /// Returns the physical version tag (`file_version`).
    #[inline]
    pub const fn version_tag(self) -> u64 {
        self.file_version
    }
}

impl fmt::Display for BlockId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}:{}:v{}#{}",
            self.db_id, self.file_id, self.file_version, self.block_index
        )
    }
}

/// Stable heap-backed resident block entry protected by `MemoryPool::BufferManager` reservation.
struct BlockEntry {
    payload: Box<[u8]>,
    size_bytes: usize,
    freq: AtomicU8,
    pin_count: AtomicU32,
    queue: AtomicU8,
    _reservation: MemoryReservation,
}

impl BlockEntry {
    #[inline]
    fn bump_freq(&self) {
        let mut curr = self.freq.load(Ordering::Relaxed);
        while curr < MAX_S3FIFO_FREQ {
            match self.freq.compare_exchange_weak(
                curr,
                curr + 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(obs) => curr = obs,
            }
        }
    }
}

/// Read-only RAII pin keeping a cached block resident and address-stable until dropped.
///
/// Strictly decoupled from `brew-vector` (`Send + Sync + 'static`): exposes only immutable
/// byte slice access, [`Self::block_id`], and deterministic unpin on [`Drop`].
pub struct CachedBlockPin {
    manager: Arc<BufferManagerInner>,
    block_id: BlockId,
    query_id: QueryId,
    entry: Arc<BlockEntry>,
}

impl fmt::Debug for CachedBlockPin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CachedBlockPin")
            .field("block_id", &self.block_id)
            .field("query_id", &self.query_id)
            .field("len", &self.entry.payload.len())
            .finish()
    }
}

impl CachedBlockPin {
    /// Returns the immutable pinned byte slice (guaranteed stable address while pinned).
    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        &self.entry.payload
    }

    /// Returns the byte length of the pinned block.
    #[inline]
    pub fn len(&self) -> usize {
        self.entry.payload.len()
    }

    /// Returns `true` if the pinned block has zero bytes.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.entry.payload.is_empty()
    }

    /// Returns the [`BlockId`] of the pinned block.
    #[inline]
    pub const fn block_id(&self) -> BlockId {
        self.block_id
    }
}

impl AsRef<[u8]> for CachedBlockPin {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.as_bytes()
    }
}

impl Drop for CachedBlockPin {
    fn drop(&mut self) {
        self.manager
            .unpin_for_query(self.query_id, self.block_id, &self.entry);
    }
}

/// Single-flight synchronization state for deduplicating concurrent cache misses on one `BlockId`.
struct InFlightLoad {
    state: Mutex<Option<Result<(), BrewError>>>,
    cvar: Condvar,
}

impl InFlightLoad {
    fn new() -> Self {
        Self {
            state: Mutex::new(None),
            cvar: Condvar::new(),
        }
    }

    fn complete(&self, result: Result<(), BrewError>) {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = Some(result);
        self.cvar.notify_all();
    }

    fn wait(&self) -> Result<(), BrewError> {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        loop {
            if let Some(res) = guard.as_ref() {
                return res.clone();
            }
            guard = self
                .cvar
                .wait(guard)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }
}

/// RAII panic-safe cleanup guard ensuring an `InFlightLoad` entry is always removed and woken.
struct InFlightGuard<'a> {
    shard: &'a RwLock<BufferShard>,
    block_id: BlockId,
    flight: Arc<InFlightLoad>,
    completed: bool,
}

impl InFlightGuard<'_> {
    fn finish(mut self, result: Result<(), BrewError>) {
        {
            let mut shard = self
                .shard
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            shard.in_flight.remove(&self.block_id);
        }
        self.flight.complete(result);
        self.completed = true;
    }
}

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        if !self.completed {
            let mut shard = self
                .shard
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            shard.in_flight.remove(&self.block_id);
            self.flight.complete(Err(BrewError::internal(format!(
                "single-flight block loader aborted unexpectedly for {}",
                self.block_id
            ))));
        }
    }
}

struct QueryPins {
    /// `BlockId -> (local_pin_refcount, block_size_bytes)`
    blocks: HashMap<BlockId, (u32, usize)>,
    /// Deduplicated total pinned bytes for this query.
    pinned_bytes: usize,
}

struct QueryPinTrackerState {
    active: HashMap<QueryId, QueryPins>,
    custom_limits: HashMap<QueryId, usize>,
}

struct QueryPinTracker {
    default_limit_bytes: AtomicUsize,
    state: Mutex<QueryPinTrackerState>,
    rejects_total: AtomicU64,
}

impl QueryPinTracker {
    fn new(default_limit_bytes: usize) -> Self {
        Self {
            default_limit_bytes: AtomicUsize::new(default_limit_bytes),
            state: Mutex::new(QueryPinTrackerState {
                active: HashMap::new(),
                custom_limits: HashMap::new(),
            }),
            rejects_total: AtomicU64::new(0),
        }
    }

    fn set_query_limit(&self, query_id: QueryId, limit_bytes: usize) -> Result<(), BrewError> {
        if limit_bytes == 0 {
            return Err(BrewError::invalid_input(
                "per-query pin limit_bytes must be > 0",
            ));
        }
        let mut st = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        st.custom_limits.insert(query_id, limit_bytes);
        Ok(())
    }

    fn clear_query_limit(&self, query_id: QueryId) {
        let mut st = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        st.custom_limits.remove(&query_id);
    }

    fn query_pinned_bytes(&self, query_id: QueryId) -> usize {
        let st = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        st.active.get(&query_id).map_or(0, |q| q.pinned_bytes)
    }

    fn can_pin_estimate(
        &self,
        query_id: QueryId,
        block_id: BlockId,
        size_bytes: usize,
    ) -> Result<(), BrewError> {
        let default_limit = self.default_limit_bytes.load(Ordering::Acquire);
        let st = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let limit = st
            .custom_limits
            .get(&query_id)
            .copied()
            .unwrap_or(default_limit);
        if let Some(qp) = st.active.get(&query_id) {
            if qp.blocks.contains_key(&block_id) {
                return Ok(());
            }
            if qp.pinned_bytes.saturating_add(size_bytes) > limit {
                self.rejects_total.fetch_add(1, Ordering::Relaxed);
                return Err(BrewError::memory_limit_exceeded(format!(
                    "query pin limit exceeded: requested={size_bytes}, pinned={}, limit={limit}",
                    qp.pinned_bytes
                ))
                .with_query_id(query_id));
            }
        } else if size_bytes > limit {
            self.rejects_total.fetch_add(1, Ordering::Relaxed);
            return Err(BrewError::memory_limit_exceeded(format!(
                "query pin limit exceeded: requested={size_bytes}, pinned=0, limit={limit}"
            ))
            .with_query_id(query_id));
        }
        Ok(())
    }

    fn try_pin(
        &self,
        query_id: QueryId,
        block_id: BlockId,
        size_bytes: usize,
    ) -> Result<(), BrewError> {
        let default_limit = self.default_limit_bytes.load(Ordering::Acquire);
        let mut st = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let limit = st
            .custom_limits
            .get(&query_id)
            .copied()
            .unwrap_or(default_limit);
        let qp = st.active.entry(query_id).or_insert_with(|| QueryPins {
            blocks: HashMap::new(),
            pinned_bytes: 0,
        });

        // Deduplicated accounting: re-pinning an already-pinned block for this query adds 0 bytes.
        if let Some((refcount, _)) = qp.blocks.get_mut(&block_id) {
            *refcount = refcount.checked_add(1).ok_or_else(|| {
                BrewError::resource_exhausted(format!("pin refcount overflow on block {block_id}"))
                    .with_query_id(query_id)
            })?;
            return Ok(());
        }

        let next_bytes = qp.pinned_bytes.saturating_add(size_bytes);
        if next_bytes > limit {
            let current = qp.pinned_bytes;
            if qp.blocks.is_empty() {
                st.active.remove(&query_id);
            }
            self.rejects_total.fetch_add(1, Ordering::Relaxed);
            return Err(BrewError::memory_limit_exceeded(format!(
                "query pin limit exceeded: requested={size_bytes}, pinned={current}, limit={limit}"
            ))
            .with_query_id(query_id));
        }

        qp.blocks.insert(block_id, (1, size_bytes));
        qp.pinned_bytes = next_bytes;
        Ok(())
    }

    fn unpin(&self, query_id: QueryId, block_id: BlockId) {
        let mut st = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let remove_query = if let Some(qp) = st.active.get_mut(&query_id) {
            if let Some((refcount, size_bytes)) = qp.blocks.get_mut(&block_id) {
                let sz = *size_bytes;
                if *refcount > 1 {
                    *refcount -= 1;
                } else {
                    qp.blocks.remove(&block_id);
                    qp.pinned_bytes = qp.pinned_bytes.saturating_sub(sz);
                }
            }
            qp.blocks.is_empty()
        } else {
            false
        };
        if remove_query {
            st.active.remove(&query_id);
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EvictStep {
    Evicted(usize),
    Promoted,
    NoneEvictable,
}

/// Independent per-shard S3-FIFO cache table (`Small 10%` / `Main 90%` / `Ghost`).
struct BufferShard {
    entries: HashMap<BlockId, Arc<BlockEntry>>,
    small_queue: VecDeque<BlockId>,
    small_bytes: usize,
    main_queue: VecDeque<BlockId>,
    main_bytes: usize,
    ghost_queue: VecDeque<BlockId>,
    ghost_set: HashSet<BlockId>,
    in_flight: HashMap<BlockId, Arc<InFlightLoad>>,
    shard_capacity_bytes: usize,
    small_capacity_bytes: usize,
    main_capacity_bytes: usize,
    min_ghost_entries: usize,
}

impl BufferShard {
    fn new(shard_capacity_bytes: usize, small_ratio: f64) -> Self {
        let cap = shard_capacity_bytes.max(1);
        let small_cap = (((cap as f64) * small_ratio).floor() as usize).clamp(1, cap);
        let main_cap = cap.saturating_sub(small_cap);
        let min_ghost = (main_cap / 4096).clamp(64, 4096);
        Self {
            entries: HashMap::new(),
            small_queue: VecDeque::new(),
            small_bytes: 0,
            main_queue: VecDeque::new(),
            main_bytes: 0,
            ghost_queue: VecDeque::new(),
            ghost_set: HashSet::new(),
            in_flight: HashMap::new(),
            shard_capacity_bytes: cap,
            small_capacity_bytes: small_cap,
            main_capacity_bytes: main_cap,
            min_ghost_entries: min_ghost,
        }
    }

    #[inline]
    fn resident_bytes(&self) -> usize {
        self.small_bytes + self.main_bytes
    }

    #[inline]
    fn ghost_max_entries(&self) -> usize {
        self.main_queue.len().max(self.min_ghost_entries)
    }

    fn insert_ghost(&mut self, block_id: BlockId) {
        if self.ghost_set.insert(block_id) {
            self.ghost_queue.push_back(block_id);
            let cap = self.ghost_max_entries();
            while self.ghost_queue.len() > cap {
                if let Some(old) = self.ghost_queue.pop_front() {
                    self.ghost_set.remove(&old);
                }
            }
        }
    }

    fn take_from_ghost(&mut self, block_id: BlockId) -> bool {
        self.ghost_set.remove(&block_id)
    }

    /// Evicts one unpinned entry from `Small` (or promotes a hot entry to `Main`).
    fn step_small(
        &mut self,
        evicted: &mut Vec<Arc<BlockEntry>>,
        promotions_out: &mut u64,
    ) -> EvictStep {
        let scan_limit = self.small_queue.len();
        for _ in 0..scan_limit {
            let Some(cand_id) = self.small_queue.pop_front() else {
                return EvictStep::NoneEvictable;
            };
            let Some(entry) = self.entries.get(&cand_id) else {
                continue;
            };
            if entry.queue.load(Ordering::Relaxed) != QUEUE_SMALL {
                continue;
            }
            if entry.pin_count.load(Ordering::Acquire) > 0 {
                // Pinned blocks are strictly protected from eviction.
                self.small_queue.push_back(cand_id);
                continue;
            }
            let freq = entry.freq.load(Ordering::Relaxed);
            let sz = entry.size_bytes;
            if freq > 0 {
                // Promote hit block from Small to Main with reset frequency.
                entry.freq.store(0, Ordering::Relaxed);
                entry.queue.store(QUEUE_MAIN, Ordering::Relaxed);
                self.small_bytes = self.small_bytes.saturating_sub(sz);
                self.main_bytes = self.main_bytes.saturating_add(sz);
                self.main_queue.push_back(cand_id);
                *promotions_out += 1;
                return EvictStep::Promoted;
            } else {
                // One-hit cold block: evict data and record BlockId fingerprint in Ghost.
                entry.queue.store(QUEUE_EVICTED, Ordering::Relaxed);
                self.small_bytes = self.small_bytes.saturating_sub(sz);
                if let Some(removed) = self.entries.remove(&cand_id) {
                    evicted.push(removed);
                }
                self.insert_ghost(cand_id);
                return EvictStep::Evicted(sz);
            }
        }
        EvictStep::NoneEvictable
    }

    /// Evicts one unpinned entry from `Main` using frequency-decay second chance.
    fn step_main(&mut self, evicted: &mut Vec<Arc<BlockEntry>>) -> EvictStep {
        let len = self.main_queue.len();
        if len == 0 {
            return EvictStep::NoneEvictable;
        }
        // Each unpinned block decays from max freq=3 to 0 in at most 4 passes.
        let scan_limit = len.saturating_mul((MAX_S3FIFO_FREQ as usize) + 1);
        for _ in 0..scan_limit {
            let Some(cand_id) = self.main_queue.pop_front() else {
                return EvictStep::NoneEvictable;
            };
            let Some(entry) = self.entries.get(&cand_id) else {
                continue;
            };
            if entry.queue.load(Ordering::Relaxed) != QUEUE_MAIN {
                continue;
            }
            if entry.pin_count.load(Ordering::Acquire) > 0 {
                // Pinned blocks are strictly protected from eviction.
                self.main_queue.push_back(cand_id);
                continue;
            }
            let freq = entry.freq.load(Ordering::Relaxed);
            if freq > 0 {
                entry.freq.store(freq - 1, Ordering::Relaxed);
                self.main_queue.push_back(cand_id);
                continue;
            }
            let sz = entry.size_bytes;
            entry.queue.store(QUEUE_EVICTED, Ordering::Relaxed);
            self.main_bytes = self.main_bytes.saturating_sub(sz);
            if let Some(removed) = self.entries.remove(&cand_id) {
                evicted.push(removed);
            }
            return EvictStep::Evicted(sz);
        }
        EvictStep::NoneEvictable
    }

    /// Evicts unpinned blocks via S3-FIFO until `resident_bytes + incoming_bytes <= shard_capacity_bytes`
    /// (or until only pinned blocks remain).
    fn evict_for_insert(
        &mut self,
        incoming_bytes: usize,
        evicted: &mut Vec<Arc<BlockEntry>>,
        promotions_out: &mut u64,
    ) -> usize {
        let mut total_freed = 0usize;
        let max_iters = self.entries.len().saturating_mul(2).saturating_add(4);
        let mut iters = 0usize;

        while self.resident_bytes().saturating_add(incoming_bytes) > self.shard_capacity_bytes
            && iters < max_iters
        {
            iters += 1;
            let prefer_small = (self.small_bytes >= self.small_capacity_bytes
                && !self.small_queue.is_empty())
                || self.main_queue.is_empty();

            if prefer_small {
                match self.step_small(evicted, promotions_out) {
                    EvictStep::Evicted(sz) => total_freed += sz,
                    EvictStep::Promoted => {
                        // Promotion moved bytes into Main; enforce Main's target cap immediately.
                        if self.main_bytes > self.main_capacity_bytes
                            && let EvictStep::Evicted(sz) = self.step_main(evicted)
                        {
                            total_freed += sz;
                        }
                    }
                    EvictStep::NoneEvictable => {
                        // All Small entries are pinned; try Main as fallback.
                        match self.step_main(evicted) {
                            EvictStep::Evicted(sz) => total_freed += sz,
                            EvictStep::Promoted | EvictStep::NoneEvictable => break,
                        }
                    }
                }
            } else {
                match self.step_main(evicted) {
                    EvictStep::Evicted(sz) => total_freed += sz,
                    EvictStep::Promoted => {}
                    EvictStep::NoneEvictable => {
                        // All Main entries are pinned; try Small as fallback.
                        match self.step_small(evicted, promotions_out) {
                            EvictStep::Evicted(sz) => total_freed += sz,
                            EvictStep::Promoted => {}
                            EvictStep::NoneEvictable => break,
                        }
                    }
                }
            }
        }
        total_freed
    }

    /// Reclaims up to `target_bytes` of unpinned blocks from this shard (`Small` first, then `Main`).
    fn reclaim_unpinned(
        &mut self,
        target_bytes: usize,
        evicted: &mut Vec<Arc<BlockEntry>>,
        promotions_out: &mut u64,
    ) -> usize {
        let mut freed = 0usize;
        let max_iters = self.entries.len().saturating_mul(2).saturating_add(4);
        let mut iters = 0usize;

        while freed < target_bytes && iters < max_iters {
            iters += 1;
            let mut step_freed = false;
            if !self.small_queue.is_empty() {
                match self.step_small(evicted, promotions_out) {
                    EvictStep::Evicted(sz) => {
                        freed += sz;
                        step_freed = true;
                    }
                    EvictStep::Promoted => continue,
                    EvictStep::NoneEvictable => {}
                }
            }
            if !step_freed {
                match self.step_main(evicted) {
                    EvictStep::Evicted(sz) => freed += sz,
                    EvictStep::Promoted | EvictStep::NoneEvictable => break,
                }
            }
        }
        freed
    }

    /// Removes a specific `BlockId` if it is currently resident and unpinned.
    fn invalidate_unpinned(&mut self, block_id: BlockId) -> Option<Arc<BlockEntry>> {
        let entry = self.entries.get(&block_id)?;
        if entry.pin_count.load(Ordering::Acquire) > 0 {
            return None;
        }
        let q = entry.queue.swap(QUEUE_EVICTED, Ordering::AcqRel);
        let sz = entry.size_bytes;
        match q {
            QUEUE_SMALL => self.small_bytes = self.small_bytes.saturating_sub(sz),
            QUEUE_MAIN => self.main_bytes = self.main_bytes.saturating_sub(sz),
            _ => {}
        }
        self.entries.remove(&block_id)
    }
}

/// Point-in-time observability snapshot for [`BufferManager`] (`runtime.md` §7.2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BufferMetricsSnapshot {
    pub capacity_bytes: usize,
    pub shards: usize,
    pub resident_bytes: usize,
    pub resident_blocks: usize,
    pub small_bytes: usize,
    pub main_bytes: usize,
    pub ghost_entries: usize,
    pub pinned_bytes: usize,
    pub pinned_blocks: usize,
    pub hits_total: u64,
    pub misses_total: u64,
    pub promotions_total: u64,
    pub ghost_hits_total: u64,
    pub evictions_total: u64,
    pub soft_reclaimed_bytes_total: u64,
    pub single_flight_coalesced_total: u64,
    pub query_pin_rejects_total: u64,
}

impl BufferMetricsSnapshot {
    /// Returns the cache hit ratio in `[0.0, 1.0]` (`0.0` when no lookups have occurred).
    pub fn hit_ratio(&self) -> f64 {
        let total = self.hits_total.saturating_add(self.misses_total);
        if total == 0 {
            0.0
        } else {
            (self.hits_total as f64) / (total as f64)
        }
    }
}

struct BufferManagerInner {
    capacity_bytes: usize,
    shard_mask: usize,
    shards: Vec<RwLock<BufferShard>>,
    buffer_tracker: Arc<MemoryTracker>,
    query_pins: QueryPinTracker,
    reclaim_cursor: AtomicUsize,

    resident_bytes: AtomicUsize,
    resident_blocks: AtomicUsize,
    pinned_bytes: AtomicUsize,
    pinned_blocks: AtomicUsize,

    hits_total: AtomicU64,
    misses_total: AtomicU64,
    promotions_total: AtomicU64,
    ghost_hits_total: AtomicU64,
    evictions_total: AtomicU64,
    soft_reclaimed_bytes_total: AtomicU64,
    single_flight_coalesced_total: AtomicU64,
}

impl fmt::Debug for BufferManagerInner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BufferManagerInner")
            .field("capacity_bytes", &self.capacity_bytes)
            .field("shards", &self.shards.len())
            .field(
                "resident_bytes",
                &self.resident_bytes.load(Ordering::Relaxed),
            )
            .field("pinned_bytes", &self.pinned_bytes.load(Ordering::Relaxed))
            .finish()
    }
}

impl BufferManagerInner {
    #[inline]
    fn shard_index(&self, block_id: BlockId) -> usize {
        (hash_block_id(block_id) as usize) & self.shard_mask
    }

    #[inline]
    fn increment_entry_pin(&self, entry: &BlockEntry) {
        let prev = entry.pin_count.fetch_add(1, Ordering::AcqRel);
        if prev == 0 {
            self.pinned_bytes
                .fetch_add(entry.size_bytes, Ordering::Relaxed);
            self.pinned_blocks.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[inline]
    fn decrement_entry_pin(&self, entry: &BlockEntry) {
        let prev = entry.pin_count.fetch_sub(1, Ordering::AcqRel);
        debug_assert!(prev > 0, "BlockEntry pin_count underflow");
        if prev == 1 {
            self.pinned_bytes
                .fetch_sub(entry.size_bytes, Ordering::Relaxed);
            self.pinned_blocks.fetch_sub(1, Ordering::Relaxed);
        }
    }

    fn unpin_for_query(&self, query_id: QueryId, block_id: BlockId, entry: &BlockEntry) {
        self.query_pins.unpin(query_id, block_id);
        self.decrement_entry_pin(entry);
    }

    /// Fast-path resident lookup under shard read lock; pins atomically before releasing lock.
    fn try_pin_resident(
        self: &Arc<Self>,
        shard_idx: usize,
        query_id: QueryId,
        block_id: BlockId,
        count_hit: bool,
    ) -> Result<Option<CachedBlockPin>, BrewError> {
        let maybe_entry = {
            let shard = self.shards[shard_idx]
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(entry) = shard.entries.get(&block_id) {
                // Increment pin_count WHILE holding shard read lock so a concurrent evictor
                // acquiring the write lock is guaranteed to observe `pin_count > 0`.
                self.increment_entry_pin(entry);
                entry.bump_freq();
                Some(Arc::clone(entry))
            } else {
                None
            }
        };

        let Some(entry) = maybe_entry else {
            return Ok(None);
        };

        if let Err(err) = self
            .query_pins
            .try_pin(query_id, block_id, entry.size_bytes)
        {
            self.decrement_entry_pin(&entry);
            return Err(err);
        }

        if count_hit {
            self.hits_total.fetch_add(1, Ordering::Relaxed);
        }
        Ok(Some(CachedBlockPin {
            manager: Arc::clone(self),
            block_id,
            query_id,
            entry,
        }))
    }

    fn apply_evictions(&self, evicted: Vec<Arc<BlockEntry>>, promotions: u64) -> usize {
        if promotions > 0 {
            self.promotions_total
                .fetch_add(promotions, Ordering::Relaxed);
        }
        if evicted.is_empty() {
            return 0;
        }
        let count = evicted.len();
        let freed_bytes: usize = evicted.iter().map(|e| e.size_bytes).sum();
        self.resident_blocks.fetch_sub(count, Ordering::Relaxed);
        self.resident_bytes
            .fetch_sub(freed_bytes, Ordering::Relaxed);
        self.evictions_total
            .fetch_add(count as u64, Ordering::Relaxed);
        // Dropping `evicted` releases each `BlockEntry._reservation` back to `MemoryManager`.
        drop(evicted);
        freed_bytes
    }

    /// Reclaims up to `target_bytes` of unpinned blocks across all shards in round-robin order.
    fn reclaim_unpinned(&self, target_bytes: usize) -> usize {
        if target_bytes == 0 {
            return 0;
        }
        let num_shards = self.shards.len();
        let start = self.reclaim_cursor.fetch_add(1, Ordering::Relaxed) % num_shards;
        let mut total_freed = 0usize;

        for step in 0..num_shards {
            if total_freed >= target_bytes {
                break;
            }
            let idx = (start + step) % num_shards;
            let remaining = target_bytes - total_freed;
            let mut evicted = Vec::new();
            let mut promotions = 0u64;
            {
                let mut shard = self.shards[idx]
                    .write()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                let _ = shard.reclaim_unpinned(remaining, &mut evicted, &mut promotions);
            }
            total_freed += self.apply_evictions(evicted, promotions);
        }
        total_freed
    }
}

struct BufferSoftReclaimHook {
    inner: Weak<BufferManagerInner>,
}

impl SoftReclaimHook for BufferSoftReclaimHook {
    fn stage(&self) -> SoftReclaimStage {
        SoftReclaimStage::EvictBufferCache
    }

    fn reclaim(&self, target_bytes: usize) -> usize {
        let Some(inner) = self.inner.upgrade() else {
            return 0;
        };
        let freed = inner.reclaim_unpinned(target_bytes);
        if freed > 0 {
            inner
                .soft_reclaimed_bytes_total
                .fetch_add(freed as u64, Ordering::Relaxed);
        }
        freed
    }
}

struct BufferManagerHandle {
    inner: Arc<BufferManagerInner>,
    _reclaim_guard: SoftReclaimGuard,
}

/// Sharded S3-FIFO rereadable block cache integrated with [`MemoryManager`] and [`IoManager`].
#[derive(Clone)]
pub struct BufferManager {
    handle: Arc<BufferManagerHandle>,
}

impl fmt::Debug for BufferManager {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BufferManager")
            .field("capacity_bytes", &self.handle.inner.capacity_bytes)
            .field("shards", &self.handle.inner.shards.len())
            .finish()
    }
}

impl BufferManager {
    /// Creates a validated sharded S3-FIFO [`BufferManager`] linked to `memory_manager`.
    ///
    /// Automatically registers a [`SoftReclaimHook`] at [`SoftReclaimStage::EvictBufferCache`].
    pub fn new(
        cfg: BufferManagerConfig,
        memory_manager: &Arc<MemoryManager>,
    ) -> Result<Self, BrewError> {
        cfg.validate()?;

        let buffer_tracker = memory_manager.pool_tracker(MemoryPool::BufferManager);
        let shard_cap = (cfg.capacity_bytes.as_usize()? / cfg.shards).max(1);
        let mut shards = Vec::with_capacity(cfg.shards);
        for _ in 0..cfg.shards {
            shards.push(RwLock::new(BufferShard::new(
                shard_cap,
                cfg.s3fifo_small_ratio.get(),
            )));
        }

        let inner = Arc::new(BufferManagerInner {
            capacity_bytes: cfg.capacity_bytes.as_usize()?,
            shard_mask: cfg.shards - 1,
            shards,
            buffer_tracker,
            query_pins: QueryPinTracker::new(cfg.max_query_pin_bytes.as_usize()?),
            reclaim_cursor: AtomicUsize::new(0),
            resident_bytes: AtomicUsize::new(0),
            resident_blocks: AtomicUsize::new(0),
            pinned_bytes: AtomicUsize::new(0),
            pinned_blocks: AtomicUsize::new(0),
            hits_total: AtomicU64::new(0),
            misses_total: AtomicU64::new(0),
            promotions_total: AtomicU64::new(0),
            ghost_hits_total: AtomicU64::new(0),
            evictions_total: AtomicU64::new(0),
            soft_reclaimed_bytes_total: AtomicU64::new(0),
            single_flight_coalesced_total: AtomicU64::new(0),
        });

        let reclaim_guard =
            memory_manager.register_soft_reclaim_hook(Arc::new(BufferSoftReclaimHook {
                inner: Arc::downgrade(&inner),
            }));

        Ok(Self {
            handle: Arc::new(BufferManagerHandle {
                inner,
                _reclaim_guard: reclaim_guard,
            }),
        })
    }

    /// Configures a custom deduplicated pin byte ceiling for a specific `query_id`.
    pub fn set_query_pin_limit(
        &self,
        query_id: QueryId,
        limit_bytes: usize,
    ) -> Result<(), BrewError> {
        self.handle
            .inner
            .query_pins
            .set_query_limit(query_id, limit_bytes)
    }

    /// Clears a custom pin ceiling for `query_id`, restoring the default per-query cap.
    pub fn clear_query_pin_limit(&self, query_id: QueryId) {
        self.handle.inner.query_pins.clear_query_limit(query_id);
    }

    /// Returns the deduplicated bytes currently pinned by `query_id`.
    #[inline]
    pub fn query_pinned_bytes(&self, query_id: QueryId) -> usize {
        self.handle.inner.query_pins.query_pinned_bytes(query_id)
    }

    /// Attempts a cache-only lookup and pin without loading on miss.
    ///
    /// Returns `Ok(Some(pin))` on hit, `Ok(None)` on miss, or `Err(MemoryLimitExceeded)` if the
    /// hit would breach `query_id`'s deduplicated pin limit.
    pub fn pin(
        &self,
        query_id: QueryId,
        block_id: BlockId,
    ) -> Result<Option<CachedBlockPin>, BrewError> {
        let shard_idx = self.handle.inner.shard_index(block_id);
        self.handle
            .inner
            .try_pin_resident(shard_idx, query_id, block_id, true)
    }

    /// Pins a cached block or loads it once via single-flight coalescing using `loader`.
    pub fn pin_or_load<F>(
        &self,
        query_id: QueryId,
        block_id: BlockId,
        loader: F,
    ) -> Result<CachedBlockPin, BrewError>
    where
        F: FnOnce() -> Result<Vec<u8>, BrewError>,
    {
        let inner = &self.handle.inner;
        let shard_idx = inner.shard_index(block_id);

        // 1. Lock-free-style read-only fast path.
        if let Some(pin) = inner.try_pin_resident(shard_idx, query_id, block_id, true)? {
            return Ok(pin);
        }

        let mut loader_opt = Some(loader);
        let mut counted_miss = false;

        loop {
            // 2. Coordinate single-flight under shard write lock.
            enum FlightAction {
                Hit(Arc<BlockEntry>),
                Wait(Arc<InFlightLoad>),
                Load(Arc<InFlightLoad>),
            }

            let action = {
                let mut shard = inner.shards[shard_idx]
                    .write()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if let Some(entry) = shard.entries.get(&block_id) {
                    inner.increment_entry_pin(entry);
                    entry.bump_freq();
                    FlightAction::Hit(Arc::clone(entry))
                } else if let Some(existing) = shard.in_flight.get(&block_id) {
                    inner
                        .single_flight_coalesced_total
                        .fetch_add(1, Ordering::Relaxed);
                    FlightAction::Wait(Arc::clone(existing))
                } else {
                    if !counted_miss {
                        inner.misses_total.fetch_add(1, Ordering::Relaxed);
                        counted_miss = true;
                    }
                    let flight = Arc::new(InFlightLoad::new());
                    shard.in_flight.insert(block_id, Arc::clone(&flight));
                    FlightAction::Load(flight)
                }
            };

            match action {
                FlightAction::Hit(entry) => {
                    if let Err(err) = inner
                        .query_pins
                        .try_pin(query_id, block_id, entry.size_bytes)
                    {
                        inner.decrement_entry_pin(&entry);
                        return Err(err);
                    }
                    if !counted_miss {
                        inner.hits_total.fetch_add(1, Ordering::Relaxed);
                    }
                    return Ok(CachedBlockPin {
                        manager: Arc::clone(inner),
                        block_id,
                        query_id,
                        entry,
                    });
                }
                FlightAction::Wait(flight) => {
                    // Wait for single-flight leader to finish outside shard lock.
                    flight.wait()?;
                    // Re-check resident map; loop handles the rare case where the block was
                    // immediately evicted before this waiter re-acquired the read lock.
                    if let Some(pin) =
                        inner.try_pin_resident(shard_idx, query_id, block_id, false)?
                    {
                        return Ok(pin);
                    }
                    continue;
                }
                FlightAction::Load(flight) => {
                    let guard = InFlightGuard {
                        shard: &inner.shards[shard_idx],
                        block_id,
                        flight,
                        completed: false,
                    };

                    let Some(load_fn) = loader_opt.take() else {
                        let err = BrewError::internal(format!(
                            "block {block_id} evicted immediately after single-flight load; retry required"
                        ));
                        guard.finish(Err(err.clone()));
                        return Err(err);
                    };

                    // Execute backend load completely outside shard locks.
                    let loaded_bytes = match load_fn() {
                        Ok(bytes) => bytes,
                        Err(err) => {
                            guard.finish(Err(err.clone()));
                            return Err(err);
                        }
                    };
                    let size_bytes = loaded_bytes.len();

                    // Pre-evict in target shard (and globally if needed) BEFORE acquiring
                    // `MemoryReservation` so cache churn stays within capacity without false OOM.
                    {
                        let mut evicted = Vec::new();
                        let mut promotions = 0u64;
                        {
                            let mut shard = inner.shards[shard_idx]
                                .write()
                                .unwrap_or_else(|poisoned| poisoned.into_inner());
                            let _ =
                                shard.evict_for_insert(size_bytes, &mut evicted, &mut promotions);
                        }
                        let _ = inner.apply_evictions(evicted, promotions);
                    }

                    let current_res = inner.resident_bytes.load(Ordering::Acquire);
                    if current_res.saturating_add(size_bytes) > inner.capacity_bytes {
                        let excess = current_res
                            .saturating_add(size_bytes)
                            .saturating_sub(inner.capacity_bytes);
                        let _ = inner.reclaim_unpinned(excess);
                    }

                    // Reserve from MemoryPool::BufferManager; on failure, try one emergency reclaim sweep.
                    let reservation = match inner.buffer_tracker.reserve(size_bytes) {
                        Ok(res) => res,
                        Err(first_err) => {
                            let freed = inner.reclaim_unpinned(size_bytes);
                            if freed > 0 {
                                match inner.buffer_tracker.reserve(size_bytes) {
                                    Ok(res) => res,
                                    Err(err) => {
                                        guard.finish(Err(err.clone()));
                                        return Err(err);
                                    }
                                }
                            } else {
                                guard.finish(Err(first_err.clone()));
                                return Err(first_err);
                            }
                        }
                    };

                    let entry = Arc::new(BlockEntry {
                        payload: loaded_bytes.into_boxed_slice(),
                        size_bytes,
                        freq: AtomicU8::new(0),
                        pin_count: AtomicU32::new(1),
                        queue: AtomicU8::new(QUEUE_SMALL),
                        _reservation: reservation,
                    });

                    // Insert into shard's S3-FIFO (Ghost hit -> Main, otherwise -> Small).
                    let mut evicted = Vec::new();
                    let mut promotions = 0u64;
                    let ghost_hit: bool;
                    {
                        let mut shard = inner.shards[shard_idx]
                            .write()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        let _ = shard.evict_for_insert(size_bytes, &mut evicted, &mut promotions);
                        ghost_hit = shard.take_from_ghost(block_id);
                        if ghost_hit {
                            entry.queue.store(QUEUE_MAIN, Ordering::Relaxed);
                            shard.main_queue.push_back(block_id);
                            shard.main_bytes = shard.main_bytes.saturating_add(size_bytes);
                        } else {
                            entry.queue.store(QUEUE_SMALL, Ordering::Relaxed);
                            shard.small_queue.push_back(block_id);
                            shard.small_bytes = shard.small_bytes.saturating_add(size_bytes);
                        }
                        shard.entries.insert(block_id, Arc::clone(&entry));
                    }

                    // Update global counters before notifying waiters.
                    inner
                        .resident_bytes
                        .fetch_add(size_bytes, Ordering::Relaxed);
                    inner.resident_blocks.fetch_add(1, Ordering::Relaxed);
                    inner.pinned_bytes.fetch_add(size_bytes, Ordering::Relaxed);
                    inner.pinned_blocks.fetch_add(1, Ordering::Relaxed);
                    if ghost_hit {
                        inner.ghost_hits_total.fetch_add(1, Ordering::Relaxed);
                        inner.promotions_total.fetch_add(1, Ordering::Relaxed);
                    }
                    let _ = inner.apply_evictions(evicted, promotions);

                    // Enforce global capacity across other shards if a large block exceeded 1 shard share.
                    let after_res = inner.resident_bytes.load(Ordering::Acquire);
                    if after_res > inner.capacity_bytes {
                        let _ = inner.reclaim_unpinned(after_res - inner.capacity_bytes);
                    }

                    // Wake any coalesced single-flight waiters now that the block is resident.
                    guard.finish(Ok(()));

                    // Enforce per-query deduplicated pin cap for the leader.
                    if let Err(err) = inner.query_pins.try_pin(query_id, block_id, size_bytes) {
                        inner.decrement_entry_pin(&entry);
                        return Err(err);
                    }

                    return Ok(CachedBlockPin {
                        manager: Arc::clone(inner),
                        block_id,
                        query_id,
                        entry,
                    });
                }
            }
        }
    }

    /// Pins a cached block or loads `[offset, offset + len)` via [`IoManager`] on miss.
    ///
    /// Enforces [`CachePolicy::SharedCache`] on `handle` (rejecting `BypassCache` handles so
    /// dual-path routing boundaries are upheld) and pre-checks the caller's query pin ceiling
    /// before issuing backend I/O.
    pub fn pin_or_load_io(
        &self,
        query_id: QueryId,
        block_id: BlockId,
        io: &IoManager,
        handle: &Arc<FileHandle>,
        offset: u64,
        len: usize,
    ) -> Result<CachedBlockPin, BrewError> {
        if handle.cache_policy() != CachePolicy::SharedCache {
            return Err(BrewError::invalid_input(format!(
                "BufferManager::pin_or_load_io requires CachePolicy::SharedCache handle (got {:?} / {:?})",
                handle.purpose(),
                handle.cache_policy()
            )));
        }

        // Fast-path check before estimating or issuing I/O.
        if let Some(pin) = self.pin(query_id, block_id)? {
            return Ok(pin);
        }

        // Pre-validate query pin ceiling before performing disk I/O.
        self.handle
            .inner
            .query_pins
            .can_pin_estimate(query_id, block_id, len)?;

        self.pin_or_load(query_id, block_id, || {
            let slice = io.read_range(handle, offset, len, IoPriority::Normal)?;
            Ok(slice.to_vec())
        })
    }

    /// Convenience helper to insert an already-materialized block and return a [`CachedBlockPin`].
    pub fn insert_and_pin(
        &self,
        query_id: QueryId,
        block_id: BlockId,
        data: Vec<u8>,
    ) -> Result<CachedBlockPin, BrewError> {
        self.pin_or_load(query_id, block_id, move || Ok(data))
    }

    /// Evicts up to `target_bytes` of unpinned blocks via S3-FIFO and returns freed bytes.
    pub fn reclaim_unpinned(&self, target_bytes: usize) -> usize {
        self.handle.inner.reclaim_unpinned(target_bytes)
    }

    /// Evicts a specific block if it is resident and currently unpinned; returns `true` if removed.
    pub fn invalidate(&self, block_id: BlockId) -> bool {
        let inner = &self.handle.inner;
        let shard_idx = inner.shard_index(block_id);
        let removed = {
            let mut shard = inner.shards[shard_idx]
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            shard.invalidate_unpinned(block_id)
        };
        if let Some(entry) = removed {
            let _ = inner.apply_evictions(vec![entry], 0);
            true
        } else {
            false
        }
    }

    /// Register one weakly held group. Each collection reads one component snapshot.
    pub fn register_metrics(
        &self,
        registry: &mut brew_common::MetricsRegistry,
    ) -> brew_common::BrewResult<()> {
        use brew_common::{
            MetricDescriptor,
            MetricKind::{Counter, Gauge},
            MetricUnit::{Bytes, Count},
            MetricValue,
        };
        let metric = MetricDescriptor::new;
        let weak = Arc::downgrade(&self.handle);
        registry.register_batch(
            vec![
                metric(
                    "buffer.capacity_bytes",
                    "Configured buffer capacity",
                    Gauge,
                    Bytes,
                ),
                metric("buffer.shards", "Cache shards", Gauge, Count),
                metric("buffer.resident_bytes", "Resident capacity", Gauge, Bytes),
                metric("buffer.resident_blocks", "Resident blocks", Gauge, Count),
                metric(
                    "buffer.small_bytes",
                    "Small queue capacity in use",
                    Gauge,
                    Bytes,
                ),
                metric(
                    "buffer.main_bytes",
                    "Main queue capacity in use",
                    Gauge,
                    Bytes,
                ),
                metric("buffer.ghost_entries", "Ghost queue entries", Gauge, Count),
                metric("buffer.pinned_bytes", "Pinned capacity", Gauge, Bytes),
                metric("buffer.pinned_blocks", "Pinned blocks", Gauge, Count),
                metric("buffer.hits_total", "Cache hits", Counter, Count),
                metric("buffer.misses_total", "Cache misses", Counter, Count),
                metric(
                    "buffer.promotions_total",
                    "S3-FIFO promotions",
                    Counter,
                    Count,
                ),
                metric(
                    "buffer.ghost_hits_total",
                    "Ghost queue hits",
                    Counter,
                    Count,
                ),
                metric(
                    "buffer.evictions_total",
                    "S3-FIFO evictions",
                    Counter,
                    Count,
                ),
                metric(
                    "buffer.reclaimed_bytes_total",
                    "Capacity released by soft reclaim",
                    Counter,
                    Bytes,
                ),
                metric(
                    "buffer.coalesced_total",
                    "Coalesced cache misses",
                    Counter,
                    Count,
                ),
                metric(
                    "buffer.pin_rejects_total",
                    "Query pin rejections",
                    Counter,
                    Count,
                ),
            ],
            move || {
                let s = Self {
                    handle: weak.upgrade()?,
                }
                .metrics_snapshot();
                Some(vec![
                    MetricValue::Gauge(s.capacity_bytes as i128),
                    MetricValue::Gauge(s.shards as i128),
                    MetricValue::Gauge(s.resident_bytes as i128),
                    MetricValue::Gauge(s.resident_blocks as i128),
                    MetricValue::Gauge(s.small_bytes as i128),
                    MetricValue::Gauge(s.main_bytes as i128),
                    MetricValue::Gauge(s.ghost_entries as i128),
                    MetricValue::Gauge(s.pinned_bytes as i128),
                    MetricValue::Gauge(s.pinned_blocks as i128),
                    MetricValue::Counter(s.hits_total),
                    MetricValue::Counter(s.misses_total),
                    MetricValue::Counter(s.promotions_total),
                    MetricValue::Counter(s.ghost_hits_total),
                    MetricValue::Counter(s.evictions_total),
                    MetricValue::Counter(s.soft_reclaimed_bytes_total),
                    MetricValue::Counter(s.single_flight_coalesced_total),
                    MetricValue::Counter(s.query_pin_rejects_total),
                ])
            },
        )
    }

    /// Captures a point-in-time [`BufferMetricsSnapshot`].
    pub fn metrics_snapshot(&self) -> BufferMetricsSnapshot {
        let inner = &self.handle.inner;
        let mut small_bytes = 0usize;
        let mut main_bytes = 0usize;
        let mut ghost_entries = 0usize;
        for shard_lock in &inner.shards {
            let shard = shard_lock
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            small_bytes += shard.small_bytes;
            main_bytes += shard.main_bytes;
            ghost_entries += shard.ghost_set.len();
        }
        BufferMetricsSnapshot {
            capacity_bytes: inner.capacity_bytes,
            shards: inner.shards.len(),
            resident_bytes: inner.resident_bytes.load(Ordering::Acquire),
            resident_blocks: inner.resident_blocks.load(Ordering::Acquire),
            small_bytes,
            main_bytes,
            ghost_entries,
            pinned_bytes: inner.pinned_bytes.load(Ordering::Acquire),
            pinned_blocks: inner.pinned_blocks.load(Ordering::Acquire),
            hits_total: inner.hits_total.load(Ordering::Relaxed),
            misses_total: inner.misses_total.load(Ordering::Relaxed),
            promotions_total: inner.promotions_total.load(Ordering::Relaxed),
            ghost_hits_total: inner.ghost_hits_total.load(Ordering::Relaxed),
            evictions_total: inner.evictions_total.load(Ordering::Relaxed),
            soft_reclaimed_bytes_total: inner.soft_reclaimed_bytes_total.load(Ordering::Relaxed),
            single_flight_coalesced_total: inner
                .single_flight_coalesced_total
                .load(Ordering::Relaxed),
            query_pin_rejects_total: inner.query_pins.rejects_total.load(Ordering::Relaxed),
        }
    }
}

/// SplitMix64 hash mixer producing uniform shard distribution for sequential [`BlockId`]s.
#[inline]
fn mix64(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

#[inline]
fn hash_block_id(id: BlockId) -> u64 {
    let db = id.db_id.as_u128();
    let file = id.file_id.as_u128();
    let mut h = mix64(db as u64 ^ ((db >> 64) as u64).rotate_left(17));
    h ^= mix64(file as u64 ^ ((file >> 64) as u64).rotate_left(29));
    h ^= mix64(id.file_version.wrapping_add(0x9E37_79B9_7F4A_7C15));
    h ^= mix64((id.block_index as u64).wrapping_mul(0x517C_C1B7_2722_0A95));
    mix64(h)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{BufferManagerConfig, MemoryManagerConfig, RuntimeConfig};
    use brew_common::ConfigOptions;

    #[test]
    fn small_queue_target_uses_the_configured_fraction_in_every_shard() {
        let mut options = ConfigOptions::new();
        RuntimeConfig::default().register(&mut options).unwrap();
        options.set("runtime.buffer.shards", "64").unwrap();
        options
            .set("runtime.buffer.capacity_bytes", "640000")
            .unwrap();
        let memory = MemoryManager::new(MemoryManagerConfig::default(), usize::MAX).unwrap();
        for target in [1000, 2500] {
            if target == 2500 {
                options
                    .set("runtime.buffer.s3fifo_small_ratio", "0.25")
                    .unwrap();
            }
            let cfg = options.extension::<BufferManagerConfig>().unwrap().clone();
            let manager = BufferManager::new(cfg, &memory).unwrap();
            for shard in &manager.handle.inner.shards {
                assert_eq!(shard.read().unwrap().small_capacity_bytes, target);
            }
        }
    }
}
