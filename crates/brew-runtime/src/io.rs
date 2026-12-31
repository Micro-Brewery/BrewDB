//! Asynchronous I/O manager, 4 KiB aligned buffer pool, dual-resource admission control,
//! and pluggable backends (`IoUringBackend` on Linux and cross-platform `PosixPoolBackend`).
//!
//! Aligned with `docs/zh/design/runtime.md` §§6.2–6.4, 7.1–7.2, and 8 (#7).
//!
//! Core engineering guarantees:
//! - **4 KiB+ aligned page pool** ([`AlignedIoBuffer`] / [`AlignedBufferPool`]): safe RAII
//!   wrapper over aligned heap pages backed by `MemoryPool::IoBuffer` [`crate::MemoryReservation`]s.
//! - **Dual-resource atomic admission**: every I/O request acquires both an [`IoPermit`]
//!   concurrency slot and its [`AlignedIoBuffer`] memory reservation without ever holding one
//!   resource while blocking on the other (deadlock-free).
//! - **15% high-priority commit/flush slot reservation**: normal scan/readahead requests
//!   ([`IoPriority::Normal`]) can never consume reserved commit slots; [`IoPriority::CommitReserved`]
//!   requests can use general slots and fall back to reserved slots even under full scan saturation.
//! - **Dynamic readahead shrinking**: shrinks by half under admission backpressure or when
//!   [`MemoryManager`] triggers [`SoftReclaimStage::ShrinkReadahead`].
//! - **Unaligned `O_DIRECT` read expansion & tail truncation**: expands arbitrary logical read
//!   ranges to aligned boundaries and returns zero-copy [`IoReadSlice`] views; zero-pads and
//!   `ftruncate`s non-4 KiB write tails to exact logical file length; degrades transparently on
//!   `EINVAL` (`tmpfs` / `OverlayFS`) and issues `posix_fadvise(POSIX_FADV_DONTNEED)` on buffered I/O.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use brew_common::{BrewError, ConfigExtension, ErrorKind, warn};

use crate::allocator::{Allocation, Allocator};
use crate::config::{IoManagerConfig, MIN_IO_ALIGN_BYTES};
use crate::constants::io::{ADMISSION_WAIT_STEP, COMPLETION_POLL_TIMEOUT_US, POLL_ERROR_BACKOFF};
use crate::memory::{
    AllocationPriority, MemoryManager, MemoryPool, MemoryPressure, MemoryTracker, SoftReclaimGuard,
    SoftReclaimHook, SoftReclaimStage,
};
use brew_filesystem::FileHandle;
use brew_filesystem::{FileIdentity, FileOpenOptions};
/// Cache routing policy determined by [`OpenPurpose`] (`runtime.md` §6.1–6.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CachePolicy {
    /// Reads are routed through the shared S3-FIFO [`crate::BufferManager`].
    SharedCache,
    /// Reads and writes bypass [`crate::BufferManager`] and execute directly through [`crate::IoManager`].
    BypassCache,
}

/// Caller-declared file access purpose (`runtime.md` §6.1).
///
/// Deliberately uses Layer-0 storage semantics without referencing higher-layer engines.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OpenPurpose {
    /// Immutable rereadable data, index, deletion-vector, or blob block reads (routed via shared block cache).
    ReadOnlyBlock,
    /// Private durable sequential file creation, writing, and sync (bypasses shared block cache).
    PrivateDurableWrite,
    /// Temporary operator spill file read/write (bypasses shared block cache).
    TempSpill,
    /// Durable metadata log or checkpoint read/write/sync (bypasses shared block cache).
    Metadata,
    /// External raw file scan or export (bypasses shared block cache).
    ExternalScan,
}

impl OpenPurpose {
    /// Deterministic cache routing policy for this access purpose.
    #[inline]
    pub const fn cache_policy(self) -> CachePolicy {
        match self {
            Self::ReadOnlyBlock => CachePolicy::SharedCache,
            Self::PrivateDurableWrite | Self::TempSpill | Self::Metadata | Self::ExternalScan => {
                CachePolicy::BypassCache
            }
        }
    }

    /// Resolve runtime routing intent into filesystem access flags.
    pub const fn options(self, id: FileIdentity) -> FileOpenOptions {
        match self {
            Self::ReadOnlyBlock => FileOpenOptions::immutable_read(id),
            Self::PrivateDurableWrite => FileOpenOptions::durable_write(id),
            Self::TempSpill => FileOpenOptions::temporary(id),
            Self::Metadata => FileOpenOptions::durable_update(id),
            Self::ExternalScan => FileOpenOptions::sequential_read(id),
        }
    }
}

/// Opaque unique token identifying a single submitted backend I/O operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct IoToken(u64);

impl IoToken {
    /// Creates an [`IoToken`] from a raw non-zero identifier.
    #[inline]
    pub const fn new(raw: u64) -> Self {
        Self(raw)
    }

    /// Returns the raw 64-bit token identifier.
    #[inline]
    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

impl fmt::Display for IoToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "io-{}", self.0)
    }
}

/// I/O scheduling priority separating normal scans from survival-critical commits/flushes (`runtime.md` §6.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum IoPriority {
    /// Regular scan, readahead, block load, or spill I/O (confined to general 85% slots).
    Normal,
    /// Transaction commit sync (`fdatasync`/`fsync`), durable flush, metadata sync, or urgent reclaim
    /// (allowed to use the 15% reserved commit slot pool and `CriticalCommit` memory headroom).
    CommitReserved,
}

impl IoPriority {
    #[inline]
    const fn allocation_priority(self) -> AllocationPriority {
        match self {
            Self::Normal => AllocationPriority::Normal,
            Self::CommitReserved => AllocationPriority::CriticalCommit,
        }
    }
}

/// Alignment size classes cached inside [`AlignedBufferPool`] (powers of 2 from 4 KiB to 1 MiB).
const POOL_SIZE_CLASSES: [usize; 5] = [4 * 1024, 16 * 1024, 64 * 1024, 256 * 1024, 1024 * 1024];

/// Safe RAII 4 KiB+ aligned page buffer satisfying Linux `O_DIRECT` alignment invariants.
///
/// Base pointer is guaranteed to be aligned to `align` (a power of 2 >= 4096) and `capacity`
/// is always a non-zero multiple of `align`. Backed by a `MemoryPool::IoBuffer`
/// [`crate::MemoryReservation`] and recycled into [`AlignedBufferPool`] when dropped under normal pressure.
#[derive(Debug)]
pub struct AlignedIoBuffer {
    allocation: Option<Allocation>,
    pool: Option<Weak<AlignedBufferPoolInner>>,
}

impl AlignedIoBuffer {
    const fn allocation(&self) -> &Allocation {
        self.allocation
            .as_ref()
            .expect("allocation present until drop")
    }

    /// Total capacity in bytes (non-zero multiple of the alignment).
    pub const fn capacity(&self) -> usize {
        self.allocation().capacity()
    }

    /// Guaranteed alignment of the base pointer in bytes.
    pub const fn align(&self) -> usize {
        self.allocation().align()
    }

    pub fn addr(&self) -> usize {
        self.as_slice().as_ptr() as usize
    }

    pub fn as_slice(&self) -> &[u8] {
        self.allocation().as_slice()
    }

    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        self.allocation
            .as_mut()
            .expect("allocation present until drop")
            .as_mut_slice()
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn as_ptr(&self) -> *const u8 {
        self.as_slice().as_ptr()
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn as_mut_ptr(&mut self) -> *mut u8 {
        self.as_mut_slice().as_mut_ptr()
    }

    /// Detach from the pool only after successfully transferring the charge.
    pub fn detach_and_transfer_to(&mut self, target: &Arc<MemoryTracker>) -> Result<(), BrewError> {
        self.allocation
            .as_mut()
            .expect("allocation present until drop")
            .transfer_to(target)?;
        self.pool = None;
        Ok(())
    }
}

impl Drop for AlignedIoBuffer {
    fn drop(&mut self) {
        if let Some(pool) = self.pool.as_ref().and_then(Weak::upgrade)
            && let Some(allocation) = self.allocation.take()
        {
            pool.try_recycle(allocation);
        }
    }
}

struct PoolFreeLists {
    buckets: [Vec<Allocation>; POOL_SIZE_CLASSES.len()],
    cached_bytes: usize,
}

struct AlignedBufferPoolInner {
    align_bytes: usize,
    max_cached_bytes: usize,
    io_tracker: Arc<MemoryTracker>,
    memory_manager: Arc<MemoryManager>,
    free_lists: Mutex<PoolFreeLists>,
    allocations_total: AtomicU64,
    reuses_total: AtomicU64,
}

impl fmt::Debug for AlignedBufferPoolInner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AlignedBufferPoolInner")
            .field("align_bytes", &self.align_bytes)
            .field("max_cached_bytes", &self.max_cached_bytes)
            .field(
                "allocations_total",
                &self.allocations_total.load(Ordering::Relaxed),
            )
            .field("reuses_total", &self.reuses_total.load(Ordering::Relaxed))
            .finish()
    }
}

impl AlignedBufferPoolInner {
    fn size_class_index(&self, capacity: usize) -> Option<usize> {
        POOL_SIZE_CLASSES.iter().position(|&cls| cls == capacity)
    }

    fn round_up_capacity(&self, min_bytes: usize, align: usize) -> Result<usize, BrewError> {
        let eff_align = align.max(self.align_bytes);
        let needed = min_bytes.max(eff_align);
        for &cls in &POOL_SIZE_CLASSES {
            if cls >= needed && cls.is_multiple_of(eff_align) {
                return Ok(cls);
            }
        }
        align_up_usize(needed, eff_align)
    }

    fn try_pop_cached(&self, capacity: usize, align: usize) -> Option<Allocation> {
        let idx = self.size_class_index(capacity)?;
        let mut lists = self
            .free_lists
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let pos = lists.buckets[idx]
            .iter()
            .rposition(|e| e.align() >= align)?;
        let entry = lists.buckets[idx].swap_remove(pos);
        lists.cached_bytes = lists.cached_bytes.saturating_sub(entry.capacity());
        Some(entry)
    }

    fn try_recycle(&self, allocation: Allocation) {
        if self.memory_manager.pressure() != MemoryPressure::Normal
            || allocation.priority() != AllocationPriority::Normal
        {
            return;
        }
        let capacity = allocation.capacity();
        let Some(idx) = self.size_class_index(capacity) else {
            return;
        };
        let mut lists = self.free_lists.lock().unwrap_or_else(|e| e.into_inner());
        if capacity <= self.max_cached_bytes - lists.cached_bytes
            && lists.buckets[idx].try_reserve(1).is_ok()
        {
            lists.buckets[idx].push(allocation);
            lists.cached_bytes += capacity;
        }
    }

    fn reclaim_cached(&self, target_bytes: usize) -> usize {
        // Avoid allocating a temporary vector during memory pressure. Drop
        // each block outside the lock so a release never blocks pool access.
        let mut freed = 0;
        while freed < target_bytes {
            let entry = {
                let mut lists = self.free_lists.lock().unwrap_or_else(|e| e.into_inner());
                let Some(entry) = lists.buckets.iter_mut().rev().find_map(Vec::pop) else {
                    break;
                };
                lists.cached_bytes -= entry.capacity();
                entry
            };
            freed = freed.saturating_add(entry.capacity());
        }
        freed
    }

    fn cached_bytes(&self) -> usize {
        self.free_lists
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .cached_bytes
    }
}

/// Self-implemented 4 KiB+ aligned page buffer pool accounted to `MemoryPool::IoBuffer`.
#[derive(Debug, Clone)]
pub struct AlignedBufferPool {
    inner: Arc<AlignedBufferPoolInner>,
}

impl AlignedBufferPool {
    /// Creates a new [`AlignedBufferPool`] backed by `memory_manager`'s `MemoryPool::IoBuffer`.
    pub fn new(
        align_bytes: usize,
        pool_limit_bytes: usize,
        memory_manager: &Arc<MemoryManager>,
    ) -> Result<Self, BrewError> {
        if !align_bytes.is_power_of_two() || align_bytes < MIN_IO_ALIGN_BYTES {
            return Err(BrewError::invalid_input(format!(
                "AlignedBufferPool align_bytes must be a power of 2 >= {MIN_IO_ALIGN_BYTES}, got {align_bytes}"
            )));
        }
        if pool_limit_bytes < align_bytes {
            return Err(BrewError::invalid_input(format!(
                "AlignedBufferPool limit ({pool_limit_bytes}) must be >= align_bytes ({align_bytes})"
            )));
        }

        let io_tracker = memory_manager.pool_tracker(MemoryPool::IoBuffer);
        let effective_limit = pool_limit_bytes.min(memory_manager.engine_limit_bytes());
        io_tracker.set_limit_bytes(effective_limit)?;

        let max_cached_bytes = (effective_limit / 4).min(8 * 1024 * 1024);
        Ok(Self {
            inner: Arc::new(AlignedBufferPoolInner {
                align_bytes,
                max_cached_bytes,
                io_tracker,
                memory_manager: memory_manager.clone(),
                free_lists: Mutex::new(PoolFreeLists {
                    buckets: Default::default(),
                    cached_bytes: 0,
                }),
                allocations_total: AtomicU64::new(0),
                reuses_total: AtomicU64::new(0),
            }),
        })
    }

    /// Non-blocking acquisition of an aligned buffer of at least `min_bytes` aligned to `align`.
    pub fn try_acquire(
        &self,
        min_bytes: usize,
        align: usize,
        priority: AllocationPriority,
    ) -> Result<AlignedIoBuffer, BrewError> {
        let eff_align = align.max(self.inner.align_bytes);
        if !align.is_power_of_two() {
            return Err(BrewError::invalid_input(format!(
                "aligned buffer alignment must be power of 2, got {align}"
            )));
        }
        let capacity = self.inner.round_up_capacity(min_bytes, eff_align)?;

        let allocation = if let Some(entry) = self.inner.try_pop_cached(capacity, eff_align) {
            self.inner.reuses_total.fetch_add(1, Ordering::Relaxed);
            entry
        } else {
            let layout = std::alloc::Layout::from_size_align(capacity, eff_align)
                .map_err(|_| BrewError::invalid_input("invalid aligned I/O layout"))?;
            let tracker = &self.inner.io_tracker;
            let reserve = || tracker.reserve_with_priority(capacity, priority);
            let reservation = match reserve() {
                Ok(token) => token,
                Err(_) if self.inner.reclaim_cached(capacity) > 0 => reserve()?,
                Err(err) => return Err(err),
            };
            let fresh = Allocator::with_priority(tracker.clone(), priority)
                .allocate_reserved(layout, reservation)?;
            self.inner.allocations_total.fetch_add(1, Ordering::Relaxed);
            fresh
        };
        Ok(AlignedIoBuffer {
            allocation: Some(allocation),
            pool: Some(Arc::downgrade(&self.inner)),
        })
    }

    /// Reclaims up to `target_bytes` of idle cached buffers back to `MemoryManager`.
    pub fn reclaim_cached(&self, target_bytes: usize) -> usize {
        self.inner.reclaim_cached(target_bytes)
    }

    /// Drains all idle cached buffers back to `MemoryManager`.
    pub fn drain_cached(&self) -> usize {
        self.inner.reclaim_cached(usize::MAX)
    }

    /// Bytes currently sitting idle in the pool's size-class free lists.
    pub fn cached_bytes(&self) -> usize {
        self.inner.cached_bytes()
    }
}

/// Zero-copy logical slice returned from [`IoManager::read_range`].
///
/// Wraps the underlying 4 KiB+ aligned [`AlignedIoBuffer`] (when non-empty) and exposes the
/// exact logical sub-range `[logical_offset .. logical_offset + logical_len]` while preserving
/// `backend_bytes` for read-amplification accounting.
#[derive(Debug)]
pub struct IoReadSlice {
    buf: Option<AlignedIoBuffer>,
    logical_offset: usize,
    logical_len: usize,
    backend_bytes: usize,
}

impl IoReadSlice {
    /// Creates an empty zero-allocation read slice.
    pub const fn empty() -> Self {
        Self {
            buf: None,
            logical_offset: 0,
            logical_len: 0,
            backend_bytes: 0,
        }
    }

    /// Returns the exact logical byte slice requested by the caller.
    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        match &self.buf {
            Some(buf) => {
                &buf.as_slice()[self.logical_offset..self.logical_offset + self.logical_len]
            }
            None => &[],
        }
    }

    /// Logical byte length of the returned slice.
    #[inline]
    pub const fn len(&self) -> usize {
        self.logical_len
    }

    /// Returns `true` if the logical slice has length 0.
    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.logical_len == 0
    }

    /// Byte offset of the logical slice inside the underlying aligned buffer.
    #[inline]
    pub const fn logical_offset(&self) -> usize {
        self.logical_offset
    }

    /// Total bytes read from the backend (aligned length for `O_DIRECT`, >= `len()`).
    #[inline]
    pub const fn backend_bytes(&self) -> usize {
        self.backend_bytes
    }

    /// Alignment of the underlying buffer (or `0` for empty slices).
    #[inline]
    pub fn buffer_align(&self) -> usize {
        self.buf.as_ref().map_or(0, AlignedIoBuffer::align)
    }

    /// Copies the logical slice into an exact-sized `Vec<u8>`.
    pub fn to_vec(&self) -> Vec<u8> {
        self.as_bytes().to_vec()
    }
}

impl AsRef<[u8]> for IoReadSlice {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.as_bytes()
    }
}

/// Low-level I/O operation submitted to an [`IoBackend`] (`runtime.md` §6.3).
#[derive(Debug)]
pub enum IoOp {
    /// Positional read of up to `len` bytes at `offset` into `buf`.
    Read {
        handle: Arc<FileHandle>,
        offset: u64,
        buf: AlignedIoBuffer,
        len: usize,
    },
    /// Positional write of `len` bytes from `buf` at `offset`.
    Write {
        handle: Arc<FileHandle>,
        offset: u64,
        buf: AlignedIoBuffer,
        len: usize,
    },
    /// Data-only durability barrier (`fdatasync`).
    Fdatasync { handle: Arc<FileHandle> },
    /// Full file + metadata durability barrier (`fsync`).
    Fsync { handle: Arc<FileHandle> },
    /// Exact logical file length truncation (`ftruncate`).
    Truncate {
        handle: Arc<FileHandle>,
        exact_len: u64,
    },
}

/// Token-tagged I/O submission passed to [`IoBackend::submit_batch`].
#[derive(Debug)]
pub struct IoSubmission {
    pub token: IoToken,
    pub op: IoOp,
}

/// Successful backend completion payload returning buffer ownership to [`IoManager`].
#[derive(Debug)]
pub enum IoOutcome {
    Read {
        buf: AlignedIoBuffer,
        bytes_read: usize,
    },
    Write {
        buf: AlignedIoBuffer,
        bytes_written: usize,
    },
    Synced,
    Truncated,
}

/// Backend completion event reaped by [`IoBackend::poll_completions`].
#[derive(Debug)]
pub struct IoCompletion {
    pub token: IoToken,
    pub outcome: Result<IoOutcome, BrewError>,
}

/// Pluggable asynchronous I/O backend trait (`docs/zh/design/runtime.md` §6.3).
pub trait IoBackend: Send + Sync {
    /// Stable backend identifier (e.g. `"io_uring"` or `"posix_pool"`).
    fn backend_name(&self) -> &'static str;

    /// Returns `true` if this backend supports `O_DIRECT` aligned I/O.
    fn supports_direct_io(&self) -> bool;

    /// Submits a batch of I/O operations asynchronously; returns number submitted.
    fn submit_batch(&self, ops: Vec<IoSubmission>) -> Result<usize, BrewError>;

    /// Reaps completed I/O operations into `out`, waiting at most `max_wait_us` microseconds.
    fn poll_completions(
        &self,
        out: &mut Vec<IoCompletion>,
        max_wait_us: u64,
    ) -> Result<usize, BrewError>;

    /// Attempts to cancel an in-flight I/O operation by [`IoToken`].
    fn cancel(&self, token: IoToken) -> Result<(), BrewError>;
}

// ============================================================================
// PosixPoolBackend (cross-platform & io_uring fallback)
// ============================================================================

struct PosixPoolState {
    submissions: VecDeque<IoSubmission>,
    cancelled: HashSet<IoToken>,
    shutdown: bool,
}

struct PosixCompletions {
    queue: VecDeque<IoCompletion>,
    shutdown: bool,
}

/// Cross-platform blocking I/O worker pool executing `pread`/`pwrite`/`fdatasync`/`fsync`/`ftruncate`.
pub struct PosixPoolBackend {
    state: Arc<(Mutex<PosixPoolState>, Condvar)>,
    completions: Arc<(Mutex<PosixCompletions>, Condvar)>,
    workers: Mutex<Vec<JoinHandle<()>>>,
}

impl fmt::Debug for PosixPoolBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let worker_count = self
            .workers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len();
        f.debug_struct("PosixPoolBackend")
            .field("workers", &worker_count)
            .finish()
    }
}

impl PosixPoolBackend {
    /// Creates a new [`PosixPoolBackend`] with `num_threads` dedicated blocking I/O workers.
    pub fn new(num_threads: usize) -> Result<Self, BrewError> {
        if num_threads == 0 {
            return Err(BrewError::invalid_input(
                "PosixPoolBackend num_threads must be >= 1",
            ));
        }

        let state = Arc::new((
            Mutex::new(PosixPoolState {
                submissions: VecDeque::new(),
                cancelled: HashSet::new(),
                shutdown: false,
            }),
            Condvar::new(),
        ));
        let completions = Arc::new((
            Mutex::new(PosixCompletions {
                queue: VecDeque::new(),
                shutdown: false,
            }),
            Condvar::new(),
        ));

        let mut workers = Vec::with_capacity(num_threads);
        for idx in 0..num_threads {
            let st = Arc::clone(&state);
            let cp = Arc::clone(&completions);
            let handle = thread::Builder::new()
                .name(format!("brew-io-posix-{idx}"))
                .spawn(move || posix_worker_loop(st, cp))
                .map_err(|err| {
                    BrewError::io_error(format!(
                        "failed to spawn PosixPoolBackend worker thread {idx}: {err}"
                    ))
                    .with_source(err)
                })?;
            workers.push(handle);
        }

        Ok(Self {
            state,
            completions,
            workers: Mutex::new(workers),
        })
    }
}

impl Drop for PosixPoolBackend {
    fn drop(&mut self) {
        {
            let (lock, cvar) = &*self.state;
            let mut st = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            st.shutdown = true;
            cvar.notify_all();
        }
        {
            let (lock, cvar) = &*self.completions;
            let mut cp = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            cp.shutdown = true;
            cvar.notify_all();
        }
        let handles = {
            let mut guard = self
                .workers
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            std::mem::take(&mut *guard)
        };
        for handle in handles {
            let _ = handle.join();
        }
    }
}

impl IoBackend for PosixPoolBackend {
    fn backend_name(&self) -> &'static str {
        "posix_pool"
    }

    fn supports_direct_io(&self) -> bool {
        cfg!(target_os = "linux")
    }

    fn submit_batch(&self, ops: Vec<IoSubmission>) -> Result<usize, BrewError> {
        let count = ops.len();
        if count == 0 {
            return Ok(0);
        }
        let (lock, cvar) = &*self.state;
        let mut st = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if st.shutdown {
            return Err(BrewError::cancelled("PosixPoolBackend is shutting down"));
        }
        st.submissions.extend(ops);
        if count == 1 {
            cvar.notify_one();
        } else {
            cvar.notify_all();
        }
        Ok(count)
    }

    fn poll_completions(
        &self,
        out: &mut Vec<IoCompletion>,
        max_wait_us: u64,
    ) -> Result<usize, BrewError> {
        let (lock, cvar) = &*self.completions;
        let mut cp = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if cp.queue.is_empty() && !cp.shutdown && max_wait_us > 0 {
            let wait = Duration::from_micros(max_wait_us);
            let (guard, _) = cvar
                .wait_timeout(cp, wait)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            cp = guard;
        }
        let before = out.len();
        out.extend(cp.queue.drain(..));
        Ok(out.len() - before)
    }

    fn cancel(&self, token: IoToken) -> Result<(), BrewError> {
        let (lock, _) = &*self.state;
        let mut st = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        // The worker checks cancellation only at dequeue. A late request
        // for an already claimed operation would otherwise leak its token.
        if st
            .submissions
            .iter()
            .any(|submission| submission.token == token)
        {
            st.cancelled.insert(token);
        }
        Ok(())
    }
}

fn posix_worker_loop(
    state: Arc<(Mutex<PosixPoolState>, Condvar)>,
    completions: Arc<(Mutex<PosixCompletions>, Condvar)>,
) {
    loop {
        let submission = {
            let (lock, cvar) = &*state;
            let mut st = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            loop {
                if let Some(sub) = st.submissions.pop_front() {
                    if st.cancelled.remove(&sub.token) {
                        drop(st);
                        push_posix_completion(
                            &completions,
                            IoCompletion {
                                token: sub.token,
                                outcome: Err(BrewError::cancelled(format!(
                                    "I/O {} cancelled before execution",
                                    sub.token
                                ))),
                            },
                        );
                        break None;
                    }
                    break Some(sub);
                }
                if st.shutdown {
                    return;
                }
                st = cvar
                    .wait(st)
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
            }
        };

        let Some(sub) = submission else {
            continue;
        };

        let outcome = execute_posix_op(sub.op);
        push_posix_completion(
            &completions,
            IoCompletion {
                token: sub.token,
                outcome,
            },
        );
    }
}

fn push_posix_completion(
    completions: &Arc<(Mutex<PosixCompletions>, Condvar)>,
    completion: IoCompletion,
) {
    let (lock, cvar) = &**completions;
    let mut cp = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    cp.queue.push_back(completion);
    cvar.notify_all();
}

fn execute_posix_op(op: IoOp) -> Result<IoOutcome, BrewError> {
    match op {
        IoOp::Read {
            handle,
            offset,
            mut buf,
            len,
        } => {
            if len > buf.capacity() {
                return Err(BrewError::invalid_input(format!(
                    "read len ({len}) exceeds AlignedIoBuffer capacity ({})",
                    buf.capacity()
                )));
            }
            let bytes_read = posix_read_at(&handle, offset, &mut buf.as_mut_slice()[..len])?;
            Ok(IoOutcome::Read { buf, bytes_read })
        }
        IoOp::Write {
            handle,
            offset,
            buf,
            len,
        } => {
            if len > buf.capacity() {
                return Err(BrewError::invalid_input(format!(
                    "write len ({len}) exceeds AlignedIoBuffer capacity ({})",
                    buf.capacity()
                )));
            }
            let bytes_written = posix_write_at(&handle, offset, &buf.as_slice()[..len])?;
            Ok(IoOutcome::Write { buf, bytes_written })
        }
        IoOp::Fdatasync { handle } => {
            handle.sync_data()?;
            Ok(IoOutcome::Synced)
        }
        IoOp::Fsync { handle } => {
            handle.sync_all()?;
            Ok(IoOutcome::Synced)
        }
        IoOp::Truncate { handle, exact_len } => {
            handle.set_len(exact_len)?;
            Ok(IoOutcome::Truncated)
        }
    }
}

#[cfg(unix)]
fn posix_read_at(handle: &FileHandle, offset: u64, dst: &mut [u8]) -> Result<usize, BrewError> {
    use std::os::unix::fs::FileExt;
    loop {
        match handle.file().read_at(dst, offset) {
            Ok(n) => return Ok(n),
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err)
                if err.raw_os_error() == Some(libc::EINVAL) && handle.is_direct_io_active() =>
            {
                let _ = handle.degrade_to_buffered(
                    "PosixPoolBackend read_at received EINVAL on O_DIRECT; retrying buffered",
                )?;
                continue;
            }
            Err(err) => {
                return Err(BrewError::from(err)
                    .with_object_key(handle.path().display().to_string())
                    .with_context("posix pread failed"));
            }
        }
    }
}

#[cfg(unix)]
fn posix_write_at(handle: &FileHandle, offset: u64, src: &[u8]) -> Result<usize, BrewError> {
    use std::os::unix::fs::FileExt;
    let mut written = 0usize;
    while written < src.len() {
        match handle
            .file()
            .write_at(&src[written..], offset + written as u64)
        {
            Ok(0) => {
                return Err(BrewError::io_error("posix pwrite returned 0 bytes written")
                    .with_object_key(handle.path().display().to_string()));
            }
            Ok(n) => written += n,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err)
                if err.raw_os_error() == Some(libc::EINVAL) && handle.is_direct_io_active() =>
            {
                let _ = handle.degrade_to_buffered(
                    "PosixPoolBackend write_at received EINVAL on O_DIRECT; retrying buffered",
                )?;
                continue;
            }
            Err(err) => {
                return Err(BrewError::from(err)
                    .with_object_key(handle.path().display().to_string())
                    .with_context("posix pwrite failed"));
            }
        }
    }
    Ok(written)
}

#[cfg(not(unix))]
fn posix_read_at(handle: &FileHandle, offset: u64, dst: &mut [u8]) -> Result<usize, BrewError> {
    use std::io::{Read, Seek, SeekFrom};
    let mut cloned = handle.file().try_clone().map_err(BrewError::from)?;
    cloned
        .seek(SeekFrom::Start(offset))
        .map_err(BrewError::from)?;
    cloned.read(dst).map_err(BrewError::from)
}

#[cfg(not(unix))]
fn posix_write_at(handle: &FileHandle, offset: u64, src: &[u8]) -> Result<usize, BrewError> {
    use std::io::{Seek, SeekFrom, Write};
    let mut cloned = handle.file().try_clone().map_err(BrewError::from)?;
    cloned
        .seek(SeekFrom::Start(offset))
        .map_err(BrewError::from)?;
    cloned.write_all(src).map_err(BrewError::from)?;
    Ok(src.len())
}

// ============================================================================
// IoUringBackend (Linux production asynchronous backend)
// ============================================================================

#[cfg(target_os = "linux")]
mod linux_uring {
    use std::collections::{HashMap, VecDeque};
    use std::fmt;
    use std::os::fd::{AsRawFd, RawFd};
    use std::sync::{Arc, Condvar, Mutex};
    use std::thread::{self, JoinHandle};
    use std::time::Duration;

    use brew_common::BrewError;
    use io_uring::{IoUring, opcode, squeue, types};

    use super::{IoBackend, IoCompletion, IoOp, IoOutcome, IoSubmission, IoToken};
    use brew_filesystem::FileHandle;

    // Reserved completion tags keep control CQEs distinct from request tokens.
    const WAKE_USER_DATA: u64 = u64::MAX - 1;
    const CANCEL_USER_DATA: u64 = u64::MAX;

    struct UringInbox {
        submissions: VecDeque<IoSubmission>,
        cancels: VecDeque<IoToken>,
        wake_signalled: bool,
        shutdown: bool,
    }

    struct UringCompletions {
        queue: VecDeque<IoCompletion>,
        shutdown: bool,
    }

    struct EventFd(RawFd);

    impl EventFd {
        fn new() -> Result<Self, BrewError> {
            // SAFETY: `eventfd` is a standard Linux syscall taking integer arguments.
            let fd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
            if fd < 0 {
                return Err(BrewError::from(std::io::Error::last_os_error())
                    .with_context("eventfd creation failed for IoUringBackend"));
            }
            Ok(Self(fd))
        }

        fn raw_fd(&self) -> RawFd {
            self.0
        }

        fn signal(&self) {
            let val: u64 = 1;
            // SAFETY: `val` is a valid 8-byte integer buffer; `self.0` is an open eventfd.
            let _ = unsafe {
                libc::write(
                    self.0,
                    (&val as *const u64).cast::<libc::c_void>(),
                    size_of::<u64>(),
                )
            };
        }

        fn drain(&self) {
            let mut val: u64 = 0;
            // SAFETY: `val` is a valid 8-byte writable integer buffer; `self.0` is non-blocking.
            loop {
                let rc = unsafe {
                    libc::read(
                        self.0,
                        (&mut val as *mut u64).cast::<libc::c_void>(),
                        size_of::<u64>(),
                    )
                };
                if rc <= 0 {
                    break;
                }
            }
        }
    }

    impl Drop for EventFd {
        fn drop(&mut self) {
            // SAFETY: `self.0` is exclusively owned by `EventFd`.
            unsafe {
                libc::close(self.0);
            }
        }
    }

    struct InFlightUringOp {
        token: IoToken,
        op: IoOp,
        /// For multi-part writes when the kernel returns a short write.
        write_progress: usize,
    }

    /// Real Linux `io_uring` asynchronous batching backend (`docs/zh/design/runtime.md` §6.3).
    ///
    /// Owns an `IoUring` instance on a dedicated reactor thread woken via `eventfd` + `PollAdd`,
    /// guaranteeing lock-free submit/poll separation, true batch submission per `io_uring_enter`,
    /// buffer pinning for the entire kernel in-flight lifetime, and automatic `O_DIRECT` `EINVAL`
    /// fallback to Buffered I/O.
    pub struct IoUringBackend {
        entries: u32,
        event_fd: Arc<EventFd>,
        inbox: Arc<Mutex<UringInbox>>,
        completions: Arc<(Mutex<UringCompletions>, Condvar)>,
        reactor: Mutex<Option<JoinHandle<()>>>,
    }

    impl fmt::Debug for IoUringBackend {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("IoUringBackend")
                .field("entries", &self.entries)
                .finish()
        }
    }

    impl IoUringBackend {
        /// Initializes a real Linux `io_uring` instance with `entries` SQ entries.
        ///
        /// Returns [`brew_common::ErrorKind::Unsupported`] if the kernel or container `seccomp`
        /// profile forbids `io_uring_setup` (`ENOSYS` / `EPERM` / `EACCES` / `ENOMEM`), enabling
        /// [`crate::IoManager`] to fall back cleanly to [`crate::PosixPoolBackend`].
        pub fn new(entries: u32) -> Result<Self, BrewError> {
            if !entries.is_power_of_two() || !(16..=4096).contains(&entries) {
                return Err(BrewError::invalid_input(format!(
                    "IoUringBackend entries must be a power of 2 in 16..=4096, got {entries}"
                )));
            }

            let ring = IoUring::new(entries).map_err(|err| {
                let raw = err.raw_os_error();
                if matches!(
                    raw,
                    Some(libc::ENOSYS | libc::EPERM | libc::EACCES | libc::ENOMEM | libc::EINVAL)
                ) {
                    BrewError::unsupported(format!(
                        "Linux io_uring_setup unavailable (errno={raw:?}): {err}"
                    ))
                    .with_source(err)
                } else {
                    BrewError::from(err).with_context("Linux io_uring_setup failed")
                }
            })?;

            let event_fd = Arc::new(EventFd::new()?);
            let inbox = Arc::new(Mutex::new(UringInbox {
                submissions: VecDeque::new(),
                cancels: VecDeque::new(),
                wake_signalled: false,
                shutdown: false,
            }));
            let completions = Arc::new((
                Mutex::new(UringCompletions {
                    queue: VecDeque::new(),
                    shutdown: false,
                }),
                Condvar::new(),
            ));

            let efd_clone = Arc::clone(&event_fd);
            let inbox_clone = Arc::clone(&inbox);
            let comp_clone = Arc::clone(&completions);

            let reactor = thread::Builder::new()
                .name("brew-io-uring".to_owned())
                .spawn(move || uring_reactor_loop(ring, efd_clone, inbox_clone, comp_clone))
                .map_err(|err| {
                    BrewError::io_error(format!("failed to spawn IoUringBackend reactor: {err}"))
                        .with_source(err)
                })?;

            Ok(Self {
                entries,
                event_fd,
                inbox,
                completions,
                reactor: Mutex::new(Some(reactor)),
            })
        }

        fn wake_reactor_if_needed(&self, inbox: &mut UringInbox) -> bool {
            if !inbox.wake_signalled {
                inbox.wake_signalled = true;
                true
            } else {
                false
            }
        }
    }

    impl Drop for IoUringBackend {
        fn drop(&mut self) {
            let should_signal = {
                let mut inbox = self
                    .inbox
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                inbox.shutdown = true;
                self.wake_reactor_if_needed(&mut inbox)
            };
            if should_signal {
                self.event_fd.signal();
            }
            {
                let (lock, cvar) = &*self.completions;
                let mut cp = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                cp.shutdown = true;
                cvar.notify_all();
            }
            let handle = self
                .reactor
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .take();
            if let Some(handle) = handle {
                let _ = handle.join();
            }
        }
    }

    impl IoBackend for IoUringBackend {
        fn backend_name(&self) -> &'static str {
            "io_uring"
        }

        fn supports_direct_io(&self) -> bool {
            true
        }

        fn submit_batch(&self, ops: Vec<IoSubmission>) -> Result<usize, BrewError> {
            let count = ops.len();
            if count == 0 {
                return Ok(0);
            }
            let should_signal = {
                let mut inbox = self
                    .inbox
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if inbox.shutdown {
                    return Err(BrewError::cancelled("IoUringBackend is shutting down"));
                }
                inbox.submissions.extend(ops);
                self.wake_reactor_if_needed(&mut inbox)
            };
            if should_signal {
                self.event_fd.signal();
            }
            Ok(count)
        }

        fn poll_completions(
            &self,
            out: &mut Vec<IoCompletion>,
            max_wait_us: u64,
        ) -> Result<usize, BrewError> {
            let (lock, cvar) = &*self.completions;
            let mut cp = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            if cp.queue.is_empty() && !cp.shutdown && max_wait_us > 0 {
                let wait = Duration::from_micros(max_wait_us);
                let (guard, _) = cvar
                    .wait_timeout(cp, wait)
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                cp = guard;
            }
            let before = out.len();
            out.extend(cp.queue.drain(..));
            Ok(out.len() - before)
        }

        fn cancel(&self, token: IoToken) -> Result<(), BrewError> {
            let should_signal = {
                let mut inbox = self
                    .inbox
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if inbox.shutdown {
                    return Ok(());
                }
                inbox.cancels.push_back(token);
                self.wake_reactor_if_needed(&mut inbox)
            };
            if should_signal {
                self.event_fd.signal();
            }
            Ok(())
        }
    }

    fn push_sqe(ring: &mut IoUring, sqe: squeue::Entry) -> Result<(), BrewError> {
        loop {
            // SAFETY: callers ensure all pointers inside `sqe` refer to buffers retained inside
            // `in_flight` until the matching CQE is reaped.
            let pushed = unsafe { ring.submission().push(&sqe) };
            match pushed {
                Ok(()) => return Ok(()),
                Err(_) => {
                    // Submission queue full: flush existing SQEs to kernel and retry push.
                    ring.submit().map_err(|err| {
                        BrewError::from(err).with_context("io_uring submit while flushing full SQ")
                    })?;
                }
            }
        }
    }

    fn build_op_sqe(entry: &mut InFlightUringOp) -> Result<Option<squeue::Entry>, BrewError> {
        let ud = entry.token.as_u64();
        match &mut entry.op {
            IoOp::Read {
                handle,
                offset,
                buf,
                len,
            } => {
                if *len > buf.capacity() || *len > i32::MAX as usize {
                    return Err(BrewError::invalid_input(format!(
                        "invalid io_uring read len {} (buf capacity={})",
                        *len,
                        buf.capacity()
                    )));
                }
                let fd = types::Fd(handle.file().as_raw_fd());
                let sqe = opcode::Read::new(fd, buf.as_mut_ptr(), *len as u32)
                    .offset(*offset)
                    .build()
                    .user_data(ud);
                Ok(Some(sqe))
            }
            IoOp::Write {
                handle,
                offset,
                buf,
                len,
            } => {
                if *len > buf.capacity() || *len > i32::MAX as usize {
                    return Err(BrewError::invalid_input(format!(
                        "invalid io_uring write len {} (buf capacity={})",
                        *len,
                        buf.capacity()
                    )));
                }
                let remaining = len.saturating_sub(entry.write_progress);
                // SAFETY: `entry.write_progress <= *len <= buf.capacity()`.
                let ptr = unsafe { buf.as_ptr().add(entry.write_progress) };
                let fd = types::Fd(handle.file().as_raw_fd());
                let sqe = opcode::Write::new(fd, ptr, remaining as u32)
                    .offset(*offset + entry.write_progress as u64)
                    .build()
                    .user_data(ud);
                Ok(Some(sqe))
            }
            IoOp::Fdatasync { handle } => {
                let fd = types::Fd(handle.file().as_raw_fd());
                let sqe = opcode::Fsync::new(fd)
                    .flags(types::FsyncFlags::DATASYNC)
                    .build()
                    .user_data(ud);
                Ok(Some(sqe))
            }
            IoOp::Fsync { handle } => {
                let fd = types::Fd(handle.file().as_raw_fd());
                let sqe = opcode::Fsync::new(fd).build().user_data(ud);
                Ok(Some(sqe))
            }
            IoOp::Truncate { .. } => Ok(None),
        }
    }

    fn op_handle(op: &IoOp) -> &Arc<FileHandle> {
        match op {
            IoOp::Read { handle, .. }
            | IoOp::Write { handle, .. }
            | IoOp::Fdatasync { handle }
            | IoOp::Fsync { handle }
            | IoOp::Truncate { handle, .. } => handle,
        }
    }

    fn uring_reactor_loop(
        mut ring: IoUring,
        event_fd: Arc<EventFd>,
        inbox: Arc<Mutex<UringInbox>>,
        completions: Arc<(Mutex<UringCompletions>, Condvar)>,
    ) {
        let mut in_flight: HashMap<u64, InFlightUringOp> = HashMap::new();
        let mut wake_armed = false;
        let mut ready_batch: Vec<IoCompletion> = Vec::new();
        let mut local_subs: Vec<IoSubmission> = Vec::new();
        let mut local_cancels: Vec<IoToken> = Vec::new();

        loop {
            // 1. Drain inbox submissions and cancels.
            let shutdown = {
                let mut guard = inbox
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                local_subs.extend(guard.submissions.drain(..));
                local_cancels.extend(guard.cancels.drain(..));
                guard.wake_signalled = false;
                guard.shutdown
            };

            // 2. Enqueue all new submissions into the io_uring SQ (batched).
            for sub in local_subs.drain(..) {
                let token = sub.token;
                if let IoOp::Truncate { handle, exact_len } = sub.op {
                    // Execute ftruncate synchronously for broad Linux kernel compatibility (5.10–6.8+).
                    let outcome = handle.set_len(exact_len).map(|()| IoOutcome::Truncated);
                    ready_batch.push(IoCompletion { token, outcome });
                    continue;
                }

                let mut entry = InFlightUringOp {
                    token,
                    op: sub.op,
                    write_progress: 0,
                };
                match build_op_sqe(&mut entry) {
                    Ok(Some(sqe)) => {
                        let ud = token.as_u64();
                        in_flight.insert(ud, entry);
                        if let Err(err) = push_sqe(&mut ring, sqe) {
                            in_flight.remove(&ud);
                            ready_batch.push(IoCompletion {
                                token,
                                outcome: Err(err),
                            });
                        }
                    }
                    Ok(None) => {}
                    Err(err) => {
                        ready_batch.push(IoCompletion {
                            token,
                            outcome: Err(err),
                        });
                    }
                }
            }

            // 3. Enqueue AsyncCancel SQEs for requested cancels still in-flight.
            for cancel_token in local_cancels.drain(..) {
                let ud = cancel_token.as_u64();
                if in_flight.contains_key(&ud) {
                    let sqe = opcode::AsyncCancel::new(ud)
                        .build()
                        .user_data(CANCEL_USER_DATA);
                    let _ = push_sqe(&mut ring, sqe);
                }
            }

            // 4. Flush any immediate completions (e.g., Truncate or validation errors).
            if !ready_batch.is_empty() {
                let (lock, cvar) = &*completions;
                let mut cp = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                cp.queue.extend(ready_batch.drain(..));
                cvar.notify_all();
            }

            // 5. Terminate cleanly once shutdown is requested and ALL kernel in-flight ops have drained.
            if shutdown && in_flight.is_empty() {
                break;
            }

            // 6. Arm eventfd poll so submitters/shutdown can wake us from submit_and_wait(1).
            if !wake_armed && !shutdown {
                let poll_sqe =
                    opcode::PollAdd::new(types::Fd(event_fd.raw_fd()), libc::POLLIN as u32)
                        .build()
                        .user_data(WAKE_USER_DATA);
                if push_sqe(&mut ring, poll_sqe).is_ok() {
                    wake_armed = true;
                }
            }

            // 7. Submit entire batch in a single `io_uring_enter` and wait for >= 1 CQE.
            loop {
                match ring.submit_and_wait(1) {
                    Ok(_) => break,
                    Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(err) => {
                        // Fail all remaining in-flight ops if the ring itself becomes unusable.
                        let fatal = BrewError::from(err).with_context("io_uring submit_and_wait");
                        for (_, op_entry) in in_flight.drain() {
                            ready_batch.push(IoCompletion {
                                token: op_entry.token,
                                outcome: Err(fatal.clone()),
                            });
                        }
                        if !ready_batch.is_empty() {
                            let (lock, cvar) = &*completions;
                            let mut cp =
                                lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                            cp.queue.extend(ready_batch.drain(..));
                            cvar.notify_all();
                        }
                        return;
                    }
                }
            }

            // 8. Harvest all available CQEs.
            let mut cqe_events: Vec<(u64, i32)> = Vec::new();
            {
                let mut cq = ring.completion();
                for cqe in &mut cq {
                    cqe_events.push((cqe.user_data(), cqe.result()));
                }
            }

            for (ud, res) in cqe_events {
                if ud == WAKE_USER_DATA {
                    wake_armed = false;
                    event_fd.drain();
                    continue;
                }
                if ud == CANCEL_USER_DATA {
                    continue;
                }
                let Some(mut entry) = in_flight.remove(&ud) else {
                    continue;
                };

                if res < 0 {
                    let errno = -res;
                    if errno == libc::EINTR {
                        // Transparently retry interrupted syscall.
                        if let Ok(Some(sqe)) = build_op_sqe(&mut entry) {
                            in_flight.insert(ud, entry);
                            let _ = push_sqe(&mut ring, sqe);
                            continue;
                        }
                    } else if errno == libc::EINVAL
                        && matches!(entry.op, IoOp::Read { .. } | IoOp::Write { .. })
                        && op_handle(&entry.op).is_direct_io_active()
                    {
                        // Transparent O_DIRECT -> Buffered I/O degradation and retry.
                        let _ = op_handle(&entry.op).degrade_to_buffered(
                            "IoUringBackend received EINVAL on O_DIRECT; retrying buffered",
                        );
                        if let Ok(Some(sqe)) = build_op_sqe(&mut entry) {
                            in_flight.insert(ud, entry);
                            let _ = push_sqe(&mut ring, sqe);
                            continue;
                        }
                    }

                    let err = if errno == libc::ECANCELED {
                        BrewError::cancelled(format!("io_uring op {} cancelled", entry.token))
                    } else {
                        let io_err = std::io::Error::from_raw_os_error(errno);
                        BrewError::from(io_err)
                            .with_object_key(op_handle(&entry.op).path().display().to_string())
                            .with_context("io_uring operation failed")
                    };
                    ready_batch.push(IoCompletion {
                        token: entry.token,
                        outcome: Err(err),
                    });
                    continue;
                }

                // Non-negative completion result.
                match entry.op {
                    IoOp::Read { buf, .. } => {
                        ready_batch.push(IoCompletion {
                            token: entry.token,
                            outcome: Ok(IoOutcome::Read {
                                buf,
                                bytes_read: res as usize,
                            }),
                        });
                    }
                    IoOp::Write {
                        handle,
                        offset,
                        buf,
                        len,
                    } => {
                        let wrote = res as usize;
                        let total = entry.write_progress + wrote;
                        if wrote == 0 && total < len {
                            ready_batch.push(IoCompletion {
                                token: entry.token,
                                outcome: Err(BrewError::io_error(
                                    "io_uring write returned 0 bytes before completion",
                                )
                                .with_object_key(handle.path().display().to_string())),
                            });
                        } else if total < len {
                            // Short write: resubmit remaining slice.
                            let mut cont = InFlightUringOp {
                                token: entry.token,
                                op: IoOp::Write {
                                    handle,
                                    offset,
                                    buf,
                                    len,
                                },
                                write_progress: total,
                            };
                            if let Ok(Some(sqe)) = build_op_sqe(&mut cont) {
                                in_flight.insert(ud, cont);
                                let _ = push_sqe(&mut ring, sqe);
                            }
                        } else {
                            ready_batch.push(IoCompletion {
                                token: entry.token,
                                outcome: Ok(IoOutcome::Write {
                                    buf,
                                    bytes_written: total,
                                }),
                            });
                        }
                    }
                    IoOp::Fdatasync { .. } | IoOp::Fsync { .. } => {
                        ready_batch.push(IoCompletion {
                            token: entry.token,
                            outcome: Ok(IoOutcome::Synced),
                        });
                    }
                    IoOp::Truncate { .. } => {
                        ready_batch.push(IoCompletion {
                            token: entry.token,
                            outcome: Ok(IoOutcome::Truncated),
                        });
                    }
                }
            }

            if !ready_batch.is_empty() {
                let (lock, cvar) = &*completions;
                let mut cp = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                cp.queue.extend(ready_batch.drain(..));
                cvar.notify_all();
            }
        }
    }
}

#[cfg(target_os = "linux")]
pub use linux_uring::IoUringBackend;

// ============================================================================
// Dual-Resource Atomic Admission Controller & IoPermit
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SlotKind {
    General,
    ReservedCommit,
}

struct AdmissionState {
    general_slots: usize,
    reserved_commit_slots: usize,
    active_general: usize,
    active_reserved: usize,
}

struct AdmissionInner {
    state: Mutex<AdmissionState>,
    cvar: Condvar,
    initial_readahead_bytes: usize,
    align_bytes: usize,
    readahead_window_bytes: AtomicUsize,
    readahead_shrink_total: AtomicU64,
    backpressure_wait_total: AtomicU64,
}

/// RAII concurrency slot permit managed by [`IoManager`].
///
/// Releasing an [`IoPermit`] immediately returns the slot to either the general or the 15%
/// reserved commit pool and wakes blocked admission waiters.
pub struct IoPermit {
    inner: Arc<AdmissionInner>,
    slot_kind: SlotKind,
    priority: IoPriority,
}

impl fmt::Debug for IoPermit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IoPermit")
            .field("slot_kind", &self.slot_kind)
            .field("priority", &self.priority)
            .finish()
    }
}

impl IoPermit {
    /// Returns the [`IoPriority`] that acquired this permit.
    #[inline]
    pub const fn priority(&self) -> IoPriority {
        self.priority
    }

    /// Returns `true` if this permit was granted from the 15% reserved commit/flush slot pool.
    #[inline]
    pub const fn is_reserved_commit_slot(&self) -> bool {
        matches!(self.slot_kind, SlotKind::ReservedCommit)
    }
}

impl Drop for IoPermit {
    fn drop(&mut self) {
        let mut st = self
            .inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match self.slot_kind {
            SlotKind::General => {
                debug_assert!(st.active_general > 0);
                st.active_general = st.active_general.saturating_sub(1);
            }
            SlotKind::ReservedCommit => {
                debug_assert!(st.active_reserved > 0);
                st.active_reserved = st.active_reserved.saturating_sub(1);
            }
        }
        self.inner.cvar.notify_all();
    }
}

impl AdmissionInner {
    fn try_acquire_permit(self: &Arc<Self>, priority: IoPriority) -> Option<IoPermit> {
        let mut st = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match priority {
            IoPriority::Normal => {
                if st.active_general < st.general_slots {
                    st.active_general += 1;
                    Some(IoPermit {
                        inner: Arc::clone(self),
                        slot_kind: SlotKind::General,
                        priority,
                    })
                } else {
                    None
                }
            }
            IoPriority::CommitReserved => {
                if st.active_general < st.general_slots {
                    st.active_general += 1;
                    Some(IoPermit {
                        inner: Arc::clone(self),
                        slot_kind: SlotKind::General,
                        priority,
                    })
                } else if st.active_reserved < st.reserved_commit_slots {
                    st.active_reserved += 1;
                    Some(IoPermit {
                        inner: Arc::clone(self),
                        slot_kind: SlotKind::ReservedCommit,
                        priority,
                    })
                } else {
                    None
                }
            }
        }
    }

    fn shrink_readahead(&self) -> usize {
        let mut curr = self.readahead_window_bytes.load(Ordering::Acquire);
        loop {
            if curr == 0 {
                return 0;
            }
            let next = if curr <= self.align_bytes {
                0
            } else {
                (curr / 2).max(self.align_bytes)
            };
            match self.readahead_window_bytes.compare_exchange_weak(
                curr,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    self.readahead_shrink_total.fetch_add(1, Ordering::Relaxed);
                    return curr - next;
                }
                Err(obs) => curr = obs,
            }
        }
    }

    fn restore_readahead_step(&self) {
        let target = self.initial_readahead_bytes;
        if target == 0 {
            return;
        }
        let mut curr = self.readahead_window_bytes.load(Ordering::Acquire);
        loop {
            if curr >= target {
                return;
            }
            let next = if curr == 0 {
                self.align_bytes.min(target)
            } else {
                curr.saturating_mul(2).min(target)
            };
            match self.readahead_window_bytes.compare_exchange_weak(
                curr,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(obs) => curr = obs,
            }
        }
    }
}

// ============================================================================
// IoManager
// ============================================================================

/// Point-in-time observability snapshot for [`IoManager`] (`runtime.md` §7.2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IoMetricsSnapshot {
    pub backend_name: &'static str,
    pub io_uring_active: bool,
    pub io_uring_fallback_reason: Option<String>,
    pub align_bytes: usize,
    pub max_concurrency: usize,
    pub general_slots: usize,
    pub reserved_commit_slots: usize,
    pub inflight_general_ops: usize,
    pub inflight_reserved_commit_ops: usize,
    pub inflight_total_ops: usize,
    pub readahead_window_bytes: usize,
    pub readahead_shrink_total: u64,
    pub backpressure_wait_total: u64,
    pub logical_read_requests_total: u64,
    pub logical_write_requests_total: u64,
    pub sync_requests_total: u64,
    pub logical_read_bytes_total: u64,
    pub backend_read_bytes_total: u64,
    pub logical_write_bytes_total: u64,
    pub backend_write_bytes_total: u64,
    pub pooled_buffer_cached_bytes: usize,
}

impl IoMetricsSnapshot {
    /// Derived read amplification ratio (`backend_read_bytes / logical_read_bytes`).
    pub fn read_amplification(&self) -> f64 {
        if self.logical_read_bytes_total == 0 {
            1.0
        } else {
            (self.backend_read_bytes_total as f64) / (self.logical_read_bytes_total as f64)
        }
    }
}

type SyncCompletionSlot = Arc<(Mutex<Option<Result<IoOutcome, BrewError>>>, Condvar)>;

enum CompletionSink {
    Sync(SyncCompletionSlot),
    Callback(Box<dyn FnOnce(Result<IoOutcome, BrewError>) + Send>),
}

struct InFlightWaiter {
    _permit: IoPermit,
    sink: CompletionSink,
}

struct IoManagerInner {
    backend: Arc<dyn IoBackend>,
    io_uring_active: bool,
    io_uring_fallback_reason: Option<String>,
    align_bytes: usize,
    admission_timeout: Duration,
    admission: Arc<AdmissionInner>,
    buffer_pool: AlignedBufferPool,
    #[cfg(feature = "remote-io")]
    fs_tasks: Mutex<HashMap<IoToken, tokio::task::AbortHandle>>,
    next_token: AtomicU64,
    waiters: Mutex<HashMap<IoToken, InFlightWaiter>>,
    shutdown: AtomicBool,

    logical_read_requests_total: AtomicU64,
    logical_write_requests_total: AtomicU64,
    sync_requests_total: AtomicU64,
    logical_read_bytes_total: AtomicU64,
    backend_read_bytes_total: AtomicU64,
    logical_write_bytes_total: AtomicU64,
    backend_write_bytes_total: AtomicU64,
}

impl fmt::Debug for IoManagerInner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IoManagerInner")
            .field("backend", &self.backend.backend_name())
            .field("io_uring_active", &self.io_uring_active)
            .field("align_bytes", &self.align_bytes)
            .finish()
    }
}

struct IoReadaheadReclaimHook {
    io: Weak<IoManagerInner>,
}

impl SoftReclaimHook for IoReadaheadReclaimHook {
    fn stage(&self) -> SoftReclaimStage {
        SoftReclaimStage::ShrinkReadahead
    }

    fn reclaim(&self, target_bytes: usize) -> usize {
        let Some(io) = self.io.upgrade() else {
            return 0;
        };
        let _ = io.admission.shrink_readahead();
        io.buffer_pool.reclaim_cached(target_bytes)
    }
}

#[cfg(feature = "remote-io")]
type FsFuture<T> = std::pin::Pin<Box<dyn Future<Output = Result<T, BrewError>> + Send>>;
#[cfg(feature = "remote-io")]
struct FsRequest<T, F: FnOnce(Result<T, BrewError>)> {
    token: IoToken,
    inner: Arc<IoManagerInner>,
    permit: Option<IoPermit>,
    operation: Option<FsFuture<T>>,
    callback: Option<F>,
}
#[cfg(feature = "remote-io")]
impl<T, F: FnOnce(Result<T, BrewError>)> FsRequest<T, F> {
    async fn run(mut self) {
        let result = self.operation.as_mut().unwrap().await;
        self.finish(result);
    }
    fn finish(&mut self, result: Result<T, BrewError>) {
        if let Some(callback) = self.callback.take() {
            self.inner.fs_tasks.lock().unwrap().remove(&self.token);
            // Drop the response stream and any borrowed buffer before waking
            // the pipeline, including when cancelled before the first poll.
            drop(self.operation.take());
            drop(self.permit.take());
            callback(result);
        }
    }
}
#[cfg(feature = "remote-io")]
impl<T, F: FnOnce(Result<T, BrewError>)> Drop for FsRequest<T, F> {
    fn drop(&mut self) {
        if self.callback.is_some() {
            self.finish(Err(BrewError::cancelled("filesystem operation cancelled")));
        }
    }
}

struct IoManagerHandle {
    #[cfg(feature = "remote-io")]
    network: Mutex<Option<tokio::runtime::Runtime>>,
    inner: Arc<IoManagerInner>,
    _reclaim_guard: SoftReclaimGuard,
    dispatcher: Mutex<Option<JoinHandle<()>>>,
}

impl Drop for IoManagerHandle {
    fn drop(&mut self) {
        #[cfg(feature = "remote-io")]
        if let Some(rt) = self.network.get_mut().unwrap().take() {
            // The final owner can disappear inside a completion callback.
            rt.shutdown_background();
        }
        self.inner.shutdown.store(true, Ordering::Release);
        let handle = self
            .dispatcher
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(handle) = handle {
            let _ = handle.join();
        }
        // Fail any orphaned waiters cleanly and release pooled buffers.
        let orphaned: Vec<InFlightWaiter> = {
            let mut waiters = self
                .inner
                .waiters
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            waiters.drain().map(|(_, w)| w).collect()
        };
        for w in orphaned {
            deliver_completion(w, Err(BrewError::cancelled("IoManager shut down")));
        }
        let _ = self.inner.buffer_pool.drain_cached();
    }
}

/// Asynchronous I/O manager enforcing dual-resource atomic admission, 4 KiB aligned buffering,
/// 15% reserved commit slots, dynamic readahead shrinking, and pluggable Linux `io_uring` /
/// POSIX thread-pool backends (`docs/zh/design/runtime.md` §6).
#[derive(Clone)]
pub struct IoManager {
    handle: Arc<IoManagerHandle>,
}

impl fmt::Debug for IoManager {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IoManager")
            .field("backend", &self.backend_name())
            .field("io_uring_active", &self.is_io_uring_active())
            .field("align_bytes", &self.handle.inner.align_bytes)
            .finish()
    }
}

impl IoManager {
    /// Creates an [`IoManager`] selecting [`IoUringBackend`] on Linux when configured and
    /// permitted by the kernel, transparently falling back to [`PosixPoolBackend`] otherwise.
    pub fn new(
        cfg: IoManagerConfig,
        memory_manager: &Arc<MemoryManager>,
    ) -> Result<Self, BrewError> {
        cfg.validate()?;

        let (backend, io_uring_active, fallback_reason): (
            Arc<dyn IoBackend>,
            bool,
            Option<String>,
        ) = {
            #[cfg(target_os = "linux")]
            {
                if cfg.uring_enabled {
                    match IoUringBackend::new(cfg.uring_entries) {
                        Ok(uring) => (Arc::new(uring), true, None),
                        Err(err) => {
                            let posix = PosixPoolBackend::new(cfg.posix_pool_threads)?;
                            (Arc::new(posix), false, Some(err.to_string()))
                        }
                    }
                } else {
                    let posix = PosixPoolBackend::new(cfg.posix_pool_threads)?;
                    (
                        Arc::new(posix),
                        false,
                        Some("io_uring disabled by configuration".to_owned()),
                    )
                }
            }
            #[cfg(not(target_os = "linux"))]
            {
                let posix = PosixPoolBackend::new(cfg.posix_pool_threads)?;
                let reason = if cfg.uring_enabled {
                    Some("io_uring unavailable on non-Linux platform".to_owned())
                } else {
                    None
                };
                (Arc::new(posix), false, reason)
            }
        };

        if cfg.uring_enabled && !io_uring_active {
            warn!(event_code: "IO_URING_FALLBACK",
                { threads: cfg.posix_pool_threads }, "io_uring unavailable, using POSIX pool");
        }
        Self::from_parts(
            cfg,
            memory_manager,
            backend,
            io_uring_active,
            fallback_reason,
        )
    }

    /// Creates an [`IoManager`] using an explicitly supplied [`IoBackend`] implementation.
    pub fn with_backend(
        cfg: IoManagerConfig,
        memory_manager: &Arc<MemoryManager>,
        backend: Arc<dyn IoBackend>,
    ) -> Result<Self, BrewError> {
        cfg.validate()?;
        let io_uring_active = backend.backend_name() == "io_uring";
        Self::from_parts(cfg, memory_manager, backend, io_uring_active, None)
    }

    fn from_parts(
        cfg: IoManagerConfig,
        memory_manager: &Arc<MemoryManager>,
        backend: Arc<dyn IoBackend>,
        io_uring_active: bool,
        io_uring_fallback_reason: Option<String>,
    ) -> Result<Self, BrewError> {
        let buffer_pool = AlignedBufferPool::new(
            cfg.align_bytes,
            cfg.buffer_pool_bytes.as_usize()?,
            memory_manager,
        )?;
        let reserved_commit_slots = cfg.reserved_commit_slots();
        let general_slots = cfg.general_slots();

        let admission = Arc::new(AdmissionInner {
            state: Mutex::new(AdmissionState {
                general_slots,
                reserved_commit_slots,
                active_general: 0,
                active_reserved: 0,
            }),
            cvar: Condvar::new(),
            initial_readahead_bytes: cfg.readahead_window_bytes.as_usize()?,
            align_bytes: cfg.align_bytes,
            readahead_window_bytes: AtomicUsize::new(cfg.readahead_window_bytes.as_usize()?),
            readahead_shrink_total: AtomicU64::new(0),
            backpressure_wait_total: AtomicU64::new(0),
        });

        let inner = Arc::new(IoManagerInner {
            backend,
            io_uring_active,
            io_uring_fallback_reason,
            align_bytes: cfg.align_bytes,
            admission_timeout: Duration::from_millis(cfg.admission_timeout_ms),
            admission,
            buffer_pool,
            #[cfg(feature = "remote-io")]
            fs_tasks: Mutex::new(HashMap::new()),
            next_token: AtomicU64::new(1),
            waiters: Mutex::new(HashMap::new()),
            shutdown: AtomicBool::new(false),
            logical_read_requests_total: AtomicU64::new(0),
            logical_write_requests_total: AtomicU64::new(0),
            sync_requests_total: AtomicU64::new(0),
            logical_read_bytes_total: AtomicU64::new(0),
            backend_read_bytes_total: AtomicU64::new(0),
            logical_write_bytes_total: AtomicU64::new(0),
            backend_write_bytes_total: AtomicU64::new(0),
        });

        let reclaim_guard =
            memory_manager.register_soft_reclaim_hook(Arc::new(IoReadaheadReclaimHook {
                io: Arc::downgrade(&inner),
            }));

        let dispatch_inner = Arc::clone(&inner);
        let dispatcher = thread::Builder::new()
            .name("brew-io-dispatch".to_owned())
            .spawn(move || io_dispatch_loop(dispatch_inner))
            .map_err(|err| {
                BrewError::io_error(format!("failed to spawn IoManager dispatcher: {err}"))
                    .with_source(err)
            })?;

        Ok(Self {
            handle: Arc::new(IoManagerHandle {
                #[cfg(feature = "remote-io")]
                network: Mutex::new(None),
                inner,
                _reclaim_guard: reclaim_guard,
                dispatcher: Mutex::new(Some(dispatcher)),
            }),
        })
    }

    /// Active backend name (`"io_uring"`, `"posix_pool"`, or custom test backend name).
    #[inline]
    pub fn backend_name(&self) -> &'static str {
        self.handle.inner.backend.backend_name()
    }

    /// Returns `true` if Linux `IoUringBackend` is active.
    #[inline]
    pub fn is_io_uring_active(&self) -> bool {
        self.handle.inner.io_uring_active
    }

    /// Returns the reason `IoUringBackend` fell back to `PosixPoolBackend`, if applicable.
    #[inline]
    pub fn io_uring_fallback_reason(&self) -> Option<&str> {
        self.handle.inner.io_uring_fallback_reason.as_deref()
    }

    /// Current dynamic asynchronous readahead window in bytes.
    #[inline]
    pub fn readahead_window_bytes(&self) -> usize {
        self.handle
            .inner
            .admission
            .readahead_window_bytes
            .load(Ordering::Acquire)
    }

    /// Manually shrinks the dynamic readahead window by half (down to `0`).
    pub fn shrink_readahead(&self) -> usize {
        self.handle.inner.admission.shrink_readahead()
    }

    /// Gradually restores one step of the dynamic readahead window when pressure clears.
    pub fn restore_readahead_step(&self) {
        self.handle.inner.admission.restore_readahead_step();
    }

    /// Drains all idle cached buffers in the 4 KiB aligned page pool back to `MemoryManager`.
    pub fn drain_buffer_pool(&self) -> usize {
        self.handle.inner.buffer_pool.drain_cached()
    }

    /// Non-blocking acquisition of a concurrency [`IoPermit`] alone (useful for slot isolation tests).
    pub fn try_acquire_permit(&self, priority: IoPriority) -> Option<IoPermit> {
        self.handle.inner.admission.try_acquire_permit(priority)
    }

    /// Non-blocking atomic dual-resource admission of BOTH [`IoPermit`] and [`AlignedIoBuffer`].
    ///
    /// Never leaks or holds one resource when the other is unavailable.
    pub fn try_acquire_admission(
        &self,
        min_bytes: usize,
        align: usize,
        priority: IoPriority,
    ) -> Result<(IoPermit, AlignedIoBuffer), BrewError> {
        let Some(permit) = self.handle.inner.admission.try_acquire_permit(priority) else {
            return Err(BrewError::resource_exhausted(format!(
                "I/O concurrency slots exhausted for priority {priority:?}"
            )));
        };
        match self.handle.inner.buffer_pool.try_acquire(
            min_bytes,
            align,
            priority.allocation_priority(),
        ) {
            Ok(buf) => Ok((permit, buf)),
            Err(err) => {
                // Immediately release permit so we NEVER hold a slot while missing buffer budget.
                drop(permit);
                Err(err)
            }
        }
    }

    /// Atomic dual-resource admission with bounded wait and dynamic readahead shrinking under backpressure.
    fn acquire_admission(
        &self,
        min_bytes: usize,
        align: usize,
        priority: IoPriority,
    ) -> Result<(IoPermit, AlignedIoBuffer), BrewError> {
        let deadline = Instant::now() + self.handle.inner.admission_timeout;
        let mut waited_once = false;

        loop {
            match self.try_acquire_admission(min_bytes, align, priority) {
                Ok(pair) => return Ok(pair),
                Err(err) => {
                    if !waited_once {
                        waited_once = true;
                        self.handle
                            .inner
                            .admission
                            .backpressure_wait_total
                            .fetch_add(1, Ordering::Relaxed);
                        if priority == IoPriority::Normal {
                            let _ = self.handle.inner.admission.shrink_readahead();
                        }
                    }

                    let now = Instant::now();
                    if now >= deadline {
                        return Err(err.with_context(format!(
                            "I/O dual-resource admission timed out after {}ms (priority={priority:?}, bytes={min_bytes})",
                            self.handle.inner.admission_timeout.as_millis()
                        )));
                    }

                    let wait_slice = deadline
                        .saturating_duration_since(now)
                        .min(ADMISSION_WAIT_STEP);
                    let guard = self
                        .handle
                        .inner
                        .admission
                        .state
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    let _ = self
                        .handle
                        .inner
                        .admission
                        .cvar
                        .wait_timeout(guard, wait_slice)
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                }
            }
        }
    }

    /// Acquires only an [`IoPermit`] with bounded wait (for sync/truncate ops needing no data buffer).
    fn acquire_permit_blocking(&self, priority: IoPriority) -> Result<IoPermit, BrewError> {
        let deadline = Instant::now() + self.handle.inner.admission_timeout;
        let mut waited_once = false;

        loop {
            if let Some(permit) = self.handle.inner.admission.try_acquire_permit(priority) {
                return Ok(permit);
            }
            if !waited_once {
                waited_once = true;
                self.handle
                    .inner
                    .admission
                    .backpressure_wait_total
                    .fetch_add(1, Ordering::Relaxed);
                if priority == IoPriority::Normal {
                    let _ = self.handle.inner.admission.shrink_readahead();
                }
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(BrewError::resource_exhausted(format!(
                    "I/O permit admission timed out after {}ms (priority={priority:?})",
                    self.handle.inner.admission_timeout.as_millis()
                )));
            }
            let wait_slice = deadline
                .saturating_duration_since(now)
                .min(ADMISSION_WAIT_STEP);
            let guard = self
                .handle
                .inner
                .admission
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let _ = self
                .handle
                .inner
                .admission
                .cvar
                .wait_timeout(guard, wait_slice)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }

    /// Reads an arbitrary logical byte range `[offset, offset + len)` from `handle`.
    ///
    /// Under `O_DIRECT`, automatically expands `[offset, offset + len)` to aligned page boundaries,
    /// performs aligned backend I/O into a 4 KiB+ aligned buffer, clamps to EOF, and returns a
    /// zero-copy [`IoReadSlice`] covering the exact logical interval.
    pub fn read_range(
        &self,
        handle: &Arc<FileHandle>,
        offset: u64,
        len: usize,
        priority: IoPriority,
    ) -> Result<IoReadSlice, BrewError> {
        if !handle.can_read() {
            return Err(BrewError::permission_denied(format!(
                "cannot read from write-only FileHandle `{}`",
                handle.path().display()
            )));
        }
        if len == 0 {
            return Ok(IoReadSlice::empty());
        }

        let align = self.handle.inner.align_bytes.max(handle.align_bytes());
        let use_aligned_window = handle.is_direct_io_active();

        let (read_off, read_len, lead) = if use_aligned_window {
            let align_u64 = align as u64;
            let aligned_off = offset & !(align_u64 - 1);
            let logical_end = offset.checked_add(len as u64).ok_or_else(|| {
                BrewError::invalid_input(format!("read range overflow: offset={offset}, len={len}"))
            })?;
            let aligned_end = align_up_u64(logical_end, align_u64)?;
            let aligned_len = usize::try_from(aligned_end - aligned_off)
                .map_err(|_| BrewError::invalid_input("aligned read length exceeds usize::MAX"))?;
            (aligned_off, aligned_len, (offset - aligned_off) as usize)
        } else {
            (offset, len, 0usize)
        };

        let (permit, buf) = self.acquire_admission(read_len, align, priority)?;
        let outcome = self.execute_sync_op(
            permit,
            IoOp::Read {
                handle: Arc::clone(handle),
                offset: read_off,
                buf,
                len: read_len,
            },
        )?;

        let (mut buf, mut bytes_read) = match outcome {
            IoOutcome::Read { buf, bytes_read } => (buf, bytes_read),
            _ => {
                return Err(BrewError::internal(
                    "IoBackend returned non-Read outcome for IoOp::Read",
                ));
            }
        };

        // Handle short reads prior to EOF by continuing until either requested bytes are filled or EOF.
        let need_end = lead + len;
        if bytes_read > 0 && bytes_read < need_end {
            let file_len = handle.logical_len().unwrap_or(0);
            let target_end = file_len.saturating_sub(read_off).min(read_len as u64) as usize;
            while bytes_read < target_end {
                let rem_off = read_off + bytes_read as u64;
                let rem_len = if handle.is_direct_io_active() {
                    align_up_usize(target_end - bytes_read, align)?
                } else {
                    target_end - bytes_read
                };
                let (p2, b2) = self.acquire_admission(rem_len, align, priority)?;
                let out2 = self.execute_sync_op(
                    p2,
                    IoOp::Read {
                        handle: Arc::clone(handle),
                        offset: rem_off,
                        buf: b2,
                        len: rem_len,
                    },
                )?;
                let (b2, n2) = match out2 {
                    IoOutcome::Read { buf, bytes_read } => (buf, bytes_read),
                    _ => break,
                };
                if n2 == 0 {
                    break;
                }
                let copy_n = n2.min(read_len - bytes_read);
                buf.as_mut_slice()[bytes_read..bytes_read + copy_n]
                    .copy_from_slice(&b2.as_slice()[..copy_n]);
                bytes_read += copy_n;
            }
        }

        let logical_len = bytes_read.saturating_sub(lead).min(len);
        self.handle
            .inner
            .logical_read_requests_total
            .fetch_add(1, Ordering::Relaxed);
        self.handle
            .inner
            .logical_read_bytes_total
            .fetch_add(logical_len as u64, Ordering::Relaxed);
        self.handle
            .inner
            .backend_read_bytes_total
            .fetch_add(bytes_read as u64, Ordering::Relaxed);

        if !handle.is_direct_io_active() && handle.streaming() {
            handle.advise_dontneed(offset, logical_len as u64);
        }

        Ok(IoReadSlice {
            buf: Some(buf),
            logical_offset: lead,
            logical_len,
            backend_bytes: bytes_read,
        })
    }

    /// Initialize the dedicated executor at engine assembly. The server's
    /// network runtime is never borrowed, even when the engine is embedded.
    #[cfg(feature = "remote-io")]
    pub fn enable_remote_io(&self, threads: usize) -> Result<(), BrewError> {
        if threads == 0 {
            return Err(BrewError::invalid_input("remote I/O requires workers"));
        }
        let mut runtime = self.handle.network.lock().unwrap();
        if runtime.is_some() {
            return Err(BrewError::invalid_input("remote I/O already running"));
        }
        *runtime = Some(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(threads)
                .thread_name("brew-remote-io")
                .enable_all()
                .build()?,
        );
        Ok(())
    }

    /// Admit a filesystem range without waiting for a slot or buffer. For local
    /// descriptors use try_submit_read_async to retain the io_uring fast path.
    #[cfg(feature = "remote-io")]
    pub fn try_submit_range<F>(
        &self,
        fs: Arc<dyn brew_filesystem::FileSystem>,
        key: String,
        range: std::ops::Range<u64>,
        priority: IoPriority,
        on_complete: F,
    ) -> Result<IoToken, BrewError>
    where
        F: FnOnce(Result<IoReadSlice, BrewError>) + Send + 'static,
    {
        use brew_filesystem::FsCapabilities;
        let caps = fs.capabilities();
        if !caps.contains(FsCapabilities::RANGE_READ) {
            return Err(BrewError::unsupported("filesystem cannot read"));
        }
        let len = range
            .end
            .checked_sub(range.start)
            .and_then(|n| usize::try_from(n).ok())
            .filter(|n| *n > 0)
            .ok_or_else(|| BrewError::invalid_input("invalid filesystem range"))?;
        let inner = Arc::clone(&self.handle.inner);
        let (permit, mut buf) = self.try_acquire_admission(len, inner.align_bytes, priority)?;
        let operation = async move {
            fs.read_range_into(&key, range, &mut buf.as_mut_slice()[..len])
                .await?;
            inner
                .logical_read_requests_total
                .fetch_add(1, Ordering::Relaxed);
            inner
                .logical_read_bytes_total
                .fetch_add(len as u64, Ordering::Relaxed);
            inner
                .backend_read_bytes_total
                .fetch_add(len as u64, Ordering::Relaxed);
            Ok(IoReadSlice {
                buf: Some(buf),
                logical_offset: 0,
                logical_len: len,
                backend_bytes: len,
            })
        };
        self.submit_fs(
            permit,
            caps.contains(FsCapabilities::BLOCKING),
            operation,
            on_complete,
        )
    }

    /// Schedule nonblocking control operations (client setup, metadata or CAS).
    /// Use try_submit_range for bulk reads. An interrupted write may have landed.
    #[cfg(feature = "remote-io")]
    pub fn try_submit_remote<T: Send + 'static>(
        &self,
        priority: IoPriority,
        operation: impl Future<Output = Result<T, BrewError>> + Send + 'static,
        on_complete: impl FnOnce(Result<T, BrewError>) + Send + 'static,
    ) -> Result<IoToken, BrewError> {
        let permit = self
            .try_acquire_permit(priority)
            .ok_or_else(|| BrewError::resource_exhausted("I/O slots exhausted"))?;
        self.submit_fs(permit, false, operation, on_complete)
    }
    #[cfg(feature = "remote-io")]
    fn submit_fs<T: Send + 'static>(
        &self,
        permit: IoPermit,
        blocking: bool,
        operation: impl Future<Output = Result<T, BrewError>> + Send + 'static,
        on_complete: impl FnOnce(Result<T, BrewError>) + Send + 'static,
    ) -> Result<IoToken, BrewError> {
        let handle = self
            .handle
            .network
            .lock()
            .unwrap()
            .as_ref()
            .ok_or_else(|| BrewError::invalid_input("remote I/O disabled"))?
            .handle()
            .clone();
        let inner = &self.handle.inner;
        let token = self.next_token();
        let request = FsRequest {
            token,
            inner: Arc::clone(inner),
            permit: Some(permit),
            operation: Some(Box::pin(operation)),
            callback: Some(on_complete),
        };
        // A fast completion must not remove its token before insertion.
        let mut ranges = inner.fs_tasks.lock().unwrap();
        let future = request.run();
        let job = if blocking {
            let driver = handle.clone();
            handle.spawn_blocking(move || driver.block_on(future))
        } else {
            handle.spawn(future)
        };
        ranges.insert(token, job.abort_handle());
        Ok(token)
    }

    /// Submits a non-blocking asynchronous read and invokes `on_complete` when the backend finishes.
    ///
    /// Returns the assigned [`IoToken`] (which can be passed to [`Self::cancel`]).
    pub fn submit_read_async<F>(
        &self,
        handle: &Arc<FileHandle>,
        offset: u64,
        len: usize,
        priority: IoPriority,
        on_complete: F,
    ) -> Result<IoToken, BrewError>
    where
        F: FnOnce(Result<IoReadSlice, BrewError>) + Send + 'static,
    {
        self.submit_read_impl(handle, offset, len, priority, on_complete, true)
    }

    /// Asynchronous read with immediate admission failure instead of waiting
    /// for permits or buffer space on a compute worker.
    pub fn try_submit_read_async<F>(
        &self,
        handle: &Arc<FileHandle>,
        offset: u64,
        len: usize,
        priority: IoPriority,
        on_complete: F,
    ) -> Result<IoToken, BrewError>
    where
        F: FnOnce(Result<IoReadSlice, BrewError>) + Send + 'static,
    {
        self.submit_read_impl(handle, offset, len, priority, on_complete, false)
    }

    fn submit_read_impl<F>(
        &self,
        handle: &Arc<FileHandle>,
        offset: u64,
        len: usize,
        priority: IoPriority,
        on_complete: F,
        wait_for_admission: bool,
    ) -> Result<IoToken, BrewError>
    where
        F: FnOnce(Result<IoReadSlice, BrewError>) + Send + 'static,
    {
        if !handle.can_read() {
            return Err(BrewError::permission_denied(format!(
                "cannot read from write-only FileHandle `{}`",
                handle.path().display()
            )));
        }
        let token = self.next_token();
        if len == 0 {
            on_complete(Ok(IoReadSlice::empty()));
            return Ok(token);
        }

        let align = self.handle.inner.align_bytes.max(handle.align_bytes());
        let (read_off, read_len, lead) = if handle.is_direct_io_active() {
            let align_u64 = align as u64;
            let aligned_off = offset & !(align_u64 - 1);
            let logical_end = offset.checked_add(len as u64).ok_or_else(|| {
                BrewError::invalid_input(format!("read range overflow: offset={offset}, len={len}"))
            })?;
            let aligned_end = align_up_u64(logical_end, align_u64)?;
            let aligned_len = usize::try_from(aligned_end - aligned_off)
                .map_err(|_| BrewError::invalid_input("aligned read length exceeds usize::MAX"))?;
            (aligned_off, aligned_len, (offset - aligned_off) as usize)
        } else {
            (offset, len, 0usize)
        };

        let (permit, buf) = if wait_for_admission {
            self.acquire_admission(read_len, align, priority)?
        } else {
            self.try_acquire_admission(read_len, align, priority)?
        };
        let inner = Arc::clone(&self.handle.inner);
        let handle_cb = Arc::clone(handle);

        let sink = CompletionSink::Callback(Box::new(move |res| match res {
            Ok(IoOutcome::Read { buf, bytes_read }) => {
                let logical_len = bytes_read.saturating_sub(lead).min(len);
                inner
                    .logical_read_requests_total
                    .fetch_add(1, Ordering::Relaxed);
                inner
                    .logical_read_bytes_total
                    .fetch_add(logical_len as u64, Ordering::Relaxed);
                inner
                    .backend_read_bytes_total
                    .fetch_add(bytes_read as u64, Ordering::Relaxed);
                if !handle_cb.is_direct_io_active() && handle_cb.streaming() {
                    handle_cb.advise_dontneed(offset, logical_len as u64);
                }
                on_complete(Ok(IoReadSlice {
                    buf: Some(buf),
                    logical_offset: lead,
                    logical_len,
                    backend_bytes: bytes_read,
                }));
            }
            Ok(_) => on_complete(Err(BrewError::internal(
                "IoBackend returned non-Read outcome for async read",
            ))),
            Err(err) => on_complete(Err(err)),
        }));

        {
            let mut waiters = self
                .handle
                .inner
                .waiters
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            waiters.insert(
                token,
                InFlightWaiter {
                    _permit: permit,
                    sink,
                },
            );
        }

        if let Err(err) = self.handle.inner.backend.submit_batch(vec![IoSubmission {
            token,
            op: IoOp::Read {
                handle: Arc::clone(handle),
                offset: read_off,
                buf,
                len: read_len,
            },
        }]) {
            let mut waiters = self
                .handle
                .inner
                .waiters
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            waiters.remove(&token);
            return Err(err);
        }

        Ok(token)
    }

    /// Writes `data` at arbitrary `offset`, handling `O_DIRECT` alignment, zero-padded non-4 KiB
    /// tail writes with exact `ftruncate`, mid-file unaligned read-modify-write, and buffered fallback.
    pub fn write_at(
        &self,
        handle: &Arc<FileHandle>,
        offset: u64,
        data: &[u8],
        priority: IoPriority,
    ) -> Result<usize, BrewError> {
        if !handle.can_write() {
            return Err(BrewError::permission_denied(format!(
                "cannot write to read-only FileHandle `{}`",
                handle.path().display()
            )));
        }
        if data.is_empty() {
            return Ok(0);
        }

        let align = self.handle.inner.align_bytes.max(handle.align_bytes());
        let align_u64 = align as u64;
        let new_end = offset.checked_add(data.len() as u64).ok_or_else(|| {
            BrewError::invalid_input(format!(
                "write range overflow: offset={offset}, len={}",
                data.len()
            ))
        })?;

        if !handle.is_direct_io_active() {
            let (permit, mut buf) = self.acquire_admission(data.len(), align, priority)?;
            buf.as_mut_slice()[..data.len()].copy_from_slice(data);
            let outcome = self.execute_sync_op(
                permit,
                IoOp::Write {
                    handle: Arc::clone(handle),
                    offset,
                    buf,
                    len: data.len(),
                },
            )?;
            let written = match outcome {
                IoOutcome::Write { bytes_written, .. } => bytes_written,
                _ => {
                    return Err(BrewError::internal(
                        "IoBackend returned non-Write outcome for IoOp::Write",
                    ));
                }
            };
            self.record_write_metrics(data.len(), written);
            if handle.streaming() {
                handle.advise_dontneed(offset, written as u64);
            }
            return Ok(written);
        }

        // Fast path under O_DIRECT: both offset and length are aligned multiples of `align`.
        if offset.is_multiple_of(align_u64) && data.len().is_multiple_of(align) {
            let (permit, mut buf) = self.acquire_admission(data.len(), align, priority)?;
            buf.as_mut_slice()[..data.len()].copy_from_slice(data);
            let outcome = self.execute_sync_op(
                permit,
                IoOp::Write {
                    handle: Arc::clone(handle),
                    offset,
                    buf,
                    len: data.len(),
                },
            )?;
            let written = match outcome {
                IoOutcome::Write { bytes_written, .. } => bytes_written,
                _ => {
                    return Err(BrewError::internal(
                        "IoBackend returned non-Write outcome for aligned IoOp::Write",
                    ));
                }
            };
            self.record_write_metrics(data.len(), written);
            return Ok(data.len());
        }

        // Unaligned offset and/or non-4 KiB tail under O_DIRECT:
        // Zero-pad aligned tail + exact ftruncate (default strategy, `runtime.md` §6.3),
        // preserving any existing surrounding bytes when overwriting mid-file or unaligned prefix.
        let old_len = handle.logical_len()?;
        let aligned_off = offset & !(align_u64 - 1);
        let aligned_end = align_up_u64(new_end, align_u64)?;
        let aligned_len = usize::try_from(aligned_end - aligned_off)
            .map_err(|_| BrewError::invalid_input("aligned write length exceeds usize::MAX"))?;
        let lead = (offset - aligned_off) as usize;

        let needs_rmw =
            (lead > 0 && aligned_off < old_len) || (new_end < old_len && new_end < aligned_end);

        let (permit, mut buf) = self.acquire_admission(aligned_len, align, priority)?;
        // Always start with clean zeroed tail padding so recycled buffers never leak stale bytes.
        buf.as_mut_slice()[..aligned_len].fill(0);

        if needs_rmw {
            if !handle.can_read() {
                drop(permit);
                return Err(BrewError::invalid_input(format!(
                    "unaligned mid-file O_DIRECT write requires readable FileHandle `{}`",
                    handle.path().display()
                )));
            }
            let read_outcome = self.execute_sync_op(
                permit,
                IoOp::Read {
                    handle: Arc::clone(handle),
                    offset: aligned_off,
                    buf,
                    len: aligned_len,
                },
            )?;
            let (mut existing_buf, read_n) = match read_outcome {
                IoOutcome::Read { buf, bytes_read } => (buf, bytes_read),
                _ => {
                    return Err(BrewError::internal(
                        "IoBackend returned non-Read outcome during unaligned write RMW",
                    ));
                }
            };
            if read_n < aligned_len {
                existing_buf.as_mut_slice()[read_n..aligned_len].fill(0);
            }
            existing_buf.as_mut_slice()[lead..lead + data.len()].copy_from_slice(data);

            let write_permit = self.acquire_permit_blocking(priority)?;
            let write_outcome = self.execute_sync_op(
                write_permit,
                IoOp::Write {
                    handle: Arc::clone(handle),
                    offset: aligned_off,
                    buf: existing_buf,
                    len: aligned_len,
                },
            )?;
            let backend_written = match write_outcome {
                IoOutcome::Write { bytes_written, .. } => bytes_written,
                _ => aligned_len,
            };
            let target_len = old_len.max(new_end);
            if aligned_end > target_len {
                let trunc_permit = self.acquire_permit_blocking(priority)?;
                let _ = self.execute_sync_op(
                    trunc_permit,
                    IoOp::Truncate {
                        handle: Arc::clone(handle),
                        exact_len: target_len,
                    },
                )?;
            }
            self.record_write_metrics(data.len(), backend_written);
            return Ok(data.len());
        }

        // Standard sequential non-4 KiB tail write (aligned offset or extending past EOF):
        // copy data, leave zero-padded tail, write full aligned block, and ftruncate to `new_end`.
        buf.as_mut_slice()[lead..lead + data.len()].copy_from_slice(data);
        let write_outcome = self.execute_sync_op(
            permit,
            IoOp::Write {
                handle: Arc::clone(handle),
                offset: aligned_off,
                buf,
                len: aligned_len,
            },
        )?;
        let backend_written = match write_outcome {
            IoOutcome::Write { bytes_written, .. } => bytes_written,
            _ => aligned_len,
        };

        let target_len = old_len.max(new_end);
        if aligned_end > target_len {
            let trunc_permit = self.acquire_permit_blocking(priority)?;
            let _ = self.execute_sync_op(
                trunc_permit,
                IoOp::Truncate {
                    handle: Arc::clone(handle),
                    exact_len: target_len,
                },
            )?;
        }

        self.record_write_metrics(data.len(), backend_written);
        Ok(data.len())
    }

    /// Synchronizes file data (`fdatasync`) via the active backend.
    pub fn fdatasync(
        &self,
        handle: &Arc<FileHandle>,
        priority: IoPriority,
    ) -> Result<(), BrewError> {
        let permit = self.acquire_permit_blocking(priority)?;
        let _ = self.execute_sync_op(
            permit,
            IoOp::Fdatasync {
                handle: Arc::clone(handle),
            },
        )?;
        self.handle
            .inner
            .sync_requests_total
            .fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Synchronizes file data and metadata (`fsync`) via the active backend.
    pub fn fsync(&self, handle: &Arc<FileHandle>, priority: IoPriority) -> Result<(), BrewError> {
        let permit = self.acquire_permit_blocking(priority)?;
        let _ = self.execute_sync_op(
            permit,
            IoOp::Fsync {
                handle: Arc::clone(handle),
            },
        )?;
        self.handle
            .inner
            .sync_requests_total
            .fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Truncates a file to `exact_len` via the active backend.
    pub fn truncate(
        &self,
        handle: &Arc<FileHandle>,
        exact_len: u64,
        priority: IoPriority,
    ) -> Result<(), BrewError> {
        let permit = self.acquire_permit_blocking(priority)?;
        let _ = self.execute_sync_op(
            permit,
            IoOp::Truncate {
                handle: Arc::clone(handle),
                exact_len,
            },
        )?;
        Ok(())
    }

    /// Requests cancellation of an in-flight asynchronous operation.
    pub fn cancel(&self, token: IoToken) -> Result<(), BrewError> {
        #[cfg(feature = "remote-io")]
        {
            let task = self
                .handle
                .inner
                .fs_tasks
                .lock()
                .unwrap()
                .get(&token)
                .cloned();
            if let Some(task) = task {
                task.abort();
                return Ok(());
            }
        }
        self.handle.inner.backend.cancel(token)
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
        let weak = Arc::downgrade(&self.handle.inner);
        registry.register_batch(
            vec![
                metric("io.uring_active", "Kernel ring active", Gauge, Count),
                metric("io.alignment_bytes", "Buffer alignment", Gauge, Bytes),
                metric(
                    "io.max_concurrency",
                    "Maximum I/O concurrency",
                    Gauge,
                    Count,
                ),
                metric("io.slots", "Available lane capacity", Gauge, Count)
                    .with_label("lane", "general"),
                metric("io.slots", "Available lane capacity", Gauge, Count)
                    .with_label("lane", "commit"),
                metric("io.inflight", "In-flight operations", Gauge, Count)
                    .with_label("lane", "general"),
                metric("io.inflight", "In-flight operations", Gauge, Count)
                    .with_label("lane", "commit"),
                metric(
                    "io.readahead_window_bytes",
                    "Current read-ahead window",
                    Gauge,
                    Bytes,
                ),
                metric(
                    "io.readahead_shrink_total",
                    "Read-ahead reductions",
                    Counter,
                    Count,
                ),
                metric(
                    "io.backpressure_wait_total",
                    "Waits for admission",
                    Counter,
                    Count,
                ),
                metric(
                    "io.logical_requests_total",
                    "Logical I/O requests",
                    Counter,
                    Count,
                )
                .with_label("operation", "read"),
                metric(
                    "io.logical_requests_total",
                    "Logical I/O requests",
                    Counter,
                    Count,
                )
                .with_label("operation", "write"),
                metric(
                    "io.sync_requests_total",
                    "File sync requests",
                    Counter,
                    Count,
                ),
                metric("io.logical_bytes_total", "Logical bytes", Counter, Bytes)
                    .with_label("operation", "read"),
                metric("io.logical_bytes_total", "Logical bytes", Counter, Bytes)
                    .with_label("operation", "write"),
                metric("io.backend_bytes_total", "Backend bytes", Counter, Bytes)
                    .with_label("operation", "read"),
                metric("io.backend_bytes_total", "Backend bytes", Counter, Bytes)
                    .with_label("operation", "write"),
                metric(
                    "io.pooled_buffer_cached_bytes",
                    "Cached aligned buffer capacity",
                    Gauge,
                    Bytes,
                ),
            ],
            move || {
                let s = Self::snapshot_inner(weak.upgrade()?.as_ref());
                Some(vec![
                    MetricValue::Gauge(s.io_uring_active as i128),
                    MetricValue::Gauge(s.align_bytes as i128),
                    MetricValue::Gauge(s.max_concurrency as i128),
                    MetricValue::Gauge(s.general_slots as i128),
                    MetricValue::Gauge(s.reserved_commit_slots as i128),
                    MetricValue::Gauge(s.inflight_general_ops as i128),
                    MetricValue::Gauge(s.inflight_reserved_commit_ops as i128),
                    MetricValue::Gauge(s.readahead_window_bytes as i128),
                    MetricValue::Counter(s.readahead_shrink_total),
                    MetricValue::Counter(s.backpressure_wait_total),
                    MetricValue::Counter(s.logical_read_requests_total),
                    MetricValue::Counter(s.logical_write_requests_total),
                    MetricValue::Counter(s.sync_requests_total),
                    MetricValue::Counter(s.logical_read_bytes_total),
                    MetricValue::Counter(s.logical_write_bytes_total),
                    MetricValue::Counter(s.backend_read_bytes_total),
                    MetricValue::Counter(s.backend_write_bytes_total),
                    MetricValue::Gauge(s.pooled_buffer_cached_bytes as i128),
                ])
            },
        )
    }

    /// Captures a point-in-time [`IoMetricsSnapshot`].
    pub fn metrics_snapshot(&self) -> IoMetricsSnapshot {
        Self::snapshot_inner(&self.handle.inner)
    }

    fn snapshot_inner(inner: &IoManagerInner) -> IoMetricsSnapshot {
        let (general_slots, reserved_commit_slots, active_general, active_reserved) = {
            let st = inner
                .admission
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            (
                st.general_slots,
                st.reserved_commit_slots,
                st.active_general,
                st.active_reserved,
            )
        };
        IoMetricsSnapshot {
            backend_name: inner.backend.backend_name(),
            io_uring_active: inner.io_uring_active,
            io_uring_fallback_reason: inner.io_uring_fallback_reason.clone(),
            align_bytes: inner.align_bytes,
            max_concurrency: general_slots + reserved_commit_slots,
            general_slots,
            reserved_commit_slots,
            inflight_general_ops: active_general,
            inflight_reserved_commit_ops: active_reserved,
            inflight_total_ops: active_general + active_reserved,
            readahead_window_bytes: inner
                .admission
                .readahead_window_bytes
                .load(Ordering::Acquire),
            readahead_shrink_total: inner
                .admission
                .readahead_shrink_total
                .load(Ordering::Relaxed),
            backpressure_wait_total: inner
                .admission
                .backpressure_wait_total
                .load(Ordering::Relaxed),
            logical_read_requests_total: inner.logical_read_requests_total.load(Ordering::Relaxed),
            logical_write_requests_total: inner
                .logical_write_requests_total
                .load(Ordering::Relaxed),
            sync_requests_total: inner.sync_requests_total.load(Ordering::Relaxed),
            logical_read_bytes_total: inner.logical_read_bytes_total.load(Ordering::Relaxed),
            backend_read_bytes_total: inner.backend_read_bytes_total.load(Ordering::Relaxed),
            logical_write_bytes_total: inner.logical_write_bytes_total.load(Ordering::Relaxed),
            backend_write_bytes_total: inner.backend_write_bytes_total.load(Ordering::Relaxed),
            pooled_buffer_cached_bytes: inner.buffer_pool.cached_bytes(),
        }
    }

    #[inline]
    fn next_token(&self) -> IoToken {
        IoToken::new(self.handle.inner.next_token.fetch_add(1, Ordering::Relaxed))
    }

    #[inline]
    fn record_write_metrics(&self, logical_bytes: usize, backend_bytes: usize) {
        self.handle
            .inner
            .logical_write_requests_total
            .fetch_add(1, Ordering::Relaxed);
        self.handle
            .inner
            .logical_write_bytes_total
            .fetch_add(logical_bytes as u64, Ordering::Relaxed);
        self.handle
            .inner
            .backend_write_bytes_total
            .fetch_add(backend_bytes as u64, Ordering::Relaxed);
    }

    fn execute_sync_op(&self, permit: IoPermit, op: IoOp) -> Result<IoOutcome, BrewError> {
        let token = self.next_token();
        let sync_waiter = Arc::new((Mutex::new(None), Condvar::new()));

        {
            let mut waiters = self
                .handle
                .inner
                .waiters
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            waiters.insert(
                token,
                InFlightWaiter {
                    _permit: permit,
                    sink: CompletionSink::Sync(Arc::clone(&sync_waiter)),
                },
            );
        }

        if let Err(err) = self
            .handle
            .inner
            .backend
            .submit_batch(vec![IoSubmission { token, op }])
        {
            let mut waiters = self
                .handle
                .inner
                .waiters
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            waiters.remove(&token);
            return Err(err);
        }

        let (lock, cvar) = &*sync_waiter;
        let mut guard = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        loop {
            if let Some(result) = guard.take() {
                return result;
            }
            guard = cvar
                .wait(guard)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }
}

fn io_dispatch_loop(inner: Arc<IoManagerInner>) {
    // Reserve one default queue depth as a growth hint, never a completion limit.
    let mut batch = Vec::with_capacity(crate::config::DEFAULT_IO_MAX_CONCURRENCY);
    while !inner.shutdown.load(Ordering::Acquire) {
        batch.clear();
        match inner
            .backend
            .poll_completions(&mut batch, COMPLETION_POLL_TIMEOUT_US)
        {
            Ok(0) => continue,
            Ok(_) => {
                for comp in batch.drain(..) {
                    let waiter = {
                        let mut waiters = inner
                            .waiters
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        waiters.remove(&comp.token)
                    };
                    if let Some(w) = waiter {
                        deliver_completion(w, comp.outcome);
                    }
                }
            }
            Err(err) => {
                if inner.shutdown.load(Ordering::Acquire) || err.kind() == ErrorKind::Cancelled {
                    break;
                }
                thread::sleep(POLL_ERROR_BACKOFF);
            }
        }
    }
}

fn deliver_completion(waiter: InFlightWaiter, outcome: Result<IoOutcome, BrewError>) {
    // Drop `_permit` BEFORE invoking callback/waking waiter so the slot is immediately reusable.
    let InFlightWaiter { _permit, sink } = waiter;
    drop(_permit);
    match sink {
        CompletionSink::Sync(pair) => {
            let (lock, cvar) = &*pair;
            let mut slot = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            *slot = Some(outcome);
            cvar.notify_one();
        }
        CompletionSink::Callback(cb) => {
            cb(outcome);
        }
    }
}

#[inline]
fn align_up_u64(val: u64, align: u64) -> Result<u64, BrewError> {
    debug_assert!(align.is_power_of_two());
    let mask = align - 1;
    val.checked_add(mask)
        .map(|v| v & !mask)
        .ok_or_else(|| BrewError::invalid_input(format!("alignment overflow for {val}")))
}

#[inline]
fn align_up_usize(val: usize, align: usize) -> Result<usize, BrewError> {
    debug_assert!(align.is_power_of_two());
    let mask = align - 1;
    val.checked_add(mask)
        .map(|v| v & !mask)
        .ok_or_else(|| BrewError::invalid_input(format!("alignment overflow for {val}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn posix_late_cancel_does_not_retain_tokens() {
        let backend = PosixPoolBackend::new(1).unwrap();
        backend.cancel(IoToken::new(7)).unwrap();
        assert!(backend.state.0.lock().unwrap().cancelled.is_empty());
    }
}
