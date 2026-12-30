//! Single-node shared runtime foundation (Layer 0).
//!
//! `brew-runtime` depends exclusively on `brew-common` plus minimal low-level OS
//! primitives (Unix `libc` and Linux `io-uring`) and optional mimalloc 2. It remains strictly
//! decoupled from `brew-vector`, SQL, storage, heavy format, and network crates.
//!
//! # Scope (`M0.3` through `PR-0.3f`)
//! - Workers bind a copy of the executing slice’s identity in [`current_thread::CurrentThread`].
//! - [`logging`]: Process logger, filtering, output, metrics and shutdown.
//! - Register each manager once with the service's [`brew_common::MetricsRegistry`].
//!   With `keg`, call `KegAllocator::register_metrics` once on that same registry.
//! - [`config`]: Modular dotted [`RuntimeConfig`] (`runtime.*`),
//!   [`WorkerPoolConfig`], [`MemoryManagerConfig`], [`BufferManagerConfig`], and [`IoManagerConfig`].
//! - [`worker_pool`]: Synchronous OS [`WorkerPool`] with 3-level [`TaskPriority`],
//!   per-core Chase-Lev work-stealing deques, `25%` background concurrency quota,
//!   idle-only elastic borrowing, cooperative [`WorkerLease::should_yield`], live
//!   metrics, and leak-free graceful shutdown.
//! - [`memory`]: Hierarchical 3-level [`MemoryManager`] (`Engine → Pool →
//!   Query → optional Operator`), `512 KiB` `ThreadLocalSlab`, zero-spike atomic
//!   [`MemoryReservation::transfer_to`], 4-stage [`MemoryPressure`] watermarks
//!   (`75% / 85% / 92%`) protecting `8% ReservedHeadroom`, ordered [`SoftReclaimHook`],
//!   and [`SpillHandle`] reclamation coordination.
//! - [`allocator`] and [`arena`]: [`Allocator`] and [`Arena`] bind backing blocks to a single [`MemoryTracker`]
//!   through [`MemoryReservation`]. The host selects the global allocator.
//! - [`buffer`]: 64–256 sharded S3-FIFO [`BufferManager`] (`Small 10%` / `Main 90%` / `Ghost`),
//!   [`BlockId`], read-only zero-`brew-vector`-dependency [`CachedBlockPin`], per-`QueryId`
//!   deduplicated pin caps, single-flight miss coalescing, and `MemoryManager` soft-reclaim linkage.
//! - [`fs`]: Local [`FileSystem`] & bound [`FileHandle`], UUIDv7 [`FileId`], [`FileIdentity`],
//!   [`OpenPurpose`]/[`CachePolicy`] routing, upfront zero-side-effect [`FsCapabilities`] checks,
//!   and `O_DIRECT` probing with automatic `tmpfs`/`EINVAL` Buffered I/O degradation.
//! - [`io`]: [`IoManager`] with self-implemented 4 KiB+ [`AlignedBufferPool`]/[`AlignedIoBuffer`],
//!   deadlock-free dual-resource atomic admission (`IoBuffer` + [`IoPermit`]), `15%` reserved
//!   high-priority commit/flush slots, dynamic readahead shrinking, unaligned `O_DIRECT` read
//!   expansion & tail truncation, Linux [`IoUringBackend`], and cross-platform [`PosixPoolBackend`].

pub mod allocator;
pub mod arena;
pub mod buffer;
pub mod config;
mod constants;
pub mod current_thread;
mod deque;
pub mod fs;
pub mod io;
pub mod logging;
pub mod memory;
pub mod worker_pool;

pub use allocator::{Allocation, Allocator};
#[cfg(feature = "keg")]
pub use allocator::{KegAllocator, KegCacheSnapshot};
pub use arena::Arena;
pub use buffer::{BlockId, BufferManager, BufferMetricsSnapshot, CachedBlockPin};
pub use config::{
    BufferManagerConfig, DEFAULT_BACKGROUND_MAX_WORKERS_RATIO, DEFAULT_BUFFER_CAPACITY_BYTES,
    DEFAULT_BUFFER_MAX_QUERY_PIN_BYTES, DEFAULT_BUFFER_S3FIFO_SMALL_RATIO,
    DEFAULT_ENGINE_MEMORY_LIMIT_BYTES, DEFAULT_IO_ADMISSION_TIMEOUT_MS, DEFAULT_IO_ALIGN_BYTES,
    DEFAULT_IO_BUFFER_POOL_BYTES, DEFAULT_IO_DIRECT_ENABLED, DEFAULT_IO_MAX_CONCURRENCY,
    DEFAULT_IO_POSIX_POOL_THREADS, DEFAULT_IO_READAHEAD_WINDOW_BYTES,
    DEFAULT_IO_RESERVED_COMMIT_RATIO, DEFAULT_IO_URING_ENABLED, DEFAULT_IO_URING_ENTRIES,
    DEFAULT_MEMORY_HARD_LIMIT_RATIO, DEFAULT_MEMORY_LIMIT_RATIO, DEFAULT_MEMORY_RECLAIM_TIMEOUT_MS,
    DEFAULT_MEMORY_SOFT_LIMIT_RATIO, DEFAULT_MEMORY_SPILL_LIMIT_RATIO,
    DEFAULT_QUERY_MEMORY_LIMIT_BYTES, DEFAULT_RESERVED_HEADROOM_RATIO,
    DEFAULT_THREAD_LOCAL_SLAB_BYTES, DEFAULT_WORKER_THREAD_NAME_PREFIX, IoManagerConfig,
    MAX_BUFFER_S3FIFO_SMALL_RATIO, MAX_BUFFER_SHARDS, MAX_IO_ALIGN_BYTES,
    MAX_IO_RESERVED_COMMIT_RATIO, MAX_MEMORY_HARD_LIMIT_RATIO, MIN_BUFFER_SHARDS,
    MIN_IO_ALIGN_BYTES, MIN_IO_MAX_CONCURRENCY, MIN_IO_RESERVED_COMMIT_SLOTS,
    MIN_MEMORY_SOFT_LIMIT_RATIO, MemoryManagerConfig, RuntimeConfig, WorkerPoolConfig,
    default_buffer_shards, default_worker_threads,
};
pub use fs::{
    CachePolicy, DirectIoFallbackEvent, FileHandle, FileId, FileIdentity, FileOpenOptions,
    FileSystem, FsCapabilities, FsMetricsSnapshot, OpenPurpose, resolve_local_path,
};
#[cfg(target_os = "linux")]
pub use io::IoUringBackend;
pub use io::{
    AlignedBufferPool, AlignedIoBuffer, IoBackend, IoCompletion, IoManager, IoMetricsSnapshot,
    IoOp, IoOutcome, IoPermit, IoPriority, IoReadSlice, IoSubmission, IoToken, PosixPoolBackend,
};
pub use memory::{
    AllocationPriority, AllocationStats, MemoryManager, MemoryMetricsSnapshot, MemoryPool,
    MemoryPressure, MemoryReservation, MemoryScope, MemoryTracker, MemoryTrackerSnapshot,
    ReclaimRequest, SoftReclaimGuard, SoftReclaimHook, SoftReclaimStage, SpillHandle,
    SpillHandleGuard, current_thread_slab_cached_bytes, flush_current_thread_slab,
};
pub use worker_pool::{
    RunnableTask, TaskPriority, WorkerLease, WorkerPool, WorkerPoolMetricsSnapshot, WorkerSubmitter,
};
