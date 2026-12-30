//! Single-node shared runtime foundation (Layer 0).
//!
//! `brew-runtime` depends exclusively on `brew-common` (plus lightweight lock-free
//! Chase-Lev deque primitives from `crossbeam-deque`) and remains strictly decoupled
//! from `brew-vector`, SQL, storage, heavy format, and network crates.
//!
//! # Scope (`M0.3` / `PR-0.3a`)
//! - [`config`]: Modular dotted [`RuntimeConfig`] (`runtime.*`), [`MemoryWatermarks`],
//!   [`WorkerPoolConfig`], and [`MemoryManagerConfig`].
//! - [`worker_pool`]: Synchronous OS [`WorkerPool`] with 3-level [`TaskPriority`],
//!   per-core Chase-Lev work-stealing deques, `25%` background concurrency quota,
//!   idle-only elastic borrowing, cooperative [`WorkerLease::should_yield`], live
//!   metrics, and leak-free graceful shutdown.
//! - [`memory`]: Hierarchical 3-level [`MemoryManager`] (`EngineBudget → PoolBudget →
//!   QueryBudget → MemoryReservation`), `512 KiB` `ThreadLocalSlab`, zero-spike atomic
//!   [`MemoryReservation::transfer_to`], 4-stage [`MemoryPressure`] watermarks
//!   (`75% / 85% / 92%`) protecting `8% ReservedHeadroom`, ordered [`SoftReclaimHook`],
//!   and [`SpillHandle`] reclamation coordination.

pub mod config;
pub mod memory;
pub mod worker_pool;

pub use config::{
    DEFAULT_BACKGROUND_MAX_WORKERS_RATIO, DEFAULT_ENGINE_MEMORY_LIMIT_BYTES,
    DEFAULT_MEMORY_HARD_LIMIT_RATIO, DEFAULT_MEMORY_LIMIT_RATIO, DEFAULT_MEMORY_RECLAIM_TIMEOUT_MS,
    DEFAULT_MEMORY_SOFT_LIMIT_RATIO, DEFAULT_MEMORY_SPILL_LIMIT_RATIO,
    DEFAULT_QUERY_MEMORY_LIMIT_BYTES, DEFAULT_RESERVED_HEADROOM_RATIO,
    DEFAULT_THREAD_LOCAL_SLAB_BYTES, DEFAULT_WORKER_THREAD_NAME_PREFIX,
    MAX_MEMORY_HARD_LIMIT_RATIO, MIN_MEMORY_SOFT_LIMIT_RATIO, MemoryManagerConfig,
    MemoryWatermarks, RuntimeConfig, WorkerPoolConfig, default_worker_threads,
};
pub use memory::{
    AllocationPriority, BudgetDomain, BudgetNode, BudgetSnapshot, MemoryManager,
    MemoryMetricsSnapshot, MemoryPressure, MemoryReservation, ReclaimRequest, SoftReclaimGuard,
    SoftReclaimHook, SoftReclaimStage, SpillHandle, SpillHandleGuard,
    current_thread_slab_cached_bytes, flush_current_thread_slab,
};
pub use worker_pool::{
    RunnableTask, TaskPriority, WorkerLease, WorkerPool, WorkerPoolMetricsSnapshot,
};
