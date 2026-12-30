//! Runtime configuration namespace (`runtime.*`) and memory watermark invariants.
//!
//! Aligned with `docs/zh/design/runtime.md` §§2.4, 4.4, 7.1 and
//! `docs/zh/design/server.md` §7.1 (invariant V1).

use std::thread;
use std::time::Duration;

use brew_common::{BrewError, ByteSize, ConfigMutability, Ratio, config_namespace};

use crate::memory::MemoryPressure;

/// Default `ThreadLocalSlab` capacity (`512 KiB`), per `runtime.md` §4.2 / §7.1.
pub const DEFAULT_THREAD_LOCAL_SLAB_BYTES: usize = 512 * 1024;

/// Default `EngineBudget` hard ceiling (`4 GiB`) when not overridden by system sizing.
pub const DEFAULT_ENGINE_MEMORY_LIMIT_BYTES: u64 = 4 * ByteSize::GIB;

/// Default per-query memory budget ceiling (`512 MiB`).
pub const DEFAULT_QUERY_MEMORY_LIMIT_BYTES: u64 = 512 * ByteSize::MIB;

/// Default `EngineBudget` ratio of available physical memory (`80%`).
pub const DEFAULT_MEMORY_LIMIT_RATIO: f64 = 0.80;

/// Default background worker concurrency cap ratio (`25%`).
pub const DEFAULT_BACKGROUND_MAX_WORKERS_RATIO: f64 = 0.25;

/// Default soft watermark ratio (`75%`): stops elastic borrowing and triggers low-cost reclaim.
pub const DEFAULT_MEMORY_SOFT_LIMIT_RATIO: f64 = 0.75;

/// Default spill watermark ratio (`85%`): triggers cross-query active spill reclaim.
pub const DEFAULT_MEMORY_SPILL_LIMIT_RATIO: f64 = 0.85;

/// Default hard watermark ratio (`92%`): normal allocations cannot exceed this; remaining `8%` is `ReservedHeadroom`.
pub const DEFAULT_MEMORY_HARD_LIMIT_RATIO: f64 = 0.92;

/// Default `ReservedHeadroom` ratio (`8% = 1.0 - 0.92`) reserved for critical commit/flush/recovery paths.
pub const DEFAULT_RESERVED_HEADROOM_RATIO: f64 = 0.08;

/// Minimum permitted soft watermark ratio (`50%`, `runtime.md` §4.4 & `server.md` §7.1 V1).
pub const MIN_MEMORY_SOFT_LIMIT_RATIO: f64 = 0.50;

/// Maximum permitted hard watermark ratio (`95%`, guaranteeing at least `5%` `ReservedHeadroom`).
pub const MAX_MEMORY_HARD_LIMIT_RATIO: f64 = 0.95;

/// Default bounded wait timeout for memory reclamation (`5000 ms`, `runtime.md` §7.1).
pub const DEFAULT_MEMORY_RECLAIM_TIMEOUT_MS: u64 = 5_000;

/// Default OS thread name prefix for `WorkerPool` compute threads.
pub const DEFAULT_WORKER_THREAD_NAME_PREFIX: &str = "brew-worker";

/// Default shared block cache (`BufferManager`) byte ceiling (`1 GiB`).
pub const DEFAULT_BUFFER_CAPACITY_BYTES: u64 = ByteSize::GIB;

/// Minimum allowed `BufferManager` concurrency shard count (`runtime.md` §5.1 / §7.1).
pub const MIN_BUFFER_SHARDS: usize = 64;

/// Maximum allowed `BufferManager` concurrency shard count (`runtime.md` §5.1 / §7.1).
pub const MAX_BUFFER_SHARDS: usize = 256;

/// Default S3-FIFO `Small Queue` fraction (`10%`, `runtime.md` §5.2 / §7.1).
pub const DEFAULT_BUFFER_S3FIFO_SMALL_RATIO: f64 = 0.10;

/// Maximum allowed S3-FIFO `Small Queue` fraction (`50%`).
pub const MAX_BUFFER_S3FIFO_SMALL_RATIO: f64 = 0.50;

/// Default per-query deduplicated pin limit in `BufferManager` (`256 MiB`).
pub const DEFAULT_BUFFER_MAX_QUERY_PIN_BYTES: u64 = 256 * ByteSize::MIB;

/// Default `O_DIRECT` switch (`true` on Linux, `false` elsewhere; `runtime.md` §7.1).
pub const DEFAULT_IO_DIRECT_ENABLED: bool = cfg!(target_os = "linux");

/// Default Linux `io_uring` backend switch (`true` on Linux, `false` elsewhere).
pub const DEFAULT_IO_URING_ENABLED: bool = cfg!(target_os = "linux");

/// Default minimum alignment for `IoManager` aligned page pool (`4 KiB`, `runtime.md` §7.1).
pub const DEFAULT_IO_ALIGN_BYTES: usize = 4096;

/// Minimum permitted alignment for `IoManager` aligned page pool (`4 KiB`).
pub const MIN_IO_ALIGN_BYTES: usize = 4096;

/// Maximum permitted alignment for `IoManager` aligned page pool (`64 KiB`).
pub const MAX_IO_ALIGN_BYTES: usize = 65_536;

/// Default `IoManager` aligned page buffer pool ceiling (`128 MiB`).
pub const DEFAULT_IO_BUFFER_POOL_BYTES: u64 = 128 * ByteSize::MIB;

/// Default total concurrent in-flight I/O slot depth (`64`).
pub const DEFAULT_IO_MAX_CONCURRENCY: usize = 64;

/// Minimum permitted total concurrent I/O slot depth (`4`, ensuring both general and reserved commit slots).
pub const MIN_IO_MAX_CONCURRENCY: usize = 4;

/// Default fraction of I/O concurrency slots reserved for high-priority commit/flush/recovery (`15%`, `runtime.md` §6.4 / §7.1).
pub const DEFAULT_IO_RESERVED_COMMIT_RATIO: f64 = 0.15;

/// Maximum permitted fraction of I/O concurrency slots reserved for commit/flush (`50%`).
pub const MAX_IO_RESERVED_COMMIT_RATIO: f64 = 0.50;

/// Minimum guaranteed reserved commit/flush I/O slots (`runtime.md` §6.4 / §7.1).
pub const MIN_IO_RESERVED_COMMIT_SLOTS: usize = 2;

/// Default initial asynchronous readahead window (`4 MiB`).
pub const DEFAULT_IO_READAHEAD_WINDOW_BYTES: u64 = 4 * ByteSize::MIB;

/// Default thread count for the cross-platform `PosixPoolBackend` blocking I/O pool (`4`).
pub const DEFAULT_IO_POSIX_POOL_THREADS: usize = 4;

/// Default Linux `io_uring` submission queue entry depth (`256`).
pub const DEFAULT_IO_URING_ENTRIES: u32 = 256;

/// Default bounded wait timeout for dual-resource I/O admission (`5000 ms`).
pub const DEFAULT_IO_ADMISSION_TIMEOUT_MS: u64 = 5_000;

/// Returns the default compute worker thread count (available parallelism, minimum `1`).
pub fn default_worker_threads() -> usize {
    thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(1)
}

/// Returns the default `BufferManager` shard count: `next_pow2(cores * 4).clamp(64, 256)`.
pub fn default_buffer_shards() -> usize {
    default_worker_threads()
        .saturating_mul(4)
        .next_power_of_two()
        .clamp(MIN_BUFFER_SHARDS, MAX_BUFFER_SHARDS)
}

fn default_ratio(value: f64) -> Ratio {
    Ratio::new(value).expect("compiled-in default ratio must be in [0.0, 1.0]")
}

/// Validated 4-stage memory watermarks guarding the `ReservedHeadroom` survival margin.
///
/// Enforces invariant V1 (`docs/zh/design/runtime.md` §4.4 and `docs/zh/design/server.md` §7.1):
/// `0.50 <= soft_limit_ratio < spill_limit_ratio < hard_limit_ratio <= 0.95`,
/// preserving at least `5%` (default `8%`) `ReservedHeadroom` (`1.0 - hard_limit_ratio`)
/// exclusively for `AllocationPriority::CriticalCommit` paths.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryWatermarks {
    /// Soft watermark (`[0.50, spill)`): enters [`MemoryPressure::Soft`].
    pub soft_limit_ratio: Ratio,
    /// Spill watermark (`(soft, hard)`): enters [`MemoryPressure::Hard`] (active spill).
    pub spill_limit_ratio: Ratio,
    /// Hard watermark (`(spill, 0.95]`): enters [`MemoryPressure::Critical`]; normal allocations stop here.
    pub hard_limit_ratio: Ratio,
}

impl Default for MemoryWatermarks {
    fn default() -> Self {
        Self {
            soft_limit_ratio: default_ratio(DEFAULT_MEMORY_SOFT_LIMIT_RATIO),
            spill_limit_ratio: default_ratio(DEFAULT_MEMORY_SPILL_LIMIT_RATIO),
            hard_limit_ratio: default_ratio(DEFAULT_MEMORY_HARD_LIMIT_RATIO),
        }
    }
}

impl MemoryWatermarks {
    /// Constructs and validates a [`MemoryWatermarks`] triple from raw ratios.
    pub fn new(soft: f64, spill: f64, hard: f64) -> Result<Self, BrewError> {
        let watermarks = Self {
            soft_limit_ratio: Ratio::new(soft)?,
            spill_limit_ratio: Ratio::new(spill)?,
            hard_limit_ratio: Ratio::new(hard)?,
        };
        watermarks.validate()?;
        Ok(watermarks)
    }

    /// Validates `0.50 <= soft < spill < hard <= 0.95`.
    pub fn validate(&self) -> Result<(), BrewError> {
        let soft = self.soft_limit_ratio.get();
        let spill = self.spill_limit_ratio.get();
        let hard = self.hard_limit_ratio.get();

        if soft < MIN_MEMORY_SOFT_LIMIT_RATIO {
            return Err(BrewError::invalid_input(format!(
                "runtime.memory_soft_limit_ratio ({soft}) must be >= {MIN_MEMORY_SOFT_LIMIT_RATIO}"
            )));
        }
        if !(soft < spill && spill < hard) {
            return Err(BrewError::invalid_input(format!(
                "invalid memory watermarks order: require soft ({soft}) < spill ({spill}) < hard ({hard})"
            )));
        }
        if hard > MAX_MEMORY_HARD_LIMIT_RATIO {
            return Err(BrewError::invalid_input(format!(
                "runtime.memory_hard_limit_ratio ({hard}) must be <= {MAX_MEMORY_HARD_LIMIT_RATIO} to preserve at least 5% ReservedHeadroom"
            )));
        }
        Ok(())
    }

    /// Fraction of `EngineBudget` reserved for `CriticalCommit` (`1.0 - hard_limit_ratio`, default `0.08`).
    #[inline]
    pub fn reserved_headroom_ratio(&self) -> f64 {
        1.0 - self.hard_limit_ratio.get()
    }

    /// Soft watermark byte threshold for a given `engine_limit_bytes`.
    #[inline]
    pub fn soft_limit_bytes(&self, engine_limit_bytes: usize) -> usize {
        ratio_to_bytes(engine_limit_bytes, self.soft_limit_ratio.get())
            .min(self.spill_limit_bytes(engine_limit_bytes))
    }

    /// Spill watermark byte threshold for a given `engine_limit_bytes`.
    #[inline]
    pub fn spill_limit_bytes(&self, engine_limit_bytes: usize) -> usize {
        ratio_to_bytes(engine_limit_bytes, self.spill_limit_ratio.get())
            .min(self.hard_limit_bytes(engine_limit_bytes))
    }

    /// Hard watermark byte threshold for a given `engine_limit_bytes`.
    ///
    /// Normal allocations are strictly prohibited from exceeding this value,
    /// protecting the remaining `ReservedHeadroom` bytes (`engine_limit_bytes - hard_limit_bytes`).
    #[inline]
    pub fn hard_limit_bytes(&self, engine_limit_bytes: usize) -> usize {
        ratio_to_bytes(engine_limit_bytes, self.hard_limit_ratio.get()).min(engine_limit_bytes)
    }

    /// Number of bytes reserved as `ReservedHeadroom` (`engine_limit_bytes - hard_limit_bytes`).
    #[inline]
    pub fn reserved_headroom_bytes(&self, engine_limit_bytes: usize) -> usize {
        engine_limit_bytes.saturating_sub(self.hard_limit_bytes(engine_limit_bytes))
    }

    /// Classifies `used_bytes` relative to `engine_limit_bytes` into one of the 4 [`MemoryPressure`] zones.
    #[inline]
    pub fn pressure_for(&self, used_bytes: usize, engine_limit_bytes: usize) -> MemoryPressure {
        if used_bytes >= self.hard_limit_bytes(engine_limit_bytes) {
            MemoryPressure::Critical
        } else if used_bytes >= self.spill_limit_bytes(engine_limit_bytes) {
            MemoryPressure::Hard
        } else if used_bytes >= self.soft_limit_bytes(engine_limit_bytes) {
            MemoryPressure::Soft
        } else {
            MemoryPressure::Normal
        }
    }
}

#[inline]
fn ratio_to_bytes(limit_bytes: usize, ratio: f64) -> usize {
    if limit_bytes == 0 || ratio <= 0.0 {
        return 0;
    }
    let scaled = (limit_bytes as f64) * ratio;
    if scaled >= (limit_bytes as f64) {
        limit_bytes
    } else {
        scaled.floor() as usize
    }
}

config_namespace! {
    /// Typed configuration namespace for `brew-runtime` (`runtime.*`).
    ///
    /// Covers `WorkerPool` and `MemoryManager` parameters aligned with
    /// `docs/zh/design/runtime.md` §7.1 and `docs/zh/design/server.md` §7.1.
    pub struct RuntimeConfig,
    prefix = "runtime",
    validate = validate_runtime_config
    {
        /// Number of dedicated synchronous OS compute threads in `WorkerPool`.
        pub worker_threads: usize,
            default = default_worker_threads(),
            mutability = ConfigMutability::StartupFrozen,
            description = "Number of synchronous OS compute threads in WorkerPool";

        /// Whether to pin worker threads to CPU cores when supported by the OS.
        pub pin_cpu_affinity: bool,
            default = false,
            mutability = ConfigMutability::StartupFrozen,
            description = "Pin WorkerPool OS threads to CPU cores when supported";

        /// Maximum fraction of compute cores granted to `Background` tasks under foreground load (default 0.25, min 1 slot).
        pub background_max_workers_ratio: Ratio,
            default = default_ratio(DEFAULT_BACKGROUND_MAX_WORKERS_RATIO),
            mutability = ConfigMutability::DynamicSystem,
            description = "Maximum fraction of WorkerPool cores for Background tasks under foreground load";

        /// Whether `Background` tasks may elastically borrow idle compute cores when foreground queues are empty.
        pub allow_background_elastic_borrow: bool,
            default = true,
            mutability = ConfigMutability::DynamicSystem,
            description = "Allow Background tasks to elastically borrow idle cores when foreground is idle";

        /// Fraction of system available memory targeted for `EngineBudget` (recommended 0.75-0.80).
        pub memory_limit_ratio: Ratio,
            default = default_ratio(DEFAULT_MEMORY_LIMIT_RATIO),
            mutability = ConfigMutability::StartupFrozen,
            description = "Target ratio of system available memory allocated to EngineBudget";

        /// Hard byte ceiling for `EngineBudget` (includes the trailing `ReservedHeadroom`).
        pub memory_limit_bytes: ByteSize,
            default = ByteSize::from_bytes(DEFAULT_ENGINE_MEMORY_LIMIT_BYTES),
            mutability = ConfigMutability::StartupFrozen,
            description = "Hard byte ceiling for EngineBudget including ReservedHeadroom";

        /// Per-thread `ThreadLocalSlab` batch reservation cache size (default 512 KiB).
        pub memory_thread_slab_bytes: ByteSize,
            default = ByteSize::from_bytes(DEFAULT_THREAD_LOCAL_SLAB_BYTES as u64),
            mutability = ConfigMutability::StartupFrozen,
            description = "Per-thread ThreadLocalSlab batch reservation size";

        /// Default per-query memory budget ceiling when no explicit per-query limit is supplied.
        pub default_query_memory_limit_bytes: ByteSize,
            default = ByteSize::from_bytes(DEFAULT_QUERY_MEMORY_LIMIT_BYTES),
            mutability = ConfigMutability::DynamicSystem,
            description = "Default per-query memory budget ceiling";

        /// Soft watermark ratio (default 0.75): stops elastic borrowing and runs 3-step low-cost reclaim.
        pub memory_soft_limit_ratio: Ratio,
            default = default_ratio(DEFAULT_MEMORY_SOFT_LIMIT_RATIO),
            mutability = ConfigMutability::DynamicSystem,
            description = "Soft memory watermark ratio triggering low-cost reclaim (default 0.75)";

        /// Spill watermark ratio (default 0.85): triggers cross-query active spill reclaim.
        pub memory_spill_limit_ratio: Ratio,
            default = default_ratio(DEFAULT_MEMORY_SPILL_LIMIT_RATIO),
            mutability = ConfigMutability::DynamicSystem,
            description = "Spill memory watermark ratio triggering cross-query spill reclaim (default 0.85)";

        /// Hard watermark ratio (default 0.92): ceiling for normal allocations; remaining 8% is ReservedHeadroom.
        pub memory_hard_limit_ratio: Ratio,
            default = default_ratio(DEFAULT_MEMORY_HARD_LIMIT_RATIO),
            mutability = ConfigMutability::DynamicSystem,
            description = "Hard memory watermark ratio for normal allocations; remainder is ReservedHeadroom (default 0.92)";

        /// Bounded wait timeout in milliseconds for memory reclamation at the hard limit (default 5000 ms).
        pub memory_reclaim_timeout_ms: u64,
            default = DEFAULT_MEMORY_RECLAIM_TIMEOUT_MS,
            mutability = ConfigMutability::DynamicSystem,
            description = "Bounded wait timeout in milliseconds for memory reclamation before rejecting";

        /// Total byte capacity of the shared S3-FIFO `BufferManager` block cache (default 1 GiB).
        pub buffer_capacity_bytes: ByteSize,
            default = ByteSize::from_bytes(DEFAULT_BUFFER_CAPACITY_BYTES),
            mutability = ConfigMutability::StartupFrozen,
            description = "Total byte capacity of the shared S3-FIFO BufferManager block cache";

        /// Number of independent concurrency shards in `BufferManager` (power of 2 in 64..=256).
        pub buffer_shards: usize,
            default = default_buffer_shards(),
            mutability = ConfigMutability::StartupFrozen,
            description = "Number of independent concurrency shards in BufferManager (power of 2 in 64..=256)";

        /// Fraction of each `BufferManager` shard devoted to the S3-FIFO Small queue (default 0.10).
        pub buffer_s3fifo_small_ratio: Ratio,
            default = default_ratio(DEFAULT_BUFFER_S3FIFO_SMALL_RATIO),
            mutability = ConfigMutability::StartupFrozen,
            description = "Fraction of BufferManager shard capacity assigned to the S3-FIFO Small queue (default 0.10)";

        /// Maximum deduplicated pinned block bytes permitted per active `QueryId` (default 256 MiB).
        pub buffer_max_query_pin_bytes: ByteSize,
            default = ByteSize::from_bytes(DEFAULT_BUFFER_MAX_QUERY_PIN_BYTES),
            mutability = ConfigMutability::DynamicSystem,
            description = "Maximum deduplicated pinned block bytes permitted per QueryId";

        /// Whether to enable `O_DIRECT` on supported Linux local filesystems (auto-degrades on tmpfs/EINVAL).
        pub io_direct_enabled: bool,
            default = DEFAULT_IO_DIRECT_ENABLED,
            mutability = ConfigMutability::StartupFrozen,
            description = "Enable O_DIRECT on supported Linux filesystems with automatic buffered fallback";

        /// Whether to enable the Linux `io_uring` asynchronous I/O backend (falls back to PosixPoolBackend if blocked).
        pub io_uring_enabled: bool,
            default = DEFAULT_IO_URING_ENABLED,
            mutability = ConfigMutability::StartupFrozen,
            description = "Enable Linux io_uring I/O backend with automatic fallback to PosixPoolBackend";

        /// Minimum alignment in bytes for the `IoManager` aligned page buffer pool (default 4096 B).
        pub io_align_bytes: usize,
            default = DEFAULT_IO_ALIGN_BYTES,
            mutability = ConfigMutability::StartupFrozen,
            description = "Minimum byte alignment for IoManager aligned page buffers (power of 2, >= 4096)";

        /// Byte ceiling for the `IoManager` 4 KiB aligned buffer pool (default 128 MiB).
        pub io_buffer_pool_bytes: ByteSize,
            default = ByteSize::from_bytes(DEFAULT_IO_BUFFER_POOL_BYTES),
            mutability = ConfigMutability::StartupFrozen,
            description = "Byte ceiling for the IoManager 4 KiB aligned buffer pool";

        /// Total concurrent in-flight I/O slot depth managed by `IoManager` (default 64).
        pub io_max_concurrency: usize,
            default = DEFAULT_IO_MAX_CONCURRENCY,
            mutability = ConfigMutability::StartupFrozen,
            description = "Total concurrent in-flight I/O slot depth managed by IoManager";

        /// Fraction of I/O concurrency slots reserved for high-priority commit/flush/recovery ops (default 0.15, min 2).
        pub io_reserved_commit_ratio: Ratio,
            default = default_ratio(DEFAULT_IO_RESERVED_COMMIT_RATIO),
            mutability = ConfigMutability::DynamicSystem,
            description = "Fraction of I/O concurrency slots reserved for high-priority commit/flush/recovery (default 0.15)";

        /// Initial asynchronous readahead window in bytes (dynamically shrinks under pressure; default 4 MiB).
        pub io_readahead_window_bytes: ByteSize,
            default = ByteSize::from_bytes(DEFAULT_IO_READAHEAD_WINDOW_BYTES),
            mutability = ConfigMutability::DynamicSystem,
            description = "Initial asynchronous readahead window in bytes (dynamically shrinks under pressure)";

        /// Dedicated blocking thread count for the cross-platform `PosixPoolBackend` (default 4).
        pub io_posix_pool_threads: usize,
            default = DEFAULT_IO_POSIX_POOL_THREADS,
            mutability = ConfigMutability::StartupFrozen,
            description = "Thread count for PosixPoolBackend blocking I/O worker pool";

        /// Submission queue entry count for Linux `IoUringBackend` (power of 2, default 256).
        pub io_uring_entries: u32,
            default = DEFAULT_IO_URING_ENTRIES,
            mutability = ConfigMutability::StartupFrozen,
            description = "Linux io_uring submission queue entry depth (power of 2)";

        /// Bounded wait timeout in milliseconds for dual-resource I/O admission (default 5000 ms).
        pub io_admission_timeout_ms: u64,
            default = DEFAULT_IO_ADMISSION_TIMEOUT_MS,
            mutability = ConfigMutability::DynamicSystem,
            description = "Bounded wait timeout in milliseconds for dual-resource I/O admission";

        /// Per-session toggle for fine-grained per-request I/O timeline tracing (`server.md` §7.1).
        pub io_trace_enabled: bool,
            default = false,
            mutability = ConfigMutability::SessionOnly,
            description = "Enable fine-grained per-request I/O timeline tracing for this session";
    }
}

fn validate_runtime_config(cfg: &RuntimeConfig) -> Result<(), BrewError> {
    if cfg.worker_threads == 0 {
        return Err(BrewError::invalid_input(
            "runtime.worker_threads must be >= 1, got 0",
        ));
    }
    if cfg.background_max_workers_ratio.get() <= 0.0 {
        return Err(BrewError::invalid_input(format!(
            "runtime.background_max_workers_ratio must be in (0.0, 1.0], got {}",
            cfg.background_max_workers_ratio
        )));
    }
    let mem_ratio = cfg.memory_limit_ratio.get();
    if mem_ratio <= 0.0 || mem_ratio > MAX_MEMORY_HARD_LIMIT_RATIO {
        return Err(BrewError::invalid_input(format!(
            "runtime.memory_limit_ratio must be in (0.0, {MAX_MEMORY_HARD_LIMIT_RATIO}], got {mem_ratio}"
        )));
    }
    if cfg.memory_limit_bytes.as_u64() == 0 {
        return Err(BrewError::invalid_input(
            "runtime.memory_limit_bytes must be > 0",
        ));
    }
    let _ = cfg.memory_limit_bytes.as_usize()?;

    if cfg.memory_thread_slab_bytes.as_u64() == 0 {
        return Err(BrewError::invalid_input(
            "runtime.memory_thread_slab_bytes must be > 0",
        ));
    }
    let _ = cfg.memory_thread_slab_bytes.as_usize()?;

    if cfg.default_query_memory_limit_bytes.as_u64() == 0 {
        return Err(BrewError::invalid_input(
            "runtime.default_query_memory_limit_bytes must be > 0",
        ));
    }
    let _ = cfg.default_query_memory_limit_bytes.as_usize()?;

    cfg.memory_watermarks().validate()?;

    if cfg.memory_reclaim_timeout_ms == 0 {
        return Err(BrewError::invalid_input(
            "runtime.memory_reclaim_timeout_ms must be > 0",
        ));
    }

    // BufferManager validation
    if cfg.buffer_capacity_bytes.as_u64() == 0 {
        return Err(BrewError::invalid_input(
            "runtime.buffer_capacity_bytes must be > 0",
        ));
    }
    let _ = cfg.buffer_capacity_bytes.as_usize()?;

    if !cfg.buffer_shards.is_power_of_two()
        || !(MIN_BUFFER_SHARDS..=MAX_BUFFER_SHARDS).contains(&cfg.buffer_shards)
    {
        return Err(BrewError::invalid_input(format!(
            "runtime.buffer_shards must be a power of 2 in {MIN_BUFFER_SHARDS}..={MAX_BUFFER_SHARDS}, got {}",
            cfg.buffer_shards
        )));
    }
    let small_ratio = cfg.buffer_s3fifo_small_ratio.get();
    if small_ratio <= 0.0 || small_ratio > MAX_BUFFER_S3FIFO_SMALL_RATIO {
        return Err(BrewError::invalid_input(format!(
            "runtime.buffer_s3fifo_small_ratio must be in (0.0, {MAX_BUFFER_S3FIFO_SMALL_RATIO}], got {small_ratio}"
        )));
    }
    if cfg.buffer_max_query_pin_bytes.as_u64() == 0 {
        return Err(BrewError::invalid_input(
            "runtime.buffer_max_query_pin_bytes must be > 0",
        ));
    }
    let _ = cfg.buffer_max_query_pin_bytes.as_usize()?;

    // IoManager validation
    if !cfg.io_align_bytes.is_power_of_two()
        || !(MIN_IO_ALIGN_BYTES..=MAX_IO_ALIGN_BYTES).contains(&cfg.io_align_bytes)
    {
        return Err(BrewError::invalid_input(format!(
            "runtime.io_align_bytes must be a power of 2 in {MIN_IO_ALIGN_BYTES}..={MAX_IO_ALIGN_BYTES}, got {}",
            cfg.io_align_bytes
        )));
    }
    let io_pool_bytes = cfg.io_buffer_pool_bytes.as_usize()?;
    if io_pool_bytes < cfg.io_align_bytes {
        return Err(BrewError::invalid_input(format!(
            "runtime.io_buffer_pool_bytes ({io_pool_bytes}) must be >= runtime.io_align_bytes ({})",
            cfg.io_align_bytes
        )));
    }
    if cfg.io_max_concurrency < MIN_IO_MAX_CONCURRENCY {
        return Err(BrewError::invalid_input(format!(
            "runtime.io_max_concurrency must be >= {MIN_IO_MAX_CONCURRENCY}, got {}",
            cfg.io_max_concurrency
        )));
    }
    let reserved_ratio = cfg.io_reserved_commit_ratio.get();
    if reserved_ratio <= 0.0 || reserved_ratio > MAX_IO_RESERVED_COMMIT_RATIO {
        return Err(BrewError::invalid_input(format!(
            "runtime.io_reserved_commit_ratio must be in (0.0, {MAX_IO_RESERVED_COMMIT_RATIO}], got {reserved_ratio}"
        )));
    }
    let _ = cfg.io_readahead_window_bytes.as_usize()?;
    if cfg.io_posix_pool_threads == 0 {
        return Err(BrewError::invalid_input(
            "runtime.io_posix_pool_threads must be >= 1, got 0",
        ));
    }
    if !cfg.io_uring_entries.is_power_of_two() || !(16..=4096).contains(&cfg.io_uring_entries) {
        return Err(BrewError::invalid_input(format!(
            "runtime.io_uring_entries must be a power of 2 in 16..=4096, got {}",
            cfg.io_uring_entries
        )));
    }
    if cfg.io_admission_timeout_ms == 0 {
        return Err(BrewError::invalid_input(
            "runtime.io_admission_timeout_ms must be > 0",
        ));
    }
    Ok(())
}

impl RuntimeConfig {
    /// Returns the [`MemoryWatermarks`] configured by this namespace.
    #[inline]
    pub fn memory_watermarks(&self) -> MemoryWatermarks {
        MemoryWatermarks {
            soft_limit_ratio: self.memory_soft_limit_ratio,
            spill_limit_ratio: self.memory_spill_limit_ratio,
            hard_limit_ratio: self.memory_hard_limit_ratio,
        }
    }

    /// Returns the configured reclaim wait timeout as a [`Duration`].
    #[inline]
    pub const fn memory_reclaim_timeout(&self) -> Duration {
        Duration::from_millis(self.memory_reclaim_timeout_ms)
    }

    /// Builds a [`WorkerPoolConfig`] derived from this [`RuntimeConfig`].
    pub fn worker_pool_config(&self) -> WorkerPoolConfig {
        WorkerPoolConfig {
            worker_threads: self.worker_threads,
            pin_cpu_affinity: self.pin_cpu_affinity,
            background_max_workers_ratio: self.background_max_workers_ratio.get(),
            allow_background_elastic_borrow: self.allow_background_elastic_borrow,
            thread_name_prefix: DEFAULT_WORKER_THREAD_NAME_PREFIX.to_owned(),
        }
    }

    /// Builds a [`MemoryManagerConfig`] derived from this [`RuntimeConfig`].
    pub fn memory_manager_config(&self) -> Result<MemoryManagerConfig, BrewError> {
        validate_runtime_config(self)?;
        Ok(MemoryManagerConfig {
            engine_limit_bytes: self.memory_limit_bytes.as_usize()?,
            thread_slab_bytes: self.memory_thread_slab_bytes.as_usize()?,
            default_query_limit_bytes: self.default_query_memory_limit_bytes.as_usize()?,
            watermarks: self.memory_watermarks(),
            reclaim_timeout: self.memory_reclaim_timeout(),
        })
    }

    /// Builds a [`BufferManagerConfig`] derived from this [`RuntimeConfig`].
    pub fn buffer_manager_config(&self) -> Result<BufferManagerConfig, BrewError> {
        validate_runtime_config(self)?;
        Ok(BufferManagerConfig {
            capacity_bytes: self.buffer_capacity_bytes.as_usize()?,
            shards: self.buffer_shards,
            s3fifo_small_ratio: self.buffer_s3fifo_small_ratio.get(),
            max_query_pin_bytes: self.buffer_max_query_pin_bytes.as_usize()?,
        })
    }

    /// Builds an [`IoManagerConfig`] derived from this [`RuntimeConfig`].
    pub fn io_manager_config(&self) -> Result<IoManagerConfig, BrewError> {
        validate_runtime_config(self)?;
        Ok(IoManagerConfig {
            direct_io_enabled: self.io_direct_enabled,
            io_uring_enabled: self.io_uring_enabled,
            align_bytes: self.io_align_bytes,
            buffer_pool_bytes: self.io_buffer_pool_bytes.as_usize()?,
            max_concurrency: self.io_max_concurrency,
            reserved_commit_ratio: self.io_reserved_commit_ratio.get(),
            readahead_window_bytes: self.io_readahead_window_bytes.as_usize()?,
            posix_pool_threads: self.io_posix_pool_threads,
            io_uring_entries: self.io_uring_entries,
            admission_timeout: Duration::from_millis(self.io_admission_timeout_ms),
        })
    }
}

/// Configuration for [`crate::WorkerPool`], aligned with `docs/zh/design/runtime.md` §2.4.
#[derive(Debug, Clone, PartialEq)]
pub struct WorkerPoolConfig {
    /// Number of dedicated synchronous OS worker threads (`>= 1`).
    pub worker_threads: usize,
    /// Optional CPU core affinity pinning flag.
    pub pin_cpu_affinity: bool,
    /// Maximum fraction of compute threads allowed for `Background` tasks under foreground load (`(0.0, 1.0]`).
    pub background_max_workers_ratio: f64,
    /// Allow `Background` tasks to elastically borrow idle threads when foreground queues are empty.
    pub allow_background_elastic_borrow: bool,
    /// Prefix for OS thread names (`"<prefix>-<worker_id>"`).
    pub thread_name_prefix: String,
}

impl Default for WorkerPoolConfig {
    fn default() -> Self {
        Self {
            worker_threads: default_worker_threads(),
            pin_cpu_affinity: false,
            background_max_workers_ratio: DEFAULT_BACKGROUND_MAX_WORKERS_RATIO,
            allow_background_elastic_borrow: true,
            thread_name_prefix: DEFAULT_WORKER_THREAD_NAME_PREFIX.to_owned(),
        }
    }
}

impl WorkerPoolConfig {
    /// Validates thread count, background quota ratio, and thread naming prefix.
    pub fn validate(&self) -> Result<(), BrewError> {
        if self.worker_threads == 0 {
            return Err(BrewError::invalid_input(
                "worker_threads must be >= 1, got 0",
            ));
        }
        if !self.background_max_workers_ratio.is_finite()
            || self.background_max_workers_ratio <= 0.0
            || self.background_max_workers_ratio > 1.0
        {
            return Err(BrewError::invalid_input(format!(
                "background_max_workers_ratio must be finite and in (0.0, 1.0], got {}",
                self.background_max_workers_ratio
            )));
        }
        if self.thread_name_prefix.trim().is_empty() {
            return Err(BrewError::invalid_input(
                "thread_name_prefix must be non-empty",
            ));
        }
        Ok(())
    }

    /// Computes the static background concurrency quota: `max(1, floor(worker_threads * ratio))`.
    #[inline]
    pub fn background_quota(&self) -> usize {
        compute_background_quota(self.worker_threads, self.background_max_workers_ratio)
    }
}

/// Computes `max(1, floor(worker_threads * ratio))` clamped to `[1, worker_threads]`.
#[inline]
pub(crate) fn compute_background_quota(worker_threads: usize, ratio: f64) -> usize {
    let raw = ((worker_threads as f64) * ratio).floor() as usize;
    raw.clamp(1, worker_threads.max(1))
}

/// Configuration for [`crate::MemoryManager`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryManagerConfig {
    /// Hard byte ceiling for `EngineBudget` (including `ReservedHeadroom`).
    pub engine_limit_bytes: usize,
    /// Per-thread `ThreadLocalSlab` batch size (default `512 KiB`).
    pub thread_slab_bytes: usize,
    /// Default per-query budget limit.
    pub default_query_limit_bytes: usize,
    /// 4-stage watermarks protecting `ReservedHeadroom`.
    pub watermarks: MemoryWatermarks,
    /// Bounded wait timeout when waiting for reclaim at the hard limit.
    pub reclaim_timeout: Duration,
}

impl Default for MemoryManagerConfig {
    fn default() -> Self {
        Self {
            engine_limit_bytes: DEFAULT_ENGINE_MEMORY_LIMIT_BYTES as usize,
            thread_slab_bytes: DEFAULT_THREAD_LOCAL_SLAB_BYTES,
            default_query_limit_bytes: DEFAULT_QUERY_MEMORY_LIMIT_BYTES as usize,
            watermarks: MemoryWatermarks::default(),
            reclaim_timeout: Duration::from_millis(DEFAULT_MEMORY_RECLAIM_TIMEOUT_MS),
        }
    }
}

impl MemoryManagerConfig {
    /// Validates all memory manager limits, slab size, watermarks, and reclaim timeout.
    pub fn validate(&self) -> Result<(), BrewError> {
        if self.engine_limit_bytes == 0 {
            return Err(BrewError::invalid_input("engine_limit_bytes must be > 0"));
        }
        if self.thread_slab_bytes == 0 {
            return Err(BrewError::invalid_input("thread_slab_bytes must be > 0"));
        }
        if self.default_query_limit_bytes == 0 {
            return Err(BrewError::invalid_input(
                "default_query_limit_bytes must be > 0",
            ));
        }
        self.watermarks.validate()?;
        if self.reclaim_timeout.is_zero() {
            return Err(BrewError::invalid_input("reclaim_timeout must be > 0"));
        }
        Ok(())
    }
}

/// Configuration for [`crate::BufferManager`], aligned with `docs/zh/design/runtime.md` §5 & §7.1.
#[derive(Debug, Clone, PartialEq)]
pub struct BufferManagerConfig {
    /// Total byte capacity across all shards.
    pub capacity_bytes: usize,
    /// Number of independent concurrency shards (power of 2 in `64..=256`).
    pub shards: usize,
    /// S3-FIFO `Small Queue` fraction of each shard's capacity (`(0.0, 0.5]`, default `0.10`).
    pub s3fifo_small_ratio: f64,
    /// Default maximum deduplicated pinned bytes per active `QueryId`.
    pub max_query_pin_bytes: usize,
}

impl Default for BufferManagerConfig {
    fn default() -> Self {
        Self {
            capacity_bytes: DEFAULT_BUFFER_CAPACITY_BYTES as usize,
            shards: default_buffer_shards(),
            s3fifo_small_ratio: DEFAULT_BUFFER_S3FIFO_SMALL_RATIO,
            max_query_pin_bytes: DEFAULT_BUFFER_MAX_QUERY_PIN_BYTES as usize,
        }
    }
}

impl BufferManagerConfig {
    /// Validates capacity, power-of-2 shard count (`64..=256`), S3-FIFO ratio, and query pin cap.
    pub fn validate(&self) -> Result<(), BrewError> {
        if self.capacity_bytes == 0 {
            return Err(BrewError::invalid_input(
                "buffer capacity_bytes must be > 0",
            ));
        }
        if !self.shards.is_power_of_two()
            || !(MIN_BUFFER_SHARDS..=MAX_BUFFER_SHARDS).contains(&self.shards)
        {
            return Err(BrewError::invalid_input(format!(
                "buffer shards must be a power of 2 in {MIN_BUFFER_SHARDS}..={MAX_BUFFER_SHARDS}, got {}",
                self.shards
            )));
        }
        if !self.s3fifo_small_ratio.is_finite()
            || self.s3fifo_small_ratio <= 0.0
            || self.s3fifo_small_ratio > MAX_BUFFER_S3FIFO_SMALL_RATIO
        {
            return Err(BrewError::invalid_input(format!(
                "s3fifo_small_ratio must be finite and in (0.0, {MAX_BUFFER_S3FIFO_SMALL_RATIO}], got {}",
                self.s3fifo_small_ratio
            )));
        }
        if self.max_query_pin_bytes == 0 {
            return Err(BrewError::invalid_input("max_query_pin_bytes must be > 0"));
        }
        Ok(())
    }
}

/// Configuration for [`crate::IoManager`], aligned with `docs/zh/design/runtime.md` §6 & §7.1.
#[derive(Debug, Clone, PartialEq)]
pub struct IoManagerConfig {
    /// Whether `O_DIRECT` is enabled by default when opening local files.
    pub direct_io_enabled: bool,
    /// Whether Linux `IoUringBackend` is preferred over `PosixPoolBackend`.
    pub io_uring_enabled: bool,
    /// Minimum byte alignment for aligned page buffers (`>= 4096`, power of 2).
    pub align_bytes: usize,
    /// Byte ceiling for the aligned I/O page buffer pool.
    pub buffer_pool_bytes: usize,
    /// Total concurrent in-flight I/O slot count (`>= 4`).
    pub max_concurrency: usize,
    /// Fraction of I/O slots reserved for high-priority commit/flush/recovery (`(0.0, 0.5]`, min 2 slots).
    pub reserved_commit_ratio: f64,
    /// Initial asynchronous readahead window in bytes (0 disables readahead).
    pub readahead_window_bytes: usize,
    /// Thread count for the `PosixPoolBackend` fallback I/O worker pool (`>= 1`).
    pub posix_pool_threads: usize,
    /// Linux `io_uring` submission queue entry depth (power of 2 in `16..=4096`).
    pub io_uring_entries: u32,
    /// Bounded wait timeout for dual-resource I/O admission.
    pub admission_timeout: Duration,
}

impl Default for IoManagerConfig {
    fn default() -> Self {
        Self {
            direct_io_enabled: DEFAULT_IO_DIRECT_ENABLED,
            io_uring_enabled: DEFAULT_IO_URING_ENABLED,
            align_bytes: DEFAULT_IO_ALIGN_BYTES,
            buffer_pool_bytes: DEFAULT_IO_BUFFER_POOL_BYTES as usize,
            max_concurrency: DEFAULT_IO_MAX_CONCURRENCY,
            reserved_commit_ratio: DEFAULT_IO_RESERVED_COMMIT_RATIO,
            readahead_window_bytes: DEFAULT_IO_READAHEAD_WINDOW_BYTES as usize,
            posix_pool_threads: DEFAULT_IO_POSIX_POOL_THREADS,
            io_uring_entries: DEFAULT_IO_URING_ENTRIES,
            admission_timeout: Duration::from_millis(DEFAULT_IO_ADMISSION_TIMEOUT_MS),
        }
    }
}

impl IoManagerConfig {
    /// Validates alignment, buffer pool cap, concurrency slots, reserved ratio, and timeout.
    pub fn validate(&self) -> Result<(), BrewError> {
        if !self.align_bytes.is_power_of_two()
            || !(MIN_IO_ALIGN_BYTES..=MAX_IO_ALIGN_BYTES).contains(&self.align_bytes)
        {
            return Err(BrewError::invalid_input(format!(
                "io align_bytes must be a power of 2 in {MIN_IO_ALIGN_BYTES}..={MAX_IO_ALIGN_BYTES}, got {}",
                self.align_bytes
            )));
        }
        if self.buffer_pool_bytes < self.align_bytes {
            return Err(BrewError::invalid_input(format!(
                "io buffer_pool_bytes ({}) must be >= align_bytes ({})",
                self.buffer_pool_bytes, self.align_bytes
            )));
        }
        if self.max_concurrency < MIN_IO_MAX_CONCURRENCY {
            return Err(BrewError::invalid_input(format!(
                "io max_concurrency must be >= {MIN_IO_MAX_CONCURRENCY}, got {}",
                self.max_concurrency
            )));
        }
        if !self.reserved_commit_ratio.is_finite()
            || self.reserved_commit_ratio <= 0.0
            || self.reserved_commit_ratio > MAX_IO_RESERVED_COMMIT_RATIO
        {
            return Err(BrewError::invalid_input(format!(
                "io reserved_commit_ratio must be finite and in (0.0, {MAX_IO_RESERVED_COMMIT_RATIO}], got {}",
                self.reserved_commit_ratio
            )));
        }
        if self.posix_pool_threads == 0 {
            return Err(BrewError::invalid_input(
                "io posix_pool_threads must be >= 1, got 0",
            ));
        }
        if !self.io_uring_entries.is_power_of_two() || !(16..=4096).contains(&self.io_uring_entries)
        {
            return Err(BrewError::invalid_input(format!(
                "io_uring_entries must be a power of 2 in 16..=4096, got {}",
                self.io_uring_entries
            )));
        }
        if self.admission_timeout.is_zero() {
            return Err(BrewError::invalid_input("io admission_timeout must be > 0"));
        }
        Ok(())
    }

    /// Computes the reserved high-priority commit/flush I/O slot count:
    /// `max(2, ceil(max_concurrency * reserved_commit_ratio))`, leaving at least 1 general slot.
    #[inline]
    pub fn reserved_commit_slots(&self) -> usize {
        let raw = ((self.max_concurrency as f64) * self.reserved_commit_ratio).ceil() as usize;
        raw.max(MIN_IO_RESERVED_COMMIT_SLOTS)
            .min(self.max_concurrency.saturating_sub(1).max(1))
    }

    /// Computes the general (normal scan/readahead/write) I/O concurrency slot count.
    #[inline]
    pub fn general_slots(&self) -> usize {
        self.max_concurrency
            .saturating_sub(self.reserved_commit_slots())
    }
}
