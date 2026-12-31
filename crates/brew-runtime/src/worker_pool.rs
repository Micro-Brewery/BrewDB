//! Synchronous OS compute thread pool with 3-level priority, Chase-Lev work-stealing,
//! 25% background concurrency quota, elastic core borrowing, and cooperative yield.
//!
//! Aligned with `docs/zh/design/runtime.md` §2 and §8 (#8).

use std::cell::RefCell;
use std::collections::VecDeque;
use std::fmt;
use std::hint;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};

use brew_common::{BrewError, ConfigExtension, QueryId, Ratio, error};

use crate::config::{
    DEFAULT_WORKER_THREAD_NAME_PREFIX, WorkerPoolConfig, compute_background_quota,
};
use crate::current_thread::{CurrentThread, TaskId, ThreadStatus, WorkerId};
use crate::deque::{Stealer, Worker};
use crate::memory::flush_current_thread_slab;

use crate::constants::worker_pool::{
    LOCAL_CAPACITY, LOCAL_POLL_STREAK_LIMIT, MAX_STEAL_BATCH, OVERFLOW_BATCH, PARK_SPIN_ITERS,
};

/// High bit of `submit_gate` indicating the pool is shutting down and rejecting new work.
const SUBMIT_SHUTDOWN_BIT: usize = 1 << (usize::BITS - 1);

static NEXT_POOL_ID: AtomicU64 = AtomicU64::new(1);

/// Three-level task priority enforced by [`WorkerPool`] (`runtime.md` §2.2).
///
/// Lower numeric discriminant represents higher scheduling priority:
/// `Interactive (0) > Analytical (1) > Background (2)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum TaskPriority {
    /// Point lookups, short interactive queries, critical commit finalization.
    Interactive = 0,
    /// Columnar scans, hash joins, aggregations, sorts, windows, and long reports.
    Analytical = 1,
    /// Compaction, TTL expiration, GC, checkpoint packing, and system log writers.
    Background = 2,
}

impl TaskPriority {
    /// Returns `true` for foreground priorities (`Interactive` or `Analytical`).
    #[inline]
    pub const fn is_foreground(self) -> bool {
        matches!(self, Self::Interactive | Self::Analytical)
    }

    /// Returns `true` for [`TaskPriority::Background`].
    #[inline]
    pub const fn is_background(self) -> bool {
        matches!(self, Self::Background)
    }
}

/// Unit of synchronous compute work scheduled on [`WorkerPool`].
pub trait RunnableTask: Send + Sync + 'static {
    /// Read once at dispatch. Both identity accessors must be constant-time,
    /// read-only and nonblocking. Nil denotes work without a query.
    fn query_id(&self) -> QueryId;

    /// Execution-local number when this task belongs to a numbered schedule.
    fn task_id(&self) -> Option<usize> {
        None
    }

    /// Scheduling priority tier.
    fn priority(&self) -> TaskPriority;

    /// Executes a single work slice while holding `lease`; lease is returned on exit.
    fn run_slice(&self, lease: &WorkerLease);

    /// Publish a suspension or continuation only after returning the worker lease.
    /// Called after a successful slice, before this worker polls again.
    fn after_slice(&self) {}
}

struct FnTask<F> {
    query_id: QueryId,
    priority: TaskPriority,
    func: F,
}

impl<F> RunnableTask for FnTask<F>
where
    F: Fn(&WorkerLease) + Send + Sync + 'static,
{
    fn query_id(&self) -> QueryId {
        self.query_id
    }

    fn priority(&self) -> TaskPriority {
        self.priority
    }

    fn run_slice(&self, lease: &WorkerLease) {
        (self.func)(lease);
    }
}

struct ScheduledTask {
    task: Arc<dyn RunnableTask>,
    concurrency_slot: Option<Arc<AtomicU32>>,
}

/// One FIFO per priority. Keep the lock off the empty polling path, especially
/// when all pending analytical work lives in worker-local deques.
#[derive(Default)]
struct GlobalQueue {
    incoming: Mutex<VecDeque<ScheduledTask>>,
    ready: Mutex<VecDeque<ScheduledTask>>,
    may_have_work: AtomicBool,
}

impl GlobalQueue {
    #[inline]
    fn push(&self, task: ScheduledTask) {
        let mut tasks = self.incoming.lock().unwrap_or_else(|e| e.into_inner());
        tasks.push_back(task);
        if tasks.len() == 1 {
            self.may_have_work.store(true, Ordering::Release);
        }
    }

    // Reserve the global FIFO before claiming local work. A consumer
    // refilling its ready buffer must acquire this same lock, so it sees
    // the entire batch on unlock. Only the new task was charged on submit.
    fn push_overflow(&self, local: &Worker<ScheduledTask>, task: ScheduledTask) {
        let mut tasks = self.incoming.lock().unwrap_or_else(|e| e.into_inner());
        if tasks.is_empty() {
            self.may_have_work.store(true, Ordering::Release);
        }
        if local.drain_oldest_if_full(&mut tasks, OVERFLOW_BATCH) {
            // The oldest slot is also the owner's next slot on a full ring.
            if let Err(task) = local.push(task) {
                tasks.push_back(task);
            }
        } else {
            // A peer just stole, the next slot is still pinned, or logical
            // indices are exhausted. Let this task go global as usual.
            tasks.push_back(task);
        }
    }

    fn pop(&self, local: Option<&Worker<ScheduledTask>>) -> Option<ScheduledTask> {
        if !self.may_have_work.load(Ordering::Acquire) {
            return None;
        }
        let mut tasks = self.ready.lock().unwrap_or_else(|e| e.into_inner());
        if tasks.is_empty() {
            // Drain the older buffer first. Only this refill takes both
            // locks (ready then incoming), so producers can append during
            // batch transfers. Clear the hint only with both queues empty.
            let mut incoming = self.incoming.lock().unwrap_or_else(|e| e.into_inner());
            if incoming.is_empty() {
                self.may_have_work.store(false, Ordering::Release);
                return None;
            }
            std::mem::swap(&mut *tasks, &mut *incoming);
        }
        let first = tasks.pop_front()?;
        if let Some(local) = local {
            // Take half (rounded up including first), retaining FIFO order
            // on the destination LIFO. Leave excess in this priority queue.
            let n = local.spare_capacity((tasks.len() / 2).min(MAX_STEAL_BATCH));
            for task in tasks.drain(..n).rev() {
                // No other thread can consume the owner's spare capacity.
                assert!(local.push(task).is_ok());
            }
        }
        Some(first)
    }
}

struct LocalWorkerContext {
    pool_id: u64,
    deque: Rc<Worker<ScheduledTask>>,
}

thread_local! {
    static CURRENT_WORKER: RefCell<Option<LocalWorkerContext>> = const { RefCell::new(None) };
}

struct LocalWorkerGuard;

impl LocalWorkerGuard {
    fn install(pool_id: u64, deque: Rc<Worker<ScheduledTask>>) -> Self {
        CURRENT_WORKER.with(|slot| {
            *slot.borrow_mut() = Some(LocalWorkerContext { pool_id, deque });
        });
        Self
    }
}

impl Drop for LocalWorkerGuard {
    fn drop(&mut self) {
        // Flush any remaining ThreadLocalSlab bytes before the OS worker thread exits.
        flush_current_thread_slab();
        CURRENT_WORKER.with(|slot| {
            *slot.borrow_mut() = None;
        });
    }
}

/// Live observability snapshot of a [`WorkerPool`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerPoolMetricsSnapshot {
    /// Configured synchronous OS worker thread count.
    pub worker_threads: usize,
    /// Workers currently executing a [`RunnableTask`] slice.
    pub active_workers: usize,
    /// Workers currently parked waiting for work.
    pub idle_workers: usize,
    /// Workers currently executing foreground (`Interactive` or `Analytical`) work.
    pub active_fg_workers: usize,
    /// Workers currently executing `Background` work.
    pub active_bg_workers: usize,
    /// Static `Background` concurrency cap (`max(1, floor(worker_threads * ratio))`).
    pub bg_quota: usize,
    /// Pending `Interactive` tasks in the global injection queue.
    pub queued_interactive: usize,
    /// Pending `Analytical` tasks across global and per-core Chase-Lev deques.
    pub queued_analytical: usize,
    /// Pending `Background` tasks in the global background queue.
    pub queued_background: usize,
    /// Total tasks accepted since pool creation.
    pub submitted_total: u64,
    /// Total task slices completed since pool creation.
    pub completed_total: u64,
    /// Total successful Chase-Lev work-steal operations across workers.
    pub steals_total: u64,
    /// Total background task slices that observed a cooperative yield signal.
    pub bg_yields_total: u64,
    /// Tasks that panicked in a slice, its continuation or final drop on this worker.
    pub panics_total: u64,
    /// Whether graceful shutdown has been initiated.
    pub is_shutdown: bool,
}

struct WorkerPoolInner {
    pool_id: u64,
    worker_threads: usize,
    bg_quota: AtomicUsize,
    allow_background_elastic_borrow: AtomicBool,

    global_interactive: GlobalQueue,
    global_analytical: GlobalQueue,
    global_background: GlobalQueue,
    stealers: Vec<Stealer<ScheduledTask>>,

    /// Bit `SUBMIT_SHUTDOWN_BIT` marks shutdown; lower bits count active concurrent `submit` calls.
    submit_gate: AtomicUsize,
    shutdown: AtomicBool,

    queued_interactive: AtomicUsize,
    queued_background: AtomicUsize,
    // All queued foreground work, including local and overflow tasks. The
    // analytical count is the difference, needed only by metrics readers.
    fg_waiting_tasks: AtomicUsize,

    active_workers: AtomicUsize,
    active_fg_workers: AtomicUsize,
    active_bg_workers: AtomicUsize,
    idle_workers: AtomicUsize,

    submitted_total: AtomicU64,
    completed_total: AtomicU64,
    steals_total: AtomicU64,
    bg_yields_total: AtomicU64,
    panics_total: AtomicU64,

    park_mutex: Mutex<()>,
    park_cvar: Condvar,
}

impl fmt::Debug for WorkerPoolInner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkerPoolInner")
            .field("pool_id", &self.pool_id)
            .field("worker_threads", &self.worker_threads)
            .field("bg_quota", &self.bg_quota.load(Ordering::Relaxed))
            .field(
                "active_workers",
                &self.active_workers.load(Ordering::Relaxed),
            )
            .field("idle_workers", &self.idle_workers.load(Ordering::Relaxed))
            .field("shutdown", &self.shutdown.load(Ordering::Relaxed))
            .finish()
    }
}

impl WorkerPoolInner {
    #[inline]
    fn bg_quota(&self) -> usize {
        self.bg_quota.load(Ordering::Relaxed)
    }

    #[inline]
    fn has_fg_pressure(&self) -> bool {
        self.fg_waiting_tasks.load(Ordering::Acquire) > 0
            || self.active_fg_workers.load(Ordering::Acquire) > 0
    }

    /// Returns `true` if any work is currently eligible to run on a worker thread.
    #[inline]
    fn has_runnable_work(&self) -> bool {
        if self.fg_waiting_tasks.load(Ordering::SeqCst) > 0 {
            return true;
        }
        if self.queued_background.load(Ordering::SeqCst) > 0 {
            let bg_active = self.active_bg_workers.load(Ordering::SeqCst);
            if bg_active < self.bg_quota() {
                return true;
            }
            if self.allow_background_elastic_borrow.load(Ordering::Relaxed)
                && self.fg_waiting_tasks.load(Ordering::SeqCst) == 0
                && self.active_fg_workers.load(Ordering::SeqCst) == 0
                && bg_active < self.worker_threads
            {
                return true;
            }
        }
        false
    }

    /// Atomically attempts to acquire a background execution slot.
    ///
    /// Returns `Some(borrowed_for_bg)` on success, or `None` if background concurrency
    /// is at its cap under current foreground load.
    fn try_acquire_bg_slot(&self) -> Option<bool> {
        let quota = self.bg_quota();
        let allow_borrow = self.allow_background_elastic_borrow.load(Ordering::Relaxed);
        let mut curr = self.active_bg_workers.load(Ordering::Acquire);
        loop {
            let (allowed, borrowed) = if curr < quota {
                (true, false)
            } else if allow_borrow && !self.has_fg_pressure() && curr < self.worker_threads {
                (true, true)
            } else {
                (false, false)
            };

            if !allowed {
                return None;
            }

            match self.active_bg_workers.compare_exchange_weak(
                curr,
                curr + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    // Re-verify foreground pressure after acquiring a borrowed slot so we never
                    // over-borrow across a concurrent foreground submission.
                    if borrowed && self.has_fg_pressure() {
                        self.active_bg_workers.fetch_sub(1, Ordering::AcqRel);
                        return None;
                    }
                    return Some(borrowed);
                }
                Err(observed) => curr = observed,
            }
        }
    }

    fn wake_one_idle(&self) {
        if self.idle_workers.load(Ordering::SeqCst) > 0 {
            let _guard = self
                .park_mutex
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.park_cvar.notify_one();
        }
    }

    fn wake_all_idle(&self) {
        if self.idle_workers.load(Ordering::SeqCst) > 0 {
            let _guard = self
                .park_mutex
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.park_cvar.notify_all();
        }
    }

    fn enter_submit_gate(&self) -> Result<SubmitGateGuard<'_>, BrewError> {
        let mut curr = self.submit_gate.load(Ordering::Acquire);
        loop {
            if (curr & SUBMIT_SHUTDOWN_BIT) != 0 {
                return Err(BrewError::cancelled("worker pool is shut down"));
            }
            match self.submit_gate.compare_exchange_weak(
                curr,
                curr + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(SubmitGateGuard { inner: self }),
                Err(observed) => curr = observed,
            }
        }
    }

    fn enqueue_scheduled(
        &self,
        scheduled: ScheduledTask,
        prefer_local: bool,
    ) -> Result<(), BrewError> {
        let _gate = self.enter_submit_gate()?;
        let priority = scheduled.task.priority();
        self.submitted_total.fetch_add(1, Ordering::Relaxed);

        match priority {
            TaskPriority::Interactive => {
                self.queued_interactive.fetch_add(1, Ordering::SeqCst);
                self.fg_waiting_tasks.fetch_add(1, Ordering::SeqCst);
                self.global_interactive.push(scheduled);
                self.wake_one_idle();
            }
            TaskPriority::Analytical => {
                self.fg_waiting_tasks.fetch_add(1, Ordering::SeqCst);

                let pushed_local = if prefer_local {
                    CURRENT_WORKER.with(|slot| {
                        if let Some(ctx) = slot.borrow().as_ref()
                            && ctx.pool_id == self.pool_id
                        {
                            if let Err(task) = ctx.deque.push(scheduled) {
                                self.global_analytical.push_overflow(&ctx.deque, task);
                            }
                            return Ok(());
                        }
                        Err(scheduled)
                    })
                } else {
                    Err(scheduled)
                };

                if let Err(remaining) = pushed_local {
                    self.global_analytical.push(remaining);
                }
                self.wake_one_idle();
            }
            TaskPriority::Background => {
                self.queued_background.fetch_add(1, Ordering::SeqCst);
                self.global_background.push(scheduled);
                self.wake_one_idle();
            }
        }
        Ok(())
    }

    fn metrics_snapshot(&self) -> WorkerPoolMetricsSnapshot {
        let queued_interactive = self.queued_interactive.load(Ordering::Relaxed);
        // A concurrent pickup can reduce the total between snapshot loads.
        let queued_analytical = self
            .fg_waiting_tasks
            .load(Ordering::Relaxed)
            .saturating_sub(queued_interactive);
        WorkerPoolMetricsSnapshot {
            worker_threads: self.worker_threads,
            active_workers: self.active_workers.load(Ordering::Relaxed),
            idle_workers: self.idle_workers.load(Ordering::Relaxed),
            active_fg_workers: self.active_fg_workers.load(Ordering::Relaxed),
            active_bg_workers: self.active_bg_workers.load(Ordering::Relaxed),
            bg_quota: self.bg_quota(),
            queued_interactive,
            queued_analytical,
            queued_background: self.queued_background.load(Ordering::Relaxed),
            submitted_total: self.submitted_total.load(Ordering::Relaxed),
            completed_total: self.completed_total.load(Ordering::Relaxed),
            steals_total: self.steals_total.load(Ordering::Relaxed),
            bg_yields_total: self.bg_yields_total.load(Ordering::Relaxed),
            panics_total: self.panics_total.load(Ordering::Relaxed),
            is_shutdown: self.shutdown.load(Ordering::Acquire),
        }
    }
}

struct SubmitGateGuard<'a> {
    inner: &'a WorkerPoolInner,
}

impl Drop for SubmitGateGuard<'_> {
    fn drop(&mut self) {
        self.inner.submit_gate.fetch_sub(1, Ordering::Release);
    }
}

/// RAII lease granting a [`RunnableTask`] exclusive execution on a single OS worker thread.
///
/// Dropping a `WorkerLease` deterministically:
/// 1. Flushes the current thread's `ThreadLocalSlab` back to the global memory ledger;
/// 2. Releases any attached pipeline concurrency slot;
/// 3. Decrements active worker and foreground/background occupancy counters and wakes
///    parked workers when background capacity opens up.
#[derive(Debug)]
pub struct WorkerLease {
    // The worker lends its own Arc for one slice. Only release can take
    // it back, once the task's shared borrow has ended.
    pool: Option<Arc<WorkerPoolInner>>,
    worker_id: usize,
    priority: TaskPriority,
    borrowed_for_bg: bool,
    pipeline_concurrency_slot: Option<Arc<AtomicU32>>,
    yield_recorded: AtomicBool,
}

impl WorkerLease {
    fn pool(&self) -> &WorkerPoolInner {
        self.pool.as_deref().expect("active worker lease")
    }

    /// Zero-based index of the OS worker thread executing this slice.
    #[inline]
    pub fn worker_id(&self) -> usize {
        self.worker_id
    }

    /// Priority tier of the task currently holding this lease.
    #[inline]
    pub fn priority(&self) -> TaskPriority {
        self.priority
    }

    /// Returns `true` if this lease is a `Background` task running on an elastically borrowed core.
    #[inline]
    pub fn is_borrowed_for_background(&self) -> bool {
        self.borrowed_for_bg
    }

    /// Polled by `Background` tasks at Morsel/Chunk boundaries to yield compute cores quickly
    /// whenever foreground work arrives or background concurrency exceeds its `25%` quota.
    #[inline]
    pub fn should_yield(&self) -> bool {
        if self.priority != TaskPriority::Background {
            return false;
        }
        let pool = self.pool();
        let fg_waiting = pool.fg_waiting_tasks.load(Ordering::Acquire);
        let fg_active = pool.active_fg_workers.load(Ordering::Acquire);
        let bg_active = pool.active_bg_workers.load(Ordering::Acquire);
        let bg_quota = pool.bg_quota();

        let should = if fg_waiting > 0 {
            self.borrowed_for_bg
                || bg_active > bg_quota
                || (pool.queued_interactive.load(Ordering::Acquire) > 0
                    && pool.active_workers.load(Ordering::Relaxed) >= pool.worker_threads)
        } else {
            fg_active > 0 && bg_active > bg_quota
        };

        if should
            && self
                .yield_recorded
                .compare_exchange(false, true, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        {
            pool.bg_yields_total.fetch_add(1, Ordering::Relaxed);
        }
        should
    }

    /// Spawns follow-up work onto the current worker's local Chase-Lev deque (LIFO fast path
    /// for `Analytical` tasks) or the appropriate priority global queue.
    /// A full ring sends its oldest batch to the global FIFO to make room.
    /// If a peer races the transfer, the new task goes global instead.
    pub fn spawn_local(&self, task: Arc<dyn RunnableTask>) -> Result<(), BrewError> {
        self.pool().enqueue_scheduled(
            ScheduledTask {
                task,
                concurrency_slot: None,
            },
            true,
        )
    }

    /// Release all slice resources once, including during unwinding.
    #[inline(always)]
    fn release(&mut self) -> Option<Arc<WorkerPoolInner>> {
        let pool = self.pool.take()?;
        // Deterministically return ThreadLocalSlab balances on task slice completion (`runtime.md` §4.2).
        flush_current_thread_slab();

        if let Some(slot) = &self.pipeline_concurrency_slot {
            slot.fetch_sub(1, Ordering::AcqRel);
        }

        match self.priority {
            TaskPriority::Interactive | TaskPriority::Analytical => {
                let prev_fg = pool.active_fg_workers.fetch_sub(1, Ordering::AcqRel);
                pool.active_workers.fetch_sub(1, Ordering::AcqRel);
                // When the last active foreground worker finishes and background work is queued,
                // wake parked workers so they can elastically borrow idle cores.
                if prev_fg == 1
                    && pool.fg_waiting_tasks.load(Ordering::SeqCst) == 0
                    && pool.queued_background.load(Ordering::SeqCst) > 0
                    && pool.allow_background_elastic_borrow.load(Ordering::Relaxed)
                {
                    pool.wake_all_idle();
                }
            }
            TaskPriority::Background => {
                let prev_bg = pool.active_bg_workers.fetch_sub(1, Ordering::AcqRel);
                pool.active_workers.fetch_sub(1, Ordering::AcqRel);
                // If a background quota slot just freed up while background work is queued, wake one worker.
                if prev_bg <= pool.bg_quota() && pool.queued_background.load(Ordering::SeqCst) > 0 {
                    pool.wake_one_idle();
                }
            }
        }

        Some(pool)
    }
}

impl Drop for WorkerLease {
    fn drop(&mut self) {
        self.release();
    }
}

/// Submission capability without ownership of the joining worker handles.
/// A task can safely drop this on a worker or completion thread.
#[derive(Clone, Debug)]
pub struct WorkerSubmitter(std::sync::Weak<WorkerPoolInner>);

impl WorkerSubmitter {
    /// Queue work, or reject it if the owning pool has shut down.
    pub fn submit(&self, task: Arc<dyn RunnableTask>) -> Result<(), BrewError> {
        self.0
            .upgrade()
            .ok_or_else(|| BrewError::cancelled("worker pool dropped"))?
            .enqueue_scheduled(
                ScheduledTask {
                    task,
                    concurrency_slot: None,
                },
                false,
            )
    }
}

/// Fixed-size synchronous OS compute thread pool (`docs/zh/design/runtime.md` §2).
///
/// Dropping a `WorkerPool` invokes [`WorkerPool::shutdown`] automatically so no OS worker
/// threads are ever leaked.
#[derive(Debug)]
pub struct WorkerPool {
    inner: Arc<WorkerPoolInner>,
    handles: Mutex<Vec<JoinHandle<()>>>,
}

// Respect the caller's cpuset (including sparse CPU numbers in containers).
// The pool is not published until every worker has been bound successfully.
#[cfg(target_os = "linux")]
fn allowed_cpus() -> Result<Vec<usize>, BrewError> {
    let mut mask = std::mem::MaybeUninit::<libc::cpu_set_t>::zeroed();
    // SAFETY: mask is writable for exactly the size passed to sched_getaffinity.
    let result = unsafe { libc::sched_getaffinity(0, size_of_val(&mask), mask.as_mut_ptr()) };
    if result != 0 {
        return Err(BrewError::io_error(format!(
            "runtime.worker.pin_cpu_affinity: {}",
            std::io::Error::last_os_error()
        )));
    }
    // SAFETY: the zeroed mask was populated successfully. Indices stay within CPU_SETSIZE.
    let mask = unsafe { mask.assume_init() };
    let cpus: Vec<_> = (0..libc::CPU_SETSIZE as usize)
        .filter(|&i| unsafe { libc::CPU_ISSET(i, &mask) })
        .collect();
    if cpus.is_empty() {
        return Err(BrewError::invalid_input(
            "runtime.worker.pin_cpu_affinity: empty CPU mask",
        ));
    }
    Ok(cpus)
}

#[cfg(target_os = "linux")]
fn pin_worker(handle: &JoinHandle<()>, cpu: usize) -> std::io::Result<()> {
    use std::os::unix::thread::JoinHandleExt;
    // SAFETY: the worker remains joinable and idle during startup. The index
    // came from allowed_cpus and the zeroed mask holds one valid CPU bit.
    let result = unsafe {
        let mut mask: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_SET(cpu, &mut mask);
        libc::pthread_setaffinity_np(handle.as_pthread_t(), size_of_val(&mask), &mask)
    };
    if result != 0 {
        return Err(std::io::Error::from_raw_os_error(result));
    }
    Ok(())
}

impl WorkerPool {
    /// Creates and starts a new [`WorkerPool`] with validated `cfg`.
    pub fn new(cfg: WorkerPoolConfig) -> Result<Self, BrewError> {
        Self::with_thread_name_prefix(cfg, DEFAULT_WORKER_THREAD_NAME_PREFIX)
    }

    /// Specify the OS thread name prefix independently of the scheduling policy.
    pub fn with_thread_name_prefix(cfg: WorkerPoolConfig, prefix: &str) -> Result<Self, BrewError> {
        cfg.validate()?;
        if prefix.trim().is_empty() || prefix.contains('\0') {
            return Err(BrewError::invalid_input(
                "worker thread name prefix must be nonempty and contain no NUL",
            ));
        }
        #[cfg(target_os = "linux")]
        let cpus = cfg.pin_cpu_affinity.then(allowed_cpus).transpose()?;
        let worker_threads = cfg.threads;
        let bg_quota = cfg.background_quota();

        let mut local_workers = Vec::with_capacity(worker_threads);
        let mut stealers = Vec::with_capacity(worker_threads);
        for _ in 0..worker_threads {
            let worker = Worker::new(LOCAL_CAPACITY);
            stealers.push(worker.stealer());
            local_workers.push(worker);
        }

        let inner = Arc::new(WorkerPoolInner {
            pool_id: NEXT_POOL_ID.fetch_add(1, Ordering::Relaxed),
            worker_threads,
            bg_quota: AtomicUsize::new(bg_quota),
            allow_background_elastic_borrow: AtomicBool::new(cfg.allow_background_elastic_borrow),
            global_interactive: GlobalQueue::default(),
            global_analytical: GlobalQueue::default(),
            global_background: GlobalQueue::default(),
            stealers,
            submit_gate: AtomicUsize::new(0),
            shutdown: AtomicBool::new(false),
            queued_interactive: AtomicUsize::new(0),
            queued_background: AtomicUsize::new(0),
            fg_waiting_tasks: AtomicUsize::new(0),
            active_workers: AtomicUsize::new(0),
            active_fg_workers: AtomicUsize::new(0),
            active_bg_workers: AtomicUsize::new(0),
            idle_workers: AtomicUsize::new(0),
            submitted_total: AtomicU64::new(0),
            completed_total: AtomicU64::new(0),
            steals_total: AtomicU64::new(0),
            bg_yields_total: AtomicU64::new(0),
            panics_total: AtomicU64::new(0),
            park_mutex: Mutex::new(()),
            park_cvar: Condvar::new(),
        });

        let mut handles = Vec::with_capacity(worker_threads);
        for (worker_id, local_deque) in local_workers.into_iter().enumerate() {
            let thread_name = format!("{prefix}-{worker_id}");
            let pool_ref = Arc::clone(&inner);
            let started = thread::Builder::new()
                .name(thread_name)
                .spawn(move || worker_loop(pool_ref, worker_id, local_deque))
                .and_then(|handle| {
                    handles.push(handle);
                    #[cfg(target_os = "linux")]
                    if let Some(cpus) = &cpus {
                        pin_worker(&handles[worker_id], cpus[worker_id % cpus.len()])?;
                    }
                    Ok(())
                })
                .map_err(|err| {
                    // Shut down already-spawned threads cleanly if spawning fails mid-way.
                    inner
                        .submit_gate
                        .fetch_or(SUBMIT_SHUTDOWN_BIT, Ordering::SeqCst);
                    inner.shutdown.store(true, Ordering::SeqCst);
                    {
                        let _guard = inner
                            .park_mutex
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        inner.park_cvar.notify_all();
                    }
                    BrewError::io_error(format!("failed to start worker thread {worker_id}: {err}"))
                });

            if let Err(err) = started {
                for spawned in handles {
                    let _ = spawned.join();
                }
                return Err(err);
            }
        }

        Ok(Self {
            inner,
            handles: Mutex::new(handles),
        })
    }

    /// Share submission rights with resumable tasks without extending the pool lifetime.
    pub fn submitter(&self) -> WorkerSubmitter {
        WorkerSubmitter(Arc::downgrade(&self.inner))
    }

    /// Submits a [`RunnableTask`] to the pool according to its [`TaskPriority`].
    ///
    /// Returns [`brew_common::ErrorKind::Cancelled`] once [`Self::shutdown`] has begun.
    pub fn submit(&self, task: Arc<dyn RunnableTask>) -> Result<(), BrewError> {
        self.inner.enqueue_scheduled(
            ScheduledTask {
                task,
                concurrency_slot: None,
            },
            false,
        )
    }

    /// Submits a [`RunnableTask`] along with an active-pipeline concurrency slot that is
    /// decremented automatically when the task's [`WorkerLease`] drops.
    pub fn submit_with_slot(
        &self,
        task: Arc<dyn RunnableTask>,
        concurrency_slot: Arc<AtomicU32>,
    ) -> Result<(), BrewError> {
        self.inner.enqueue_scheduled(
            ScheduledTask {
                task,
                concurrency_slot: Some(concurrency_slot),
            },
            false,
        )
    }

    /// Convenience helper submitting a closure as a [`RunnableTask`].
    pub fn submit_fn<F>(
        &self,
        query_id: QueryId,
        priority: TaskPriority,
        func: F,
    ) -> Result<(), BrewError>
    where
        F: Fn(&WorkerLease) + Send + Sync + 'static,
    {
        self.submit(Arc::new(FnTask {
            query_id,
            priority,
            func,
        }))
    }

    /// Returns the configured OS compute thread count.
    #[inline]
    pub fn worker_count(&self) -> usize {
        self.inner.worker_threads
    }

    /// Returns the current static `Background` concurrency quota (`max(1, floor(cores * ratio))`).
    #[inline]
    pub fn background_quota(&self) -> usize {
        self.inner.bg_quota()
    }

    /// Dynamically updates the `Background` concurrency ratio (`runtime.worker.background_max_workers_ratio`).
    pub fn set_background_max_workers_ratio(&self, ratio: Ratio) -> Result<(), BrewError> {
        if ratio.get() <= 0.0 {
            return Err(BrewError::invalid_input(format!(
                "runtime.worker.background_max_workers_ratio must be in (0.0, 1.0], got {ratio}"
            )));
        }
        let new_quota = compute_background_quota(self.inner.worker_threads, ratio.get());
        self.inner.bg_quota.store(new_quota, Ordering::Release);
        if self.inner.queued_background.load(Ordering::SeqCst) > 0 {
            self.inner.wake_all_idle();
        }
        Ok(())
    }

    /// Dynamically toggles `Background` elastic core borrowing when foreground queues are empty.
    pub fn set_allow_background_elastic_borrow(&self, allow: bool) {
        self.inner
            .allow_background_elastic_borrow
            .store(allow, Ordering::Release);
        if allow && self.inner.queued_background.load(Ordering::SeqCst) > 0 {
            self.inner.wake_all_idle();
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
            MetricUnit::Count,
            MetricValue,
        };
        let metric = MetricDescriptor::new;
        let weak = Arc::downgrade(&self.inner);
        registry.register_batch(
            vec![
                metric("worker.threads", "Configured worker threads", Gauge, Count),
                metric(
                    "worker.active_leases",
                    "Workers executing a slice",
                    Gauge,
                    Count,
                ),
                metric("worker.idle", "Parked workers", Gauge, Count),
                metric(
                    "worker.active_foreground",
                    "Workers executing foreground slices",
                    Gauge,
                    Count,
                ),
                metric(
                    "worker.active_background",
                    "Workers executing background slices",
                    Gauge,
                    Count,
                ),
                metric(
                    "worker.background_quota",
                    "Background concurrency quota",
                    Gauge,
                    Count,
                ),
                metric("worker.queued", "Queued tasks", Gauge, Count)
                    .with_label("priority", "interactive"),
                metric("worker.queued", "Queued tasks", Gauge, Count)
                    .with_label("priority", "analytical"),
                metric("worker.queued", "Queued tasks", Gauge, Count)
                    .with_label("priority", "background"),
                metric("worker.submitted_total", "Submitted tasks", Counter, Count),
                metric("worker.completed_total", "Completed tasks", Counter, Count),
                metric(
                    "worker.steals_total",
                    "Successful task steals",
                    Counter,
                    Count,
                ),
                metric(
                    "worker.background_yields_total",
                    "Background yields",
                    Counter,
                    Count,
                ),
                metric("worker.panics_total", "Caught task panics", Counter, Count),
                metric("worker.shutdown", "Shutdown requested", Gauge, Count),
            ],
            move || {
                let s = weak.upgrade()?.metrics_snapshot();
                Some(vec![
                    MetricValue::Gauge(s.worker_threads as i128),
                    MetricValue::Gauge(s.active_workers as i128),
                    MetricValue::Gauge(s.idle_workers as i128),
                    MetricValue::Gauge(s.active_fg_workers as i128),
                    MetricValue::Gauge(s.active_bg_workers as i128),
                    MetricValue::Gauge(s.bg_quota as i128),
                    MetricValue::Gauge(s.queued_interactive as i128),
                    MetricValue::Gauge(s.queued_analytical as i128),
                    MetricValue::Gauge(s.queued_background as i128),
                    MetricValue::Counter(s.submitted_total),
                    MetricValue::Counter(s.completed_total),
                    MetricValue::Counter(s.steals_total),
                    MetricValue::Counter(s.bg_yields_total),
                    MetricValue::Counter(s.panics_total),
                    MetricValue::Gauge(s.is_shutdown as i128),
                ])
            },
        )
    }

    /// Captures a point-in-time metrics snapshot of the pool.
    pub fn metrics_snapshot(&self) -> WorkerPoolMetricsSnapshot {
        self.inner.metrics_snapshot()
    }

    /// Gracefully shuts down the pool:
    /// 1. Atomically rejects all subsequent submissions;
    /// 2. Waits for any in-flight `submit` calls to finish enqueuing;
    /// 3. Wakes all parked worker threads to drain accepted work;
    /// 4. Joins every OS worker thread before returning (zero leaked threads).
    ///
    /// Idempotent: subsequent calls after shutdown return immediately.
    pub fn shutdown(&self) {
        // 1. Mark shutdown bit so no new submit can start.
        self.inner
            .submit_gate
            .fetch_or(SUBMIT_SHUTDOWN_BIT, Ordering::SeqCst);

        // 2. Wait for all in-flight submit calls to complete their push.
        while (self.inner.submit_gate.load(Ordering::Acquire) & !SUBMIT_SHUTDOWN_BIT) != 0 {
            thread::yield_now();
        }

        // 3. Publish shutdown flag and wake every parked worker.
        self.inner.shutdown.store(true, Ordering::SeqCst);
        {
            let _guard = self
                .inner
                .park_mutex
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.inner.park_cvar.notify_all();
        }

        // 4. Join all OS worker threads.
        let handles: Vec<JoinHandle<()>> = {
            let mut guard = self
                .handles
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            std::mem::take(&mut *guard)
        };
        for handle in handles {
            let _ = handle.join();
        }
    }

    /// Alias for [`Self::shutdown`] matching `docs/zh/design/runtime.md` §2.4.
    pub fn shutdown_graceful(&self) {
        self.shutdown();
    }
}

impl Drop for WorkerPool {
    fn drop(&mut self) {
        self.shutdown();
    }
}

struct PolledTask {
    scheduled: ScheduledTask,
    priority: TaskPriority,
    borrowed_for_bg: bool,
}

fn worker_loop(
    mut pool: Arc<WorkerPoolInner>,
    worker_id: usize,
    local_deque: Worker<ScheduledTask>,
) {
    let local_rc = Rc::new(local_deque);
    let _local_guard = LocalWorkerGuard::install(pool.pool_id, Rc::clone(&local_rc));

    let mut local_streak: u32 = 0;
    let mut rng_state: u64 = ((worker_id as u64).wrapping_add(1))
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        ^ pool.pool_id.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    if rng_state == 0 {
        rng_state = 0xD1B5_4A32_D192_ED03;
    }

    loop {
        if let Some(polled) = poll_next_task(
            &pool,
            worker_id,
            &local_rc,
            &mut local_streak,
            &mut rng_state,
        ) {
            let mut lease = WorkerLease {
                pool: Some(pool),
                worker_id,
                priority: polled.priority,
                borrowed_for_bg: polled.borrowed_for_bg,
                pipeline_concurrency_slot: polled.scheduled.concurrency_slot,
                yield_recorded: AtomicBool::new(false),
            };

            let task = polled.scheduled.task;
            // No queue locks or active identity during fallible task access.
            let (query_id, task_id) = catch_unwind(AssertUnwindSafe(|| {
                let query = task.query_id();
                if query.is_nil() {
                    (None, None)
                } else {
                    (Some(query), task.task_id().map(TaskId))
                }
            }))
            .unwrap_or_default();
            let status = ThreadStatus {
                query_id,
                task_id,
                worker_id: Some(WorkerId(worker_id)),
            };
            let (released, panicked) = CurrentThread::scope(status, || {
                let result = catch_unwind(AssertUnwindSafe(|| task.run_slice(&lease)));
                #[cfg(test)]
                assert_eq!(CurrentThread::status(), status);
                let released = lease.release().expect("active worker lease");
                #[cfg(test)]
                assert_eq!(CurrentThread::status(), status);
                let panicked = result.is_err()
                    || catch_unwind(AssertUnwindSafe(|| task.after_slice())).is_err();
                if panicked {
                    report_task_panic(None);
                }
                (released, panicked)
            });
            pool = released;
            // Keep the scheduling reference outside the scope. Destructors
            // may themselves log or panic after the worker is unbound.
            let drop_failed = catch_unwind(AssertUnwindSafe(|| drop(task))).is_err();
            if drop_failed && !panicked {
                report_task_panic(Some(worker_id));
            }
            if panicked || drop_failed {
                pool.panics_total.fetch_add(1, Ordering::Relaxed);
            }
            pool.completed_total.fetch_add(1, Ordering::Relaxed);
            continue;
        }

        // Brief spin backoff before parking to absorb bursty Chase-Lev handoffs.
        let mut found_during_spin = false;
        for _ in 0..PARK_SPIN_ITERS {
            if pool.has_runnable_work() || pool.shutdown.load(Ordering::Acquire) {
                found_during_spin = true;
                break;
            }
            hint::spin_loop();
        }
        if found_during_spin {
            if pool.shutdown.load(Ordering::SeqCst) && !pool.has_runnable_work() {
                break;
            }
            thread::yield_now();
            continue;
        }

        // Dekker-ordered park check: zero lost wakeups, zero hot-path lock contention.
        let mut guard = pool
            .park_mutex
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        pool.idle_workers.fetch_add(1, Ordering::SeqCst);

        if pool.has_runnable_work() {
            pool.idle_workers.fetch_sub(1, Ordering::SeqCst);
            drop(guard);
            continue;
        }
        if pool.shutdown.load(Ordering::SeqCst) {
            pool.idle_workers.fetch_sub(1, Ordering::SeqCst);
            drop(guard);
            break;
        }

        guard = pool
            .park_cvar
            .wait(guard)
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        pool.idle_workers.fetch_sub(1, Ordering::SeqCst);
        drop(guard);
    }
}

// Keep record construction and fallback off the dispatch hot path.
#[cold]
#[inline(never)]
fn report_task_panic(drop_worker: Option<usize>) {
    if let Some(worker_id) = drop_worker {
        error!(event_code: "WORKER_TASK_PANIC",
            { failed_worker_id: worker_id }, "worker caught task drop panic");
    } else {
        error!(event_code: "WORKER_TASK_PANIC", "worker caught task panic");
    }
}

/// Deterministic task polling order aligned with `docs/zh/design/runtime.md` §2.2:
/// 1. Priority-preempting poll of `Interactive` global queue (and forced check every `K = 16` local pops);
/// 2. Local Chase-Lev LIFO pop (cache locality);
/// 3. Global queues in strict priority order: `Interactive` → `Analytical`;
/// 4. Pseudo-random FIFO work-stealing from peer Chase-Lev deques;
/// 5. `Background` global queue gated by `25%` quota and idle-only elastic borrowing.
fn poll_next_task(
    pool: &WorkerPoolInner,
    worker_id: usize,
    local_deque: &Worker<ScheduledTask>,
    local_streak: &mut u32,
    rng_state: &mut u64,
) -> Option<PolledTask> {
    // 1. Always prioritize waiting `Interactive` work so local analytical loops never starve interactive queries.
    if pool.queued_interactive.load(Ordering::Acquire) > 0
        && let Some(scheduled) = pool.global_interactive.pop(None)
    {
        *local_streak = 0;
        return Some(finish_fg_pickup(pool, scheduled, TaskPriority::Interactive));
    }

    // 2. Local Chase-Lev LIFO fast path (bounded by `LOCAL_POLL_STREAK_LIMIT`).
    if *local_streak < LOCAL_POLL_STREAK_LIMIT
        && let Some(scheduled) = local_deque.pop()
    {
        *local_streak += 1;
        return Some(finish_fg_pickup(pool, scheduled, TaskPriority::Analytical));
    }

    // 3. Global queues: `Interactive` then `Analytical` (batch-steal into local Chase-Lev deque).
    if let Some(scheduled) = pool.global_interactive.pop(None) {
        *local_streak = 0;
        return Some(finish_fg_pickup(pool, scheduled, TaskPriority::Interactive));
    }

    // A forced poll after 16 local pops must still take global work, but
    // refilling up to 32 slots there crowds out the next spawn burst.
    // Prefetch only when the owner has exhausted its local work.
    let refill = (*local_streak < LOCAL_POLL_STREAK_LIMIT).then_some(local_deque);
    if let Some(scheduled) = pool.global_analytical.pop(refill) {
        *local_streak = 0;
        // If we pulled multiple tasks into local_deque, wake an idle peer to steal.
        if refill.is_some() && pool.stealers[worker_id].len() > 0 {
            pool.wake_one_idle();
        }
        return Some(finish_fg_pickup(pool, scheduled, TaskPriority::Analytical));
    }

    // If we hit the local streak limit and global foreground queues were empty, drain local now.
    if let Some(scheduled) = local_deque.pop() {
        *local_streak = 0;
        return Some(finish_fg_pickup(pool, scheduled, TaskPriority::Analytical));
    }

    // 4. Steal FIFO from peer workers' Chase-Lev deques in pseudo-random victim order.
    let n = pool.stealers.len();
    if n > 1 && pool.fg_waiting_tasks.load(Ordering::Acquire) > 0 {
        let start = next_xorshift64(rng_state) as usize % n;
        for offset in 0..n {
            let victim = (start + offset) % n;
            if victim == worker_id {
                continue;
            }
            if let Some(scheduled) = steal_peer_batch_and_pop(&pool.stealers[victim], local_deque) {
                *local_streak = 0;
                pool.steals_total.fetch_add(1, Ordering::Relaxed);
                return Some(finish_fg_pickup(pool, scheduled, TaskPriority::Analytical));
            }
        }
    }

    // 5. `Background` global queue, gated by 25% quota or idle-only elastic borrowing.
    if pool.queued_background.load(Ordering::Acquire) > 0
        && let Some(borrowed) = pool.try_acquire_bg_slot()
    {
        if let Some(scheduled) = pool.global_background.pop(None) {
            *local_streak = 0;
            pool.active_workers.fetch_add(1, Ordering::AcqRel);
            pool.queued_background.fetch_sub(1, Ordering::SeqCst);
            return Some(PolledTask {
                scheduled,
                priority: TaskPriority::Background,
                borrowed_for_bg: borrowed,
            });
        }
        // Queue raced empty after acquiring slot; release slot immediately.
        pool.active_bg_workers.fetch_sub(1, Ordering::AcqRel);
    }

    None
}

/// Transitions a popped foreground task from queued to active without any zero-pressure gap.
#[inline]
fn finish_fg_pickup(
    pool: &WorkerPoolInner,
    scheduled: ScheduledTask,
    priority: TaskPriority,
) -> PolledTask {
    // Increment active counters BEFORE decrementing waiting counters so background workers
    // never observe a transient zero-foreground-pressure window during handoff.
    pool.active_fg_workers.fetch_add(1, Ordering::AcqRel);
    pool.active_workers.fetch_add(1, Ordering::AcqRel);
    match priority {
        TaskPriority::Interactive => {
            pool.queued_interactive.fetch_sub(1, Ordering::SeqCst);
        }
        TaskPriority::Analytical => {}
        TaskPriority::Background => unreachable!("foreground pickup cannot be Background"),
    }
    pool.fg_waiting_tasks.fetch_sub(1, Ordering::SeqCst);

    PolledTask {
        scheduled,
        priority,
        borrowed_for_bg: false,
    }
}

fn steal_peer_batch_and_pop(
    stealer: &Stealer<ScheduledTask>,
    local: &Worker<ScheduledTask>,
) -> Option<ScheduledTask> {
    // Match the previous LIFO batch policy: claim oldest first, run the
    // last item claimed and leave the others on the thief's local deque.
    let extra = stealer.len().saturating_sub(1) / 2;
    let mut task = stealer.steal()?;
    for _ in 0..local.spare_capacity(extra.min(MAX_STEAL_BATCH - 1)) {
        let Some(next) = stealer.steal() else { break };
        assert!(local.push(task).is_ok());
        task = next;
    }
    Some(task)
}

#[inline]
fn next_xorshift64(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;
    use std::sync::mpsc;
    use std::time::Duration;

    use super::*;

    #[cfg(target_os = "linux")]
    #[test]
    fn pinning_respects_parent_cpuset_before_first_task() {
        let allowed = allowed_cpus().unwrap();
        let mut options = brew_common::ConfigOptions::new();
        crate::RuntimeConfig::default()
            .register(&mut options)
            .unwrap();
        options
            .apply_env_vars([
                ("BREWDB_RUNTIME__WORKER__PIN_CPU_AFFINITY", "true"),
                ("BREWDB_RUNTIME__WORKER__THREADS", "2"),
            ])
            .unwrap();
        let pool =
            WorkerPool::new(options.extension::<WorkerPoolConfig>().unwrap().clone()).unwrap();
        let (tx, rx) = mpsc::channel();
        let both = Arc::new(Barrier::new(2));
        for _ in 0..2 {
            let tx = tx.clone();
            let both = both.clone();
            pool.submit_fn(QueryId::new_v7(), TaskPriority::Interactive, move |lease| {
                both.wait();
                tx.send((lease.worker_id(), allowed_cpus())).unwrap();
            })
            .unwrap();
        }
        for _ in 0..2 {
            let (id, mask) = rx.recv_timeout(Duration::from_secs(5)).unwrap();
            assert_eq!(mask.unwrap(), [allowed[id % allowed.len()]]);
        }
        pool.shutdown();
    }

    #[test]
    fn local_overflow_preserves_priority_streak_and_accounting() {
        let pool = WorkerPool::new(WorkerPoolConfig {
            threads: 1,
            ..Default::default()
        })
        .unwrap();
        let id = QueryId::new_v7();
        let count = LOCAL_CAPACITY * 3;
        let (tx, rx) = mpsc::channel();
        let order = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&order);
        pool.submit_fn(id, TaskPriority::Interactive, move |lease| {
            for index in 0..count {
                let log = Arc::clone(&log);
                lease
                    .spawn_local(Arc::new(FnTask {
                        query_id: id,
                        priority: TaskPriority::Analytical,
                        func: move |_: &WorkerLease| log.lock().unwrap().push(index),
                    }))
                    .unwrap();
            }
            let log = Arc::clone(&log);
            lease
                .spawn_local(Arc::new(FnTask {
                    query_id: id,
                    priority: TaskPriority::Interactive,
                    func: move |_: &WorkerLease| log.lock().unwrap().push(count),
                }))
                .unwrap();
            let pool = lease.pool();
            let overflow = pool.global_analytical.incoming.lock().unwrap().len();
            tx.send((overflow, pool.metrics_snapshot())).unwrap();
        })
        .unwrap();
        let (overflow, queued) = rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(overflow, count - LOCAL_CAPACITY);
        assert_eq!(queued.queued_interactive, 1);
        assert_eq!(queued.queued_analytical, count);
        pool.shutdown();
        let mut order = order.lock().unwrap();
        assert_eq!(order[0], count);
        assert_eq!(order[1], count - 1);
        let forced = 1 + LOCAL_POLL_STREAK_LIMIT as usize;
        assert_eq!(order[forced], 0);
        // The forced poll takes the oldest migrated item. Next, resume
        // LIFO execution of the newest local burst.
        assert_eq!(order[forced + 1], count - forced);
        order.sort_unstable();
        assert!(order.iter().copied().eq(0..=count));
        let snapshot = pool.metrics_snapshot();
        assert_eq!(snapshot.queued_analytical, 0);
        assert_eq!(snapshot.submitted_total, count as u64 + 2);
        assert_eq!(snapshot.completed_total, snapshot.submitted_total);
    }

    #[test]
    fn worker_reuses_pool_and_releases_slots_once_across_panics() {
        let pool = WorkerPool::new(WorkerPoolConfig {
            threads: 1,
            ..Default::default()
        })
        .unwrap();
        let slots = Arc::new(AtomicU32::new(3));
        for index in 0..3 {
            let remaining = Arc::clone(&slots);
            let task = FnTask {
                query_id: QueryId::new_v7(),
                priority: TaskPriority::Interactive,
                func: move |lease: &WorkerLease| {
                    assert_eq!(remaining.load(Ordering::Acquire), 3 - index);
                    assert_eq!(lease.pool().metrics_snapshot().active_workers, 1);
                    if index == 1 {
                        panic!("exercise lease release on panic");
                    }
                },
            };
            pool.submit_with_slot(Arc::new(task), Arc::clone(&slots))
                .unwrap();
        }
        pool.shutdown();
        let snapshot = pool.metrics_snapshot();
        assert_eq!(snapshot.panics_total, 1);
        assert_eq!(snapshot.completed_total, 3);
        assert_eq!(snapshot.active_workers, 0);
        assert_eq!(snapshot.queued_interactive, 0);
        assert_eq!(slots.load(Ordering::Acquire), 0);
    }

    #[test]
    fn shutdown_racing_local_spawns_drains_exactly_the_accepted_tasks() {
        const WORKERS: usize = 4;
        const PREFIX: usize = LOCAL_CAPACITY * 2;
        for _ in 0..12 {
            let pool = WorkerPool::new(WorkerPoolConfig {
                threads: WORKERS,
                ..Default::default()
            })
            .unwrap();
            let gate = Arc::new(Barrier::new(WORKERS + 1));
            let (accepted_tx, accepted_rx) = mpsc::channel();
            let (ran_tx, ran_rx) = mpsc::channel();
            let id = QueryId::new_v7();
            for parent in 0..WORKERS {
                let gate = Arc::clone(&gate);
                let accepted = accepted_tx.clone();
                let ran = ran_tx.clone();
                pool.submit_fn(id, TaskPriority::Interactive, move |lease| {
                    for child in 0..2 * PREFIX {
                        if child == PREFIX {
                            // All workers have overflowed before shutdown can start.
                            gate.wait();
                        }
                        let ran = ran.clone();
                        let task = FnTask {
                            query_id: id,
                            priority: TaskPriority::Analytical,
                            func: move |_: &WorkerLease| ran.send((parent, child)).unwrap(),
                        };
                        if let Err(err) = lease.spawn_local(Arc::new(task)) {
                            assert_eq!(err.kind(), brew_common::ErrorKind::Cancelled);
                            break;
                        }
                        accepted.send((parent, child)).unwrap();
                    }
                })
                .unwrap();
            }
            gate.wait();
            pool.shutdown();
            let mut accepted: Vec<_> = accepted_rx.try_iter().collect();
            let mut ran: Vec<_> = ran_rx.try_iter().collect();
            accepted.sort_unstable();
            ran.sort_unstable();
            assert!(accepted.len() >= WORKERS * PREFIX);
            assert_eq!(ran, accepted);
            let snapshot = pool.metrics_snapshot();
            assert_eq!(snapshot.panics_total, 0);
            assert_eq!(snapshot.submitted_total, (WORKERS + ran.len()) as u64);
            assert_eq!(snapshot.completed_total, snapshot.submitted_total);
            assert_eq!(snapshot.queued_analytical, 0);
            assert_eq!(snapshot.active_workers, 0);
        }
    }

    #[test]
    fn overflow_visible_before_parent_returns() {
        let pool = WorkerPool::new(WorkerPoolConfig {
            threads: 2,
            ..Default::default()
        })
        .unwrap();
        let id = QueryId::new_v7();
        let (entered, parked) = mpsc::channel();
        let (unpark, blocker) = mpsc::channel();
        let blocker = Mutex::new(blocker);
        pool.submit_fn(id, TaskPriority::Interactive, move |_| {
            entered.send(()).unwrap();
            blocker
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
        })
        .unwrap();
        parked.recv_timeout(Duration::from_secs(5)).unwrap();
        let (submitted, ready) = mpsc::channel();
        let (finish, stop) = mpsc::channel();
        let stop = Mutex::new(stop);
        let (tx, rx) = mpsc::channel();
        pool.submit_fn(id, TaskPriority::Analytical, move |lease| {
            for index in 0..=LOCAL_CAPACITY {
                let tx = tx.clone();
                lease
                    .spawn_local(Arc::new(FnTask {
                        query_id: id,
                        priority: TaskPriority::Analytical,
                        func: move |_: &WorkerLease| tx.send(index).unwrap(),
                    }))
                    .unwrap();
            }
            let queued = lease
                .pool()
                .global_analytical
                .incoming
                .lock()
                .unwrap()
                .len();
            submitted.send(queued).unwrap();
            stop.lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
        })
        .unwrap();
        assert_eq!(
            ready.recv_timeout(Duration::from_secs(5)).unwrap(),
            OVERFLOW_BATCH
        );
        unpark.send(()).unwrap();
        // The peer must find the oldest global task while the owner is
        // blocked. The owner's next poll must not be needed for visibility.
        assert_eq!(rx.recv_timeout(Duration::from_secs(5)).unwrap(), 0);
        finish.send(()).unwrap();
        pool.shutdown();
        let mut rest: Vec<_> = rx.try_iter().collect();
        rest.sort_unstable();
        assert!(rest.into_iter().eq(1..=LOCAL_CAPACITY));
        assert_eq!(pool.metrics_snapshot().panics_total, 0);
    }
}
