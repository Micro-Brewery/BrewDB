# BrewDB Runtime, Memory, Block Cache, I/O, and Pipeline Execution Skeleton Detailed Design

[中文](../../zh/design/runtime.md) · English

This is the second subsystem detailed design document for the BrewDB standalone rewrite. It translates the [Product Positioning and Design Goals (L0)](../arch/goal.md), Section 5 of [System Architecture (L1)](../arch/architecture.md), and [Cargo Workspace, Crate Topology, and Foundational Contracts](workspace.md) into an implementation-ready engineering design for the two Layer 0 foundation crates `brew-runtime` and `brew-pipeline`. It covers thread and worker-pool scheduling, the lost-wakeup-free Pipeline execution skeleton, hierarchical memory accounting and cross-query reclamation, the S3-FIFO scan-resistant block cache, `FileSystem` and the Linux `io_uring` + default `O_DIRECT` asynchronous I/O engine, default parameters and observability metrics, and module-level acceptance tests.

## 1. Module Boundaries and Overall Collaboration Architecture

### 1.1 Crate Responsibilities and Dependency Guardrails

Following the Layer 0 topology rules defined in [workspace.md](workspace.md), the single-node shared resource foundation and the Morsel-driven execution skeleton are strictly separated into two independent library crates, preserving unidirectional/mutual decoupling from the columnar memory format `brew-vector` through `brew-common`:

| Crate | Layer | Direct Internal Dependencies | Core Responsibility Boundary | Prohibited Boundary Crossings |
| --- | --- | --- | --- | --- |
| `brew-common` | Layer 0 | None | Pure `std` zero-external-dependency foundation: cross-layer stable identifiers (`DatabaseId`, `QueryId`, etc.), `BrewError`/`ErrorKind`, and modular dotted configuration framework | Contains no thread pools, memory allocators, cache eviction policies, subsystem watermark thresholds, or I/O implementations |
| `brew-filesystem` | Layer 0 | `brew-common` | Paths and URIs, handles, capabilities, conditional writes and local direct I/O fallback. | No dependency on Runtime |
| `brew-runtime` | Layer 0 | `brew-common`, `brew-filesystem` | Single-node shared resource and scheduling foundation: `WorkerPool`, `MemoryManager` (incl. `MemoryManagerConfig`), `BufferManager` (S3-FIFO, `BlockId`, and `CachedBlockPin` exposing only `as_bytes()`), I/O routing (`OpenPurpose`/`CachePolicy`), `IoManager` (`IoBackend`), and shared `Metrics` interfaces | No dependencies on Vector, SQL, Cellar or concrete network protocols. |
| `brew-pipeline` | Layer 0 | `brew-common`, `brew-vector`, `brew-runtime` | Pure Morsel-driven dataflow execution skeleton: `Source`/`Operator`/`Sink`, `Pipeline`/`MetaPipeline`/`PipelineBuilder`/`PipelineSchedule`, `Event`-driven dependency advancement, and `PipelineTask`/`PipelineExecutor` (suspension, lost-wakeup-free resumption, cancellation, and early state reclamation) | Must never depend on SQL parsing, Catalog, Planner, `brew-exec`, or `brew-cellar` |

This split enforces two critical architectural boundaries:

1. **Mutual independence between `brew-runtime` and `brew-vector`.** `brew-runtime`'s `BufferManager` returns value type `CachedBlockPin` (`Send + Sync + 'static`, exposing only read-only `as_bytes(&self) -> &[u8]`, `AsRef<[u8]>`, and automatic unpinning on `Drop`, with zero dependency on `brew-vector`); `brew-vector` owns `BufferPin` directly, and common downstream crates `brew-vortex` / `brew-cellar` zero-copy bridge `CachedBlockPin` into `Buffer::Pinned`, preventing client and protocol crates from pulling in the single-node Runtime.
2. **`brew-pipeline` lives in Layer 0 and is reused by both `brew-cellar` and `brew-exec`.** Both `brew-cellar`'s background Data Compaction (including manual Rewrite) and `brew-exec`'s SQL queries, primary-key point lookups, DML, and batch writes program against the exact same `brew-pipeline` execution skeleton—sharing Morsel scheduling, lost-wakeup-free suspension, cancellation, memory accounting, and profiling while permanently eliminating any `brew-cellar ↔ brew-exec` cycle.

### 1.2 Overall Collaboration Diagram

The diagram below depicts control flow (thin arrows) and data/I/O flow (thick arrows) across the server network pool, the Pipeline execution skeleton, and the internal subsystems of `brew-runtime`:

```text
+-----------------------------------------------------------------------------+
| brew-server (lightweight Tokio net pool: TCP / TLS / framing / backpressure)|
+--------------------------------------+--------------------------------------+
                                       | bounded request & batch channels (budgeted)
                                       v
+-----------------------------------------------------------------------------+
| brew-engine / brew-exec (SQL query & write) | brew-cellar (Data Compaction) |
+--------------------------------------+------+-------------------------------+
                                       | builds PipelineSchedule / Event / Task
                                       v
+-----------------------------------------------------------------------------+
| brew-pipeline (Layer 0 · pure Morsel-driven execution skeleton)             |
|   Source / Operator / Sink  |  MetaPipeline / Event  |  PipelineTask/Exec   |
|   (LocalState keeps suspend progress · GlobalState early free · 7-state SM) |
+---------+-----------------------+-----------------------+-------------------+
          | submit ready Tasks &  | reserve/transfer/     | zero-copy CachedBlockPin
          | return WorkerLease    | Spill callbacks       | & block/private/Spill I/O
          v                       v                       v
+-----------------------------------------------------------------------------+
| brew-runtime (Layer 0 · brew-common + brew-filesystem)                     |
|                                                                             |
|  +-----------------------+   +-----------------------+   +---------------+  |
|  | WorkerPool            |   | MemoryManager         |   | Metrics &     |  |
|  | - fixed sync OS pool  |   | - Engine root tracker |   | Profiler Hook |  |
|  | - 3-tier priorities   |   | - Pool/Query nodes    |   | (shared with  |  |
|  | - per-core Chase-Lev  |   | - Thread-Local Slab   |   |  system &     |  |
|  | - 25% bg cap & yield  |   | - 4 tiers + 8% reserve|   |  EXPLAIN)     |  |
|  +-----------------------+   +-----------+-----------+   +---------------+  |
|                                          | unified managed budget & reclaim |
|  +---------------------------------------+-------------------------------+  |
|  | BufferManager (sharded S3-FIFO)       | IoManager (dual admission)    |  |
|  | - 64–256 concurrent shards            | - requires IoBuffer + Permit  |  |
|  | - BlockId=(Db,File,Ver,Idx)           | - 4 KiB aligned page pool     |  |
|  | - Small(10%)/Main(90%)/Ghost          | - dynamic readahead shrink    |  |
|  | - per-QueryId dedup Pin cap           | - 15% reserved commit slots   |  |
|  | - miss ==========> load via IoManager | - private write/Spill/ext dir |  |
|  +---------------------------------------+---------------+---------------+  |
|                                                          |                  |
|                                                          v                  |
|  +-----------------------------------------------------------------------+  |
|  | IoManager -> brew-filesystem (capabilities and bound handles)          |  |
|  +-----------------------------------+-----------------------------------+  |
|                                      | pluggable IoBackend                  |
|             +------------------------+------------------------+             |
|             v                                                 v             |
|  +-----------------------------------+   +-------------------------------+  |
|  | IoUringBackend (Linux default)    |   | PosixPoolBackend (fallback)   |  |
|  | - io_uring async batch submit/reap|   | - pread / pwrite / fdatasync  |  |
|  | - default O_DIRECT (aligned I/O)  |   | - dedicated small I/O pool    |  |
|  | - fixed buf/FD opt · tmpfs degrade|   | - macOS / non-Linux / no uring|  |
|  +-----------------------------------+   +-------------------------------+  |
+-----------------------------------------------------------------------------+
```

## 2. Threading Model and `WorkerPool` Scheduling (`brew-runtime`)

See the [CurrentThread design](current-thread.md) for slice attribution in process logs.

### 2.1 Complete Decoupling of Compute from Network and Disk

BrewDB separates the standalone service into three isolated execution domains so jitter in one domain never cascades into another:

1. **Network domain (independent lightweight Tokio runtime in `brew-server`):** Dedicated exclusively to TCP listeners, TLS handshakes and encryption, BrewTap / PG Wire / Ops HTTP framing, connection timeouts, cancel forwarding, and flow-control backpressure. It runs on a small number of async reactor threads (e.g., 2–4 threads) and never runs SQL planning, vectorized kernels, or blocking disk I/O. Communication with `brew-engine` passes through **bounded channels** for requests and columnar batch streams (buffered bytes count toward the global memory budget), ensuring long analytical operators never stall network reactors or cancel frames.
2. **Compute domain (dedicated synchronous OS thread pool in `brew-runtime::WorkerPool`):** Maintains a fixed number of dedicated synchronous OS threads (default `runtime.worker.threads` uses available parallelism with optional affinity pinning on Linux). Worker hot paths execute 100% synchronously with zero `async`/`Future` state-machine polling or heap-boxed future switching overhead.
3. **I/O domain (`brew-runtime::IoManager`):** Uses `io_uring` asynchronous batch submission and completion harvesting on Linux (via a lightweight completion harvester or event loop), or a small dedicated `PosixPoolBackend` thread pool executing `pread`/`pwrite`/`fdatasync` on fallback platforms. Slow disk operations suspend the `PipelineTask` and immediately release the compute core; compute workers never block in place on disk I/O.

### 2.2 Three-Tier Priorities and Per-Core Work-Stealing

`WorkerPool` schedules all compute tasks under a strict three-tier priority model balancing low-tail-latency interactive lookups, high-throughput analytical scans, and background physical maintenance:

| Priority | Enum Variant | Typical Workloads | Scheduling and Preemption Policy |
| --- | --- | --- | --- |
| High | `TaskPriority::Interactive` | Primary-key point lookups, short interactive queries, explicit transaction commit finalization, critical Ledger metadata reads | Highest dequeue priority; enqueue sets the foreground-pressure signal and wakes idle cores, suppressing background core borrowing |
| Medium | `TaskPriority::Analytical` | Large columnar scans, multi-table Hash Joins, high-cardinality grouped aggregations, global Sort/Window, and long reports | Prioritized over `Background`; scales across cores when `Interactive` is empty, bounded by per-Pipeline active parallelism caps |
| Low | `TaskPriority::Background` | Cellar Data/Index Compaction, TTL expiry cleanup, 3-part GC, Head Log batch sealing & checkpoint, and System Log Writer | Concurrency capped by `runtime.worker.background_max_workers_ratio` (25%) under foreground contention; elastically borrows idle cores and yields promptly at Morsel/Chunk boundaries when foreground work arrives |

The scheduling queues combine **per-core local Chase-Lev Work-Stealing Deques** with **priority-partitioned Global Injection Queues**:

- **Lock-free local fast path:** Each worker thread `i` owns a `LocalDeque[i]` (single-producer, multi-consumer Chase-Lev deque). Follow-up work produced by the same Pipeline pushes locally and pops LIFO to maximize L1/L2 cache locality.
  - The private [`crate::deque`](../../../crates/brew-runtime/src/deque.rs) module contains the generic deque and its concurrency tests. [`WorkerPool`](../../../crates/brew-runtime/src/worker_pool.rs) chooses 256 slots per worker and manages scheduling, global queues and overflow. On a full ring it tries to transfer the oldest 32 tasks to the global Analytical queue under one lock and keep the new task local. If it cannot claim the batch, it submits the new task globally.
- **Priority-partitioned global injection queues:** Cross-thread submissions (new requests from the network pool, I/O completion wakeups, downstream Pipelines unlocked by an `Event`) push into `GlobalQueues[Interactive | Analytical | Background]`.
- **Deterministic task polling order (`poll_next_task`):**
  1. If the `Interactive` global queue is non-empty (or every `K = 16` consecutive local slices as a fairness check), pop from `Interactive` first so analytical local loops never starve interactive requests;
  2. Pop from the local `LocalDeque[i]` (LIFO);
  3. Poll global queues in strict order: `Interactive` → `Analytical` → `Background` (checking the background core quota or elastic borrowing condition before taking `Background`);
  4. Steal FIFO from peer `LocalDeque[j]` tails in randomized victim order (stealing older, coarser-grained tasks to amortize steal overhead);
  5. If all queues are empty, perform brief spin backoff (e.g., 32 `spin_loop` iterations) before parking on `futex`/`Condvar` until woken on enqueue.

### 2.3 Background Core Quota, Elastic Borrowing, and Fast Yielding

Background maintenance shares the same `WorkerPool` as foreground queries and enforces **full idle utilization with jitter-free foreground yield** via two atomic counters:

- **Static quota:** `bg_quota = max(1, floor(runtime.worker.threads * runtime.worker.background_max_workers_ratio))` (default `25%` of workers, minimum 1 core so Compaction/GC never completely starves).
- **Elastic borrowing:** When `fg_pending == 0` and idle foreground cores exist, background tasks may acquire `LeaseKind::BackgroundBorrowed` beyond `bg_quota` to accelerate Compaction and Checkpointing during quiet windows.
- **Fast yield at Morsel/Chunk boundaries:**
  - `WorkerPool` tracks `fg_waiting_tasks: AtomicUsize` (pending `Interactive` + `Analytical` tasks) and `active_bg_workers: AtomicUsize`;
  - Enqueuing any higher-priority task increments `fg_waiting_tasks`;
  - Background `PipelineTask`s call `lease.should_yield()` after every `Chunk` (default `8192` rows, aligned with `brew-vector`'s `VECTOR_SIZE = 8192`) or before claiming the next Morsel: if `fg_waiting_tasks > 0` and `active_bg_workers > bg_quota` (or on a `BackgroundBorrowed` lease with `Interactive` work waiting), the background task preserves its `LocalState`, re-enqueues itself into `Background`, and drops its `WorkerLease` immediately.

### 2.4 `WorkerLease` Mechanism and Core Rust Interface Outline

Runtime owns `current_thread` and the [process logger](../../../crates/brew-runtime/src/logging/mod.rs). In M0.3f only `worker_loop` binds [CurrentThread](current-thread.md), after a successful claim and lease creation. Each slice reads its query and optional task number at most once and uses the executing worker index. This covers steals and resumption. The scheduler keeps its task `Arc` on the stack. `CURRENT_WORKER` only routes local queues. PipelineTask reuses its number and upgrades its existing weak reference for resubmission.

The scope covers `run_slice`, lease return, `after_slice` on normal return and any caught callback panic report. It restores the previous identity before task drop and the next poll. [Process logging](workspace.md#46-process-logging) copies values only after filtering. Memory ownership continues to follow reservation tokens.

Each `Pipeline` borrows worker threads within its active parallelism cap (`max_active_tasks`) using an RAII `WorkerLease` for a single `PipelineTask` execution slice (bounded by a fixed pull or drain count). Explicit lease release with a `Drop` fallback guarantees that normal completion, `Blocked` suspension, cancellation, and panic unwinding all deterministically return the lease, active-parallelism slot, and background core counter:

```rust
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use brew_common::{BrewError, QueryId};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum TaskPriority {
    Interactive = 0,
    Analytical = 1,
    Background = 2,
}

#[derive(Debug, Clone)]
pub struct WorkerPoolConfig {
    pub threads: usize,                       // Default from available parallelism
    pub pin_cpu_affinity: bool,                // Default: false (optional affinity pinning)
    pub background_max_workers_ratio: Ratio,  // Default: 0.25
    pub allow_background_elastic_borrow: bool, // Default: true
}

pub trait RunnableTask: Send + Sync + 'static {
    fn query_id(&self) -> QueryId;
    fn task_id(&self) -> Option<usize> { None }
    fn priority(&self) -> TaskPriority;
    /// Executes one slice while holding WorkerLease; caller drops Lease upon return.
    fn run_slice(&self, lease: &WorkerLease);
    fn after_slice(&self) {}
}

pub struct WorkerLease {
    pool: Option<Arc<WorkerPoolInner>>,
    worker_id: usize,
    priority: TaskPriority,
    borrowed_for_bg: bool,
    pipeline_concurrency_slot: Option<Arc<AtomicU32>>,
    yield_recorded: AtomicBool,
}

impl WorkerLease {
    pub fn worker_id(&self) -> usize { self.worker_id }
    /// Poll at Morsel or Chunk boundaries to yield borrowed cores to foreground work.
    pub fn should_yield(&self) -> bool;
    fn release(&mut self) -> Option<Arc<WorkerPoolInner>>;
}

impl Drop for WorkerLease {
    fn drop(&mut self) {
        self.release();
    }
}

pub struct WorkerPool {
    inner: Arc<WorkerPoolInner>,
}

impl WorkerPool {
    pub fn new(cfg: WorkerPoolConfig) -> Result<Self, BrewError>;
    pub fn submit(&self, task: Arc<dyn RunnableTask>) -> Result<(), BrewError>;
    pub fn submitter(&self) -> WorkerSubmitter;
    pub fn worker_count(&self) -> usize;
    pub fn shutdown_graceful(&self);
}
```

## 3. `brew-pipeline` Execution Skeleton and Lost-Wakeup-Free State Machine

### 3.1 Core Traits and Execution Graph Abstractions

`brew-pipeline` exposes a minimal, orthogonal set of operator and execution-graph contracts to upper layers (`brew-exec` and `brew-cellar`), completely hiding worker-pool scheduling and asynchronous I/O concurrency races:

```rust
use std::any::Any;
use std::sync::Arc;
use brew_common::{BrewError, QueryId};
use brew_vector::Chunk;

/// Blocking cause categories (matching the three L1 Section 5 blocking scenarios)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitCause {
    SlowIo(IoToken),
    ExternalInput,
    OutputBackpressure,
}

pub struct WaitToken {
    pub cause: WaitCause,
    pub waker_slot: Arc<TaskWaker>,
}

pub enum SourceResult {
    HaveMore(Chunk),
    Finished,
    Blocked(WaitToken),
}

pub enum OperatorResult {
    NeedMoreInput,          // Input Chunk fully consumed; pull next batch
    HaveMoreOutput,         // Output Chunk produced; current input still has pending rows
    Finished,               // Operator terminated early (e.g., Limit reached)
    Blocked(WaitToken),
}

pub enum SinkResult {
    NeedMoreInput,
    Finished,
    Blocked(WaitToken),
}

pub enum FinalizeResult {
    Finished,
    Blocked(WaitToken),
}

pub trait Source: Send + Sync {
    fn name(&self) -> &'static str;
    fn init_global(&self, ctx: &ExecutionContext) -> Result<Arc<dyn Any + Send + Sync>, BrewError>;
    fn init_local(&self, ctx: &ExecutionContext, global: &dyn Any) -> Result<Box<dyn Any + Send>, BrewError>;
    fn next_chunk(
        &self,
        ctx: &TaskContext,
        global: &dyn Any,
        local: &mut dyn Any,
    ) -> Result<SourceResult, BrewError>;
}

pub trait Operator: Send + Sync {
    fn name(&self) -> &'static str;
    fn init_global(&self, ctx: &ExecutionContext) -> Result<Arc<dyn Any + Send + Sync>, BrewError>;
    fn init_local(&self, ctx: &ExecutionContext, global: &dyn Any) -> Result<Box<dyn Any + Send>, BrewError>;
    fn execute(
        &self,
        ctx: &TaskContext,
        global: &dyn Any,
        local: &mut dyn Any,
        input: &Chunk,
        output: &mut Chunk,
    ) -> Result<OperatorResult, BrewError>;
}

pub trait Sink: Send + Sync {
    fn name(&self) -> &'static str;
    fn init_global(&self, ctx: &ExecutionContext) -> Result<Arc<dyn Any + Send + Sync>, BrewError>;
    fn init_local(&self, ctx: &ExecutionContext, global: &dyn Any) -> Result<Box<dyn Any + Send>, BrewError>;
    fn sink(
        &self,
        ctx: &TaskContext,
        global: &dyn Any,
        local: &mut dyn Any,
        input: &Chunk,
    ) -> Result<SinkResult, BrewError>;
    fn combine(
        &self,
        ctx: &TaskContext,
        global: &dyn Any,
        local: Box<dyn Any + Send>,
    ) -> Result<(), BrewError>;
    fn finalize(
        &self,
        ctx: &ExecutionContext,
        global: Arc<dyn Any + Send + Sync>,
    ) -> Result<FinalizeResult, BrewError>;
}
```

Core execution-graph abstractions and lifetime rules:

- **`Pipeline`:** A linear chain consisting of one `Source`, an ordered `Vec<Arc<dyn Operator>>`, and one `Sink`. A Pipeline spawns parallel `PipelineTask`s (bounded by its active parallelism cap) that claim independent Morsels from `Source` (default `scan_morsel_rows = 65536` rows, streamed internally in `vector_chunk_size = 8192`-row Chunks aligned with `brew-vector`'s `VECTOR_SIZE = 8192` to amortize batch dispatch overhead while fitting L2 cache).
- **`MetaPipeline`:** Groups Pipelines that share the same `Sink` and `GlobalState` into one logical stage (for example, `UNION ALL` branches feeding the same aggregation or join-build Sink).
- **`PipelineBuilder` & `PipelineSchedule`:** Physical operators declare Pipeline composition and upstream dependencies solely through a restricted `PipelineBuilder` without direct worker-pool access; the output `PipelineSchedule` is an immutable DAG of execution stages.
- **`Event`-driven dependency advancement:** Each stage is represented as an `Event` (`PipelineEvent`, `FinalizeEvent`, `CompleteEvent`) carrying atomic counters `pending_dependencies: AtomicU32` and `pending_pipelines: AtomicU32`:
  - As each `Pipeline` in a `MetaPipeline` completes all Tasks and finishes `Sink::combine`, it executes `pending_pipelines.fetch_sub(1, AcqRel)`;
  - The unique thread observing the transition to `0` triggers the stage's `FinalizeEvent` (e.g., Hash Join Build Finalize constructs and publishes compact Runtime Filters, or Sort Finalize seals local run metadata);
  - Upon completion, `FinalizeEvent` decrements `pending_dependencies` on all downstream dependent `Event`s, submitting Probe/Merge `PipelineTask`s to `WorkerPool` once their dependency counts reach `0`—naturally guaranteeing build completion before probing begins.
- **Early reclamation of `LocalState` and `GlobalState`:**
  - Each task owns one `LocalState` (`Box<dyn Any + Send>`) for its source, each intermediate operator position and its sink. Private data such as a row cursor moves with the task. During suspension, the `PipelineExecutor` separately retains pending input chunks. On success, `Sink::combine` takes ownership of the sink's local state. The other local states drop with the task.
  - Within one execution, tasks in a branch share the source state and the state for each intermediate operator position. All branches of a stage share one sink state. For intermediate operators, DuckDB's `OperatorState` corresponds to `LocalState` and its `GlobalOperatorState` corresponds to `GlobalState`. BrewDB uses these two aliases for all three roles. Each implementation chooses its concrete types in `init_local` and `init_global`.
  - `GlobalState` is managed via `Arc<dyn Any + Send + Sync>`. Upstream `MetaPipeline`s, `FinalizeEvent`, downstream consumer Pipelines, and any **in-flight I/O callback** accessing the state each hold an `Arc`. As soon as the last user (including in-flight I/O) drops its `Arc`, `GlobalState` and its hash tables, materialization buffers, and memory reservations are reclaimed immediately without waiting for the entire query to finish.

#### M0.3c execution contract

`PipelineBuilder::add_stage` binds each branch to the stage sink and accepts only distinct earlier stage IDs. `PipelineSchedule::execute` creates fresh counters and state, with at most `min(max_active_tasks, worker_count)` tasks per branch. Sources distribute morsels. The executor retains the input of each operator with pending output and drains the deepest input first. `NeedMoreInput` and `Finished` can carry a final nonempty output. A blocked call must leave its input unconsumed. The sink combines once per successful task. Only the last branch schedules finalize, and only a finished finalize releases dependent stages.

`PipelineSchedule::execute_with_config` reads `PipelineConfig` once from `QueryConfig` before submission. The execution retains `pipeline.chunks_per_slice` across suspension, migration and resumption. `execute` uses the default of 8. Each slice resets two independent counters. Every source `HaveMore` counts as a pull, including empty batches. A sink `NeedMoreInput` or empty operator output counts as a drain. Reaching either bound yields, so the eighth pull can yield before sink delivery. Foreground pressure can still make background work yield earlier. The fixed budget uses no timer or adaptive policy. Vector batch size and scan morsel rows remain independent and have no registered Runtime keys.

`WorkerSubmitter` holds a weak reference to the pool. The engine owns the pool and I/O manager through completion. `RunnableTask::after_slice` publishes a suspension or continuation after lease release. `prepare_suspend` creates a one-shot waker per wait, including waits during finalize. Return the same token in `Blocked` even for inline notification. An old waker cannot affect the next wait.

`submit_io` registers the guard before submission. Move it into the completion callback, publish the result, then drop the guard or call `fail`. For cancellable reads, supply the manager and use `IoManager::try_submit_read_async` to fail immediately on admission pressure. For independent operations that must finish, use `track_io` and retain each shared resource in every callback that uses it. `Execution::wait` runs outside the worker pool and returns only when both the task registry and the I/O registry are empty. Dropping the execution requests cancellation.

### 3.2 Lost-Wakeup-Free Atomic State Machine (Core Concurrency Invariant)

A `PipelineTask`'s lifecycle spans **4 core logical phases**—`Idle/Ready`, `Running`, `Suspension & Race Transition (Suspending / Suspended / WokenWhileSuspending)`, and `Done`—encoded precisely as **7 atomic `TaskState` discriminants (`AtomicU8`)**, paired with an independent `CancelToken` (`Arc<AtomicBool>` + cancel reason) and an in-flight I/O counter `inflight_io: AtomicU32` to form a lock-free, provably lost-wakeup-free control block:

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum TaskState {
    Idle = 0,                 // Newly created, not yet scheduled
    Ready = 1,                // Enqueued and waiting for a worker thread
    Running = 2,              // Actively executing on a worker holding WorkerLease
    Suspending = 3,           // Preparing to suspend while registering async wait, still on worker
    Suspended = 4,            // Fully suspended with WorkerLease returned, awaiting unique waker
    WokenWhileSuspending = 5, // Completion callback raced ahead while task was in Suspending
    Done = 6,                 // Terminal state (completed, errored, or cancelled); never re-enqueued
}

pub struct TaskControlBlock {
    pub state: AtomicU8,
    pub cancel: Arc<CancelToken>,
    pub inflight_io: AtomicU32, // Count of all in-flight async I/Os (including cancelled ones still in kernel)
}
```

#### State Transition Diagram

```text
                    submit()
  [Idle] -----------------------------> [Ready] <-----------------------------------+
                                          |                                         |
                                    worker pop                                      |
                                          v                                         |
                                      [Running] <---+                               |
                                      /   |   \     | (continue slice / self-resume)|
               complete/error/cancel /    |    \    |                               |
                                    v     |     \   |                               |
                                 [Done]   |      +--+                               |
                                    ^     | prepare_suspend()                       |
                                    |     v                                         |
                                    | [Suspending] --- early wake() ------> [WokenWhileSuspending]
                                    |     |                                         |
                                    |     | commit_suspend()                        | worker detects early wake
                                    |     v                                         | -> submit() or continue
                                    | [Suspended] -------- normal wake() -----------+
                                    |     |
                                    +-----+ (converges directly to Done on cancel())
```

#### Complete State Transition Table and Memory Orderings

| Current State | Triggering Event | Acting Thread | Atomic Operation & Ordering | Next State | Action and Invariant |
| --- | --- | --- | --- | --- | --- |
| `Idle` | `schedule()` | Scheduler | CAS `Idle -> Ready` (`AcqRel`) | `Ready` | Submits Task to `WorkerPool` |
| `Ready` | `begin_slice()` | Worker | CAS `Ready -> Running` (`AcqRel`) | `Running` | Immediately checks `CancelToken`; if cancelled, runs cleanup and transitions to `Done` |
| `Running` | Slice yield / bg yield | Worker | CAS `Running -> Ready` (`AcqRel`) | `Ready` | Preserves `LocalState`, releases `WorkerLease` first, then re-enqueues to `WorkerPool` |
| `Running` | Complete / error / cancel | Worker | `store(Done, Release)` | `Done` | Triggers cleanup (reclaims immediately if `inflight_io == 0`; otherwise deferred to last I/O completion) |
| `Running` | Before issuing blocking op (`enter_suspending`) | Worker | CAS `Running -> Suspending` (`AcqRel`) | `Suspending` | **Must execute before exposing `TaskWaker` to `IoManager`/channel**, fencing the race window |
| `Suspending` | Async callback races `wake()` | I/O or channel thread | CAS `Suspending -> WokenWhileSuspending` (`AcqRel`) | `WokenWhileSuspending` | **Callback does NOT enqueue**; worker still owns execution and takes over resumption, preventing double wakeup |
| `Suspending` | After `Blocked`, commit suspension (`commit_suspend`) | Worker | CAS `Suspending -> Suspended` (`AcqRel`) | `Suspended` | The lease has already been returned before this CAS |
| `WokenWhileSuspending` | Worker's `commit_suspend` fails | Worker | CAS `WokenWhileSuspending -> Ready` (`AcqRel`) | `Ready` | Transitions to `Done` if `CancelToken` is set; otherwise enqueues exactly once after lease release |
| `Suspended` | Normal async callback `wake()` | I/O or channel thread | CAS `Suspended -> Ready` (`AcqRel`) | `Ready` | If `CancelToken` is set, transitions `Suspended -> Done` and triggers cleanup (**never re-enqueues**); otherwise enqueues into `WorkerPool` exactly once |
| `Ready`/`Running`/`WokenWhileSuspending`/`Done` | Duplicate or late `wake()` | Any callback thread | Failed CAS observes state (`Acquire`) | Unchanged | Safe no-op (if `Done` and triggered by I/O completion, executes only `inflight_io.fetch_sub(1, AcqRel)`) |

#### Proof of Correctness Under Same-Nanosecond Concurrency (No Lost Wakeup, No Double Wakeup, No Duplicate Consumption)

Suppose worker thread `W` issues an asynchronous I/O in `Source::next_chunk` or `Operator::execute` and returns `Blocked(WaitToken)` while I/O completion thread `C` invokes `wake()` in the exact same nanosecond:

1. **Ordering precondition:** Before registering `TaskWaker` with `IoManager` (or an external input/output channel), `W` must complete CAS `Running -> Suspending` (`AcqRel`) and, for I/O, execute `inflight_io.fetch_add(1, AcqRel)`.
2. **Single-variable total-order linearization point:** Both `W`'s `commit_suspend` (CAS `Suspending -> Suspended`) and `C`'s `wake` (CAS `Suspending -> WokenWhileSuspending` or `Suspended -> Ready`) operate as atomic RMWs on the exact same `TaskControlBlock::state`, establishing a strict hardware-enforced total order:
   - **Case 1 (`W` linearizes before `C`):** `W` returns `WorkerLease` and sets `state` to `Suspended`; `C`'s subsequent CAS observes `Suspended`, transitions it uniquely to `Ready`, and submits the Task to `WorkerPool` **exactly once**.
   - **Case 2 (`C` linearizes before `W`):** `C` sets `state` to `WokenWhileSuspending` and returns without enqueuing; `W`'s subsequent `commit_suspend` CAS must fail and observe `WokenWhileSuspending`, whereupon `W` transitions the state to `Ready` (or `Running`) and submits **exactly once**.
3. **Resulting invariants:**
   - **Zero lost wakeups:** `C`'s completion either causes `C` itself to enqueue via `Suspended -> Ready` or is recorded in `WokenWhileSuspending` for `W` to observe and act upon; both threads can never exit without scheduling resumption.
   - **Zero double wakeups:** At any instant at most one thread can transition the task to `Ready` or hold `Running`, so the same `PipelineTask` never runs concurrently on two workers.
   - **Zero duplicate batch consumption:** Because `PipelineTask` exclusively owns `LocalState` on a single thread, intra-batch cursors and input Chunks remain frozen across suspension and resume exactly once; any duplicate or late `wake()` is filtered out by the state machine.

### 3.3 Cooperative Cancellation and Safe Resource Cleanup

- **Frequent, low-overhead cancellation checks:** `CancelToken` is an execution-wide `AtomicBool` with the first `BrewError` as its reason. `PipelineExecutor` polls it with `Relaxed` loads at three lock-free safe points:
  1. After processing every `Chunk` (default `8192` rows, aligned with `brew-vector`'s `VECTOR_SIZE = 8192`, balancing SIMD throughput and L2 cache residency);
  2. Before claiming each new Morsel from `Source`;
  3. At every task wakeup entry (`Ready -> Running`).
- **In-flight I/O and late completion handling on cancellation:**
  - Upon observing cancellation, the task stops claiming new Morsels, requests best-effort cancellation of abortable in-flight I/O via `IoManager::cancel(token)` (preserving operations required for commit resolution or recovery), converges to `Done`, and immediately returns its `WorkerLease`;
  - If an already-submitted kernel I/O completes late after cancellation, the completion handler observes `cancel.is_cancelled()` or `state == Done` and **must never re-enqueue the task**—it solely decrements counts and drives cleanup.
- **Deterministic cleanup barrier (`inflight_io == 0`):**
  - Each in-flight I/O's `IoCompletionGuard` holds `Arc` references to the `FileHandle`, any `CachedBlockPin`, the aligned I/O buffer, and `GlobalState`, decrementing `inflight_io` (`fetch_sub(1, AcqRel)`) only on `Drop`;
  - File handles are released, cache blocks unpinned, aligned buffers returned to the pool/`MemoryManager`, and operator-private Spill temporary files unlinked **only after** the kernel ceases accessing the buffer and `inflight_io == 0`.

## 4. `MemoryManager` Hierarchical Accounting, Transfer, and Cross-Query Reclamation

### 4.1 One tracker tree and RAII reservations

`Arc<MemoryManager>` owns admission policy, configuration, reclamation coordination, the Engine root and five pool trackers. Every node is a `MemoryTracker`. `MemoryScope` identifies the root, a `MemoryPool`, a query ID or an optional statistics-only operator. A tracker owns its parent and has a weak link to the manager. The manager indexes live queries weakly.

```text
Engine
├── BufferManager, Ledger, IoBuffer, Background
└── Queries
    └── Query(QueryId)
        └── Operator (optional)
```

`MemoryMetricsSnapshot.root` is the same `MemoryTrackerSnapshot` used for every scope. It reports optional limit, reserved and peak reserved bytes, and managed `AllocationStats`. The root ceiling is `min(limit_bytes, floor(available_bytes * limit_ratio))`. Pool and query limits apply along the path. Operators inherit all ancestor limits. A failed ancestor charge rolls back every provisional increment. `MemoryReservation` holds one tracker, a byte count and a priority. `Allocation` holds that token until after physical release. Sharing via `Arc` charges only once.

The slab, tokens and allocations keep the path to the root alive. After the last manager reference drops, new positive reservations fail even with cached credit. Shrinking, final drops on another thread and slab flush still return bytes. Reclaim and Spill registries store weak callbacks. Registration guards own the callbacks and dispatch takes strong snapshots before releasing registry locks and calling user code. Callbacks can hold reservations without creating a cycle.

### 4.2 Thread-local slab

A normal request of at most half a slab can draw on precharged credit. A refill attempts one full slab (default 512 KiB) strictly below the reclaim threshold, then tries just the deficit under the normal ceiling. Operators share their parent's slab and report only their own token bytes. A change of owner, worker lease exit, `flush_current_thread_slab()` or thread exit returns unused credit. Releases can refill a matching local slab under normal pressure. Cross-thread release requires no return to the allocating worker.

### 4.3 Exclusive transfers

`transfer_to` finds the lowest shared ancestor by identity. It first charges the target path below that ancestor, then moves the managed attribution if applicable and releases the source path. Shared ancestors including the root see no change even during transfer. Cross-engine transfers and rejected admissions leave ownership intact. `transfer_bytes_to` splits a reservation without copying data.

### 4.4 Pressure and reclamation

`MemoryManager::pressure()` classifies the root's reserved bytes, including slab credit. Each decision reads one version of `MemoryManagerConfig`. `update_config` validates the whole namespace and rejects changes to startup fields before publishing once. Invalid updates retain the previous version. Ratios satisfy `0.50 <= soft < spill < hard <= 0.95`. Reaching a floored byte threshold enters the next band.

| `MemoryPressure` | Default | Action |
| --- | --- | --- |
| `Normal` | below 75% | Allow slab refills under the soft threshold. |
| `Reclaim` | 75% to below 85% | Shrink I/O readahead, evict unpinned cache blocks, then ask registered write buffers to flush. |
| `Spill` | 85% to below 92% | Request additional cross-query Spill by usage relative to fair share and spillable bytes. A request alone releases no credit. |
| `Critical` | 92% and above | Normal admission may reach 92% exactly. Only `CriticalCommit` may use the final 8% for commit, flush, sync or recovery. Bounded reclaim defaults to 5 seconds before resource exhaustion. |

#### Core Rust Interface Outline

```rust
use std::sync::Arc;
use std::time::Duration;
use brew_common::{BrewError, QueryId};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryPool { Queries, BufferManager, Ledger, IoBuffer, Background }

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryScope {
    Engine,
    Pool(MemoryPool),
    Query(QueryId),
    Operator,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AllocationPriority {
    Normal,         // Bounded by the 92% HardLimit
    CriticalCommit, // Reserved for commits, Flush, Ledger sync, and recovery (may use 8% ReservedHeadroom)
}

pub struct ReclaimRequest {
    pub target_bytes: usize,
    pub urgency: u8,
}

/// Async reclamation hook registered by spillable operators with their query tracker
pub trait SpillHandle: Send + Sync {
    fn spillable_bytes(&self) -> usize;
    fn request_reclaim(&self, req: ReclaimRequest);
}

pub struct MemoryReservation {
    tracker: Arc<MemoryTracker>,
    reserved_bytes: usize,
    priority: AllocationPriority,
}

impl MemoryReservation {
    pub fn try_grow(&mut self, delta: usize) -> Result<(), BrewError>;
    pub fn grow_or_reclaim(&mut self, delta: usize, timeout: Duration) -> Result<(), BrewError>;
    pub fn shrink(&mut self, bytes: usize);
    /// Atomically transfers exclusive buffer ownership and billing; leaves source intact on failure.
    pub fn transfer_to(&mut self, target: &Arc<MemoryTracker>) -> Result<(), BrewError>;
}

impl Drop for MemoryReservation {
    fn drop(&mut self) { /* Returns remaining reserved_bytes via Thread-Local Slab or directly */ }
}
```

### 4.5 Managed allocation (M0.3d)

`MemoryManager::pool_tracker` and `create_query_tracker` return `Arc<MemoryTracker>`. Pass one to `Allocator::new` (normal) or `with_priority`. Use `for_operator()` once per instrumented operator and clone the resulting allocator across tasks. Its leaf reports exact token bytes, rejects local limits and shares the parent's slab. Task migration needs no thread-local owner.

| Measurement | Meaning |
| --- | --- |
| `reserved_bytes`, `peak_reserved_bytes` | Budget occupied by reservations, including unused slab credit at query, pool and engine levels. A provisional charge can raise the peak even if admission later fails. |
| `allocation_stats()` or snapshot `managed` | Live capacity of successful allocations. Includes idle pooled buffers and arena blocks. Excludes metadata, allocator slack and unmanaged storage. |
| Cumulative bytes | At rest, live = allocated + transferred in − freed − transferred out. Sampled atomics can differ during concurrent updates. Transfers never simulate physical allocation or free. |
| Process RSS | Independently observed OS residency, including unrelated memory. Releasing a block does not promise an RSS drop. |

M0.3e stripes cumulative bytes across 64 cache-line-aligned slots per Engine or pool, 16 per query and one per operator. Threads select a stable slot modulo the count. A successful allocation or free adds to one atomic per level. Transfers skip shared ancestors. Readers aggregate all slots before subtracting since another thread may free the block. Totals wrap modulo 2^64. A transient negative balance reads as zero. Only quiescent snapshots are exact. Admission still uses reservations. The sole peak is `peak_reserved_bytes`. Summing local peaks would mix different instants.

`allocate(layout)` reserves automatically. After explicit admission, `allocate_reserved(layout, reservation)` consumes the token by value even at a full budget. Identity and priority must match exactly. A mismatch or empty layout is invalid input. A short token or host null result is resource exhaustion. Surplus goes back through `shrink`. Every error returns the whole charge under the slab policy. Callers can split tokens before consumption to retain spare credit.

`Allocation` owns zeroed aligned storage and its token. Only the token identifies the owner. `resize(bytes)` rejects zero and layout overflow, keeps the alignment and calls the host's `realloc`. Growth reserves the delta first and zeroes the new tail. Shrink returns the delta after success. Failed admission or a null result preserves the address, layout, data, attribution and managed statistics. Counters record only successful capacity deltas. A host move can temporarily raise RSS. Explicit replacement with a separate block requires full admission for both. Host or OS termination is outside this contract.

`Arena::allocate(bytes, align)` lends disjoint, aligned byte ranges. A checked bump cursor advances within stable blocks. Only backing blocks are charged. Oversized requests get a block large enough for the request. Exclusive `reset` keeps at most the first regular block and can expose previously written bytes. Exclusive `clear` or drop frees every block. Rust borrows prevent either operation with outstanding views.

The aligned I/O pool consumes its admission token once. Free lists retain the allocation through reuse. Reclaim, pool destruction or final uncached drop frees it. A successful exclusive transfer detaches it from recycling. Downstream code can freeze an allocation behind a stable immutable `BufferPin`. The pipeline integration test checks zero-copy slicing, misalignment rejection, detach and remote final drop without adding a runtime/vector dependency.

### 4.6 Physical allocation and host isolation

`brew-runtime/src/allocator.rs` owns admission and `Allocation` lifetime. `arena.rs` implements the byte arena using the same allocator. The physical path is selected once at compile time, with no backend tag in the token or block. Transfer changes attribution only. With no `keg` feature, managed zeroed allocation, reallocation and release use the host's process allocator. Enabling `brew-runtime/keg` binds all three directly to `KegAllocator` in `allocator/keg.rs` through its `GlobalAlloc` methods. The library never registers a global allocator. Its managed path can use Keg while ordinary host collections use System.

`brewdb` leaves the process allocator untouched and depends directly only on `brew-server`. It has no heap feature and does not enable `brew-runtime/keg`. A later startup design will select the managed allocator through configuration. M0.3d introduces no allocator key or runtime switch. `brewtap` has no Runtime dependency.

Keg uses mimalloc 2 (`v2`, `no_thp`) and OS primitives. Test the host and Keg paths in separate Cargo invocations because workspace features can unify.

The policy follows `brew-cli` at `63db6a1a` without its exit-time purge override. Sizes 1,025 through 131,072 bytes round to powers of two. Over-aligned requests use aligned APIs. On Linux x86_64 and AArch64, requests of at least 256 KiB with alignment at most 4 KiB use anonymous mappings. The cache keeps at most 256 ranges and 256 MiB, splits at kernel page boundaries, and clears reused bytes for zeroed requests. Growth can extend into adjacent free space, reuse another range, `mremap`, or copy. Crossing the threshold copies the prefix and frees the old block only on success. See the [measurements](../../perf/1-managed-allocation.md).

The cache is process-wide. `KegAllocator::cached_bytes()` reports only free mapped pages. `trim(target)` tries to release that many bytes, clipping to available space and rounding up to whole kernel pages. `purge()` detaches all currently free ranges. Both detach oldest ranges under the cache mutex using bounded stack storage and return successful `munmap` bytes after unlocking. Concurrent frees can refill the cache before the call returns. Failed ranges are discarded from reuse and can remain mapped.

`snapshot()` reports `cached_bytes`, `cached_ranges` and saturating totals. A hit serves a new mapped block from a full fit. Misses include growing a shorter range. Neither counter covers mimalloc or mapped-to-mapped resizes. `trimmed_bytes_total` counts successful explicit and pressure cleanup only. `unmap_failures_total` includes automatic capacity evictions too. Detached pages awaiting completion are outside both gauges and completed totals. These numbers describe mappings. They cannot establish an RSS change or identify allocation stacks.

With `keg`, the shared `MemoryManager` can request cleanup after synchronous reclaim and Spill callbacks. Reclaim uses the maintenance target, Spill and Critical purge, and a rejected root admission can purge even if it skipped a threshold. A speculative slab refill miss alone does nothing. The manager coalesces repeated requests of equal or lower severity for one reclaim wait step (10 ms), except when the cache grows across callbacks. Higher pressure bypasses the delay. This is best effort. Later frees can repopulate the cache. No background task or reverse call into Runtime is involved. Physical cleanup never changes tracker charges, logical reclaimed bytes, admission or Spill targets.

## 5. `BufferManager` Scan-Resistant Block Cache and `CachedBlockPin` Contract

### 5.1 Sharded Concurrent Index and `BlockId` Identity Isolation

`BufferManager` caches rereadable physical blocks for native Cellar databases (`.vortex` data blocks, 4 KiB-aligned primary-key LSM-SST blocks, Deletion Vector and metadata blob blocks). To eliminate global hash-table lock contention on high-core servers while strictly preventing cross-database, cross-file, or same-path file-replacement stale reads, the index uses:

- `brew-filesystem` defines `FileIdentity { file_id, file_version }`. Runtime adds a block index. Callers may share an identity only for identical immutable bytes and block layout. Mint a fresh `FileId` for independently writable clones and restores. For replacement at the same path, change the ID or advance the version without rollback or reuse.
  ```rust
  #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
  pub struct BlockId {
      pub file: FileIdentity,
      pub block_index: u32,     // In-file logical block index
  }
  ```
- **Sharded concurrent hash table:** Horizontally partitions the index and eviction rings into `runtime.buffer.shards` independent shards (default power of two in `64–256`, auto-sized via `next_pow2(runtime.worker.threads * 4).clamp(64, 256)`), routed by `mix64(hash(BlockId)) & (shards - 1)`. Each shard owns an independent lightweight lock and S3-FIFO state, reducing multi-core contention by two orders of magnitude.
- **Single-flight load coalescing:** Each slot tracks `Loading` / `Resident` / `Evicting`. When multiple concurrent scans miss on the same `BlockId`, only the first miss issues a backend read through `IoManager`; peers wait on the slot's waiter list and share the loaded block, avoiding thundering-herd read amplification.

### 5.2 S3-FIFO Scan-Resistant Eviction Policy

BrewDB serves mixed workloads combining hot primary-key lookups / recent-window observability metrics with large full-table OLAP scans. Traditional LRU suffers from global doubly-linked-list lock contention under high concurrency and allows a single large scan to flush the entire hot cache. `BufferManager` therefore adopts **S3-FIFO** within each shard:

```text
Newly loaded block (Ghost miss)          Cache miss hitting Ghost fingerprint
        |                                         |
        v                                         v
+-------------------+   on evict freq >= 1 +---------------------------+
| Small Queue (10%) | -------------------> | Main Queue (90%)          |
| FIFO ring queue   |                      | FIFO + freq second-chance |
+---------+---------+                      +-------------+-------------+
          |                                              |
          | on evict freq == 0                           | on evict freq == 0 and
          | (and pin_count == 0                          | pin_count == 0 and
          |  and safe to evict)                          | safe to evict
          v                                              v
+-------------------+                          Free underlying buffer and
| Ghost Queue       |                          return bytes to MemoryManager
| (BlockId only)    |
+-------------------+
```

Core algorithmic rules:

1. **Three-queue sizing and lock-free hit updates:**
   - **`Small Queue`:** Occupies ~**10%** of shard byte capacity (`runtime.buffer.s3fifo_small_ratio = 0.10`). Ordinary cache misses enter `Small` tail with atomic `freq: AtomicU8 = 0`;
   - **`Main Queue`:** Occupies ~**90%** of shard byte capacity and holds proven multi-access hot blocks;
   - **`Ghost Queue`:** Metadata-only FIFO (zero payload bytes; slot count comparable to `Main`), storing only `BlockId` fingerprints evicted from `Small` with `freq == 0`;
   - **Zero-list-mutation hit fast path:** A cache hit never takes a global write lock or relinks list pointers—it simply performs a saturating atomic increment on `freq` (`min(freq + 1, 3)` with `Relaxed` ordering), preserving near-linear multi-core read scalability.
2. **Eviction and promotion rules:**
   - Evict from `Small` head first: skip blocks with `pin_count > 0` or failing safety checks; if `freq >= 1`, reset `freq` to `0` and promote to `Main` tail; if `freq == 0`, free the buffer, return bytes to `MemoryManager`, and insert the `BlockId` fingerprint into `Ghost`;
   - When `Main` exceeds capacity, scan from `Main` head: if `freq > 0`, decrement `freq` and reinsert at `Main` tail (second-chance clock); if `freq == 0`, `pin_count == 0`, and eviction safety holds, evict and free the underlying buffer;
   - If a missed `BlockId` hits `Ghost`, it represents a warm working-set block larger than `Small` and is admitted directly into `Main` tail upon load.
3. **Mixed-workload benefit:** One-pass OLAP full-table scans stream strictly through the 10% `Small Queue` without displacing hot primary-key LSM SST blocks, hot table Deletion Vectors, or frequently accessed dictionary pages residing in the 90% `Main Queue`.

### 5.3 Per-Query Deduplicated Pinning and `CachedBlockPin` Contract

To support zero-copy `brew-vector` scan borrowing while preventing a single query from pinning the entire cache (pin exhaustion), `BufferManager` implements **per-query deduplicated pinning** and the minimal read-only `CachedBlockPin` contract (zero dependency on `brew-vector`, bridged into `Buffer::Pinned` by `brew-vortex` / `brew-cellar`):

- **Two-level block and per-query pin tracking:**
  - Each cached block maintains an atomic `pin_count: AtomicU32`;
  - `BufferManager` maintains a per-active-query `QueryPinTracker` keyed by `QueryId` (`HashMap<BlockId, u32>` local refcount plus `pinned_bytes: usize` vs. `max_query_pin_bytes`);
  - **Deduplicated accounting:** When the same query pins the same `BlockId` multiple times (e.g., multiple column Vectors borrowing slices of one block), `block.size` is charged to `QueryPinTracker.pinned_bytes` only on the first pin; subsequent pins increment only the local refcount and `block.pin_count`. `pinned_bytes` is decremented only when that query drops its last pin on the block (`local_refcount == 0`).
  - **Cap enforcement:** If pinning a new distinct block would make `pinned_bytes + block.size > max_query_pin_bytes`, pinning fails with `ErrorKind::ResourceExhausted`.
- **`CachedBlockPin` implementation and safe eviction:**
  - `CachedBlockPin` (`Send + Sync + 'static`) exposes only read-only `as_bytes(&self) -> &[u8]` (and `AsRef<[u8]>`) without leaking shard locks, S3-FIFO state, or `MemoryManager` internals, and without depending on `brew-vector`;
  - `Drop` decrements `QueryPinTracker` and `block.pin_count` while leaving the block resident in cache for reuse;
  - S3-FIFO may evict a block only when `pin_count == 0` **and** safe eviction predicates hold (never discarding unflushed writes). Memory capacity is returned to `MemoryManager` **only when the underlying buffer is actually freed upon eviction**.

```rust
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU32};
use brew_common::{BrewError, QueryId};
use crate::buffer::BlockId;

pub struct CachedBlockPin {
    manager: Arc<BufferManagerInner>,
    shard_idx: usize,
    block_id: BlockId,
    query_id: QueryId,
    entry: Arc<BlockEntry>,
    offset: usize,
    len: usize,
}

impl CachedBlockPin {
    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        &self.entry.payload.as_slice()[self.offset..self.offset + self.len]
    }
}

impl Drop for CachedBlockPin {
    fn drop(&mut self) {
        self.manager.unpin_for_query(self.shard_idx, self.query_id, self.block_id, &self.entry);
    }
}
```

## 6. `FileSystem` and `IoManager` (Linux `io_uring` + Default `O_DIRECT`)

### 6.1 `FileSystem` Capability Validation, `OpenPurpose`/`CachePolicy`, and Handle Binding

M0.4a moves the local implementation and physical file identity to `brew-filesystem`. Runtime imports it directly. `IoManagerConfig::filesystem_config()` projects the existing `runtime.io.direct_enabled` and `runtime.io.align_bytes` settings without duplicate registration.

| Owner | Types and operations |
| --- | --- |
| `brew-filesystem` | `FileSystem`, `FileId`, `FileHandle`, `FileIdentity`, `FsCapabilities`, `FileOpenOptions`, `DirectIoFallbackEvent`, URI resolution, probing, direct I/O fallback and backend metrics |
| `brew-runtime` | Scheduling and cache intent in `OpenPurpose`, `CachePolicy`, `BlockId`, `IoManager`, `BufferManager`, aligned buffer pools, reserved commit slots and backpressure |

1. **Open and cache.** Runtime maps purpose to cache policy and per-open access options. The filesystem sees only the latter and checks capabilities before side effects. Handles bind a backend and physical version. After replacement, an old handle must read the original version or report invalidation. It cannot silently read a newer version. Runtime derives cache keys from that identity.
2. **Configuration and dependencies.** `FileSystemConfig` owns filesystem defaults, `FileOpenOptions` describes one request and `IoManagerConfig` controls scheduling. Remove the filesystem reference to `IoManagerConfig`. Assembly separates settings and verifies existing keys and defaults. The filesystem depends directly on `brew-common`. The core Runtime build excludes the S3 client.
3. **Backend capabilities.** Local, Memory and S3 share range reads, metadata, listing, deletion and conditional write contracts. Only local handles expose lifetime-bound descriptors to `io_uring` / POSIX. Remote requests also consume I/O admission budgets. Copy plus delete cannot implement atomic rename. Never downgrade a conditional write to an unconditional overwrite. See [C1–C9](ledger-txn.md) for M0.4 acceptance.
4. **Boundaries.** The local backend encapsulates staging, file sync, hard links or replacement, directory sync and version reuse prevention. Standalone Cellar handles logical Head CAS retries and uncertain outcomes. Managed commits go through Ledger. Local cache and Spill never participate in durable object-store commits.

**One filesystem contract.** `FileSystemRegistry` resolves an explicit storage scope and URI by longest complete mount prefix. Scope includes endpoint and credential identity. Duplicate mounts fail and resolution never falls back to another scope. `LocalFileSystem` provides path-based descriptors or a rooted conditional mount created with `at`. The rooted mode rejects raw descriptor access to prevent bypassing publication. `MemoryFileSystem` and `S3FileSystem` use the same asynchronous key methods. Test `FsCapabilities` before use. Descriptor writes and sync remain on the local handle path. Atomic rename is restricted to native same-filesystem operations.

**Execution.** The optional `brew-runtime/remote-io` feature lets assembly start an independent executor with `IoManager::enable_remote_io`. The `s3` feature adds the SDK. `try_submit_range` acquires a slot and a managed buffer before dispatch. Blocking local key reads run on blocking workers. S3 streams response chunks into the admitted buffer. `try_submit_remote` admits nonblocking control futures such as client setup and Head CAS by slot. Callers own their payload budget. Both return `IoToken` for `ExecutionContext::submit_io`. Complete once after dropping the operation and slot. A cancelled write may have landed and requires protocol-level reconciliation. Running local system calls may finish after cancellation. The HTTP connector counts attempts and preserves the SDK connection pool and TLS settings. Engine startup wiring is deferred.

### 6.2 Dual-Path Routing

`IoManager` routes all file operations strictly by management ownership and operation class (logical cache bypass is independent of whether OS `O_DIRECT` is enabled):

| I/O Workload | Routing Path | Uses Shared `BufferManager`? | Budget & Flow Control |
| --- | --- | --- | --- |
| Cellar rereadable block reads (`.vortex` blocks, primary-key LSM-SST blocks, Deletion Vector/blob blocks) | `BufferManager` → pin & return on hit; load via `IoManager` → `brew-filesystem` | **Yes** | Shared cache budget + `IoManager` dual admission + per-`QueryId` Pin cap |
| Cellar final-key data file writes and `fsync`/`fdatasync` | Direct via `IoManager` → `brew-filesystem` | **No (bypass)** | `IoBuffer` / write-buffer budget + reserved commit I/O slots |
| Standalone Cellar metadata writes and sync | `IoManager` → `brew-filesystem` | **No (bypass)** | `Ledger` budget + reserved commit I/O slots |
| Heavy operator Spill temp file reads/writes | Direct via `IoManager` → `FileSystem` | **No (bypass)** | query tracker / `IoBuffer` budget + cancellation cleanup |
| External raw file scans (external raw `.vortex`, Parquet, CSV) and `COPY TO` exports | Direct via `IoManager` → `FileSystem` | **No (bypass)** | query tracker / `IoBuffer` budget + read-ahead shrink & backpressure |

### 6.3 Pluggable `IoBackend` and Linux Default `O_DIRECT` Engineering Design

`IoManager` isolates OS-specific asynchronous I/O primitives behind a pluggable `IoBackend` trait:

```rust
pub enum IoOp {
    Read { handle: Arc<FileHandle>, offset: u64, buf: AlignedIoBuf, len: usize },
    Write { handle: Arc<FileHandle>, offset: u64, buf: AlignedIoBuf, len: usize },
    Fdatasync { handle: Arc<FileHandle> },
    Fsync { handle: Arc<FileHandle> },
    Truncate { handle: Arc<FileHandle>, exact_len: u64 },
}

pub trait IoBackend: Send + Sync {
    fn backend_name(&self) -> &'static str;
    fn supports_direct_io(&self) -> bool;
    fn submit_batch(&self, ops: &[IoSubmission]) -> Result<usize, BrewError>;
    fn poll_completions(&self, out: &mut Vec<IoCompletion>, max_wait_us: u64) -> Result<usize, BrewError>;
    fn cancel(&self, token: IoToken) -> Result<(), BrewError>;
}
```

#### 1. Linux Production Backend (`IoUringBackend`)

- **Asynchronous batched submission and completion harvesting:** Manages Linux `io_uring` Submission Queues (SQ) and Completion Queues (CQ). `IoManager` coalesces concurrent read/write/sync submissions into batches via a single `io_uring_enter` syscall and reaps completions in bulk, amortizing syscall overhead and saturating deep NVMe queues.
- **Registered fixed buffers and fixed file descriptors:** When kernel support and `RLIMIT_MEMLOCK` permit, registers the pre-allocated 4 KiB-aligned page pool regions via `IORING_REGISTER_BUFFERS` (`READ_FIXED`/`WRITE_FIXED`) and hot data/SST file descriptors via `IORING_REGISTER_FILES`, eliminating per-I/O kernel page pinning (`get_user_pages`) and file-table refcounting; transparently falls back to standard `io_uring` `READ`/`WRITE` when limits are reached.

#### 2. Linux Default `O_DIRECT` and 4 KiB Aligned Buffer Pool

Although logically bypassing the shared `BufferManager` does not require OS Direct I/O, on Linux production deployments `IoUringBackend` **enables `O_DIRECT` by default (`runtime.io.direct_enabled = true`)** for three engineering reasons: (1) eliminating double caching between `BufferManager` and the Linux OS Page Cache, (2) keeping process RSS closely aligned with Engine root to avoid OOM-killer surprises, and (3) maximizing direct NVMe DMA throughput with predictable tail latency.

Three deterministic mechanisms handle alignment and edge cases cleanly:

- **4 KiB Aligned Page Buffer Pool (`AlignedBufferPool`):**
  - `IoManager` uses the validated alignment `A` (default 4096). The pool consumes one `MemoryPool::IoBuffer` reservation per backing allocation, including cached capacity.
- **Unaligned Read Alignment Expansion and Exact Slicing:**
  - For any logical read `[offset, offset + len)`, `IoManager` computes:
    - `aligned_off = offset & !(A - 1)` (round down to `A`);
    - `aligned_end = (offset + len + A - 1) & !(A - 1)` (round up to `A`);
    - `aligned_len = aligned_end - aligned_off`;
  - Acquires an `aligned_len` buffer from the aligned pool, executes the `O_DIRECT` read, returns a zero-copy logical slice `[offset - aligned_off .. offset - aligned_off + len]`, and records both `logical_read_bytes += len` and `backend_read_bytes += aligned_len` to track read amplification accurately.
- **Sequential / Spill Aligned Writes and Exact Unaligned Tail Handling:**
  - Cellar private writes and operator Spill flush full `N * A` aligned blocks along the hot path with zero extra copy;
  - Only on file close or final Flush when a trailing tail (`tail_len % A != 0`) remains, exact logical file length is preserved via one of two strategies:
    1. **Default strategy (zero-pad + `ftruncate` + `fdatasync`):** Zero-pad `[tail_len .. align_up(tail_len, A)]` in the aligned buffer, issue the final aligned `O_DIRECT` write, immediately invoke `ftruncate(fd, exact_logical_file_len)` to trim the file to its exact logical length, and issue `fdatasync` as required;
    2. **Short-tail buffered fallback:** On filesystems where `ftruncate` after `O_DIRECT` is restricted or for tiny single-shot metadata files, temporarily clear `O_DIRECT` (or use a non-direct descriptor) to write the exact `tail_len` bytes followed by `fdatasync`, guaranteeing byte-exact file length and durability.

#### 3. Restricted Filesystem Degradation and Cross-Platform Fallback

- **Restricted filesystem probing and degradation:** During startup/open probing, if the kernel rejects `O_DIRECT` with `EINVAL` (e.g., `tmpfs`, certain container `OverlayFS` mounts) or `runtime.io.direct_enabled = false`, `FileSystem` and `IoManager` emit a structured warning log and transparently degrade to **Buffered I/O**. Under Buffered I/O, large sequential writes and Spill files invoke `posix_fadvise(fd, off, len, POSIX_FADV_DONTNEED)` after flush/read completion to curb OS Page Cache growth.
- **Cross-platform transparent fallback (`PosixPoolBackend`):** On macOS, other non-Linux platforms, or Linux environments where `io_uring` is disabled (e.g., container `seccomp` returning `ENOSYS`/`EPERM`), `IoManager` transparently falls back to `PosixPoolBackend`, running `pread`/`pwrite`/`fdatasync` on a small dedicated I/O thread pool behind the exact same admission, buffer-pool, and wakeup contracts.

### 6.4 Dual-Resource Admission, Read-Ahead Shrinking, and Commit Protection

`IoManager` enforces three admission and fairness controls to prevent resource deadlocks and commit starvation:

1. **Atomic dual-resource admission (no hold-and-wait):**
   - Issuing any backend I/O requires acquiring BOTH (1) an `IoBuffer` `MemoryReservation` AND (2) a concurrency slot `IoPermit`;
   - If either resource is unavailable, the admission controller immediately releases the other held resource and places the request in the bounded `PendingIoQueue`, preventing tasks from holding memory while blocked on I/O slots or vice versa.
2. **Two-stage pressure control (shrink read-ahead first, then backpressure):**
   - When `MemoryManager` reaches `>= 75% SoftLimit` or `IoManager` queue depth crosses its high watermark, all scan streams exponentially halve `readahead_window` down to `0` (demand reads only) and increment `io_readahead_shrink_total`;
   - If pressure persists, `IoManager` throttles normal scan `IoPermit` grants and returns `WaitToken(WaitCause::SlowIo)` to suspend upstream `PipelineTask`s, applying clean end-to-end backpressure.
3. **Reserved commit and recovery I/O lane:**
   - Total I/O concurrency slots split into a general pool (default 85%) and a **reserved commit/recovery lane** (default `runtime.io.reserved_commit_ratio = 15%`, minimum 2 slots);
   - Transaction commit durable syncs (`fsync`/`fdatasync`), required Cellar Flushes, Ledger syncs, and urgent memory-reclamation Spills draw from the reserved lane alongside `MemoryManager`'s 8% `ReservedHeadroom`, ensuring heavy scans or Spill storms never starve foreground commits.

## 7. Default Configurable Parameters and Observability Metrics Inventory

### 7.1 Core Configurable Parameters, Defaults, and Tuning Bounds

`RuntimeConfig::register` registers `WorkerPoolConfig`, `MemoryManagerConfig`, `BufferManagerConfig` and `IoManagerConfig` together. Register `PipelineConfig` separately for `brew-pipeline`. Both use `config_namespace!` and `ConfigOptions` with the [standard override rules](server.md). Legacy flat keys have no aliases. Frozen settings require a restart. Callers deliver new snapshots to consumers of dynamic settings. M0 does not implement server-side propagation.

`MemoryManager::new(config, available_bytes)` takes available bytes from the host and uses the smaller of the explicit byte ceiling and the floored product of available bytes and the ratio. The host accounts for container or process limits. `FileSystem::from_io_config` and `IoManager::new` share validated direct I/O and alignment settings. Direct callers can pass `usize::MAX` when the byte limit alone should bind. Each of the four registered configurations goes directly to its component. The default query limit applies to newly created trackers.

| # | Key | Default | Scope | Meaning |
| --- | --- | --- | --- | --- |
| 1 | `runtime.worker.threads` | `available_parallelism()` | `StartupFrozen` | Synchronous compute threads, minimum one |
| 2 | `runtime.worker.pin_cpu_affinity` | `false` | `StartupFrozen` | Pin round-robin within the caller’s allowed Linux CPU set. Fail startup on error. Other platforms reject true |
| 3 | `runtime.worker.background_max_workers_ratio` | `0.25` | `DynamicSystem` | Under foreground pressure, floor the product of thread count and ratio, minimum one |
| 4 | `runtime.worker.allow_background_elastic_borrow` | `true` | `DynamicSystem` | Allow background tasks to borrow idle foreground workers |
| 5 | `runtime.memory.limit_ratio` | `0.80` | `StartupFrozen` | Fraction of available memory in (0, 0.95] |
| 6 | `runtime.memory.limit_bytes` | `4 GiB` | `StartupFrozen` | Engine ceiling including reserved headroom |
| 7 | `runtime.memory.thread_slab_bytes` | `512 KiB` | `StartupFrozen` | Per-thread reservation slab |
| 8 | `runtime.memory.default_query_limit_bytes` | `512 MiB` | `DynamicSystem` | Default per-query limit |
| 9 | `runtime.memory.soft_limit_ratio` | `0.75` | `DynamicSystem` | Low-cost reclaim threshold, minimum 0.50 |
| 10 | `runtime.memory.spill_limit_ratio` | `0.85` | `DynamicSystem` | Spill threshold strictly between soft and hard limits |
| 11 | `runtime.memory.hard_limit_ratio` | `0.92` | `DynamicSystem` | Normal allocation ceiling, maximum 0.95, leaving headroom for critical work |
| 12 | `runtime.memory.reclaim_timeout_ms` | `5000 ms` | `DynamicSystem` | Total wait for reclaim at the hard limit |
| 13 | `runtime.buffer.capacity_bytes` | `1 GiB` | `StartupFrozen` | Shared cache capacity |
| 14 | `runtime.buffer.shards` | `64–256` | `StartupFrozen` | Power of two chosen from available parallelism |
| 15 | `runtime.buffer.s3fifo_small_ratio` | `0.10` | `StartupFrozen` | Target Small queue fraction per S3-FIFO shard in (0, 0.5] |
| 16 | `runtime.buffer.max_query_pin_bytes` | `256 MiB` | `DynamicSystem` | Deduplicated pin limit per query |
| 17 | `runtime.io.direct_enabled` | `cfg!(target_os = "linux")` | `StartupFrozen` | Enable O_DIRECT by default on Linux with buffered fallback |
| 18 | `runtime.io.uring_enabled` | `cfg!(target_os = "linux")` | `StartupFrozen` | Prefer io_uring on Linux with POSIX fallback |
| 19 | `runtime.io.align_bytes` | `4096 B` | `StartupFrozen` | Minimum alignment, a power of two from 4096 to 65536 |
| 20 | `runtime.io.buffer_pool_bytes` | `128 MiB` | `StartupFrozen` | Aligned pool size, at least one alignment unit |
| 21 | `runtime.io.max_concurrency` | `64` | `StartupFrozen` | In-flight slots, minimum four |
| 22 | `runtime.io.reserved_commit_ratio` | `0.15` | `DynamicSystem` | Reserve at least two slots for commit and recovery |
| 23 | `runtime.io.readahead_window_bytes` | `4 MiB` | `DynamicSystem` | Initial read-ahead window, zero disables it |
| 24 | `runtime.io.posix_pool_threads` | `4` | `StartupFrozen` | POSIX backend threads |
| 25 | `runtime.io.uring_entries` | `256` | `StartupFrozen` | Submission depth, a power of two from 16 to 4096 |
| 26 | `runtime.io.admission_timeout_ms` | `5000 ms` | `DynamicSystem` | Total I/O admission timeout |
| 27 | `pipeline.chunks_per_slice` | `8` | `DynamicSystem` | Positive pull or drain limit per task slice |

[Internal constants](../../../crates/brew-runtime/src/constants.rs) are absent from the registry and overrides. Each worker has 256 local slots, moves 32 items on overflow, steals at most 32 per batch, polls global work after 16 consecutive local pops and spins 32 times before parking. Individual admission and reclaim waits are capped at 5 ms and 10 ms respectively, subject to the remaining total timeout. I/O completion polls wait up to 5000 µs and errors back off for 1 ms.

### 7.2 Runtime metrics

The standalone service has one Engine. All sessions and attached databases share its Runtime and one [metrics registry](workspace.md#45-shared-metrics). Register each component once at startup. Opening a session or attaching a database adds no registrations. The [Runtime integration test](../../../crates/brew-runtime/tests/metrics.rs) exercises this assembly with real components in both builds. Service bootstrap, `system.metrics` and HTTP `/metrics` remain unwired.

```rust
let mut registry = MetricsRegistry::new();
let logger = RuntimeLogger::start(&options, &mut registry, std::io::stderr())?;
mm.register_metrics(&mut registry)?;
pool.register_metrics(&mut registry)?;
fs.register_metrics(&mut registry)?;
io.register_metrics(&mut registry)?;
cache.register_metrics(&mut registry)?;
#[cfg(feature = "keg")]
KegAllocator::register_metrics(&mut registry)?;
let snapshot = registry.collect()?;
```

Each registration validates a whole batch before publishing it. A conflict preserves earlier batches. Startup must discard the unpublished registry on failure. The five managers use weak references. After a manager's state expires, collection skips its samples and retains its descriptors. With `keg`, the process cache remains observable after all five managers drop. Without it there are no `keg.*` descriptors or samples.

Metric collection adds no writes, string construction or registry lookup to task, allocation or I/O paths. One batch reads one owner snapshot per pass. A live component can change between field loads. Sampling is intended for the control plane and can take existing component locks.

| Owner | M0.3e–f inventory and dimensions |
| --- | --- |
| RuntimeLogger | One process batch covers writes, rejected records, output failures and queue depth and capacity. See [§4.6](workspace.md#46-process-logging). |
| WorkerPool | `worker.*` includes occupancy, quota, queue depth by `priority`, submissions, completions, steals, yields, panics and shutdown. |
| MemoryManager | `memory.*` includes thresholds, headroom, pressure (0 through 3), active queries, reclaim, Spill and rejections. The `domain` label selects the Engine or one of the five pools for limits, reserved bytes, peak reserved bytes, live managed bytes and cumulative allocation, release and transfer totals. Engine totals already include children. |
| BufferManager | `buffer.*` reports cache and queue occupancy, pins, hits, misses, S3-FIFO changes, coalescing, pressure relief and pin rejects. |
| FileSystem | `fs.*` counts opens, direct and buffered operation, fallbacks, capability rejections and cache hints. No paths or event strings. |
| IoManager | `io.*` reports alignment, concurrency, slots and use by `lane`, ring activation, read-ahead, backpressure, sync, pool capacity and logical and backend totals by `operation`. Derive ratios from the corresponding totals. |
| KegAllocator | With `keg`, one process cache snapshot supplies `keg.cached_bytes`, `cached_ranges`, `hits_total`, `misses_total`, `trimmed_bytes_total` and `unmap_failures_total` under the same prefix. Free mappings are outside `memory.used_bytes` and `memory.reserved_bytes`. Keep these measurements separate. |

The inventory below describes later consumers and additional measurements. Database and purpose breakdowns, I/O timing, task tracing, query Profiles, persistent history, system tables and HTTP export remain with their owning milestones. The [histogram comparison](../../perf/2-histogram.md) measures instrument costs only.

| Metric Group | Core Metrics | Dimension Labels | Collection Mode |
| --- | --- | --- | --- |
| Logical & Physical I/O | `io_logical_requests_total`, `io_logical_bytes_total`, `io_backend_bytes_total`, derived **read amplification** (`backend_read_bytes / logical_read_bytes`) | `db_id`, `purpose` (`block_read`/`private_write`/`spill`/`ledger`/`external`) | Default on (aggregated) |
| Cache Efficiency | `buffer_hits_total`, `buffer_misses_total`, cache hit ratio, `buffer_s3fifo_promotions_total`, `buffer_s3fifo_evictions_total`, `buffer_pinned_bytes` | `db_id`, `shard` (optional drill-down) | Default on (aggregated) |
| I/O Latency & Control | `io_queue_latency_us`, `io_exec_latency_us`, `ledger_sync_latency_us`, `io_readahead_shrink_total`, `io_backpressure_wait_total` | `db_id`, `purpose`, `backend` | Default on (histograms/counters) |
| Memory & Spill Reclamation | `memory_used_bytes`, `memory_reserved_bytes`, `memory_headroom_used_bytes`, `memory_spill_triggers_total`, `memory_spilled_bytes_total`, `memory_reclaimed_bytes_total` | `domain`, `query_id` (live snapshot) | Default on (aggregated) |
| Scheduling, Cancels & Errors | `worker_active_leases`, `worker_bg_yield_total`, `task_wait_duration_us` (by `WaitCause`), `task_cancellations_total` (by `CancelReason`), `runtime_errors_total` (by `ErrorKind`) | `priority`, `cause`/`kind` | Default on (aggregated) |
| Per-I/O Tracing & Profiling | Single-request I/O timeline (submit/queue/complete timestamps, logical vs. aligned bounds, backend), per-operator detailed Profile, Task ↔ OS thread intervals (for offline `perf` attribution) | `query_id`, `pipeline_id`, `task_id`, `os_tid` | Deferred until a per-request trace consumer exists |

## 8. Module-Level Acceptance and Fault-Injection Checklist

The 10 acceptance and fault-injection tests below map directly to deterministic unit and stress suites inside `brew-common`, `brew-runtime` and `brew-pipeline` (runnable with zero SQL or storage-engine dependencies):

| # | Acceptance Item | Test Setup & Fault Injection | Pass Criteria |
| --- | --- | --- | --- |
| 1 | **Single-worker slow read non-blocking + same-nanosecond suspend/wake race stress test** | Configure `WorkerPool` with `runtime.worker.threads = 1`; inject a mock delayed `IoBackend` producing a slow miss read (plus slow external input and output backpressure) while submitting a hot cached read; additionally run 100,000 barrier-synchronized iterations forcing `commit_suspend` and callback `wake()` to race simultaneously | Slow task suspends and yields the lone compute core so the hot read finishes immediately; after unblocking, the slow task resumes cleanly; across 100k race iterations: **0 lost wakeups, 0 double wakeups, 0 duplicate batch consumptions** |
| 2 | **Cancellation and late I/O safe cleanup** | Inject a 200 ms delay on an in-flight Spill write and a block read; trigger `CancelToken` mid-flight, and separately inject a temporary file write error | While in flight (`inflight_io > 0`), file handles remain valid, `CachedBlockPin`s stay pinned, and aligned buffers are neither freed nor reused; late completion callback **never re-enqueues** and only decrements `inflight_io`; after exit, memory reservations, pin counts, and temp files are strictly zero |
| 3 | **Thread-Local Slab accounting and `transfer_to` atomicity** | Run high-concurrency multi-threaded small reserve/release loops across multiple query trackers with frequent task switches; test exclusive buffer transfer `A -> B` first with insufficient `B` quota, then with sufficient `B` quota | Zero accounting drift across every query tracker and Engine root after completion; failed transfer leaves ownership and charge on `A`; successful transfer moves ownership and charge atomically to `B`; `root.reserved_bytes()` exhibits **zero delta** across both attempts |
| 4 | **Four-tier watermarks, cross-query Spill, and `ReservedHeadroom` non-overdraw** | Configure a small Engine root and drive pressure through 75% (checking ordered read-ahead shrink → S3-FIFO eviction → Cellar Flush hook), 85% (Query A triggers `ReclaimRequest` on excess Query B, recording return vs. grant timestamps), and 92% (sustained pressure beyond `runtime.memory.reclaim_timeout_ms` alongside concurrent `CriticalCommit` reservations) | 75% executes all three reclamation steps in order; at 85%, A is granted only after B actually frees enough bytes; at 92%, normal queries fail within the bounded timeout with `ErrorKind::ResourceExhausted` without crossing 92%, while concurrent `CriticalCommit` requests succeed within the 8% `ReservedHeadroom` |
| 5 | **S3-FIFO scan-pollution resistance comparison** | Warm a hot working set occupying 60% of cache capacity (simulating primary-key SSTs and hot dictionaries) into `Main Queue`, then stream a 5×-cache-size sequential cold scan; measure hot-set hit ratio during and after the scan against an equal-capacity baseline LRU | S3-FIFO isolates the one-pass cold scan within the 10% `Small Queue`, preserving a dramatically higher hot-set retention and hit rate than LRU with zero global list-lock contention |
| 6 | **Per-query deduplicated Pin cap verification** | Set per-query pin cap to 12 MiB; have Query A pin the same 8 MiB block twice and Query B pin it once; have A attempt to pin a second distinct 8 MiB block; then drop A's pins one by one, drop B's pin, and trigger eviction | Engine cache charges 8 MiB once, and both A and B record 8 MiB in `pinned_bytes`; A's second distinct 8 MiB block is rejected (`ErrorKind::ResourceExhausted`); dropping A's first pin leaves 8 MiB, dropping the second drops A to 0 while B still reads; after B unpins and eviction frees the buffer, 8 MiB returns to `MemoryManager` |
| 7 | **`O_DIRECT` 4 KiB unaligned read, exact tail truncation, and `tmpfs` degradation** | On an `O_DIRECT`-capable Linux filesystem, verify random unaligned reads (e.g., `offset = 13, len = 5000`; `offset = 4095, len = 2`); run sequential writes ending with a sub-4 KiB tail (e.g., `8192 + 37` B) followed by close/reopen verification; repeat on `tmpfs` (or with `runtime.io.direct_enabled = false`) | Unaligned reads match source bytes exactly and report accurate `backend_read_bytes >= logical_read_bytes`; tail-block writes produce exact on-disk size `8229` B passing checksum after reopen; `tmpfs` logs a clear degradation warning and passes via Buffered I/O + `posix_fadvise` |
| 8 | **Background Compaction fast yield at Morsel boundaries on interactive arrival** | Saturate 100% of compute cores with `Background` Compaction Pipelines via elastic borrowing; inject a burst of `Interactive` point-lookup tasks and measure interactive queue wait P99 latency and active background core count | Borrowed background workers detect the foreground signal at the next Morsel/Chunk (default `8192`-row) boundary and immediately drop their `WorkerLease`, converging background concurrency to `<= 25%` quota while bounding `Interactive` P99 scheduling latency to at most one Chunk execution slice |
| 9 | Managed allocation | Inject null after admission, deny a parent transfer, resize near quota, recycle I/O buffers, reset arenas and drop shared pins on another thread | No duplicate charges or leaks after slab flush. Failure preserves old data. Only backing allocations count. Engine totals remain constant throughout transfers. |
| 10 | Metrics | Register duplicate series and incompatible batches, collect during updates, transfer live memory and drop owners | Failed batches leave existing readers intact. Reconcile all five managers and, when enabled, six process cache values in one registry. Verify exact totals after writers join and no duplicate charges. |
