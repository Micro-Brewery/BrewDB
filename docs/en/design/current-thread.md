# BrewDB CurrentThread and slice attribution

[中文](../../zh/design/current-thread.md) · English

**L2 implementation and measurements for M0.3f.** Under the [single-node service goals](../arch/goal.md) and [architecture](../arch/architecture.md), one Engine per process shares one Runtime across sessions and databases. A worker can serve successive queries, and a task can resume on another worker. A log record needs to answer one question. Who was executing on this thread when the message was emitted?

The [WorkerPool](runtime.md) binds a copyable identity for one synchronous slice after claiming a task. Business code just calls `warn!("retrying read")`. After filtering, the Logger copies the identity on the producer thread. Delayed output still identifies the original slice.

## 1. Revision history and measured change

| Revision | Source of identity | Cost and boundary |
| --- | --- | --- |
| [Rewrite base 1e6d746f](https://github.com/Micro-Brewery/BrewDB/blob/1e6d746fc7cd3d3404f8d7f2f333c17013d0b117/crates/brew-runtime/src/worker_pool.rs) | `CURRENT_WORKER` holds only pool identity and the local deque. `RunnableTask` has `query_id()` and `after_slice(self: Arc<Self>)` consumes a reference. | The [roadmap](../roadmap.md) reaches M0.3e. `brew-common` has metrics. Process logging and CurrentThread are absent. |
| M0.3f in [PR #12](https://github.com/Micro-Brewery/BrewDB/pull/12) at `362f6249` | [worker_loop](https://github.com/Micro-Brewery/BrewDB/blob/362f624972cb24fab87ee71a5c2a3e013a538c1e/crates/brew-runtime/src/worker_pool.rs) moves the scheduled `Arc` into an active task slot in `CURRENT_WORKER`. Both callbacks borrow the task. The worker installs a `TASK_READER` function pointer at startup and removes it at exit. | The [logging module](https://github.com/Micro-Brewery/BrewDB/blob/362f624972cb24fab87ee71a5c2a3e013a538c1e/crates/brew-common/src/logging/mod.rs) calls back for query and optional task IDs only after filtering, temporarily takes the callback to prevent recursion and catches panics. Dispatch neither copies IDs nor clones the task. |
| M0.3f with CurrentThread | Each dispatch installs a separate `ThreadStatus`. Readers copy values only. | Silent slices also pay for identity extraction and TLS restoration. Enabled events avoid task callbacks and borrows. See the [controlled comparison](../../perf/4-logging.md) and [lease release measurements](../../perf/5-worker-lease-inlining.md). |

[PR #12’s performance report](https://github.com/Micro-Brewery/BrewDB/blob/362f624972cb24fab87ee71a5c2a3e013a538c1e/docs/perf/4-logging.md) compares `1e6d746f`, `04ba1153` and `b3dd7fe3`. The latest [measurements](../../perf/4-logging.md) compare the merge base, `11b0d1d3` and the split implementation, including fixed-rate and saturated producers.

## 2. What to borrow from ClickHouse

| Source | Mechanism and limits |
| --- | --- |
| [CurrentThread.h](https://github.com/ClickHouse/ClickHouse/blob/767a50c45b8222d1aa894d535531930fda4bd9d4/src/Common/CurrentThread.h) | A common read interface. This revision uses a `FiberLocal` pointer for `current_thread`. Synchronous BrewDB workers only need standard TLS. |
| [ThreadStatus.h](https://github.com/ClickHouse/ClickHouse/blob/767a50c45b8222d1aa894d535531930fda4bd9d4/src/Common/ThreadStatus.h) | Separate access from state. Keep identity fields only, omitting query contexts, counters and memory trackers. |
| [ThreadGroupSwitcher.cpp](https://github.com/ClickHouse/ClickHouse/blob/767a50c45b8222d1aa894d535531930fda4bd9d4/src/Common/ThreadGroupSwitcher.cpp) | Restore the previous state after a temporary switch, including exceptional paths. Here the switch replaces a value. |
| [ThreadStatusExt.cpp](https://github.com/ClickHouse/ClickHouse/blob/767a50c45b8222d1aa894d535531930fda4bd9d4/src/Interpreters/ThreadStatusExt.cpp) | Acquire query identity on attachment and clean up on detachment. Reparenting memory trackers and aggregating statistics are out of scope. |
| [ExtendedLogMessage.cpp](https://github.com/ClickHouse/ClickHouse/blob/767a50c45b8222d1aa894d535531930fda4bd9d4/src/Loggers/ExtendedLogMessage.cpp) | Copy the available query ID when constructing the message. BrewDB also captures the task number and actual worker index. |

DuckDB’s `parallel/thread_context.hpp` groups a per-thread profiler and logger. BrewDB already separates resource and observability interfaces. All they need here is access to the same identity.

## 3. Values and lexical scope

Following the [workspace rules](workspace.md), `brew-runtime::current_thread` uses only `std` and the existing `QueryId`. This sketch summarizes the [implementation](../../../crates/brew-runtime/src/current_thread.rs). `TaskId` and `WorkerId` wrap existing `usize` indices local to an execution and a pool respectively. They stay in `current_thread.rs` and have no persistent or protocol identity. The [stable ID module](../../../crates/brew-common/src/id.rs) supplies the cross-layer `QueryId`.

If task 7 resumes on worker 2 after running on worker 0, the two records keep `task_id=7` while `worker_id` changes from 0 to 2. The worker index is local to the pool and independent of the OS thread ID. The distinct types prevent accidentally swapping the two existing numbers.

```rust
use brew_common::QueryId;
use std::{cell::Cell, marker::PhantomData, rc::Rc};

#[derive(Clone, Copy)]
pub struct TaskId(pub usize);
#[derive(Clone, Copy)]
pub struct WorkerId(pub usize);

#[derive(Clone, Copy)]
pub struct ThreadStatus {
    pub query_id: Option<QueryId>,
    pub task_id: Option<TaskId>,
    pub worker_id: Option<WorkerId>,
}

thread_local! {
    static STATUS: Cell<ThreadStatus> = const { Cell::new(ThreadStatus {
        query_id: None, task_id: None, worker_id: None,
    }) };
}

pub struct CurrentThread;

impl CurrentThread {
    pub fn status() -> ThreadStatus { STATUS.get() }

    pub fn scope<R>(next: ThreadStatus, f: impl FnOnce() -> R) -> R {
        struct Restore(ThreadStatus, PhantomData<Rc<()>>);
        impl Drop for Restore {
            fn drop(&mut self) { STATUS.set(self.0) }
        }
        let _restore = Restore(STATUS.get(), PhantomData);
        STATUS.set(next);
        f()
    }
}
```

`Cell` reads and replaces a whole value. Missing fields never inherit outer values. Nested A → B → A works on normal return, early return, `Err` and panic unwinding. The private RAII guard lives in the synchronous stack frame. Callers cannot forget it, drop it out of order or move it across threads. `PhantomData<Rc<()>>` makes it `!Send + !Sync` without allocating an `Rc`. There is no public setter or TLS reference. Process abort offers no restoration guarantee.

`!Send` alone cannot prevent suspension on the same thread. `scope` covers only the synchronous closure call. Returning a future restores the previous state before any later `poll`, which inherits no identity from construction. Do not drive a nested executor that can switch tasks inside the scope. Future async attribution would enter separately for each `poll` and exit on `Pending`, `Ready` or unwind.

## 4. Single binding point and execution order

`worker_loop` extracts identity only after `poll_next_task` succeeds and the `WorkerLease` exists. Submission, enqueue, local spawning, wakeups and Pipeline operators never bind. Polling, spinning, parking and exit keep an empty status when there is no task.

```mermaid
sequenceDiagram
    participant W as WorkerPool
    participant C as CurrentThread
    participant T as RunnableTask
    participant L as RuntimeLogger
    W->>T: claim, read IDs once
    W->>C: scope(query, task, actual worker)
    W->>T: catch run_slice(&lease)
    opt enabled event
        T->>L: warn!(...)
        L->>C: status()
        C-->>L: copy into Record
    end
    W->>W: release lease once
    opt run_slice returned normally
        W->>T: catch after_slice()
    end
    opt caught task panic
        W->>L: WORKER_TASK_PANIC
    end
    W->>C: restore previous status
    W->>W: catch drop(task), count, poll again
```

1. **Extract.** With no queue lock or active task identity, isolate the read-only, constant-time `query_id()` and optional `task_id()` calls, at most once each. Use the executing worker’s index. A nil query suppresses both query and task IDs. A valid unnumbered task omits only the task ID. If either accessor panics, `catch_unwind` discards the pair. Bind just the worker, execute and release the lease normally. Logs during extraction see empty status and cannot trigger another lookup. Accessors must never block, change scheduling or depend on logging being enabled.
2. **Execute.** The worker holds the scheduled task `Arc` outside the scope and borrows it inside. Return the lease exactly once, including the concurrency slot and background quota, even after a caught `run_slice` panic. Only a normal return leads to `after_slice(&self)` publishing a suspension or continuation. Cancellation, yield and business errors follow the existing state machine. Another worker may take over immediately after `after_slice` publishes the continuation while this worker still has its own copy.
3. **Exit.** For a caught panic in either callback emit `WORKER_TASK_PANIC` inside the scope without the panic payload. Restore first, then separately catch a destructor panic while dropping the scheduled reference outside. Report a drop-only failure with empty identity, optionally naming the source in an ordinary `failed_worker_id` field. Even if both callback and drop panic, increment `panics_total` once. Increment `completed_total` once per dispatch. Identity failure does not count as execution failure. No identity may survive into the next poll.

## 5. Behavior across boundaries

| Case | Identity rule |
| --- | --- |
| Steal, resume, child task | Read from the claimed task each time. The same task keeps its query and task IDs and takes the actual worker index. A child uses its own number. Queues carry no submitting thread’s TLS. |
| I/O and network | Synchronous submission still runs inside the slice. Dedicated I/O threads, completion loops and network executors start empty. A wakeup only notifies the scheduler. An inline callback sees its caller’s current identity, which cannot establish ownership of the request being woken. Cross-thread correlation needs explicit IDs on the request. |
| Background work | Pooled maintenance tasks bind only their own valid identity. Dedicated background threads, the log writer and newly spawned threads start empty. Never synthesize a missing query ID. |
| Memory and control | An `Allocation` is always charged to the owner of its `MemoryReservation`. Only an existing successful explicit `transfer_to` changes ownership. If A allocates and B frees, debit A’s usage. TLS never selects budgets, changes slab behavior, grants permissions or propagates cancellation. |

### Log records

Keep process logger initialization at the [service boundary](server.md). The service installs `RuntimeLogger` before starting workers. Only Runtime has access to the execution scope. Stop admission and drain after workers exit. Process logs remain separate from background persistence of `system.query_history` and Profiles.

- Macros filter by level and target and guard against writer recursion first. Disabled calls evaluate no fields or formatting arguments, read no `CurrentThread` and allocate nothing for the event. Slice binding still costs work.
- For enabled events the producer calls `CurrentThread::status()` once before enqueue. The `Record` owns the copy. Text, JSON and fallback output use only the record. Omit missing fields, reserve `query_id`, `task_id` and `worker_id` for automatic attribution and remove duplicate manual fields. The writer never reads producer TLS or retains tasks.
- Keep bounded nonblocking admission, drop counters, redaction and output error handling. Never log in allocators, under component locks or in output implementations. The common macros call the registered `Logger` interface directly. Runtime needs no identity callback, `LogContext` or explicit Pipeline binding.

## 6. Migration and future scope

M0.3f retains the optional `RunnableTask::task_id()` and borrowing `after_slice(&self)` contract. [PipelineTask](../../../crates/brew-pipeline/src/task.rs) keeps its execution-local number and upgrades its existing weak reference on resubmission. [WorkerPool](../../../crates/brew-runtime/src/worker_pool.rs) owns the scheduled reference until after restoration. Its independent `CURRENT_WORKER` only routes local queues by pool ID. The logger has no task slot, reader callback or TLS of its own.

Per-poll scopes, shared `ThreadGroup` state and resource aggregation would need concrete consumers, lifecycle rules and measurements. This implementation leaves memory policies unchanged.

## 7. Acceptance matrix

Run `cargo test -p brew-common -p brew-runtime -p brew-pipeline` and `cargo test -p brew-runtime --features keg`. The [scope probes](../../../crates/brew-runtime/src/current_thread.rs) count status reads separately from [dispatch and migration tests](../../../crates/brew-runtime/tests/logging.rs). Channels control steals, overlapping continuations and the delayed writer. Each [output scenario](../../../crates/brew-runtime/tests/process_logging.rs) uses an isolated logger process. [Pipeline races](../../../crates/brew-pipeline/src/task.rs), [cancellation and yields](../../../crates/brew-pipeline/tests/execution.rs) and [memory accounting](../../../crates/brew-runtime/tests/memory_manager.rs) exercise real owners.

| Case | Exercise | Required observation |
| --- | --- | --- |
| Scope | Enter A from empty, clear the task number in nested B, then return success, `Err` or catch a panic. Read from a new thread and poll a returned future after exit. | B never inherits A’s task number. Each path restores A then empty. The new thread and later poll see empty status. |
| Dispatch and filtering | Run A then B on one worker. Issue one disabled DEBUG and two enabled INFO calls per slice, then run a silent slice. Probe identity extraction, log reads, argument evaluation and allocation separately. | One identity extraction per normal slice and one read per INFO. All four increments are zero for the disabled call. Silent slices bind without log reads. |
| Failure and reuse | Inject nil, missing task number, logging and panic in accessors, run panic, continuation panic, drop panic and combined run and drop failure. Follow with a successful task. | Omit absent fields per section 4. No accessor recursion. Release once and skip continuation on run panic. Callback errors carry slice identity, destructors see none, counts never double and the next task is clean. |
| Suspension and migration | Force steals and resumption across two workers. Sample identity at lease return and `after_slice`. Race wakeups 100,000 times and include cancellation and background yield. | Both probes see the current slice. Task number stays stable and worker tracks execution. No lost wakeup, duplicate execution or quota leak. |
| Delayed output | Pause the writer, log under A and switch to B. Log on dedicated I/O and background threads. Resume the writer and separately inject queue saturation, output failure and fallback. | Text and JSON distinguish A from B and omit identity on dedicated threads. Depth drains to zero. Written, dropped and error counts match injection. |
| Memory and dependencies | Allocate under A, resize and free under B, then test accepted and rejected transfers separately. Flush slabs and run `cargo xtask check-deps` and `cargo tree -p brew-common --edges normal`. | Only token ownership affects charges. Rejection preserves ownership and quiescent balances reconcile. Dependency checks pass and common has no external dependencies. |

### Performance controls

Adapt the driver in the section 1 report for the revisions, interfaces and counting probes. Fix the host, CPU set, compiler, release features, queue and inputs. Alternate forward and reverse process order. Use the rewrite base and the preceding logging implementation as controls. The initial binding experiment uses callback version `362f6249`. The Runtime split uses `11b0d1d3` with lease release inlining. Run 10 batches per workload per process, discarding the first as warmup. If the merge base has moved, measure it separately too.

| Workload | Work per batch and checks |
| --- | --- |
| Shortest slice | Before Logger startup, run 500,000 empty local continuations on one worker. Verify completions and compare ns/slice, allocations and instructions across all three versions. Isolate binding against callbacks and the split against the inlined version. |
| Disabled cost | Filter 5,000,000 DEBUG calls by global level and separately by module inside one slice and run a matching empty loop. Compare raw times and differences from the empty loop for both logging versions. Require zero event allocations and zero additional identity reads. Mark the base without logging as inapplicable. |
| Enabled cost | In one slice emit 4,000 two-field INFO messages as JSON to `io::sink()` with capacity 4,096. Compare ns/event, allocations and writes for both logging versions. Require no drops or errors after draining. |
| Concurrent producers | Compare four producers at a fixed rate and without pacing. Report attempted and drained throughput, p50 and p99 latency, allocations and drops. Reconcile 40,000 events per batch. |

Retain revisions, binary digests, configuration, raw results and failures under `target/`. Report medians, interquartile ranges, relative changes and unavailable counters separately. Investigate each reproducible regression before adoption. Enabled-event gains cannot offset silent-slice regressions.
