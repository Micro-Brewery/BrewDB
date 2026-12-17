# Pipelines, scheduling and memory

## 10.1 Shared operators and local state

The driver works with [global source, stream and sink states](../../../crates/brew-pipeline/src/state.rs). A source is shared and hands work to concurrent readers. A stream transforms a chunk, and a sink consumes chunks and finalizes shared output. Streams and sinks use instance-local mutable state, exposed through typed interfaces and their object-safe adapters. [Traits](../../../crates/brew-pipeline/src/operator.rs), [dynamic adapters](../../../crates/brew-pipeline/src/dynamic.rs)

Preparation runs once before instances start. Combine consumes an instance's local state. Finish can use the leased workers for parallel merging after the input instances have joined. Stream draining produces output that becomes known only when the input ends, such as unmatched outer-join rows. [Operator lifecycle](../../../crates/brew-pipeline/src/operator.rs), [driver](../../../crates/brew-pipeline/src/serial.rs)

## 10.2 Push execution

A `Pipeline` holds a source, ordered streams, a sink and dependency ids. The driver reads chunks from a morsel and pushes them through the streams into the sink. Batch holding combines eligible sparse output. A stream with `Progress::Again` can emit more than one chunk from retained input, as required by unnesting or a cross product. [Pipeline](../../../crates/brew-pipeline/src/pipeline.rs), [driver loop](../../../crates/brew-pipeline/src/serial.rs), [batch holding](../../../crates/brew-pipeline/src/hold.rs)

## 10.3 Query dependencies

The builder closes pipelines at materialization boundaries and orders them so every dependency comes first. `Query::new` delegates to the [pipeline executor](../../../crates/brew-pipeline/src/executor.rs), which checks the order and runs each pipeline to completion before starting the next. Current query parallelism is within a pipeline. [Builder](../../../crates/brew-exec-vectorized/src/build/pipeline_builder.rs), [query execution](../../../crates/brew-exec-vectorized/src/query.rs)

The root sink and reader collect the result, with ordering metadata where required. The result's retained memory participates in accounting. [Root collection](../../../crates/brew-pipeline/src/root.rs)

## 10.4 Morsels and width

A `Morsel` names a work range and cursor. The source decides whether those numbers identify parts, row groups, generated rows or file splits. `Pipeline::widths` combines the source's available work, operator cost weights, parallel capability and the sink's finish width. A small scan can use fewer instances while retaining more workers for an expensive finish. [Morsels](../../../crates/brew-pipeline/src/morsel.rs), [width selection](../../../crates/brew-pipeline/src/pipeline.rs)

## 10.5 Progress and waiting

`Progress` has `More`, `Again`, `Done` and `Blocked` cases. `Blocked` carries I/O, memory, dependency or downstream tokens. The implemented drivers report a blocked operator as an error. A general task-parking, wakeup and deadlock-detection scheduler remains a capability gap. [Progress types](../../../crates/brew-pipeline/src/progress.rs), [blocked handling](../../../crates/brew-pipeline/src/serial.rs)

The pool runs leased tasks on persistent workers. Its sharing of a pipeline's source work lets instances claim morsels as they become free. A general per-query work-stealing queue, concurrent execution of independent pipelines and network exchange execution remain outside this driver. [Worker pool](../../../crates/brew-pipeline/src/pool.rs), [parallel driver](../../../crates/brew-pipeline/src/parallel.rs)

## 10.6 Execution and I/O pools

The database owns the execution `Pool` and lends a `Lease` to a pipeline. Queries against that database share its thread budget. The separate `brew-io` pool serves queued file reads. Recursive and nested finalization work can run on an existing lease to avoid waiting for threads held by its own caller. [Execution pool](../../../crates/brew-pipeline/src/pool.rs), [I/O pool](../../../crates/brew-io/src/pool.rs), [nested query driving](../../../crates/brew-exec-vectorized/src/query.rs)

## 10.7 Memory

`brew_common::Memory` is an atomic budget shared by queries against one database. Buffering operators hold RAII `Reservation` objects and grow, shrink or release them with their retained state. A failed reservation returns an error, giving an operator with a spill path the opportunity to release state and continue. `SET memory_limit` changes the shared limit. [Memory](../../../crates/brew-common/src/memory.rs), [settings](../../../crates/brew-engine/src/settings.rs)

The budget measures what consumers reserve. Allocator metadata, mapped data, decoded caches and process residency have additional costs. Native `PagePool` has its own cache retention and clock eviction above its per-column floor. These components do not constitute the single page-and-operator eviction manager proposed by the earlier designs. [Native page pool](../../../crates/brew-storage-cask/src/lib.rs), [accounting and metrics](13-measurement.md#134-resources)

External sorting and aggregate row replay are implemented by their operators. General joins and windows can still fail at their memory limit because their implementations lack equivalent external algorithms. Temporary row files are owned by `Spill` and removed during drop. [Aggregation](07-aggregate.md#78-combining-and-spilling), [sorting](09-sort-and-window.md#94-external-sort), [spill cleanup](../../../crates/brew-physical-planner/src/operators/aggregate/spill.rs)

`keep_pages` also allows execution to retain reusable freed mappings across statements. That reduces repeated page allocation costs, and its retained memory must be included when interpreting process RSS. [Mapping retention](../../../crates/brew-pipeline/src/pages.rs)

## 10.8 Recursive execution

The recursive anchor is a pipeline. Each iteration builds the recursive side over the previous iteration's rows and runs it on the current lease. `UNION` tracks already seen rows, while `USING KEY` retains keyed state. Termination, limits and cancellation depend on the query's recursive semantics. [Fixpoint execution](../../../crates/brew-physical-planner/src/operators/recursive_cte/state.rs)

## 10.9 Cancellation and observability

`Cancel` is checked by the driver at batch boundaries and by long-running operator loops that can exceed a batch's ordinary work. Errors unwind local state, reservations and spill owners. The driver records worker CPU, the slowest instance, finish work and start imbalance so operator timing can be interpreted alongside pipeline latency. [Cancellation](../../../crates/brew-common/src/cancel.rs), [parallel timings](../../../crates/brew-pipeline/src/parallel.rs), [query totals](../../../crates/brew-exec-vectorized/src/query.rs)

Tests in `brew-pipeline` exercise serial and parallel execution, task errors, work distribution, ordering and local-state combination. Existing operator tests verify the particular parallel and low-memory paths they support. [Pipeline tests](../../../crates/brew-pipeline/tests/pipeline.rs), [pool tests](../../../crates/brew-pipeline/src/pool.rs)


## 10.10 Statement scope and output

The engine creates a `QueryContext` before ordinary SQL or a `Prepared` handle selects its execution path. The context borrows the transaction coordinator for the statement view and serializable read set. It carries `query_id`, the existing cancellation token and deadline, and statement/transaction timestamps. Statement time uses the server's recorded receive time when present and otherwise the entry clock. Transaction time uses the open transaction's start and otherwise statement time. Nested work and retries retain these inputs; a script creates a context per statement. Prepared default timestamps use the current execution's transaction time, and execution identity and timestamps do not become plan-cache keys. The vectorized backend builds its own executable `Query`. Engine code passes the cancellation token explicitly to operations that only check for interruption. [Query context](../../../crates/brew-engine/src/query_context.rs), [session projection](../../../crates/brew-engine/src/session.rs), [Prepared entry](../../../crates/brew-engine/src/prepared.rs)

`brew_pipeline::Budget` borrows the existing `Memory` and `Pool`. Its `Execution` view adds identity, cancellation and `Session` for both backends. The engine's `Under` retains planning, estimates and result destination; the compiled `Under` retains its catalog and seam inputs. Transaction read registration stays in engine coordination: the [physical planner](../../../crates/brew-physical-planner/src/planner/read_set.rs) prepares executable read sets, prepared point/range access keeps its existing key/table precision, and UPDATE/DELETE retains its dedicated change-read registration. Resource ownership and result reservations remain with their existing owners. [Public resource views](../../../crates/brew-pipeline/src/resources.rs), [backend entries](../../../crates/brew-engine/src/execution.rs), [point access](../../../crates/brew-physical-planner/src/direct_exec.rs)

The `streaming` compatibility entry matches submitted SQL once and binds its waiting receiver to the execution identity. Execution takes it by identity with explicit permission to deliver external rows. Named EXECUTE parameter evaluation, EXPLAIN ANALYZE, trigger/constraint work and other internal consumers retain the identity and deadline with external delivery suppressed. Named EXECUTE's final query retains caller permission. Nested registrations restore earlier state on return or unwind; an unused receiver is dropped after releasing the registration borrow so its destructor can reenter the database. Existing streaming eligibility remains in place, and compiled results remain materialized. [Output binding](../../../crates/brew-engine/src/stream.rs), [execution destinations](../../../crates/brew-engine/src/query.rs), [result ownership](../../../crates/brew-engine/src/result.rs)
