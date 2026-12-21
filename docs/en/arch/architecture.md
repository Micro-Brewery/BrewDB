# BrewDB System Architecture (L1)

[中文](../../zh/arch/architecture.md) · English

BrewDB targets embedded real-time analytics on a single machine. Applications continuously write orders through SQL or a structured batch API while querying the latest committed data with SQL. Long-running reports retain the snapshot they acquire at the start.

This document translates the [Product Positioning and Design Goals (L0)](goal.md) into component responsibilities, execution paths, and acceptance criteria. It describes the intended design, which has yet to be implemented or validated. L2 will cover the division into crates, API signatures, and algorithms.

## 1. Engine lifecycle and attached databases

**An Engine represents a running instance of BrewDB.** Each connection to an Engine establishes its own session. The Engine owns a Runtime and uses the Database Manager to manage multiple attached databases. Each attached database is a Database.

- **Embedded mode.** The host application creates and shuts down each Engine. It can create and manage multiple independent Engines in one process. BrewDB requires no process-wide singleton.
- **Standalone service.** Each service process has exactly one Engine. Its Runtime manages compute, memory, and I/O resources across the process.
- **Distributed deployment.** In the future, each compute node will run one Engine.

The diagram shows the request path within one Engine and expands only one attached database. Thin arrows represent requests and control flow. Thick arrows represent data batches.

```text
Engine
  Sessions (one per connection)
    |
    +--> Database Manager ----------> Database (one of many)
    |                                   |
    +--> Transaction Coordinator -----> |  Transaction Protocol
    |                                   |
    +--> Query Engine ----------------> |  Catalog
         |         |                    |
         |         | <===== read ====== |  Storage
         |         | ===== write =====> |
     +---+
     v
  Runtime (shared by all sessions and databases)
    Task scheduling, Worker Pool, memory, I/O
```

A session initiates a request. The Database Manager resolves the database name, and the Transaction Coordinator determines the scope of reads and writes for the request. The Query Engine binds objects against the read view, runs the plan using the Runtime, and reads batches directly from Storage or writes them directly to Storage. Neither the Catalog nor the Transaction Coordinator forwards individual batches.

| Component | Responsibilities |
| --- | --- |
| Database Manager | Manages attachment, detachment, and the lifecycle of attached databases. Resolves database names, routes requests to the corresponding databases, and keeps references valid while in use. |
| Transaction Coordinator | Manages the scope of a SQL transaction from start to commit or rollback. Pins read views, registers participants, checks whether they can commit together, and coordinates failure handling. |
| Query Engine | Builds and executes physical plans for queries and writes. Its operators read from and write to Storage directly. |
| Runtime | Schedules tasks across sessions and attached databases. Manages the Worker Pool, memory, and I/O resources shared within one Engine. |
| Catalog | Resolves object names within a database and provides stable object identities, versioned table definitions, and constraint definitions. |
| Transaction Protocol | Checks for conflicts among concurrent changes, decides whether to commit or roll back, ensures atomic visibility, and determines transaction outcomes during recovery. |
| Storage | Supports scans, index access, appends, and updates by primary key. Manages data versions, physical layout, persistence, and background maintenance. |

**An attached database is a first-class unit of extension.** Each database owns or delegates its Catalog, Transaction Protocol, and Storage. Sharing a Runtime leaves each database’s commit boundary intact. Whether writes across databases can commit atomically depends on the transaction protocols of all participating databases.

The first release will support native databases. In the future, the same Engine may attach both native and Iceberg-backed databases. When integrating Iceberg or a lake table format developed in-house, BrewDB must publish changes to external tables through a protocol that other readers and writers also follow. A data source alone suffices for scanning ordinary files. There is no need to implement a full attached database for that purpose.

## 2. Two entry points with shared execution semantics

- **SQL.** Queries and DML both go through parsing, binding, optimization, and physical planning. Read operators can feed write operators directly, as in `INSERT ... SELECT`.
- **Structured batch API.** This API directly accepts requests to append records or update them by primary key and can skip SQL text parsing. The public batch contract specifies only columns, types, row count, and data lifetime. It keeps the internal Chunk layout private and makes no zero-copy guarantee.

After binding the target table, both entry points use the same rules for type conversion, constraint checking, conflict handling, and commit. The Query Engine executes writes, Storage holds pending changes, and the Transaction Protocol determines when to publish them. The first release has no separate Write Engine.

A physical plan describes operators, their inputs and outputs, and their dependencies. Cursors, aggregation tables, and buffers belong to an individual execution. Vectorized and compiled execution share physical operators and their semantics. The choice of execution mode leaves query results, error handling, and transaction boundaries unchanged.

## 3. Read views and atomic commit

**A read view governs both table definitions and data.** Binding resolves columns and constraints using stable object identities and table definition versions. Execution can access only data versions compatible with the bound definition. Before reusing a plan, check compatibility and either rebind or report an error if the plan is invalid. A query that has acquired a snapshot keeps its original view. Background maintenance must retain the versions that the query still needs. A cross-database query pins versions separately for each source. Independent systems offer no guarantee of a global snapshot at a single point in time.

**The entire transaction is the unit of commit.** The Transaction Coordinator checks the actual capabilities of all participants to determine whether all changes can commit atomically. If it already knows that atomic commit is unsupported, it rejects the changes before executing them. If a later statement introduces an incompatible participant, the entire transaction must roll back. Earlier statements cannot commit independently.

**Publication must be atomic.** The Transaction Protocol checks for concurrent conflicts and publishes data and related metadata together in one atomic step. In durable mode, a commit can be acknowledged as successful only when both the commit decision and the changes needed for recovery can survive a crash. After success, every new read view acquired by any connection on the same Engine sees the commit or a subsequent update, without a refresh or a wait for background maintenance.

### Read and write paths for the order dashboard

The report, writer, and dashboard access the same attached database through separate connections on one Engine. Report A first acquires a snapshot and binds the orders table against that view. The scan operator reads visible orders from Storage and sends batches to the aggregation operator. The writer corrects the first order by primary key and commits, then appends the third order in a separate commit. Each write produces pending changes that the Transaction Protocol then validates and publishes. Each dashboard query acquires a fresh read view.

| Point in time | Report A | Dashboard | Order amounts visible to the dashboard (in primary key order) |
| --- | --- | --- | --- |
| Initial state | 2 orders, 150 yuan | 2 orders, 150 yuan | 100, 50 yuan |
| After correcting the first order from 100 yuan to 80 yuan and committing | 2 orders, 150 yuan | 2 orders, 130 yuan | 80, 50 yuan |
| After appending an order for 20 yuan and committing | 2 orders, 150 yuan | 3 orders, 150 yuan | 80, 50, 20 yuan |

The corrected order must count exactly once. Since the initial and final totals are identical, the acceptance test must check the order count, total, and individual amounts.

### Failure, cancellation, and recovery

- **A failure occurs or cancellation takes effect before the commit decision.** For example, if the third order violates the primary key constraint, the Transaction Coordinator aborts the write transaction and cleans up unpublished changes. A new query must still return 2 orders totaling 130 yuan.
- **The commit decision is made but the response is lost.** The committed append stands even if the caller times out or requests cancellation. Before retrying, the caller must verify the transaction outcome or check the business state using the order’s primary key. Blind retries are unsafe.
- **The process crashes in durable mode.** When the database reopens, recovery uses durable transaction decisions to restore committed data and metadata. Uncommitted changes must remain invisible. If the process terminates immediately after the final commit is acknowledged, reopening the database must yield 3 orders totaling 150 yuan, with amounts of 80, 50, and 20 yuan in that order.

## 4. Types and batches

BrewDB defines a common set of logical types and rules for comparison, hashing, conversion, and NULL handling. Joins, grouping, and index lookups use consistent equality and hashing rules in accordance with their respective SQL semantics. Wherever possible, binding and physical planning handle type inference and kernel selection to reduce repeated checks on the execution hot path.

The in-memory format builds on `brew-vector`, developed in-house on BrewDB’s main branch.

| Object | Meaning |
| --- | --- |
| Schema | Describes column names, logical types, and declared nullability. Even if a column is nullable, every value in a particular batch may be valid. |
| Vector | Holds a LogicalType and one column of data, recording the actual validity of each value. |
| Chunk | Contains equal-length Vectors, an independent row count, and an optional row selection. It can represent a row count even with no output columns. |

Producers must specify who owns each buffer and how long it can be borrowed. When passing data between tasks, transfer ownership, retain a valid shared reference, or copy the data. A shared buffer counts against the memory budget only once. Its allocation returns to the budget when the last holder releases it.

Storage layout, in-process batches, and interprocess transfer formats evolve independently. Arrow is used only at interoperability boundaries, where conversion takes place as needed.

## 5. Single-machine runtime

Each Engine owns one Runtime. Work across all its sessions and attached databases shares the Runtime’s task scheduler, Worker Pool, memory, and I/O resources. The first release follows the execution model on BrewDB’s main branch, where the calling thread participates directly in execution.

1. Pipelines run in dependency order. Each Pipeline can borrow additional worker threads from the Worker Pool through a Lease. It returns them when it finishes. The lease limit applies only to additional workers. It places no cap on the total number of calling threads entering the Engine concurrently.
2. The calling thread and borrowed workers claim Morsels (independently processable units of work) on demand and execute the same immutable operator definitions. Tasks share Global State within a single execution. Each execution task has exclusive use of its Local State.
3. When merging is necessary, operators merge local results into shared state during Combine. Once all inputs are complete, Finalize finishes processing so that Pipelines that depend on the results can proceed. On cancellation, tasks stop claiming new work, clean up local and shared resources, and return the Lease.

The Runtime manages hierarchical memory budgets at the Engine, query, and operator levels. It manages I/O requests and records execution time, wait time, memory usage, and reasons for cancellation.

The first release allows background tasks to use dedicated threads. The owning Engine’s Runtime still manages their resource consumption. The first release does not require time slicing, dynamic scaling, or the ability to suspend and resume every Driver. Mixed workloads will first help identify starvation or resource contention. Those findings will guide extensions to admission control, wakeups for blocked tasks, and scheduling policies.

## 6. Scope for future extensions

In the future, a plan may be divided into independently deployable Fragments that pass batches through Exchange. Data and references that cross process boundaries must be independent of execution location and cannot rely on local memory addresses. Retries must preserve the original read view. When writes are involved, the commit outcome must be established before retrying to avoid publishing the same changes twice.

Embedded deployments on a single machine can run independently. A standalone service, distributed clusters, and an object storage deployment with S3 as its only external dependency for persistence are future extensions. Acceptance of the first release also does not require support for highly concurrent transactions across multiple tables or full replication of the legacy interfaces.

## 7. Acceptance criteria

1. **Correctness and recovery.** Apply the same set of order changes separately through SQL and the batch API. Compare results, constraint errors, conflicts, and rollback behavior. Cover old snapshots, new read views, table definition changes, incompatible cross-database writes, cancellation before commit, lost responses, and reopening after a crash. After a failure, check every affected table to verify that no partial changes became visible.
2. **Mixed workloads and fairness.** Run dashboard aggregations and long reports concurrently under workloads consisting of appends only, updates by primary key only, and a mix of both. Report results separately when updates concentrate on a few primary keys. Record sustained write throughput, P95 and P99 latencies for commits and for each query class, peak memory usage, and the failure rate. Examine waits and completion progress over successive intervals for writes, short queries, and long queries to identify any class of requests that makes no progress for an extended period.
3. **Single-machine analytical performance.** Pin both the baseline commit on BrewDB’s `main` branch and the candidate commit. Use default production settings and identical hardware, data, and test conditions for separate single-threaded and multithreaded tests. For each TPC-H and ClickBench query, alternate runs of the baseline and the candidate. Retain samples, failure records, medians, and interquartile ranges. An aggregate score cannot offset a reproducible regression in any query. Mark results as pending verification wherever noise remains a possible explanation.

These are acceptance requirements. No performance experiments have been run yet. Numerical thresholds will be set once the hardware configuration and test workloads are fixed.
