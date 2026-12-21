# BrewDB System Architecture (L1)

[中文](../../zh/arch/architecture.md) · English

BrewDB is designed as a real-time columnar database for general-purpose OLAP and AI agent observability, with both single-node and distributed deployments.

This document translates the [Product Positioning and Design Goals (L0)](goal.md) into component responsibilities, execution paths, and acceptance criteria. It describes the intended design, which has yet to be implemented or validated. L2 will cover the division into crates, API signatures, and algorithms.

## 1. Deployment, sessions, and attached databases

- **Single-node deployment.** BrewDB runs as a standalone database service. Each service process creates and manages one Engine.
- **Distributed deployment.** Each compute node runs one Engine. Nodes cooperate on queries and writes while managing their own resources.

Each Engine owns a Runtime and uses the Database Manager to manage multiple attached databases. Each client connection to the service establishes an independent session. The session maintains transaction context for SQL queries, SQL writes, and structured batch writes.

The top half of the diagram shows the Engine receiving a request and expands one attached database. The bottom half shows how two compute nodes cooperate. Thin arrows represent requests and control flow. Thick arrows represent data batches.

```text
Clients (SQL or structured batch writes)
  |
  v
Engine (one per service process or compute node)
  Sessions (one per client connection)
    |
    +--> Database Manager ----------> Database (one of many)
    |                                   |
    +--> Transaction Coordinator -----> |  Transaction Protocol
    |                                   |
    +--> Query Engine ----------------> |  Catalog
         |         |                    |
         |         | <===== read ====== |  Storage
         |         | ===== write =====> |
         v
  Runtime (local scheduling, Worker Pool, memory, I/O)

Distributed execution
  Engine A (Runtime A)                       Engine B (Runtime B)
    Coordinator -------- read view ---------> Participant
    Coordinator <----- commit coordination -> Participant
    Query Engine <======== Exchange ========> Query Engine
```

A session initiates a request. The Database Manager resolves the database name, and the Transaction Coordinator determines the scope of reads and writes for the request. The Query Engine binds objects against the read view, runs the plan using the Runtime, and reads batches directly from Storage or writes them directly to Storage. Neither the Catalog nor the Transaction Coordinator forwards individual batches.

| Component | Responsibilities |
| --- | --- |
| Database Manager | Manages attachment, detachment, and the lifecycle of attached databases. Resolves database names, routes requests to the corresponding databases, and keeps references valid while in use. |
| Transaction Coordinator | Manages the transaction lifecycle for both interfaces. Pins read views, registers participants, checks whether they can commit together, and coordinates failure handling. |
| Query Engine | Builds and executes physical plans for queries and writes. Its operators read from and write to Storage directly. |
| Runtime | Schedules tasks across sessions and attached databases. Manages the Worker Pool, memory, and I/O resources shared within one Engine. |
| Catalog | Resolves object names within a database and provides stable object identities, versioned table definitions, and constraint definitions. |
| Transaction Protocol | Checks for conflicts among concurrent changes, decides whether to commit or roll back, ensures atomic visibility, and determines transaction outcomes during recovery. |
| Storage | Supports scans, index access, appends, and updates by primary key. Manages data versions, physical layout, persistence, and background maintenance. |

**An attached database is a first-class unit of extension.** Each database owns or delegates its Catalog, Transaction Protocol, and Storage. Sharing a Runtime leaves each database’s commit boundary intact. Whether writes across databases can commit atomically depends on the transaction protocols of all participating databases.

The first release will support native databases. In the future, the same Engine may attach both native and Iceberg-backed databases. When integrating Iceberg or a lake table format developed in-house, BrewDB must publish changes to external tables through a protocol that other readers and writers also follow. A data source alone suffices for scanning ordinary files. There is no need to implement a full attached database for that purpose.

## 2. Two entry points with shared execution semantics

- **SQL.** Queries and DML both go through parsing, binding, optimization, and physical planning. Read operators can feed write operators directly, as in `INSERT ... SELECT`.
- **Structured batch API.** The service accepts structured requests to append records or update them by primary key and can skip SQL text parsing. The public batch contract specifies only columns, types, row count, and data lifetime. It keeps the internal Chunk layout private and makes no zero-copy guarantee.

After binding the target table, both entry points use the same rules for type conversion, constraint checking, conflict handling, and commit. The Query Engine executes writes, Storage holds pending changes, and the Transaction Protocol determines when to publish them. The design calls for no separate Write Engine in the first release.

A physical plan describes operators, their inputs and outputs, and their dependencies. Cursors, aggregation tables, and buffers belong to an individual execution. Vectorized and compiled execution share physical operators and their semantics. The choice of execution mode leaves query results, error handling, and transaction boundaries unchanged.

## 3. Read views and atomic commit

**A read view governs both table definitions and data.** Binding resolves columns and constraints using stable object identities and table definition versions. Execution can access only data versions compatible with the bound definition. Before reusing a plan, check compatibility and either rebind or report an error if the plan is invalid. A query that has acquired a snapshot keeps its original view. Background maintenance must retain the versions that the query still needs. A cross-database query pins versions separately for each source. Independent systems offer no guarantee of a global snapshot at a single point in time.

**The entire transaction is the unit of commit.** The Transaction Coordinator checks the actual capabilities of all participants to determine whether all changes can commit atomically. If it already knows that atomic commit is unsupported, it rejects the changes before executing them. If a later statement introduces an incompatible participant, the entire transaction must roll back. Earlier statements cannot commit independently.

**Publication must be atomic.** The Transaction Protocol checks for concurrent conflicts and publishes data and related metadata together in one atomic step. In durable mode, a commit can be acknowledged as successful only when both the commit decision and the changes needed for recovery can survive a crash. On a single node, after a successful commit, every new read view acquired by any connection on the same Engine sees the commit or a subsequent update, without a refresh or a wait for background maintenance.

**Cross-node transactions require coordinated commit.** For each attached database, the Transaction Coordinator must propagate a consistent read view to all participating nodes so they use the same table definitions and data snapshot. When writes span nodes, the coordinator and all participants must agree on a single commit or rollback outcome to prevent partial visibility. Atomicity across databases still depends on each database’s transaction protocol.

### Read and write paths for a single-node order dashboard

The report, writer, and dashboard access the same attached database through separate connections on one Engine. Report A first acquires a snapshot and binds the orders table against that view. The scan operator reads visible orders from Storage and sends batches to the aggregation operator. The writer corrects the first order by primary key and commits, then appends the third order in a separate commit. Each write produces pending changes that the Transaction Protocol then validates and publishes. Each dashboard query acquires a fresh read view.

| Point in time | Report A | Dashboard | Order amounts visible to the dashboard (in primary key order) |
| --- | --- | --- | --- |
| Initial state | 2 orders, 150 yuan | 2 orders, 150 yuan | 100, 50 yuan |
| After correcting the first order from 100 yuan to 80 yuan and committing | 2 orders, 150 yuan | 2 orders, 130 yuan | 80, 50 yuan |
| After appending an order for 20 yuan and committing | 2 orders, 150 yuan | 3 orders, 150 yuan | 80, 50, 20 yuan |

The corrected order must count exactly once. Since the initial and final totals are identical, the acceptance test must check the order count, total, and individual amounts.

### Failure, cancellation, and recovery

- **A failure occurs or cancellation takes effect before the commit decision.** For example, if the third order violates the primary key constraint, the Transaction Coordinator aborts the write transaction and cleans up unpublished changes. A new query must still return 2 orders totaling 130 yuan.
- **The commit decision is made but the response is lost.** The committed append stands even if the client times out or requests cancellation. Before retrying, the client must verify the transaction outcome or check the business state using the order’s primary key. Blind retries are unsafe.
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

## 5. Runtime on each node

Each Engine’s Runtime schedules local session requests, tasks from other nodes, and background work. All attached databases share the local Worker Pool and the node’s memory and I/O budgets.

1. The Runtime schedules Pipelines in dependency order. Each Pipeline borrows workers from the local Worker Pool through a Lease and returns them when it finishes.
2. Workers claim Morsels (independently processable units of work) on demand and execute the same immutable operator definitions. Tasks share Global State within a single execution on one node. Each execution task has exclusive use of its Local State.
3. When merging is necessary, operators merge local results into shared state during Combine. Once all inputs are complete, Finalize finishes processing so that Pipelines that depend on the results can proceed. On cancellation, tasks stop claiming new work, clean up local and shared resources, and return the Lease.

The Runtime manages hierarchical memory budgets at the Engine, query, and operator levels. It manages I/O requests and records execution time, wait time, memory usage, and reasons for cancellation. Background work counts against the node’s resource budgets even when it runs on dedicated threads.

The first release does not require time slicing, dynamic scaling, or the ability to suspend and resume every Driver. Mixed workloads will first help identify starvation or resource contention. Those findings will guide extensions to admission control, wakeups for blocked tasks, and scheduling policies.

## 6. Distributed execution

The Query Engine divides plans into Fragments and assigns them to participating nodes. Nodes transfer batches through Exchange and account for execution tasks and transfer buffers within their local budgets. Data and references that cross process boundaries cannot rely on local memory addresses. Retries must preserve the original read view. When writes are involved, the commit outcome must be established before retrying to avoid publishing the same changes twice.

Both single-node and distributed deployments are architectural goals. Single-node validation can come first. The timeline for cluster delivery remains open. A future deployment with separate compute and storage would depend only on S3 for external persistence. Acceptance of the first release does not require highly concurrent transactions across multiple tables or full replication of legacy interfaces.

## 7. Acceptance criteria

1. **Correctness and recovery.** Apply the same set of order changes separately through SQL and the batch API. Compare results, constraint errors, conflicts, and rollback behavior. Cover old snapshots, new read views, table definition changes, incompatible cross-database writes, cancellation before commit, lost responses, and reopening after a crash. After a failure, check every affected table to verify that no partial changes became visible.
2. **General-purpose OLAP and write fairness.** Run large scans, joins, and aggregations alongside interactive queries. Test appends only, updates by primary key only, and a mix of both. Record sustained write throughput, P95 and P99 latencies for commits and each query class, peak memory usage, and failure rate. Track waits and completions over successive intervals for writes, short queries, and long queries. Report results separately when updates concentrate on a few primary keys.
3. **AI agent observability.** Continuously ingest traces, spans, and events from model and tool calls. Run concurrent queries to verify complete call chains by trace ID and check latency percentiles, error rates, token usage, and costs over time windows. Measure the delay from ingestion to query visibility and verify that fresh read views reflect newly committed data.
4. **Distributed execution.** Verify that nodes share a consistent read view and agree on commit or rollback, retries never publish changes twice, and every node releases resources after cancellation. Report node counts, total resources, and scaling efficiency separately. Speedups from adding nodes do not count toward the single-node target.

### Proposed single-node benchmark methodology

**BrewDB aims to run queries at least ten times as fast as DuckDB on a single node (≥10×). This target is unverified.** The following measurement approach is a proposal.

- Pin both versions and configurations, the data, and the full query sets. Use the same machine and identical CPU, memory, and I/O budgets. Match query semantics, timing boundaries, warmups, and repetition counts. Compare cold and warm runs separately at each concurrency level. Verify result correctness first.
- For each query, divide DuckDB’s median elapsed time by BrewDB’s. Take the geometric mean of all query ratios separately for TPC-H, ClickBench, and the agent query suite. Each suite must reach ≥10×. Retain every query’s samples, median, interquartile range, and failures. No query may be omitted. A failed query or incorrect result prevents the suite from passing.
- For mixed agent workloads, hold write pressure and visibility requirements constant and compare queries over the same visible data. Report sustained ingestion throughput and P95 and P99 write and query latencies separately. Evaluate throughput and latency independently.

**The regression criterion against the original `main` branch applies independently.** Pin both the baseline commit on BrewDB’s original `main` branch and the candidate commit. Use default production settings and identical hardware, data, and test conditions for separate single-threaded and multithreaded tests. For each TPC-H and ClickBench query, alternate runs of the baseline and the candidate. Retain samples, failure records, medians, and interquartile ranges. An aggregate score cannot offset a reproducible regression in any query. Mark results as pending verification wherever noise remains a possible explanation.
