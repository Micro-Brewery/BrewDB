# BrewDB System Architecture (L1)

[中文](../../zh/arch/architecture.md) · English

BrewDB is designed as a real-time columnar database for general-purpose OLAP and AI agent observability. The first phase focuses on running BrewDB as a standalone database service on a single node.

This document translates the [Product Positioning and Design Goals (L0)](goal.md) into component responsibilities, execution paths, and acceptance criteria. It describes the intended design, which has yet to be implemented or validated. L2 will cover implementation details such as crate boundaries, interfaces, thread pools, system calls, thresholds, and algorithms, including queue algorithms.

## 1. Deployment, sessions, and attached databases

**BrewTap** (lowercase `brewtap`) is BrewDB’s native client protocol for returning columnar query results and accepting batch writes. The service also retains PG Wire as a client entry point.

Each service process creates one Engine that manages multiple attached databases (AttachedDatabase) through DatabaseManager. Each client connection establishes an independent session with its own transaction context. All sessions and attached databases share the Engine’s single Runtime.

The diagram shows one native attached database in detail. Thin arrows represent requests and control flow. Thick arrows represent data batches.

```text
Clients (SQL with optional external batch stream for writes)
  | BrewTap or PG Wire
  v
Engine (one per service process)
  Sessions (one per connection)
    |
    +--> DatabaseManager <---------> MetaStore (local registry)
    |         |
    |         +-- manage ----------> system (read-only for users)
    |         +-- open or reuse ---> AttachedDatabase (native)
    |                                  |
    +--> Transaction Coordinator ----> | Transaction Manager
    |                                  |
    +--> Query Engine ---------------> | Catalog
         |         |                   |
         |         | <===== read ===== | Cellar
         |         | ===== write ====> |    |
         v                                  v
  Runtime (shared by all sessions and attached databases)
    Worker Pool, Memory Manager, Buffer Manager, I/O Manager
```

The single-node design follows the original `main` branch in keeping a local database registry and opening databases on demand. MetaStore maintains the service-wide registry locally. It records database names, stable identifiers, and the information needed to locate each database. No separate metadata service is required. DatabaseManager manages the lifecycle of attached databases. The service can start without opening every registered database.

**The namespace has three levels, `database.schema.table`.** For `sales.public.orders`, DatabaseManager resolves `sales` using the registry and either opens the database on demand or reuses an existing handle. The Transaction Coordinator pins the transaction’s read view for that database. The Query Engine uses that database’s Catalog to bind `orders` in the `public` schema. During execution, operators read batches directly from Cellar or write them directly to it. Neither the Catalog nor the Transaction Coordinator forwards individual batches.

| Component | Responsibilities |
| --- | --- |
| MetaStore | Persists the service-wide database registry locally. |
| DatabaseManager | Manages the reserved `system` database and attached databases. Handles attachment and detachment, opens databases on demand, reuses handles, resolves database names, and keeps references valid while in use. |
| Transaction Coordinator | Enlists databases and pins their read views on demand, checks the persistent write target, and coordinates commit and rollback. |
| Query Engine | Builds and executes physical plans for queries and writes. Its operators read and write storage directly. |
| Runtime | Schedules tasks across sessions and attached databases. Manages the Worker Pool, memory, and I/O resources shared within one Engine. |
| FileSystem | Selects a backend through a common entry point for paths and URIs, checks capabilities for the intended use, and performs I/O through bound file handles. |
| Transaction Manager | Implements the Transaction Protocol within a native database. Supplies the database’s read view, checks for conflicts, and makes a single commit or rollback decision for catalog and data changes. |
| Catalog | Resolves names within the database, manages stable object identifiers, versioned table definitions, and constraints, and interprets metadata changes. |
| Cellar (native storage) | Supports scans, index access, appends, and updates by primary key. Manages physical data versions, layouts, and indexes. Handles persistence, checkpoints, and physical recovery. |

**An attached database is a first-class unit of extension.** Each database owns or delegates its catalog, transaction protocol, and storage. Sharing a Runtime leaves each database’s commit boundary intact. The first release allows cross-database reads and limits persistent writes to one attached database per transaction.

The first release focuses on native databases. All persistent tables in a native database use Cellar. The Transaction Manager, Catalog, and Cellar are peers within the database. The Catalog manages logical definitions and Cellar independently manages physical data. The native database coordinates DDL that affects both.

In the future, the same Engine may attach a writable Iceberg database as a separate AttachedDatabase. Changes to Iceberg tables or an in-house lake table format must follow the respective protocol shared by readers and writers. A data source alone suffices for scanning ordinary files. There is no need to implement a full attached database for that purpose.

### Catalog and name resolution

**Objects and namespaces.** Each database Catalog organizes `CatalogEntry` objects with independent identities and lifetimes by schema. Within a schema, names follow DuckDB’s `CatalogSet` grouping. Tables and views share one namespace. Scalar, aggregate, and dedicated window functions share another. Table functions have their own namespace. Indexes, sequences, and types each have a separate namespace. Columns and constraints belong to the table definition, and columns retain stable identifiers. These groups specify naming conflicts only. First-release coverage is determined separately.

**Session search path.** Each Session maintains an ordered list of `database.schema` entries, initially containing only the current database’s default schema. Users can explicitly add schemas from other attached databases. `USE` resets the list to the specified database and schema, using the database default if the schema is omitted. `ATTACH` leaves the list unchanged. The first entry determines the current database, current schema, and target of an unqualified ordinary `CREATE TABLE`. `CREATE TEMP TABLE` creates a table in the session’s private temporary Catalog. Temporary objects expire with the session and are never restored after a restart.

The Binder resolves existing tables and views within the transaction’s read view using the rules below. Queries and DML use the same lookup order. The first match determines the target. A write to a read-only object must fail even if a writable object with the same name appears later.

| Reference | Resolution |
| --- | --- |
| `orders` | Search session-local temporary objects, the user search path, the current database’s default schema, then built-in and compatibility views in the system database. Implicit entries do not change where ordinary tables are created. |
| `x.orders` | `x` can denote a database or a schema. If both interpretations apply, require a three-part name even if only one side contains the table. For a database, search its schemas in path order. Use its default schema only if that database has no path entries. For a schema, search matching path entries in order, using the current database if there are none. |
| `sales.public.orders` | Look only in the specified database and schema, regardless of temporary tables or path order. |

For example, with `sales.reporting,archive.raw` as the path and only `archive.raw.orders` present, `SELECT * FROM orders` reads that table. An ordinary `CREATE TABLE orders(id INTEGER)` creates a table in `sales.reporting`. Subsequent bindings of `orders` select the new table, while `archive.orders` still resolves to `archive.raw.orders`.

## 2. Query planning and writes

### From SQL to a physical plan

Queries and DML share the following intermediate representations (IR) and planning steps. The first release supports only vectorized execution.

| Stage | Responsibility |
| --- | --- |
| Parsing | The Parser produces an abstract syntax tree (AST) that preserves syntax such as names, aliases, and expressions. |
| Binding | The Binder resolves names, types, and functions within the transaction’s read view and produces the initial logical plan directly. A logical column binding identifies a relation instance and its output column, distinguishing the two sides of a self-join. |
| Logical optimization | The optimizer rewrites the logical plan while preserving query semantics and chooses the join tree. |
| Physical planning | The physical planner chooses access paths, operator algorithms, join build sides, and input layouts for each operator. It then resolves logical column bindings to positions in each operator’s inputs. |

In `employees e JOIN employees m ON e.manager_id = m.id`, both `e.id` and `m.id` refer to the same base column. If an intermediate projection changes the next operator’s input from `[e.id, m.id]` to `[m.id, e.id]`, that operator must now read `e.id` from the second column. **Whenever an input layout changes, remap affected references or verify that the existing mapping still holds.** Type checks alone cannot detect a swap between these columns.

### Functions

**Registration and lookup.** The first release supports only built-in functions. The function module supplies their definitions and implementations. Each Engine registers them in the system Catalog (the Catalog of the reserved `system` database) at startup. Definitions remain fixed for the lifetime of the Engine. All sessions and attached databases share these entries. Attaching a database creates no copies. Registration is independent of MetaStore and diagnostic table persistence. No separate `FunctionRegistry` maintains a second index.

**Binding and overload resolution.** The Catalog returns candidate signatures by name and call context. Functions may supply additional argument constraints. The Binder applies the common type rules to select an overload and insert any necessary implicit casts. If no candidate matches or several are equally good, binding fails with a diagnostic. Registration order cannot break a tie. Functions may derive their return type or output schema from the bound arguments. Execution reuses the binding without looking up the name for each Chunk.

**Vectorized execution.** Functions supply the computation. The execution layer drives each call according to its context and manages parallel work and mutable state for each execution.

| Function category | Function responsibilities | Execution responsibilities |
| --- | --- | --- |
| Scalar | Evaluate input Vectors in batches. | The expression executor orders evaluation and manages temporary Vectors. |
| Aggregate | Define the aggregate state, initialization, updates, optional merging, and result production. | The aggregate operator manages grouping, hash tables, parallel merging, and spill. |
| Dedicated window | Define window semantics for separately registered functions such as `rank` and `lag`. | The window operator manages partitioning, ordering, and window frames and selects the evaluation strategy. |
| Table | Read or generate Chunks according to the bound output schema. | `PhysicalTableScan` feeds batches into the Pipeline. The execution layer handles scheduling and backpressure. |

`SUM(x)` and `SUM(x) OVER (PARTITION BY k)` share the aggregate definition, type inference, and NULL semantics. The window operator drives the latter and can use a specialized algorithm without registering a second function.

**Optimization.** Functions declare semantic properties such as volatility, NULL handling, whether evaluation can throw, and parallel safety. They may also support statistics derivation, partial aggregate merging, or predicate pushdown. The optimizer uses these declarations to decide when constant folding, expression reuse, and pushdown preserve semantics. The physical planner selects algorithms and kernels. Execution may specialize further based on Vector encoding. Planners cannot assume an optimization is safe without the necessary declarations. Functions do not rewrite relational plans directly.

### Prepared statements and plan reuse

The Session manages prepared statements and can reuse immutable physical plans that describe operators, inputs, outputs, and dependencies. Before each execution, the Query Engine checks plan dependencies against the current read view. If a dependency is invalid, it rebinds the statement and builds a new plan. Execution can proceed if both the parameter and output contracts remain unchanged. If either changes, the client must prepare the statement again. Each execution creates its own state, including cursors, aggregation tables, and buffers.

A physical plan can retain the selected overload and immutable binding data that are safe to share. Each execution creates its own mutable function state. Since built-in definitions remain fixed for the lifetime of the Engine, the Query Engine can skip checks for changes to those definitions. It must still validate other dependencies that affect binding.

Plan dependencies include stable object identifiers, definition versions, and the conditions that govern name resolution. Changing the path, creating or dropping a temporary table, or adding a matching object earlier in the path can invalidate a binding. Even if the original object is unchanged, reuse requires checking that the name still resolves to the same target. Otherwise, rebind as described above.

### SQL writes and external batch streams

Clients can submit SQL directly or use a structured batch API for appends and updates by primary key. The Engine represents a batch request as **one SQL write statement with an external batch stream**. Write operators can consume query results, as in `INSERT ... SELECT`, or external batches. The public batch contract specifies only columns, types, row count, and data lifetime. It keeps the internal Chunk layout private and makes no zero-copy guarantee.

Both inputs follow the same rules for target table binding, type conversion, constraint checking, and conflict handling. All batches in the statement commit or roll back atomically with the enclosing transaction. In durable mode, the native database persists committed writes locally. The first release has no separate Write Engine.

**The Query Engine performs relational operations and evaluates expressions. Cellar applies physical changes.** For an update with a general predicate, the Query Engine can scan data, filter rows, and compute new values. For corrections by primary key, the write operator can pass a batch of keys and replacement values directly to Cellar. Cellar locates the rows and stages the changes without requiring the caller to obtain physical locations first. If a key is absent, an ordinary update leaves it absent. An Upsert inserts a row subject to the table’s constraints.

## 3. Transaction management, read views, and atomic commit

Native databases in the first release use **snapshot isolation, optimistic concurrency control, and logical row-level write conflict detection**. A transaction can read multiple attached databases. Its persistent DDL and DML together may modify at most one database. Snapshot isolation permits write skew and does not guarantee serializability.

### Transaction ownership and cross-database boundaries

| Object | Lifetime and responsibilities |
| --- | --- |
| Transaction Context | Lives with the Session and tracks the transaction mode (autocommit or explicit) and the session’s current transaction state. |
| Transaction Coordinator | One per transaction. Enlists databases on demand, tracks the persistent write target, and coordinates commit, rollback, and resource release. |
| Database Transaction | Created on first access to a database within a transaction and reused on subsequent access. The database’s transaction protocol manages its read view and private changes. |

In autocommit mode, each statement takes a fresh snapshot, enters commit after successful execution, and rolls back in full on execution failure. All input batches in one structured write request belong to a single statement and cannot commit separately. An explicit transaction starts with `BEGIN` and spans subsequent statements.

A transaction can join across databases or read from database A to run `INSERT ... SELECT` or `CREATE TABLE ... AS SELECT` in database B. It can modify multiple tables across schemas within B. Changes to session-local temporary objects commit or roll back with the transaction and do not count toward the one-database limit on persistent writes.

The coordinator checks write targets before the changes can have side effects. It rejects a statement that would modify two persistent databases. If a later statement introduces a second persistent write target, the coordinator rejects that statement and immediately starts rolling back the entire transaction. This restriction applies even when both databases use Cellar. Lifting it requires participants that can commit atomically and recover according to the same decision.

### Snapshots and multiversion concurrency control (MVCC)

On first access to each database, an explicit transaction pins a snapshot before resolving catalog objects or checking cached plan dependencies in that database. It reuses that snapshot until the transaction ends. `BEGIN` need not open every database. First access can occur at different times, so a cross-database query has no guarantee of a single global snapshot.

The Transaction Manager governs transaction identities, snapshots, commit order, visibility rules, and the safe reclamation boundary within the database. The Catalog and Cellar each store and resolve their own versions. Later statements see the committed snapshot plus the transaction’s own successful catalog and data changes. Other transactions cannot see these private changes.

**Table definitions, transaction snapshots, and physical layouts evolve independently.** The Catalog manages immutable, versioned TableDefinition objects. Stable table and column identifiers link each definition to physical data in Cellar. A long-lived TableStorage manages the physical data for a given table in Cellar. Routine DML reuses that object. DDL that changes the schema need not create a new TableStorage.

**Catalog dependencies and DDL.** The Catalog tracks dependencies such as an index’s reference to a table by stable identifier. DDL checks affected objects and handles related definition and physical changes in the same transaction without leaving dangling references. Recreating a dropped object under the same name assigns a new identifier. Existing dependencies cannot transfer by name alone. L2 will cover dependency storage, cascade rules, and version management algorithms.

Point lookups and batch scans must return the same visible versions for a given read view. Cellar evaluates visibility in batches and can scan fully visible batches directly without calling the Transaction Manager per row. Even after a layout change, existing readers must retain access to data consistent with their definitions and snapshots. The Catalog and Cellar reclaim old versions under the conditions in section 5.

### Concurrent writes and conflict handling

SQL and structured batch writes follow the same rules. Conflicts concern logical rows and unique keys, leaving Cellar free to choose the physical granularity of updates.

| Concurrent operations | Rule |
| --- | --- |
| Appends or writes to different rows | Allow concurrency subject to uniqueness and other constraints. |
| Updates or deletes of the same row | At most one write transaction based on the same old version can commit, even if the transactions update different columns. |
| Primary keys and Upsert | Use the snapshot and the transaction’s own changes to choose between insert and update. An ordinary insert of a visible duplicate key raises a constraint error. If two upserts both see the same new key as absent, at most one can commit. Report a write conflict to the other without converting its insert into an update of the new version. |
| DDL and DML | Reject a write if another transaction’s committed DDL changed the table definition version it depends on, even if the change only added a nullable column. Existing snapshots remain readable. Ordinary DML and compaction leave definition versions unchanged. |

Fail fast when another active transaction holds a conflicting claim on the row or unique key. Final validation before commit covers row versions, uniqueness, table definitions, and catalog dependencies, including competing transactions in flight or in the same commit group. Protect the validated state until the commit decision takes effect. The caller decides whether to retry the entire transaction on a fresh snapshot. The engine never replays a conflicting write automatically.

### Commit decision, durability, and visibility

The Transaction Manager orders commits within the database. The native database applies one decision to both catalog and data changes. Writes in durable mode complete in this order.

1. **Validate and persist.** After final validation, the storage protocol ensures that the commit decision and all changes required for recovery can survive a crash. Roll back the entire transaction on a definitive rejection.
2. **Publish atomically.** Make catalog and data changes visible together to new read views in commit order. If the process crashes after durable commit but before publication, recovery must complete that commit.
3. **Acknowledge success.** Respond only after publication. Every fresh snapshot on any connection to the same Engine sees this commit or a later update without waiting for a flush or checkpoint.

Read-only transactions require no durable writes. The Transaction Manager has no dependency on a write-ahead log (WAL) interface. If Cellar uses a local WAL, group commit lets independent transactions share a synchronization operation. Start immediately when idle and group ready transactions under load without a fixed waiting window. Each transaction retains its own validation, decision, and outcome.

The Cellar design will evaluate trading some durability for write performance. WAL selection, asynchronous acknowledgment, and configuration scope remain open. The current durable mode must recover all acknowledged commits.

### Session states and transaction completion

| Session state | Events and outcomes |
| --- | --- |
| `Idle` | Ordinary statements run in autocommit mode. `BEGIN` starts an explicit transaction and enters `InTransaction`. |
| `InTransaction` | Successful ordinary statements keep the transaction open. A successful commit or completed rollback returns to `Idle`. A confirmed conflict at commit rolls back the entire transaction, returns to `Idle`, and reports that nothing committed. |
| `Failed` | Reject ordinary SQL. Both `ROLLBACK` and `COMMIT` wait for confirmed rollback before returning to `Idle`. The latter must explicitly report that nothing committed. |

Once the Engine accepts ordinary SQL in an explicit transaction, failure or effective cancellation during parsing, binding, optimization, admission wait, or execution puts the session in `Failed`. The first release has no statement-level rollback. The coordinator immediately prevents commit, stops the affected work, and starts rolling back the entire transaction. Release snapshots, write claims, and private state as soon as rollback cleanup, tasks, and in-flight I/O no longer need them, even if the client leaves the session in the failed state. The server handles protocol rejections before acceptance and control message errors separately.

The underlying transaction moves from `Active` into `Committing` or `Aborting`. Its confirmed outcome is `Committed` or `Aborted`. Failed validation during commit starts rollback. The session can remain in `Failed` after rollback completes.

On timeout or disconnect, cancel work that can still be aborted. On disconnect, roll back transactions that have yet to enter commit. The engine resolves and completes any commit already in progress. Never report an unknown outcome as a rollback.

### Read and write paths for a single-node order dashboard

The report, writer, and dashboard access the same attached database through separate connections on one Engine. Report A first acquires a snapshot and binds `sales.public.orders` against that view. The scan operator reads visible orders from Cellar and sends batches to the aggregation operator. The writer corrects the first order by primary key and commits, then appends the third order in a separate commit. Each dashboard query acquires a fresh read view.

| Point in time | Report A | Dashboard | Order amounts visible to the dashboard (in primary key order) |
| --- | --- | --- | --- |
| Initial state | 2 orders, 150 yuan | 2 orders, 150 yuan | 100, 50 yuan |
| After correcting the first order from 100 yuan to 80 yuan and committing | 2 orders, 150 yuan | 2 orders, 130 yuan | 80, 50 yuan |
| After appending an order for 20 yuan and committing | 2 orders, 150 yuan | 3 orders, 150 yuan | 80, 50, 20 yuan |

The corrected order must count exactly once. Since the initial and final totals are identical, the acceptance test must check the order count, total, and individual amounts.

### Failure, cancellation, and recovery

- **A failure occurs or cancellation takes effect before the commit decision.** For example, if the third order violates the primary key constraint, the Transaction Coordinator aborts the write transaction and cleans up unpublished changes. A new query must still return 2 orders totaling 130 yuan.
- **A storage error leaves the commit outcome unknown.** Return “outcome unknown,” preserve the recovery materials, and prohibit blind retries of the write. Suspend all writes and new transactions in the affected database. Existing read-only queries may finish only if the fault is isolated and continued reads are verified safe. Otherwise, stop reads there as well. Reopen the database only after recovery and successful validation. Independent, unaffected databases can continue serving requests.
- **The transaction has committed but the response is lost.** The committed append stands even if the client times out or requests cancellation. Before retrying, the client must verify the transaction outcome or check the business state using the order’s primary key. Blind retries are unsafe.
- **The process crashes in durable mode.** After restart, DatabaseManager uses the local MetaStore registry to reopen the target database on demand. Cellar restores physical data from valid recovery materials. The Catalog interprets metadata changes. Both expose only committed results. If the process terminates immediately after the final commit is acknowledged, reopening the database must yield 3 orders totaling 150 yuan, with amounts of 80, 50, and 20 yuan in that order.

## 4. Types and batches

BrewDB defines a common set of logical types and rules for comparison, hashing, conversion, and NULL handling. Joins, grouping, and index lookups use consistent equality and hashing rules in accordance with their respective SQL semantics. Wherever possible, binding and physical planning handle type inference and kernel selection to reduce repeated checks on the execution hot path.

The in-memory format builds on `brew-vector`, developed in-house on BrewDB’s main branch.

| Object | Meaning |
| --- | --- |
| Schema | Describes column names, logical types, and declared nullability. Even if a column is nullable, every value in a particular batch may be valid. |
| Vector | Holds a LogicalType and one column of data, recording the actual validity of each value. |
| Chunk | Contains equal-length Vectors, an independent row count, and an optional row selection. It can represent a row count even with no output columns. |

Producers must specify who owns each buffer and how long it can be borrowed. When passing data between tasks, transfer ownership, retain a valid shared reference, or copy the data. A borrowed cache block must remain pinned for the entire borrow.

Chunks carry data only within the Engine. The common write path neither depends on Cellar’s physical layout nor constructs Row Groups. Storage layout, in-process batches, and interprocess transfer formats evolve independently. Arrow is used only at interoperability boundaries, where conversion takes place as needed.

## 5. Shared Runtime in the single-node service

The Runtime schedules session requests and background work. All sessions and attached databases share the Engine’s Worker Pool and its memory and I/O budgets.

### From physical plans to ready tasks

Physical operators build the execution graph through a restricted PipelineBuilder that lets them declare only Pipeline composition and dependencies. Each Pipeline reads batches from a Source, processes them through operators, and delivers them to a Sink. A MetaPipeline groups Pipelines that share a Sink. The PipelineSchedule describes execution stages and their dependencies.

1. **The Query Executor** uses Events to advance each execution according to the PipelineSchedule. It submits ready Tasks to the Runtime when their dependencies are satisfied. For example, a hash join must finish building its hash table before probing it.
2. **The Runtime** schedules ready Tasks. Each Pipeline borrows workers from the local Worker Pool through a Lease. Each PipelineTask owns its PipelineExecutor and Local State and claims Morsels (independently processable units of work) on demand. The task suspends and yields its worker while waiting for slow I/O. On resumption, the PipelineExecutor continues where it left off.
3. **Operators** create shared state (Global State) on demand within each execution. When a merge is needed, Combine merges local results into shared state and Finalize finishes processing after all inputs complete. State can be reclaimed as soon as its last user, including any in-flight I/O, finishes accessing it, even if the query is still running.

Once cancellation takes effect, tasks stop claiming work and clean up resources. A Pipeline returns its Lease on completion or cancellation.

The Runtime records execution time, wait time, memory usage, and reasons for cancellation. Background work counts against the Engine’s resource budgets even when it runs on dedicated threads.

Time slicing, dynamic scaling, and general suspension and resumption of tasks remain open for future evaluation. Mixed workloads will first help identify starvation or resource contention. Those findings will guide extensions to admission control, wakeups for other blocking operations, and scheduling policies.

### Memory budgets and block caching

**A single Memory Manager in the Runtime manages the Engine’s memory budget.** Caches, writes, query execution, and background work across all attached databases share a single memory budget dynamically. The Memory Manager keeps working space available for commits, Flush, and essential reclamation. Hierarchical query and operator budgets fall within the Engine limit. This limit covers only managed memory. Process resident set size (RSS) is measured separately.

The Memory Manager handles reservations and accounting centrally. Components allocate memory themselves within their grants. Before growing an allocation, a component must obtain approval for any additional capacity it needs. A reservation reduces the available budget. Allocation converts the corresponding reservation into actual usage. Return unused reservations promptly. Shared buffers count once per underlying allocation. Only freeing that allocation returns the corresponding capacity to the budget.

**Before an exclusive buffer changes hands, the Memory Manager checks the recipient’s budget.** On success, ownership and the memory charge move together to the recipient. Total Engine usage stays unchanged. If the transfer fails, the original owner retains both the buffer and the charge.

**The Runtime’s shared Buffer Manager caches, pins, and evicts blocks that native databases can reread.** Cellar supplies block identifiers, provides the means to reread blocks, and defines safe eviction conditions. It manages physical versions, write buffers, and Flush. Reclamation must never discard pinned blocks or unflushed writes.

When layouts are compatible, a Vector can hold a read-only reference to a pinned cache block. Pinning a shared block leaves ownership and the memory charge unchanged. If a copy is needed, reserve execution memory before copying and release the pin as soon as the original block is no longer needed. Each query has a separate limit on pinned bytes. Multiple references to the same block count once per query until that query drops its last pin on the block. The block becomes eligible for eviction only after all users release their pins and the safety conditions hold.

### Memory pressure and reclamation across queries

When there is no contention, a query may borrow idle capacity. Under contention, the Memory Manager limits further growth for queries using more than their current share and coordinates reclamation across queries. There is no guarantee of a fixed allocation ratio or a specific wait time.

The Buffer Manager can evict unpinned blocks that are safe to reread. Cellar can perform a Flush and release eligible write buffers. The Runtime can also ask a spillable operator in another query to release its own memory at a safe point. The operator manages its own temporary Spill files and writes its intermediate state to them for use by that execution alone. These files play no role in commit or crash recovery. The first release does not require every operator to support Spill.

The Memory Manager can reassign only the capacity actually returned. Requests must never wait indefinitely. If reclamation falls short, throttle or reject requests that cannot be satisfied.

### File systems and I/O paths

FileSystem accepts a path or URI and can bind a backend to a handle when opening a file. It checks read, write, and durability capabilities separately according to the intended use. It must reject unsupported operations before any side effects such as creating, truncating, or writing a file. The first release supports only validated local backends. Future support for reading files from object storage would imply neither support for hosting a native database there nor support for lake table commits.

**A path only locates a file.** Cached blocks, file handles, and in-flight requests in a native database must bind to the database identity, file identity, and physical version. When a new file replaces an old one at the same path, existing queries and in-flight I/O retain access to the old version. New read views use the new version. Repeatable reads are not guaranteed for external files modified arbitrarily in place.

The diagram illustrates three request paths for the local WAL option. The Runtime’s I/O Manager controls budgets, scheduling, and completion notifications for all actual file I/O. FileSystem executes requests through bound handles.

```text
Cellar block read --> Buffer Manager -- hit --> pin and return
                           |
                          miss
                           |
                           v
Cellar WAL write/sync -> I/O Manager --> FileSystem (bound handle)
                           ^
                           |
Operator Spill ------------+
```

Cellar uses the physical layout to locate rereadable blocks and checks the Buffer Manager first. A hit pins and returns the block. Only a miss triggers a read. In this design, WAL writes and synchronization arranged by Cellar and Spill reads and writes managed by operators bypass the shared block cache. Both still count against the shared I/O and memory budgets. Bypassing the shared block cache does not require operating system direct I/O.

### I/O scheduling and buffer lifetime

A request may complete immediately or require a wait. A suspended PipelineTask retains its Local State and position within the current batch. A completion racing with suspension must never cause a lost wakeup. For each wait, the task resumes exactly once when ready unless cancelled. It consumes each batch only once. Once cancellation takes effect, a late notification may trigger cleanup only. It must never restart the task.

I/O buffers share the Engine’s total memory budget dynamically with other managed allocations. The I/O Manager bounds both queued and concurrent requests. It issues a request only when both buffer memory and I/O concurrency are available, avoiding extended holds on one while waiting for the other. Under pressure, it first cuts back on read-ahead and then applies backpressure upstream if pressure persists. Concurrency adjustments must preserve working memory and opportunities to issue I/O for commits, Flush, and essential reclamation.

On failure or effective cancellation, return unused reservations and request cancellation of outstanding I/O where safe. Preserve operations needed to determine the commit outcome or recover the database. Only after the underlying operation stops accessing the resources may the execution release the associated handle references, drop pins, free or reuse buffers, and return capacity for memory actually freed. By the end of cleanup, the execution has released its memory and pins and removed its temporary files.

### I/O observability

By default, aggregate logical request counts and requested bytes, cache hits, bytes actually transferred by the backend, queue and execution times, errors, and cancellations by database and purpose. Execution plan analysis provides per-query summaries. Trace individual requests only on demand for diagnostics.

### Background maintenance for native storage

Cellar sets storage maintenance policy. The Runtime schedules maintenance tasks and charges their resource use to the budgets shared with foreground requests.

| Operation | Responsibility |
| --- | --- |
| Flush | Cellar persists data from write buffers to local storage. Committed changes become visible without waiting for a flush. |
| Compaction | Rewrites existing data to improve the physical layout. It can run through a Pipeline without SQL planning. |
| Checkpoint | Records durable state from which the catalog and data can recover consistently, shortening restart recovery. If using a WAL, Cellar may reclaim the WAL covered by the new checkpoint only once that checkpoint is usable for recovery. |
| GC (garbage collection) | Reclaims obsolete versions and storage space. It runs as an ordinary Runtime background task and requires no Pipeline. |

**Compaction changes only the physical layout.** Publishing a new layout must preserve changes committed while compaction was running. The same snapshot must yield the same logical results across the switch, and existing readers must be able to continue.

The Transaction Manager establishes a safe reclamation boundary based on the historical snapshots that must be retained. The Catalog reclaims old definitions and Cellar reclaims physical data, including old files. A resource may be released only when retained snapshots, active references, valid layouts, and crash recovery no longer require it.

## 6. System tables and diagnostic logs

Each Engine manages one reserved `system` database through DatabaseManager. The Engine controls its lifecycle. Users have read-only access. Built-in views expose system tables through stable SQL schemas using the same `database.schema.table` namespace. The first release exposes only data from the local Engine and retains node identifiers and Query IDs for future aggregation across nodes.

### Data sources and access control

| System table contents | Source and read path |
| --- | --- |
| Databases and their objects | MetaStore supplies database registrations. Each database’s Catalog supplies object metadata. |
| Running queries and resource use | The Engine and Runtime supply live snapshots with sampling timestamps. |
| Configuration and metrics | Read current values from the components that manage settings or collect metrics, including I/O metrics by database and purpose. |
| Query history and detailed Profiles | Scan internal native tables for committed records visible to the transaction’s read view. |

A Table Function takes a snapshot from the component responsible for each virtual object, avoiding a separate copy of the source data. Virtual objects and history tables both use PhysicalTableScan and support ordinary SQL filters, projections, aggregations, and joins. Neither a dedicated Virtual Table Provider nor a special scan operator is needed.

Catalog views filter objects by privilege. Across sessions, the same database account can see its own running queries and historical summaries. Monitoring other accounts, viewing sensitive SQL and parameters, reading detailed Profiles, and cancelling other users’ queries each require separate authorization. Direct access to underlying functions or internal tables must enforce the same restrictions.

### Writing, recovering, and retaining history

The same Query ID links a running query to its historical summary and detailed Profile. By default, the Engine records only summaries. It collects detailed Profiles on demand. The Engine manages a bounded buffer. The System Log Writer batches records in the background and commits them through the general Table Writer in an independent internal transaction. Log writes and cleanup tasks exclude themselves from logging.

**User commits never wait for diagnostic logs to reach durable storage.** History becomes visible to new read views only after the internal transaction commits. When the buffer fills, the Engine may drop records but must count dropped records and prioritize summaries of slow and failed queries. Uncommitted batches may be lost in a crash. Diagnostic logs provide neither transaction recovery nor a reliable audit trail.

New internal persistent tables use the native database’s default TableStorage. On restart, existing tables reopen using their persisted storage identifiers and locations. System tables have no dependency on a specific Cellar version. Committed history that survives retention cleanup remains readable across restarts. Degraded startup is allowed only when the fault is confined to diagnostic history. User databases and live system tables remain available. The service must clearly indicate unavailable history or gaps in the records.

Each diagnostic log category has a configurable retention period and storage budget. Exceeding the budget can trigger early deletion of older details first, followed by summaries starting with the oldest. Cleanup uses the general retention and safe reclamation mechanisms for native tables. Physical reclamation still requires all conditions on snapshots, references, and recovery to hold. Retention applies to user tables only under an explicit policy.

## 7. Boundaries for future extensions

Single-node queries, writes, and recovery run independently of distributed infrastructure. The design preserves the following boundaries for future distributed execution.

- Physical plans remain separate from per-execution state. Stable database and object identifiers, table definition versions, and read views must be transferable across nodes without relying on process-local addresses.
- Exchange can transport batches between nodes in a format independent of the in-process layout. Participating nodes must use a consistent read view and agree on a single commit or rollback outcome for writes across nodes. Retries must preserve the original read view and check the commit outcome before repeating a write to avoid duplicate publication.

Separating compute from storage remains a future direction. Cluster topology, leader selection and responsibilities, the shared storage design, and whether recovery from S3 alone is possible remain open questions.

Future persistent user-defined functions (UDFs) will belong to the Catalog of their owning database and use the lookup, binding, execution, and plan invalidation rules in section 2. If overloads can be added or removed dynamically, dependency checks must cover candidates that could change resolution. For example, an `INTEGER` argument might initially bind to `f(BIGINT)` through an implicit cast. Adding `f(INTEGER)` requires rebinding even though the original definition is unchanged.

## 8. First-phase acceptance on a single node

Run acceptance tests against one standalone service process. The first release does not require highly concurrent transactions across multiple tables or full replication of legacy interfaces.

1. **Correctness and recovery.** Access the same table by its three-part name from multiple sessions and verify that the database opens on demand and sessions reuse its handle. Test incompatible cross-database writes, cancellation before commit, and lost responses. Check every affected table against the transaction decision to rule out partial publication. Also run the query execution and native database scenarios below.
2. **General-purpose OLAP and write fairness.** Run large scans, joins, and aggregations alongside interactive queries. Test appends only, updates by primary key only, and a mix of both. Record sustained write throughput, P95 and P99 latencies for commits and each query class, peak memory usage, and failure rate. Track waits and completions over successive intervals for writes, short queries, and long queries. Report results separately when updates concentrate on a few primary keys.
3. **AI agent observability.** Continuously ingest traces, spans, and events from model and tool calls. Run concurrent queries to verify complete call chains by trace ID and check latency percentiles, error rates, token usage, and costs over time windows. Measure the delay from ingestion to query visibility and verify that fresh read views reflect newly committed data.

### Query planning and execution acceptance scenarios

| Scenario | Procedure and expected result |
| --- | --- |
| Namespaces and ambiguity | Create a table and attempt to create a view of the same name in the same schema. The latter must fail. Let `x` denote both a database and a schema and create `orders` on only one side. Verify that `x.orders` is ambiguous and that a three-part name selects the intended table. |
| Cross-database lookup and creation | Use the `sales.reporting,archive.raw` example in section 1 to verify read, write, and creation targets. Leave a matching table only in the default schema of `archive` and verify that `archive.orders` does not fall back to that table. |
| Temporary tables and plan reuse | Have two sessions access a persistent table. In the first session, prepare a query, then create a temporary table with the same name and layout. Execute the query again and update by unqualified name. Only the temporary table should be read and updated. The second session and explicit three-part references still access the persistent table. Drop the temporary table and verify that the next execution reads the persistent table again. |
| Catalog dependencies and recreation | Drop a table and recreate it under the same name in one transaction. Test rollback and commit separately. Rollback preserves the original identity and dependencies. After commit the new table has a new identity, and cached plans cannot reuse the old binding. |
| Self-join and projection reordering | Use the [self-join in section 2](#from-sql-to-a-physical-plan) to look up employee 7 and manager 3, keeping the output fixed at `e.id, m.id`. Swap the intermediate projection columns and verify that both runs return `(7, 3)`. Inject a stale position mapping and verify that planning corrects or rejects it before execution despite the matching types. |
| [Shared built-in functions](#functions) | In one Engine, have two sessions use attached databases A and B respectively. Verify that calls with the same signature bind to the same built-in definition. Switch the first session to B, then detach A. After each step, verify that the second session still binds to the original definition and processes multiple Chunks without repeating the name lookup. |
| Aggregates and windows | Use `2, NULL, 3` in one partition. Verify that `SUM(x)` returns `5` and `SUM(x) OVER (PARTITION BY k)` returns `5` for each of the three rows. Check that both calls share the aggregate definition and that `rank` binds to a dedicated window function. |
| Overloads and type inference | Register the same test candidates in two orders. Cover an exact match, an implicit cast, ambiguity, and no match. Verify that the first two cases yield identical signatures, casts, and result types across orders. Both error cases must report the corresponding diagnostic at binding time. |
| Function optimization and state isolation | Project two calls to the same zero-argument test function declared volatile. Execute the same prepared statement repeatedly. Each completed run over 3 rows must invoke the function 6 times in total. Cancel one run midway and verify that the next run starts with fresh function state. |
| Prepared statements | Invalidate a plan dependency. Verify that execution can proceed after rebinding with unchanged contracts. Change the parameter and output contracts in separate runs and check that each change requires preparing the statement again. Reuse the same plan with different parameters, cancel one run midway, and verify that no state leaks into later results. |
| Execution dependencies and reclamation | Delay one of two Pipelines sharing the build Sink of a hash join. Verify that probing starts only after both Pipelines finish and the build side completes Finalize. Keep an I/O operation that accesses shared state in flight. Check that the state remains valid through the last access and can then be reclaimed while the query is still running. |

### Transaction management acceptance scenarios

| Scenario | Procedure and expected result |
| --- | --- |
| Per-database snapshots and read-your-writes | Read A in an explicit transaction. Have another session commit appends to A and then B. Verify that the original transaction still sees the old contents of A but sees the new row on first reading B. Correct an existing row in A. Point lookups and scans must see only the corrected version, while other sessions still see the old value. Fresh snapshots see the correction after commit. |
| Single persistent write target | Copy data from A to B and modify another schema in B. Verify atomic commit. In a new transaction, modify a temporary table and write to B, then attempt DDL in A. Verify that the DDL has no effect and that both the changes to B and the temporary table roll back. |
| Row conflicts and unique keys | Update different columns of one row from two sessions using SQL and batch writes respectively. Keep the first write claim active and verify that the second fails immediately. Both can commit when targeting different rows. At most one concurrent upsert of the same new key commits. The engine does not replay the conflicting request. |
| Definition validation | In separate runs, read a table or stage a write under an old snapshot, then have another transaction add a nullable column and commit. The reader can continue, but the write against the old definition must fail. Repeat with compaction alone and verify that a layout change by itself causes no write conflict. |
| Failure and early reclamation | After a write in an explicit transaction, trigger a binding error or cancel execution. Leave the connection idle. Verify rollback starts and releases write claims and snapshots once safe while ordinary SQL remains blocked. End with `ROLLBACK` and `COMMIT` in separate runs. Both return to `Idle`, and the latter explicitly reports that nothing committed. |
| Commit and acknowledgment | Pause after durable commit and before publication. A fresh snapshot must not see the change. Crash at this point and verify that recovery applies catalog and data changes together exactly once. Separately, drop the response and disconnect after publication. Verify that the commit is neither undone nor replayed. |
| Local WAL option (if adopted) | A single commit on an idle database starts synchronization without waiting for a batch. Stall one synchronization and submit several requests. After resuming, verify that ready transactions share the next synchronization and that conflicting writes cannot both succeed in the same group. |

### Native database acceptance scenarios

| Scenario | Procedure and expected result |
| --- | --- |
| Batched writes by primary key | Run the same appends and corrections by primary key from identical initial states using plain SQL and the client batch API (a SQL write statement with an external batch stream). Mix existing and missing keys in the correction batch without supplying physical locations. Verify corrected values for matches and confirm that only Upsert inserts missing keys. Compare conversion results, constraint errors, conflict handling, and table contents after commit or rollback. Trigger a constraint violation in the last batch and verify that no earlier batch was published. |
| Snapshots and reclamation | Keep report A’s initial snapshot open. Rename the amount column and correct the first order, then commit and run GC. Report A must still read 100 and 50 yuan under the original column name. A fresh query must read 80 and 50 yuan under the new name. Verify that old resources are released only after all reclamation conditions hold. |
| Concurrent compaction | After compaction selects its inputs and before it publishes the new layout, commit the dashboard example’s correction and append in sequence. Check report A and fresh queries both before and after publication. Report A must always read 100 and 50 yuan. Fresh queries must read 80, 50, and 20 yuan, with each key appearing exactly once. |
| Crash recovery | Create and populate a table in one transaction. In separate runs, terminate the process before the commit decision and immediately after acknowledgment. On reopen, the table must be absent in the first case and have its complete definition and data in the second. Also simulate crashes during a checkpoint and during publication of a compacted layout. Verify that Cellar retains the previous recovery materials until the new checkpoint is recoverable and that each acknowledged correction and append appears exactly once. |
| Unknown commit outcome | Inject a storage failure at commit, such as a WAL synchronization error. Test both a committed and an uncommitted transaction with the outcome initially indeterminate in both cases. Verify an “outcome unknown” response, retention of recovery materials, no automatic retry, and suspension of writes and new transactions in the affected database. Verify that existing read-only queries can finish with an isolated fault and verified safety, that reads stop if safety is uncertain, and that independent databases remain available. Failed validation must prevent reopening. After successful recovery and validation, verify that the entire transaction took effect exactly once or had no effect, respectively. |

### Memory, cache, and I/O acceptance scenarios

| Scenario | Procedure and expected result |
| --- | --- |
| Reservation, allocation, and growth | Reserve 4 MiB and allocate it in full. Verify that the available budget falls by only 4 MiB. Attempt to grow to 6 MiB, first denying and then granting the additional 2 MiB. Usage must stay at 4 MiB after denial and reach 6 MiB after approval and growth. Freeing the buffer restores the budget. |
| Exclusive buffer transfer | Transfer an exclusive buffer from A to B. First give B insufficient capacity and verify that A retains the buffer and the full charge. Then give B enough capacity and verify that ownership and the charge move to B together. Total Engine usage must stay unchanged throughout both attempts. |
| Backend capabilities | Open the same local file by path and by URI and compare read results. Simulate missing required read, write, and durability capabilities separately. Verify rejection without creating, truncating, or modifying files. |
| Block identity and replacement at the same path | Reuse a block number with different contents across databases, files within one database, and physical versions of one file. Replace a native file at the same path while an old read is in flight. Existing queries and the late read must still see the old version. New read views must see only the new one. Check cache hits and rereads after eviction for the correct database, file, and version. Release the old file only when all reclamation conditions hold. |
| Cold and warm scans and read amplification | Fix the data and query. Test with an empty and a warmed shared block cache. Verify identical results and no corresponding backend reads on hits. Record throughput and latency. For each scan, calculate read amplification as actual backend bytes read divided by logical bytes requested for reads. Trigger Spill and, if using a local WAL, log writes. Verify that these operations bypass the shared block cache and count against I/O and memory budgets. |
| Observability coverage and overhead | Under a repeatable workload, compare summaries by database and purpose, per-query summaries, and request traces. Check request counts and bytes, cache hits, backend bytes transferred, queue and execution times, and counts of injected errors and cancellations. Compare throughput and latency with instrumentation disabled, default aggregation, and tracing enabled. |
| Slow reads and wakeups | With a single compute thread, delay a read after a cache miss in query A. Query B hits the cache and must finish while A waits. Release the read and verify that A resumes exactly once, with no missing or duplicate batches. Repeat with completion coinciding with suspension and check for a lost wakeup. |
| Shared cache block | Query A pins the same 8 MiB block twice and B pins it once. The block occupies 8 MiB in the Engine and counts as 8 MiB against each query’s pin limit. As A drops its pins, its count stays at 8 MiB after the first release and falls to 0 after the second. B can still read the block. Once B drops its pin, the block is eligible for eviction. Only freeing it returns 8 MiB to the budget. |
| Reclamation across queries and commit progress | Run continuous writes and count successful commits over successive intervals. Constrain memory so a request from query A causes an operator in query B to spill at a safe point. Record when B returns capacity and when A receives its grant. Verify that A receives it only after B has returned enough to cover the shortfall, both queries produce correct results, and commits keep progressing. Repeat with insufficient reclaimable memory. Verify that the request is throttled or rejected within a bounded time and committed data remains intact. |
| Idle capacity and query contention | Run a large query alone and record the idle capacity it borrows, its wait time, and rows processed. Once it has borrowed memory, introduce a steady stream of short queries and concurrent writes to create memory contention. Verify that the large query faces limits on further growth and participates in reclamation when it exceeds its current share. Track waits for both query classes over successive intervals. Rows processed by the large query, completed short queries, and successful commits must all keep increasing. |
| Memory and I/O contention | Run concurrent read-ahead and writes across attached databases. Exhaust available memory and I/O concurrency in separate runs. Verify that requests start only when both resources are available and that neither is held for extended periods while waiting for the other. Sustain pressure and verify that read-ahead shrinks before upstream backpressure takes effect. Both queued and concurrent requests must stay bounded. Check that concurrency adjusts, managed memory including I/O buffers stays within the Engine’s total budget, and commits, Flush, and essential reclamation continue to complete. |
| Cancellation and temporary I/O failure | Delay completion of a Spill write and cancel the query during the write. Until the underlying operation stops accessing the buffer, verify that the file handle stays valid, the buffer remains charged, any related pins remain in place, and the buffer is neither freed nor reused. Verify that a late completion cannot restart the cancelled task. In a separate run, inject a temporary file write error. After each query exits, check that it leaves no reservations, execution memory, block pins, or temporary files. Other queries can still read shared blocks, and later requests can reuse the returned capacity. |

### System table and diagnostic log acceptance scenarios

| Scenario | Procedure and expected result |
| --- | --- |
| Unified queries | Query `system` views by three-part name. Check catalog entries, settings, metrics, and sampling timestamps for live state. Join a live snapshot with history, filter, project, and aggregate the results. Verify the results and check that the plan uses PhysicalTableScan. Attempts to modify or detach `system` must fail. |
| Sessions and privileges | From a second session under the same account, obtain the Query ID of a running query and find its summary by that ID after completion. Run with detailed collection off and on. Only the latter produces a Profile. Switch accounts and check that inaccessible objects are hidden. Grant monitoring, sensitive content, Profile, and cancellation privileges one at a time. Each grant must enable only the corresponding action, even with direct access to underlying functions and tables. |
| Asynchronous diagnostic logging and overload | Pause the System Log Writer and commit a user write. A fresh read view must see the data while the history entry is still absent. Run a mix of ordinary, slow, and failed queries until the buffer overflows. Resume the writer and reconcile committed history and drop counts against the submitted Query IDs. Verify that gaps are reported, summaries of slow and failed queries take priority, and logging and cleanup produce no recursive entries. |
| Restart and fault isolation | Verify that new history tables use the native database’s default TableStorage. Force the process to exit with one committed batch and one awaiting write. Simulate a change in the storage default and restart. Verify that the original storage identifiers and locations recover the committed records. The pending batch may be lost. Separately, prevent only diagnostic history from opening. The service must report unavailable history, allow reads and writes on user databases, and serve live system tables. |
| Retention and safe reclamation | Keep a read view of history open. Trigger expiry and budget pressure separately. Check that expired records disappear from new views and that early cleanup removes older details before the oldest summaries. The old view must remain readable. Space can be released only when reclamation is safe. User tables without a retention policy must be unaffected. |

### Proposed single-node benchmark methodology

**BrewDB aims to run queries at least ten times as fast as DuckDB on a single node (≥10×) with the same hardware, data, and test conditions. This target is unverified.** The following measurement approach is a proposal.

- Pin both versions and configurations, the data, and the full query sets. Use the same machine and identical CPU, memory, and I/O budgets. Match query semantics, timing boundaries, warmups, and repetition counts. Compare cold and warm runs separately at each concurrency level. Verify result correctness first.
- For each query, divide DuckDB’s median elapsed time by BrewDB’s. Take the geometric mean of all query ratios separately for TPC-H, ClickBench, and the agent query suite. Each suite must reach ≥10×. Retain every query’s samples, median, interquartile range, and failures. No query may be omitted. A failed query or incorrect result prevents the suite from passing.
- For mixed agent workloads, hold write pressure and visibility requirements constant and compare queries over the same visible data. Report sustained ingestion throughput and P95 and P99 write and query latencies separately. Evaluate throughput and latency independently.

**The regression criterion against the original `main` branch applies independently.** Pin both the baseline commit on BrewDB’s original `main` branch and the candidate commit. Use default production settings and identical hardware, data, and test conditions for separate single-threaded and multithreaded tests. For each TPC-H and ClickBench query, alternate runs of the baseline and the candidate. Retain samples, failure records, medians, and interquartile ranges. An aggregate score cannot offset a reproducible regression in any query. Mark results as pending verification wherever noise remains a possible explanation.
