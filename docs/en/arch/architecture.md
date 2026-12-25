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
    +--> DatabaseManager <---------> MetaStore (registry and commits)
    |         |
    |         +-- manage ----------> system (read-only for users)
    |         +-- open or reuse ---> AttachedDatabase (native)
    |                                  |
    +--> Transaction Coordinator ----> | Transaction Manager
    |                                  |
    +--> Query Engine ---------------> | Catalog --> shared MetaStore
         |         |                   |
         |         | <===== read ===== | Cellar
         |         | ===== write ====> |    |
         v                                  v
  Runtime (shared by all sessions and attached databases)
    Worker Pool, Memory Manager, Buffer Manager, I/O Manager
```

DatabaseManager looks up names, stable database IDs, and locations in the local MetaStore. It opens or reuses attached databases on demand. Startup requires neither opening every database nor deploying a separate metadata service. The Engine shares one atomic write domain in MetaStore, with key prefixes based on stable database IDs. The single-database limit on persistent writes still applies.

**The namespace has three levels, `database.schema.table`.** For `sales.public.orders`, DatabaseManager resolves `sales` using the registry and either opens the database on demand or reuses an existing handle. The Transaction Coordinator pins the transaction’s read view for that database. The Query Engine uses that database’s Catalog to bind `orders` in the `public` schema. During execution, operators read batches directly from Cellar or write them directly to it. Neither the Catalog nor the Transaction Coordinator forwards individual batches.

| Component | Responsibilities |
| --- | --- |
| MetaStore | Persists the Engine registry and each native database’s authoritative commit records. The Catalog resolves published table references by database version. |
| DatabaseManager | Manages the reserved `system` database and attached databases. Handles attachment and detachment, opens databases on demand, reuses handles, resolves database names, and keeps references valid while in use. |
| Transaction Coordinator | Enlists databases and pins their read views on demand, checks the persistent write target, and coordinates commit and rollback. |
| Query Engine | Builds and executes physical plans for queries and writes. Its operators read and write storage directly. |
| Runtime | Schedules tasks across sessions and attached databases. Manages the Worker Pool, memory, and I/O resources shared within one Engine. |
| FileSystem | Selects a backend through a common entry point for paths and URIs, checks capabilities for the intended use, and performs I/O through bound file handles. |
| Transaction Manager | Implements the Transaction Protocol within a native database. Supplies the database’s read view, checks for conflicts, and makes a single commit or rollback decision for catalog and data changes. |
| Catalog | Resolves names, manages object IDs, constraints, and dependencies, builds table definitions from versioned Cellar metadata, and publishes database changes through MetaStore. |
| Cellar (native storage) | Defines the native table format, persists table metadata, data, and indexes, and provides scans, keyed access, writes, and physical maintenance. |

**An attached database is a first-class unit of extension.** Each database owns or delegates its catalog, transaction protocol, and storage. Sharing a Runtime leaves each database’s commit boundary intact. The first release allows cross-database reads and limits persistent writes to one attached database per transaction.

Persistent tables in a native database use Cellar. The Transaction Manager, Catalog, and Cellar are peers. The native database coordinates logical and physical changes for DDL. Cellar table metadata is authoritative for the schema. The Catalog exposes the corresponding SQL definition for the same version, as described in section 6.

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

### MetaStore persistence and recovery

In the first release, MetaStore runs embedded inside the standalone service process without an external metadata service. L1 constrains it to a narrow storage contract: ordered prefix reads, atomic batched conditional writes, durable sync, and safe checkpointing. L2 selects the embedded storage engine. At most one Engine process may open the MetaStore in a data directory for writing at a time under an exclusive lock to prevent concurrent metadata corruption.

MetaStore strictly separates two domains:

| Domain | Contents | Corruption and recovery semantics |
| --- | --- | --- |
| Authoritative domain | Engine database registry, User and Token authentication records, and per-database prefixed atomic commit records (catalog changes and Cellar table metadata references for affected tables) | Fail-closed. Corruption of the Engine registry prevents startup. Failure to validate a database’s authoritative records or their Cellar references blocks reopening that database without affecting other healthy databases in the same Engine. |
| Derived cache domain | Versioned table definitions and coarse statistics cached by the Catalog | Acceleration only. May be dropped safely and rebuilt losslessly from committed Cellar table metadata on reopen or access. |

Each native database maintains its own monotonic commit versions and conflict validation independently, retaining commit history covering its active snapshots. When the backend supports group commit, ready transactions share only durable sync without coupling validation across databases. Once the Transaction Manager advances a database’s safe reclamation watermark, MetaStore may prune older entries before that watermark, while preserving the latest active baseline reference for every table and catalog object so unchanged cold objects are never lost. Reclamation follows a strict one-way order: logical references retire from new snapshots and history behind the watermark, and only after no protected snapshot or recovery point requires them may Cellar GC delete physical files.

### Service access, authentication, and shutdown

The Server drives asynchronous network I/O, connection and handshake limits, protocol framing, and control messages independently, delegating heavy encoding/decoding and SQL planning and execution to the Engine Runtime. Unauthenticated connections must not consume Engine sessions or execution budgets. The first phase defers complex query admission queuing while keeping basic resource caps, backpressure, cancellation, and transaction cleanup. One long-lived TCP connection maps to one Session sharing an identifier and executing requests serially within the session, with concurrency across connections via connection pools. Every request and execution uses a unified `Query ID`.

- **Protocol coverage and observability ingestion.** BrewTap V1 reuses `brew-vector` Chunk/Vector serialization (governed by the negotiated protocol version and capabilities). Each Query or Prepare accepts a single SQL statement, Execute runs once returning at most one result set, and each request allows unidirectional data streaming only (combining external streaming input with `RETURNING` is rejected before execution), while bidirectional control messages remain allowed. Flow control uses bounded buffers counted in the global memory budget plus TCP backpressure. On mid-upload cancellation or failure, `Cancel` / `StopInput` drains in-flight input within byte and time bounds to reuse the session once framing and transaction state are clear, closing the connection otherwise. PG Wire covers Simple and Extended Query, prepared statements, `CancelRequest`, and minimal validated compatibility catalog views, deferring `COPY` streams. AI agent observability ingestion uses BrewTap clients or external collectors rather than a built-in OTLP endpoint in the first release.
- **Listeners, security, and user management.** BrewTap, PG Wire, and read-only Ops HTTP use separate listeners enabled independently by configuration. BrewTap supports direct TLS wrapping, while PG Wire uses standard `SSLRequest` TLS upgrade; enforcing TLS for remote connections and API Tokens is supported. Ops HTTP is strictly read-only, exposing only liveness/readiness probes and metrics sourced from the same Engine/Runtime data as `system`; all management operations go through authenticated SQL sessions. The first phase targets a single trusted team: the Engine manages Users (SCRAM-SHA-256 passwords and account-bound API Tokens) with a pluggable authorization boundary reserved; ordinary users share read/write access to business tables and see their own queries, while user/token administration, cross-account diagnostics, sensitive details, and cancelling other users’ queries require admin or separate authorization.
- **Timeouts and graceful shutdown.** A request deadline covers admission, execution, and data transfer. On shutdown signal, the Server stops accepting new connections, marks readiness unavailable, drains in-flight requests within a grace period, cancels remaining abortable work after timeout, and waits for commits already in progress to resolve and persist before closing MetaStore and handles. Unknown commit outcomes must never be reported as rolled back.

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

Logical and physical stages **share one expression node definition**, distinguishing logical column bindings from physical input column positions and validating references at their respective stages. All queries and writes—including primary-key point lookups and batch writes—**execute uniformly through Pipelines** with no separate ShortCircuit mode; simple lookups and batch writes compile to a single lightweight Pipeline sharing scheduling, cancellation, memory accounting, and observability.

### Optimizer, statistics, and runtime cooperation

**Statistics tiers and lifecycle.** The kernel strictly separates pruning evidence (which must match the active read view and may never be stale) from cost-estimation statistics (which may lag and fall back safely to conservative defaults). Cellar generates file-level basic statistics natively when writing Vortex files (row count, null count, min/max, column widths, and a mergeable lightweight NDV sketch) and merges them incrementally into table and partition statistics via the Data Manifest and compaction. Advanced statistics such as histograms and Top-K are collected asynchronously in the background or via explicit `ANALYZE` and loaded on demand. Missing or pending statistics never block commits or queries.

**Staged logical optimization and controlled shared materialization.** The logical optimizer runs a deterministic rule pipeline followed by dedicated cost-based join ordering: normalization, constant folding, and general correlated subquery unnesting (rewriting correlated subqueries into Semi, Anti, Mark, or Delim joins); projection and predicate pushdown, equivalence class propagation, and Limit/TopN pushdown; statistics-based cardinality estimation and selection of a single logical join tree; and post-processing to remove redundant sorts and projections. Single-reference CTEs inline by default so pruning and pushdown pass through. Multi-reference CTEs and shared unnesting subplans (such as `DelimJoin`) use a **controlled shared materialization boundary**, where the optimizer chooses inlining or materialization by cost or explicit `MATERIALIZED` / `NOT MATERIALIZED` hints. Physically, materialization is a per-execution spillable shared Sink reclaimed once its last consumer finishes per section 5, with no cross-query result caching.

**Runtime cooperation (Runtime Filter and dynamic TopN).** The Physical Planner can schedule two toggleable, pure-acceleration dynamic pushdown paths:

1. **Runtime Filter (dynamic join filtering).** When a Hash Join build side completes Finalize, it publishes compact filters (such as min/max bounds, small key sets, or Bloom filters) pushed down to probe-side scans or filters, potentially crossing inner joins to reach base fact scans. Because PipelineSchedule starts probing only after Build Finalize, filters are naturally ready before probe scans begin and directly drive `TableStorage.prune` and Vortex Reader file/Part pruning and early row filtering.
2. **Dynamic TopN pruning and ordering.** Once a TopN operator fills `N` rows, it feeds its monotonically tightening heap boundary back to scans to skip files or Parts that cannot enter the top `N`. Cellar may order splits using file min/max statistics to tighten bounds faster. Global sorting can be skipped or replaced by ordered merging only when all candidate files are provably compatible in order and disjoint in key ranges.

Dynamic filters must be conservative over-approximations (never producing false negatives) and never replace exact join matching or NULL and outer-join semantics. They disable automatically when build cardinality is too large, exceeds memory budgets, or shows poor selectivity, falling back to normal execution.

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

### External data sources and file interoperability

External files such as Parquet and CSV integrate into the unified Pipeline through Table Functions and `PhysicalTableScan`, without requiring a full AttachedDatabase or Catalog. The output schema is fixed at binding time from explicit declarations or file metadata and samples. Parquet supports column pruning, Row Group statistics pruning (including Runtime Filter pushdown), Morsel-parallel scanning, and direct decoding to `brew-vector`. CSV supports column pruning and parallel chunk splitting where quoting and newline semantics permit. All external file reads and writes go through `FileSystem`, the I/O Manager, and the Memory Manager in section 5 under shared budgets and cancellation, while **bypassing the native shared block cache**.

External imports reuse normal `INSERT ... SELECT` write Pipelines, type conversions, constraint checks, Sort Order enforcement, and single-database atomic commit. External exports (`COPY (...) TO`) run through a file write Sink outside MetaStore transactions and crash recovery; on failure or cancellation they clean up incomplete output on a best-effort basis without promising cross-system atomic commits with database writes. External files are outside BrewDB MVCC: concurrent external modification, truncation, or deletion during a scan offers no repeatable-read guarantee, and corrupted or inconsistent data must fail explicitly.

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

1. **Prepare and validate.** Cellar finishes the required flushes and ensures that immutable data, deletion information, synchronous indexes, and table metadata needed for recovery are durable. The Transaction Manager completes final validation and protects the result until the decision takes effect. A definitive failure rolls back the whole transaction.
2. **Record and publish.** In database commit order, the Catalog atomically records catalog changes and version references for all affected tables in MetaStore. This database commit record alone establishes the outcome. The native database exposes all changes together to new read views. Recovery completes publication if the process crashes after the record becomes durable but before read views advance.
3. **Acknowledge commit.** Acknowledge the commit only after publication. Fresh snapshots in the same Engine then see that commit or a later change. High-rate ingestion follows the same rule. Statement completion inside an explicit transaction does not confirm commit.

Read-only transactions require no durable writes. Cellar maintains no separate transaction write-ahead log (WAL). The MetaStore backend provides durability. With group commit, it syncs immediately when idle and can share a sync among ready transactions under load. Each transaction retains independent validation, a separate decision, and its own private data files.

The first release must recover every acknowledged commit. It defers acknowledgment on receipt or enqueue alone. Indeterminate outcomes follow the failure handling below.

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
- **Process crash in durable mode.** DatabaseManager reopens the registered database. The Catalog recovers committed version references from MetaStore. Cellar validates and loads the corresponding metadata and file references. Directory listings and file timestamps cannot establish commit. Keep the affected database closed if the authoritative records or dependencies cannot be validated. A crash immediately after the last acknowledgment must leave three orders for 80, 50, and 20 yuan, totaling 150 yuan.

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

### Compressed execution and late materialization

To achieve extreme single-node query performance, the execution engine uses **controlled compressed execution**, carrying compressed in-memory representations through an extensible set of physical forms owned by `brew-vector`: `Flat`, `Constant`, `Sequence`, `Dictionary` (distinguishing local and stable dictionaries from large-source `Gathered` views so kernels never fold over an entire parent table by mistake), SIMD-aligned `BitPacked`, `Rle` (optionally paired with a flat view when random access is needed), shared-arena `StringView`, `Fsst`, and nested `List` / `Struct` whose children may themselves be compressed. L2 specifies exact encoding details and thresholds.

Compressed execution obeys three architectural guardrails:

1. **`brew-vector` owns the encoding boundary.** At the scan boundary, the Vortex Reader maps aligned physical encodings zero-copy or lightly into core `brew-vector` compressed forms based on measured benefit, and simplifies overly deep cascades or non-core storage encodings into core forms or `Flat`, never exposing arbitrary file encoding trees directly to every operator.
2. **Universal `Flat` fallback and telemetry-driven specialization.** Every operator and function kernel must provide a correct canonical fallback over `Flat` (with `Selection`). Hot paths (compressed filters, RLE run-wise aggregation, dictionary-coded grouping and string/regex evaluation, packed integer comparisons and sorting) specialize incrementally based on measured wins. Lightweight fallback telemetry counts only slow-path fallbacks (zero overhead on fast paths) so benchmarks guide which combinations to specialize without combinatorial explosion. Sparse selections or mixed multi-compressed expressions may canonicalize dynamically.
3. **Two-layer late materialization and cache-pin detachment.** Scans evaluate static and Runtime Filter predicates first to build a `Selection` before fetching projected columns, and row-wise operators propagate `Selection` to defer compaction. Compressed Vectors borrowing shared cache blocks obey per-query pin limits in section 5 and detach from cache pins before entering long-lived materialization structures (Hash Table payloads, Sort/CTE buffers, or Spill).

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

### Heavy operator parallelism and spill boundaries

Heavy stateful operators (Hash Join, Hash Aggregation, Sort, Materialized CTE, and similar operators) use **partitioned parallelism aligned with Spill**: PipelineTasks buffer in Local State partitioned by hash or range to avoid global locks across cores, merge or build per partition in parallel, and under memory pressure or budget limits spill cold partitions at partition granularity to operator-private temporary files (via the I/O Manager, bypassing the shared block cache), reading partitions back or performing multi-way merges afterward. Entering internal materialization or Spill converts data into compact managed layouts and releases shared cache-block pins. Small build sides, low-cardinality direct-array aggregation, and bounded `TopN` keep lightweight in-memory fast paths without heavy partitioning overhead.

First-release Spill coverage for core stateful operators is:

| Operator | First-release Spill boundary | Notes |
| --- | --- | --- |
| Hash Join | Required | Spill by hash partition and probe in batches, preserving outer-join match state. |
| Hash Aggregation (including `DISTINCT`) | Required | Spill intermediate aggregate states by hash partition and merge per partition. |
| Sort (global `ORDER BY`) | Required | Write sorted runs to temporary files and merge via external multi-way merge. |
| Materialized CTE / Delim buffer | Required | Sequential block spill so shared materialization stays within large-query budgets. |
| TopN (`ORDER BY ... LIMIT N`) | No separate Spill | Bounded small `N` uses local heaps and global merge; above threshold, the planner degrades to `Sort + Limit` using external sort. |
| Window | Uses external Sort for partitioning; no intra-partition Spill yet | Partitioning and ordering reuse external sort; oversized single-partition frame buffers stay bounded by memory limits and fail cleanly if exceeded, with intra-partition spill deferred. |

### File systems and I/O paths

FileSystem accepts a path or URI and can bind a backend to a handle when opening a file. It checks read, write, and durability capabilities separately according to the intended use. It must reject unsupported operations before any side effects such as creating, truncating, or writing a file. The first release supports only validated local backends. Future support for reading files from object storage would imply neither support for hosting a native database there nor support for lake table commits.

**A path only locates a file.** Cached blocks, file handles, and in-flight requests in a native database must bind to the database identity, file identity, and physical version. When a new file replaces an old one at the same path, existing queries and in-flight I/O retain access to the old version. New read views use the new version. Repeatable reads are not guaranteed for external files modified arbitrarily in place.

The diagram shows local block reads, file writes, and Spill. The Runtime’s I/O Manager controls budgets, scheduling, and completion notifications for all actual file I/O. FileSystem executes requests through bound handles.

```text
Cellar block read --> Buffer Manager -- hit --> pin and return
                           |
                          miss
                           |
                           v
Cellar writes/syncs ---> I/O Manager --> FileSystem (bound handle)
                           ^
                           |
Operator Spill ------------+
```

Cellar locates rereadable blocks by physical layout and checks the Buffer Manager first. A hit pins and returns the block. Only a miss triggers a read. When Cellar writes or syncs private files or operators perform Spill I/O, the requests bypass the shared block cache but count against shared I/O and memory budgets. Bypassing the cache does not require OS direct I/O.

### I/O scheduling and buffer lifetime

A request may complete immediately or require a wait. A suspended PipelineTask retains its Local State and position within the current batch. A completion racing with suspension must never cause a lost wakeup. For each wait, the task resumes exactly once when ready unless cancelled. It consumes each batch only once. Once cancellation takes effect, a late notification may trigger cleanup only. It must never restart the task.

I/O buffers share the Engine’s total memory budget dynamically with other managed allocations. The I/O Manager bounds both queued and concurrent requests. It issues a request only when both buffer memory and I/O concurrency are available, avoiding extended holds on one while waiting for the other. Under pressure, it first cuts back on read-ahead and then applies backpressure upstream if pressure persists. Concurrency adjustments must preserve working memory and opportunities to issue I/O for commits, Flush, and essential reclamation.

On failure or effective cancellation, return unused reservations and request cancellation of outstanding I/O where safe. Preserve operations needed to determine the commit outcome or recover the database. Only after the underlying operation stops accessing the resources may the execution release the associated handle references, drop pins, free or reuse buffers, and return capacity for memory actually freed. By the end of cleanup, the execution has released its memory and pins and removed its temporary files.

### I/O observability

By default, aggregate logical request counts and requested bytes, cache hits, bytes actually transferred by the backend, queue and execution times, errors, and cancellations by database and purpose. Execution plan analysis provides per-query summaries. Trace individual requests only on demand for diagnostics.

### Native storage writes and background maintenance

Cellar sets storage maintenance policy. The Runtime schedules maintenance tasks and charges their resource use to the budgets shared with foreground requests.

| Operation | Responsibility |
| --- | --- |
| Flush | Cellar can flush private files repeatedly to release buffers during a transaction. Required writes must be durable before commit. |
| Compaction | Rewrites existing data to improve the physical layout. It can run through a Pipeline without SQL planning. |
| Checkpoint | If the MetaStore backend uses checkpoints, it retains the recovery material covered by a checkpoint until that checkpoint is recoverable. |
| GC (garbage collection) | Reclaims obsolete versions and storage space. It runs as an ordinary Runtime background task and requires no Pipeline. |

**Compaction changes only the physical layout.** Publishing a new layout must preserve changes committed while compaction was running. The same snapshot must yield the same logical results across the switch, and existing readers must be able to continue.

The Transaction Manager establishes a safe reclamation boundary based on the historical snapshots that must be retained. The Catalog reclaims old definitions and Cellar reclaims physical data, including old files. A resource may be released only when retained snapshots, active references, valid layouts, and crash recovery no longer require it.

## 6. Cellar table format and storage management

### Commit records and table snapshots

**The Catalog locates the published table version. Cellar describes its contents.** A transaction pins the database ID and commit version on first access. For each table, the Catalog resolves the most recent committed reference at or before that version and builds a TableSnapshot on demand. A commit records only changed objects and reuses unchanged references without copying a database snapshot root. Native databases call the Catalog in process. External writes go through the native REST Catalog under the same commit protocol. Writers cannot publish by placing files directly in storage.

```text
Database read view (database ID, commit version)
  +-- Catalog lookup in MetaStore
      +-- Table A -> committed Cellar table metadata
      |   +-- Schema history, partition specs, sort orders, TTL, index definitions
      |   +-- Data Manifest
      |   |   +-- File ID -> immutable Vortex file, schema, partition, order, stats
      |   |   +-- File ID -> visible Delete Vector (inline or block references)
      |   +-- Index Section
      |       +-- Primary index -> Sorted Runs -> immutable SSTs
      |       +-- Optional secondary indexes -> segments and coverage
      +-- Table B -> previously committed reference if unchanged
```

Given a retained, committed table reference and file access, a standalone reader can scan using the Cellar format alone, including column mapping and row visibility. Discovering the latest version and publishing changes require the Catalog. External reader leases and user-facing time travel are outside the first release.

The Data Manifest draws on the Iceberg v4 adaptive metadata tree (AMT) proposal to reuse unchanged branches and load candidate ranges on demand. Cellar owns statistics. The Catalog can cache versioned definitions and coarse statistics in MetaStore and load column and advanced statistics on demand. File statistics follow the manifest cache. The Buffer Manager handles finer blocks. All caches share Runtime budgets. Stale statistics may guide estimates only. Pruning requires evidence valid for the read view. Cache misses fall back to authoritative metadata. Commit validation should avoid scanning unrelated tables’ statistics.

### Files, row identity, and batch access

Each Cellar data object is an immutable `.vortex` file for one table. BrewDB’s own Vortex Reader and Writer convert directly between compressed data and `brew-vector` without constructing Vortex Arrays. Vortex Layout alone defines row groups and aligned Part ranges across columns. Upper layers use file identities and row ranges. Parts within a group have a fixed row count except for a possibly short final Part. Wide columns can split further.

**Identity is independent of location.** Tables with or without a primary key retain stable logical Row IDs, represented implicitly where possible. An update preserves identity, changes the logical row version, writes a replacement, and hides the old copy. A file ID and row offset locate each physical copy. Pure compaction moves rows without changing identity or logical version or emitting logical changes. A table-wide reverse index on Row ID is optional.

A Delete Vector (DV) identifies invalid copies by physical row offset within one file. Each committed table version directly references the cumulative DV for that version. Small DVs may be inline. Changed blocks of larger DVs can share a transaction object while unchanged blocks are reused. Readers must recover the full snapshot view with an empty local cache and overlay their transaction’s private changes.

| Access path | Responsibility |
| --- | --- |
| Scan | `TableStorage.prune` returns a ScanSplit per candidate file or range bound to the read view. Cellar skips fully invisible ranges and passes visible rows to the Reader, which combines them with pushed predicates before reading projected columns. Scan and execution filters share an ordered, duplicate-free batch Selection. |
| Key lookup | MultiGet probes transaction-local changes and snapshot indexes in batches, preserving input positions, duplicates, and misses. Writes reuse the lookup and still perform the conflict checks in section 3. |
| Column fetch | Batch Fetch groups reads by file and range under the original view and can read private rows. It materializes distinct hits within a bounded batch and uses a separate row mapping to restore order and duplicates. Physical locations stay inside Cellar. |

### Writes and indexes

Statements in one transaction share private Cellar write state per table. The Table Writer uses parallel tasks in the write Pipeline to produce files. The Runtime schedules I/O and applies backpressure. Small batches can coalesce and bulk loads can flush multiple files early. Each foreground file belongs to one transaction. Later statements see their transaction’s completed changes. Other transactions wait for publication as defined in section 3. A confirmed rollback permits safe cleanup of private files. An unknown outcome requires retaining them. Background maintenance can combine files from multiple committed transactions.

The Index Section maps index IDs to index state in the same snapshot as the data. Small descriptors can be inline and larger directories can reference immutable leaf manifests. The primary index must be complete at publication. Future vector or inverted indexes can record file coverage separately. Reads must enforce visibility and scan uncovered data as needed.

The primary index uses an LSM tree with leveled compaction. The first release splits ranges by an order-preserving byte encoding of the full key without preassigned hash buckets. Each Sorted Run contains one or more ordered SSTs with disjoint key ranges. L0 permits multiple overlapping runs. Each deeper level holds at most one run. Dedicated SSTs use sorted key-value blocks, a block index, optional filters, and a fixed-size footer. They share Runtime file I/O and block caching.

The manifest pins the SST set and lookup precedence for each active snapshot. Each key probes at most one candidate SST per run. The first matching Put supplies row identity, logical version, and location. A Delete stops the search with a miss. Leveled compaction preserves precedence and removes tombstones only when older values cannot resurface.

### Partitioning, sorting, and retention

**Partitioning is optional within a table.** The Partition Spec combines transforms defined by the format. Cellar routes rows and manages partitions automatically without requiring named partition objects. Queries can filter source columns directly. Pruning skips only provably disjoint partitions. Partition columns can be independent of the declared primary key, which remains unique across the table. A caller can correct a timestamp by key alone. Moving a row across partitions hides its old copy, writes its replacement, and updates its key location in one transaction.

**Sort Order applies per file.** When set, each new data file must satisfy the order before publication. Key ranges may overlap across files. Without a declared order, unsorted files are allowed. The manifest records each file’s actual partition spec and order. Ordering within a file cannot establish global query order. Data file ordering is independent of the primary SST order.

**TTL is independent of partitioning.** A table may specify a non-null time column and a retention interval. A row expires when its timestamp plus the interval is at or before the evaluation time for the run. For ingestion-based retention, populate an explicit column on first insert. Changing that column changes expiry. Other updates and compaction do not renew retention. Even expired late arrivals follow normal write semantics, including primary key and other constraints.

Cellar can run TTL maintenance independently of compaction with a fixed evaluation time per run. Expiry makes a row eligible for cleanup. Until publication it remains visible and occupies its key. Remove entire partitions or files when all rows qualify and use DVs for partial expiry. Each maintenance batch publishes visibility and table-wide index changes atomically. New snapshots see progress batch by batch. Remove only selected versions that still qualify. Preserve concurrent moves and appends for later evaluation. Old views remain valid. Physical reclamation follows section 5.

### Schema evolution and data rewrites

A snapshot can reference files written under different schemas, partition specs, and sort orders. These evolve independently. Compatible changes publish only metadata. The Catalog checks dependencies by stable column ID and Cellar checks storage compatibility. Changes that break key, index, constraint, partition, ordering, or TTL semantics require explicit resolution before commit. Readers map each file’s write schema to the schema of the read view regardless of rewrite progress.

| Change | First-release behavior |
| --- | --- |
| Rename, reorder, or drop | Renaming and reordering preserve column IDs. Recreating a dropped name assigns a new ID and cannot expose values of the old column. Old snapshots retain the old definition. |
| Add a column or change a default | Missing fields in older rows use the initial NULL for a nullable column or a fixed constant set at addition. Later changes to the write default affect new writes only. A stored NULL is never a missing field. |
| Type promotion | Permit only format-defined widening that provably preserves all old values and comparison semantics without a scan. Dependencies must remain compatible. Full validation, index rebuilds, or conversions of existing values require explicit migration. |
| Change partitioning or ordering | New writes follow the new rules. Prune existing files under their original specs and rely only on their actual order. A change does not automatically reorder the entire table. |

**Routine and manual rewrites share Data Compaction.** Adapt columns in selected files to the current definition and route rows to the target partitions. When ordering is required, merge compatible sorted inputs and sort incompatible ones first. Cold files can keep their old layouts indefinitely. Rewrites preserve logical results. The first release does not automate incompatible online type conversions.

Before publication the maintenance transaction validates the target definition and inputs. Update key locations only for rows that still match the original identity, version, and location. If concurrent corrections or deletes invalidate output copies, hide those copies with a DV and preserve the concurrent changes. Switch the layout, DVs, and indexes together. Even tables without primary keys distinguish identical rows. Relocation alone cannot cause user write conflicts. Discard unsafe output and retry the maintenance task when reconciliation fails.

Maintenance transactions can compact primary SSTs or repack DV objects independently by replacing references without rewriting Vortex files. Copy only DV blocks referenced by the current layout. Reclaim the whole old shared object only after all protected references are gone.

### Cellar format versions and compatibility

**The first release targets Cellar Format V1.** Each table version declares a base format version and separate capabilities required to read correctly and write safely. Schema, partition spec, sort order, database commit version, and physical Vortex, SST, and DV encodings evolve independently. Ordinary commits do not bump the table format version.

1. Reject reads and writes for an unsupported base version or missing required read capability. For example, a reader unable to interpret DVs cannot establish visibility.
2. If reads are supported but a required write capability is missing, allow reads only. Block mutations and background maintenance. Skip accelerators only when a correct fallback exists.
3. A software update leaves existing table requirements intact. An explicit per-table upgrade atomically publishes new requirements and dependencies. Recheck compatibility before commit so stale writers cannot undo the upgrade. Protected read views retain their original version. Implicit downgrade is prohibited.

## 7. System tables and diagnostic logs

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

## 8. Boundaries for future extensions

Single-node queries, writes, and recovery run independently of distributed infrastructure. The design preserves the following boundaries for future distributed execution.

- Physical plans remain separate from per-execution state. Stable database and object identifiers, table definition versions, and read views must be transferable across nodes without relying on process-local addresses.
- Exchange can transport batches between nodes in a format independent of the in-process layout. Participating nodes must use a consistent read view and agree on a single commit or rollback outcome for writes across nodes. Retries must preserve the original read view and check the commit outcome before repeating a write to avoid duplicate publication.

Separating compute from storage remains a future direction. Cluster topology, leader selection and responsibilities, the shared storage design, and whether recovery from S3 alone is possible remain open questions.

Future persistent user-defined functions (UDFs) will belong to the Catalog of their owning database and use the lookup, binding, execution, and plan invalidation rules in section 2. If overloads can be added or removed dynamically, dependency checks must cover candidates that could change resolution. For example, an `INTEGER` argument might initially bind to `f(BIGINT)` through an implicit cast. Adding `f(INTEGER)` requires rebinding even though the original definition is unchanged.

## 9. First-phase acceptance on a single node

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

### Optimizer, compressed execution, and external source acceptance scenarios

| Scenario | Procedure and expected result |
| --- | --- |
| Incremental statistics and fallback | Query immediately after writes or imports and verify basic stats and mergeable NDV are available from written files without manual `ANALYZE`. Simulate missing advanced stats or inject stale stats; verify commits and queries proceed without blocking, results stay exact, and pruning uses only read-view-consistent evidence. |
| Unnesting and controlled CTE materialization | Run queries with correlated subqueries and verify set-oriented join rewrites match reference results. Test single-reference and multi-reference CTEs (including volatile functions) to verify pushdown on inlined CTEs, single evaluation when materialized, spill under budget pressure, and early reclamation after the last consumer completes. |
| Runtime Filter and dynamic TopN | Run inner and outer joins between a fact table and selective dimensions, comparing results with Runtime Filters on and off, verifying skipped files/Parts and confirming outer joins never filter preserved rows. Run descending `LIMIT N` queries and verify dynamic bounds skip trailing files while matching full-scan results. |
| Compressed execution and fallback telemetry | Cover `BitPacked`, `Rle`, `Dictionary`, `StringView`, `Fsst`, `Constant`, and `Gathered` combined with `Selection` and NULLs; cross-check compressed execution row-for-row against forced `Flat` execution. Verify fallback counters increment only on unspecialized slow paths, materialized operators do not hold shared cache pins long term, and benchmarks confirm net gains. |
| Heavy operator Spill and unified Pipeline | Constrain memory to trigger partitioned Spill in Hash Join, high-cardinality Hash Aggregation/`DISTINCT`, Sort, and Materialized CTE with exact results; verify large-`N` TopN degrades to external sort and an oversized single Window partition reports a clear memory limit error. Verify key point lookups and external batch writes execute through the unified Pipeline with cancellation, memory, and metrics intact. |
| External files and Arrow interoperability | Scan Parquet and CSV files, verifying Parquet column pruning, Row Group and Runtime Filter pruning, parallel scans, and bypassing of the native shared block cache. Import via `INSERT ... SELECT` with atomic commit; cancel mid-`COPY TO` export and verify best-effort output cleanup without affecting database transactions. Truncate or corrupt an external file mid-scan and verify an explicit error. Run Arrow round-trip tests across supported types for schema, values, and NULLs. |

### MetaStore and server acceptance scenarios

| Scenario | Procedure and expected result |
| --- | --- |
| Authoritative isolation and cache rebuild | Drop or corrupt MetaStore’s derived cache and reopen; verify table definitions and coarse statistics rebuild losslessly from Cellar. Corrupt authoritative commit records for one user database only; verify that database refuses to open while other healthy databases and live `system` views stay available. Corrupt the Engine registry and verify startup fails closed. |
| Exclusive lock and watermark reclamation | Start a second writable Engine process against the same data directory and verify the exclusive lock rejects it. Hold an old snapshot while updating table A and leaving cold table B untouched; advance the watermark and prune history, verifying cold table B’s baseline remains intact, physical files stay until snapshots release, and reclamation runs strictly logical-before-physical. |
| Cross-protocol parity and stream boundaries | Run identical queries, prepared statements, and transactions over BrewTap and PG Wire from identical initial states and verify matching results, error classes, and session states. Reject multi-statement requests and external streaming input combined with `RETURNING` in BrewTap before side effects; verify bounded buffer backpressure stays within memory budgets. |
| Cancellation reuse and failed-transaction commit | Trigger client `Cancel` and server `StopInput` mid-upload in BrewTap; verify bounded drain preserves the connection and session when framing clears and closes the connection otherwise. Send `COMMIT` in a `Failed` explicit transaction and verify BrewTap returns an uncommitted error with `Idle`/`Aborted` while PG Wire returns a `ROLLBACK` tag. |
| Auth, read-only ops, and graceful shutdown | Verify SCRAM-SHA-256 and API Token authentication, remote TLS enforcement, and ordinary vs admin privileges, with unauthenticated connections consuming no Engine sessions. Verify Ops HTTP is strictly read-only and shares metrics with `system`. Send a shutdown signal with concurrent queries and in-progress commits; verify new connections fail, readiness flips immediately, and in-progress commits resolve and persist before exit. |

### Transaction management acceptance scenarios

| Scenario | Procedure and expected result |
| --- | --- |
| Per-database snapshots and read-your-writes | Read A in an explicit transaction. Have another session commit appends to A and then B. Verify that the original transaction still sees the old contents of A but sees the new row on first reading B. Correct an existing row in A. Point lookups and scans must see only the corrected version, while other sessions still see the old value. Fresh snapshots see the correction after commit. |
| Single persistent write target | Copy data from A to B and modify another schema in B. Verify atomic commit. In a new transaction, modify a temporary table and write to B, then attempt DDL in A. Verify that the DDL has no effect and that both the changes to B and the temporary table roll back. |
| Row conflicts and unique keys | Update different columns of one row from two sessions using SQL and batch writes respectively. Keep the first write claim active and verify that the second fails immediately. Both can commit when targeting different rows. At most one concurrent upsert of the same new key commits. The engine does not replay the conflicting request. |
| Definition validation | In separate runs, read a table or stage a write under an old snapshot, then have another transaction add a nullable column and commit. The reader can continue, but the write against the old definition must fail. Repeat with compaction alone and verify that a layout change by itself causes no write conflict. |
| Failure and early reclamation | After a write in an explicit transaction, trigger a binding error or cancel execution. Leave the connection idle. Verify rollback starts and releases write claims and snapshots once safe while ordinary SQL remains blocked. End with `ROLLBACK` and `COMMIT` in separate runs. Both return to `Idle`, and the latter explicitly reports that nothing committed. |
| Commit and acknowledgment | Pause after durable commit and before publication. A fresh snapshot must not see the change. Crash at this point and verify that recovery applies catalog and data changes together exactly once. Separately, drop the response and disconnect after publication. Verify that the commit is neither undone nor replayed. |
| MetaStore group commit (if supported) | Under no load a commit syncs without waiting for peers. Stall one sync, submit several requests, and resume. Ready transactions can share the next sync, but conflicting writes cannot both succeed. |

### Native database acceptance scenarios

| Scenario | Procedure and expected result |
| --- | --- |
| Batched writes by primary key | Run the same appends and corrections by primary key from identical initial states using plain SQL and the client batch API (a SQL write statement with an external batch stream). Mix existing and missing keys in the correction batch without supplying physical locations. Verify corrected values for matches and confirm that only Upsert inserts missing keys. Compare conversion results, constraint errors, conflict handling, and table contents after commit or rollback. Trigger a constraint violation in the last batch and verify that no earlier batch was published. |
| Snapshots and reclamation | Keep report A’s initial snapshot open. Rename the amount column and correct the first order, then commit and run GC. Report A must still read 100 and 50 yuan under the original column name. A fresh query must read 80 and 50 yuan under the new name. Verify that old resources are released only after all reclamation conditions hold. |
| Concurrent compaction | After compaction selects its inputs and before it publishes the new layout, commit the dashboard example’s correction and append in sequence. Check report A and fresh queries both before and after publication. Report A must always read 100 and 50 yuan. Fresh queries must read 80, 50, and 20 yuan, with each key appearing exactly once. |
| Crash recovery | Create and populate a table in one transaction. Crash after private files become durable but before the commit record exists. The table must be absent on reopen. A crash immediately after acknowledgment must preserve the definition and data. Crash during compaction publication and backend checkpointing (if used). Each acknowledged correction and append must appear exactly once. |
| Unknown commit outcome | Inject a storage failure at commit, such as loss of the MetaStore commit response. Test both a committed and an uncommitted transaction with the outcome initially indeterminate in both cases. Verify an “outcome unknown” response, retention of recovery materials, no automatic retry, and suspension of writes and new transactions in the affected database. Verify that existing read-only queries can finish with an isolated fault and verified safety, that reads stop if safety is uncertain, and that independent databases remain available. Failed validation must prevent reopening. After successful recovery and validation, verify that the entire transaction took effect exactly once or had no effect, respectively. |

### Cellar table format and evolution acceptance scenarios

| Scenario | Procedure and expected result |
| --- | --- |
| Version references and caches | Update two tables in one database together. Drop caches and inject stale statistics. Compare database-version reads with direct scans from retained references. Leave uncommitted files in storage and verify they cannot affect the latest version. |
| Private writes | Write repeatedly and flush early in one transaction. Verify visibility only within that transaction. Exercise duplicate primary keys across parallel tasks. Test rollback and commit separately and verify the entire outcome and file ownership. Vary batch count and size per transaction and record throughput, tail commit latency, time to visibility, and file counts. |
| Vortex and visibility | Cross-read files produced by BrewDB and a reference implementation for supported layouts and encodings. Exercise a short final Part and fully and partially deleted ranges. Compare predicate pushdown and deferred column reads with a full scan of visible rows. |
| Batch lookup and fetch | Mix duplicate and missing keys, deletes, and private updates. Verify mappings and column values. Compare lookups with scans for both old and new snapshots across compaction. Old SSTs must never resurrect deleted keys. |
| Relocation and independent compaction | Insert identical rows in a table without a primary key and delete one during compaction. Exactly one must remain. Compact SSTs and repack a DV object shared by multiple files separately. Verify unchanged data files, readable old snapshots, and reclamation only after the last dependency clears. |
| Partition routing and table-wide keys | Partition by event day with an independent event ID as primary key. Reject a duplicate across days. Correct the time across days by ID alone. Each snapshot must see exactly one row. Switch from daily to hourly partitions and compare pruning with a full scan. |
| TTL publication and reclamation | Test an unpartitioned table, whole partitions, and partial expiry. During batched cleanup append expired rows and correct an old row into the retention window. Verify occupied keys before cleanup, matching lookups and scans after each batch, and preservation of concurrent appends outside the batch and the corrected row. Retain dependencies for old snapshots. |
| Column identity and types | Add a column with initial value 1 and change the write default to 2. Before and after manual rewrite, verify 1 for old rows, 2 for new rows omitting the column, and unchanged explicit NULLs. Rename without losing values, then drop and recreate without inheriting old data. Check safe integer widening and rejection of incompatible dependencies. |
| Order evolution | Change the sort key and retain existing files. Verify that all new files follow the new order. Compact a subset and check actual file orders, globally ordered query results, and key locations without rewriting unselected files. |
| Format compatibility | Simulate an unknown version, missing required read support, missing write support alone, and an unsupported optional accelerator. Verify rejection of all access in the first two cases, read-only access in the third, and correct fallback in the fourth. Race an upgrade with a stale writer. The writer must not overwrite new requirements or affect other tables. |

### Memory, cache, and I/O acceptance scenarios

| Scenario | Procedure and expected result |
| --- | --- |
| Reservation, allocation, and growth | Reserve 4 MiB and allocate it in full. Verify that the available budget falls by only 4 MiB. Attempt to grow to 6 MiB, first denying and then granting the additional 2 MiB. Usage must stay at 4 MiB after denial and reach 6 MiB after approval and growth. Freeing the buffer restores the budget. |
| Exclusive buffer transfer | Transfer an exclusive buffer from A to B. First give B insufficient capacity and verify that A retains the buffer and the full charge. Then give B enough capacity and verify that ownership and the charge move to B together. Total Engine usage must stay unchanged throughout both attempts. |
| Backend capabilities | Open the same local file by path and by URI and compare read results. Simulate missing required read, write, and durability capabilities separately. Verify rejection without creating, truncating, or modifying files. |
| Block identity and replacement at the same path | Reuse a block number with different contents across databases, files within one database, and physical versions of one file. Replace a native file at the same path while an old read is in flight. Existing queries and the late read must still see the old version. New read views must see only the new one. Check cache hits and rereads after eviction for the correct database, file, and version. Release the old file only when all reclamation conditions hold. |
| Cold and warm scans and read amplification | Fix the data and query. Test with an empty and a warmed shared block cache. Verify identical results and no corresponding backend reads on hits. Record throughput and latency. For each scan, calculate read amplification as actual backend bytes read divided by logical bytes requested for reads. Trigger Spill and private file writes by Cellar. Verify that these operations bypass the shared block cache and count against I/O and memory budgets. |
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
