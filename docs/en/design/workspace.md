# BrewDB Cargo Workspace, Crate Topology, and Foundational Contracts

[中文](../../zh/design/workspace.md) · English

> **Scope update (2026-12-28)**  Work on `brew-vat` is on hold. In the first release, native tables use Cellar for reads and writes, and MetaStore publishes transactions atomically. The Vat dependencies, protocols, and test cases below remain for evaluation only. This scope update takes precedence for implementation and acceptance.

This is the first subsystem detailed design document for the BrewDB standalone rewrite. It translates the [Product Positioning and Design Goals (L0)](../arch/goal.md) and [System Architecture (L1)](../arch/architecture.md) into a concrete Cargo workspace layout, crate catalog, layered dependency rules, cross-layer foundational contracts, and CI static guardrails ready to guide workspace bootstrap and implementation.

## 1. Document Scope and Detailed Design Index

`docs/en/arch/` and `docs/en/design/` serve distinct architectural layers:

- **`docs/en/arch/`** records product positioning and design goals (L0) alongside component responsibilities, execution paths, consistency semantics, and acceptance criteria (L1). It remains stable over time and independent of concrete Rust crate details.
- **`docs/en/design/`** records per-subsystem detailed designs that directly guide coding, covering crate boundaries, core traits and data structures, physical formats, algorithms and thresholds, and module-level acceptance criteria.

Phase 1 plans to maintain the following 7 subsystem detailed design documents (apart from this document, the remaining 6 will be authored in subsequent design iterations):

| # | Target File | Status | Scope |
| --- | --- | --- | --- |
| 1 | `workspace.md` | Finalized (this document) | Cargo workspace crate layout, dependency topology, and foundational contracts |
| 2 | [runtime.md](runtime.md) | Finalized | Runtime, memory management, block cache, FileSystem, and I/O engine |
| 3 | [vector-engine.md](vector-engine.md) | Finalized | `brew-vector` in-memory model, compressed execution kernels, and function dispatch |
| 4 | [metastore-txn.md](metastore-txn.md) | Finalized | MetaStore framework and local persistence backend, transaction protocol, OCC, Vat hot-tier coordination, and Catalog |
| 5 | [cellar.md](cellar.md) | Finalized | Cellar Format V1, in-house Vortex reader/writer, Compaction/TTL/GC, and `brew-vat` hot-tier Flush coordination |
| 6 | `query-engine.md` | Planned | Optimizer, statistics and cardinality estimation, heavy-operator parallelism and Spill, and external format integration |
| 7 | `server.md` | Planned | Server layer, BrewTap V1 / PG Wire, authentication, and `system` observability |

## 2. Cargo Workspace Layout and Complete Crate Inventory

The BrewDB rewrite workspace consists of **21 library crates (`lib`) and 2 binary entry points (`bin`)**, strictly organized into **5 unidirectional dependency layers (Layer 0 → Layer 4)**. Higher layers may depend on lower layers and upstream crates within the same layer; lower layers must never depend on higher layers, and cycles are strictly forbidden.

### Layer 0 · Foundational Types, In-Memory Data Plane, and Execution Skeleton (Zero Heavy Ecosystem Dependencies)

| # | Crate | Kind | Core Responsibilities | Direct Internal Dependencies |
| --- | --- | --- | --- | --- |
| 1 | `brew-common` | `lib` | Strongly typed stable identifiers (`DatabaseId`, `SchemaId`, `TableId`, `ColumnId`, `FileId`, `FileSeq`, `BlockId`, `TxnId`, `CommitVersion`, `QueryId`, `UserId`), `LogicalType` with logical comparison/hashing/casting rules, unified `BrewError` model (including SQLSTATE and BrewTap error-code classification mapping), minimal `RawBufferPin` abstraction, read-only `ReadView`/`Visibility` contracts, unified `FileFormat`/`FileSource` metadata and management-policy foundational types, and configuration primitives | None |
| 2 | `brew-vector` | `lib` | In-process columnar memory format: `Schema`, multi-form compressed `Vector` (`Flat`/`Constant`/`Sequence`/`Dictionary`/`Gathered`/`BitPacked`/`Rle`/`StringView`/`Fsst`/`List`/`Struct`), `Chunk`, `Selection`, buffer ownership and read-only `RawBufferPin` borrowing, and canonicalization/slicing primitives | `brew-common` |
| 3 | `brew-runtime` | `lib` | Single-node shared resource foundation: `WorkerPool` (worker pool and Leases), `MemoryManager` (hierarchical reservation/accounting, exclusive buffer transfer, cross-query reclamation, and Spill hooks), `BufferManager` (rereadable block cache, per-query byte pin caps, safe eviction, and `RawBufferPin` implementation), `FileSystem` (path/URI backend selection and capability validation), `IoManager` (block/private-write/Spill scheduling and backpressure), and shared metrics interfaces | `brew-common` |
| 4 | `brew-pipeline` | `lib` | Standalone Morsel-driven execution skeleton: `Source`/`Operator`/`Sink` traits, `Pipeline`/`MetaPipeline`/`PipelineBuilder`/`PipelineSchedule`, `Event`-driven dependency advancement, and `PipelineTask`/`PipelineExecutor` (suspension with lost-wakeup-free resumption, Lease release on cancellation, and early Global State reclamation by the last user) | `brew-common`, `brew-vector`, `brew-runtime` |

### Layer 1 · Persistence, Transaction Protocol, and Columnar File Foundation (Zero SQL / Catalog / Planner Dependencies)

| # | Crate | Kind | Core Responsibilities | Direct Internal Dependencies |
| --- | --- | --- | --- | --- |
| 5 | `brew-metastore` | `lib` | Pure control-plane abstract framework: defines the narrow `MetaStore` storage contract trait (ordered prefix reads, atomic batched conditional writes, durable sync, safe checkpointing, exclusive-lock abstraction), authoritative vs. derived-cache domain Keyspace encoding spec, Fail-Closed validation abstractions, and generic backend conformance test suite; **zero concrete persistence engine dependencies and zero user row payloads** | `brew-common` |
| 6 | `brew-metastore-local` | `lib` | First-release embedded native `MetaStore` implementation: in-house pure-Rust sequential Commit WAL + in-memory concurrent ordered BTree + CRC32C atomic-switch Checkpoint + native Group Commit + process-level exclusive data-directory lock + watermark pruning that preserves cold-table baselines; future distributed backends (e.g., Raft / FDB / PG / REST) implement `brew-metastore` as peer standalone crates | `brew-common`, `brew-runtime`, `brew-metastore` |
| 7 | `brew-txn` | `lib` | Generic per-database transaction protocol traits (`DatabaseTransaction`, `DatabaseTransactionManager`, `CommitParticipant`), cross-database `TransactionCoordinator` (on-demand database enlistment enforcing the read-multi / single-durable-write database boundary), and session `TransactionContext` (`Idle`/`InTransaction`/`Failed` state machine) | `brew-common`, `brew-runtime` |
| 8 | `brew-vortex` | `lib` | In-house Vortex codecs and Reader/Writer, column pruning and late column fetch, predicate and Runtime Filter pushdown, file/Part-level basic statistics generation (row count, null count, Min/Max, column width, mergeable NDV sketch), and mapping from physical encodings to core `brew-vector` compressed forms; implements the unified `FileFormat` contract with zero heavy third-party dependencies | `brew-common`, `brew-vector`, `brew-runtime` |

### Layer 2 · Native Multi-Table Transactional Storage, Real-Time Hot Tier, and Catalog Layer

| # | Crate | Kind | Core Responsibilities | Direct Internal Dependencies |
| --- | --- | --- | --- | --- |
| 9 | `brew-cellar` | `lib` | 100% pure Cellar Format V1 Open Format + native per-database multi-table ACID transaction core: native per-database multi-table `TransactionManager` (SI/OCC multi-table snapshots, Fail-Fast logical row-level and unique-key conflict detection and final validation, atomic multi-table commit via `MetaStore` as the sole authoritative commit record, safe GC watermark, Fail-Closed recovery, and `CommitParticipant` hook so `brew-vat` and `brew-catalog` join the same atomic commit decision); table metadata with Format Version and Reader/Writer Feature Flags, Data Manifest (AMT), Delete Vector, primary-key LSM-SST, `TableStorage`, declarative partitioning / Sort Order / explicit time-column TTL, metadata-only schema evolution, Data Compaction (reusing `brew-pipeline`), Index/Metadata Compaction, and safe GC; **strictly zero MemTable, zero private data WAL, zero SQL / Catalog dependencies, and zero concrete MetaStore backend dependencies so Cellar can operate standalone** | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-metastore`, `brew-txn`, `brew-vortex` |
| 10 | `brew-vat` | `lib` | BrewDB real-time hot write tier (fermentation vat): manages per-database sequential Hot Logs + in-memory visible MemTables (absorbing high-frequency small transactions and hot-key Upserts in place), embeds `hot_log_lsn` pointers into the same per-database `MetaStore` atomic commit via `CommitParticipant`, exposes a unified `MemTable ∪ Cellar TableSnapshot` read/write view upward, and flushes in bulk by size/interval into large standard `.vortex` files in `brew-cellar` before truncating old Hot Log segments; bulk writes pass directly through to `brew-cellar` | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-metastore`, `brew-txn`, `brew-cellar` |
| 11 | `brew-catalog` | `lib` | SQL namespace and catalog layer: `CatalogSet` (grouped by DuckDB namespaces), immutable versioned `TableDefinition`, stable object identities and dependency tracking, three-level namespace and session search-path resolution, built-in function catalog signatures, joining SQL DDL and catalog metadata changes into the same native `brew-cellar` atomic commit decision in `MetaStore` via `CommitParticipant`, and constructing `brew-cellar` `TableSnapshot` views; depends solely on the abstract `brew-metastore` framework | `brew-common`, `brew-metastore`, `brew-txn`, `brew-cellar` |

### Layer 3 · Expressions, Functions, Parsing, Optimization, Execution, and File Format Interoperability

| # | Crate | Kind | Core Responsibilities | Direct Internal Dependencies |
| --- | --- | --- | --- | --- |
| 12 | `brew-expr` | `lib` | Shared logical/physical expression IR (distinguishing logical column bindings from physical column positions with per-stage validation), vectorized expression evaluator and compressed fused kernels, and slow-path `fallback` telemetry counters | `brew-common`, `brew-vector` |
| 13 | `brew-functions` | `lib` | Definitions, semantic property declarations, and vectorized kernels for all built-in scalar, aggregate, dedicated window (`rank`, `lag`, etc.), and table functions; registered uniformly into the system Catalog at Engine startup | `brew-common`, `brew-vector`, `brew-expr`, `brew-catalog` |
| 14 | `brew-parser` | `lib` | Standalone SQL lexer/parser and AST (isolating parser compilation overhead so the optimizer can iterate rapidly) | `brew-common` |
| 15 | `brew-planner` | `lib` | Binder, logical/physical plan IR, staged logical optimizer (normalization, general correlated subquery unnesting/`DelimJoin`, equivalence classes, column and predicate pruning, cardinality estimation, join ordering, controlled CTE materialization), and Physical Planner (access paths, Runtime Filter and dynamic TopN planning, input layout remapping) | `brew-common`, `brew-parser`, `brew-expr`, `brew-catalog`, `brew-cellar`, `brew-txn` |
| 16 | `brew-exec` | `lib` | Full SQL vectorized physical operators built on `brew-pipeline`: `PhysicalTableScan` (unified read/write over the `brew-vat` hot tier + Cellar cold tier), Filter, Projection, Runtime Filter construction and consumption, partitioned-parallel and spill-aligned heavy operators (Hash Join, Hash Aggregation/`DISTINCT`, Sort, TopN, Window, Materialized CTE), and unified write operators for SQL DML and external batch streams | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-cellar`, `brew-vat`, `brew-txn`, `brew-catalog`, `brew-expr`, `brew-functions`, `brew-planner` |
| 17 | `brew-formats` | `lib` | Aggregates Parquet and CSV implementations under the unified `FileFormat` contract, wraps external raw Vortex file scanning (reusing `brew-vortex`), provides external file table functions (`read_parquet`, `read_csv`, `read_vortex`) and `COPY TO` file write Sinks, and houses the bidirectional `arrow` conversion module explicitly designated as an in-memory columnar exchange boundary (not a File Source) | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-vortex`, `brew-catalog`, `brew-functions` |

### Layer 4 · Standalone Engine Assembly, Protocols, Client, and Binary Entry Points

| # | Crate | Kind | Core Responsibilities | Direct Internal Dependencies |
| --- | --- | --- | --- | --- |
| 18 | `brew-engine` | `lib` | Standalone `Engine` lifecycle, assembly and injection of the concrete `MetaStore` backend (`brew-metastore-local`), `DatabaseManager` (on-demand open/reuse of attached databases and read-only `system` database), `Session` and prepared-statement dependency invalidation checks, `system` virtual tables and asynchronous diagnostic log writing, User (`SCRAM-SHA-256`) / API Token authentication, and pluggable authorization hooks | Assembles all Layer 0–3 kernel crates (`brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-metastore`, `brew-metastore-local`, `brew-txn`, `brew-vortex`, `brew-cellar`, `brew-vat`, `brew-catalog`, `brew-expr`, `brew-functions`, `brew-parser`, `brew-planner`, `brew-exec`, `brew-formats`) |
| 19 | `brew-tap` | `lib` | BrewTap V1 frame and columnar stream codecs plus Rust client connection SDK; compiles only protocol codecs by default, with the `client` Cargo feature enabling client connection capabilities (`brew-server` uses default codecs only, while the `brewtap` CLI and external Rust collectors enable `client`) | `brew-common`, `brew-vector` |
| 20 | `brew-pgwire` | `lib` | PG Wire protocol codecs and Simple/Extended/`CancelRequest` state machines (server-side only) | `brew-common`, `brew-vector` |
| 21 | `brew-server` | `lib` | Independent network listeners (BrewTap / PG Wire / read-only Ops HTTP), Direct TLS and PG `SSLRequest`, handshake/connection/frame-size protection and backpressure, end-to-end request deadlines, and graceful shutdown draining | `brew-common`, `brew-engine`, `brew-tap` (default codecs), `brew-pgwire` |
| 22 | `brewdb` | `bin` | Main standalone database server executable (CLI arguments, configuration loading, logging initialization, signal handling, and launching `brew-server`) | `brew-server` |
| 23 | `brewtap` | `bin` | Native BrewTap command-line client (interactive SQL REPL, single-statement and script execution, Ctrl-C sending BrewTap `Cancel`, streaming batch import, and Profile display) | `brew-common`, `brew-vector`, `brew-tap` (`client` feature enabled) |

## 3. Dependency Topology and Key Decoupling Decisions

### 3.1 Dependency Topology Diagram

The diagram below shows the unidirectional dependency backbone across the 5 layers (within any layer, edges strictly follow a DAG; transitive links to `brew-common` are omitted for clarity):

```text
Layer 4 · Assembly, Protocols, and Entry Points
  [brewdb (bin)]                                             [brewtap (bin)]
        |                                                           |
        v                                                           | (feature = "client")
  [brew-server] -----> [brew-pgwire] ----+                          v
        |          +-> [brew-tap (codec)]+-----------------> [brew-tap (+client)]
        v                                |                          |
  [brew-engine] (solely assembles brew-metastore-local & Layer 0–3) |
        |   \----------------------------+-------------------+      |
        |                                |                   |      |
========|================================|===================|======|=========
Layer 3 · SQL Engine & External Formats  |                   |      |
   +----+-------+-----------+            |                   |      |
   |            |           |            |                   |      |
   v            v           v            |                   |      |
[brew-exec] [brew-formats]  |            |                   |      |
   |  |  \   (arrow/parquet |            |                   |      |
   |  |   \     /csv)       |            |                   |      |
   |  |    \    |           |            |                   |      |
   |  v     v   v           |            |                   |      |
   | [brew-planner] [brew-functions]     |                   |      |
   |     |     |         |               |                   |      |
   |     v     +----+----+               |                   |      |
   | [brew-parser]  v                    |                   |      |
   |           [brew-expr]               |                   |      |
===|================|====================|===================|======|=========
Layer 2 · Native Storage, Hot Tier & Catalog                 |      |
   +--> [brew-vat] -----+                |                   |      |
       (hot write tier) v                |                   |      |
  [brew-catalog] -> [brew-cellar] (pure Open Format + multi-table ACID, zero Vat/SQL/backend deps)
     |     |          /  |   |  \        |                   |      |
=====|=====|=========/===|===|===\=======|===================|======|=========
Layer 1 · Framework, Backend, Txn Protocol & File Base       v      |
     |     +---+    /    |   |    |    [brew-metastore-local] (local impl)
     v         v   v     v   v    |       /        |                |
[brew-metastore] [brew-txn] [brew-vortex]          |                |
  (pure framework,   |          | |   |            |                |
   brew-common only) |          | |   +------------+----------------+----+
=====|===============|==========|=|================|================|====|====
Layer 0 · Data Plane & Execution Skeleton          |                |    |
     |               |          | |     [brew-pipeline] <-----------+----+
     |               |          | |       /          \              |
     |               v          v |      v            v             v
     |       +-> [brew-runtime] <-+-----+      X   [brew-vector] <--+
     |       |          \                     ^          /
     v       |           v                (no edge)     v
     +-------+--> [brew-common] (Typed IDs / LogicalType / BrewError / RawBufferPin / ReadView / FileFormat)
```

### 3.2 Key Decoupling Decisions

1. **Mutual independence between `brew-vector` and `brew-runtime`.**
   `brew-vector` owns the in-memory columnar representation and compressed data structures and must borrow pinned `BufferManager` cache blocks read-only on zero-copy scan paths, yet it should have zero knowledge of worker pools, I/O scheduling, or cache eviction policies. Placing the minimal `RawBufferPin` abstraction in `brew-common` decouples the two crates completely: `brew-runtime`'s `BufferManager` provides the `RawBufferPin` implementation, while `brew-vector` holds only the abstraction to keep blocks pinned until dropped. Consequently, `brew-tap`, `brew-pgwire`, `brew-expr`, and `brewtap` can all depend on `brew-vector` without pulling in `brew-runtime`.
2. **`brew-pipeline` is independent of SQL and storage.**
   L1 architecture specifies that queries, writes, and background Data Compaction all share the Morsel-driven Pipeline skeleton, whereas Data Compaction belongs to `brew-cellar`'s physical maintenance and must not depend on SQL planning or `brew-exec`. Placing `Source`/`Operator`/`Sink`, `PipelineSchedule`, `Event`, and `PipelineExecutor` in Layer 0 (`brew-pipeline`) lets `brew-cellar`, `brew-vat`, and `brew-exec` program against `brew-pipeline`, permanently eliminating any `brew-cellar ↔ brew-exec` cycle and enabling deterministic unit tests for suspension, lost-wakeup prevention, Lease release on cancellation, and last-user state reclamation without SQL or storage dependencies.
3. **Complete separation between the `brew-metastore` abstract framework and concrete persistence backends (`brew-metastore-local`).**
   `brew-metastore` depends solely on `brew-common` and focuses exclusively on defining the narrow `MetaStore` storage contract trait, authoritative vs. derived-cache Keyspace encoding rules, Fail-Closed validation abstractions, and the generic backend conformance test suite—with zero concrete persistence engine dependencies and zero user row data. The first-release embedded native implementation lives in its own Layer 1 crate, `brew-metastore-local` (in-house pure-Rust sequential Commit WAL + in-memory concurrent ordered BTree + CRC32C atomic Checkpoint + native Group Commit + process-level exclusive directory lock), assembled and injected solely by Layer 4 `brew-engine` (and integration tests). Kernel crates (`brew-cellar`, `brew-vat`, `brew-catalog`) program strictly against the `brew-metastore` trait, enabling future distributed backends (Raft / FDB / PG / REST) to implement `brew-metastore` as peer crates with zero kernel changes.
4. **`brew-cellar` remains a 100% pure Open Format + native per-database multi-table ACID transaction core with zero SQL / Catalog / Vat / concrete-backend dependencies.**
   Cellar serves both as BrewDB's native storage foundation and as a standalone multi-table transactional open lake-table engine that can operate without BrewDB's Query Engine, real-time hot tier, or SQL Catalog. Generic transaction protocol traits and the cross-database `TransactionCoordinator` (enforcing the read-multi / single-durable-write database boundary) live in Layer 1 (`brew-txn`). In Layer 2, `brew-cellar` depends on the abstract `brew-metastore` framework and `brew-txn` to natively implement the per-database multi-table SI/OCC `TransactionManager`—using `MetaStore` as the sole authoritative commit record for multi-table snapshots, Fail-Fast logical row-level and unique-key conflict detection, atomic multi-table commits, safe GC watermarks, and Fail-Closed recovery, while exposing a `CommitParticipant` hook so `brew-vat` and `brew-catalog` join the same atomic commit decision. `brew-cellar` contains zero MemTable and zero private data WAL, and has strictly zero dependency on `brew-vat`, `brew-metastore-local`, `brew-catalog`, `brew-parser`, `brew-planner`, `brew-expr`, `brew-functions`, `brew-exec`, or `brew-formats`, preserving its standalone open-format boundary.
5. **Separation of the `brew-vat` real-time hot write tier from the pure `brew-cellar` Open Format.**
   Writing high-frequency small transactions and hot-key primary-key corrections directly into immutable `.vortex` files causes severe small-file storms and write amplification, whereas embedding a MemTable and Hot Log inside `brew-cellar` would pollute its purity as an open table format. Therefore, the real-time hot write tier is factored into a dedicated Layer 2 crate, `brew-vat` (fermentation vat): it manages per-database sequential Hot Logs + in-memory visible MemTables to absorb high-frequency small transactions and hot-key Upserts in place, records `hot_log_lsn` pointers in the same per-database `MetaStore` atomic commit via `CommitParticipant` (keeping `MetaStore` the sole authoritative commit arbiter and ruling out dual-log split-brain), exposes a unified `MemTable ∪ Cellar TableSnapshot` read/write view upward, and flushes in bulk by size/interval into large standard `.vortex` files in `brew-cellar` before truncating old Hot Log segments; bulk writes bypass `brew-vat` directly into `brew-cellar`. `brew-vat` depends unidirectionally on `brew-cellar`, and `brew-cellar` must never depend on `brew-vat`.
6. **Unified `FileFormat` abstraction paired with physically splitting `brew-vortex` and `brew-formats`.**
   - **Unified semantics:** Under `brew-common`'s `FileFormat` / `FileSource` abstraction, Vortex, Parquet, and CSV are peer File Sources on the read/write path. Whether reads go through the shared `BufferManager` block cache is governed by **management ownership** (Cellar-managed files use the shared block cache; external raw files always bypass it), never by file format.
   - **Explicit Arrow boundary:** Apache Arrow is isolated inside `brew-formats` strictly as an in-memory columnar exchange boundary, not a File Source, and never constrains `brew-vector`'s internal compressed representations.
   - **Avoiding Cargo feature unification leakage:** Cargo unifies features across a workspace build graph. Keeping the dependency-free in-house `brew-vortex` in Layer 1 and placing `brew-formats` (which depends on `arrow`, `parquet`, and `csv`) in Layer 3 prevents workspace feature unification from contaminating `brew-cellar`, `brew-vortex`, or Layer 0 crates with heavy third-party format dependencies.
7. **Protocol and client isolation across `brew-tap`, `brew-pgwire`, and `brewtap`.**
   Both `brew-tap` and `brew-pgwire` depend solely on `brew-common` and `brew-vector`, remain mutually independent, and bridge to `brew-engine` through `brew-server`. The `brewtap` CLI and external Rust collectors depend only on `brew-tap` with the `client` feature enabled—maintaining zero dependency on `brew-engine`, `brew-server`, or `brew-pgwire`. Conversely, `brew-server` uses `brew-tap`'s default codec-only build so client connection pooling, terminal REPL, or reconnect dependencies never enter the database server binary.

## 4. Cross-Layer Foundational Contracts in `brew-common`

`brew-common` sits at the bottom of Layer 0 so upper layers share stable semantics without cross-coupling. Implementation must adhere to the following contract shapes:

### 4.1 Strongly Typed Stable Identifiers

Every identifier passed across modules, snapshots, or persistent storage must be a strongly typed wrapper (a zero-cost `#[repr(transparent)]` newtype for scalar IDs and a dedicated struct for composite IDs); passing bare integers (`u32`, `u64`, `u128`) across module boundaries is prohibited. Stable identifiers carry no process-local addresses, preserving clean boundaries for both standalone efficiency and future distributed execution or cross-cluster migration of standalone Cellar lake tables.

BrewDB adopts a **hybrid, layered identifier scheme designed for standalone efficiency and distributed evolution**, governed by the following core design principles:

- **No globally auto-incremented IDs for entities created concurrently or across nodes:** Databases, schemas, tables, users, queries, transactions, and immutable physical file objects all use 128-bit `UUIDv7` (time-ordered high bits plus random low bits, providing local temporal ordering and negligible collision risk). This eliminates centralized ID-allocator bottlenecks during multi-node concurrent writes to object storage, concurrent transaction starts, and cross-cluster attach or migration of standalone Cellar lake tables.
- **External `UUIDv7` identity paired with compact commit-time `FileSeq` on data-plane hot paths:** Physical files are named globally without coordination using `FileId` (UUIDv7) when written to local disk or object storage. When files are atomically committed into a table's Data Manifest, the table's authoritative metadata assigns a monotonic, compact per-table sequence number `FileSeq` (`u64`) at the table-level atomic commit point with zero extra coordination while maintaining the `FileSeq ↔ FileId` mapping. This combines decentralized zero-coordination file creation with space efficiency on primary-key index, Delete Vector, and cache/metadata hot paths.
- **Complete decoupling of transaction identity from commit order:** `TxnId` (UUIDv7) identifies a transaction only and must never be compared to determine MVCC visibility. Logical commit ordering and snapshot visibility are governed solely by the strictly monotonic `CommitVersion` assigned at the atomic commit point by the database-level commit protocol.

| ID Type | Underlying Representation | Scope and Distributed Invariants |
| --- | --- | --- |
| `DatabaseId` | `u128` (UUIDv7) | Globally unique stable database identifier with zero central coordination, supporting cross-cluster attach and migration; dropping and recreating generates a new UUIDv7 without reuse |
| `SchemaId` | `u128` (UUIDv7) | Globally unique stable schema identifier with zero central coordination |
| `TableId` | `u128` (UUIDv7) | Globally unique stable table/view identifier supporting cross-database and cross-cluster attach or migration of standalone Cellar lake tables; recreating a dropped name generates a new UUIDv7 |
| `UserId` | `u128` (UUIDv7) | Globally unique stable account identifier binding SCRAM-SHA-256 credentials, API Tokens, and authorization checks |
| `QueryId` | `u128` (UUIDv7) | Global query identifier linking Server, Session, Runtime, live `system` views, and diagnostic history (128-bit, compatible with OpenTelemetry TraceID) |
| `TxnId` | `u128` (UUIDv7) | Globally unique transaction identity generated without coordination on any node; **identifies the transaction only, completely decoupled from commit order—comparing `TxnId` values to determine MVCC visibility is strictly forbidden** |
| `FileId` | `u128` (UUIDv7) | Immutable physical file object identity (persistent naming for `.vortex`, SST, and shared DV objects); any writer node or external engine can write concurrently to disk or object storage with zero coordination and zero filename collisions |
| `FileSeq` | `u64` | **Compact per-table file sequence number** monotonically assigned by the table's authoritative metadata when files are atomically committed into the Data Manifest (commit is already a table-level atomic operation, requiring zero extra coordination; `u64` prevents 32-bit wraparound under high-frequency ingestion). Used in primary-key LSM locator values `(FileSeq, RowIdx)`, Delete Vectors, and metadata hot paths (further compressible in on-disk index encodings), with the `FileSeq ↔ FileId` mapping maintained in the Data Manifest |
| `ColumnId` | `u32` | Stable per-table column identifier (aligned with the Iceberg Field ID model), allocated monotonically from `next_column_id` only during atomic table metadata schema evolution; rename and reorder preserve the ID, while drop-and-recreate allocates a new ID |
| `CommitVersion` | `u64` | **Logical commit version number (not an entity ID)** assigned a strictly monotonic sequence at the atomic commit point by the database-level commit protocol (`MetaStore` in standalone mode, or a commit-coordination/consensus layer in future distributed deployments); serves as the sole baseline for `ReadView` snapshots and MVCC visibility |
| `BlockId` | `(DatabaseId, FileId, u64, u32)` or equivalent composite | Combines database ID, file ID (UUIDv7), physical version generation (`FileVersion`), and in-file block index to form a globally unique cache block identity; immutable native files are already globally unique by `FileId`, while `FileVersion` additionally safeguards path-reuse scenarios |

### 4.2 Unified Error Classification (`BrewError` / `ErrorKind`)

`BrewError` combines a stable semantic `ErrorKind`, diagnostic message, and structured metadata shared across the engine state machine, protocol layers, and differential tests:

- **Semantic categories (`ErrorKind`):** Covers stable fault classes including syntax (`Syntax`), binding (`Binding`, including ambiguous references and missing objects), type and casting (`Type`), constraint violations (`ConstraintViolation`), write conflicts requiring retry on a fresh snapshot (`WriteConflict`, including table definition version conflicts), unknown commit outcomes (`CommitOutcomeUnknown`), resource/memory or I/O budget exhaustion (`ResourceExhausted`), authentication and authorization denials (`Authentication` / `PermissionDenied`), cancellation and deadlines (`Cancelled` / `Timeout`), storage corruption or Fail-Closed validation failure (`Corruption`), unsupported capabilities or format versions (`Unsupported`), and internal errors (`Internal`).
- **Deterministic protocol mapping:** `brew-pgwire` and `brew-tap` map `ErrorKind` deterministically to standard PostgreSQL `SQLSTATE` values and BrewTap error codes without parsing free-form error text.
- **State-machine and retry semantics:**
  - Distinguishes **pre-acceptance errors** (protocol framing, authentication/authorization rejections before Engine acceptance, which do not move an explicit transaction into `Failed`) from **transaction-aborting SQL errors** (which transition an explicit transaction `InTransaction -> Failed`).
  - Only conflict errors safe to retry on a fresh snapshot are marked retryable; `CommitOutcomeUnknown` is unconditionally non-retryable and must never be reported as rolled back or blindly replayed.

### 4.3 Zero-Copy Borrowing Contract (`RawBufferPin`)

`RawBufferPin` is the sole cross-layer contract allowing `brew-vector` to borrow `BufferManager` cache blocks with zero copy:

- Exposes only read-only byte-slice access (e.g., `fn as_bytes(&self) -> &[u8]`) plus automatic unpinning on `Drop`.
- Bounded by `Send + Sync + 'static` so `Vector` and `Chunk` instances can move safely across worker threads or share pins via reference counting.
- Leaks no `BufferManager` internal locks, LRU/eviction state, cache handles, or memory pool references; per-query pin accounting and unpin notifications stay completely encapsulated inside `brew-runtime`.

### 4.4 Additional Shared Foundational Contracts

Beyond the three core contracts above, `brew-common` also holds the following shared definitions to avoid duplication across upper layers:

- **`LogicalType` and semantic rules:** Single authoritative logical type definition along with unified comparison, hashing, implicit casting, and NULL handling rules.
- **Read-only `ReadView` / `Visibility` contracts:** Constructed by per-database transaction protocols (such as `brew-cellar`'s native multi-table `TransactionManager` and `brew-txn` protocol traits) and passed to `brew-catalog`, storage read paths, and scan operators to evaluate visibility in batches without leaking concrete transaction manager internals into generic execution interfaces.
- **Unified `FileFormat` / `FileSource` metadata and management policy:** Captures file format kind, management ownership (Cellar-managed via shared cache vs. external raw files bypassing shared cache), and file-level basic statistics metadata types.
- **Configuration primitives:** Base types and validation helpers for startup-frozen, engine-runtime, and session-level configuration.

## 5. Architectural Dependency Guardrails and Automated CI Enforcement

The 8 hard architectural prohibitions below must be enforced in CI from workspace bootstrap using a `cargo metadata --format-version 1` dependency-graph validator and `cargo-deny`; any violation fails the gate immediately:

| # | Guardrail Rule | Allowed | Forbidden | Consequence and CI Action |
| --- | --- | --- | --- | --- |
| 1 | Strictly acyclic (DAG) and no lower-layer dependency on a higher layer | Higher layers depending on lower layers, plus strict topological upstream dependencies within a layer | Any dependency cycle; any lower-layer crate depending on a higher-layer crate | Breaks layered evolution and incremental compilation boundaries; CI graph check fails immediately |
| 2 | Mutual independence between `brew-vector` and `brew-runtime` | Each depends only on `brew-common`, interacting via `RawBufferPin` | `brew-vector -> brew-runtime` or `brew-runtime -> brew-vector` (direct or transitive) | Pulls the single-node Runtime into protocols and clients; CI graph check fails immediately |
| 3 | `brew-cellar` isolated from SQL engine, catalog, and external-format layers | `brew-cellar` depends on Layer 0 and Layer 1 abstractions (`brew-metastore`, `brew-txn`, and `brew-vortex` for native per-database multi-table ACID transactions) | `brew-cellar` depending on `brew-catalog`, `brew-parser`, `brew-planner`, `brew-expr`, `brew-functions`, `brew-exec`, or `brew-formats` | Breaks Cellar's standalone boundary without the SQL engine or SQL Catalog; CI graph check fails immediately |
| 4 | Zero heavy format or network dependencies in `brew-vortex` and all Layer 0 crates | Standard library and lightweight non-intrusive utility crates only | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, or `brew-vortex` depending on `arrow`, `parquet`, or any networking/protocol crate | Pollutes foundational build/runtime layers and triggers feature bloat; CI graph check and `cargo-deny` fail immediately |
| 5 | `brew-tap` and `brewtap` isolated from server and engine internals | Depend only on `brew-common` and `brew-vector` (plus `brewtap -> brew-tap`) | `brew-tap` or `brewtap` depending on `brew-engine`, `brew-server`, or `brew-pgwire` | Bloats client binaries and leaks server internals; CI graph check fails immediately |
| 6 | `brew-server` depends on `brew-tap` without enabling the `client` feature | `brew-server` compiles `brew-tap` with default codec-only features | `brew-tap/client` enabled anywhere in `brew-server`'s dependency graph | Pulls client connection SDK dependencies into the server binary; CI `cargo metadata` / `cargo tree` feature assertion fails |
| 7 | Heavy third-party format ecosystems confined to `brew-formats` | `arrow`, `parquet`, and `csv` allowed as normal dependencies only in `brew-formats` (test helpers allowed in `dev-dependencies` only) | Normal dependencies of any other library or binary pulling in `arrow`, `parquet`, or `csv` | Leaks external interop dependencies into kernel or native storage; CI graph check and `cargo-deny` fail immediately |
| 8 | Concrete MetaStore backend restricted to assembly layer, and `brew-cellar` never depends on `brew-vat` | Only `brew-engine` (and integration tests / `dev-dependencies`) may depend on `brew-metastore-local`; `brew-vat` depends unidirectionally on `brew-cellar` | Kernel crates (`brew-cellar`, `brew-vat`, `brew-catalog`, `brew-txn`, `brew-planner`, `brew-exec`, etc.) depending on `brew-metastore-local` (or any concrete MetaStore backend); `brew-cellar` depending on `brew-vat` | Breaks control-plane pluggability and Cellar's pure Open Format boundary; CI graph check fails immediately |

## 6. Target Directory Layout and Acceptance Checklist

### 6.1 Recommended Cargo Workspace Directory Layout

Place the **21 library crates under `crates/`** and the **2 binary entry points under `bins/`** so library boundaries and executable artifacts remain clearly separated. The root `Cargo.toml` defines workspace members, shared versioning, and workspace dependencies, alongside `deny.toml` and `xtask/` for automated dependency verification.

```text
.
├── Cargo.toml                  # Root workspace manifest (members = ["crates/*", "bins/*", "xtask"])
├── deny.toml                   # cargo-deny dependency and ban configuration
├── crates/
│   ├── brew-common/            # Layer 0
│   ├── brew-vector/            # Layer 0
│   ├── brew-runtime/           # Layer 0
│   ├── brew-pipeline/          # Layer 0
│   ├── brew-metastore/         # Layer 1 (pure abstract control-plane framework, brew-common only)
│   ├── brew-metastore-local/   # Layer 1 (first-release embedded impl, assembled only by brew-engine)
│   ├── brew-txn/               # Layer 1
│   ├── brew-vortex/            # Layer 1
│   ├── brew-cellar/            # Layer 2 (pure Open Format + multi-table ACID, zero Vat/SQL/backend deps)
│   ├── brew-vat/               # Layer 2 (real-time hot tier: Hot Log + MemTable + background Flush)
│   ├── brew-catalog/           # Layer 2
│   ├── brew-expr/              # Layer 3
│   ├── brew-functions/         # Layer 3
│   ├── brew-parser/            # Layer 3
│   ├── brew-planner/           # Layer 3
│   ├── brew-exec/              # Layer 3
│   ├── brew-formats/           # Layer 3
│   ├── brew-engine/            # Layer 4
│   ├── brew-tap/               # Layer 4 (codecs only by default; feature = "client" enables client SDK)
│   ├── brew-pgwire/            # Layer 4
│   └── brew-server/            # Layer 4
├── bins/
│   ├── brewdb/                 # Layer 4 (standalone database server binary)
│   └── brewtap/                # Layer 4 (native BrewTap CLI client binary)
└── xtask/                      # Dependency topology checks, CI, and benchmark wrappers (non-runtime tooling)
```

> Note: If external tooling prefers a single member directory, `brewdb` and `brewtap` may alternatively reside under `crates/` with `[[bin]]`-only manifests; however, separating `crates/` (libraries) from `bins/` (executables) is preferred for clearer artifact boundaries.

### 6.2 Workspace Bootstrap Static Verification Checklist

When bootstrapping the Cargo workspace skeleton and CI gate, all of the following executable static checks must pass:

1. **Full dependency-graph and guardrail assertion:** Run the `cargo metadata --format-version 1` validator to assert that all 23 members (21 libraries + 2 binaries) map to their assigned layers, the workspace graph is strictly acyclic, and all 8 guardrails in Section 5 have zero violations.
2. **Cellar standalone boundary and isolation from hot tier, heavy formats, and concrete backends:** Verify `cargo check -p brew-cellar` succeeds and `cargo tree -p brew-cellar --edges normal` includes only Layer 0 and Layer 1 abstractions (`brew-metastore`, `brew-txn`, `brew-vortex`), with no `brew-metastore-local`, `brew-vat`, `arrow`, `parquet`, `csv`, and none of `brew-catalog`, `brew-parser`, `brew-planner`, `brew-expr`, `brew-functions`, `brew-exec`, `brew-formats`, or Layer 4 crates.
3. **Client free of server and engine dependencies:** Verify `cargo check -p brewtap` succeeds and `cargo tree -p brewtap --edges normal` contains no `brew-engine`, `brew-server`, `brew-pgwire`, or `brew-runtime`.
4. **Protocol feature isolation check:** Verify via `cargo tree -p brew-server --edges normal,features` that `brew-tap` does not enable the `client` feature, and via `cargo tree -p brewtap --edges normal,features` that `brew-tap` enables `client`.
5. **Layer 0 mutual decoupling check:** Verify via `cargo tree -p brew-vector --edges normal` and `cargo tree -p brew-runtime --edges normal` that the two crates are mutually independent and that no Layer 0 crate or `brew-vortex` depends on `arrow`, `parquet`, or networking/protocol crates.
6. **MetaStore framework purity and backend assembly isolation check:** Verify via `cargo tree -p brew-metastore --edges normal` that its internal dependency is solely `brew-common`, and via `cargo tree --edges normal -i brew-metastore-local` that only `brew-engine` (and upper server entry points) depend on `brew-metastore-local` in the normal dependency graph, with zero dependency from `brew-cellar`, `brew-vat`, `brew-catalog`, or other kernel crates.
