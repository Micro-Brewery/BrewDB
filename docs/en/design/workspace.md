# BrewDB Cargo Workspace, Crate Topology, and Foundational Contracts

[中文](../../zh/design/workspace.md) · English

> **Architectural Baseline**　BrewDB Cellar adopts one unified Object-Native Metastore protocol aligned with the Cayenne design: the same protocol covers object storage (S3/GCS/Azure), local directories (`file://`), and memory (`mem://`) with zero external metadata database, fully removing the legacy local WAL metastore crate and standalone hot-write tier. Hot and small writes are served natively by Cellar's Mem-tier (atomic Seal/Checkpoint coordination) and small records inlined in the Head Log; cross-table transactions guarantee write-side atomic all-or-nothing commits via 2PC without promising cross-table atomic snapshot isolation.

This is the first subsystem detailed design document for the BrewDB rewrite. It translates [Product Positioning and Design Goals (L0)](../arch/goal.md) and [System Architecture (L1)](../arch/architecture.md) into a Cargo Workspace structure, crate decomposition, dependency layering rules, cross-layer foundational contracts, and CI static guardrails ready to guide repository setup and implementation.

## 1. Document positioning and detailed design index

`docs/en/arch/` and `docs/en/design/` enforce architectural constraints at different levels:

- **`docs/en/arch/`** defines product positioning and design goals (L0) plus component responsibilities, execution paths, consistency semantics, and acceptance criteria (L1). It remains stable over time and stays decoupled from Rust crate details.
- **`docs/en/design/`** specifies implementation-ready subsystem designs covering crate boundaries, core traits and data structures, physical formats, algorithms and thresholds, and module-level acceptance criteria.
- **[`docs/en/roadmap.md`](../roadmap.md)** defines the Phase 1 6-phase (M0–M5) / 27 core Slice (+ optional evolution Slice `M5.5`) parallel DAG, core interface freeze rules, automated verification gates, and M0 kickoff checklist.

Phase 1 maintains the following 7 subsystem detailed design documents and 1 engineering roadmap (all finalized):

| # | Target file | Status | Scope |
| --- | --- | --- | --- |
| 1 | `workspace.md` | Finalized (this document) | Cargo Workspace crate decomposition, dependency topology, and foundational contracts |
| 2 | [runtime.md](runtime.md) | Finalized | Runtime, memory management, block cache, FileSystem, and I/O engine |
| 3 | [vector-engine.md](vector-engine.md) | Finalized | `brew-vector` memory model, compressed execution kernels, and function dispatch |
| 4 | [metastore-txn.md](metastore-txn.md) | Finalized | Object-Native MetaStore (Head Log / Lease / Store Contract C1–C9), 2PC cross-table transactions, concurrent writers, invariants I1–I16, and Catalog |
| 5 | [cellar.md](cellar.md) | Finalized | Cellar `cellar/v1/` layout, in-house `brew-vortex`, state machine & incremental Checkpoint Packs, Mem-tier, Deletion Vectors, stats, TTL, compaction, and 3-part GC |
| 6 | [query-engine.md](query-engine.md) | Finalized | SQL frontend, logical optimizer & budgeted DPccp, deep Cellar scan & dictionary safety, spillable heavy operators, DML/2PC, and external formats (`brew-formats`) |
| 7 | [server.md](server.md) | Finalized | Server layer, BrewTap V1 / PG Wire, authentication & authorization (two-tier & RBAC Plan B), and `system` observability |
| 8 | [roadmap.md](../roadmap.md) | Finalized | Phase 1 M0–M5 engineering implementation roadmap, 27 core Slices (+ optional `M5.5`), parallel DAG, interface freeze matrix, and M0 kickoff gates |

## 2. Cargo Workspace directory and complete crate roster

The BrewDB rewrite workspace consists of **19 library crates (`lib`) and 2 binary entry points (`bin`)** (21 workspace members), strictly organized into **5 unidirectional dependency layers (Layer 0 → Layer 4)**. Higher layers may depend on lower layers and upstream crates within the same layer; reverse dependencies and cycles are strictly prohibited.

### Layer 0 · Core types, in-memory data plane, and execution skeleton (zero heavy ecosystem dependencies)

| # | Crate | Kind | Core responsibilities | Direct internal dependencies |
| --- | --- | --- | --- | --- |
| 1 | `brew-common` | `lib` | Pure `std` zero-external-dependency foundation: 10 cross-layer stable IDs (`DatabaseId`, `SchemaId`, `TableId`, `ColumnId`, `UserId`, `QueryId`, `TxnId`, `AttemptId`, `CommitNumber`, `SequenceNumber`) + lock-free UUIDv7 primitive, `LogicalType` & semantic rules, pure logical `Schema`/`Field` (no `ColumnId`, allows duplicate names for self-joins/projections), unified `BrewError`/`ErrorKind` (unified `Fenced`, SQLSTATE & BrewTap mappings, error chain), modular dotted `config` framework (`config_namespace!` / `ConfigField` / `ConfigExtension` / `Extensions` / `ConfigOptions` / `StorageLocation` / `ByteSize` / `Ratio` / 6-level precedence / atomic validation / 4-layer snapshots / `TableConfigOverrides`), [shared metrics](#45-shared-metrics) | None |
| 2 | `brew-vector` | `lib` | In-process columnar memory format: multi-form compressed `Vector` (`Flat`/`Constant`/`Sequence`/`Dictionary`/`Gathered`/`BitPacked`/`Rle`/`StringView`/`Fsst`/`List`/`Struct`), schema-free hot-path `Chunk` (holding only `columns`/`row_count`/`selection`, validated on demand via `validate_against(&brew_common::Schema)`), `Selection`, buffer ownership & `BufferPin` (`unsafe trait` / ownership-erased read-only borrow), `validate_vector_chunk_size`, canonicalization and slicing primitives | `brew-common` |
| 3 | `brew-runtime` | `lib` | Single-node shared resource foundation: `WorkerPool` (worker pool and Leases), `MemoryManager` (hierarchical reservations/accounting, `MemoryManagerConfig`, exclusive buffer transfer, cross-query reclamation and Spill hooks), `BufferManager` (rereadable block cache, `FileId`/`BlockId`, per-query byte pin cap, safe eviction, `CachedBlockPin` exposing only `as_bytes(&self) -> &[u8]`), `FileSystem` (`OpenPurpose`/`CachePolicy` and capability validation), `IoManager` (block/private-write/Spill scheduling and backpressure), shared metrics interface with optional `KegAllocator` physical storage | `brew-common` |
| 4 | `brew-pipeline` | `lib` | Standalone Morsel-driven execution skeleton: `Source`/`Operator`/`Sink` traits, `Pipeline`/`MetaPipeline`/`PipelineBuilder`/`PipelineSchedule`, `Event` dependency advancement, `PipelineTask`/`PipelineExecutor` (suspension/lossless wakeup, cancellation returning Leases, early Global State release by last consumer) | `brew-common`, `brew-vector`, `brew-runtime` |

### Layer 1 · Object-native metastore protocol, transaction protocol, and columnar file foundation (zero SQL / Catalog / Planner dependencies)

| # | Crate | Kind | Core responsibilities | Direct internal dependencies |
| --- | --- | --- | --- | --- |
| 5 | `brew-metastore` | `lib` | Unified Object-Native Metastore foundation (aligned with Cayenne `object_store_occ`): implements Store Contract (C1–C9) conditional-write primitives (`put_immutable` + `If-Match` CAS + open-time `probe_conditional_writes`) uniformly over object storage (S3/GCS/Azure), durable local directories (`file://` via staged file + `sync_all` + `link`/rename + dir sync + timestamp floor, process-crash safe), and `mem://`; generic Head Log (`Writer`/`Reader`/`Collector`, single-encode `prost` Protobuf raw-byte copy, Copy Rule, `PreparedAttempt` uncertain-write resolution, incremental Checkpoint Pack container, `CommitNumber::format_20_digits()` path extension); JSON Leases, `LeaseGeneration`, and `-request.json` polite handoff. **Payload-opaque, zero Cellar action semantics, zero SQL/Catalog dependencies** | `brew-common`, `brew-runtime` |
| 6 | `brew-txn` | `lib` | Generic per-database transaction protocol traits (`DatabaseTransaction`, `DatabaseTransactionManager`, `CommitParticipant`), canonical read freshness policy `ViewLag` (`DEFAULT_VIEW_LAG`), cross-database `TransactionCoordinator` (on-demand database enlistment enforcing multi-DB read / single persistent write DB), and session `TransactionContext` (`Idle`/`InTransaction`/`Failed` + `TxnState` two-layer state machine) | `brew-common`, `brew-runtime` |
| 7 | `brew-vortex` | `lib` | In-house Vortex codec and Reader/Writer: 13 `main`-parity integer/string encodings (official standard encodings + `brew.*` extension encoding IDs), sampled `Chooser` and `tally`, column pruning and late materialization, predicate and Runtime Filter pushdown, physical file stats (`VortexFileStats`) and mergeable HLL/KMV sketch generation, bridging `brew-runtime::CachedBlockPin` into `brew-vector::Buffer::Pinned` and mapping physical encodings to core compressed forms with zero heavy third-party dependencies | `brew-common`, `brew-vector`, `brew-runtime` |

### Layer 2 · Object-native storage engine (Cellar) and SQL catalog layer

| # | Crate | Kind | Core responsibilities | Direct internal dependencies |
| --- | --- | --- | --- | --- |
| 8 | `brew-cellar` | `lib` | Object-native table storage and catalog (aligned with Cayenne `cayenne-metastore-actions` + `ObjectNativeCatalog`): builds `catalog/` Name Registry Head Log, per-table Head Logs, and `transactions/<id>/{intent,decision}` cross-table 2PC over `brew-metastore`; defines `WriteId`/`FileSeq`, `TableReadView`/`ReadView`/`Visibility`/`DeleteKind`, DV-aware `exact` table file stats, typed Protobuf actions (table-level `SetConfig` reuses `brew-common::config`) and deterministic `apply(state, record)`, content-defined incremental Checkpoint Packs, dual numbering (`commit` vs `seq`), native Mem-tier (atomic Seal/Checkpoint coordination, Invariant I16) and inline small writes, key/position Deletion Vectors (merged `delete_sequence` files and `<= 4 KiB` inline `AddInlineDeleteFiles`), in-house 4 KiB-aligned full-table primary-key LSM-SST (`primary_key_lsm_v1`, `batch_lookup`/`batch_fetch`, L0/L1+ & independent Index Compaction), table/file statistics and NDV HLL sketches, explicit time-column TTL (`TtlSpec`), in-place `ReplaceFiles` and horizontal/vertical Data Compaction (reused by manual `REWRITE`), bridging `CachedBlockPin` into `Buffer::Pinned`, maintenance beside the writer and concurrent writers, and 3-part reader-write-nothing GC | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-metastore`, `brew-txn`, `brew-vortex` |
| 9 | `brew-catalog` | `lib` | SQL namespace and catalog layer: `CatalogSet` (DuckDB namespace grouping), immutable versioned table metadata `TableDefinition` / `TableSchema` (owning table-unique `ColumnId`, table-unique column names, defaults, primary keys, and constraints), stable `UUIDv7` object IDs and dependency tracking, 3-level name and session `search_path` resolution, built-in function catalog signatures; integrates SQL DDL and catalog metadata changes into `brew-cellar`'s `catalog/` Name Registry and per-table Head Log atomic commits via `CommitParticipant` | `brew-common`, `brew-metastore`, `brew-txn`, `brew-cellar` |

### Layer 3 · Expressions, functions, parsing, planning, execution, and file format interop

| # | Crate | Kind | Core responsibilities | Direct internal dependencies |
| --- | --- | --- | --- | --- |
| 10 | `brew-expr` | `lib` | Shared logical/physical expression IR (distinguishing logical column bindings from physical input positions with per-phase validation), vectorized expression evaluator and compressed fused kernels, slow-path `fallback` telemetry counters | `brew-common`, `brew-vector` |
| 11 | `brew-functions` | `lib` | Definitions, semantic properties, and vectorized kernels for all built-in scalar, aggregate, specialized window (`rank`/`lag`, etc.), and table functions; registered once into the `system` catalog at Engine startup | `brew-common`, `brew-vector`, `brew-expr`, `brew-catalog` |
| 12 | `brew-parser` | `lib` | Standalone SQL lexer/parser and AST (isolates parser compile time so planner and optimizer iterate rapidly) | `brew-common` |
| 13 | `brew-planner` | `lib` | Binder, logical/physical plan IR, phased logical optimizer (normalization, general correlated subquery decorrelation/`DelimJoin`, equivalence classes, column/predicate pruning, cardinality estimation, join ordering, controlled CTE materialization), Physical Planner (access paths, Runtime Filter and dynamic TopN planning, input-layout remapping) | `brew-common`, `brew-parser`, `brew-expr`, `brew-catalog`, `brew-cellar`, `brew-txn` |
| 14 | `brew-exec` | `lib` | Full SQL vectorized physical operators on `brew-pipeline`: `PhysicalTableScan` (reading Cellar transaction views, Mem-tier, and committed files), Filter, Projection, Runtime Filter build/probe, partitioned parallel Spill-aligned heavy operators (Hash Join, Hash Aggregation/`DISTINCT`, Sort, TopN, Window, Materialized CTE), unified SQL DML and external batch-stream write operators | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-cellar`, `brew-txn`, `brew-catalog`, `brew-expr`, `brew-functions`, `brew-planner` |
| 15 | `brew-formats` | `lib` | Owns the unified `FileFormat` / `FileSource` and external physical stats (`ExternalFileStats`) contracts; aggregates Parquet/CSV/JSON/NDJSON/Arrow IPC implementations, bare external Vortex scanning wrapper (reusing `brew-vortex`), external file table functions (`read_parquet`, `read_csv`, `read_json`, `read_ndjson`, `read_arrow`, `read_vortex`), `COPY TO` file write sinks, and the `arrow` bidirectional conversion module explicitly scoped as an in-memory columnar interchange boundary (not a File Source) | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-vortex`, `brew-catalog`, `brew-functions` |

### Layer 4 · Engine assembly, protocols, client SDK, and binary entry points

| # | Crate | Kind | Core responsibilities | Direct internal dependencies |
| --- | --- | --- | --- | --- |
| 16 | `brew-engine` | `lib` | Standalone `Engine` lifecycle, configuring unified object-native `brew-cellar` against the target `location` (`s3://`/`gs://`/`az://`/`file://`/`mem://`), `DatabaseManager` (on-demand attach/reuse and read-only `system` database), `Session` and prepared-statement invalidation, `system` virtual tables and async diagnostic log writer, User (SCRAM-SHA-256) / API Token auth and pluggable authorization hook | Assembles all Layer 0–3 kernel crates (`brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-metastore`, `brew-txn`, `brew-vortex`, `brew-cellar`, `brew-catalog`, `brew-expr`, `brew-functions`, `brew-parser`, `brew-planner`, `brew-exec`, `brew-formats`) |
| 17 | `brew-tap` | `lib` | BrewTap V1 frame and columnar stream codec + Rust client connection SDK; defaults to codec-only, with the `client` Cargo feature enabling client connectivity (`brew-server` uses default codec-only; `brewtap` CLI and external Rust collectors enable `client`) | `brew-common`, `brew-vector` |
| 18 | `brew-pgwire` | `lib` | PG Wire protocol codec and Simple/Extended/CancelRequest state machine (server-side only) | `brew-common`, `brew-vector` |
| 19 | `brew-server` | `lib` | Independent network listeners (BrewTap / PG Wire / read-only Ops HTTP), Direct TLS and PG `SSLRequest`, handshake/connection/frame guards and backpressure, total request timeout, and graceful shutdown draining | `brew-common`, `brew-engine`, `brew-tap` (default codec), `brew-pgwire` |
| 20 | `brewdb` | `bin` | Standalone database service executable (CLI arguments, config loading, logging init, signal handling, starting `brew-server`) | `brew-server` |
| 21 | `brewtap` | `bin` | BrewTap native CLI client (interactive SQL REPL, single/script execution, Ctrl-C sending BrewTap `Cancel`, streaming batch ingest, Profile display) | `brew-common`, `brew-vector`, `brew-tap` (`client` feature enabled) |

## 3. Dependency topology diagram and key decoupling decisions

### 3.1 Dependency topology diagram

The diagram below shows the unidirectional dependency backbone across the 5 layers (within each layer arrows form a strict DAG; transitive edges to `brew-common` are omitted for clarity):

```text
Layer 4 · Assembly, protocols, and entry points
  [brewdb (bin)]                                             [brewtap (bin)]
        |                                                           |
        v                                                           | (feature = "client")
  [brew-server] -----> [brew-pgwire] ----+                          v
        |          +-> [brew-tap (codec)]+-----------------> [brew-tap (+client)]
        v                                |                          |
  [brew-engine] (assembles Layer 0–3 over target location, zero external metadata DB)
        |   \----------------------------+-------------------+      |
        |                                |                   |      |
========|================================|===================|======|=========
Layer 3 · SQL engine and external formats|                   |      |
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
Layer 2 · Object-native storage and catalog                  |      |
   |                |                    |                   |      |
  [brew-catalog] -> [brew-cellar] (Head Log state / Mem-tier / DV / Compaction / 3-Part GC / 2PC)
     |     |         /   |    \          |                   |      |
=====|=====|========/====|=====\=========|===================|======|=========
Layer 1 · Object-native protocol, transaction protocol, and file foundation
     |     +-------+     |      |                            |      |
     v             v     v      v                            |      |
[brew-metastore] [brew-txn] [brew-vortex]                    |      |
  (HeadLog/Lease/   |         |  |                           |      |
   Store C1–C9)     |         |  +---------------------------+      |
=====|==============|=========|==============================|======|=========
Layer 0 · Core data plane and execution skeleton             |      |
     |              |         |     [brew-pipeline] <--------+------+
     |              |         |       /          \                  |
     v              v         v      v            v                 v
     +------> [brew-runtime] <------+      X   [brew-vector] <------+
                    \                      ^          /
                     v                 (no dependency)v
               [brew-common] (10 cross-layer IDs / LogicalType / Schema / BrewError / modular dotted Config framework)
```

### 3.2 Key decoupling decisions

1. **`brew-vector` and `brew-runtime` retain zero bidirectional dependency.**
   `brew-vector` owns the in-memory columnar format and compressed data structures and borrows cached blocks from `BufferManager` on the zero-copy scan path, without knowing anything about worker pools, I/O scheduling, or cache eviction. Both crates stay strictly zero-dependency in both directions: `brew-runtime::CachedBlockPin` exposes only `as_bytes(&self) -> &[u8]` (plus automatic unpin on `Drop`), while `brew-vector` owns `BufferPin` (`unsafe trait` / ownership-erased pin contract); common downstream crates `brew-vortex` and `brew-cellar` bridge `CachedBlockPin` into `Buffer::Pinned` with zero extra heap allocation. Consequently, `brew-tap`, `brew-pgwire`, `brew-expr`, and `brewtap` depend on `brew-vector` with zero `brew-runtime` pull-in, and `brew-common` never hosts a single-producer/single-consumer cache pin trait.
2. **`brew-pipeline` is independent of SQL and storage.**
   L1 requires queries, writes, and background Data Compaction to share the Morsel-driven Pipeline execution skeleton, yet Data Compaction is physical maintenance inside `brew-cellar` that must neither invoke SQL planning nor depend on `brew-exec`. Placing `Source`/`Operator`/`Sink`, `PipelineSchedule`, `Event`, and `PipelineExecutor` in Layer 0 (`brew-pipeline`) eliminates any `brew-cellar ↔ brew-exec` cycle and enables deterministic concurrency tests for suspension, lossless wakeup, cancellation Lease return, and early Global State release without SQL or storage dependencies.
3. **One unified object-native protocol (removing dual-track catalogs and the local WAL metastore engine).**
   The legacy local Commit WAL/BTree metastore and dual-track catalog split are completely replaced. `brew-metastore` provides the payload-opaque Head Log (`Writer`/`Reader`/`Collector`), JSON Lease, and Store Contract (C1–C9) implementation uniformly over object storage (S3/GCS/Azure), durable local directories (`file://`), and memory (`mem://`). `brew-cellar` builds its deterministic state machine and 2PC directly on `brew-metastore`, while remaining completely independent of `brew-catalog`, SQL parsing/planning/execution, and external format crates.
4. **Complete removal of a standalone hot-write tier; hot and small writes are native to Cellar.**
   High-frequency small transactions and hot-key upserts no longer rely on an external hot log or cross-log watermark alignment. Small writes accumulate in Cellar's native **Mem-tier** in-memory write buffer and commit in groups at acknowledgement points: tiny commits inline their rows directly in Head Log records and flush to L0 `.vortex` files at the next Checkpoint; Mem-tier's Seal (inline shadow) and Checkpoint flush register the snapshot and clear the shadow in the **exact same atomic Head record** (Invariant I16), eliminating dual-log split-brain by construction.
5. **Unified `FileFormat` owned by `brew-formats`, physical split between `brew-vortex` and `brew-formats`, and cache policy owned by `brew-runtime`.**
   - **Semantic unity without reverse naming:** External file format registries (`FileFormat`/`FileSource`) belong to Layer 3 `brew-formats`, keeping external format lists out of Layer 0 `brew-common`. Whether reads pass through the shared `BufferManager` block cache is governed by `brew-runtime`'s `OpenPurpose` / `CachePolicy` (`SharedCache` vs. `BypassCache`), banning reverse naming pointing to upper layers (such as `CellarManaged`) in L0.
   - **Clean stats split & clear Arrow boundary:** Physical file stats belong to `brew-vortex` / `brew-formats`, while DV-aware `exact` table file stats belong to `brew-cellar`. General Apache Arrow interop and Parquet/CSV/JSON ecosystems live exclusively in `brew-formats` and never constrain `brew-vector`'s compressed memory forms or leak into Layer 0 / `brew-vortex`; `brew-cellar` writes deletion vector files (`data/<table_id>/deletions/delete_<uuidv7>.arrow`) via minimal self-contained IPC framing with zero `parquet`/`csv` dependency.
6. **`brew-tap` / `brew-pgwire` / `brewtap` protocol and client isolation.**
   `brew-tap` and `brew-pgwire` depend only on `brew-common` and `brew-vector`, are mutually independent, and bridge to `brew-engine` via `brew-server`. The `brewtap` CLI and external Rust collectors depend only on `brew-tap` (with `client` feature), with zero dependency on `brew-engine`, `brew-server`, `brew-pgwire`, or `brew-runtime`; `brew-server` enables only `brew-tap`'s default codec feature.

## 4. `brew-common` responsibility criteria, foundational contracts, and type ownership

`brew-common` sits at the bottom of Layer 0 under two strict rules: **pure `std` with zero external dependencies** and the **LCA (Lowest Common Ancestor) ownership principle**:

- **No artificial module-count cap—only cross-layer semantic purity:** `brew-common` may grow with genuinely cross-layer foundational capabilities and frameworks (identifiers, logical types, unified errors, modular dotted configuration, etc.).
- **LCA ownership principle:** Any specialized type whose consumers share a common upper-layer ancestor crate belongs in that LCA, never sunk into `brew-common`; single-producer/single-consumer interfaces are never bridged via `brew-common`.
- **Zero reverse naming:** Layer 0 strictly forbids names, variants, or policies referencing higher layers (such as `CellarManaged`, external file format lists, Cellar retention constants `G`/`T`, or subsystem tuning thresholds).

### 4.1 Strongly typed stable IDs, dual numbering (`commit` vs `seq`), and local ID ownership

All identifiers passed across modules, snapshots, or persistence boundaries must be strongly typed wrappers (zero-cost `#[repr(transparent)]` newtypes for single-field IDs, dedicated structs for composite IDs); passing raw `u32`/`u64`/`i64`/`u128` integers across interfaces is prohibited. Stable IDs never embed in-process memory addresses and require no central auto-increment sequence service. `brew-common::id` generates RFC 9562 `UUIDv7` via lock-free atomic state + `thread_local!` entropy (and exposes a lightweight generator helper for upper-layer UUIDv7 IDs).

- **10 cross-stack/protocol IDs retained in `brew-common`:** `DatabaseId`, `SchemaId`, `TableId`, `ColumnId`, `UserId`, `QueryId`, `TxnId` (explicitly non-`Ord`), `AttemptId` (propagated via `BrewError` across protocols), plus the strictly isolated pair `CommitNumber` (`u64`) and `SequenceNumber` (`i64`, enforcing valid row guard `row_seq > 0` via `is_valid_row_seq()`).
- **5 local storage/runtime IDs relocated to their LCAs:** `FileId` and `BlockId` → `brew-runtime`; `LeaseGeneration` and `CommitNumber::format_20_digits()` (via extension trait) → `brew-metastore`; `WriteId` and `FileSeq` → `brew-cellar`.

| ID type | Owner crate | Underlying representation | Scope and invariants |
| --- | --- | --- | --- |
| `DatabaseId` | `brew-common` | `u128` (UUIDv7) | Globally unique stable database identity, coordination-free; dropping and recreating mints a new UUIDv7 |
| `SchemaId` | `brew-common` | `u128` (UUIDv7) | Globally unique stable schema identity, coordination-free |
| `TableId` | `brew-common` | `u128` (UUIDv7) | Globally unique stable table/view identity; table directory named `<slug>-<uuidv7>`; drop and recreate mints a new UUIDv7 |
| `UserId` | `brew-common` | `u128` (UUIDv7) | Globally unique stable user identity linking SCRAM-SHA-256 credentials, API tokens, and authorization |
| `QueryId` | `brew-common` | `u128` (UUIDv7) | End-to-end query identity across Server, Session, Runtime, live `system` views, and diagnostic history (OpenTelemetry TraceID compatible) |
| `TxnId` | `brew-common` | `u128` (UUIDv7) | Globally unique transaction identity for cross-table 2PC paths `transactions/<id>/{intent,decision}` and idempotent verification; **never compare `TxnId` for visibility** |
| `AttemptId` | `brew-common` | `u128` (UUIDv7) | Unique Head CAS attempt identity fixed before sending; propagated via `BrewError` across protocols, names spilled payloads `records/<commit>-<attempt>`, and drives uncertain-write resolution |
| `ColumnId` | `brew-common` | `u32` | Stable intra-table column ID (aligned with Iceberg Field IDs), monotonically allocated via `next_column_id` on schema evolution; rename/reorder preserves ID, drop-and-recreate allocates a fresh ID |
| `CommitNumber` | `brew-common` | `u64` | Dense monotonic commit number (`commit`) within a single Head Log; names log states, batches, checkpoints, floor, uncertain-write resolution, and cache-release pins (20-digit object-key formatter extension lives in `brew-metastore`) |
| `SequenceNumber` | `brew-common` | `i64` | Sparse monotonic sequence number (`seq`) allocated per table; valid data rows strictly require `seq > 0` (`is_valid_row_seq()`), empty-table high water is `0`; used for visibility, deletion vectors, and maintenance cutoffs; maintenance draws no `seq` |
| `FileId` | `brew-runtime` | `u128` (UUIDv7) | Immutable physical file/object identity used by `BufferManager` cache keys and `FileHandle` identity |
| `BlockId` | `brew-runtime` | `(DatabaseId, FileId, u64, u32)` | Combines database identity, file identity, physical version tag, and intra-file block index for globally unique shared block-cache addressing (aligned with [runtime.md](runtime.md) Section 5.1) |
| `LeaseGeneration` | `brew-metastore` | `u64` | Monotonic generation of a write-unit or maintenance-unit lease, persisted in the Head (and in state per unit) as the sole safety fencing mechanism |
| `WriteId` | `brew-cellar` | `u128` (UUIDv7) | Unique identity of a data-file write batch written directly at final key `data/<table_id>/<write_id>_<n>.vortex`; retries mint a fresh `WriteId` |
| `FileSeq` | `brew-cellar` | `u64` | Compact intra-table file sequence assigned on commit inside `TableState`, used by 4 KiB-aligned primary-key LSM-SST locators `(FileSeq, RowIdx, seq)` and mapped to table-relative paths in `TableState` |

### 4.2 Unified error taxonomy (`BrewError` / `ErrorKind`)

`BrewError` pairs a stable semantic enum `ErrorKind` with diagnostic messages, an optional error source chain (`source: Option<Arc<dyn Error + Send + Sync>>`), and structured metadata shared across engine state machines, protocol layers, and differential tests:

- **Semantic categories (`ErrorKind`):** Covers `Syntax`, `Binding`, `Type`, `Unsupported`, `InvalidInput`, `NotFound`, `AlreadyExists`, `ConstraintViolation`, `WriteConflict`, **`Fenced`** (unified variant and name `"FENCED"`, eliminating `LeaseFenced` / `"WRITER_FENCED"` drift), `CommitOutcomeUnknown`, `QueryExpired`, `DataFileMissing` / `DataFileUnreadable`, `IoError` (preserving `std::io::ErrorKind` and error source chain), `ResourceExhausted`, `Authentication` / `PermissionDenied`, `Cancelled` / `Timeout`, `Corruption` (Fail-Closed), and `Internal`.
- **Deterministic protocol mapping and validation:** `ErrorKind` maps deterministically to 5-character ASCII alphanumeric PostgreSQL `SQLSTATE` codes (`with_sqlstate` validates format strictly) and unique BrewTap V1 numeric codes (100% aligned with [server.md](server.md) Section 4.3.2); `Display` emits `query_id`, `txn_id`, `attempt_id`, `table_ids`, and `object_key`.
- **State-machine and retry semantics:**
  - Distinguishes **pre-acceptance errors** (`ErrorStage::PreEngine`, which do not move an explicit transaction into `Failed`) from **SQL transaction-abort errors** (`ErrorStage::Execution`, which transition `InTransaction -> Failed`).
  - Only errors safe to retry against a new snapshot (`WriteConflict` / `Fenced` / `QueryExpired`) are marked retryable; `CommitOutcomeUnknown` is never blindly retried as a new attempt (at the Head Log layer it must resolve via `PreparedAttempt` from the Head or converge in the background) and must never be misrepresented as rolled back.

### 4.3 Modular dotted configuration framework (`brew-common::config`)

`brew-common::config` provides a DataFusion-style modular self-registering dotted configuration framework in pure `std` with zero external dependencies, hardcoding zero subsystem business keys and adding zero proc-macro crates (preserving the 21-member limit):

- **Core traits and declarative macro:** Provides `ConfigField`, `ConfigExtension` (`const PREFIX: &'static str` and `validate(&self)`), `TypeId`-backed `Extensions` TypeMap, `ConfigOptions`, and declarative **`macro_rules! config_namespace!`**, automatically generating `<prefix>.<field>` dotted-key reads/writes, full metadata tables (`ConfigEntry`: `key`/`value`/`default`/`mutability`/`ceiling_key`/`sensitive`/`table_overridable`/`description`), `RESET` / `SHOW` iteration, and sensitive-field redaction.
- A namespace can have multiple segments. The last dot separates the entire registered prefix from the field. Use lowercase snake_case without empty segments, leading or trailing underscores, or repeated underscores. Each dot maps to two underscores in the environment, so `BREWDB_RUNTIME__MEMORY__SOFT_LIMIT_RATIO` selects `runtime.memory.soft_limit_ratio`.
- **General leaf value primitives:** Provides canonicalized `StorageLocation` (structured `bucket`/`prefix`/`path` parsing, rejecting whitespace/empty buckets/control chars and normalizing trailing `/` for consistent `Eq`/`Hash`), `ByteSize` (explicit IEC/SI parsing semantics plus `TiB` display and `from_tib`), and `Ratio` (normalizing `-0.0 -> 0.0` with `Eq`/`Ord`/`Hash`/`Display`/`FromStr`).
- **6-level source precedence, mutability bounds, and atomic transactions:** `ConfigSource` merges strictly in order `Default < ConfigFile < Env < DynamicSystem < Cli < Session` (supporting `BREWDB_*` dotted env mapping and `RESET` / `ALTER SYSTEM RESET` fallback semantics); `ConfigMutability` distinguishes `StartupFrozen`, `DynamicSystem`, `SessionOnly`, and `DynamicSystemWithSessionOverride` (paired with `ceiling_key` capping and `sensitive` redaction); updates execute **`clone -> batch apply -> per-Extension validate() + top-level CrossValidator (covering V1–V8 cross-field invariants) -> atomic publish`** with zero side effects on failure.
- **4-layer runtime snapshots and table-level overrides:** Supports `Static` (startup-frozen) → `Arc<ConfigOptions>` (atomic dynamic-system swap) → `SessionConfigOverrides` (sparse session overrides validating scope and `ceiling_key` on write) → `QueryConfig` (immutable per-query `Arc<ConfigOptions>` with O(1) lock-free `extension::<T>()` on hot paths), plus `table_overridable: bool` and sparse `TableConfigOverrides` reused directly by Cellar's `SetConfig` Action while rejecting non-overridable fields.

### 4.4 `LogicalType`, pure logical `Schema`, and relocated contracts ownership table

- **`LogicalType` and semantic rules (retained in `brew-common::types`):** Single authoritative logical type system with recursive validation, true type-aware `is_orderable()` / `is_hashable()`, lossless implicit casts (rejecting lossy `Int64`/`Int128`/`UInt64`/`Decimal128 -> Float64`, fixing the 39-digit `Int128 -> Decimal128` boundary, tightening `Date32 -> TIMESTAMPTZ`, checking `Struct` `nullable`), and `common_supertype` including `Struct`.
- **Pure logical `Schema` decoupled from execution batches (Route B, owned by `brew-common::schema`):** Keeps only lightweight `Field { name, logical_type, nullable }` and `Schema { fields }`, **strictly omitting mandatory `ColumnId` and global column-name uniqueness** (supporting `SELECT e.id, m.id` self-joins, `SELECT a, a` duplicate projections, and expression-derived columns without `ColumnId`); hot-path `brew-vector::Chunk` carries only `columns`/`row_count`/`selection` without `Schema` (validating on demand via `validate_against(&brew_common::Schema)`); table-unique `ColumnId`, table-unique column names, defaults, primary keys, and constraints live in `brew-catalog` / `brew-cellar`'s `TableDefinition` / `TableSchema`.
- **Relocated contracts LCA ownership table** (eliminating scope creep and reverse naming in `brew-common`):

| Relocated type / capability | Target owner crate | Ownership rationale & bridging |
| --- | --- | --- |
| `BufferPin` (`unsafe trait` / ownership-erased pin), `validate_vector_chunk_size` | `brew-vector` | Consumer owns pin contract (consolidated in `brew-vector::buffer`); single source of truth alongside `brew-vector` root constants |
| `CachedBlockPin` (exposes `as_bytes(&self) -> &[u8]` only), `OpenPurpose` / `CachePolicy`, `FileId`, `BlockId`, `MemoryManagerConfig` | `brew-runtime` | Runtime cache, I/O routing, and memory watermarks live in runtime, removing `CellarManaged` reverse naming; common downstream `brew-vortex` / `brew-cellar` bridges `CachedBlockPin` into `Buffer::Pinned` |
| `LeaseGeneration`, `CommitNumber::format_20_digits()` | `brew-metastore` | Consumed exclusively by Head Log object keys and lease fencing |
| `ViewLag` (canonicalizing `Duration::ZERO == Linearizable`), `DEFAULT_VIEW_LAG` | `brew-txn` | Transaction read-freshness bound `S`, shared acyclically by `brew-txn` / `brew-cellar` / `brew-planner` / `brew-exec` / `brew-engine` |
| `TableReadView`, `ReadView`, `Visibility`, `DeleteKind`, `WriteId`, `FileSeq`, DV-aware `exact` table file stats | `brew-cellar` | Cellar `S`/`G`/`T` retention window, RAII `CommitPinGuard`, 64-bit bitmap visibility kernel, and multi-DV pruning belong to Cellar |
| `FileFormat`, `FileSource`, external physical file stats (`ExternalFileStats`) | `brew-formats` | External format list and source descriptors belong to `brew-formats`; Vortex physical stats (`VortexFileStats`) belong to `brew-vortex` |

### 4.5 Shared metrics

[`brew-common::metrics`](../../../crates/brew-common/src/metrics/mod.rs) is a pure-`std` contract for components in different layers. A service process creates one `MetricsRegistry` for its single Engine and shared Runtime. Sessions and attached databases share it. `system.metrics` and Ops HTTP `/metrics` will read that same instance. Registration takes `&mut self`. The component binds an existing handle, a live reader, or a batch of descriptors and one snapshot function. The registry remains independently constructible and requires no global static, background collector or Runtime dependency. Update a cloned handle directly. Descriptors and collection are available through `&self`.

A `MetricDescriptor` has a dotted name, description, kind, unit and up to eight static label pairs. Names have at least two segments. Segments and keys start with a lowercase ASCII letter and continue with lowercase letters, digits or underscores. Label order is canonical. A family must keep the same kind, histogram limit, unit, description and label keys. Duplicate series, duplicate keys, empty values, identity labels such as `query_id`, and invalid names reject the whole batch. Choose a fixed vocabulary at setup. The registry cannot infer the cardinality of arbitrary values.

`collect()` records one start timestamp and returns detached values in registration order. Each reader runs once. A missing owner omits its group while the descriptors stay registered. Wrong callback arity or kind fails collection without publishing a partial snapshot. There is no cross-component transaction. [Runtime §7.2](runtime.md#72-runtime-metrics) defines the current inventory.

`Counter` and `Gauge` use shared relaxed atomics. Additions saturate at unsigned and signed 64-bit limits respectively. Gauges also support replacement. Collected gauges widen to signed 128-bit integers to retain both signed values and full-width unsigned byte ledgers. Units are counts, bytes, microseconds or nanoseconds.

`Histogram::new(limit)` takes an inclusive `u64` maximum in the descriptor's unit. It uses the [two-digit HDR layout](../../../crates/brew-common/src/metrics/histogram.rs). Values through 255 are exact. Each successive power of two uses 128 more slots. `record_n` clips excess values, includes their multiplicity in `clamped`, and ignores zero weight. Writes allocate nothing. The production path shares atomic buckets, extrema and a two-word unsigned 128-bit clipped sum.

A detached `HistogramSnapshot` computes count from the copied slots. During writes the slots, extrema, clamp count and sum words can describe different instants, including a pending carry. Use a quiescent snapshot for exact statistics. Empty results are zero. Quantiles use nearest rank with floating-point rank calculation and report the inclusive slot high capped by the observed maximum. The slot error is below 1% of the clipped value. Nonpositive quantiles and NaN return the minimum, and values at or above one return the maximum. `buckets()` lists nonempty inclusive intervals with individual counts. Merge adds disjoint sample sets and rejects mismatched limits before mutation. Do not merge successive cumulative snapshots of one source. Counts saturate at `u64::MAX`. On overflow, `overflowed()` is true, sum reports `u128::MAX`, and consumers must disregard means and quantiles.

### 4.6 Process logging

[`brew-common::logging`](../../../crates/brew-common/src/logging/mod.rs) provides a std-only facade. The macros use `Level`, static callsite metadata and a generic `LogRecord` with typed `LogField` values. A `Logger: Send + Sync` implements `enabled`, `log` and `flush`. Common knows nothing about tasks, filters, output queues or metrics. All callers share the same registration.

[`brew-runtime::logging`](../../../crates/brew-runtime/src/logging/mod.rs) owns the sole backend. Call `LogConfig::register(&mut options)` before applying overrides to install both frozen namespaces atomically via `config_namespace!`. The service calls `RuntimeLogger::start(&options, &mut registry, output)` once before creating workers, using the service registry and a `Write + Send + 'static` output such as stderr or a file. The startup reservation permits retry on failure. Publication permanently claims the process slot. Keep the returned guard until workers exit, then call `shutdown()`. Drop drains but ignores errors. Service assembly belongs to M5.1.

| Startup key | Default | Validation |
| --- | --- | --- |
| `log.level` | `info` | `off`, `error`, `warn`, `info`, `debug`, `trace` in increasing verbosity |
| `log.format` | `json` | `json` or `text` |
| `log.filter` | empty | Comma-separated unique `module=level` rules, e.g. `brew_runtime=warn,brew_runtime::io=debug`. Match complete `::` segments, longest prefix first. |
| `log.queue.capacity` | 4096 | 1–65536 records. At a hypothetical 40,000 records/s, 4096 absorbs about 102 ms of stalled output. At 512 bytes per record the payload would be 2 MiB. These are sizing assumptions. Strings vary in size and there is no byte cap. |

`error!`, `warn!`, `info!`, `debug!` and `trace!` default to `module_path!()`. Import only the macros used at module scope, e.g. `use brew_common::{warn, error};`. For example, `info!(target: "io", event_code: "READ", { bytes: n, cached: true }, "read {} blocks", count)`.

Each expansion caches only permanent rejection in one atomic flag. A cold call checks the process ceiling including all overrides and the emergency WARN threshold. Runtime applies the ordered rules once. Pre-registration, writer recursion, saturation and shutdown decisions never poison the cache. Disabled events take no lock, evaluate no arguments, allocate nothing and read no identity. An admitted call reuses the selected logger reference. Literal messages can borrow static text. Runtime masks sensitive fields, removes manual identity keys and captures [CurrentThread](current-thread.md) once.

A full queue drops new events at every severity. A short shared lock protects sender lifetime during reservation and `sync_channel` `try_send` to handle races. The writer encodes and writes each line. Explicit `brew_common::logging::flush()` sends a FIFO request and waits for a writer acknowledgement. Closing stops admission, drains, flushes and joins. A blocked output can delay explicit flush and shutdown indefinitely.

Register one unlabeled batch in the service registry. `log.written_total` counts successful primary writes, `log.dropped_total` counts capacity and disconnect rejections, and `log.write_errors_total` counts failed writes and flushes. `log.queue.depth` includes reservations and excludes the record being written. `log.queue.capacity` is fixed. Final counts remain readable. Emergency stderr writes are best effort and excluded. See [event and privacy rules](server.md#64-structured-runtime-logs-and-key-diagnostic-events) and [measurements](../../perf/4-logging.md).

## 5. Architectural dependency guardrails and automated enforcement (CI rules)

The following 8 hard architectural prohibitions must be enforced in CI from repository creation via a `cargo metadata --format-version 1` dependency-graph script and `cargo-deny`; any violation blocks merge:

| # | Guardrail rule | Allowed scope | Strictly forbidden | Consequence and CI action |
| --- | --- | --- | --- | --- |
| 1 | Strict DAG and no upward dependencies | Higher layers depend on lower layers and upstream crates in the same layer | Any dependency cycle; any lower-layer crate depending on a higher-layer crate | Breaks layered evolution and incremental builds; CI graph check fails immediately |
| 2 | Zero mutual dependency between `brew-vector` and `brew-runtime` | Both depend only on `brew-common`; `brew-runtime::CachedBlockPin` exposes `as_bytes()` only and is bridged into `brew-vector::BufferPin` by common downstream `brew-vortex` / `brew-cellar` | `brew-vector -> brew-runtime` or `brew-runtime -> brew-vector` (including transitive) | Forces protocol and client crates to pull in standalone Runtime; CI graph check fails |
| 3 | `brew-metastore` stays payload-opaque with zero upper-layer or external DB dependencies | May depend only on `brew-common`, `brew-runtime`, and foundational conditional-write object-store / Protobuf crates (`prost`, `blake3`, `object_store`, etc.) | Depending on `brew-cellar`, `brew-catalog`, SQL crates, or any external metadata database (SQLite/RocksDB/LMDB) | Corrupts generic Head Log protocol purity and zero-external-DB invariant; CI graph check & `cargo-deny` fail |
| 4 | `brew-cellar` stays independent of SQL and heavy format ecosystems | Allowed Layer 0, `brew-metastore`, `brew-txn`, and `brew-vortex` | Direct or transitive dependency on `brew-catalog`, Layer 3 SQL crates, `brew-formats` (`parquet`/`csv`), or Layer 4 crates | Forces standalone Cellar tools/tests to pull in SQL server dependencies; CI rejects |
| 5 | Zero heavy ecosystem or network dependencies in `brew-vortex` and all Layer 0 crates | Standard library and lightweight non-intrusive utility crates only | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, or `brew-vortex` depending on `arrow`, `parquet`, `csv`, or any network/protocol crate | Pollutes foundational compile/runtime surface and triggers feature unification bleed; CI graph check & `cargo-deny` fail |
| 6 | `brew-tap` and `brewtap` isolated from server and engine | Depend only on `brew-common`, `brew-vector` (and `brewtap` on `brew-tap`) | `brew-tap` or `brewtap` depending on `brew-engine`, `brew-server`, `brew-pgwire`, or `brew-runtime` | Bloats client binaries and leaks server internals; CI graph check fails |
| 7 | `brew-server` uses `brew-tap` without enabling `client` feature | `brew-server` enables only `brew-tap`'s default codec feature | `brew-tap/client` enabled anywhere in `brew-server`'s dependency tree | Pulls client connection SDK dependencies into the database server; CI `cargo metadata` / `cargo tree` feature assertion fails |
| 8 | Heavy third-party format interop crates confined to `brew-formats` | `parquet`, `csv`, external JSON parsing, and general `arrow` ecosystem allowed as normal dependencies only in `brew-formats` (test helpers allowed in `dev-dependencies` only) | Any other library or binary pulling `parquet`, `csv`, or an external metadata DB in normal dependencies | Leaks external interop dependencies into core engine or storage; CI graph check & `cargo-deny` fail |

## 6. Recommended directory layout and verification checklist

### 6.1 Recommended Cargo Workspace physical layout

Place all **19 library crates under `crates/`** and the **2 binary entry points under `bins/`** so library boundaries and executable outputs are immediately clear. The root `Cargo.toml` declares workspace members and shared dependency versions, paired with `deny.toml` and `xtask/` for automated dependency checking and protocol model verification.

```text
.
├── Cargo.toml                  # Root workspace manifest (members = ["crates/*", "bins/*", "xtask"])
├── deny.toml                   # cargo-deny dependency and ban configuration
├── crates/
│   ├── brew-common/            # Layer 0
│   ├── brew-vector/            # Layer 0
│   ├── brew-runtime/           # Layer 0
│   ├── brew-pipeline/          # Layer 0
│   ├── brew-metastore/         # Layer 1 (Object-native Head Log / Lease / Store Contract C1–C9)
│   ├── brew-txn/               # Layer 1
│   ├── brew-vortex/            # Layer 1
│   ├── brew-cellar/            # Layer 2 (Cellar state machine / Mem-tier / DV / Compaction / 3-Part GC / 2PC)
│   ├── brew-catalog/           # Layer 2
│   ├── brew-expr/              # Layer 3
│   ├── brew-functions/         # Layer 3
│   ├── brew-parser/            # Layer 3
│   ├── brew-planner/           # Layer 3
│   ├── brew-exec/              # Layer 3
│   ├── brew-formats/           # Layer 3
│   ├── brew-engine/            # Layer 4
│   ├── brew-tap/               # Layer 4 (codec by default; feature = "client" enables client SDK)
│   ├── brew-pgwire/            # Layer 4
│   └── brew-server/            # Layer 4
├── bins/
│   ├── brewdb/                 # Layer 4 (standalone database server binary)
│   └── brewtap/                # Layer 4 (BrewTap native CLI client)
└── xtask/                      # Dependency topology checks, CI, model checking, and benchmark wrappers
```

> Note: If tooling requires all workspace members under one directory, `brewdb` and `brewtap` may alternatively reside under `crates/` with `[[bin]]`-only manifests; however, separating `crates/` (libraries) from `bins/` (executables) is preferred for artifact boundary clarity.

### 6.2 Static workspace verification checklist

When initializing the Cargo Workspace skeleton and CI gates, all 6 static checks below must pass:

1. **Full dependency graph and layer guardrails:** Run the `cargo metadata --format-version 1` graph verifier asserting all 21 members (19 libs + 2 bins) match their declared layers, the graph is strictly acyclic, and all 8 rules in Section 5 have zero violations.
2. **Cellar independence and zero SQL / heavy-format dependencies:** `cargo check -p brew-cellar` compiles cleanly, and `cargo tree -p brew-cellar --edges normal` contains only Layer 0 and Layer 1 (`brew-metastore`, `brew-txn`, `brew-vortex`)—never `brew-catalog`, `brew-parser`, `brew-planner`, `brew-expr`, `brew-functions`, `brew-exec`, `brew-formats`, `parquet`, `csv`, or Layer 4 crates.
3. **`brew-metastore` payload opacity and zero external DB:** `cargo tree -p brew-metastore --edges normal` verifies zero dependencies on `brew-cellar`, `brew-catalog`, SQL layers, or any external embedded/remote metadata DB (such as SQLite or RocksDB).
4. **Client isolation from server and engine:** `cargo check -p brewtap` compiles cleanly, and `cargo tree -p brewtap --edges normal` excludes `brew-engine`, `brew-server`, `brew-pgwire`, and `brew-runtime`.
5. **Protocol feature isolation:** `cargo tree -p brew-server --edges normal,features` confirms `brew-tap` does not enable `client`; `cargo tree -p brewtap --edges normal,features` confirms `brew-tap` enables `client`.
6. **Layer 0 bidirectional decoupling:** `cargo tree -p brew-vector --edges normal` and `cargo tree -p brew-runtime --edges normal` confirm zero mutual dependency, and no Layer 0 crate or `brew-vortex` pulls in `arrow`, `parquet`, `csv`, or network protocol crates.
