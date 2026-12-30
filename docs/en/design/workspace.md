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
| 1 | `brew-common` | `lib` | Strongly typed stable IDs (`DatabaseId`, `SchemaId`, `TableId`, `ColumnId`, `WriteId`, `AttemptId`, `FileId`, `FileSeq`, `BlockId`, `TxnId`, `CommitNumber`, `SequenceNumber`, `LeaseGeneration`, `QueryId`, `UserId`), `LogicalType` and logical comparison/hash/cast rules, unified `BrewError` (with deterministic SQLSTATE and BrewTap error-code mappings), minimal `RawBufferPin` abstraction, read-only `ReadView`/`Visibility` contracts, unified `FileFormat`/`FileSource` metadata and ownership policy types, configuration primitives | None |
| 2 | `brew-vector` | `lib` | In-process columnar memory format: `Schema`, multi-form compressed `Vector` (`Flat`/`Constant`/`Sequence`/`Dictionary`/`Gathered`/`BitPacked`/`Rle`/`StringView`/`Fsst`/`List`/`Struct`), `Chunk`, `Selection`, buffer ownership and `RawBufferPin` read-only borrowing, canonicalization and slicing primitives | `brew-common` |
| 3 | `brew-runtime` | `lib` | Single-node shared resource foundation: `WorkerPool` (worker pool and Leases), `MemoryManager` (hierarchical reservations/accounting, exclusive buffer transfer, cross-query reclamation and Spill hooks), `BufferManager` (rereadable block cache, per-query byte pin cap, safe eviction, provides `RawBufferPin` implementation), `FileSystem` (path/URI backend selection and capability validation), `IoManager` (block/private-write/Spill scheduling and backpressure), shared metrics interface | `brew-common` |
| 4 | `brew-pipeline` | `lib` | Standalone Morsel-driven execution skeleton: `Source`/`Operator`/`Sink` traits, `Pipeline`/`MetaPipeline`/`PipelineBuilder`/`PipelineSchedule`, `Event` dependency advancement, `PipelineTask`/`PipelineExecutor` (suspension/lossless wakeup, cancellation returning Leases, early Global State release by last consumer) | `brew-common`, `brew-vector`, `brew-runtime` |

### Layer 1 · Object-native metastore protocol, transaction protocol, and columnar file foundation (zero SQL / Catalog / Planner dependencies)

| # | Crate | Kind | Core responsibilities | Direct internal dependencies |
| --- | --- | --- | --- | --- |
| 5 | `brew-metastore` | `lib` | Unified Object-Native Metastore foundation (aligned with Cayenne `object_store_occ`): implements Store Contract (C1–C9) conditional-write primitives (`put_immutable` + `If-Match` CAS + open-time `probe_conditional_writes`) uniformly over object storage (S3/GCS/Azure), durable local directories (`file://` via staged file + `sync_all` + `link`/rename + dir sync + timestamp floor, process-crash safe), and `mem://`; generic Head Log (`Writer`/`Reader`/`Collector`, single-encode `prost` Protobuf raw-byte copy, Copy Rule, `PreparedAttempt` uncertain-write resolution, incremental Checkpoint Pack container); JSON Leases and `-request.json` polite handoff. **Payload-opaque, zero Cellar action semantics, zero SQL/Catalog dependencies** | `brew-common`, `brew-runtime` |
| 6 | `brew-txn` | `lib` | Generic per-database transaction protocol traits (`DatabaseTransaction`, `DatabaseTransactionManager`, `CommitParticipant`), cross-database `TransactionCoordinator` (on-demand database enlistment enforcing multi-DB read / single persistent write DB), and session `TransactionContext` (`Idle`/`InTransaction`/`Failed` + `TxnState` two-layer state machine) | `brew-common`, `brew-runtime` |
| 7 | `brew-vortex` | `lib` | In-house Vortex codec and Reader/Writer: 13 `main`-parity integer/string encodings (official standard encodings + `brew.*` extension encoding IDs), sampled `Chooser` and `tally`, column pruning and late materialization, predicate and Runtime Filter pushdown, synchronous file/part statistics and mergeable HLL/KMV sketch generation, physical-to-`brew-vector` compressed-form mapping; implements unified `FileFormat` contract with zero heavy third-party dependencies | `brew-common`, `brew-vector`, `brew-runtime` |

### Layer 2 · Object-native storage engine (Cellar) and SQL catalog layer

| # | Crate | Kind | Core responsibilities | Direct internal dependencies |
| --- | --- | --- | --- | --- |
| 8 | `brew-cellar` | `lib` | Object-native table storage and catalog (aligned with Cayenne `cayenne-metastore-actions` + `ObjectNativeCatalog`): builds `catalog/` Name Registry Head Log, per-table Head Logs, and `transactions/<id>/{intent,decision}` cross-table 2PC over `brew-metastore`; typed Protobuf actions and deterministic `apply(state, record)`, content-defined incremental Checkpoint Packs, dual numbering (`commit` vs `seq`), native Mem-tier (atomic Seal/Checkpoint coordination, Invariant I16) and inline small writes, key/position Deletion Vectors (merged `delete_sequence` files and `<= 4 KiB` inline `AddInlineDeleteFiles`), in-house 4 KiB-aligned full-table primary-key LSM-SST (`primary_key_lsm_v1`, `batch_lookup`/`batch_fetch`, L0/L1+ & independent Index Compaction), table/file statistics and NDV HLL sketches, explicit time-column TTL (`TtlSpec`), in-place `ReplaceFiles` and horizontal/vertical Data Compaction (reused by manual `REWRITE`), maintenance beside the writer and concurrent writers, and 3-part reader-write-nothing GC | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-metastore`, `brew-txn`, `brew-vortex` |
| 9 | `brew-catalog` | `lib` | SQL namespace and catalog layer: `CatalogSet` (DuckDB namespace grouping), immutable versioned `TableDefinition`, stable `UUIDv7` object IDs and dependency tracking, 3-level name and session `search_path` resolution, built-in function catalog signatures; integrates SQL DDL and catalog metadata changes into `brew-cellar`'s `catalog/` Name Registry and per-table Head Log atomic commits via `CommitParticipant` | `brew-common`, `brew-metastore`, `brew-txn`, `brew-cellar` |

### Layer 3 · Expressions, functions, parsing, planning, execution, and file format interop

| # | Crate | Kind | Core responsibilities | Direct internal dependencies |
| --- | --- | --- | --- | --- |
| 10 | `brew-expr` | `lib` | Shared logical/physical expression IR (distinguishing logical column bindings from physical input positions with per-phase validation), vectorized expression evaluator and compressed fused kernels, slow-path `fallback` telemetry counters | `brew-common`, `brew-vector` |
| 11 | `brew-functions` | `lib` | Definitions, semantic properties, and vectorized kernels for all built-in scalar, aggregate, specialized window (`rank`/`lag`, etc.), and table functions; registered once into the `system` catalog at Engine startup | `brew-common`, `brew-vector`, `brew-expr`, `brew-catalog` |
| 12 | `brew-parser` | `lib` | Standalone SQL lexer/parser and AST (isolates parser compile time so planner and optimizer iterate rapidly) | `brew-common` |
| 13 | `brew-planner` | `lib` | Binder, logical/physical plan IR, phased logical optimizer (normalization, general correlated subquery decorrelation/`DelimJoin`, equivalence classes, column/predicate pruning, cardinality estimation, join ordering, controlled CTE materialization), Physical Planner (access paths, Runtime Filter and dynamic TopN planning, input-layout remapping) | `brew-common`, `brew-parser`, `brew-expr`, `brew-catalog`, `brew-cellar`, `brew-txn` |
| 14 | `brew-exec` | `lib` | Full SQL vectorized physical operators on `brew-pipeline`: `PhysicalTableScan` (reading Cellar transaction views, Mem-tier, and committed files), Filter, Projection, Runtime Filter build/probe, partitioned parallel Spill-aligned heavy operators (Hash Join, Hash Aggregation/`DISTINCT`, Sort, TopN, Window, Materialized CTE), unified SQL DML and external batch-stream write operators | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-cellar`, `brew-txn`, `brew-catalog`, `brew-expr`, `brew-functions`, `brew-planner` |
| 15 | `brew-formats` | `lib` | Aggregates Parquet/CSV/JSON/NDJSON/Arrow IPC implementations under the unified `FileFormat` contract, bare external Vortex scanning wrapper (reusing `brew-vortex`), external file table functions (`read_parquet`, `read_csv`, `read_json`, `read_ndjson`, `read_arrow`, `read_vortex`), `COPY TO` file write sinks, and the `arrow` bidirectional conversion module explicitly scoped as an in-memory columnar interchange boundary (not a File Source) | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-vortex`, `brew-catalog`, `brew-functions` |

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
               [brew-common] (typed IDs / LogicalType / BrewError / RawBufferPin / ReadView / FileFormat)
```

### 3.2 Key decoupling decisions

1. **`brew-vector` and `brew-runtime` have zero mutual dependency.**
   `brew-vector` owns the in-memory columnar format and compressed data structures and borrows cached blocks from `BufferManager` on the zero-copy scan path, without knowing anything about worker pools, I/O scheduling, or cache eviction. Both crates decouple through the minimal `RawBufferPin` abstraction in `brew-common`: `brew-runtime`'s `BufferManager` implements `RawBufferPin`, and `brew-vector` holds only that trait object to guarantee pin lifetime and automatic release. Consequently, `brew-tap`, `brew-pgwire`, `brew-expr`, and `brewtap` can depend on `brew-vector` with zero `brew-runtime` pull-in.
2. **`brew-pipeline` is independent of SQL and storage.**
   L1 requires queries, writes, and background Data Compaction to share the Morsel-driven Pipeline execution skeleton, yet Data Compaction is physical maintenance inside `brew-cellar` that must neither invoke SQL planning nor depend on `brew-exec`. Placing `Source`/`Operator`/`Sink`, `PipelineSchedule`, `Event`, and `PipelineExecutor` in Layer 0 (`brew-pipeline`) eliminates any `brew-cellar ↔ brew-exec` cycle and enables deterministic concurrency tests for suspension, lossless wakeup, cancellation Lease return, and early Global State release without SQL or storage dependencies.
3. **One unified object-native protocol (removing dual-track catalogs and the local WAL metastore engine).**
   The legacy local Commit WAL/BTree metastore and dual-track catalog split are completely replaced. `brew-metastore` provides the payload-opaque Head Log (`Writer`/`Reader`/`Collector`), JSON Lease, and Store Contract (C1–C9) implementation uniformly over object storage (S3/GCS/Azure), durable local directories (`file://`), and memory (`mem://`). `brew-cellar` builds its deterministic state machine and 2PC directly on `brew-metastore`, while remaining completely independent of `brew-catalog`, SQL parsing/planning/execution, and external format crates.
4. **Complete removal of a standalone hot-write tier; hot and small writes are native to Cellar.**
   High-frequency small transactions and hot-key upserts no longer rely on an external hot log or cross-log watermark alignment. Small writes accumulate in Cellar's native **Mem-tier** in-memory write buffer and commit in groups at acknowledgement points: tiny commits inline their rows directly in Head Log records and flush to L0 `.vortex` files at the next Checkpoint; Mem-tier's Seal (inline shadow) and Checkpoint flush register the snapshot and clear the shadow in the **exact same atomic Head record** (Invariant I16), eliminating dual-log split-brain by construction.
5. **Unified `FileFormat` abstraction + physical split between `brew-vortex` and `brew-formats`.**
   - **Semantic unity:** Under `brew-common`'s `FileFormat`/`FileSource` abstraction, Vortex, Parquet, CSV, JSON/NDJSON, and Arrow IPC integrate equally as file sources. Whether reads pass through the shared `BufferManager` block cache depends on **managed ownership** (Cellar-managed files use the shared cache; bare external files always bypass it), not file format.
   - **Clear Arrow boundary:** General Apache Arrow interop and Parquet/CSV/JSON ecosystems live exclusively in `brew-formats` and never constrain `brew-vector`'s compressed memory forms or leak into Layer 0 / `brew-vortex`; `brew-cellar` writes deletion vector files (`data/<table_id>/deletions/delete_<uuidv7>.arrow`) via minimal self-contained IPC framing with zero `parquet`/`csv` dependency.
6. **`brew-tap` / `brew-pgwire` / `brewtap` protocol and client isolation.**
   `brew-tap` and `brew-pgwire` depend only on `brew-common` and `brew-vector`, are mutually independent, and bridge to `brew-engine` via `brew-server`. The `brewtap` CLI and external Rust collectors depend only on `brew-tap` (with `client` feature), with zero dependency on `brew-engine`, `brew-server`, `brew-pgwire`, or `brew-runtime`; `brew-server` enables only `brew-tap`'s default codec feature.

## 4. `brew-common` cross-layer foundational contracts

`brew-common` sits at the bottom of Layer 0 so all upper crates share stable semantics without coupling to each other. Implementation must adhere to the following contracts:

### 4.1 Strongly typed stable IDs and dual numbering (`commit` vs `seq`)

All identifiers passed across modules, snapshots, or persistence boundaries must be strongly typed wrappers (zero-cost `#[repr(transparent)]` newtypes for single-field IDs, dedicated structs for composite IDs); passing raw `u32`/`u64`/`i64`/`u128` integers across interfaces is prohibited. Stable IDs never embed in-process memory addresses and require no central auto-increment sequence service.

- **`UUIDv7` for global entities and immutable objects:** Databases, schemas, tables, users, queries, transactions, write batches (`WriteId`), uncertain-write attempts (`AttemptId`), and data/DV/blob files use 128-bit `UUIDv7` (or write-scoped unique keys) to guarantee coordination-free uniqueness across nodes.
- **Strict separation of dense Head-level `CommitNumber` (`commit`) and sparse table-level `SequenceNumber` (`seq`):**
  - `CommitNumber` (`u64`) increments densely by `+1` on every accepted Head CAS of a Head Log, uniquely naming log states, batch objects `wal/<first_commit>`, Checkpoints `checkpoints/<commit>`, uncertain-write resolution targets, and local cache-release pins.
  - `SequenceNumber` (`i64`) is allocated monotonically per table while buffering (sparse because a crashed buffer leaves a gap) and orders row visibility, key/position deletions, compaction/bake cutoffs, and high-water checks. Background maintenance (compaction, bake, cold promotion) never draws a new `seq`. Comparing or conflating `commit` and `seq` across domains is strictly prohibited.

| ID type | Underlying representation | Scope and invariants |
| --- | --- | --- |
| `DatabaseId` | `u128` (UUIDv7) | Globally unique stable database identity, coordination-free; dropping and recreating mints a new UUIDv7 |
| `SchemaId` | `u128` (UUIDv7) | Globally unique stable schema identity, coordination-free |
| `TableId` | `u128` (UUIDv7) | Globally unique stable table/view identity; table directory named `<slug>-<uuidv7>`; drop and recreate mints a new UUIDv7 |
| `UserId` | `u128` (UUIDv7) | Globally unique stable user identity linking SCRAM-SHA-256 credentials, API tokens, and authorization |
| `QueryId` | `u128` (UUIDv7) | End-to-end query identity across Server, Session, Runtime, live `system` views, and diagnostic history (OpenTelemetry TraceID compatible) |
| `TxnId` | `u128` (UUIDv7) | Globally unique transaction identity for cross-table 2PC paths `transactions/<id>/{intent,decision}` and idempotent verification; **never compare `TxnId` for visibility** |
| `WriteId` | `u128` (UUIDv7) | Unique identity of a data-file write batch written directly at final key `data/<table_id>/<write_id>_<n>.vortex`; retries mint a fresh `WriteId` |
| `AttemptId` | `u128` (UUIDv7) | Unique Head CAS attempt identity fixed before sending; names spilled payloads `records/<commit>-<attempt>` and drives uncertain-write resolution |
| `FileId` | `u128` (UUIDv7) | Unique upload identity for deletion vectors (`delete_<uuidv7>.arrow`), primary-key LSM-SST files (`index/pk/<file_id>.sst`), and metadata blobs (`blobs/<uuidv7>`) |
| `FileSeq` | `u64` | Compact intra-table file sequence assigned on commit inside `TableState`, used by 4 KiB-aligned primary-key LSM-SST locators `(FileSeq, RowIdx, seq)` and mapped to table-relative paths in `TableState` |
| `ColumnId` | `u32` | Stable intra-table column ID (aligned with Iceberg Field IDs), monotonically allocated via `next_column_id` on schema evolution; rename/reorder preserves ID, drop-and-recreate allocates a fresh ID |
| `CommitNumber` | `u64` | Dense monotonic commit number (`commit`) within a single Head Log; names log states, batches, checkpoints, floor, uncertain-write resolution, and cache-release pins |
| `SequenceNumber` | `i64` | Sparse monotonic sequence number (`seq`) allocated per table; every `seq` in a table's new record must strictly exceed prior committed `seq`s; used for visibility, deletion vectors, and maintenance cutoffs; maintenance draws no `seq` |
| `LeaseGeneration` | `u64` | Monotonic generation of a write-unit or maintenance-unit lease, persisted in the Head (and in state per unit) as the sole safety fencing mechanism |
| `BlockId` | `(DatabaseId, FileId, u64, u32)` or equivalent composite | Combines database identity, file identity, physical version tag, and intra-file block index for globally unique shared block-cache addressing (aligned with [runtime.md](runtime.md) Section 5.1) |

### 4.2 Unified error taxonomy (`BrewError` / `ErrorKind`)

`BrewError` pairs a stable semantic enum `ErrorKind` with diagnostic messages and structured metadata shared across engine state machines, protocol layers, and differential tests:

- **Semantic categories (`ErrorKind`):** Covers at least `Syntax`, `Binding` (including ambiguity and missing objects), `Type`, `ConstraintViolation`, `WriteConflict` (including `ApplyError::Lost` and table definition version conflicts), `Fenced` (lease superseded), `CommitOutcomeUnknown`, `QueryExpired` (query outlived retention `T`), `DataFileMissing` / `DataFileUnreadable`, `ResourceExhausted`, `Authentication` / `PermissionDenied`, `Cancelled` / `Timeout` (including head-read deadline `G`), `Corruption` (checksum/integrity failure, Fail-Closed), `Unsupported` (unknown format version, feature, or action), and `Internal`.
- **Deterministic protocol mapping:** `brew-pgwire` and `brew-tap` map `ErrorKind` deterministically to standard PostgreSQL `SQLSTATE` and BrewTap error codes without parsing free-form text.
- **State-machine and retry semantics:**
  - Distinguishes **pre-acceptance errors** (protocol framing, pre-execution auth/permission rejections, which do not move an explicit transaction into `Failed`) from **SQL transaction-abort errors** (which transition `InTransaction -> Failed`).
  - Only errors safe to retry against a new snapshot are marked retryable; `CommitOutcomeUnknown` is never blindly retried as a new attempt (at the Head Log layer it must resolve via `PreparedAttempt` from the Head or converge in the background) and must never be misrepresented as rolled back.

### 4.3 Zero-copy borrowing contract (`RawBufferPin`)

`RawBufferPin` is the sole cross-layer contract allowing `brew-vector` to borrow cached blocks from `BufferManager` with zero copy:

- Exposes only read-only byte-slice access (`fn as_bytes(&self) -> &[u8]`) and automatic unpin on `Drop`.
- Bounded by `Send + Sync + 'static` so `Vector`/`Chunk` values can safely move across worker threads or share references.
- Exposes no `BufferManager` internal locks, S3-FIFO state, block handles, or pool references; per-query pin accounting and unpin notifications stay completely encapsulated inside `brew-runtime`.

### 4.4 Other shared foundational contracts

In addition to the three core contracts above, `brew-common` hosts:

- **`LogicalType` and semantic rules:** The single authoritative logical type system plus unified comparison, hashing, implicit casting, and NULL semantics.
- **Read-only `ReadView` / `Visibility` contracts:** Constructed by `brew-cellar` and passed to `brew-catalog`, storage readers, and scan paths, carrying per-table confirmed `(TableId, CommitNumber)` views and `seq` visibility predicates without leaking storage internals.
- **Unified `FileFormat` / `FileSource` metadata and ownership policy:** Declares format kind, managed ownership (Cellar-managed via shared cache vs. bare external bypassing shared cache), and basic file-level statistics types.
- **Configuration primitives:** Target `location` URI, startup-frozen config, runtime-tunable config, and session config primitives with validation helpers.

## 5. Architectural dependency guardrails and automated enforcement (CI rules)

The following 8 hard architectural prohibitions must be enforced in CI from repository creation via a `cargo metadata --format-version 1` dependency-graph script and `cargo-deny`; any violation blocks merge:

| # | Guardrail rule | Allowed scope | Strictly forbidden | Consequence and CI action |
| --- | --- | --- | --- | --- |
| 1 | Strict DAG and no upward dependencies | Higher layers depend on lower layers and upstream crates in the same layer | Any dependency cycle; any lower-layer crate depending on a higher-layer crate | Breaks layered evolution and incremental builds; CI graph check fails immediately |
| 2 | Zero mutual dependency between `brew-vector` and `brew-runtime` | Both depend only on `brew-common` and connect via `RawBufferPin` | `brew-vector -> brew-runtime` or `brew-runtime -> brew-vector` (including transitive) | Forces protocol and client crates to pull in standalone Runtime; CI graph check fails |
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
