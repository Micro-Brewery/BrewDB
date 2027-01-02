# BrewDB Phase 1 Engineering Implementation Roadmap (M0–M5)

[中文](../zh/roadmap.md) · English

> **Delivery order.** M0.4 unifies file access. M1 verifies transactions and recovery in BrewDB Ledger. M2 delivers `BrewCatalog` first. M3–M5 use managed tables by default. Standalone work ON.1–ON.5 runs in parallel after managed contract verification and has its own acceptance gate.

## 1. Document Positioning and Execution Principles

### 1.1 Document Scope and Design Baseline Mapping

This roadmap sits at the engineering execution layer of the repository documentation, turning the architecture and detailed designs into an actionable plan for parallel development and PR-by-PR verification:

- **Upstream Goals & System Architecture:** [Product Positioning and Design Goals (L0)](arch/goal.md), [System Architecture (L1)](arch/architecture.md).
- **Seven L2 Subsystem Detailed Designs:** [Workspace & Foundational Contracts](design/workspace.md), [Runtime & Pipeline](design/runtime.md), [Vector Engine & Functions](design/vector-engine.md), [Ledger, Cellar Catalog & Transactions](design/ledger-txn.md), [Cellar Table Format & Storage Engine](design/cellar.md), [Query Engine & External Formats](design/query-engine.md), [Server Layer, Protocols & Observability](design/server.md).

### 1.2 Four Hard Engineering Principles

1. **Bounded PR Scope (1–2 PR Closure):** Every Slice closes cleanly within 1–2 independently reviewable and mergeable PRs, avoiding multi-week unreviewable mega-branches.
2. **Explicit dependencies.** Follow the five layers in [Workspace](design/workspace.md) and parallelize according to Section 3.
3. **Gates First (Positive & Negative Automated Verification):** Every Slice ships with mandatory automated verification (including Store Contract C1–C9 positive/negative suites, protocol invariant I1–I16 model checks, compressed vs. forced-`Flat` differential checks, and tight-`QueryBudget` forced-Spill zero-OOM equivalence).
4. **Contracts First (Traits / Schemas / Guardrails Before Logic):** Freeze `brew-common` foundational contracts (incl. pure logical `Schema`/`Field` and modular dotted config framework), `brew-vector` core data plane (11-`Form` `Vector` / schema-free hot-path `Chunk` / `Selection` / `BufferPin` borrowing / `DictIdentity`), shared Runtime/Pipeline foundations, Store Contract C1–C9 abstractions, and CI dependency guardrails in M0, and enforce "Contract-First PRs" at M1–M5 entry Slices to eliminate temporary placeholders and cross-layer rework.

### 1.3 Phase 1 Scope Boundaries and Phase 2 Deferrals

This roadmap aligns strictly with Section 6 (Phase 1 Non-Goals and Future Evolution) of [Product Positioning and Design Goals (L0)](arch/goal.md); the following capabilities are excluded from M0–M5 and receive no new Phase 1 design documents:

- **Cross-table physical Graph Link deferred to Phase 2:** Phase 1 does not add `graph-link.md` and does not introduce cross-table physical row-pointer maintenance (Predefined Joins / CSR adjacency join indexes) atop object-native immutable files and background compaction; Phase 1 join acceleration focuses on standard vectorized execution, compressed execution, and strong Runtime Filters (Range / Bloom / Exact Key Bitmap) / Predicate Transfer (`brew-vector` reserves `Form::Gathered` in `M0.2`, and Cellar reserves per-table `features` extension flags in the Head Log).
- **Optional single-table auxiliary indexes driven by measured hotspots:** Only after M4 (`M4.4` correctness parity and continuous `querybrew` profiling) and M5 (`M5.4` full benchmark verification) run TPC-H, ClickBench, and agent suites with per-query comparisons against original `main` will optional immutable single-table auxiliary indexes (such as Value Postings, Text-gram Sketches, and Certified Exact Summaries) and Phase 2 cross-table Graph Link (Join Index / factorized execution) be evaluated on demand against measured bottlenecks.
- **Other Phase 2+ deferred capabilities:** Multi-node distributed execution (MPP) and shared read replicas, remote maintenance nodes and concurrent writers, external lake table mounting (such as Iceberg), as well as the optional evolution Slice RBAC Plan B (`M5.5`), which does not block Phase 1 delivery.

## 2. Macro Phase Overview (M0–M5)

| Phase | Phase Name & Core Objective | Core Slices | End-to-End Phase Capability | Phase Exit Gate |
| --- | --- | --- | --- | --- |
| **M0** | **Engineering Foundation, Data Plane & Store Contracts:** Establish the 22-member Workspace, `brew-vector` core data plane, shared Runtime/Pipeline skeleton, and conditional-write store layer | `M0.1`–`M0.4` (4) | Compilable 5-layer Workspace, frozen `brew-vector` 11-`Form` data plane & `DictIdentity` contract, lost-wakeup-free Morsel skeleton compiled against real `Chunk`, hierarchical memory & S3-FIFO block cache, conditional-write store across S3/`file://`/`mem://` | Zero violations of all 8 dependency guardrails (incl. zero `brew-runtime` dep in `brew-vector`); `Buffer::Pinned` alignment & `DictIdentity` gates pass; 100k suspend/wake races with 0 lost wakeups; Store Contract **C1–C9** positive/negative pass; `file://` random `SIGKILL` recovery 100% pass |
| **M1** | **BrewDB Ledger and transactions** | `M1.1`–`M1.4` (4) | Versioned storage, conditional transactions, durable decisions and recovery | Concurrent conflicts, idempotence, process crashes and lost replies verified |
| **M2** | **Managed Cellar, Vortex and table storage** | `M2.1`–`M2.8` (8) | BrewCatalog supports creation, reads, writes, point lookups, updates, compaction, GC and restart | Managed contract suite passes. Strict-standard `brew-vortex` bidirectional cross-read/write 100% parity with official reference; 13-codec zero compression regression; PK Bloom miss rejection >99%; **I16** atomic shadow clear & manual `REWRITE` / independent Index Compaction pass |
| **M3** | **Vector Engine Kernels & Minimal SQL Closure (Walking Skeleton):** Complete `brew-vector` operator primitives, `brew-expr`, `brew-functions`, SQL frontend, and basic execution | `M3.1`–`M3.4` (4) | In-process `brew-engine` running end-to-end DDL, DML, scans, PK lookups, and basic analytical SQL across both `file://` and S3-compatible object storage | 11 `Form`s × `Selection` × `Validity` 100% equivalent to forced `Flat`; zero separate `FunctionRegistry`; Cellar Scan `S`/`G`/`T` & `QueryExpired` fault injection pass; dual-store end-to-end SQL suite green |
| **M4** | **Full Optimizer, Spillable Heavy Operators & External Formats:** Add decorrelation, DPccp, full spillable operators, I12 DML & `brew-formats` | `M4.1`–`M4.5` (5) | Full analytical SQL capability (TPC-H / ClickBench / correlated subqueries / windows), bounded-memory spill, I12 serializable DML, and 5 external formats | 100% DuckDB differential equivalence on core analytical suites; DPccp 20-run byte-identical determinism; 5%–15% `QueryBudget` forced-Spill zero-OOM equivalence; zero heterogeneous dictionary mismerge; zero heavy-format leak in `brew-cellar` |
| **M5** | **Server Layer, Dual Protocols & Observability Delivery:** Ship standalone `brewdb`, BrewTap V1, `brewtap` CLI, PG Wire v3, security & full acceptance | `M5.1`–`M5.4` (4) + opt `M5.5` | Deployable standalone single-node service with dual protocols, TLS/SCRAM/Token, two-tier authz, 18 `system.*` views, Ops HTTP & full benchmark verification | BrewTap single-in-flight / TCP backpressure / `< 100 ms` cancel release pass; `psql`/`tokio-postgres`/`psycopg`/JDBC green; fail-closed boot & graceful shutdown 0 leaks; begin L0/L1 DuckDB ≥10× & zero-regression vs. `main` benchmark gates |
| **ON** | **Standalone Cellar catalog** | `ON.1`–`ON.5` (5) | Head Log, leases, checkpoint, 2PC and GC | M2.3 trace parity, two-RTT cold open, uncertain outcome resolution and I1–I16 positive and negative tests |

## 3. Parallel Development Topology (DAG & Convergence Points)

M0.4 leads into M1. After M2.2c-1 delivers in-memory Vortex file support, manifest integration in M2.2c-2 and data file development in M2.4 can proceed in parallel. Vector kernels in M3.1 can start after M0.2. M2.3 verifies managed metadata end to end. M2.8 integrates file-backed tables and M3.4 exercises them through SQL. Arrows indicate prerequisites.

```mermaid
flowchart LR
    M01["M0.1 Workspace Skeleton & Dep Gates"]
    M02["M0.2 brew-vector Core Data-Plane Contracts"]

    subgraph T1["Main path · Filesystem and managed metadata"]
        direction LR
        M03["M0.3 Runtime & Pipeline Skeleton"]
        M04["M0.4 Conditional Writes & Store C1–C9"]
        M11["M1.1 Ledger contract"]
        M12["M1.2 Durable Ledger"]
        M13["M1.3 Atomic decisions"]
        M14["M1.4 Transactions and recovery"]
        M21["M2.1 CellarCatalog and state"]
        M03 --> M03d["M0.3d Managed allocation"] --> M03e["M0.3e Metrics"] --> M03f["M0.3f Process logging"] --> M04 --> M11 --> M12 --> M13 --> M14 --> M21
    end

    subgraph T2["Track 2 · Columnar Format & Table Storage"]
        direction LR
        M24["M2.4 Vortex data files and 13 codecs"]
        M25["M2.5 4 KiB PK LSM-SST (primary_key_lsm_v1)"]
        M26["M2.6 Mem-tier / Inline Writes & I16"]
        M27["M2.7 Deletion Vectors & Coverage"]
        M28["M2.8 Stats / TTL / Compaction / REWRITE"]
        M22ab["M2.2a–b Table metadata and commits"]
        M22c1["M2.2c-1 Vortex in memory"]
        M22c2["M2.2c-2 Manifest root and leaves"]
        M22def["M2.2d–f Checkpoints, Catalog and BrewCatalog"]
        M23["M2.3 Managed contract tests"]
        M21 --> M22ab --> M22c2 --> M22def --> M23 --> M25
        M22c1 --> M22c2
        M22c1 --> M24
        M24 --> M25
        M25 --> M26 --> M27 --> M28

    end

    subgraph T3["Track 3 · Vector Kernels & SQL Frontend"]
        direction LR
        M31["M3.1 brew-vector Primitives & brew-expr Fused Kernels"]
        M32["M3.2 Parser / Binder / system Built-ins"]
        M31 --> M32
    end

    subgraph T4["Track 4 · Verification Harness"]
        direction LR
        H1["C1–C9 Positive/Negative & SIGKILL Harness"]
        H2["I1–I16 Stateright Model Checker & Fault Proxy"]
        H1 --> H2
    end

    M01 --> M02
    M02 --> M03
    M02 --> M22c1
    M03 --> M22c1
    M02 --> M31
    M01 --> H1

    H1 -.->|"verifies"| M04
    H2 -.->|"verifies"| ON5
    M23 --> M32
    M23 --> ON1["ON.1 Head Log"] --> ON2["ON.2 Lease"] --> ON3["ON.3 Replay"] --> ON4["ON.4 2PC"] --> ON5["ON.5 GC + I1–I16"]
    M28 --> ON5

    G_M2(("Gate M2 · Cellar Storage Closure"))
    M28 --> G_M2

    subgraph S3["M3 · Walking Skeleton Convergence"]
        direction LR
        M33["M3.3 Pipeline Scheduling & Deep Cellar Scan"]
        M34["M3.4 Core Operators & brew-engine Dual-Store SQL"]
        M33 --> M34
    end

    G_M2 --> M33
    M32 --> M33

    G_M3(("Gate M3 · Minimal SQL Closure"))
    M34 --> G_M3

    subgraph S4["M4 · Full Analytical Engine & External Formats"]
        direction LR
        M41["M4.1 Logical Rules & DelimJoin/MarkJoin Unnesting"]
        M42["M4.2 Cost Model & Budgeted DPccp"]
        M43["M4.3 Spillable Heavy Ops I (HashJoin / HashAgg)"]
        M44["M4.4 Spillable Heavy Ops II (Sort / TopN / Window)"]
        M45["M4.5 I12 DML Footprints & brew-formats"]
        M41 --> M42
        M43 --> M44
    end

    G_M3 --> M41
    G_M3 --> M43
    G_M3 --> M45

    G_M4(("Gate M4 · Full Analytical Engine"))
    M42 --> G_M4
    M44 --> G_M4
    M45 --> G_M4

    subgraph S5["M5 · Server Layer, Dual Protocols & Delivery"]
        direction LR
        M51["M5.1 brew-server Lifecycle / Sessions / Cancel / Config"]
        M52["M5.2 BrewTap V1 & brewtap CLI"]
        M53["M5.3 PG Wire v3 & Driver Suite"]
        M54["M5.4 Two-Tier Authz / system.* / Ops HTTP / Full Gate"]
        M55["M5.5 (Optional Evolution) RBAC Plan B"]
        M51 --> M52
        M51 --> M53
        M52 --> M54
        M53 --> M54
        M54 -.-> M55
    end

    G_M4 --> M51
```

## 4. Module Interface Freeze Stages and Contract-First Rules

To prevent both "widespread rework from temporary placeholder types when foundational data planes lag" and "rigid signatures from locking high-level APIs before real downstream constraints surface", all 23 workspace members follow a **three-tier staged interface freeze policy**.

### 4.1 Three-Tier Interface Freeze Policy

1. **Design baseline.** Follow the [workspace](design/workspace.md) target graph and [catalog contract](design/ledger-txn.md). M1.2 selects the storage backend. M2.2 specifies Cellar encoding and catalog semantics before mapping them to Ledger.
2. **Layer 0/1 Shared Cross-Track Code Interfaces (Frozen in M0):** Every foundational type, data-plane structure, and base trait shared directly across parallel tracks is frozen as real compilable Rust code in M0 with zero temporary placeholders:
   - **`M0.1` (`brew-common` & LCA boundary alignment):** Freezes `DatabaseId` and `QueryId` in pure `std`, `LogicalType`, pure logical `Schema`/`Field`, `BrewError`/`ErrorKind` (unified `Fenced`), modular dotted config framework (`config_namespace!` / `ConfigOptions` / 6-level precedence / atomic validation / 4-layer snapshots / `TableConfigOverrides`), relocated LCA contracts in target crates, and all 8 CI dependency guardrails;
   - **`M0.2` (`brew-vector` data plane):** Freezes `VECTOR_SIZE = 8192`, 3-state `Buffer<T>` & `BufferPin` borrowing, `Validity`/`Live<'l>`, `Selection`, 16B `StringView`, all 11 `#[non_exhaustive] Form`s, physical `Data`, schema-free hot-path `Chunk` (with `validate_against(&brew_common::Schema)`), `DictIdentity`, and minimal constructors—letting `brew-pipeline` and `brew-vortex` compile directly against real types from Day 1;
   - **`M0.3` (`brew-runtime` / `brew-pipeline`):** Freezes `WorkerPool`/`MemoryManager`/`BufferManager`/`IoManager` resource traits and the `Source`/`Operator`/`Sink`/`PipelineSchedule`/`TaskState`/`CancelToken` execution skeleton;
   - **`M0.4` (`brew-filesystem` Store C1–C9):** Freezes conditional-write store primitive traits (`put_immutable`/`If-Match` CAS/`probe_conditional_writes`) and the Store Contract (C1–C9) positive/negative conformance interface.
3. **Subsystem External Boundary Interfaces (Frozen via "Contract-First PRs" at Entry Slices):** Upper subsystems in M1–M5 are intentionally NOT locked in M0; instead, upon entering each phase's entry Slice, teams enforce a strict **Contract-First PR** two-step workflow:
   - **Step 1 (Contract PR):** The first small PR introduces only the subsystem's public Rust traits, core struct/enum signatures, binary layouts, wire frame definitions, and error-code mappings with minimal compile stubs and doc comments; once reviewed and merged, downstream parallel tracks immediately build against the stable signatures;
   - **Step 2 (Implementation & Gate PRs):** Subsequent PRs populate internal algorithms, fault injection, and automated acceptance gates atop the frozen signatures; any necessary breaking change to a frozen cross-crate signature must land via an explicit PR updating all affected callers and the corresponding L2 design doc in sync.

### 4.2 Core Rust Interface Freeze Matrix Across All 23 Workspace Members

| # | Member | Layer / Kind | Freeze Mechanism | Entry Freeze Slice | Frozen Public Interfaces (Traits / Types / Schemas / Protocols) |
| --- | --- | --- | --- | --- | --- |
| 1 | `brew-common` | Layer 0 · `lib` | Frozen in M0 | `M0.1` | `DatabaseId` and `QueryId`, `LogicalType`, pure logical `Schema`/`Field`, `BrewError`/`ErrorKind` (unified `Fenced`), modular dotted config framework (`config_namespace!` / `ConfigField` / `ConfigExtension` / `ConfigOptions` / `TableConfigOverrides`) |
| 2 | `brew-vector` | Layer 0 · `lib` | Frozen in M0 + Extension | `M0.2` (data plane), `M3.1` (kernels) | `M0.2` freezes `Vector`, 11 `Form`s, `Data`, schema-free hot-path `Chunk` (with `validate_against(&brew_common::Schema)`), `Buffer<T>`, `BufferPin`, `validate_vector_chunk_size`, `Validity`/`Live<'l>`, `Selection`, `StringView`, `DictIdentity`; `M3.1` freezes `for_each_layout!` primitives & dictionary check kernels |
| 3 | `brew-runtime` | Layer 0 · `lib` | Frozen in M0 | `M0.3` | `WorkerPool`/`RunnableTask`/`WorkerLease`/`TaskPriority`, `MemoryManager`/`MemoryTracker`/`Allocator`/`Allocation`/`Arena`/`MemoryManagerConfig`/`MemoryScope`/`MemoryPool`/`MemoryReservation`/`SpillHandle`, `BufferManager`/`BlockId`/`CachedBlockPin`, `OpenPurpose`/`CachePolicy`/`IoManager`/`IoBackend` |
| 22 | `brew-filesystem` | Layer 0 · `lib` | M0.4 | `M0.4` | `FileSystem`, `FileId`, `FileHandle`, `FileSystemConfig`, `FileOpenOptions`, C1–C9 |
| 4 | `brew-pipeline` | Layer 0 · `lib` | Frozen in M0 | `M0.3` | `Source`/`Operator`/`Sink`, `SourceResult`/`OperatorResult`/`SinkResult`/`FinalizeResult`, `Pipeline`/`MetaPipeline`/`PipelineBuilder`/`PipelineSchedule`/`Event`, `TaskState`/`WaitCause`/`CancelToken` |
| 5 | `brew-ledger` | Layer 1 · `lib` | Contract first | `M1.1`–`M1.4` | Versioned keys, snapshots, conditional transactions and decision lookup. Embedded storage uses SlateDB. |
| 23 | `brew-ledger-slate` | Layer 1 · `lib` | M1.2c | `M1.2c-2` | Persistent Ledger and private filesystem adapter. |
| 6 | `brew-txn` | Layer 1 · `lib` | Contract-First PR | `M1.4` | `TransactionManager`, `Transaction`, `MetaTransaction`, `TransactionContext` (`Idle`/`InTransaction`/`Failed`), and `TxnState` |
| 7 | `brew-vortex` | Layer 1 · `lib` | Contract-First PR | `M2.2c-1`, `M2.4` | In-memory reads and writes of complete Vortex files, basic array encodings, `.vortex` Footer/Postscript layout, `vortex_core_v1`/`vortex_brew_ext_v1` codec ID registry, `VortexFileFormat` (implementing `FileFormat`), `VortexReader`/`VortexWriter`, `Chooser`/`tally` & HLL/KMV stats API |
| 8 | `brew-cellar` | Layer 2 · `lib` | Contract-First PR | `M2.1`, `M2.2a`–`M2.2b`, `M2.2c-2`, `M2.2d`, `M2.5`–`M2.8`, `ON.1`–`ON.5` | `CellarCatalog`, `TableState`, `TableMetadata`, `ManifestRoot`, `ManifestLeaf`, `Action`, `Commit`, `apply`, `TableStorage`, `batch_lookup` / `batch_fetch`, Mem-tier, DV, `TtlSpec`, `ReplaceFiles`. ON → `ObjectNativeCatalog`, Head Log, Lease, checkpoint, 2PC. |
| 9 | `brew-catalog` | Layer 2 · `lib` | Contract-First PR | `M2.2e`–`M2.3`, `M3.2` | `BrewCatalog`, database-local DDL coordination, `CatalogNamespace`, `TableEntry`, `ResolutionFingerprint`, built-in function catalog |
| 10 | `brew-expr` | Layer 3 · `lib` | Contract-First PR | `M3.1` | Shared `ExprArena`/`ExprId`, staged `ColumnRef::{Bound,Input}`, `ExprNode`, `validate_logical`/`validate_physical`, `ExpressionExecutor`/`ExpressionState`, and `KernelKind`/`FormTag` `Fallback` telemetry |
| 11 | `brew-functions` | Layer 3 · `lib` | Contract-First PR | `M3.2` | `FunctionDescriptor` (`Volatility`/`NullBehavior`/`ErrorBehavior`), `ScalarFunction`, `AggregateFunction` (In-Place compact byte-state layout), `WindowFunction`, `TableFunction`/`TableBatchResult` & `register_builtins` |
| 12 | `brew-parser` | Layer 3 · `lib` | Contract-First PR | `M3.2` | SQL `Parser` entry point, immutable statement/expression `AST` definitions, and lexical/syntax `Span` error contract |
| 13 | `brew-planner` | Layer 3 · `lib` | Contract-First PR | `M3.2` (logical), `M3.3`/`M4.2` (phys/cost) | `M3.2` freezes `Binder` & strongly typed `LogicalPlan` IR; `M3.3` freezes `PhysicalPlan` & physical slot remapping; `M4.2` freezes `JoinOrderSolver` trait & deterministic `JoinOrderBudget` |
| 14 | `brew-exec` | Layer 3 · `lib` | Contract-First PR | `M3.3` (scan), `M4.3`/`M4.5` (spill/DML) | `M3.3` freezes `ExecutionContext`, 3 scan operators & Runtime Filter hooks; `M4.3` freezes `SpillManager`; `M4.4` freezes `ExplainAnalyzeReport`; `M4.5` freezes DML Read/Write Footprint contracts |
| 15 | `brew-formats` | Layer 3 · `lib` | Contract-First PR | `M4.5` | `FileFormat`-backed table functions (`read_parquet`/`read_csv`/`read_json`/`read_ndjson`/`read_arrow`/`read_vortex`), streaming `COPY FROM/TO` sinks, and standalone in-memory `arrow` bidirectional conversion API |
| 16 | `brew-engine` | Layer 4 · `lib` | Contract-First PR | `M3.4` (engine), `M5.1`/`M5.4` (srv/auth) | `M3.4` freezes `Engine`/`DatabaseManager`/`Session` & result streams; `M5.1` freezes lifecycle/config/cancel APIs; `M5.4` freezes `Authenticator`, `Authorizer` (`AuthzObject`/`PrivilegeAction`) & `system.*` views |
| 17 | `brew-tap` | Layer 4 · `lib` | Contract-First PR | `M5.2` | `"BTAP"` 16B binary header & `Version = 1` wire schema, `brew_vec_v1`/`arrow_ipc_v1` columnar payload codecs, and default codec vs. `client` feature (`Client`/`IngestWriter`) isolation boundary |
| 18 | `brew-pgwire` | Layer 4 · `lib` | Contract-First PR | `M5.3` | PG Wire v3 framing codecs, Simple/Extended/Pipelining/`CancelRequest` state machine, deterministic `BrewError::ErrorKind -> SQLSTATE` mapping, and type OID codec contracts |
| 19 | `brew-server` | Layer 4 · `lib` | Contract-First PR | `M5.1` | `Server` listeners & graceful lifecycle controls, `SessionRegistry`/`SessionState`, `CancelRegistry`, connection admission guards, and strictly read-only Ops HTTP (`/healthz`/`/readyz`/`/metrics`) contract |
| 20 | `brewdb` | Layer 4 · `bin` | Contract-First PR | `M5.1` | Server CLI flags, 4-layer precedence config loading, `SIGTERM`/`SIGINT` graceful shutdown signal contract, and exit-code conventions |
| 21 | `brewtap` | Layer 4 · `bin` | Contract-First PR | `M5.2` | Client CLI flags, REPL/script execution contract, `Ctrl-C` cross-connection `Cancel` semantics, streaming ingest CLI options, and `EXPLAIN ANALYZE` output formatting |

## 5. Implementation plan (29 main slices, 5 standalone slices and 1 optional evolution slice)

> The workspace has 21 libraries and two binaries, 23 business members plus the separate `xtask` tool. The five layers remain directional and same-layer edges must be acyclic.

---

### Phase M0 · Engineering Foundation, Data Plane & Store Contracts (4 Slices)

#### `M0.1` · Workspace Skeleton, `brew-common` Contracts & CI Dependency Guardrails

- **Crates:** Root workspace (`Cargo.toml`, `deny.toml`, `xtask`), `brew-common`, and skeletons for all 21 members (19 libs + `brewdb`/`brewtap` binaries).
- **Prerequisites:** None (initial kickoff).
- **Core Deliverables** (see [workspace.md](design/workspace.md) Sections 2–6):
  - Initialize `crates/` (19 libraries) and `bins/` (`brewdb`, `brewtap`) layout with shared root `Cargo.toml` dependency declarations;
  - Freeze pure-`std` zero-external-dep cross-layer contracts in `brew-common`: `DatabaseId` and `QueryId`, core `LogicalType` rules, pure logical `Schema`/`Field` (no `ColumnId`, permits duplicate/derived columns), `BrewError`/`ErrorKind` (unified `Fenced`), and modular dotted config framework (`config_namespace!` / `ConfigField` / `ConfigExtension` / `ConfigOptions` / 6-level precedence / atomic validation / 4-layer snapshots / `TableConfigOverrides`); document LCA crate ownership boundaries for local contracts (`brew-vector::BufferPin`, `brew-runtime::{CachedBlockPin, OpenPurpose, CachePolicy, BlockId, MemoryManagerConfig}`, `brew-cellar::{Snapshot, GenerationId, Visibility, DeleteKind, WriteId, FileSeq}`, `brew-cellar::LeaseGeneration`, `brew-formats::{FileFormat, FileSource}`), keeping unstarted downstream crates as minimal skeletons until their respective Slices;
  - Implement automated enforcement for all 8 architectural dependency guardrails in `xtask` and `deny.toml` (via `cargo metadata --format-version 1` and `cargo-deny`).
- **Mandatory Automated Acceptance Gate:**
  - `cargo check --workspace --all-targets` passes with zero warnings;
  - All 6 static checks pass ([workspace.md](design/workspace.md) Section 6.2): strict DAG, zero mutual dep between `brew-vector` and `brew-runtime`, zero upper/external-DB deps in `brew-ledger`, zero SQL/heavy-format deps in `brew-cellar`, zero server deps in `brewtap`, and `brew-tap/client` disabled in `brew-server`.

#### `M0.2` · `brew-vector` Core Data-Plane Contracts

- **Crates:** `brew-vector` (Layer 0, depends solely on `brew-common`).
- **Prerequisites:** `M0.1`.
- **Core Deliverables** (see [vector-engine.md](design/vector-engine.md) Sections 2–4 & [query-engine.md](design/query-engine.md) Section 4.4):
  - Freeze `VECTOR_SIZE = 8192`, and `'static + Send + Sync` 3-state `Buffer<T>` (`Owned`/`Shared`/`Pinned` + alignment safety validation + `detach_pin()` + `BufferPin` read-only borrowing & single-charge accounting helpers);
  - Freeze 3-state `Validity` + `Copy` view `Live<'l>` + `normalize(len)`, dual lazy `Selection` (64-row word bitmap + `OnceLock<Vec<u32>>`), unified 16B `StringView` (single-arena `u64` offset layout), all 11 `#[non_exhaustive] Form` variants (`Flat`/`Constant`/`Sequence`/`Dictionary`/`Gathered` with `fold_over_source = false`/`BitPacked`/`Rle`/`StringView`/`Fsst`/`List`/`Struct`), physical `Data`, and `Chunk`;
  - Freeze `DictIdentity` code-space identity enum (`Local`/`SharedValuesArc`/`Global` & `is_code_space_compatible`) plus minimal safe constructors, slicing, and metadata accessors; **strictly excludes complex expression evaluation, compressed fused kernels, and heavy operator primitives** (scoped to `M3.1`), letting `brew-pipeline` and `brew-vortex` compile directly against the real data plane from Day 1.
- **Mandatory Automated Acceptance Gate** ([vector-engine.md](design/vector-engine.md) Sections 1.1, 2, 3 & [workspace.md](design/workspace.md) Section 5):
  - `cargo tree -p brew-vector --edges normal` strictly asserts zero `brew-runtime`/`arrow`/`parquet`/networking dependencies;
  - Unit tests cover all 11 `Form`s & `Chunk` constructors, unaligned `Buffer::Pinned` rejection & `detach_pin()` pin zeroing, `Validity::normalize(len)` collapse, zero index allocation on bitmap-mode `Selection`, and `DictIdentity::is_code_space_compatible` positive/negative boundaries.

#### `M0.3` · Shared Runtime Foundation & Lost-Wakeup-Free Pipeline Skeleton

- **Crates:** `brew-runtime`, `brew-pipeline`.
- **Prerequisites:** `M0.1`, `M0.2` (`brew-pipeline` compiles directly against the real `brew-vector::Chunk` frozen in `M0.2` with zero temporary placeholders; the `brew-runtime` portion can start immediately after `M0.1`).
- **Core Deliverables** (see [runtime.md](design/runtime.md) Sections 2–7):
  - `brew-runtime`: `WorkerPool` (sync OS threads, 3-tier `Interactive`/`Analytical`/`Background` priorities, Chase-Lev work-stealing, `25%` background cap & elastic borrowing, `WorkerLease` Morsel/Chunk yield); `MemoryManager` (`MemoryTracker`, `MemoryScope`, `MemoryPool`, `MemoryReservation`, `MemoryManagerConfig`, `ThreadLocalSlab = 512 KiB`, atomic `transfer_to`, 4 watermarks `75%/85%/92%` + `8% ReservedHeadroom` + `SpillHandle`); sharded S3-FIFO `BufferManager` (64–256 shards, `Small 10%`/`Main 90%`/`Ghost`, per-`QueryId` deduplicated pin cap, `CachedBlockPin::as_bytes()` with zero `brew-vector` dep); `FileSystem` & `IoManager` (`OpenPurpose`/`CachePolicy`, `IoUringBackend` default `O_DIRECT` + 4 KiB aligned pool + unaligned slice/tail truncation, `tmpfs` fallback, `PosixPoolBackend`, dual-resource admission & 15% reserved commit lane);
  - `brew-pipeline`: `Source`/`Operator`/`Sink`, `Pipeline`/`MetaPipeline`/`PipelineBuilder`/`PipelineSchedule`, `Event` advancement, 7-state `TaskState` lost-wakeup-free atomic state machine, `CancelToken`, and `inflight_io == 0` cleanup barrier.
- **Mandatory Automated Acceptance Gate** (all 10 items in [runtime.md](design/runtime.md) Section 8):
  - Single-core slow read never blocks hot read + 100k same-nanosecond `commit_suspend`/`wake` race stress test: **0 lost wakeups, 0 double wakeups, 0 duplicate consumptions**;
  - Zero leaked reservations/pins/temp files on cancel + late I/O; zero drift in Thread-Local Slab & `transfer_to`; 4-tier watermarks & `8% ReservedHeadroom` non-overdraw; S3-FIFO 5× cold-scan pollution test vs. LRU; per-query deduplicated pin cap; `O_DIRECT` unaligned reads/exact tail truncation & `tmpfs` fallback; background yield at Chunk boundaries.

**M0.3d follows PR-0.3c and precedes M0.4.** Freeze the Engine-rooted `MemoryTracker` tree, reservation consumption, managed `realloc`, byte arenas and I/O recycling in [runtime §4](design/runtime.md). Register and consume `WorkerPoolConfig`, `MemoryManagerConfig`, `BufferManagerConfig` and `IoManagerConfig` directly. Verify coherent pressure updates, ancestor rollback, zero movement at shared ancestors, final drops after manager shutdown and the pipeline/vector pin contract. Runtime uses the host allocator by default and supports direct `KegAllocator` calls with `brew-runtime/keg`. Keep `brewdb` free of global heap registration and feature forwarding. Defer allocator selection to startup configuration. Compare both builds with [isolated allocator trials](../perf/1-managed-allocation.md). Verify page-rounded trim, purge on pressure or admission failure, shared cache statistics, independence of reservations from physical cleanup and live mappings under concurrent cleanup.

**M0.3e follows M0.3d and precedes M0.4.** Freeze the pure-`std` [metrics framework](design/workspace.md#45-shared-metrics) and [runtime registrations](design/runtime.md#72-runtime-metrics). Test shared counter and gauge handles, two-digit atomic HDR histograms, validation and batch rollback, weak lifetimes and one service registry matching all five component snapshots plus the process Keg snapshot when enabled. [Compare concurrent writes and collection](../perf/2-histogram.md) against a mutex and worker-local merge. Keep exporters and profiling out of this slice. Verify [sharded allocation accounting](../perf/3-memory-tracker.md), cross-thread frees, resize and transfer without changing admission or reservation peaks.

**M0.3f follows M0.3e and precedes M0.4.** Freeze [process diagnostics](design/workspace.md#46-process-logging), [CurrentThread slice attribution](design/current-thread.md) and [current events](design/server.md#64-structured-runtime-logs-and-key-diagnostic-events). Reconcile queue overload, failed output and shutdown in the shared registry. Test migration, unwinding, filtering and redaction. [Measure producer and scheduler costs](../perf/4-logging.md).

#### `M0.4` · Conditional-Write Store Primitives & Store Contract (C1–C9) Conformance Suite

- **Crates:** `brew-runtime`, `brew-filesystem` (store primitives layer), `xtask` (fault-injection / conformance harness).
- **Prerequisites:** `M0.1`, `M0.3` through `M0.3f`.
- **Core Deliverables** (see [ledger-txn.md](design/ledger-txn.md) Section 2):
  - Extract the filesystem from Runtime, delete `runtime::fs` without forwarding and migrate callers, configuration, metrics and tests. Update Cargo and xtask membership and dependency rules. Remove the skeleton dependency from Cellar to Ledger.
  - Abstract unified conditional-write store primitives: `put_immutable` (Create-if-absent: S3 `If-None-Match: *`, GCS `ifGenerationMatch=0`, local `file://` staged file + `sync_all` + `link` + dir sync) and `If-Match` ETag CAS; mandatory open-time `probe_conditional_writes`;
  - Implement all three backends: S3-compatible object store, durable local directory `file://` (with timestamp floor preventing ETag reuse and uncertain-write fd/dir sync barrier; **explicitly process crash/kill safe only—no OS-crash or power-loss guarantee**), and in-memory `mem://`;
  - Build reusable fault-injecting proxy store (dropped responses, duplicate deliveries, delayed CAS, condition-ignoring, ETag-reissuing, sync-dropping, clock skew).
- **Mandatory Automated Acceptance Gate** ([ledger-txn.md](design/ledger-txn.md) Section 2.3 & Section 10.2 Item 1):
  - Check old-handle identity, side-effect-free capability rejection, cache routing, direct I/O fallback, config keys and single metric registration. S3 compatibility tests give no GCS or Azure coverage.
  - S3-compatible store (local MinIO/S3 mock), durable `file://`, and `mem://` pass 100% of **Store Contract C1–C9** positive conformance tests;
  - Condition-ignoring, ETag-reissuing, and sync-dropping negative wrappers fail `probe_conditional_writes` or C1–C9 checks 100% of the time;
  - `file://` process-kill suite (100+ rounds of random `SIGKILL` between writes) preserves 100% of returned writes on reopen (C9).

---

### M1 · BrewDB Ledger and transactions (4 slices)

#### `M1.1` · Metadata contract

- **Prerequisites:** `M0.4`. Provide a versioned transactional key-value store in `brew-ledger` with system and database namespaces. Specify revision preconditions, atomic write sets, transaction IDs, decision lookup, durable acknowledgement and recovery scope. Higher layers interpret Cellar Actions.
- **Acceptance.** Expose `MemoryLedger` for explicit construction. Its intents and decisions stay in memory until drop, with no restart recovery. Verify instance and namespace isolation, ordered prefix scans pinned to one revision across pages, conditional batch atomicity, payloads and pinned reads, rejection of stale writes after recreation, idempotent retries and concurrent writers.

- Run `cargo test -p brew-ledger --test contract` to verify the [M1.1 contract](design/ledger-txn.md#13-managed-commits-and-recovery).

#### `M1.2` · Embedded backend selection and Ledger durability

- Requires `M1.1`.
- **M1.2a** makes Ledger operations asynchronous and usable through `Arc<dyn Ledger>`. Verify `Send`, cancellation before polling and lost replies after publication with `cargo test -p brew-ledger`.
- **M1.2b** Use conditional `Put` with revision checks and pin current snapshots from page one. Verify read-your-writes, conditions, skew, phantoms, rollback and retries.
- **M1.2c-1** Raise the MSRV to Rust 1.91 and unify on `object_store` 0.14.2. Use SlateDB 0.19.0 with default features disabled only in `brew-ledger-slate` integration tests. Verify local transactions, durable acknowledgement and reopening.
- **M1.2c-2** Implement `SlateLedger` and a private `SlateFileSystem` in `brew-ledger-slate` over BrewDB’s `FileSystem`. Review production dependencies separately.
- **M1.2c-3a** Reject a second writer by default. Test local prefix exclusion, explicit object store takeover, eventual stale-view rejection after native fencing, stalled writes, lost replies and SIGKILL recovery.
- **M1.2c-3b** Enable native GC with durable metadata boundaries. Verify compaction, resumed writers, interrupted collection and decision retention.
- **M1.2c-3c** Register metrics and measure latency, throughput, recovery and request amplification on local and object storage. [Release measurements](../perf/6-ledger.md).
  - **TODO · WAL flushing and publication lock**. Keep durable acknowledgements and the current lock. Compare default, shorter and explicit flushes on local storage and S3 for commit p99, throughput and request amplification. Before shortening the critical section, verify that existing snapshots and transactions retain stable views as `durable_seq` advances, pending writes stay private and decisions survive lost replies and takeover.
- **Selection.** Compare candidates on identical create, conditional update, batch conflict, crash and reopen traces. Record acknowledgement latency, recovery time, dependencies and failure guarantees. Review and document the choice and limitations.
- **Acceptance:** Keys, values, namespaces, revisions and durable decisions survive reopen. Reject damaged identities and unsupported formats without silently initializing an empty store. Defer database registration and indexes to M2.2f.

#### `M1.3` · Conditional transactions, idempotence and decision lookup

- **Prerequisites:** `M1.2`. Validate all expected versions and publish the write set and decision atomically. Bind a transaction ID to one request and resolve unknown outcomes by the original ID.
- **Acceptance:** At most one writer wins a version race. A failed precondition leaves no partial write. Inject faults before persistence and after persistence but before acknowledgement. Check recovered outcomes, exactly one effect on retry and rejection of mismatched payloads under one ID.
- Verify in-memory and local Slate contracts, process recovery at three commit boundaries and explicit MinIO takeover. See [decision recovery](design/ledger-txn.md#m13--conditional-transactions-and-decision-recovery).

#### `M1.4` · Transaction coordination and recovery

- **Prerequisites:** `M1.3`. Define participant and session state boundaries in `brew-txn`. Verify the lifecycle with Ledger in integration tests while keeping the two libraries independent.
  - Each session owns a separate `TransactionContext`. Each `MetaTransaction` lazily opens and reuses a `Transaction` per database via its `TransactionManager`. Track session and transaction lifecycles with `SessionState` and `TxnState`. Revisit the need for `CommitParticipant` against the actual DDL path in M2.2f.
  - Run `cargo test -p brew-txn`. Check `cargo tree -p brew-txn --edges normal` for production independence from Ledger. Session integration follows in M3.4.
- **M1 acceptance:** Test multi-database reads, one persistent write database, rejection and rollback on a second persistent write database, and cleanup of failed sessions. Recover from decisions after restart. Never report an unknown outcome as a rollback. This stage requires no object Heads, leases or 2PC files.

### M2 · Managed Cellar and table storage (8 slices)

#### `M2.1` · Cellar metadata model and catalog contract

- Requires `M1.4`. Implement the following steps in `brew-cellar`.
- **M2.1a · Table and file metadata**. Implement [TableMetadata and DataFile](design/cellar.md#cellar-metadata). Validate format and feature requirements, stable column identity, primary keys, TTL, historical partition and sort references, and file generations. Run `cargo test -p brew-cellar`.
- **M2.1b-1 · File manifests and ranges**. Implement [ManifestRoot](design/cellar.md#manifest-root) with inline files, shared immutable leaves clustered by partition and entry invalidation bitmaps on the root. Test scattered removals, reclustering, retained snapshots and partition filtering. Derive paths from nonzero table-local `FileSeq` values and allocate concurrently from confirmed ranges. Simulate conflicts, lost acknowledgements, abandoned ranges on restart and exhaustion. Run `cargo test -p brew-cellar`.
- **M2.1b-2 · State and replay**. Define `Action` and `Commit` in [commit.rs](../../crates/brew-cellar/src/commit.rs). Implement [immutable state and logical checkpoints](design/cellar.md#table-state) in [table_state.rs](../../crates/brew-cellar/src/table_state.rs). Advance the commit number by one. Maintenance preserves data sequence ranges. Keep writer feature checks separate from replay.
  - Run `cargo test --locked -p brew-cellar --test table_state`. Compare 100,000 changes with a reference model and full replay with checkpoint plus suffix. Cover retained versions, schema history, atomic failure, invalid numbering and per-group replacements. Check file identity and metadata here. Verify that manifest maintenance leaves PK SSTs unchanged when M2.5 implements them.
- **M2.1c · Catalog and snapshots**. Define [CellarCatalog, Table, Snapshot and SnapshotSet](design/cellar.md#catalog-contract). Preserve hierarchical name segments, load latest or exact versions by stable table ID and reserve file ranges per table. Single and multi-table writes share conditional publication and transaction resolution. Keep backend paths and ETags private. `CellarCatalog::resolve` returns `CommitStatus`. Distinguish committed, aborted and unknown outcomes from lookup failure.
  - Run `cargo test --locked -p brew-cellar --test catalog` and `cargo test --locked -p brew-cellar --lib snapshot`. Verify hierarchical listings, rename and recreation, historical versions, conflicts and lost responses, atomic groups, pin lifetime and expiry boundaries. Exercise the contract with a test adapter and repeat on durable backends in M2.3 and ON.5. Guardrail 4 rejects direct and transitive dependencies from Cellar to `brew-txn`.
- **Acceptance:** Full replay and checkpoint plus suffix replay produce identical state. Reject unknown required features. Cellar builds independently of BrewDB Ledger and SQL Catalog.

#### `M2.2` · Cellar encoding, logical catalog models and BrewCatalog persistence

- **M2.2a · Table metadata encoding**. Requires `M2.1`. Implement the native [TableMetadata](design/cellar.md#cellar-metadata) binary format in `brew-cellar` with a fixed header, CRC32C and sequential tag-length-payload sections. Run `cargo test --locked -p brew-cellar` for golden bytes, deterministic round trips, compatibility and corrupt inputs.
- **M2.2b · Commit encoding**. Reuse binary primitives for dedicated Commit, Action and batched DataFile layouts. Verify single and bulk writes, action order, replacement groups and rejection of unknown actions. Run `cargo test --locked -p brew-cellar --test commit_encoding --test table_state` for golden bytes and full and suffix replay of 100,000 decoded commits.
- **M2.2c-1 · In-memory Vortex files**. Requires `M0.2` and `M0.3`. Implement reads and writes of complete Vortex files in memory in `brew-vortex`, with the basic standard array encodings needed for manifests. Keep the API generic. Cellar owns the manifest schema. Cross-read files in both directions with a pinned official reference implementation for the supported subset. Check types, nulls, row order and values. Reject truncated files and unsupported encodings.
- **M2.2c-2 · Manifest encoding**. Requires `M2.2b` and `M2.2c-1`. In `brew-cellar`, encode the `ManifestRoot` directory, inline entries and removal masks in Cellar's native binary format. Each immutable `ManifestLeaf` is a complete Vortex file with one row per `DataFile`. M2.2f stores each managed leaf's bytes directly as a Ledger value. Verify random access, partition pruning, removal masks keyed by original row positions and leaf reuse across snapshots. Across leaf sizes, compare encoded bytes, read and write times and memory use against M2.2b batch `AddFiles` with identical entries.
- **M2.2d · Checkpoint recovery**. Requires `M2.2c-2`. Embed table metadata and the manifest root in each checkpoint. Reference separate Vortex leaves by UUIDv7 and verify length, CRC32C and identity reuse after recovery. Compare full replay with checkpoint plus suffix replay and reject corrupt or missing references.
- **M2.2e · Logical catalog contract**. Requires `M2.2d`. Share `Column` and `ColumnId` in `brew-common::schema`. Define database registrations, schemas, tables, views and transactional `Catalog` access in `brew-catalog`. Run `cargo test -p brew-catalog` for identity, conflicts, dependencies and visibility. Review the [single-instance design](design/ledger-txn.md#sql-catalog) before M2.2f.
- **M2.2f · Persistence mapping**. Requires reviewed M2.2e semantics. Implement `Catalog`, `CellarCatalog` and `TransactionManager` on one `BrewCatalog` instance. Design records, indexes, encoding, compatibility and conditional updates. Persist registrations and managed namespaces, table definitions, schemas, Actions, snapshots, checkpoints, inline records and transaction decisions in Ledger. The filesystem holds immutable data files. Inject the adapter directly in tests and wire the Engine in M3.4.
  - Advance the high-water mark in a Ledger transaction. Store managed roots and leaves in Ledger. Test concurrent reservations, lost replies, retained references and crash recovery.
- **Registration acceptance**. Names, IDs and revisions survive restart. Concurrent creates of one name have one winner. Recreating a dropped object assigns a fresh ID and stale updates fail. Reject corrupt or unsupported registration formats.
- **Acceptance:** Without a standalone catalog, create namespaces and tables, evolve schemas, rename, load versions and drop and recreate tables. Reopen with empty caches and verify recovery without creating a parallel Head Log.

#### `M2.3` · First managed acceptance and shared tests

- **Prerequisites:** `M2.2`. Run the catalog suite on the real durable backend. Use immutable fixtures to test file reference publication here. Verify actual Vortex reads and writes in M2.5–M2.8.
- **Acceptance:** Verify atomic directory and table changes and all-or-nothing multi-table writes without promising cross-table snapshot isolation. Cover version races, duplicates, restart after lost replies, protecting files during unresolved attempts and no fallback to object Heads when Ledger is unavailable. Save expected outcomes for ON.5 replay. Standalone implementation is independent of this gate.

#### `M2.4` · In-House `brew-vortex`, 13 `main`-Parity Codecs & Official Interoperability

- **Crates:** `brew-vortex` (Layer 1, zero `arrow`/`parquet`/`csv` dependencies).
- **Prerequisites:** `M2.2c-1`. Extend in-memory file support and standard encodings with data file I/O and high-performance codecs.
- **Core Deliverables** (see [cellar.md](design/cellar.md) Section 2):
  - Implement 4 KiB-friendly `.vortex` physical layout (Row Group `122,880` rows = `15 × 8192`, Part `8,192` rows, `"VTXF"` magic and standard Vortex file trailer);
  - Support stable field IDs, physical types and generic Footer metadata. Test tail reads and corruption handling. Cellar interprets `cellar.file_seq` and `cellar.schema_id`.
  - Complete all 13 `main`-parity encodings: 7 integer (`Constant`, FastLanes 1024 `BitPacked`, `Delta`, `Rle`, `Dict`, `Sparse`, `Strided`; `MAX_DEPTH = 3`) + 6 string (`Constant`, `Plain`, `Fsst`, `Dict`, `Front`, `Lz`; `MAX_DEPTH = 2`) + cross-column `SHARED_TABLE`/`SHARED_DICT` + `ALP`/`Struct`/`List`/`LZ4`/`Zstd`;
  - Enforce clean separation between official standard encodings (`vortex_core_v1`), `brew.*` extensions (`vortex_brew_ext_v1`), and `vortex_interop_strict_standard = true`;
  - Implement `8,192`-row contiguous-window sampled `Chooser` (`CODED_SLACK = 64`), `tally` telemetry gate, synchronous footer stats + 12-bit HLL / KMV (`k = 4096`) sketches, predicate/Runtime Filter pruning, and 2-layer late column fetch.
- **Mandatory Automated Acceptance Gate** ([cellar.md](design/cellar.md) Section 8.2 Items 1–2):
  - Bidirectional cross-read/write with official Vortex reference under `vortex_interop_strict_standard = true` passes 100%;
  - Zero compression regression across all 13 codecs on ClickBench samples; `Sampled` within `< 2%` ratio of `Exhaustive`; no codec `> 5%` encode CPU with `< 1%` keep rate; zero projected bytes read for zero-hit Parts.

#### `M2.5` · 4 KiB Full-Table Primary-Key LSM-SST (`primary_key_lsm_v1`) & BrewCatalog Integration

- **Crates:** `brew-cellar`.
- **Prerequisites:** `M2.3`, `M2.4`.
- **Core Deliverables** (see [cellar.md](design/cellar.md) Section 5.1):
  - Implement in-house 4 KiB-aligned immutable SSTable format (`data/<table_id>/index/pk/<file_id>.sst`): order-preserving composite key encoding, 16-key restart prefix compression, 10 bits/key Split-Block Bloom/Ribbon Filter, two-level sparse index, `"CPKS"` footer, and `PkLocatorValue(op, FileSeq, RowIdx, seq)`;
  - Host L0/L1+ `SortedRun` metadata in Cellar Actions (`AddPkSst`/`ReplacePkSstRuns`/`RemovePkSst`) and managed checkpoints, declaring `primary_key_lsm_v1` in `features`;
  - Implement independent background Index Compaction (`pk_l0_compaction_trigger = 4`, zero `.vortex` rewrites, safe tombstone reclamation) and `batch_lookup` / `batch_fetch` (preserving input order/duplicates/misses, sorted `(FileSeq, RowIdx)` sequential reads, single-record cross-partition PK moves).
  - Resolve point visibility through PK Put/Delete at the pinned snapshot. Derive paths from FileSeq and project by column ID using the Footer and schema history. Maintain PK entries atomically for predicate deletes, TTL, file replacement and concurrent relocation. Compare retained and current snapshots with DV-aware scans. Assert zero manifest leaf and DV reads on native lookups and reject file identity mismatches.
- **Mandatory Automated Acceptance Gate** ([cellar.md](design/cellar.md) Section 8.2 Item 6 core):
  - 1M cross-partition keyed writes + multi-round Index Compaction: 10,000 missing-key lookups incur near-zero Data Block I/O (< 1% Bloom FP);
  - Cross-day duplicate insert returns `ConstraintViolation`; cross-day PK move commits atomically in 1 record with exact 1 visible row per view; Index Compaction writes `0` `.vortex` bytes and retires old SSTs via 3-part GC after `T`.

#### `M2.6` · Native Mem-tier Hot Writes, Inline Small Writes & Atomic I16 Shadow Clear

- **Crates:** `brew-cellar`.
- **Prerequisites:** `M2.5`.
- **Core Deliverables** (see [cellar.md](design/cellar.md) Section 4.1 & [query-engine.md](design/query-engine.md) Section 6.3):
  - Implement writer-native Mem-tier in-memory write buffer (per-table monotonic `seq`, immediate local visibility) and acknowledgement-point Group Commit;
  - Route writes below `4 MiB` to the Mem-tier. Verify that tiny commits inline records in Ledger without a separate file PUT. Check standalone Head limits separately.
  - Implement Mem-tier Seal (reserving Shadow `seq` under capture lock + committing Shadow, key tombstones, and streaming source positions I10 in one record) and Checkpoint flush (**registering `.vortex` snapshot AND clearing Shadow in the same Ledger transaction — Invariant I16**).
- **Mandatory Automated Acceptance Gate** ([cellar.md](design/cellar.md) Section 8.2 Item 4):
  - `SIGKILL` injection between Seal and Checkpoint flush yields exact 1 copy per key on reopen (zero duplicates, zero loss);
  - Negative controls splitting shadow clear into two commits or reserving `seq` outside capture lock deterministically reproduce duplicate keys and deleted-key resurrection.

#### `M2.7` · Deletion Vectors (Merged + Inline) & `seq` Visibility / Coverage Pruning

- **Crates:** `brew-cellar`.
- **Prerequisites:** `M2.6`.
- **Core Deliverables** (see [cellar.md](design/cellar.md) Section 4.2):
  - Implement per-Checkpoint/Seal merged `data/<table_id>/deletions/delete_<uuidv7>.arrow` (minimal self-contained IPC framing with `row_key`/`deleted_at`/`delete_sequence`, zero `parquet`/`csv` deps);
  - Implement `<= 4 KiB` (`INLINE_DELETES_MAX_BYTES`) inline sets via dedicated `AddInlineDeleteFiles` (sorted varint keys / varint-delta positions, `inline:<uuid>`, fail-closed on older builds);
  - Implement concurrent cold-open external DV loading (64 object store / 8 local, failing explicitly on short reads), `64` key-DV full-rewrite trigger (`DELETION_VECTOR_RECLAIM_TRIGGER`), and strict coverage pruning (`inline_rows_floor`, pruned floor, cold files, protection for undecided transactions).
- **Mandatory Automated Acceptance Gate** ([cellar.md](design/cellar.md) Section 8.2 Item 5):
  - Verify inline & merged paths, short-read hard errors, and 64-key-DV rewrite trigger;
  - Coverage tests with inline rows, pruned floor, and undecided transactions pass; negative control omitting `inline_rows_floor` deterministically resurrects deleted inline rows.

#### `M2.8` · Table Stats/HLL NDV, Explicit `TtlSpec`, Horizontal/Vertical Compaction & Manual `REWRITE`

- **Crates:** `brew-cellar`, `brew-pipeline`.
- **Prerequisites:** `M2.7`.
- **Core Deliverables** (see [cellar.md](design/cellar.md) Sections 5.2–5.3, 6.1 & 7):
  - Implement `ColumnId(u32)` Metadata-only Schema Evolution (frozen `initial_default`, mutable `write_default`, ID-preserving rename, fresh-ID drop-recreate, lossless widening), single-table `PartitionSpec` (atomic cross-partition writes), `SortOrderSpec`, optional `global_dictionary_v1`, and optional `3-gram` skipping segments;
  - Implement synchronous `DataFile.stats`, `<= 8 KiB` inline table stats + 10%/10 min throttled NDV HLL Sketch blobs + `sketch_pending` background/reopen convergence;
  - Implement explicit time-column `TtlSpec` 3-tier batched cleanup (partition/file/row DV) protecting concurrently rescued and valid late rows;
  - Build `brew-pipeline`-backed (`Background` 25% quota) horizontal in-place `ReplaceFiles` (`ApplyError::Lost` races, 1 s Commit Joining, companion PK L0 SST), vertical/full compaction (single-record stats + HLL swap), 4-class remote maintenance lost-race handling ([ledger-txn.md](design/ledger-txn.md) Section 8.1), and 100%-reused manual `REWRITE`.
- **Mandatory Automated Acceptance Gate** ([cellar.md](design/cellar.md) Section 8.2 Items 6, 7 & 9):
  - Racing in-place `ReplaceFiles` against appends/position deletes/key deletes/overwrites returns `ApplyError::Lost` cleanly without stopping the log; manual `REWRITE` migrates historical files cleanly;
  - TTL never deletes rescued or unselected late rows; `global_dictionary_v1` mixed with local dicts/Mem-tier/DVs matches full decode 100%; stats & `sketch_pending` converge across restarts.
  - **M2 acceptance:** Write real Vortex, DV and SST files through BrewCatalog on local and S3-compatible storage. Verify scans and point lookups after restart. GC must protect files referenced by read views, snapshots and undecided commits and reclaim only unreachable files after the safety period.

---

### Phase M3 · Vector Engine & Minimal SQL Closure (4 Slices)

#### `M3.1` · Complete `brew-vector` Operator Primitives, `brew-expr` Compressed Fused Evaluation & Cross-File Dictionary Identity Kernels

- **Crates:** `brew-vector`, `brew-expr`.
- **Prerequisites:** `M0.2` (builds full operator primitives and evaluation kernels atop the frozen `M0.2` data plane; runs in parallel with M1/M2 while preserving zero `brew-runtime` dependency in `brew-vector`).
- **Core Deliverables** (see [vector-engine.md](design/vector-engine.md) Sections 3–5 & [query-engine.md](design/query-engine.md) Section 4.4):
  - Full `brew-vector` operator primitives: `for_each_layout!` / `for_each_data!` `slice`/`take`/`compact`/`copy_rows`/`hash_batch`/`eq_batch` primitives over the `M0.2` data plane, `StringView` `inline_key() -> Option<u128>` (with embedded `\0`/BLOB parity) and `prefix_be()`/`known_order()` fast paths, canonicalization fallbacks across all 11 `Form`s, and cross-file `DictIdentity` code-space verification kernels (4 guard rules & heterogeneous fallback helpers);
  - `brew-expr`: shared `ExprArena` + staged `ColumnRef::{Bound,Input}` & `validate_logical`/`validate_physical`, `ExpressionExecutor`/`ExpressionState` + `last_use` early release, multi-predicate mask fusion (`MASK_FLOOR = 64`), Tier-1 interval-proven `Fused` arithmetic (`BLOCK = 256`), compressed kernels (`BitPacked`/`Dictionary`/`Rle`/`Fsst`/`Constant`), and 2-layer `Fallback` slow-path telemetry.
- **Mandatory Automated Acceptance Gate** ([vector-engine.md](design/vector-engine.md) Section 8 Items 1–6):
  - Full 11 `Form` × 4 `Selection` × 3 `Validity` matrix matches forced `Flat` 100% row-for-row;
  - Cross-file heterogeneous local `Dict`/`SHARED_DICT` vs. same-generation `Global` identity verification kernels block 100% of unsafe raw-code pass-throughs; `Selection.indices` stays unallocated on `COUNT(*)`; `StringView` embedded-`\0`/BLOB parity 100%; `Fused` overflow fallback matches non-fused errors/NULLs 100%; fast paths record strictly `0` in both `Fallback` layers.

#### `M3.2` · SQL Parser, Binder, Logical Plan IR & Unified `system` Catalog Built-ins

- **Crates:** `brew-parser`, `brew-catalog`, `brew-functions`, `brew-planner` (Binder & IR layer).
- **Prerequisites:** `M2.3`, `M3.1`.
- **Core Deliverables** (see [vector-engine.md](design/vector-engine.md) Section 6, [ledger-txn.md](design/ledger-txn.md) Section 9 & [query-engine.md](design/query-engine.md) Section 2):
  - `brew-parser`: full analytical SQL, DML, DDL, `COPY`, `REWRITE`, and `EXPLAIN` lexer/parser and immutable AST;
  - `brew-catalog`: 6 `CatalogNamespace` namespace groups, 3-level name & `search_path` resolution, 2-part `x.t` ambiguity rejection, `ResolutionFingerprint` prepared-statement invalidation, reverse dependencies, and database-local DDL coordination;
  - `brew-functions`: built-in scalar, In-Place compact byte-state `AggregateFunction`, dedicated `WindowFunction`, and generator `TableFunction` kernels registered once via `register_builtins` into `system` Catalog (**zero separate `FunctionRegistry`**);
  - `brew-planner`: Binder (`RelationId` + `ColumnId` binding, deterministic cost-based overload selection, view & CTE expansion, correlated subquery capture) and strongly typed `LogicalPlan` IR.
- **Mandatory Automated Acceptance Gate** ([vector-engine.md](design/vector-engine.md) Section 8 Item 7 & [ledger-txn.md](design/ledger-txn.md) Section 10.2 Item 8):
  - Zero per-group heap allocations across 100k POD aggregate groups; grouped vs. windowed `SUM` 100% identical; registration-order-independent overload resolution;
  - `x.orders` ambiguity deterministically returns `Binding`; drop-recreate mints fresh `UUIDv7` without transferring dependencies; `search_path`/temp-table shadowing invalidates prepared plans 100%.

#### `M3.3` · Morsel-Driven Pipeline Scheduling & Deep Cellar Scan Integration

- **Crates:** `brew-planner` (Physical Planner scan/slot remapping), `brew-exec` (scan operators).
- **Prerequisites:** `M2.8` (Gate M2), `M3.2`.
- **Core Deliverables** (see [query-engine.md](design/query-engine.md) Section 4):
  - Implement `PhysicalTableScan`, `PhysicalPkLookupScan`, and `PhysicalMetadataScan` (5-condition `exact == true` iron rule), plus bottom-up physical slot remapping and `validate_physical()` (blocking self-join column swaps);
  - Integrate Cellar confirmed views: session `S` (`S = 0` forced on write reads)/`G = 10 s`/`T = 1 h`, `commit` pin registration, explicit `ErrorKind::QueryExpired` past `T`, and `DataFileMissing`/`DataFileUnreadable`/`Corruption` on missing/corrupt objects (I4, I7);
  - Implement unified 3-source scans (`.vortex` + external/inline DVs + writer Mem-tier/inline small writes), Vortex Row Group/Part pruning & 2-layer late materialization, PK LSM-SST batch lookups, and optional `3-gram` skipping.
- **Mandatory Automated Acceptance Gate** ([query-engine.md](design/query-engine.md) Section 8.3 Item 5 read path):
  - Mixed `.vortex` + external/inline DV + Mem-tier + BrewCatalog inline scan matches `PhysicalPkLookupScan` 100%;
  - Fault-injected Ledger timeout `G`, expired clock past `T`, and missing data/DV/SST objects fail explicitly with zero silent partial results; unapplied DV/Mem-tier strictly disables metadata short-circuit.

#### `M3.4` · Core Physical Operators & `brew-engine` Minimal End-to-End SQL Closure (Walking Skeleton)

- **Crates:** `brew-exec`, `brew-engine`.
- **Prerequisites:** `M3.3`.
- **Core Deliverables** (see [architecture.md](arch/architecture.md) Sections 1–3 & [query-engine.md](design/query-engine.md) Sections 4–6):
  - Implement core physical operators in `brew-exec` (`Filter`, `Projection`, `Limit`, `Values`, `UnionAll`, basic in-memory `HashJoin`/`HashAgg`/`Sort`, and basic single-table `INSERT`/`UPDATE`/`DELETE` write operators);
  - Assemble minimal standalone `Engine`, `DatabaseManager` (open and reuse `AttachedDatabase` on demand from database registrations and manage the reserved `system` database), and `Session` (autocommit + explicit `BEGIN`/`COMMIT`/`ROLLBACK`) in `brew-engine`;
  - Restore mounts from Ledger and inject `BrewCatalog` in the Engine. Both paths below vary only the data file backend and use the same managed metadata protocol.
  - Complete end-to-end `SQL -> Parser -> Binder -> PhysicalPlan -> Pipeline -> Cellar -> Chunk` execution over BOTH local `file://` and S3-compatible object storage.
- **Mandatory Automated Acceptance Gate:**
  - Single-node order dashboard scenario ([architecture.md](arch/architecture.md) Section 3: snapshot read + PK correction + append + crash recovery verifying 80/50/20 totaling 150) passes automatically on both `file://` and S3-compatible storage;
  - Combined DDL+DML commit/rollback/crash recovery verified; static `EXPLAIN` & injected stale physical slot mapping rejection verified.

---

### Phase M4 · Full Optimizer, Spillable Heavy Operators & External Formats (5 Slices)

#### `M4.1` · Logical Rule Optimizer & `DelimJoin` / `MarkJoin` Correlated Subquery Decorrelation

- **Crates:** `brew-planner`, `brew-exec` (`DelimJoin`/`MarkJoin`/`SingleJoin`/`PhysicalMaterialize`).
- **Prerequisites:** `M3.4` (Gate M3).
- **Core Deliverables** (see [query-engine.md](design/query-engine.md) Sections 3.1–3.2 & 5.6):
  - Implement 7-stage deterministic logical rewrite pipeline (normalization/constant folding, outer-join simplification & union-find equivalence classes, predicate/column pruning, CSE, Limit/Top-N fusion/pushdown, CTE inline vs. materialize);
  - Implement Neumann-Kemper general correlated subquery decorrelation (`DelimJoin`/`DelimGet`/`MarkJoin`/`SingleJoin`), covering `EXISTS`/`NOT EXISTS` `NULL` keys, `NOT IN` 3-valued logic, `COUNT` empty-set `COALESCE` patch (Count Bug guard), `SingleJoin` multi-row `ConstraintViolation`, and nested/correlated `LIMIT` rewrites;
  - Implement spillable shared materialization (`PhysicalMaterialize` Sink + multi-cursor `Source` with early `GlobalState` reclamation).
- **Mandatory Automated Acceptance Gate** ([query-engine.md](design/query-engine.md) Section 8.3 Item 4):
  - All 5 correlated subquery edge-case categories eliminate nested loops and match pinned DuckDB 100% on values, column names, types, and error categories;
  - Multi-reference volatile CTE evaluates once, spills cleanly under budget pressure, and reclaims upon last consumer completion.

#### `M4.2` · Cost Model, Budgeted Deterministic DPccp Join Ordering & Dynamic Acceleration

- **Crates:** `brew-planner`, `brew-exec` (Runtime Filter / dynamic Top-N wiring).
- **Prerequisites:** `M4.1`.
- **Core Deliverables** (see [query-engine.md](design/query-engine.md) Sections 3.3–3.4 & 4.1):
  - Consume Cellar tiered stats (inline table stats + 12-bit HLL NDV + pruned File/Part footer stats), implementing `filtered_rows`/`base_rows` join cardinality estimation and conservative `sketch_pending` fallbacks;
  - Implement `JoinOrderSolver` trait and `DpccpWithGreedyFallbackSolver` under deterministic bounds `MAX_DPCCP_LEAVES = 14`, `MAX_DPCCP_CONDITIONS = 64`, `MAX_DPCCP_PAIRS = 100_000` (**zero wall-clock timers**), bushy-tree search, implied equivalence edges & redundant equality elimination, greedy baseline, and original-tree cross-product protection;
  - Wire Runtime Filter (Bloom + Min/Max, never crossing outer-join preserved or `Anti` sides) and `DynamicTopNBound` pushdown into scans.
- **Mandatory Automated Acceptance Gate** ([query-engine.md](design/query-engine.md) Section 8.3 Item 1):
  - Star (6–14 tables incl. TPC-H/JOB), Chain (6–16 tables), and Dense/Clique (8–14 tables incl. `100,000`-pair cap & `>14` leaves) produce **100% byte-identical plans across 20 noisy runs** with zero added cross products;
  - Runtime Filter toggle yields identical results on inner/outer joins with verified file/Part skipping and zero outer-join false drops.

#### `M4.3` · Spillable Heavy Operators I: `SpillManager`, Grace Hash Join & Hash Agg / `DISTINCT`

- **Crates:** `brew-exec`.
- **Prerequisites:** `M3.4` (runs in parallel with `M4.1`/`M4.2`).
- **Core Deliverables** (see [query-engine.md](design/query-engine.md) Sections 4.4 & 5.1–5.3):
  - Implement shared `SpillManager` (wired to `QueryBudget`/`MemoryReservation`/`SpillHandle`, `FileSystem(TempSpill)` + `IoManager` 4 KiB aligned cache-bypass I/O, mandatory `Buffer::detach_pin()`, LZ4 + CRC32C, RAII unlink after `inflight_io == 0`);
  - Implement Partitioned Grace Hash Join (all 8 join semantics `Inner`/`Left`/`Right`/`Full`/`Semi`/`Anti`/`Mark`/`Single`, Runtime Filter emission at Build `Finalize`, cold-partition spill + paired reload, salted recursive partitioning `MAX_SPILL_DEPTH = 3`, and heavy-hitter chunked blockwise fallback);
  - Implement two-phase Partitioned Hash Aggregation / `DISTINCT` / `GROUPING SETS` / `ROLLUP` / `CUBE` / `DISTINCT` aggregates (In-Place compact states, `< 10%` adaptive pre-agg bypass, Radix partition spill, and strict `DictIdentity` enforcement preventing local `Dict`/`SHARED_DICT`/Mem-tier mismerges).
- **Mandatory Automated Acceptance Gate** ([query-engine.md](design/query-engine.md) Section 8.3 Items 2 & 3a):
  - Heterogeneous per-file `Dict`/`SHARED_DICT` + same-generation `global_dictionary_v1` + Mem-tier mixed grouping/joins match forced `Flat` 100% (global dict hits pass-through; heterogeneous falls back cleanly);
  - Tight `5%–15%` `QueryBudget` forced-Spill suite across all 8 join kinds (incl. 50% single-key skew) and high-cardinality aggregations matches in-memory results 100% with zero OOM and zero temp-file leaks.

#### `M4.4` · Spillable Heavy Operators II: External Sort / Top-N, Window Functions & Forced-Spill Gate

- **Crates:** `brew-exec`.
- **Prerequisites:** `M4.3`.
- **Core Deliverables** (see [query-engine.md](design/query-engine.md) Sections 5.4–5.5 & 8.1):
  - Implement normalized binary sort keys (`ASC`/`DESC`, `NULLS FIRST`/`LAST`, `StringView::inline_key()`/`prefix_be()` prefixes), local Radix+PDQSort spilled runs, and multi-pass `k`-way loser-tree External Sort;
  - Implement bounded `PhysicalTopN` (`topn_max_heap_rows = 100_000` + `DynamicTopNBound` feedback) degrading cleanly to `External Sort + Limit` for large `N` or tight budgets;
  - Implement 3-tier Window Functions (O(1) streaming, retractable / 64-ary segment-tree sliding frames, default `window_spill_enabled = true` paged large-partition spill via `SpillManager`, clean `ResourceExhausted` when disabled or unspillable);
  - Complete unified `EXPLAIN ANALYZE` tree (`ExplainAnalyzeReport` covering spill, pruning, dictionary fallback, and `WaitCause` timings).
- **Mandatory Automated Acceptance Gate** ([query-engine.md](design/query-engine.md) Section 8.3 Item 3 complete):
  - Tight `5%–15%` `QueryBudget` forced-Spill equivalence & zero-OOM suite passes 100% across Hash Join, Hash Agg/`DISTINCT`, External Sort, large-`N` Top-N, oversized single-partition Window (`ROWS`/`RANGE`/`GROUPS` & `UNBOUNDED FOLLOWING`), and Materialized CTE, including cancel & disk-error cleanup;
  - All 22 TPC-H queries and 43 ClickBench queries pass differential result verification against pinned DuckDB (correctness baseline achieved).

#### `M4.5` · DML Read/Write Footprint Serializability (I12) & Decoupled External Formats (`brew-formats`)

- **Crates:** `brew-exec`, `brew-formats`.
- **Prerequisites:** `M3.4` (runs in parallel with `M4.1`–`M4.4`, converging at Gate M4).
- **Core Deliverables** (see [query-engine.md](design/query-engine.md) Sections 6–7):
  - Complete SQL DML in `brew-exec` (`INSERT ... ON CONFLICT DO NOTHING/UPDATE`, predicated `UPDATE`/`DELETE`, cross-table atomic DML, Cellar-reusing `REWRITE TABLE`) with Read/Write Footprint capture (including absent probed keys and before/after predicate images), `dml_conflict_max_retries = 3` bounded auto-retry, and I12 serializability;
  - Implement `brew-formats` (sole crate permitted normal `parquet`/`csv`/JSON/`arrow` deps) with 5 external format table functions (`read_parquet`, `read_csv`, `read_json`/`read_ndjson`, `read_arrow`, `read_vortex`) and streaming `COPY (...) FROM/TO`, bypassing shared `BufferManager` under strict `QueryBudget` caps (Parquet Runtime Filter pushdown, parallel CSV/NDJSON chunking, explicit-txn `COPY TO` cancel rollback) plus standalone in-memory Arrow bidirectional conversion.
- **Mandatory Automated Acceptance Gate** ([query-engine.md](design/query-engine.md) Section 8.3 Item 5 write path & Item 6):
  - Concurrent crossing `UPDATE ... WHERE` write-skew pairs are 100% caught by Read/Write Footprints and serialized per I12;
  - Full schema/value/NULL round-trips pass across all 5 formats; 10×-`QueryBudget` files stream strictly below budget; `cargo tree -p brew-cellar --edges normal` confirms zero `parquet`/`csv`/`arrow` leak; cancelled `COPY TO` inside explicit txn rolls back the transaction completely.

---

### Phase M5 · Server Layer, Dual Protocols & Observability Delivery (4 Core Slices + 1 Optional Evolution Slice)

#### `M5.1` · `brew-server` Lifecycle, Session Governance, `< 100ms` Cancellation & Tiered Config

- **Crates:** `brew-engine`, `brew-server`, `brewdb`.
- **Prerequisites:** `M4.2`, `M4.4`, `M4.5` (Gate M4).
- **Core Deliverables** (see [server.md](design/server.md) Sections 1–2 & 7):
  - Implement deterministic 8-step Fail-Closed `Engine::start` (`probe_conditional_writes`, Ledger fail-closed, managed decision recovery, on-demand attach, atomic `/readyz` flip) and 6-step graceful shutdown (immediate traffic shed, 30 s drain grace, abortable cancel, awaiting `Committing` resolution without ever falsely reporting rollback, 10 s multipart self-abort, zero-residue assertion);
  - Implement `SessionRegistry`, 3-tier prepared-statement cache/invalidation, basic admission caps (zero Engine sessions/budget for unauthenticated sockets), 5-trigger end-to-end `< 100 ms` cancellation propagation, and terminal-decoupled `CancelRegistry`;
  - Implement 6-level config precedence (`Default < ConfigFile < Env < DynamicSystem < Cli < Session`), 4 mutability scopes (`StartupFrozen` / `DynamicSystem` via `ALTER SYSTEM SET/RESET` into Ledger / `SessionOnly` / `DynamicSystemWithSessionOverride` via `SET`/`RESET`) with dotted keys and the `brewdb` server binary.
- **Mandatory Automated Acceptance Gate** ([server.md](design/server.md) Section 8 Item 4):
  - Broken conditional-write backend & corrupt Ledger fail startup closed; single-table corruption isolates only that table;
  - `SIGTERM` during concurrent long reads, uncommitted writes, and active `Committing` flips `/readyz` to `503` immediately, completes committing txns before exit, and leaves `0` `MemoryReservation`s and `0` Spill temp files;
  - Injected `CommitOutcomeUnknown` returns `txn_id` with `retryable = false` and resolves through Ledger by original transaction ID; end-to-end cancel release `< 100 ms`.

#### `M5.2` · `brew-tap` V1 Native Protocol & `brewtap` CLI Client

- **Crates:** `brew-tap`, `brew-server`, `brewtap`.
- **Prerequisites:** `M5.1` (`brew-tap` codec unit tests can start earlier in parallel).
- **Core Deliverables** (see [server.md](design/server.md) Section 3):
  - Implement 16-byte fixed `"BTAP"` binary framing (`Version = 1`, `Flags` compression & `END_OF_STREAM`, fail-closed reserved bits, `brewtap_max_frame_bytes = 16 MiB`), Direct TLS 1.3 / TCP / UDS listeners, and default TLS enforcement on non-loopback & API Tokens;
  - Enforce strict single in-flight request per session, single-statement and unidirectional streaming constraints (pre-execution rejection of multi-statement and streaming input + `RETURNING`), client/server `QueryId`, and cross-connection `Cancel`/`CancelAck`;
  - Implement credit-free / ACK-free bounded-channel backpressure (`brewtap_outbound_max_bytes = 32 MiB` budgeted & parking `PipelineTask` via `WaitCause::OutputBackpressure`), bounded mid-upload drain on `Cancel`/`StopInput` (`8 MiB` / `2000 ms`), and `brew_vec_v1` + `arrow_ipc_v1` wire codecs;
  - Deliver `brewtap` CLI (enabling `brew-tap/client` for interactive REPL, scripts, `Ctrl-C` cross-connection cancel, streaming `IngestWriter`, and `EXPLAIN ANALYZE` tree display).
- **Mandatory Automated Acceptance Gate** ([server.md](design/server.md) Section 8 Item 1):
  - Both columnar wire codecs round-trip 100%; concurrent in-flight business requests on one session rejected deterministically; slow client over 10 GiB result stays capped at `brewtap_outbound_max_bytes` with zero OOM while yielding compute cores; cross-connection cancel releases in `< 100 ms`; bounded drain reuses session cleanly while over-limit closes socket;
  - Static check confirms `brew-server` excludes `brew-tap/client` and `brewtap` excludes server/engine/runtime.

#### `M5.3` · `brew-pgwire` v3 Protocol & Mainstream PostgreSQL Driver Compatibility

- **Crates:** `brew-pgwire`, `brew-server`, `brew-engine` (compatibility catalog views).
- **Prerequisites:** `M5.1` (runs in parallel with `M5.2`).
- **Core Deliverables** (see [server.md](design/server.md) Section 4):
  - Implement `SSLRequest` TLS 1.3 upgrade, `SASL`/`SCRAM-SHA-256` (plus optional Token over TLS/UDS), `BackendKeyData`, and cross-connection `CancelRequest(pid, secret_key)` routing;
  - Implement Simple Query, Extended Query (`Parse`/`Bind`/`Describe`/`Execute`/`Flush`/`Close`/`Sync` with `PortalSuspended`), and strict FIFO **ordered pipelining** (skipping to next `Sync` on error);
  - Implement text/binary type OID codecs, deterministic `BrewError::ErrorKind` → `SQLSTATE` mapping, `Failed`-state `COMMIT` returning `ROLLBACK` tag, and minimal `pg_catalog` / `information_schema` compatibility views;
  - **Defer PG Wire `COPY IN/OUT` wire streams in Phase 1** (returning explicit `SQLSTATE 0A000`, while SQL `COPY FROM/TO` runs via `brew-formats`).
- **Mandatory Automated Acceptance Gate** ([server.md](design/server.md) Section 8 Item 2):
  - Real `psql`, `tokio-postgres`, `psycopg`, and PostgreSQL JDBC driver suites pass end-to-end;
  - Ordered pipelining preserves exact order; `CancelRequest` terminates active queries; `COMMIT` in `Failed` returns `ROLLBACK` tag; PG `COPY` wire stream returns `0A000` while SQL `COPY FROM/TO` succeeds.

#### `M5.4` · Phase 1 Two-Tier Auth/Authz, Full `system.*` Tables, Observability & Full-System Acceptance

- **Crates:** `brew-engine`, `brew-server`.
- **Prerequisites:** `M5.2`, `M5.3`.
- **Core Deliverables** (see [server.md](design/server.md) Sections 5–6 & [architecture.md](arch/architecture.md) Sections 7 & 9):
  - Unified `Authenticator` (SCRAM-SHA-256, API Token, mTLS, UDS Peer + default non-loopback/Token TLS), pluggable `Authorizer` trait + Phase 1 default `TwoTierAuthorizer` (ordinary user vs. admin, non-bypassable via underlying table functions), and separate structured security audit log (zero plaintext secret leakage);
  - Deliver all 18 read-only `system.*` views (`databases`, `schemas`, `tables`, `columns`, `functions`, `sessions`, `running_queries`, `query_history`, `query_profiles`, `memory_pools`, `io_stats`, `cellar_tables`, `cellar_files`, `cellar_maintenance`, `settings`, `users`, `authz_grants`, `metrics`—all via `PhysicalTableScan`);
  - Deliver bounded async `System Log Writer` (overload drops fast-ok summaries before slow/failed + `system_log_dropped_total` gap reporting + early budget cleanup deletes oldest profiles before summaries + history-only degraded startup), 8 structured kernel diagnostic events (incl. on-demand `PERF_INTERVAL_TRACE`), and strictly read-only Ops HTTP (`/healthz`/`/readyz`/`/metrics` sharing one `MetricsRegistry` with `system.metrics`).
- **Mandatory Automated Acceptance Gate** ([server.md](design/server.md) Section 8 Items 3, 5, 6 + L0/L1 full-system acceptance):
  - 200 unauthenticated sockets consume `0` Engine sessions and `0` `QueryBudget`; two-tier isolation non-bypass holds 100%; zero plaintext secrets in audit logs;
  - `system.*`, `EXPLAIN ANALYZE`, and `/metrics` reconcile 100% with live runtime ledgers; overload & history-only degraded startup pass;
  - Full single-node acceptance: mixed OLAP + sustained write fairness, AI agent observability end-to-end (Commit-to-Visible latency, trace reconstruction, windowed metrics), and execution of formal L0/L1 benchmark gates (TPC-H / ClickBench / Agent suites vs. DuckDB ≥10× design goal and zero per-query regression vs. original `main`).

#### `M5.5` · (Optional Deferred / Phase 1.5 Evolution) Complete RBAC Plan B Implementation

- **Crates:** `brew-engine`, `brew-catalog`, `brew-planner` (authorization DDL/DCL binding).
- **Prerequisites:** `M5.4` (does not block Phase 1 trusted-team delivery; enabled on demand for multi-tenant deployments).
- **Core Deliverables** (see [server.md](design/server.md) Section 5.3):
  - Implement `RbacPlanBAuthorizer` (`authz_mode = "rbac_b"`) behind the existing `Authorizer` trait with zero protocol or execution changes;
  - Support dual-track grants (direct User grants + Role grants & multi-level Role inheritance + `SET ROLE`), Ledger transaction DAG cycle prevention (sync and concurrent cycles return `ConstraintViolation`), 6-level object hierarchy (`System` → `Database` → `Schema` → `Table` → `Column` / `Function`), and all admin/diagnostic privileges (`REWRITE`, `DIAGNOSE_READ`, `CANCEL_ANY`, `MANAGE_AUTH`, `MANAGE_CONFIG`);
  - Implement `catalog_commit`-versioned `Arc<AuthzCatalogSnapshot>` immediate revocation (next statement across all sessions) and smooth `two_tier -> rbac_b` cutover (`brew_admin` & default team role).
- **Mandatory Automated Acceptance Gate** ([server.md](design/server.md) Section 8 Item 3 RBAC matrix):
  - Direct User + 4-level Role inheritance effective-grant unions match spec; self/indirect/concurrent cyclic `GRANT ROLE` 100% rejected; Ledger persistence survives restart; `REVOKE` takes immediate effect on the next statement across sessions; full security audit coverage verified.

### Standalone track ON · Cellar’s built-in ObjectNativeCatalog

Start after M2.3. The five slices below preserve the previous standalone protocol gates. ON.5 requires file-backed table operations and must pass before shipping standalone support. Managed M3–M5 gates are independent of ON and cannot certify it. Replay identical traces against both catalogs and compare logical results, conflicts and recovery independently of physical log layout.

#### `ON.1` · Head Log Structure, Write Path, Copy Rule & Group Commit

- **Crates:** `brew-cellar`.
- **Prerequisites:** `M0.4`, `M2.3`.
- **Core Deliverables** (see [ledger-txn.md](design/ledger-txn.md) Sections 3–4.4):
  - Define binary layouts for `head`, Record, and `wal/` Batch (sorted entries, no floats, single-encode raw-byte copy, 20-digit zero-padded commit numbers, per-table `format` + `features` including `newest-payload`);
  - Enforce fixed protocol constants and budget invariants: `H = 128 KiB`, `B = 64 KiB`, `K = 64`, `R = 32 KiB` (`> 16 KiB` spills to `records/<commit>-<attempt>` with BLAKE3), `newest_payload <= 4 MiB`, batch index max `1,024`, `R <= B`, and `H >= B + R + M`;
  - Implement payload-opaque `Writer`, `Reader`, `Writer::prepare_group` Group Commit, all 6 Copy Rule sub-rules, and background batch sealing (`wal/<first_commit>`), guaranteeing zero acknowledgement prior to Head CAS success (I1, I2).
- **Mandatory Automated Acceptance Gate** ([ledger-txn.md](design/ledger-txn.md) Section 10.2 Item 2):
  - Stress across `H`/`B`/`K`/`16 KiB` spill and `4 MiB` `newest_payload` concurrent uploads; concurrent sealers produce byte-identical batch objects; takeover writer materializes failed `newest_payload` uploads before publishing the next Head.

#### `ON.2` · Uncertain Writes & Lease Fencing Protocol

- **Crates:** `brew-cellar`.
- **Prerequisites:** `ON.1`.
- **Core Deliverables** (see [ledger-txn.md](design/ledger-txn.md) Sections 4.5 & 5):
  - `cas_nonce` and `PreparedAttempt` 3-way resolution (`accepted`/`rejected`/`unresolved`): 2 s parallel idempotent resend (max 3 copies), 5 s unreadable-Head bound, strict ban on fresh attempts before confirmed `rejected` (I5), `1 h` Evidence Horizon, background new-generation takeover convergence, and writer-side `READ_BACK_WAIT = 1 min` read barrier;
  - JSON write-unit leases (`leases/writer.json`, `leases/consumer-<slot>-<digest>.json`) and `-request.json` polite handoff; `30 s` lease duration, `10 s` (`1/3`) renewal spanning slow loads, suspend-aware monotonic writer gate closing `2.5 s` (`1/12`) early; sole Head `lease` generation fencing (I3) and once-per-process-per-lease immediate same-identity restart takeover anti-flap.
- **Mandatory Automated Acceptance Gate** ([ledger-txn.md](design/ledger-txn.md) Section 10.2 Items 3–4):
  - Proxy injects disconnect/5xx/`412` on both landed and non-landed CASes verifying zero misclassifications, zero double-apply (I5), and `READ_BACK_WAIT` blocking;
  - Slow load >30 s, immediate same-identity restart takeover, misconfigured live-duplicate anti-flap, and consumer-slot grouping mismatch protection all pass.

#### `ON.3` · Table state, manifest checkpoints and reads

- **Crate** · `brew-cellar`
- **Prerequisites:** `ON.2`.
- **Core Deliverables** (see [ledger-txn.md](design/ledger-txn.md) Section 6 & [cellar.md](design/cellar.md) Section 3):
  - Reuse Actions, `TableState`, deterministic replay and dual numbering from M2.1. Verify I8 and I9 against the object-native log.
  - Confirm ranges by fenced Head CAS. Checkpoint every `8` sealed batches with backpressure at `32`. Write new leaves at `manifests/<uuidv7>`, then the root in `checkpoints/<commit>`, then advance the floor by CAS. Two cold-open rounds recover the root and log suffix. Load leaves on demand.
  - Implement 2-RTT cold open, conditional GET warm polling (`If-None-Match` 304 zero-body, `S/2` refresh), send-time `S` (default `1 s` / linearizable `0`)/`G = 10 s`/`T = 1 h` timers, explicit missing-object errors (I4), and fail-closed unknown `format`/`features`/Action refusal (I11).
- **Mandatory Automated Acceptance Gate** ([ledger-txn.md](design/ledger-txn.md) Section 10.2 Item 5 & [cellar.md](design/cellar.md) Section 8.2 Item 3):
  - Exercise hundreds of updates covering leaf reuse, snapshot retention, orphan collection, range takeover and retries. Reject single-bit root or leaf corruption and missing references.
  - Send-time `S`/`G`/`T` bounds, missing-object errors, and unknown `format`/`features`/Action refusal pass 100%.

#### `ON.4` · `catalog/` Name Registry, Cross-Table 2PC & Standalone Coordinator

- **Crates** · `brew-cellar`
- **Prerequisites:** `ON.3`.
- **Core Deliverables** (see [ledger-txn.md](design/ledger-txn.md) Sections 7 & 9):
  - Implement publication and resolution through `CellarCatalog`. Exercise standalone operation without linking `brew-catalog`, `brew-ledger` or `brew-txn`.
  - Implement `catalog/` isomorphic Name Registry Head Log in `brew-cellar` (relative DB/table registration, drop-recreate minting fresh `UUIDv7` and table folder) and 5-step cross-table 2PC (`transactions/<id>/intent` → per-table `Prepare` footprint reservation & Cutoff Cap → `create-if-absent` `decision` with `60 s` coordinator deadline → per-table `Resolve` copying decision into table log so readers never read `decision` → delete `intent` strictly before `decision`, returning `CommitOutcomeUnknown` if `intent` vanished);
  - **Explicitly codify consistency boundary:** write-side atomic commits (I6) with **no cross-table atomic snapshot isolation**.
- **Mandatory Automated Acceptance Gate** ([ledger-txn.md](design/ledger-txn.md) Section 10.2 Item 6):
  - Crash/takeover injection across all 5 2PC steps (including `60 s` timeout to `Abort` and late `Commit` after `intent` deletion) confirms all-or-nothing atomicity (I6) and zero misreported commits;
  - Resolve the original multi-table attempt in standalone mode. Separately rerun the M1.4 `brew-txn` tests for rejection of a second persistent write database, rollback and prompt release of failed transaction reservations.

#### `ON.5` · Three-Part Reader-Write-Nothing GC & Deterministic Model Checking (I1–I16)

- **Crates** · `brew-cellar`, `xtask`
- **Prerequisites:** `ON.4`, `M2.8`.
- **Core Deliverables** (see [ledger-txn.md](design/ledger-txn.md) Section 10 & [cellar.md](design/cellar.md) Section 6.2):
  - Implement 3-part reader-write-nothing GC: (1) log below `floor` after `10 min` (2-step store-clock stamp + `floor_checkpoint` BLAKE3 anti-resurrection check); (2) retired data/DV/SST/blobs deleted by exact name in batches (`<= 250` keys) after `T + T/12` then `ForgetRetired` + `ForgetGenerations`, `commit`-pinned early local cache release, and `dropped` cleanup across restarts; (3) orphan sweep (`LIST` at most once per `15 min`/table) retiring `> 1 h` objects via lease-fenced `RetireFiles` only + aborting unfinished multiparts (10 s shutdown wait);
  - Build finite-state model checker and trace replay harness covering all **I1–I16**.
- **Mandatory Automated Acceptance Gate** ([ledger-txn.md](design/ledger-txn.md) Section 10.2 & [cellar.md](design/cellar.md) Section 8.2 Item 8):
  - **Positive runs (`holds`):** Zero violations of I1–I16 across writers, readers, remote maintenance, GC, crashes, takeovers, dropped responses, and clock skew;
  - **Negative controls (`rule-required`):** Removing CAS, Copy Rule batch-before-drop, identical `PreparedAttempt` resend, Head `lease` fencing, 2PC `intent`-exists check, `Prepare` Cutoff Cap, `floor_checkpoint` check, unknown-Action refusal, or single-record I16 shadow clear **must each deterministically produce the target counterexample**, replayed 100% against real crates.
  - Replay M2.3 and file-backed tests against the standalone implementation and compare visible results across catalogs. Verify one Head CAS and no data file PUT for standalone inline writes within `R = 32 KiB`.


## 6. M0 Kickoff Checklist and Risk Controls

### 6.1 PR-Ready Work Breakdown for M0

| Slice | PR Work Item | Scope & Target Artifacts | Design Reference |
| --- | --- | --- | --- |
| `M0.1` | `PR-0.1a` Workspace & Dependency Graph Gates | Root `Cargo.toml`, `deny.toml`, 21 member skeletons (`crates/*` + `bins/*`), `xtask` dependency-graph & feature assertion command | [workspace.md](design/workspace.md) Sections 2, 5, 6 |
| `M0.1` | `PR-0.1b` `brew-common` Contracts & Boundary Cleanup | `DatabaseId` and `QueryId`, `LogicalType`, pure logical `Schema`/`Field`, `BrewError`/`ErrorKind` (unified `Fenced`), modular dotted config framework, and relocated LCA contracts | [workspace.md](design/workspace.md) Section 4 |
| `M0.2` | `PR-0.2a` `brew-vector` Buffers & Core Layouts | `VECTOR_SIZE = 8192`, 3-state `Buffer<T>` (alignment validation + `detach_pin()` + `BufferPin` borrowing), 3-state `Validity`/`Live<'l>`, `Selection`, and unified 16B `StringView` | [vector-engine.md](design/vector-engine.md) Sections 2–4.1 |
| `M0.2` | `PR-0.2b` 11 `Form`s, `Chunk` & `DictIdentity` | All 11 `#[non_exhaustive] Form`s, physical `Data`, minimal `Vector`/`Chunk` constructors, `DictIdentity` code-space contract, zero `brew-runtime` dep check & unit gates | [vector-engine.md](design/vector-engine.md) Sections 4.2–4.3, [query-engine.md](design/query-engine.md) Section 4.4 |
| `M0.3` | `PR-0.3a` `WorkerPool` & `MemoryManager` | Sync OS worker pool, 3-tier priorities & Chase-Lev deques, 25% bg quota/yield; 3-tier budgets, `ThreadLocalSlab`, `transfer_to`, 4 watermarks + 8% `ReservedHeadroom` | [runtime.md](design/runtime.md) Sections 2, 4 |
| `M0.3` | `PR-0.3b` `BufferManager`, `FileSystem` & `IoManager` | Sharded S3-FIFO, `CachedBlockPin`, per-query deduplicated pin cap; `IoUringBackend` (`O_DIRECT` + 4 KiB pool + tail truncation + `tmpfs` fallback), `PosixPoolBackend`, dual admission | [runtime.md](design/runtime.md) Sections 5, 6 |
| `M0.3` | `PR-0.3c` `brew-pipeline` Execution Skeleton | `Source`/`Operator`/`Sink` (directly on real `M0.2` `brew-vector::Chunk`), `PipelineSchedule`/`Event`, 7-state `TaskState` lost-wakeup-free state machine, `CancelToken`, `inflight_io` barrier & 100k race stress test | [runtime.md](design/runtime.md) Sections 3, 8 |
| `M0.3` | `PR-0.3d` Managed allocation | `MemoryTracker`, `MemoryReservation`, `Allocator`, `Allocation`, `Arena`, I/O reuse, pin lifetime and host comparison | [runtime.md](design/runtime.md) Sections 4, 6, 8 |
| `M0.3` | `PR-0.3e` Metrics | `brew-common::metrics`, Runtime registration, snapshot reconciliation and concurrent histogram comparison | [workspace.md](design/workspace.md) §4.5, [runtime.md](design/runtime.md) §7.2 |
| `M0.3` | `PR-0.3f` Process logging | `brew-common::logging` facade, `brew-runtime::logging` backend, Runtime-owned CurrentThread and queue metrics | [workspace.md](design/workspace.md) §4.6, [runtime.md](design/runtime.md) §2.4, [server.md](design/server.md) §6.4 |
| `M0.4` | `PR-0.4a` Filesystem extraction and three backends | `brew-runtime` → `brew-filesystem`, `FileSystemConfig`, `FileSystem`, `FileSystemRegistry`, asynchronous range admission, `probe_conditional_writes`, S3-compatible / durable `file://` (staged + `sync_all` + `link`/rename + dir sync + timestamp floor) / `mem://` | [ledger-txn.md](design/ledger-txn.md) Sections 2.1–2.2 |
| `M0.4` | `PR-0.4b` C1–C9 Positive/Negative & `SIGKILL` Suite | Fault-injecting proxy wrappers (drop condition / reissue ETag / drop sync / delay), Store Contract **C1–C9** suite, and `file://` random `SIGKILL` recovery stress suite | [ledger-txn.md](design/ledger-txn.md) Sections 2.3 & 10.2 |

### 6.2 Mandatory M0 CI Gate Commands

The following commands enter CI starting at `M0.1` and accumulate through `M0.2`, `M0.3`, and `M0.4`; any failure blocks merge immediately:

```sh
# 1. Full workspace compilation & zero-warning gate (mandatory from M0.1)
RUSTFLAGS="-D warnings" cargo check --workspace --all-targets
cargo clippy --workspace --all-targets -- -D warnings

# 2. Architectural dependency guardrails & feature isolation (mandatory from M0.1)
cargo xtask check-deps                                        # Validates 5-layer DAG & all 8 rules via cargo metadata
cargo deny check bans                                         # Blocks external metadata DBs & heavy format leaks
cargo tree -p brew-cellar --edges normal                      # Asserts zero SQL / brew-catalog / brew-formats / parquet / csv
cargo tree -p brew-ledger --edges normal                   # Asserts zero brew-cellar / SQL / external metadata DB
cargo +1.91.0 check --locked --workspace --all-targets --features brew-filesystem/s3
cargo test --locked -p brew-ledger-slate
cargo tree -p brewtap --edges normal,features                 # Asserts brew-tap/client enabled & zero brew-engine / brew-server / brew-runtime
cargo tree -p brew-server --edges normal,features             # Asserts brew-tap/client is NEVER enabled
cargo tree -p brew-vector --edges normal                      # Asserts zero brew-runtime / arrow / parquet / networking crates
cargo tree -p brew-runtime --edges normal                     # No brew-vector or host allocator dependency

# 3. brew-vector core data-plane contracts, Pinned alignment & DictIdentity unit tests (mandatory from M0.2)
cargo test -p brew-vector -- --nocapture                      # Covers 11 Forms, Pinned alignment/detach_pin, Validity collapse, Selection bitmap & DictIdentity

# 4. Runtime & Pipeline concurrency races, memory watermarks & O_DIRECT tests (mandatory from M0.3)
cargo test -p brew-runtime -p brew-pipeline -- --nocapture    # Includes 100k lost-wakeup stress, S3-FIFO, 4 watermarks, O_DIRECT & tmpfs fallback
cargo test -p brew-common --lib metrics
cargo test -p brew-common --test metrics
cargo test -p brew-common --test logging
cargo test -p brew-runtime --test process_logging
cargo test -p brew-common -p brew-runtime -p brew-pipeline
cargo test -p brew-runtime --test logging
cargo test -p brew-runtime --features keg --test logging
cargo tree -p brew-common --edges normal
cargo test -p brew-runtime --test metrics
cargo test -p brew-runtime --features keg --test metrics
cargo test -p brew-runtime --no-default-features
cargo test -p brew-runtime --features keg
cargo test -p brew-runtime --features keg --test keg
cargo tree -p brew-runtime --features keg --edges normal,features
cargo test -p brewdb
cargo tree -p brewdb --edges normal,features
cargo tree -p brewdb -i brew-runtime --edges features         # No brew-runtime/keg activation

# 5. Store Contract C1–C9 positive/negative conformance & file:// SIGKILL recovery (mandatory from M0.4)
cargo tree -p brew-filesystem --edges normal
cargo test -p brew-filesystem --test store_contract_c1_c9
# Set AWS_ENDPOINT, AWS_REGION, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY and BREW_TEST_BUCKET for a disposable MinIO bucket. Use AWS_ALLOW_HTTP=true only for local HTTP.
cargo test --locked -p brew-ledger-slate --features s3 --lib gc::tests::s3_manifest_gc
cargo test --locked -p brew-ledger-slate --features s3 --test s3
cargo test -p brew-filesystem --features s3
cargo test -p brew-runtime --features s3 --test fs_and_io    # MinIO (BREW_TEST_BUCKET)
cargo test -p brew-filesystem --test local_sigkill_recovery    # Random SIGKILL process-crash reopen verification (C9)
```

### 6.3 Core Architectural Risks and Engineering Controls

| Risk Category | Concrete Risk | Control Strategy & Enforcement Redline |
| --- | --- | --- |
| **Misordered dependencies** | Requiring standalone log protocols for managed SQL | Gate managed metadata at M2.3 and managed tables at M2.8. Gate standalone delivery at ON.5 |
| **Layer Coupling & Dependency Drift** | Casually pulling `arrow`/`parquet` into `brew-cellar` or `brew-runtime` into `brew-vector`, bloating clients and breaking isolation | Enable `cargo xtask check-deps` and `cargo-deny` on Day 1 (`M0.1`) to block any prohibited edge or feature unification bleed at PR time |
| **Dual writes and ghost state** | Two publication paths for a table or separate commits for shadow removal and snapshot registration | Rerun M2.3 and I16 fault cases for managed operation and ON.5 models I1–I16 for standalone operation. Exercise shared replay changes across both available implementations |
| **Silent Cross-File Dictionary Mismerge** | Treating per-file Vortex `Dict`/`SHARED_DICT` (`is_stable == true`) as globally stable across files during grouping or joins | Freeze `DictIdentity` in `M0.2`, implement verification kernels in `M3.1`, and enforce dual-condition checks + heterogeneous dictionary mixed-batch regression tests in `M4.3`; reject any raw-code pass-through bypassing `DictIdentity` |
| **Large-Query OOM & Spill Regression** | Heavy operators holding `BufferPin`/`CachedBlockPin` inside materialized state or bypassing `QueryBudget`/`SpillManager`, triggering OS OOM kills | Require all heavy operators to pass `5%–15%` tight-`QueryBudget` forced-Spill equivalence suites and assert `8% ReservedHeadroom` non-overdraw from `M0.3` onward |
| **Late Performance Discovery** | Deferring TPC-H / ClickBench evaluation until the end, discovering excessive slow-path fallbacks or per-query regressions too late | Wire `tally` codec gates (`M2.1`) and 2-layer `Fallback` slow-path telemetry (`M3.1`) from Day 1; activate continuous `querybrew` TPC-H/ClickBench median & zero-regression tracking as soon as `M4.4` reaches correctness parity |
