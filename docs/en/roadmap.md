# BrewDB Phase 1 Engineering Implementation Roadmap (M0–M5)

[中文](../zh/roadmap.md) · English

> **Architectural Baseline**　This roadmap directly extends the finalized L0/L1 architecture and all 7 L2 subsystem detailed designs over the unified Object-Native Cellar protocol (one protocol covering S3/GCS/Azure, `file://`, and `mem://`, with zero external metadata database or coordination service). Bounded strictly by the **21 finalized workspace members (19 library crates + 2 binaries)**, it organizes the standalone single-node rewrite into **6 milestone phases (M0–M5) / 26 independently PR-verifiable fine-grained Slices (plus 1 optional deferred evolution Slice `M5.5`)**. Single-table transactions guarantee serializability via one Head CAS (Invariant I12); cross-table transactions guarantee **write-side atomic commits (all-or-nothing, Invariant I6)** via 2PC **without providing cross-table atomic snapshot isolation**.

## 1. Document Positioning and Execution Principles

### 1.1 Document Scope and Design Baseline Mapping

This roadmap sits at the engineering execution layer of the repository documentation, turning the architecture and detailed designs into an actionable plan for parallel development and PR-by-PR verification:

- **Upstream Goals & System Architecture:** [Product Positioning and Design Goals (L0)](arch/goal.md), [System Architecture (L1)](arch/architecture.md).
- **Seven L2 Subsystem Detailed Designs:** [Workspace & Foundational Contracts](design/workspace.md), [Runtime & Pipeline](design/runtime.md), [Vector Engine & Functions](design/vector-engine.md), [Object-Native MetaStore & Transactions](design/metastore-txn.md), [Cellar Table Format & Storage Engine](design/cellar.md), [Query Engine & External Formats](design/query-engine.md), [Server Layer, Protocols & Observability](design/server.md).

### 1.2 Four Hard Engineering Principles

1. **Bounded PR Scope (1–2 PR Closure):** Every Slice closes cleanly within 1–2 independently reviewable and mergeable PRs, avoiding multi-week unreviewable mega-branches.
2. **Explicit Dependencies (DAG + Parallel Tracks):** All Slices obey the 5-layer unidirectional DAG in [workspace.md](design/workspace.md); once `M0.1` freezes shared contracts and CI guardrails, 4 decoupled workstreams run in parallel without blocking on a single bottleneck.
3. **Gates First (Positive & Negative Automated Verification):** Every Slice ships with mandatory automated verification (including Store Contract C1–C9 positive/negative suites, protocol invariant I1–I16 model checks, compressed vs. forced-`Flat` differential checks, and tight-`QueryBudget` forced-Spill zero-OOM equivalence).
4. **Contracts First (Traits / Schemas / Guardrails Before Logic):** Freeze `brew-common` typed IDs / `BrewError` / `RawBufferPin`, Protobuf wire schemas, Store Contract C1–C9 abstractions, and CI dependency guardrails before writing upper-layer business logic.

## 2. Macro Phase Overview (M0–M5)

| Phase | Phase Name & Core Objective | Core Slices | End-to-End Phase Capability | Phase Exit Gate |
| --- | --- | --- | --- | --- |
| **M0** | **Engineering Foundation & Store Contracts:** Establish the 21-member Workspace, shared Runtime/Pipeline skeleton, and conditional-write store layer | `M0.1`–`M0.3` (3) | Compilable 5-layer Workspace, lost-wakeup-free Morsel execution skeleton, hierarchical memory & S3-FIFO block cache, conditional-write store across S3/`file://`/`mem://` | Zero violations of all 8 dependency guardrails; 100k suspend/wake races with 0 lost wakeups; Store Contract **C1–C9** positive/negative pass; `file://` random `SIGKILL` recovery 100% pass |
| **M1** | **Cellar Object-Native Metastore Core:** Build Head Log, lease fencing, incremental Checkpoint Packs, cross-table 2PC, and 3-part GC | `M1.1`–`M1.5` (5) | Payload-opaque Head Log + deterministic `TableState` + `catalog/` Name Registry + cross-table 2PC write atomicity + reader-write-nothing 3-part GC | Stateright-style model checking passes positive `holds` and negative `rule-required` counterexamples across all **I1–I16**; 100% trace replay pass; 2-RTT cold open & `READ_BACK_WAIT` convergence pass |
| **M2** | **Vortex, Primary-Key Index & Table Storage Closure:** Complete in-house columnar format, 4 KiB PK LSM-SST, Mem-tier, DV, stats, TTL & Compaction | `M2.1`–`M2.5` (5) | Standalone object-native Cellar table engine supporting reads, writes, PK lookups, updates, compaction, and GC with zero SQL dependency | Strict-standard `brew-vortex` bidirectional cross-read/write 100% parity with official reference; 13-codec zero compression regression; PK Bloom miss rejection >99%; **I16** atomic shadow clear & manual `REWRITE` / independent Index Compaction pass |
| **M3** | **Vector Engine & Minimal SQL Closure (Walking Skeleton):** Connect `brew-vector`, `brew-expr`, `brew-functions`, SQL frontend, and basic execution | `M3.1`–`M3.4` (4) | In-process `brew-engine` running end-to-end DDL, DML, scans, PK lookups, and basic analytical SQL across both `file://` and S3-compatible object storage | 11 `Form`s × `Selection` × `Validity` 100% equivalent to forced `Flat`; zero separate `FunctionRegistry`; Cellar Scan `S`/`G`/`T` & `QueryExpired` fault injection pass; dual-store end-to-end SQL suite green |
| **M4** | **Full Optimizer, Spillable Heavy Operators & External Formats:** Add decorrelation, DPccp, full spillable operators, I12 DML & `brew-formats` | `M4.1`–`M4.5` (5) | Full analytical SQL capability (TPC-H / ClickBench / correlated subqueries / windows), bounded-memory spill, I12 serializable DML, and 5 external formats | 100% DuckDB differential equivalence on core analytical suites; DPccp 20-run byte-identical determinism; 5%–15% `QueryBudget` forced-Spill zero-OOM equivalence; zero heterogeneous dictionary mismerge; zero heavy-format leak in `brew-cellar` |
| **M5** | **Server Layer, Dual Protocols & Observability Delivery:** Ship standalone `brewdb`, BrewTap V1, `brewtap` CLI, PG Wire v3, security & full acceptance | `M5.1`–`M5.4` (4) + opt `M5.5` | Deployable standalone single-node service with dual protocols, TLS/SCRAM/Token, two-tier authz, 18 `system.*` views, Ops HTTP & full benchmark verification | BrewTap single-in-flight / TCP backpressure / `< 100 ms` cancel release pass; `psql`/`tokio-postgres`/`psycopg`/JDBC green; fail-closed boot & graceful shutdown 0 leaks; begin L0/L1 DuckDB ≥10× & zero-regression vs. `main` benchmark gates |

## 3. Parallel Development Topology (DAG & Convergence Points)

Once `M0.1` freezes shared types, error taxonomy, directory layout, and CI dependency guardrails, the team immediately fans out into **4 decoupled parallel workstreams** ((1) Runtime & Metastore foundation, (2) columnar file & PK storage, (3) vector engine & SQL frontend, (4) verification & model-checking harness), converging at four milestones: **M2 Storage Closure → M3 Walking Skeleton → M4 Analytical Engine → M5 Standalone Server**:

```mermaid
flowchart LR
    M01["M0.1 Workspace Skeleton & Dep Gates"]

    subgraph T1["Track 1 · Runtime & Object-Native Metastore Foundation"]
        direction LR
        M02["M0.2 Runtime & Pipeline Skeleton"]
        M03["M0.3 Conditional Writes & Store C1–C9"]
        M11["M1.1 Head Log & Write Protocol"]
        M12["M1.2 Uncertain Writes & Lease Fencing"]
        M13["M1.3 State Machine / Checkpoint Pack / Readers"]
        M14["M1.4 catalog Registry & Cross-Table 2PC"]
        M15["M1.5 3-Part GC & I1–I16 Model Checking"]
        M02 --> M03 --> M11 --> M12 --> M13 --> M14 --> M15
    end

    subgraph T2["Track 2 · Columnar Format & Table Storage"]
        direction LR
        M21["M2.1 In-House brew-vortex (13 Codecs)"]
        M22["M2.2 4 KiB PK LSM-SST (primary_key_lsm_v1)"]
        M23["M2.3 Mem-tier / Inline Writes & I16"]
        M24["M2.4 Deletion Vectors & Coverage"]
        M25["M2.5 Stats / TTL / Compaction / REWRITE"]
        M21 --> M22
        M22 --> M23
        M23 --> M24 --> M25
    end

    subgraph T3["Track 3 · Vector Execution & SQL Frontend"]
        direction LR
        M31["M3.1 brew-vector / brew-expr / DictIdentity"]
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
    M01 --> M21
    M01 --> M31
    M01 --> H1

    H1 -.->|"verifies"| M03
    H2 -.->|"verifies"| M15
    M31 -.->|"Form mapping"| M21
    M13 --> M22
    M15 --> M23

    G_M2(("Gate M2 · Cellar Storage Closure"))
    M25 --> G_M2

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

## 4. Fine-Grained Slice Inventory (M0–M5: 26 Core Slices + 1 Optional Evolution Slice)

> Every crate referenced below matches the finalized **21 workspace members (19 libs + 2 bins)** in [workspace.md](design/workspace.md) 100%, with zero invented or deprecated names.

---

### Phase M0 · Engineering Foundation & Store Contracts (3 Slices)

#### `M0.1` · Workspace Skeleton, `brew-common` Contracts & CI Dependency Guardrails

- **Crates:** Root workspace (`Cargo.toml`, `deny.toml`, `xtask`), `brew-common`, and skeletons for all 21 members (19 libs + `brewdb`/`brewtap` binaries).
- **Prerequisites:** None (initial kickoff).
- **Core Deliverables** (see [workspace.md](design/workspace.md) Sections 2–6):
  - Initialize `crates/` (19 libraries) and `bins/` (`brewdb`, `brewtap`) layout with shared root `Cargo.toml` dependency declarations;
  - Freeze all strongly typed stable IDs in `brew-common` (`DatabaseId`, `SchemaId`, `TableId`, `ColumnId`, `WriteId`, `AttemptId`, `FileId`, `FileSeq`, `BlockId(DatabaseId, FileId, u64, u32)`, `TxnId`, `CommitNumber`, `SequenceNumber`, `LeaseGeneration`, `QueryId`, `UserId`), core `LogicalType` rules, `BrewError`/`ErrorKind`, zero-copy `RawBufferPin`, read-only `ReadView`/`Visibility`, `FileFormat`/`FileSource` metadata, and config primitives;
  - Implement automated enforcement for all 8 architectural dependency guardrails in `xtask` and `deny.toml` (via `cargo metadata --format-version 1` and `cargo-deny`).
- **Mandatory Automated Acceptance Gate:**
  - `cargo check --workspace --all-targets` passes with zero warnings;
  - All 6 static checks pass ([workspace.md](design/workspace.md) Section 6.2): strict DAG, zero mutual dep between `brew-vector` and `brew-runtime`, zero upper/external-DB deps in `brew-metastore`, zero SQL/heavy-format deps in `brew-cellar`, zero server deps in `brewtap`, and `brew-tap/client` disabled in `brew-server`.

#### `M0.2` · Shared Runtime Foundation & Lost-Wakeup-Free Pipeline Skeleton

- **Crates:** `brew-runtime`, `brew-pipeline`.
- **Prerequisites:** `M0.1` (`brew-pipeline` binds minimal `brew-vector::Chunk` placeholder contract, evolving alongside `M3.1`).
- **Core Deliverables** (see [runtime.md](design/runtime.md) Sections 2–7):
  - `brew-runtime`: `WorkerPool` (sync OS threads, 3-tier `Interactive`/`Analytical`/`Background` priorities, Chase-Lev work-stealing, `25%` background cap & elastic borrowing, `WorkerLease` Morsel/Chunk yield); `MemoryManager` (`EngineBudget`, `PoolBudget`, `QueryBudget`, `MemoryReservation`, `ThreadLocalSlab = 512 KiB`, atomic `transfer_to`, 4 watermarks `75%/85%/92%` + `8% ReservedHeadroom` + `SpillHandle`); sharded S3-FIFO `BufferManager` (64–256 shards, `Small 10%`/`Main 90%`/`Ghost`, per-`QueryId` deduplicated pin cap, `CachedBlockPin` implementing `RawBufferPin`); `FileSystem` & `IoManager` (`IoUringBackend` default `O_DIRECT` + 4 KiB aligned pool + unaligned slice/tail truncation, `tmpfs` fallback, `PosixPoolBackend`, dual-resource admission & 15% reserved commit lane);
  - `brew-pipeline`: `Source`/`Operator`/`Sink`, `Pipeline`/`MetaPipeline`/`PipelineBuilder`/`PipelineSchedule`, `Event` advancement, 7-state `TaskState` lost-wakeup-free atomic state machine, `CancelToken`, and `inflight_io == 0` cleanup barrier.
- **Mandatory Automated Acceptance Gate** (all 8 items in [runtime.md](design/runtime.md) Section 8):
  - Single-core slow read never blocks hot read + 100k same-nanosecond `commit_suspend`/`wake` race stress test: **0 lost wakeups, 0 double wakeups, 0 duplicate consumptions**;
  - Zero leaked reservations/pins/temp files on cancel + late I/O; zero drift in Thread-Local Slab & `transfer_to`; 4-tier watermarks & `8% ReservedHeadroom` non-overdraw; S3-FIFO 5× cold-scan pollution test vs. LRU; per-query deduplicated pin cap; `O_DIRECT` unaligned reads/exact tail truncation & `tmpfs` fallback; background yield at Chunk boundaries.

#### `M0.3` · Conditional-Write Store Primitives & Store Contract (C1–C9) Conformance Suite

- **Crates:** `brew-metastore` (store primitives layer), `xtask` (fault-injection / conformance harness).
- **Prerequisites:** `M0.1`, `M0.2`.
- **Core Deliverables** (see [metastore-txn.md](design/metastore-txn.md) Section 2):
  - Abstract unified conditional-write store primitives: `put_immutable` (Create-if-absent: S3 `If-None-Match: *`, GCS `ifGenerationMatch=0`, local `file://` staged file + `sync_all` + `link` + dir sync) and `If-Match` ETag CAS; mandatory open-time `probe_conditional_writes`;
  - Implement all three backends: S3-compatible object store (covering S3/GCS/Azure semantics), durable local directory `file://` (with timestamp floor preventing ETag reuse and uncertain-write fd/dir sync barrier; **explicitly process crash/kill safe only—no OS-crash or power-loss guarantee**), and in-memory `mem://`;
  - Build reusable fault-injecting proxy store (dropped responses, duplicate deliveries, delayed CAS, condition-ignoring, ETag-reissuing, sync-dropping, clock skew).
- **Mandatory Automated Acceptance Gate** ([metastore-txn.md](design/metastore-txn.md) Section 2.3 & Section 10.2 Item 1):
  - S3-compatible store (local MinIO/S3 mock), durable `file://`, and `mem://` pass 100% of **Store Contract C1–C9** positive conformance tests;
  - Condition-ignoring, ETag-reissuing, and sync-dropping negative wrappers fail `probe_conditional_writes` or C1–C9 checks 100% of the time;
  - `file://` process-kill suite (100+ rounds of random `SIGKILL` between writes) preserves 100% of returned writes on reopen (C9).

---

### Phase M1 · Cellar Object-Native Metastore Core (5 Slices)

#### `M1.1` · Head Log Structure, Write Path, Copy Rule & Group Commit

- **Crates:** `brew-metastore`.
- **Prerequisites:** `M0.3`.
- **Core Deliverables** (see [metastore-txn.md](design/metastore-txn.md) Sections 3–4.4):
  - Define `prost` Protobuf schemas for `head`, Record, and `wal/` Batch (no `map`, no floats, single-encode raw-byte copy, 20-digit zero-padded commit numbers, per-table `format` + `features` including `newest-payload`);
  - Enforce fixed protocol constants and budget invariants: `H = 128 KiB`, `B = 64 KiB`, `K = 64`, `R = 32 KiB` (`> 16 KiB` spills to `records/<commit>-<attempt>` with BLAKE3), `newest_payload <= 4 MiB`, batch index max `1,024`, `R <= B`, and `H >= B + R + M`;
  - Implement payload-opaque `Writer`, `Reader`, `Writer::prepare_group` Group Commit, all 6 Copy Rule sub-rules, and background batch sealing (`wal/<first_commit>`), guaranteeing zero acknowledgement prior to Head CAS success (I1, I2).
- **Mandatory Automated Acceptance Gate** ([metastore-txn.md](design/metastore-txn.md) Section 10.2 Item 2):
  - Stress across `H`/`B`/`K`/`16 KiB` spill and `4 MiB` `newest_payload` concurrent uploads; concurrent sealers produce byte-identical batch objects; takeover writer materializes failed `newest_payload` uploads before publishing the next Head.

#### `M1.2` · Uncertain Writes & Lease Fencing Protocol

- **Crates:** `brew-metastore`.
- **Prerequisites:** `M1.1`.
- **Core Deliverables** (see [metastore-txn.md](design/metastore-txn.md) Sections 4.5 & 5):
  - `AttemptId` and `PreparedAttempt` 3-way resolution (`accepted`/`rejected`/`unresolved`): 2 s parallel idempotent resend (max 3 copies), 5 s unreadable-Head bound, strict ban on fresh attempts before confirmed `rejected` (I5), `1 h` Evidence Horizon, background new-generation takeover convergence, and writer-side `READ_BACK_WAIT = 1 min` read barrier;
  - JSON write-unit leases (`leases/writer.json`, `leases/consumer-<slot>-<digest>.json`) and `-request.json` polite handoff; `30 s` lease duration, `10 s` (`1/3`) renewal spanning slow loads, suspend-aware monotonic writer gate closing `2.5 s` (`1/12`) early; sole Head `lease` generation fencing (I3) and once-per-process-per-lease immediate same-identity restart takeover anti-flap.
- **Mandatory Automated Acceptance Gate** ([metastore-txn.md](design/metastore-txn.md) Section 10.2 Items 3–4):
  - Proxy injects disconnect/5xx/`412` on both landed and non-landed CASes verifying zero misclassifications, zero double-apply (I5), and `READ_BACK_WAIT` blocking;
  - Slow load >30 s, immediate same-identity restart takeover, misconfigured live-duplicate anti-flap, and consumer-slot grouping mismatch protection all pass.

#### `M1.3` · Table State Machine, Content-Defined Incremental Checkpoint Packs & Read Path

- **Crates:** `brew-metastore` (Checkpoint Pack container), `brew-cellar` (table state machine & read path core).
- **Prerequisites:** `M1.2`.
- **Core Deliverables** (see [metastore-txn.md](design/metastore-txn.md) Section 6 & [cellar.md](design/cellar.md) Section 3):
  - Implement `brew-cellar::TableState`, deterministic pure `apply(state, record)` (tightened validations placed on Writer build path, never breaking replay, Invariant I8), and strictly separated `CommitNumber` (`commit`) vs. `SequenceNumber` (`seq`) dual numbering (maintenance draws zero `seq`, Invariant I9);
  - Implement single-object incremental Checkpoint Packs (`checkpoints/<commit>`): 16 KiB BLAKE3 content-defined chunking, persistent-tree diff, cadence every `8` sealed batches (backpressure at `32`), `MAX_PACKS = 16`, `< 50%` sparse rewrite, `floor`-only page reuse, and header/trailer magic + per-page BLAKE3 verification;
  - Implement 2-RTT cold open, conditional GET warm polling (`If-None-Match` 304 zero-body, `S/2` refresh), send-time `S` (default `1 s` / linearizable `0`)/`G = 10 s`/`T = 1 h` timers, explicit missing-object errors (I4), and fail-closed unknown `format`/`features`/Action refusal (I11).
- **Mandatory Automated Acceptance Gate** ([metastore-txn.md](design/metastore-txn.md) Section 10.2 Item 5 & [cellar.md](design/cellar.md) Section 8.2 Item 3):
  - Chained hundreds of incremental updates verify `<= 16` Packs, `< 50%` rewrite, and 100% fail-closed refusal on 1-bit corruption or non-pack objects;
  - Send-time `S`/`G`/`T` bounds, missing-object errors, and unknown `format`/`features`/Action refusal pass 100%.

#### `M1.4` · `catalog/` Name Registry, Cross-Table 2PC & `brew-txn` Coordinator

- **Crates:** `brew-txn`, `brew-cellar`, `brew-catalog` (core registry integration).
- **Prerequisites:** `M1.3`.
- **Core Deliverables** (see [metastore-txn.md](design/metastore-txn.md) Sections 7 & 9):
  - Implement `brew-txn` traits (`DatabaseTransactionManager`/`DatabaseTransaction`/`CommitParticipant`), `TransactionCoordinator` (on-demand DB enlistment enforcing multi-DB read / single persistent write DB), and two-layer `TransactionContext` (`Idle`/`InTransaction`/`Failed`) + `TxnState`;
  - Implement `catalog/` isomorphic Name Registry Head Log in `brew-cellar` (relative DB/table registration, drop-recreate minting fresh `UUIDv7` and table folder) and 5-step cross-table 2PC (`transactions/<id>/intent` → per-table `Prepare` footprint reservation & Cutoff Cap → `create-if-absent` `decision` with `60 s` coordinator deadline → per-table `Resolve` copying decision into table log so readers never read `decision` → delete `intent` strictly before `decision`, returning `CommitOutcomeUnknown` if `intent` vanished);
  - **Explicitly codify consistency boundary:** write-side atomic commits (I6) with **no cross-table atomic snapshot isolation**.
- **Mandatory Automated Acceptance Gate** ([metastore-txn.md](design/metastore-txn.md) Section 10.2 Item 6):
  - Crash/takeover injection across all 5 2PC steps (including `60 s` timeout to `Abort` and late `Commit` after `intent` deletion) confirms all-or-nothing atomicity (I6) and zero misreported commits;
  - Second persistent write DB rejected with full rollback; `Failed` explicit transactions reclaim reservations promptly.

#### `M1.5` · Three-Part Reader-Write-Nothing GC & Deterministic Model Checking (I1–I16)

- **Crates:** `brew-metastore` (`Collector`), `brew-cellar` (retired/orphan GC), `xtask` (Stateright-style model checker & trace replay suite).
- **Prerequisites:** `M1.4`.
- **Core Deliverables** (see [metastore-txn.md](design/metastore-txn.md) Section 10 & [cellar.md](design/cellar.md) Section 6.2):
  - Implement 3-part reader-write-nothing GC: (1) log below `floor` after `10 min` (2-step store-clock stamp + `floor_checkpoint` BLAKE3 anti-resurrection check); (2) retired data/DV/SST/blobs deleted by exact name in batches (`<= 250` keys) after `T + T/12` then `ForgetRetired` + `ForgetSnapshots`, `commit`-pinned early local cache release, and `dropped` cleanup across restarts; (3) orphan sweep (`LIST` at most once per `15 min`/table) retiring `> 1 h` objects via lease-fenced `RetireFiles` only + aborting unfinished multiparts (10 s shutdown wait);
  - Build finite-state model checker and trace replay harness covering all **I1–I16**.
- **Mandatory Automated Acceptance Gate** ([metastore-txn.md](design/metastore-txn.md) Section 10.2 & [cellar.md](design/cellar.md) Section 8.2 Item 8):
  - **Positive runs (`holds`):** Zero violations of I1–I16 across writers, readers, remote maintenance, GC, crashes, takeovers, dropped responses, and clock skew;
  - **Negative controls (`rule-required`):** Removing CAS, Copy Rule batch-before-drop, identical `PreparedAttempt` resend, Head `lease` fencing, 2PC `intent`-exists check, `Prepare` Cutoff Cap, `floor_checkpoint` check, unknown-Action refusal, or single-record I16 shadow clear **must each deterministically produce the target counterexample**, replayed 100% against real crates.

---

### Phase M2 · Vortex, Primary-Key Index & Table Storage Closure (5 Slices)

#### `M2.1` · In-House `brew-vortex`, 13 `main`-Parity Codecs & Official Interoperability

- **Crates:** `brew-vortex` (Layer 1, zero `arrow`/`parquet`/`csv` dependencies).
- **Prerequisites:** `M0.1`, `M0.2` (aligns 11-`Form` mapping with `M3.1`; runs in parallel with M1).
- **Core Deliverables** (see [cellar.md](design/cellar.md) Section 2):
  - Implement 4 KiB-friendly `.vortex` physical layout (Row Group `122,880` rows = `15 × 8192`, Part `8,192` rows, `"VTXF"` magic & CRC32C postscript);
  - Implement all 13 `main`-parity encodings: 7 integer (`Constant`, FastLanes 1024 `BitPacked`, `Delta`, `Rle`, `Dict`, `Sparse`, `Strided`; `MAX_DEPTH = 3`) + 6 string (`Constant`, `Plain`, `Fsst`, `Dict`, `Front`, `Lz`; `MAX_DEPTH = 2`) + cross-column `SHARED_TABLE`/`SHARED_DICT` + `ALP`/`Struct`/`List`/`LZ4`/`Zstd`;
  - Enforce clean separation between official standard encodings (`vortex_core_v1`), `brew.*` extensions (`vortex_brew_ext_v1`), and `vortex_interop_strict_standard = true`;
  - Implement `8,192`-row contiguous-window sampled `Chooser` (`CODED_SLACK = 64`), `tally` telemetry gate, synchronous footer stats + 12-bit HLL / KMV (`k = 4096`) sketches, predicate/Runtime Filter pruning, and 2-layer late column fetch.
- **Mandatory Automated Acceptance Gate** ([cellar.md](design/cellar.md) Section 8.2 Items 1–2):
  - Bidirectional cross-read/write with official Vortex reference under `vortex_interop_strict_standard = true` passes 100%;
  - Zero compression regression across all 13 codecs on ClickBench samples; `Sampled` within `< 2%` ratio of `Exhaustive`; no codec `> 5%` encode CPU with `< 1%` keep rate; zero projected bytes read for zero-hit Parts.

#### `M2.2` · 4 KiB Full-Table Primary-Key LSM-SST (`primary_key_lsm_v1`) & Head Log Integration

- **Crates:** `brew-cellar`.
- **Prerequisites:** `M1.3`, `M2.1`.
- **Core Deliverables** (see [cellar.md](design/cellar.md) Section 5.1):
  - Implement in-house 4 KiB-aligned immutable SSTable format (`data/<table_id>/index/pk/<file_id>.sst`): order-preserving composite key encoding, 16-key restart prefix compression, 10 bits/key Split-Block Bloom/Ribbon Filter, two-level sparse index, `"CPKS"` footer, and `PkLocatorValue(op, FileSeq, RowIdx, seq)`;
  - Host L0/L1+ `SortedRun` metadata in Head Log Actions (`AddPkSst`/`ReplacePkSstRuns`/`RemovePkSst`) and incremental Checkpoint Packs, declaring `primary_key_lsm_v1` in Head `features`;
  - Implement independent background Index Compaction (`pk_l0_compaction_trigger = 4`, zero `.vortex` rewrites, safe tombstone reclamation) and `batch_lookup` / `batch_fetch` (preserving input order/duplicates/misses, sorted `(FileSeq, RowIdx)` sequential reads, single-record cross-partition PK moves).
- **Mandatory Automated Acceptance Gate** ([cellar.md](design/cellar.md) Section 8.2 Item 6 core):
  - 1M cross-partition keyed writes + multi-round Index Compaction: 10,000 missing-key lookups incur near-zero Data Block I/O (< 1% Bloom FP);
  - Cross-day duplicate insert returns `ConstraintViolation`; cross-day PK move commits atomically in 1 record with exact 1 visible row per view; Index Compaction writes `0` `.vortex` bytes and retires old SSTs via 3-part GC after `T`.

#### `M2.3` · Native Mem-tier Hot Writes, Inline Small Writes & Atomic I16 Shadow Clear

- **Crates:** `brew-cellar`.
- **Prerequisites:** `M1.5`, `M2.2`.
- **Core Deliverables** (see [cellar.md](design/cellar.md) Section 4.1 & [query-engine.md](design/query-engine.md) Section 6.3):
  - Implement writer-native Mem-tier in-memory write buffer (per-table monotonic `seq`, immediate local visibility) and acknowledgement-point Group Commit;
  - Route `< 4 MiB` small writes to Mem-tier and inline tiny commits directly in Head Log records (within `R = 32 KiB`: 1 Head CAS, zero data-file PUT);
  - Implement Mem-tier Seal (reserving Shadow `seq` under capture lock + committing Shadow, key tombstones, and streaming source positions I10 in one record) and Checkpoint flush (**registering `.vortex` snapshot AND clearing Shadow in the exact same atomic Head record — Invariant I16**).
- **Mandatory Automated Acceptance Gate** ([cellar.md](design/cellar.md) Section 8.2 Item 4):
  - `SIGKILL` injection between Seal and Checkpoint flush yields exact 1 copy per key on reopen (zero duplicates, zero loss);
  - Negative controls splitting shadow clear into two commits or reserving `seq` outside capture lock deterministically reproduce duplicate keys and deleted-key resurrection.

#### `M2.4` · Deletion Vectors (Merged + Inline) & `seq` Visibility / Coverage Pruning

- **Crates:** `brew-cellar`.
- **Prerequisites:** `M2.3`.
- **Core Deliverables** (see [cellar.md](design/cellar.md) Section 4.2):
  - Implement per-Checkpoint/Seal merged `data/<table_id>/deletions/delete_<uuidv7>.arrow` (minimal self-contained IPC framing with `row_key`/`deleted_at`/`delete_sequence`, zero `parquet`/`csv` deps);
  - Implement `<= 4 KiB` (`INLINE_DELETES_MAX_BYTES`) inline sets via dedicated `AddInlineDeleteFiles` (sorted varint keys / varint-delta positions, `inline:<uuid>`, fail-closed on older builds);
  - Implement concurrent cold-open external DV loading (64 object store / 8 local, failing explicitly on short reads), `64` key-DV full-rewrite trigger (`DELETION_VECTOR_RECLAIM_TRIGGER`), and strict coverage pruning (`inline_rows_floor`, pruned floor, cold files, unresolved `Prepare` Cutoff Cap).
- **Mandatory Automated Acceptance Gate** ([cellar.md](design/cellar.md) Section 8.2 Item 5):
  - Verify inline & merged paths, short-read hard errors, and 64-key-DV rewrite trigger;
  - Coverage tests with inline rows, pruned floor, and unresolved `Prepare` pass; negative control omitting `inline_rows_floor` deterministically resurrects deleted inline rows.

#### `M2.5` · Table Stats/HLL NDV, Explicit `TtlSpec`, Horizontal/Vertical Compaction & Manual `REWRITE`

- **Crates:** `brew-cellar`, `brew-pipeline`.
- **Prerequisites:** `M2.4`.
- **Core Deliverables** (see [cellar.md](design/cellar.md) Sections 5.2–5.3, 6.1 & 7):
  - Implement `ColumnId(u32)` Metadata-only Schema Evolution (frozen `initial_default`, mutable `write_default`, ID-preserving rename, fresh-ID drop-recreate, lossless widening), single-table `PartitionSpec` (atomic cross-partition writes), `SortOrderSpec`, optional `global_dictionary_v1`, and optional `3-gram` skipping segments;
  - Implement synchronous `FileEntry.stats`, `<= 8 KiB` inline table stats + 10%/10 min throttled NDV HLL Sketch blobs + `sketch_pending` background/reopen convergence;
  - Implement explicit time-column `TtlSpec` 3-tier batched cleanup (partition/file/row DV) protecting concurrently rescued and valid late rows;
  - Build `brew-pipeline`-backed (`Background` 25% quota) horizontal in-place `ReplaceFiles` (`ApplyError::Lost` races, 1 s Commit Joining, companion PK L0 SST), vertical/full compaction (single-record stats + HLL swap), 4-class remote maintenance lost-race handling ([metastore-txn.md](design/metastore-txn.md) Section 8.1), and 100%-reused manual `REWRITE`.
- **Mandatory Automated Acceptance Gate** ([cellar.md](design/cellar.md) Section 8.2 Items 6, 7 & 9):
  - Racing in-place `ReplaceFiles` against appends/position deletes/key deletes/overwrites returns `ApplyError::Lost` cleanly without stopping the log; manual `REWRITE` migrates historical files cleanly;
  - TTL never deletes rescued or unselected late rows; `global_dictionary_v1` mixed with local dicts/Mem-tier/DVs matches full decode 100%; stats & `sketch_pending` converge across restarts.

---

### Phase M3 · Vector Engine & Minimal SQL Closure (4 Slices)

#### `M3.1` · `brew-vector` Columnar Engine, `brew-expr` & `DictIdentity` Safety Contract

- **Crates:** `brew-vector`, `brew-expr`.
- **Prerequisites:** `M0.1` (runs in parallel with M1/M2; `brew-vector` strictly zero-depends on `brew-runtime`).
- **Core Deliverables** (see [vector-engine.md](design/vector-engine.md) Sections 2–5 & [query-engine.md](design/query-engine.md) Section 4.4):
  - `brew-vector`: `VECTOR_SIZE = 8192`, `'static + Send + Sync` 3-state `Buffer<T>` (`Owned`/`Shared`/`Pinned` + alignment check + `detach_pin()` + single-charge helpers), 3-state `Validity` + `Live<'l>` + `normalize(len)`, dual lazy `Selection` (64-row mask + `OnceLock<Vec<u32>>`), unified 16B `StringView` (single-arena `u64` offset, `inline_key() -> Option<u128>` with embedded `\0`/BLOB parity, `prefix_be()`/`known_order()`), 11 `#[non_exhaustive]` `Form`s (`Gathered` `fold_over_source = false`), physical `Data` & `for_each_layout!`, plus `DictIdentity` code-space contract;
  - `brew-expr`: shared `ExprArena` + staged `ColumnRef::{Bound,Input}` & `validate_logical`/`validate_physical`, `ExpressionExecutor`/`ExpressionState` + `last_use` early release, multi-predicate mask fusion (`MASK_FLOOR = 64`), Tier-1 interval-proven `Fused` arithmetic (`BLOCK = 256`), compressed kernels (`BitPacked`/`Dictionary`/`Rle`/`Fsst`/`Constant`), and 2-layer `Fallback` slow-path telemetry.
- **Mandatory Automated Acceptance Gate** ([vector-engine.md](design/vector-engine.md) Section 8 Items 1–6):
  - Full 11 `Form` × 4 `Selection` × 3 `Validity` matrix matches forced `Flat` 100% row-for-row;
  - Unaligned `Buffer::Pinned` rejected & `detach_pin()` zeroes pins; `Selection.indices` stays unallocated on `COUNT(*)`; `StringView` embedded-`\0`/BLOB parity 100%; `Fused` overflow fallback matches non-fused errors/NULLs 100%; fast paths record strictly `0` in both `Fallback` layers.

#### `M3.2` · SQL Parser, Binder, Logical Plan IR & Unified `system` Catalog Built-ins

- **Crates:** `brew-parser`, `brew-catalog`, `brew-functions`, `brew-planner` (Binder & IR layer).
- **Prerequisites:** `M0.1`, `M3.1` (aligns `brew-catalog` persistence hooks with `M1.4`).
- **Core Deliverables** (see [vector-engine.md](design/vector-engine.md) Section 6, [metastore-txn.md](design/metastore-txn.md) Section 9 & [query-engine.md](design/query-engine.md) Section 2):
  - `brew-parser`: full analytical SQL, DML, DDL, `COPY`, `REWRITE`, and `EXPLAIN` lexer/parser and immutable AST;
  - `brew-catalog`: 6 `CatalogSet` namespace groups, 3-level name & `search_path` resolution, 2-part `x.t` ambiguity rejection, `ResolutionFingerprint` prepared-statement invalidation, reverse dependencies, and `CatalogCommitParticipant`;
  - `brew-functions`: built-in scalar, In-Place compact byte-state `AggregateFunction`, dedicated `WindowFunction`, and generator `TableFunction` kernels registered once via `register_builtins` into `system` Catalog (**zero separate `FunctionRegistry`**);
  - `brew-planner`: Binder (`RelationId` + `ColumnId` binding, deterministic cost-based overload selection, view & CTE expansion, correlated subquery capture) and strongly typed `LogicalPlan` IR.
- **Mandatory Automated Acceptance Gate** ([vector-engine.md](design/vector-engine.md) Section 8 Item 7 & [metastore-txn.md](design/metastore-txn.md) Section 10.2 Item 8):
  - Zero per-group heap allocations across 100k POD aggregate groups; grouped vs. windowed `SUM` 100% identical; registration-order-independent overload resolution;
  - `x.orders` ambiguity deterministically returns `Binding`; drop-recreate mints fresh `UUIDv7` without transferring dependencies; `search_path`/temp-table shadowing invalidates prepared plans 100%.

#### `M3.3` · Morsel-Driven Pipeline Scheduling & Deep Cellar Scan Integration

- **Crates:** `brew-planner` (Physical Planner scan/slot remapping), `brew-exec` (scan operators).
- **Prerequisites:** `M2.5` (Gate M2), `M3.2`.
- **Core Deliverables** (see [query-engine.md](design/query-engine.md) Section 4):
  - Implement `PhysicalTableScan`, `PhysicalPkLookupScan`, and `PhysicalMetadataScan` (5-condition `exact == true` iron rule), plus bottom-up physical slot remapping and `validate_physical()` (blocking self-join column swaps);
  - Integrate Cellar confirmed views: session `S` (`S = 0` forced on write reads)/`G = 10 s`/`T = 1 h`, `commit` pin registration, explicit `ErrorKind::QueryExpired` past `T`, and `DataFileMissing`/`DataFileUnreadable`/`Corruption` on missing/corrupt objects (I4, I7);
  - Implement unified 3-source scans (`.vortex` + external/inline DVs + writer Mem-tier/inline small writes), Vortex Row Group/Part pruning & 2-layer late materialization, PK LSM-SST batch lookups, and optional `3-gram` skipping.
- **Mandatory Automated Acceptance Gate** ([query-engine.md](design/query-engine.md) Section 8.3 Item 5 read path):
  - Mixed `.vortex` + external/inline DV + Mem-tier + Head Log inline scan matches `PhysicalPkLookupScan` 100%;
  - Fault-injected Head timeout `G`, expired clock past `T`, and missing data/DV/SST objects fail explicitly with zero silent partial results; unapplied DV/Mem-tier strictly disables metadata short-circuit.

#### `M3.4` · Core Physical Operators & `brew-engine` Minimal End-to-End SQL Closure (Walking Skeleton)

- **Crates:** `brew-exec`, `brew-engine`.
- **Prerequisites:** `M3.3`.
- **Core Deliverables** (see [architecture.md](arch/architecture.md) Sections 1–3 & [query-engine.md](design/query-engine.md) Sections 4–6):
  - Implement core physical operators in `brew-exec` (`Filter`, `Projection`, `Limit`, `Values`, `UnionAll`, basic in-memory `HashJoin`/`HashAgg`/`Sort`, and basic single-table `INSERT`/`UPDATE`/`DELETE` write operators);
  - Assemble minimal standalone `Engine`, `DatabaseManager` (on-demand attach/reuse + reserved `system` placeholder), and `Session` (autocommit + explicit `BEGIN`/`COMMIT`/`ROLLBACK`) in `brew-engine`;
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
  - Complete SQL DML in `brew-exec` (`INSERT ... ON CONFLICT DO NOTHING/UPDATE`, predicated `UPDATE`/`DELETE`, cross-table 2PC DML, Cellar-reusing `REWRITE TABLE`) with Read/Write Footprint capture (including absent probed keys and before/after predicate images), `dml_conflict_max_retries = 3` bounded auto-retry, and I12 serializability;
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
  - Implement deterministic 8-step Fail-Closed `Engine::start` (`probe_conditional_writes`, `catalog/` fail-closed, startup 2PC convergence, on-demand attach, atomic `/readyz` flip) and 6-step graceful shutdown (immediate traffic shed, 30 s drain grace, abortable cancel, awaiting `Committing` resolution without ever falsely reporting rollback, polite lease handoff & 10 s multipart self-abort, zero-residue assertion);
  - Implement `SessionRegistry`, 3-tier prepared-statement cache/invalidation, basic admission caps (zero Engine sessions/budget for unauthenticated sockets), 5-trigger end-to-end `< 100 ms` cancellation propagation, and terminal-decoupled `CancelRegistry`;
  - Implement 4-layer config precedence & 3-tier scopes (`startup_frozen` / `dynamic_system` via `ALTER SYSTEM` into `catalog/` Head Log / `session` via `SET`) and the `brewdb` server binary.
- **Mandatory Automated Acceptance Gate** ([server.md](design/server.md) Section 8 Item 4):
  - Broken conditional-write backend & corrupt `catalog/` fail startup closed; single-table corruption isolates only that table;
  - `SIGTERM` during concurrent long reads, uncommitted writes, and active `Committing` 2PC flips `/readyz` to `503` immediately, completes committing txns before polite lease release, and leaves `0` `MemoryReservation`s and `0` Spill temp files;
  - Injected `CommitOutcomeUnknown` returns `txn_id` with `retryable = false` and converges under `READ_BACK_WAIT`; end-to-end cancel release `< 100 ms`.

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
  - Support dual-track grants (direct User grants + Role grants & multi-level Role inheritance + `SET ROLE`), `catalog/` Head CAS DAG cycle prevention (sync and concurrent cycles return `ConstraintViolation`), 6-level object hierarchy (`System` → `Database` → `Schema` → `Table` → `Column` / `Function`), and all admin/diagnostic privileges (`REWRITE`, `DIAGNOSE_READ`, `CANCEL_ANY`, `MANAGE_AUTH`, `MANAGE_CONFIG`);
  - Implement `catalog_commit`-versioned `Arc<AuthzCatalogSnapshot>` immediate revocation (next statement across all sessions) and smooth `two_tier -> rbac_b` cutover (`brew_admin` & default team role).
- **Mandatory Automated Acceptance Gate** ([server.md](design/server.md) Section 8 Item 3 RBAC matrix):
  - Direct User + 4-level Role inheritance effective-grant unions match spec; self/indirect/concurrent cyclic `GRANT ROLE` 100% rejected; `catalog/` persistence survives restart; `REVOKE` takes immediate effect on the next statement across sessions; full security audit coverage verified.

## 5. M0 Kickoff Checklist and Risk Controls

### 5.1 PR-Ready Work Breakdown for M0

| Slice | PR Work Item | Scope & Target Artifacts | Design Reference |
| --- | --- | --- | --- |
| `M0.1` | `PR-0.1a` Workspace & Dependency Graph Gates | Root `Cargo.toml`, `deny.toml`, 21 member skeletons (`crates/*` + `bins/*`), `xtask` dependency-graph & feature assertion command | [workspace.md](design/workspace.md) Sections 2, 5, 6 |
| `M0.1` | `PR-0.1b` `brew-common` Foundational Contracts | All 15 typed IDs (incl. `CommitNumber`/`SequenceNumber`/`BlockId`), `LogicalType`, `BrewError`/`ErrorKind`, `RawBufferPin`, `ReadView`/`FileFormat` | [workspace.md](design/workspace.md) Section 4 |
| `M0.2` | `PR-0.2a` `WorkerPool` & `MemoryManager` | Sync OS worker pool, 3-tier priorities & Chase-Lev deques, 25% bg quota/yield; 3-tier budgets, `ThreadLocalSlab`, `transfer_to`, 4 watermarks + 8% `ReservedHeadroom` | [runtime.md](design/runtime.md) Sections 2, 4 |
| `M0.2` | `PR-0.2b` `BufferManager`, `FileSystem` & `IoManager` | Sharded S3-FIFO, `CachedBlockPin`, per-query deduplicated pin cap; `IoUringBackend` (`O_DIRECT` + 4 KiB pool + tail truncation + `tmpfs` fallback), `PosixPoolBackend`, dual admission | [runtime.md](design/runtime.md) Sections 5, 6 |
| `M0.2` | `PR-0.2c` `brew-pipeline` Execution Skeleton | `Source`/`Operator`/`Sink`, `PipelineSchedule`/`Event`, 7-state `TaskState` lost-wakeup-free state machine, `CancelToken`, `inflight_io` barrier & 100k race stress test | [runtime.md](design/runtime.md) Sections 3, 8 |
| `M0.3` | `PR-0.3a` Conditional-Write Abstraction & 3 Backends | `brew-metastore` store traits, `probe_conditional_writes`, S3-compatible / durable `file://` (staged + `sync_all` + `link`/rename + dir sync + timestamp floor) / `mem://` | [metastore-txn.md](design/metastore-txn.md) Sections 2.1–2.2 |
| `M0.3` | `PR-0.3b` C1–C9 Positive/Negative & `SIGKILL` Suite | Fault-injecting proxy wrappers (drop condition / reissue ETag / drop sync / delay), Store Contract **C1–C9** suite, and `file://` random `SIGKILL` recovery stress suite | [metastore-txn.md](design/metastore-txn.md) Sections 2.3 & 10.2 |

### 5.2 Mandatory M0 CI Gate Commands

The following commands enter CI starting at `M0.1` and accumulate through `M0.2` and `M0.3`; any failure blocks merge immediately:

```sh
# 1. Full workspace compilation & zero-warning gate (mandatory from M0.1)
RUSTFLAGS="-D warnings" cargo check --workspace --all-targets
cargo clippy --workspace --all-targets -- -D warnings

# 2. Architectural dependency guardrails & feature isolation (mandatory from M0.1)
cargo xtask check-deps                                        # Validates 5-layer DAG & all 8 rules via cargo metadata
cargo deny check bans                                         # Blocks external metadata DBs & heavy format leaks
cargo tree -p brew-cellar --edges normal                      # Asserts zero SQL / brew-catalog / brew-formats / parquet / csv
cargo tree -p brew-metastore --edges normal                   # Asserts zero brew-cellar / SQL / external metadata DB
cargo tree -p brewtap --edges normal,features                 # Asserts brew-tap/client enabled & zero brew-engine / brew-server / brew-runtime
cargo tree -p brew-server --edges normal,features             # Asserts brew-tap/client is NEVER enabled
cargo tree -p brew-vector --edges normal                      # Asserts zero brew-runtime / arrow / parquet / networking crates

# 3. Runtime & Pipeline concurrency races, memory watermarks & O_DIRECT tests (mandatory from M0.2)
cargo test -p brew-runtime -p brew-pipeline -- --nocapture    # Includes 100k lost-wakeup stress, S3-FIFO, 4 watermarks, O_DIRECT & tmpfs fallback

# 4. Store Contract C1–C9 positive/negative conformance & file:// SIGKILL recovery (mandatory from M0.3)
cargo test -p brew-metastore --test store_contract_c1_c9      # Covers mem://, file://, S3-compatible store & all negative wrappers
cargo test -p brew-metastore --test local_sigkill_recovery    # Random SIGKILL process-crash reopen verification (C9)
```

### 5.3 Core Architectural Risks and Engineering Controls

| Risk Category | Concrete Risk | Control Strategy & Enforcement Redline |
| --- | --- | --- |
| **Critical-Path Inversion** | Investing early in SQL sugar or protocol shells before locking down conditional writes, Head Log concurrency, and Vortex codecs | **Enforce M0–M2 first:** prove C1–C9 and I1–I16 on the SQL-free storage core before upper integration; `M2.1`/`M3.1` parallelize strictly against frozen `brew-common` contracts without hardcoding storage internals |
| **Layer Coupling & Dependency Drift** | Casually pulling `arrow`/`parquet` into `brew-cellar` or `brew-runtime` into `brew-vector`, bloating clients and breaking isolation | Enable `cargo xtask check-deps` and `cargo-deny` on Day 1 (`M0.1`) to block any prohibited edge or feature unification bleed at PR time |
| **Dual-Write Split-Brain & Ghost State** | Bypassing Head CAS via local side-channels or splitting Mem-tier Shadow clear from Checkpoint registration, causing duplicate keys or data loss | Enforce **I1–I16** positive + negative model checks and trace replay; forbid commits spanning local disk and remote object storage; any PR touching `apply` or Head Log must re-run the full model-check suite |
| **Silent Cross-File Dictionary Mismerge** | Treating per-file Vortex `Dict`/`SHARED_DICT` (`is_stable == true`) as globally stable across files during grouping or joins | Freeze `DictIdentity` in `M3.1` and enforce dual-condition checks + heterogeneous dictionary mixed-batch regression tests in `M4.3`; reject any raw-code pass-through bypassing `DictIdentity` |
| **Large-Query OOM & Spill Regression** | Heavy operators holding `RawBufferPin` inside materialized state or bypassing `QueryBudget`/`SpillManager`, triggering OS OOM kills | Require all heavy operators to pass `5%–15%` tight-`QueryBudget` forced-Spill equivalence suites and assert `8% ReservedHeadroom` non-overdraw from `M0.2` onward |
| **Late Performance Discovery** | Deferring TPC-H / ClickBench evaluation until the end, discovering excessive slow-path fallbacks or per-query regressions too late | Wire `tally` codec gates (`M2.1`) and 2-layer `Fallback` slow-path telemetry (`M3.1`) from Day 1; activate continuous `querybrew` TPC-H/ClickBench median & zero-regression tracking as soon as `M4.4` reaches correctness parity |
