# BrewDB MetaStore, Transaction Protocol, OCC, Vat Hot-Tier Coordination, and Catalog Detailed Design

[中文](../../zh/design/metastore-txn.md) · English

> **Scope update (2026-12-28)**  Work on `brew-vat` is on hold. In the first release, native tables use Cellar for reads and writes, and MetaStore publishes transactions atomically. The Vat dependencies, protocols, and test cases below remain for evaluation only. This scope update takes precedence for implementation and acceptance.

This is the fourth subsystem detailed design document for the BrewDB standalone rewrite. It translates the [Product Positioning and Design Goals (L0)](../arch/goal.md), sections 1, 3, 5, and 6 of the [System Architecture (L1)](../arch/architecture.md), [Cargo Workspace, Crate Topology, and Foundational Contracts](workspace.md), and the resource and data-plane contracts in [runtime.md](runtime.md) and [vector-engine.md](vector-engine.md) into an implementation-ready engineering design for `brew-metastore`, `brew-metastore-local`, `brew-txn`, `brew-cellar` (native transaction core), `brew-vat` (hot-tier commit coordination), and `brew-catalog`. It covers the control-plane / pure Open Format / real-time hot-tier three-tier decoupling, the narrow `MetaStore` contract and Keyspace specification, the in-house local Commit WAL / BTree / Checkpoint / Group Commit engine, the cross-database transaction protocol and dual-layer state machine, Cellar's native multi-table OCC ordering, split-brain-free Vat crash recovery, Catalog namespaces and atomic DDL publication, configurable parameters, and the module-level fault-injection acceptance checklist.

## 1. Module Boundaries and Three-Tier Decoupling Overview

### 1.1 Responsibilities and Strict Non-Crossing Boundaries of the Four Core Layers

Native databases in BrewDB strictly follow a **three-tier decoupled architecture: Control Plane (`MetaStore`) / Pure Open Table Format (`Cellar`) / Real-Time Hot Write Tier (`Vat`)**, cleanly bounded against the generic transaction protocol (`brew-txn`) and SQL catalog (`brew-catalog`):

| Crate | Layer | Direct Internal Dependencies | Core Responsibility Boundary | Strictly Forbidden Behaviors |
| --- | --- | --- | --- | --- |
| `brew-metastore` | Layer 1 | `brew-common` | Pure control-plane abstract framework: defines the narrow `MetaStore` storage contract trait, `MetaStoreBackend` factory, authoritative vs. derived-cache Keyspace codec, Fail-Closed validation abstractions, and the generic backend conformance test suite | **Zero user row data, zero row-level conflict logic, zero concrete storage engine dependencies, zero `brew-runtime` dependency** |
| `brew-metastore-local` | Layer 1 | `brew-common`, `brew-runtime`, `brew-metastore` | First-release embedded native `MetaStore` implementation: in-house pure-Rust sequential Commit WAL + in-memory concurrent ordered BTree + CRC32C atomic-switch Checkpoint + native Group Commit + process-level exclusive data-directory lock + watermark pruning that preserves cold-table baselines | **May only be assembled and injected by Layer 4 `brew-engine` (and integration tests)**; never stores user row payloads and never understands SQL or row-level OCC semantics |
| `brew-txn` | Layer 1 | `brew-common`, `brew-runtime` | Generic per-database transaction protocol traits (`DatabaseTransactionManager`, `DatabaseTransaction`, `CommitParticipant`), cross-database `TransactionCoordinator` (on-demand database enlistment enforcing the multi-database read / single-durable-write database invariant), and session `TransactionContext` state machine | Must not depend on concrete storage formats (`brew-cellar`/`brew-vat`), concrete `MetaStore` backends, SQL parsing, or Catalog logic |
| `brew-cellar` (native multi-table txn core) | Layer 2 | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-metastore`, `brew-txn`, `brew-vortex` | 100% pure Cellar Open Format + native per-database multi-table ACID `TransactionManager` (SI/OCC snapshots, Fail-Fast and final pre-commit logical row-level and unique-key conflict validation, atomic multi-table commits with `MetaStore` as sole authoritative commit record, safe watermark advancement, Fail-Closed recovery, and `CommitParticipant` hooks) | **Zero MemTable, zero private data WAL, zero SQL/Catalog dependencies, zero `brew-vat` dependency, zero `brew-metastore-local` dependency** |
| `brew-vat` (hot-tier coordination) | Layer 2 | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-metastore`, `brew-txn`, `brew-cellar` | Per-database real-time hot write tier (fermentation vat): manages sequential Hot Logs + in-memory visible MemTables absorbing high-frequency small transactions and hot-key Upserts in place, embeds exact per-transaction `(txn_id, vat_lsn_refs)` frame references into the same per-database `MetaStore` atomic commit via `CommitParticipant`, exposes a unified `MemTable ∪ Cellar TableSnapshot` view upward, and batch-flushes in the background into large `.vortex` files in `brew-cellar` before truncating old Hot Logs past the safe watermark | Never decides commits independently (strictly subordinate to `MetaStore`'s authoritative committed set and watermarks); must never depend on `brew-metastore-local` or SQL/Catalog layers |
| `brew-catalog` (SQL catalog coordination) | Layer 2 | `brew-common`, `brew-metastore`, `brew-txn`, `brew-cellar` | SQL namespaces (`CatalogSet`), three-level namespace and session search-path resolution, stable `UUIDv7` identities and object dependencies, prepared-statement binding and path-shadowing invalidation checks; joins SQL DDL catalog mutations into `brew-cellar`'s single `MetaStore` atomic commit via `CommitParticipant` | Must never commit independently bypassing `brew-cellar` or depend on `brew-metastore-local`; owns no physical data files |

This factoring establishes a symmetric commit-coordination model: **`brew-cellar` executes per-database multi-table OCC transactions standalone without SQL**, while **`brew-vat`** (committing exact per-transaction Hot Log frame references `(txn_id, vat_lsn_refs)`) and **`brew-catalog`** (committing SQL DDL and catalog metadata changes) symmetrically implement `brew-txn::CommitParticipant` so all three live or die inside one `MetaStore::atomic_commit_batch`.

### 1.2 Three-Tier Decoupling and Interaction Architecture Diagram

The diagram below depicts control flow (thin lines) and data/durability flow (thick lines) across session transaction coordination, the SQL Catalog, the `brew-vat` hot tier, pure Open Format storage `brew-cellar`, and the `brew-metastore` / `brew-metastore-local` control plane:

```text
+------------------------------------------------------------------------------+
| brew-engine (Layer 4 · solely assembles brew-metastore-local -> Arc<dyn MetaStore>)
|   Session ──> TransactionContext (Idle / InTransaction / Failed)             |
|                 |                                                            |
|                 v                                                            |
|               TransactionCoordinator (brew-txn · on-demand enlist · 1 write db)
+--------+-----------------------------------+---------------------------------+
         | pin ReadView & coordinate commit  | query/DDL binding & unified R/W
         v                                   v
+-----------------------------------+   +--------------------------------------+
| brew-catalog (Layer 2)            |   | brew-vat (Layer 2 · real-time hot)   |
| - CatalogSet / search_path / deps |   | - small txns (<4 MiB) & hot Upserts  |
| - Prepared path-shadow validation |   | - per-db Hot Log + visible MemTable  |
| - impl CommitParticipant (DDL)    |   | - unified: MemTable ∪ CellarSnapshot |
+-----------------+-----------------+   | - CommitParticipant (vat_lsn_refs)   |
                  | register            | - bg Flush (64 MiB / 2s) ===> Cellar
                  v                     +------------------+-------------------+
+----------------------------------------------------------+-------------------+
| brew-cellar (Layer 2 · pure Open Format + native OCC, zero MemTable/data WAL)|
| - CellarDbTxnManager: active_snapshots / active_intents / committed_history  |
| - ConflictKey: PK/UK or compaction-immune RowId=(OriginFileSeq, OriginRowIdx)|
| - ultra-short I/O-free ordering critical section -> unlock -> MetaStore batch|
| - bulk (>=4 MiB) direct writes to .vortex / DV / PK SST / AMT Manifest       |
+--------------------------------------+---------------------------------------+
                                       | depends strictly on Arc<dyn MetaStore>
                                       v
+------------------------------------------------------------------------------+
| brew-metastore (Layer 1 · pure framework, brew-common only, zero user rows)  |
|   MetaStore Trait | Keyspace codec (0x01 Auth / 0x02 Cache) | Conformance    |
+--------------------------------------+---------------------------------------+
                                       ^ runtime impl (future peer Raft/FDB/PG)
+--------------------------------------+---------------------------------------+
| brew-metastore-local (Layer 1 · embedded local impl via brew-runtime IoMgr)  |
|   LOCK(flock) | in-mem ordered BTree | sequential Commit WAL(CRC32C) | GCmt  |
|   CURRENT + checkpoint.<seq>.meta atomic switch | watermark baseline pruning |
+------------------------------------------------------------------------------+
```

## 2. `brew-metastore` Abstract Framework and Keyspace Specification

### 2.1 Core Trait Contract and Generic Backend Conformance Test Suite

`brew-metastore` depends solely on `brew-common` and defines the minimal narrow storage contract `MetaStore` and backend factory `MetaStoreBackend` sufficient to express strong control-plane consistency:

```rust
use std::ops::RangeBounds;
use std::path::Path;
use std::sync::Arc;
use brew_common::{BrewError, DatabaseId};

/// Conditional write guard evaluated atomically before a batch; any mismatch rejects atomically with zero writes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VersionGuard {
    /// Key must not currently exist (new database, new object, duplicate commit version guard).
    MustNotExist { key: Vec<u8> },
    /// Key must currently exist with monotonic entry_version exactly equal to expected_version.
    ExactVersion { key: Vec<u8>, expected_version: u64 },
    /// Key value bytes must match expected_value exactly (CAS advancement of head pointers).
    ExactValue { key: Vec<u8>, expected_value: Vec<u8> },
}

/// Control-plane atomic batch operation (payload strictly tiny metadata pointers, never user rows).
#[derive(Debug, Clone)]
pub enum MetaOp {
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
}

#[derive(Debug, Clone)]
pub struct MetaEntry {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub entry_version: u64,
}

#[derive(Debug, Clone)]
pub struct CommitBatchRequest {
    /// Optional owning database (for per-db metrics and fault isolation; None for Engine registry).
    pub database_id: Option<DatabaseId>,
    pub guards: Vec<VersionGuard>,
    pub ops: Vec<MetaOp>,
    /// Whether durable sync is required (always true for authoritative domain; optional for cache).
    pub durable: bool,
}

#[derive(Debug, Clone)]
pub struct CommitBatchOutcome {
    /// Backend-assigned globally monotonic log sequence number (for checkpoints and telemetry).
    pub metastore_lsn: u64,
    /// New entry version stamped onto keys mutated by this batch.
    pub applied_version: u64,
}

/// Process-level exclusive data-directory lock handle; releasing on Drop unlocks the OS lock.
pub trait ExclusiveDirLock: Send + Sync {
    fn lock_path(&self) -> &Path;
}

/// Narrow pure control-plane MetaStore contract (implemented by local and future Raft/FDB/PG/REST).
pub trait MetaStore: Send + Sync {
    /// Exact point lookup.
    fn get(&self, key: &[u8]) -> Result<Option<MetaEntry>, BrewError>;

    /// Lexicographically ordered prefix scan.
    fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<MetaEntry>, BrewError>;

    /// Lexicographically ordered half-open range scan [start, end) with optional limit.
    fn scan_range(
        &self,
        start_inclusive: &[u8],
        end_exclusive: &[u8],
        limit: Option<usize>,
    ) -> Result<Vec<MetaEntry>, BrewError>;

    /// Atomic batched conditional write: applies all ops and syncs if durable when every guard holds;
    /// any guard failure returns ErrorKind::WriteConflict with zero partial persistence;
    /// indeterminate persistence failures return ErrorKind::CommitOutcomeUnknown.
    fn atomic_commit_batch(
        &self,
        request: CommitBatchRequest,
    ) -> Result<CommitBatchOutcome, BrewError>;

    /// Explicitly sync pending durable writes to stable storage.
    fn sync(&self) -> Result<(), BrewError>;

    /// Create a recoverable durable Checkpoint and return its covered max metastore_lsn.
    fn checkpoint(&self) -> Result<u64, BrewError>;

    /// Acquire or validate the process-level exclusive lock on data_dir.
    fn acquire_exclusive_lock(&self, data_dir: &Path) -> Result<Box<dyn ExclusiveDirLock>, BrewError>;
}

/// Backend assembly factory trait invoked by brew-engine at startup from configuration.
pub trait MetaStoreBackend: Send + Sync {
    fn backend_kind(&self) -> &'static str;
    fn open(&self, data_dir: &Path, config: &MetaStoreOpenConfig) -> Result<Arc<dyn MetaStore>, BrewError>;
}
```

**Generic Backend Conformance Test Suite (`brew_metastore::conformance`):** `brew-metastore` ships an implementation-agnostic conformance runner `run_metastore_conformance_suite<B: MetaStoreBackend>(factory: B)`. Every `MetaStore` backend (first-release `brew-metastore-local` and all future distributed backends) must pass all 5 mandatory contract invariants:

1. **Batch atomicity:** A multi-key batch mixing `Put` and `Delete` is either completely visible or completely absent on error/rejection, and preserves exact atomic boundaries across restart recovery;
2. **Failed conditional CAS writes zero state:** When concurrent threads race on the same `ExactVersion`, `MustNotExist`, or `ExactValue` guard, at most one succeeds while losers receive `ErrorKind::WriteConflict` with zero side effects persisted;
3. **Strict lexicographic prefix and range ordering:** Prefix and range scans over big-endian `CommitVersion` and `DatabaseId` keys return keys strictly ordered by raw bytes without ever leaking across database prefixes;
4. **Corrupted-frame Fail-Closed:** Tampering with authoritative records or checksums and reopening must deterministically return `ErrorKind::Corruption`, never silently skipping or exposing truncated state;
5. **Exclusive-lock mutual exclusion:** A second writable open against the same data directory is rejected immediately, and succeeds only after the first holder releases its lock.

### 2.2 Control-Plane Keyspace Encoding Specification (Zero User Data)

Every control-plane key uses a **fixed-width binary prefix plus Big-Endian `u64` integers**, ensuring raw byte-lexicographic scans naturally isolate by `DatabaseId` and sort monotonically by `CommitVersion`. Each commit record holds only tens to hundreds of bytes of control-plane pointers and **must never store user row payloads, data blocks, or large blobs**:

| Domain | Prefix | Full Binary Key Layout | Value Payload | Corruption & Recovery Semantics |
| --- | --- | --- | --- | --- |
| Authoritative | `0x01` | `0x01 / "reg/db/" / <db_id:16B>` | `DbRegistryRecord` (database name, storage root location, status `Active`/`Corrupted`/`Detached`, created timestamp) | **Fail-Closed:** Engine registry corruption prevents startup |
| Authoritative | `0x01` | `0x01 / "reg/user/" / <user_id:16B>` | `UserAuthRecord` (username, role `User`/`Admin`, SCRAM-SHA-256 salt & verifier, status) | **Fail-Closed:** Credential corruption prevents startup |
| Authoritative | `0x01` | `0x01 / "reg/token/" / <token_hash:32B>` | `ApiTokenRecord` (owning `UserId`, SHA-256 hash, expiry & revocation state) | **Fail-Closed:** Authoritative token corruption prevents startup |
| Authoritative | `0x01` | `0x01 / "db/" / <db_id:16B> / "/head"` | `DbHeadRecord` (authoritative `head_commit_ver: u64 BE`, `vat_flushed_commit_ver: u64 BE`, `vat_flushed_lsn: u64 BE`, `safe_watermark: u64 BE`) | **Fail-Closed:** Corrupt database head blocks opening only that database, isolating healthy ones |
| Authoritative | `0x01` | `0x01 / "db/" / <db_id:16B> / "/commit/" / <commit_ver:u64 BE>` | `DbCommitRecord` (`txn_id`, mutated Catalog object metadata, affected Cellar table metadata pointers `TableMetaRef`, and optional exact Hot Log frame references `vat_lsn_refs: Option<VatCommitRefs>` recording the committed frame LSN list/ranges for this transaction—never merely a single scalar max LSN; tens to hundreds of bytes total, **zero user row payloads**) | **Fail-Closed:** Corrupt commit chain or invalid reference blocks reopening that database without affecting healthy databases |
| Authoritative | `0x01` | `0x01 / "db/" / <db_id:16B> / "/baseline/" / <object_id:16B>` | `ObjectBaselineRecord` (`object_kind: Table/Schema/Index/Dep`, `effective_ver: u64`, latest active Cellar table metadata or Catalog definition reference, tombstone flag) | **Fail-Closed:** Authoritative baseline preserving unchanged cold tables and catalog objects behind the watermark |
| Derived Cache | `0x02` | `0x02 / "cache/db/" / <db_id:16B> / "/table_def/" / <table_id:16B> / "/" / <schema_ver:u64 BE>` | Serialized versioned `TableDefinition` acceleration cache | **Droppable & losslessly rebuildable:** Dropped safely on corruption/miss and rebuilt from committed Cellar metadata |
| Derived Cache | `0x02` | `0x02 / "cache/db/" / <db_id:16B> / "/table_stats/" / <table_id:16B>` | Coarse table/partition statistics cache (row count, file count, mergeable NDV sketch summary) | **Droppable & losslessly rebuildable:** Cost estimation only; never replaces read-view pruning evidence |

**Deterministic entry resolution for `(db_id, read_ver)`:**
To resolve `object_id` at snapshot `read_ver`, the lookup inspects at most two in-memory ordered regions: (1) scan `commit/<safe_watermark + 1> ..= commit/<read_ver>` in reverse to find the latest commit touching `object_id`; (2) if untouched in that window, fall back directly to `baseline/<object_id>`. Resolution completes in pure-memory microseconds regardless of total table count or lifetime commit count.

### 2.3 Safe Watermark Pruning and Cold-Table Baseline Preservation Algorithm

Pruning old `commit/<ver>` entries purely by age would lose pointers to cold tables or schemas unchanged for weeks. BrewDB prevents cold-object loss via **baseline folding + atomic conditional replacement**:

1. **Compute the safe reclamation watermark (with Vat unflushed commit-record pinning):** `brew-cellar`'s `CellarDbTxnManager` derives `new_safe_watermark = min(min_active_read_ver, head_commit_ver, vat_flushed_commit_ver)` across `active_snapshots`, in-flight maintenance tasks, recovery points, and `brew-vat`'s durable flush boundary (strictly monotonic, `new_safe_watermark > old_safe_watermark`). **Critical pinning invariant:** Any `commit/<ver>` record whose referenced `vat_lsn_refs` have not yet been durably flushed to `brew-cellar` (with `vat_flushed_commit_ver` and `vat_flushed_lsn` advanced past them) strictly exceeds `new_safe_watermark` and **must never be pruned prematurely by MetaStore watermark cleanup**, guaranteeing crash recovery always retains the complete authoritative `(txn_id, vat_lsn_refs)` set.
2. **Fold baselines in memory:**
   - Scan `0x01 / db/<db_id>/commit/<old_safe_watermark + 1> ..= <new_safe_watermark>`;
   - Fold the final effective state per stable `object_id: u128` across the window:
     - If the latest state is live (created or updated), emit `Put(baseline/<object_id>, latest_ref)`;
     - If the latest state is dropped (`DROP TABLE`/`DROP SCHEMA` at `<= new_safe_watermark`), emit `Delete(baseline/<object_id>)` and enqueue its obsolete table metadata/files for Cellar GC;
     - **Cold tables absent from the window keep their existing `baseline/<object_id>` untouched**, ensuring they can never be pruned accidentally.
3. **Single atomic advance and history prune:**
   - Build one `CommitBatchRequest`:
     - Guard `VersionGuard::ExactValue { key: head_key, expected_value: old_head_bytes }` (preventing concurrent prune races);
     - Apply all folded `baseline/<object_id>` mutations;
     - Advance `head.safe_watermark = new_safe_watermark`;
     - Delete `commit/<ver>` for `old_safe_watermark < ver <= new_safe_watermark`.
   - Persist atomically via `MetaStore::atomic_commit_batch`.
4. **Strict one-way reclamation order (logical before physical):**
   - **Only after the MetaStore pruning batch is durable** have logical entries retired from new snapshots and pre-watermark history;
   - Cellar GC may then physically delete obsolete `.vortex`, DV, SST, and Manifest files no longer referenced by any protected snapshot, valid layout, baseline entry, or recovery point—ruling out dangling references.

## 3. `brew-metastore-local` First-Release Embedded Local Implementation

To avoid heavy C/C++ external dependencies (RocksDB/LMDB/SQLite) with opaque memory accounting, build complexity, and cross-platform friction, the first-release standalone backend is built in-house in pure Rust inside `brew-metastore-local`, fully reusing [runtime.md](runtime.md)'s `MemoryManager`, `FileSystem`, and `IoManager`.

### 3.1 Physical File Layout and Process-Level Exclusive Lock

An Engine's MetaStore control-plane directory (default `<data_dir>/metastore/`) contains exactly 4 minimal managed file types:

```text
<data_dir>/metastore/
├── LOCK                     # Process-level exclusive lock (Linux/macOS flock(LOCK_EX | LOCK_NB))
├── CURRENT                  # Atomic pointer file (active checkpoint.<seq>.meta + min required WAL seq + CRC32C)
├── checkpoint.00000042.meta # Full ordered authoritative-domain snapshot (header/footer magic + global CRC32C)
└── wal.00000043.log         # Sequential append-only Commit WAL segment (rolls at metastore_wal_segment_bytes)
```

**Process-level exclusive lock rules:**
- On open, `LOCK` is opened with `O_CREAT | O_RDWR` and immediately locked non-blockingly via `flock(fd, LOCK_EX | LOCK_NB)` (`LockFileEx` exclusive lock on Windows), writing the current PID and startup timestamp for diagnostics;
- If another writable Engine process holds the lock, open fails immediately with `ErrorKind::ResourceExhausted` (with a clear exclusive-lock diagnostic)—**never waiting, overwriting, or corrupting existing metadata**;
- The lock FD stays held by `ExclusiveDirLock` for the entire lifetime of `MetaStore` and is released only after graceful shutdown finishes all commit syncs (or automatically reclaimed by the OS on crash).

### 3.2 In-Memory Concurrent Ordered Index + Sequential Commit WAL

Because the control plane holds zero user row payloads, the entire authoritative domain stays within a few to tens of MiB even with thousands of tables and tens of thousands of active-window commits:

- **Read path (full authoritative domain resident in managed memory):**
  - Maintained in an ordered concurrent index (`RwLock<BTreeMap<Vec<u8>, VersionedValue>>`, optionally sharded or versioned) accounted accurately under `MemoryManager` (`PoolBudget::MetaStore`); the derived cache domain is tracked separately and may be dropped immediately under `75% SoftLimit` memory pressure;
  - Prefix lookups, `scan_prefix`/`scan_range`, and `(db_id, read_ver)` table resolution run in pure-memory microseconds, completely eliminating directory-enumeration FS catalog `stat`/`readdir` bottlenecks.
- **Write path (sequential Commit WAL frame binary layout):**
  - Each commit batch that passes in-memory `VersionGuard` validation is serialized into a self-delimited WAL frame and appended sequentially to `wal.<seq>.log` via `brew-runtime::IoManager`'s reserved commit I/O slots (`io_reserved_commit_ratio = 15%`):

```text
+-----------------------------------------------------------------------------+
| Commit WAL Frame Binary Layout (Little-Endian; CRC32C covers header+payload)|
+-----------+------------+---------+-----------+---------+------------+-------+
| magic(4B) | fmt_ver(2B)| flags(2B)| frame_len | lsn(8B) | payload    |crc32c |
| "BMWL"    | 0x0001     | bitmask | (4B)      | mono seq| (N bytes)  | (4B)  |
+-----------+------------+---------+-----------+---------+------------+-------+
  payload = [db_id_opt(1B + 0/16B) | op_count(4B) | (op_tag(1B), klen(4B), k, vlen(4B), v)*]
```

  - When a WAL segment reaches `metastore_wal_segment_bytes` (default `64 MiB`), it rolls cleanly at a group-commit boundary to `wal.<seq + 1>.log`, keeping segment sizes bounded for prompt reclamation after Checkpoint.

### 3.3 Native Group Commit State Machine

`brew-metastore-local` implements a zero-artificial-wait Leader-Follower Group Commit state machine that delivers immediate sync latency when idle and amortizes `fdatasync` into a single sequential write + single `fdatasync` under load:

```text
  Committing thread arrives
       |
       v
  [1. Brief memory mutex] validate VersionGuards + encode WAL frame + assign monotonic lsn + enqueue
       |
       +--- No sync in flight (flushing == false) --> become Leader, unlock, sync IMMEDIATELY (0 wait)
       |
       +--- Sync in flight (flushing == true) ------> become Follower, wait on condvar notification
                                                       |
  Leader finishes sequential write + fdatasync         | (if new batches accumulated meanwhile,
       |                                               |  wake next Leader to coalesce all ready frames)
       +--- Success: apply group batches to in-memory BTree and notify all waiters of success
       |
       +--- Ambiguous write/fdatasync I/O error:
            mark affected db OutcomeUnknown, return ErrorKind::CommitOutcomeUnknown, retain recovery files
```

Three core engineering invariants:
1. **Zero idle batching delay:** When `flushing == false`, a single arriving commit becomes Leader immediately and executes `write + fdatasync` without sleeping to wait for peers;
2. **Zero cross-database validation coupling:** Coalescing shares only disk `write` and `fdatasync`; each database's `VersionGuard` checks and the single-durable-write-database invariant stay strictly independent, and conflicting conditional writes targeting the same key within a group are serialized against staged state in step 1 so two conflicting writes can never enter the same synced group;
3. **Strict `CommitOutcomeUnknown` protection:** If `write` or `fdatasync` returns a hardware or filesystem I/O error whose durability cannot be determined, the backend never silently rolls back or retries; it immediately marks the owning database `OutcomeUnknown` to freeze further writes and new transactions, returns `ErrorKind::CommitOutcomeUnknown`, and preserves all WAL and Checkpoint files for recovery inspection.

### 3.4 Safe Checkpoint and Fail-Closed Crash Recovery

**Safe atomic-switch Checkpoint protocol** (triggered in the background once cumulative WAL bytes since the last Checkpoint exceed `metastore_checkpoint_interval_bytes` (default `256 MiB`) or via explicit `checkpoint()`):

1. Take a logically consistent snapshot of the authoritative BTree under a brief read lock at exact cutpoint `checkpoint_lsn` (all checkpoint buffers charged to `MemoryManager::MetaStore`);
2. Write `checkpoint.<new_seq>.tmp` sequentially (`magic "BMCP"` + `fmt_ver` + `checkpoint_lsn` + ordered KV entries + global trailing `crc32c`);
3. Call `fdatasync` on `checkpoint.<new_seq>.tmp`, then atomically `rename` it to `checkpoint.<new_seq>.meta`;
4. Write `CURRENT.tmp` (naming `checkpoint.<new_seq>.meta` and `min_wal_seq`, protected by `crc32c`), call `fdatasync`, then atomically `rename` over `CURRENT`;
5. Call `fsync(dir_fd)` on `<data_dir>/metastore/` to persist directory entries;
6. **Only after step 5 completes and the new Checkpoint is verified readable** may older `wal.<old_seq>.log` segments with `max_lsn <= checkpoint_lsn` and previous `checkpoint.<old_seq>.meta` files be unlinked. A crash at any intermediate step falls back cleanly to the previous `CURRENT`, intact old Checkpoint, and complete old WAL segments with zero data loss.

**Startup Fail-Closed crash recovery procedure:**

1. Acquire exclusive directory lock `LOCK`; read and verify `CURRENT` magic and `crc32c` (fail closed refusing startup if corrupt);
2. Load and verify the full-file `crc32c` of `checkpoint.<seq>.meta`, restoring the authoritative BTree at `checkpoint_lsn`;
3. Replay all `wal.<seg>.log` segments in ascending segment order, skipping frames with `lsn <= checkpoint_lsn` and verifying `magic`, `format_ver`, strict `lsn` continuity, and `crc32c` for every frame:
   - **Torn tail strictly at final EOF:** Only when an incomplete frame occurs at the exact end of the final WAL segment (provably an unacknowledged mid-write crash before `fdatasync` returned) does recovery log a structured warning and truncate the trailing partial bytes back to the last valid frame boundary;
   - **Any unexpected mid-stream corruption (CRC32C mismatch before EOF or LSN gap):** Never skip or truncate subsequent acknowledged commits! Immediately Fail-Closed: if corruption affects the Engine registry (`0x01 / reg/*`) or cannot be scoped to a single database boundary, refuse Engine startup outright; if strictly isolated to one user database's prefix while all other databases validate cleanly, mark only that database `DatabaseStatus::Corrupted` (refusing to open it) while keeping healthy databases and live `system` views available.
4. Validate or clear the `0x02 / cache/*` derived cache domain (any cache corruption is dropped unconditionally and rebuilt losslessly from committed Cellar metadata).

## 4. `brew-txn` Generic Transaction Protocol, Cross-Database Coordination, and Session State Machine

### 4.1 Generic Per-Database Transaction Protocol Traits

`brew-txn` sits in Layer 1 and defines a storage-agnostic transaction protocol shared by native `brew-cellar` databases and future attached databases (such as writable Iceberg REST Catalog databases):

```rust
use std::sync::Arc;
use brew_common::{BrewError, CommitVersion, DatabaseId, ReadView, TxnId};

/// Hook for components joining the same per-database atomic commit (brew-vat and brew-catalog).
pub trait CommitParticipant: Send + Sync {
    /// Stable participant identifier (e.g., "brew-vat", "brew-catalog").
    fn participant_id(&self) -> &'static str;

    /// Pre-commit validation invoked inside the ordering critical section (pure memory, zero disk I/O):
    /// validates object dependencies, table definition versions, or hot-log watermark consistency.
    fn prepare(&self, target_ver: CommitVersion) -> Result<(), BrewError>;

    /// Emits control-plane mutations bundled into the same MetaStore atomic batch as Cellar refs.
    fn build_meta_ops(
        &self,
        target_ver: CommitVersion,
    ) -> Result<Vec<ParticipantMetaOp>, BrewError>;

    /// Invoked after MetaStore persistence succeeds to publish in-memory visibility (Vat MemTable / Catalog).
    fn on_committed(&self, committed_ver: CommitVersion);

    /// Invoked on rollback or failed commit validation to discard staged private state.
    fn on_aborted(&self);
}

/// Per-database handle within a transaction (created on first access by TransactionCoordinator).
pub trait DatabaseTransaction: Send + Sync {
    fn txn_id(&self) -> TxnId;
    fn database_id(&self) -> DatabaseId;
    fn read_view(&self) -> ReadView;
    fn has_persistent_writes(&self) -> bool;

    /// Registers a co-located commit participant (e.g., CatalogParticipant for DDL, VatParticipant for hot writes).
    fn register_participant(&self, participant: Arc<dyn CommitParticipant>) -> Result<(), BrewError>;

    /// Runs per-database prepare, final validation, atomic MetaStore commit, and visibility publication.
    fn prepare_and_commit(&self) -> Result<CommitVersion, BrewError>;

    /// Initiates full rollback and releases snapshots, active write intents, and private state promptly.
    fn abort(&self) -> Result<(), BrewError>;
}

/// Transaction manager abstraction owned by each attached database.
pub trait DatabaseTransactionManager: Send + Sync {
    fn database_id(&self) -> DatabaseId;
    fn begin_txn(&self, txn_id: TxnId) -> Result<Arc<dyn DatabaseTransaction>, BrewError>;
    fn safe_watermark(&self) -> CommitVersion;
    fn health_status(&self) -> DatabaseTxnHealth;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DatabaseTxnHealth {
    Healthy,
    /// CommitOutcomeUnknown occurred; all writes and new transactions on this database are frozen.
    FrozenOutcomeUnknown,
    /// Recovery validation failed (Fail-Closed); database refuses to open.
    Corrupted,
}
```

### 4.2 `TransactionCoordinator` Cross-Database Boundary Enforcement

Each transaction (autocommit statement, explicit `BEGIN` transaction, or single-request structured batch API) owns one `TransactionCoordinator` enforcing the **multi-database read / single-durable-write database** invariant:

```rust
pub struct TransactionCoordinator {
    pub txn_id: TxnId,
    /// On-demand enlisted databases: empty at BEGIN; each database pins its ReadView on first access.
    participants: HashMap<DatabaseId, Arc<dyn DatabaseTransaction>>,
    /// Single durable write-database slot; session-local temp objects never occupy this slot.
    durable_write_db: Option<DatabaseId>,
    /// Underlying transaction lifecycle state.
    state: TxnState,
}
```

Key boundary rules:
1. **On-demand enlistment and per-database snapshots:** `BEGIN` never pre-opens all attached databases. First access to database A calls `db_a.txn_manager.begin_txn(txn_id)` to pin A's `ReadView`, and later access to database B pins B's `ReadView` independently; cross-database queries do not promise a single global timestamp snapshot.
2. **Pre-side-effect single-durable-write enforcement:** Before any persistent DDL/DML produces side effects, the engine invokes `coordinator.enlist_durable_write(target_db_id)`:
   - If `durable_write_db == None`, bind `Some(target_db_id)` and allow;
   - If `durable_write_db == Some(existing)` and `existing == target_db_id`, allow modifying multiple tables across schemas within that database;
   - If a single statement targets two persistent databases, reject immediately;
   - If a subsequent statement in an explicit transaction introduces a second persistent write database (`existing != target_db_id`), reject the statement, block commit, and **immediately initiate full transaction rollback** (including prior changes staged in the first database and session temporary tables).
3. **Temporary-object exemption:** `CREATE TEMP TABLE` and DML on session-local temporary tables commit or roll back with the transaction but **never occupy `durable_write_db`**.

### 4.3 Dual-Layer State Machine: Session `TransactionContext` and Underlying `TxnState`

BrewDB strictly separates **session protocol state (`SessionTxnState`)** from **underlying resource state (`TxnState`)** so a client idling in `Failed` without sending `ROLLBACK` never stalls watermark advancement or leaks row write claims:

```text
[Session Layer: TransactionContext]
  +------+  BEGIN   +---------------+  error/cancel post-accept  +--------+
  | Idle | -------> | InTransaction | -------------------------> | Failed |
  +------+ <------- +---------------+                            +--------+
     ^     COMMIT ok / ROLLBACK /                                     |
     |     confirmed commit conflict rollback                         | accepts ROLLBACK or COMMIT only
     +----------------------------------------------------------------+
           (both wait for underlying Aborted before returning Idle; COMMIT explicitly reports uncommitted)

[Underlying Transaction Layer: TxnState]
  +--------+  begin commit +------------+  MetaStore durable   +-----------+
  | Active | ------------> | Committing | -------------------> | Committed |
  +--------+               +------------+                      +-----------+
     |                         |    \
     | error/cancel/rollback   |     +-- ambiguous sync I/O -> +----------------+
     |                         | validation fail               | OutcomeUnknown | (freeze db)
     v                         v                               +----------------+
  +----------+  tasks & I/O drained +---------+
  | Aborting | -------------------> | Aborted | (immediately releases snapshot, active_intents & buffers)
  +----------+                      +---------+
```

| Layer | State | Allowed Events and Deterministic Behavior |
| --- | --- | --- |
| Session | `Idle` | Ordinary SQL executes in autocommit mode; each structured batch API request executes as one standalone transaction; `BEGIN` starts an explicit transaction and enters `InTransaction`. |
| Session | `InTransaction` | Successful ordinary SQL keeps the transaction open; normal `COMMIT` or `ROLLBACK` returns to `Idle`; a confirmed commit conflict rolls back completely, returns to `Idle`, and reports `ErrorKind::WriteConflict`. Any failure or effective cancellation during parse, bind, optimize, admission, or execution after Engine acceptance transitions immediately to `Failed` (no statement-level rollback in Phase 1). Pre-acceptance protocol framing, auth, or permission errors **do not** transition `InTransaction` to `Failed`. |
| Session | `Failed` | Rejects all ordinary SQL; both `ROLLBACK` and `COMMIT` wait until the underlying transaction confirms `Aborted` before returning to `Idle`, and `COMMIT` must explicitly report that nothing committed (BrewTap returns an uncommitted error with `Idle`/`Aborted`; PG Wire returns a `ROLLBACK` tag). |
| Underlying | `Active` → `Aborting` → `Aborted` | Once rollback triggers, the coordinator blocks commit, cancels associated tasks, waits for in-flight I/O to drain, and **immediately releases `active_snapshots`, `active_intents`, and private buffers** into `Aborted`, without waiting for the client to clear `Failed`. |
| Underlying | `Committing` → `OutcomeUnknown` | Must never report rolled back or replay automatically; retains all recovery materials and freezes writes and new transactions for the affected database (while healthy databases continue serving) until recovery validation succeeds. |

## 5. `brew-cellar` Native Multi-Table OCC Conflict Detection and Commit Ordering (Decoupled from `MetaStore`)

All row-level, unique-key, and table-definition-version conflict checks run natively in memory inside Layer 2 `brew-cellar`, **completely decoupled from `MetaStore`** so the control-plane backend needs no row locks or row-level transaction semantics and remains cleanly pluggable.

### 5.1 Compaction-Immune `ConflictKey` Design

Cellar strictly separates logical conflict identity from physical storage coordinates `(FileSeq, RowIdx)` so background Data Compaction relocations produce **zero user write conflicts**:

```rust
use brew_common::{FileSeq, IndexId, TableId};

/// Logical conflict key strictly independent of post-compaction physical locations.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ConflictKey {
    /// Order-preserving encoded primary key for PK tables.
    PrimaryKey(Box<[u8]>),
    /// Unique-index key combining stable index ID and order-preserving encoded key bytes.
    UniqueKey { index_id: IndexId, encoded_key: Box<[u8]> },
    /// Stable logical row identity for keyless tables: assigned on insert and preserved across
    /// Data Compaction relocations, distinguishing duplicate rows with zero relocation conflicts.
    LogicalRowId { origin_file_seq: FileSeq, origin_row_idx: u32 },
}

/// Conservative write-intent scope used after exceeding the fine-grained escalation threshold.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum CoarseScope {
    Table(TableId),
    Partition { table_id: TableId, partition_hash: u64 },
}
```

### 5.2 Per-Table Sharded In-Memory OCC Structures

Each native database's `CellarDbTxnManager` maintains three managed in-memory structures (sharded by `TableId` to avoid cross-table contention):

```rust
pub struct CellarDbTxnManager {
    db_id: DatabaseId,
    metastore: Arc<dyn MetaStore>,

    /// 1. Active snapshots: tracks open read_ver -> refcount to monotonically advance
    ///    min_active_read_ver safe watermark.
    active_snapshots: RwLock<BTreeMap<CommitVersion, usize>>,

    /// 2. Per-table sharded active write intents and bounded committed write-set history.
    table_occ: DashMap<TableId, Arc<TableOccShard>>,

    /// 3. Ultra-short I/O-free commit ordering lock (NEVER perform disk I/O or fsync while held).
    commit_order_lock: Mutex<CommitOrderState>,
}

pub struct TableOccShard {
    /// Logical conflict keys claimed by active transactions -> owner TxnId (for Fail-Fast checks).
    active_intents: RwLock<HashMap<ConflictKey, TxnId>>,
    /// Conservative partition/table intents registered when occ_coarse_escalation_threshold is exceeded.
    coarse_writers: RwLock<HashMap<CoarseScope, TxnId>>,
    /// Bounded ring/deque window retaining write-set summaries and DDL schema_version bumps strictly
    /// for (min_active_read_ver .. current_seq_ver], including in-flight Committing placeholders.
    committed_history: RwLock<VecDeque<CommittedTableDelta>>,
}

pub struct CommittedTableDelta {
    pub commit_ver: CommitVersion,
    pub txn_id: TxnId,
    pub status: DeltaCommitStatus, // Committing | Committed | Aborted
    pub ddl_bumped_schema_ver: Option<u64>,
    pub write_summary: WriteSetSummary, // FineKeys(HashSet<ConflictKey>) | Coarse(CoarseScope)
}
```

Whenever the minimum `read_ver` in `active_snapshots` advances, every `TableOccShard::committed_history` immediately pops and frees all leading entries with `commit_ver <= min_active_read_ver`, bounding OCC memory strictly to the active snapshot window.

### 5.3 Complete Four-Step Detection and Commit-Ordering Protocol

#### Step 1: Execution-Time Fail-Fast Conflict Detection

| Write Operation | Conflict Detection and Claiming Rule |
| --- | --- |
| Pure keyless `INSERT` append | Zero row-level conflict claims (blocked only by overlapping `coarse_writers` or DDL conflict). |
| PK / Unique-Key `INSERT` or `UPSERT` | (1) Probe `read_view` snapshot + transaction-private write buffer first: an ordinary `INSERT` hitting a visible duplicate raises `ErrorKind::ConstraintViolation`; `UPSERT` switches to update on hit or new-key insert on miss. (2) Atomically claim `ConflictKey` in `active_intents`: if already held by another active transaction (including two concurrent `UPSERT`s both observing the same new key as absent), **immediately return `ErrorKind::WriteConflict` without waiting and without ever silently converting a new-key insert into an update of the concurrent winner**. |
| `UPDATE` / `DELETE` | Regardless of which columns change, claim the row's `ConflictKey` (PK or stable `LogicalRowId`) plus affected unique keys: (1) check `active_intents` and `coarse_writers`, failing fast with `ErrorKind::WriteConflict` on contention; (2) eagerly probe `committed_history` for `(read_ver .. current_seq_ver]` to abort doomed long transactions early. |

#### Step 2: Oversized Write-Set Memory Protection (Conservative Coarse Escalation)

When a single transaction's claimed fine-grained `ConflictKey` count on one table exceeds **`occ_coarse_escalation_threshold` (default `100_000` keys)**:
1. Release all fine-grained keys held by that transaction in that table's `active_intents`, immediately reclaiming managed memory;
2. Verify zero overlap against other active write intents on that table/partition and against `(read_ver .. current_seq_ver]` history (returning `ErrorKind::WriteConflict` immediately if overlapped);
3. Atomically register a conservative partition-level or table-level exclusive write intent (`CoarseScope::Partition` or `CoarseScope::Table`) in `coarse_writers`; any overlapping concurrent write triggers `WriteConflict`, bounding memory strictly with **zero false negatives**.

#### Step 3: Ultra-Short I/O-Free Commit-Ordering Critical Section + Unlocked Group Commit

1. **Persist data first (lock-free):** Bulk direct Cellar writes flush immutable `.vortex`/DV/SST files; hot-tier small transactions append and sync their sequential `Hot Log` records in `brew-vat`. None of this holds `commit_order_lock`.
2. **Ultra-short I/O-free critical section (microseconds):** Acquire `commit_order_lock`:
   - **DDL version validation:** Verify no committed or in-flight `Committing` DDL bumped `schema_version` in `(read_ver .. current_seq_ver]` for any referenced table (rejecting writes against stale definitions with `ErrorKind::WriteConflict`, even for an added nullable column);
   - **Write-set intersection validation:** Scan `committed_history` for `(read_ver .. current_seq_ver]` across every affected table (**covering both committed entries and concurrent in-flight `Committing` peers in the same commit group**) to verify zero overlap with this transaction's fine keys or coarse scope;
   - **Participant validation and batch assembly:** Invoke `CommitParticipant::prepare(target_ver)` and `build_meta_ops(target_ver)` for all registered participants (`brew-catalog` dependency checks, `brew-vat` LSN watermark packaging);
   - **Assign version, insert placeholder, and unlock immediately:** Allocate monotonic `target_ver = current_seq_ver + 1`, append a `DeltaCommitStatus::Committing` placeholder to `committed_history`, build the guarded `CommitBatchRequest`, and **immediately release `commit_order_lock`**.
3. **Unlocked durable commit and visibility publication:**
   - Call `metastore.atomic_commit_batch(batch)` outside `commit_order_lock` (entering `brew-metastore-local` Group Commit naturally, never holding the ordering lock across `fdatasync`);
   - **On success:** Transition the placeholder to `Committed`, invoke every `CommitParticipant::on_committed(target_ver)`, advance visible `head_commit_ver`, and release `active_intents` / `coarse_writers`;
   - **On definitive failure:** Mark the placeholder `Aborted`, invoke `CommitParticipant::on_aborted()`, and release write intents;
   - **On `CommitOutcomeUnknown`:** Retain recovery materials and immediately transition the database to `DatabaseTxnHealth::FrozenOutcomeUnknown`.

#### Step 4: One-Way Yielding for Background Maintenance (Zero User Conflicts)

Data Compaction, Index Compaction, Metadata Compaction, and TTL maintenance **never claim `active_intents` or `coarse_writers`**:
- Maintenance rewrites against a base snapshot `base_ver` transparently without ever failing foreground user writes;
- Before publication, a brief reconciliation scans `committed_history` over `(base_ver .. current_seq_ver]`:
  - On an incompatible DDL change, the maintenance batch quietly discards its output and retries on a fresh snapshot;
  - For rows concurrently updated or deleted by foreground commits, maintenance attaches Delete Vector (DV) tombstones to the stale compacted output copies and updates primary-key pointers only for unchanged rows, preserving all user commits; keyless tables distinguish duplicate rows via stable `LogicalRowId`, guaranteeing **zero user write conflicts** from physical relocation.

## 6. `brew-vat` Real-Time Hot Tier Coordination with `MetaStore` and `Cellar`

This section specifies the commit, visibility, flush, and crash-recovery protocol tying `brew-vat` (real-time hot tier) to `MetaStore` and `Cellar` (detailed physical `.vortex`/DV/SST and `VatMemTable` layouts are specified in [cellar.md](cellar.md)).

### 6.1 Small vs. Bulk Write Routing Boundary

Write operators (`brew-exec`) route each transaction automatically using **`vat_small_txn_threshold_bytes` (default `4 MiB`)**:

- **Hot path (via `brew-vat`):** High-frequency small transactions (`< 4 MiB` estimated payload) and hot-key primary-key corrections (`INSERT`, keyed `UPDATE`/`DELETE`/`UPSERT`, low-latency AI Agent trace/span ingestion). Records append sequentially to a per-database `Vat Hot Log` and update an in-memory versioned `MemTable` that absorbs repeated short-window hot-key updates in place, eliminating `.vortex` small-file storms and PK SST write amplification.
- **Cold path (bulk direct to `brew-cellar`):** Large batch loads (`>= 4 MiB`, such as `INSERT ... SELECT`, bulk `COPY`, or large streaming ingestion) bypass `brew-vat` completely and stream directly through `brew-cellar`'s parallel `brew-pipeline` `.vortex` writers.

### 6.2 Joining the Per-Database Atomic Commit via `CommitParticipant`

For every hot-path transaction, `brew-vat` registers `VatCommitParticipant` so the `Hot Log` never acts as a second commit authority and interleaved aborts can never resurrect on recovery:

1. **Stage 1 (sequential Hot Log durability and active min-LSN registration):** Before writing Hot Log records, the transaction registers itself in `brew-vat` as an active committable hot transaction; `brew-vat` packs the transaction's hot-table deltas (inserted/updated rows or tombstones) into `crc32c`-framed `HotLogRecord`s stamped with `txn_id` and monotonic `lsn`, appends/syncs them sequentially via `brew-runtime::IoManager` (supporting Hot Log group commit `fdatasync`) to `<db_dir>/vat/hot.<seg>.log`, and records the exact committed frame LSN list/ranges `vat_lsn_refs` alongside the transaction's minimum LSN `min_txn_lsn` to prevent premature Flush truncation.
2. **Stage 2 (authoritative `MetaStore` commit):** Inside `brew-cellar`'s ordering critical section, `VatCommitParticipant::build_meta_ops(target_ver)` embeds the transaction's exact `(txn_id, vat_lsn_refs)` inside `0x01 / db/<db_id>/commit/<target_ver>` (**never merely a single scalar max LSN**) and persists it atomically inside the same `MetaStore::atomic_commit_batch`.
3. **Stage 3 (immediate visibility in the unified read view):** Once `MetaStore` persists the batch, `VatCommitParticipant::on_committed(target_ver)` publishes the staged deltas into the versioned `MemTable` stamped with `target_ver` and deregisters its active uncommitted LSN pin. Fresh read views immediately observe **`MemTable(<= read_ver) ∪ Cellar TableSnapshot(read_ver)`** (newer `(CommitVersion, ConflictKey)` versions in `MemTable` shadow older Cellar copies). If the transaction aborts or conflicts before Stage 2 succeeds, `on_aborted()` drops the staged deltas and deregisters its active pin; even if its Hot Log frame (e.g., LSN 10) sits before a later committed transaction (e.g., LSN 11), `(txn_id, LSN 10)` is absent from every committed `MetaStore` record and is **strictly filtered out on crash recovery**, never resurrecting.

### 6.3 Sole Commit Authority, Exact Frame Filtering, and `CommitVersion`-Ordered Recovery

Under concurrent Hot Log writes, Txn A may append `LSN 10` and later abort (or commit later), while Txn B appends `LSN 11` and commits first in `MetaStore`. Therefore, **blindly replaying a raw scalar interval `(flushed_lsn .. max_lsn]` is strictly forbidden**. Recovery must filter Hot Log frames strictly against `MetaStore`'s authoritative per-commit `(txn_id, vat_lsn_refs)` set and apply them in **`CommitVersion` order**:

```text
Strict One-Way Crash Recovery Order (Per-Commit Ref Filtering + CommitVersion Order; Zero Abort Resurrection):

  Step 1: MetaStore recovers committed refs -> read head (head_commit_ver, vat_flushed_commit_ver, vat_flushed_lsn)
                                               scan commit/<ver> (ver > vat_flushed_commit_ver) to build:
                                               CommittedRefs = {(txn_id, lsn) -> CommitVersion} (sorted by CommitVersion)
  Step 2: Cellar recovers cold snapshots    -> validate all committed .vortex / DV / SST refs at head_commit_ver
  Step 3: Vat filters & replays in order    -> scan Hot Log after vat_flushed_lsn:
                                               - if frame (txn_id, lsn) ∈ CommittedRefs: verify CRC32C and collect payload
                                               - if frame not in CommittedRefs (aborted A LSN 10 / uncommitted / torn tail): skip
                                               - if any CommittedRefs entry is missing or CRC32C-corrupt: Fail-Closed
                                               - apply all collected committed frames strictly in [ascending CommitVersion] order
  Step 4: Clean uncommitted dirty tail      -> truncate uncommitted tail beyond max referenced LSN (old segments unlink after Flush)
```

Deterministic outcomes across all five crash windows:
- **Interleaved abort + commit crash (Txn A writes LSN 10 then aborts; Txn B writes LSN 11 and commits, then crashes immediately):** `CommittedRefs` contains only `(B, LSN 11)`; Step 3 skips unreferenced `(A, LSN 10)` and recovers ONLY B, **never resurrecting aborted A**;
- **LSN order differs from `CommitVersion` order (Txn A writes LSN 10 first but commits after Txn B's LSN 11):** Step 3 applies recovered frames strictly in **`MetaStore` ascending `CommitVersion` order** (B then A), matching pre-crash commit serialization 100%;
- **Crash after Hot Log sync, before MetaStore commit:** Absent from `CommittedRefs`; Step 3/4 skips and truncates the dirty tail so the transaction atomically never took effect;
- **Crash after MetaStore commit, before in-memory `MemTable` publish:** `(txn_id, vat_lsn_refs)` is present in `CommittedRefs`; Step 3 validates and replays it cleanly into `MemTable`, taking effect exactly once;
- **Crash before or after background Flush advances `MetaStore`:** Before `MetaStore` advances `vat_flushed_commit_ver`, unreferenced `.vortex` files are ignored and GC'd while Step 3 replays unflushed commits; after `MetaStore` atomically advances `vat_flushed_commit_ver`, Step 1 excludes all `<= vat_flushed_commit_ver` commits and obsolete Hot Log segments unlink once `vat_flushed_lsn` advances past them—zero loss and zero duplication.

### 6.4 Background Size/Interval Batch Flush, `vat_flushed_lsn` Barrier, and Hot Log Truncation

`brew-runtime` schedules a background `VatFlushTask` for a database whenever any of three triggers fires:
- Accumulated `MemTable` bytes reach **`vat_flush_bytes`** (default **`64 MiB`**, recommended `32–64 MiB`);
- Age of the oldest unflushed committed entry exceeds **`vat_flush_interval_ms`** (default **`2000 ms`**, recommended `1000–5000 ms`);
- `MemoryManager` crosses `75% SoftLimit` and requests write-buffer reclamation.

Flush sequence and its two safety barriers:
1. **Atomic freeze and dual-watermark capture:** Atomically freeze the active committed `MemTable` into an immutable `FrozenMemTable` (recording the highest contiguous flushed commit version `target_flush_commit_ver` and max flushed LSN `flushed_max_lsn`), switching foreground writers immediately to a fresh `ActiveMemTable` with zero stall;
2. **Hot-key coalescing and cold-tier write:** Compact duplicate hot-key updates per table in memory (eliminating short-window write amplification) and invoke `brew-cellar` to write large high-quality `.vortex` files, DVs, and PK SST deltas;
3. **Safe truncation barrier `next_vat_flushed_lsn` (never crossing in-flight committable transactions):**
   - Before publishing the Flush, query the minimum Hot Log LSN held by any **still-active committable transaction** (`min_active_committable_lsn`) and the minimum LSN of any committed-but-unflushed transaction outside this frozen batch (`min_unflushed_committed_lsn`);
   - Compute **`next_vat_flushed_lsn = min(flushed_max_lsn, min_active_committable_lsn - 1, min_unflushed_committed_lsn - 1)`** (monotonic; equals `flushed_max_lsn` when no earlier active or unflushed LSN blocks it);
   - **Barrier semantics:** If Txn A wrote `LSN 10` and remains active/committable while Txn B (`LSN 11`) commits and flushes, B's rows flush safely into Cellar and advance `vat_flushed_commit_ver`, yet **`head.vat_flushed_lsn` strictly remains `< 10`**, preventing truncation of the segment holding LSN 10 until Txn A either aborts or commits and flushes.
4. **Atomic publication and MetaStore unpinning:** Atomically commit the new Cellar table metadata entries together with `head.vat_flushed_commit_ver = target_flush_commit_ver` and `head.vat_flushed_lsn = max(old, next_vat_flushed_lsn)` in one `MetaStore::atomic_commit_batch` (routine Flush leaves `schema_version` unchanged, causing zero DDL/DML interference). Only afterward may `MetaStore` watermark cleanup advance `safe_watermark <= vat_flushed_commit_ver` and prune the now-flushed `commit/<ver>` records;
5. **Old-snapshot drain and physical truncation:** Free `FrozenMemTable` once all snapshots with `read_ver < flush_commit_ver` exit, and physically unlink/truncate only those `hot.<seg>.log` segments whose max LSN is **`<= head.vat_flushed_lsn`**.

## 7. `brew-catalog` Namespaces, Dependencies, and Atomic DDL Publication

### 7.1 `CatalogSet` Namespace Grouping and Stable `UUIDv7` Identities

Within each schema, `brew-catalog` organizes independent `CatalogSet` containers following DuckDB's namespace grouping rules so same-group names collide cleanly while distinct groups never interfere:

| Namespace Group | Covered Object Kinds | Naming Conflict Rules & Notes |
| --- | --- | --- |
| Tables & Views | Ordinary tables, temporary tables (in session-private temp Catalog), views | Tables and views cannot share a name within the same schema |
| Functions | Scalar functions, aggregate functions, dedicated window functions | Share one overload namespace (overloaded by argument types without cross-category semantic conflicts); built-ins are registered once in the `system` Catalog |
| Table Functions | Table functions (e.g., `range`, `read_parquet`, `system` virtual table functions) | Independent from scalar/aggregate/window function namespaces |
| Indexes | Primary/unique indexes and future secondary indexes | Independent namespace |
| Sequences | `SEQUENCE` | Independent namespace |
| Types | Custom/alias types | Independent namespace |

**Stable `UUIDv7` identity invariant:** All catalog entities (`DatabaseId`, `SchemaId`, `TableId`, `IndexId`, `SequenceId`, `TypeId`) use globally unique 128-bit `UUIDv7` identifiers. **Dropping and recreating an object under the same name always allocates a brand-new `UUIDv7`** without reuse, preventing old dependencies, open snapshots, or cached prepared statements from binding silently to the recreated object by name.

### 7.2 Three-Level Namespace and Session Search-Path Resolution

Each Session maintains an ordered `search_path: Vec<(DatabaseName, SchemaName)>` (initially only the current database's default schema; `USE` resets it; `ATTACH` leaves it unchanged). Within the transaction's `ReadView`, the Binder applies the exact deterministic resolution rules from L1:

| Reference Form | Deterministic Lookup Order and Hard Rules |
| --- | --- |
| 1-part `orders` | 1. Session-private temporary catalog (`temp`) → 2. User `search_path` entries in order → 3. Current database's default schema → 4. Built-in and compatibility views in `system`. The first match fixes the target (even if read-only; lookup never skips past a match). **Implicit fallbacks (3, 4) never alter ordinary `CREATE TABLE` targets:** an unqualified `CREATE TABLE orders` always creates in `search_path[0]`. |
| 2-part `x.orders` | **Strict ambiguity detection:** check whether `x` matches an attached database name (`is_db`) AND whether `x` matches a schema name in resolution scope (`is_schema`). **If `is_db && is_schema` both hold, immediately raise `ErrorKind::Binding` (ambiguous) even if `orders` exists on only one side, requiring a 3-part name.** If `is_db` only: search `search_path` entries belonging to database `x` in order, falling back to `x`'s default schema only if `x` has no entry in `search_path`. If `is_schema` only: search `search_path` entries whose schema equals `x` in order, falling back to the current database if none match. |
| 3-part `sales.public.orders` | Direct lookup in database `sales` and schema `public`, unaffected by temporary tables or `search_path` order. |

### 7.3 Persisted Object Dependencies and Prepared-Statement Invalidation

1. **Persisted directed dependency graph:** Dependencies (e.g., views referencing table columns, indexes referencing tables and columns) are persisted alongside catalog entries in MetaStore's authoritative domain as `(dependent_id: u128, target_id: u128, DependencyKind, target_column_ids: Vec<ColumnId>)`, with forward and reverse in-memory indexes. `DROP`/`ALTER` checks reverse dependencies before mutation, rejecting breaking changes by default and atomically updating all cascaded entries within the same transaction so zero dangling references remain.
2. **Two-dimensional prepared-statement correctness validation:** Before every execution of a cached prepared statement, the Session validates BOTH:
   - Bound **`(TableId, schema_version)`** stability across all referenced objects; AND
   - **Name-resolution path fingerprint (`ResolutionFingerprint`):** verifying that every 1-part and 2-part name in the statement still resolves to the exact same `TableId` under the current `search_path` and session temp catalog—immediately catching `USE`/search-path changes, creation or removal of a same-named `TEMP TABLE`, or a newly added shadowing object in an earlier `search_path` schema. On invalidation, the statement rebinds (continuing transparently if parameter and output contracts are unchanged, or requiring re-`Prepare` if either contract changed).

### 7.4 Atomic DDL Publication via `CommitParticipant`

For any SQL DDL (`CREATE`/`ALTER`/`DROP TABLE`, `CREATE`/`DROP INDEX`, `CREATE`/`DROP SCHEMA`, etc.), `brew-catalog` registers a `CatalogCommitParticipant` on the current database's `brew-cellar` `DatabaseTransaction`:

1. In `prepare(target_ver)` (inside the I/O-free ordering critical section): re-verify object name uniqueness, confirm referenced `TableId` versions suffered no concurrent DDL bumps, and verify all reverse dependency invariants;
2. In `build_meta_ops(target_ver)`: emit all catalog mutations (added/updated/dropped `CatalogEntry` payloads, updated `Dependency` edges, bumped `schema_version`) to be bundled with `brew-cellar`'s new/evolved table metadata references (and any `brew-vat` watermark pointer) into the **single `MetaStore::atomic_commit_batch`**;
3. In `on_committed(target_ver)`: publish the new in-memory `CatalogSet` version snapshot and lazily refresh or invalidate `0x02 / cache/db/<db_id>/table_def/*` derived cache entries;
4. In `on_aborted()`: roll back all staged catalog state cleanly, guaranteeing DDL logical definitions and physical storage changes live or die atomically.

## 8. Configurable Parameters and Module-Level Acceptance and Fault-Injection Checklist

### 8.1 Core Configurable Parameters

The table below summarizes the 11 core configurable parameters across `brew-metastore-local`, `brew-cellar` (OCC), `brew-vat`, and watermark pruning:

| # | Parameter | Default | Scope | Purpose and Engineering Tuning Bounds |
| --- | --- | --- | --- | --- |
| 1 | `metastore_wal_segment_bytes` | `67108864` (`64 MiB`) | Runtime-tunable | Rollover size for each `brew-metastore-local` Commit WAL segment; too small increases file churn, too large coarsens post-checkpoint reclamation |
| 2 | `metastore_checkpoint_interval_bytes` | `268435456` (`256 MiB`) | Runtime-tunable | Cumulative Commit WAL bytes triggering a background safe Checkpoint; bounds maximum WAL replay on crash recovery |
| 3 | `metastore_group_commit_max_batch` | `64` txns | Runtime-tunable | Maximum number of transactions coalesced into a single Group Commit sync, balancing throughput and tail latency |
| 4 | `metastore_group_commit_max_bytes` | `4194304` (`4 MiB`) | Runtime-tunable | Maximum WAL payload bytes per Group Commit write so one flush does not stall the next group |
| 5 | `metastore_memory_budget_ratio` | `0.05` (5%) | Runtime-tunable | Default target share of `EngineBudget` in `MemoryManager` for control-plane indexes and derived caches (derived caches drop first under pressure) |
| 6 | `occ_coarse_escalation_threshold` | `100_000` keys | Runtime-tunable | Maximum fine-grained `ConflictKey` entries per table per transaction in `active_intents`; exceeding it escalates conservatively to a partition/table exclusive intent to bound memory with zero false negatives |
| 7 | `vat_small_txn_threshold_bytes` | `4194304` (`4 MiB`) | Runtime-tunable | Write routing cutoff: `< 4 MiB` routes to the `brew-vat` real-time hot tier; `>= 4 MiB` bypasses Vat directly to `brew-cellar` parallel `.vortex` writers |
| 8 | `vat_flush_bytes` | `67108864` (`64 MiB`, rec. `32–64 MiB`) | Runtime-tunable | Per-database `Vat MemTable` byte threshold triggering background batch Flush into large `.vortex` files in Cellar |
| 9 | `vat_flush_interval_ms` | `2000` ms (rec. `1000–5000` ms) | Runtime-tunable | Maximum residency age of the oldest unflushed committed `Vat MemTable` entry before triggering background Flush, bounding recovery replay and cold-tier freshness |
| 10 | `vat_hot_log_segment_bytes` | `67108864` (`64 MiB`) | Runtime-tunable | Per-database sequential `brew-vat` `Hot Log` segment rollover size for clean whole-segment deletion once `vat_flushed_lsn` advances |
| 11 | `watermark_prune_interval_ms` | `5000` ms | Runtime-tunable | Background interval for advancing safe reclamation watermarks, folding cold-table baselines, and pruning pre-watermark commit history |

### 8.2 Module-Level Acceptance and Fault-Injection Checklist

The 11 executable unit, concurrency, and fault-injection tests below live directly in the test suites of `brew-metastore`, `brew-metastore-local`, `brew-txn`, `brew-cellar`, `brew-vat`, and `brew-catalog`:

| # | Acceptance Item | Test Setup and Fault-Injection Procedure | Pass Criteria |
| --- | --- | --- | --- |
| 1 | **`MetaStore` conformance suite & `brew-metastore-local` exclusive lock / CRC32C Fail-Closed / single-DB corruption isolation** | Run all 5 tests of `brew_metastore::conformance` against `brew-metastore-local`; attempt a concurrent second writable open on the same directory; inject (a) single user-database WAL CRC32C corruption, (b) Engine registry frame corruption, and (c) `0x02` derived-cache corruption, then restart | Conformance suite passes 100%; second writable open is rejected immediately by exclusive lock; single-DB corruption blocks only that database (`DatabaseStatus::Corrupted`) while healthy sibling databases keep serving; registry corruption blocks startup; derived cache clears and rebuilds losslessly |
| 2 | **Native Group Commit: idle zero-wait + busy coalescing + intra-group conflict rejection** | (a) Measure single-threaded idle commit latency and batch size across 100 commits; (b) stall the first `fdatasync` via hook while submitting 16 non-conflicting transactions and 2 transactions racing on the same `VersionGuard`, then resume | Idle batch size is strictly `1` (zero artificial wait); under load, all 16 ready transactions coalesce into one sequential write + one `fdatasync`; at most 1 of the 2 conflicting writes succeeds while the loser returns `ErrorKind::WriteConflict` with zero persisted writes |
| 3 | **Mid-flight Checkpoint atomic-switch crash injection** | Inject simulated crashes and restart recovery at 3 points during `checkpoint()`: (a) halfway through writing `checkpoint.<new>.tmp`; (b) after `rename` to `checkpoint.<new>.meta` before updating `CURRENT`; (c) after updating `CURRENT` and `fsync(dir)` before deleting old `wal.<old>.log` | Across all 3 injection points, 100% of acknowledged commits recover **exactly once with zero loss**, incomplete `.tmp` files are safely ignored/cleaned, and subsequent writes and checkpoints succeed |
| 4 | **Safe watermark advancement and cold-table baseline preservation** | Pin long-lived snapshot `S1` at version `V1`, commit 500 updates to hot table A while leaving cold table B and its index definitions untouched; run watermark pruning and Cellar GC before and after releasing `S1` | Before `S1` releases, history required by `V1` and its physical files remain intact; after `S1` releases and watermark advances, old `commit/<ver>` entries prune, cold table B's `baseline/<table_b>` stays intact, reopening with cleared derived caches reads both A and B accurately, and GC strictly follows logical-before-physical order |
| 5 | **OCC conflict matrix (same-row distinct columns, concurrent Upsert, keyless compaction zero-conflict)** | (a) T1 and T2 on the same snapshot update columns `c1` and `c2` of the same row; (b) T1 and T2 concurrently `UPSERT` the same absent primary key `k`; (c) insert 2 identical rows into a keyless table and delete 1 concurrently during background Data Compaction relocation | (a) T2 fails fast with `ErrorKind::WriteConflict` as soon as T1 holds the claim; (b) at most 1 concurrent `UPSERT` commits and the loser gets `WriteConflict` without silent overwrite; (c) user delete incurs zero conflict during compaction and exactly 1 row remains with no resurrection or double delete |
| 6 | **Oversized write-set coarse escalation (`> 100_000` keys) memory cap and zero false negatives** | Configure `occ_coarse_escalation_threshold = 100_000` (plus scaled-down unit variant and full 120,000-key stress test); update 120,000 rows in one transaction while observing `active_intents` release and `coarse_writers` registration; run concurrent writes against both overlapping table/partition and unrelated tables | Fine-grained keys release promptly once threshold trips, bounding OCC memory; every overlapping concurrent write deterministically raises `WriteConflict` (zero false negatives), while writes to unrelated tables proceed unblocked |
| 7 | **`Vat` Hot Log + `MetaStore` exact-reference split-brain-free crash recovery** | Inject 4 crash points on hot-path small transactions and reopen: (a) after `Hot Log` `fdatasync`, before `MetaStore` commit; (b) after `MetaStore` persists `(txn_id, vat_lsn_refs)`, before `MemTable` publishes; (c) after background `Vat` Flush writes `.vortex`, before `MetaStore` advances `vat_flushed_commit_ver`/`vat_flushed_lsn`; (d) after `MetaStore` advances, before old `Hot Log` segments are unlinked | (a) Unreferenced dirty tail is skipped and truncated so uncommitted writes stay invisible; (b) filtering against authoritative `(txn_id, vat_lsn_refs)` and applying in `CommitVersion` order restores visibility cleanly; (c)(d) zero lost rows and zero duplicate rows, with unified `MemTable ∪ Cellar` scans matching cold-tier reads identically |
| 8 | **`CommitOutcomeUnknown` single-database freeze and healthy-database isolation** | Attach two independent native databases `db_a` and `db_b`; inject an ambiguous `fdatasync` hardware I/O error on `db_a` (testing both cases where bytes physically landed vs. did not land) | Returns `ErrorKind::CommitOutcomeUnknown`, performs zero automatic retries, retains all WAL/Checkpoint recovery files, immediately freezes writes and new transactions on `db_a` (`FrozenOutcomeUnknown`), while `db_b` continues serving reads and commits normally; post-repair recovery validates `db_a` with the transaction applied either completely once or not at all |
| 9 | **`brew-catalog` ambiguity detection, recreated new `UUIDv7`, and prepared-statement path-shadowing invalidation** | (a) Make name `x` match both an attached database and a schema, create `orders` on only one side, and resolve `x.orders`; (b) drop and recreate table `t` under the same name in one transaction (testing both commit and rollback) and inspect `TableId` and prior index/view dependencies; (c) prepare `SELECT * FROM t` and then create a same-named `TEMP TABLE t`, change `search_path`, or add a same-named `t` in an earlier `search_path` schema | (a) `x.orders` deterministically raises `ErrorKind::Binding` ambiguity while 3-part names resolve cleanly; (b) rollback preserves the original `TableId` and dependencies, while commit allocates a fresh `UUIDv7` without transferring old dependencies by name; (c) all three shadowing/path changes trigger `ResolutionFingerprint` invalidation and rebind to the exact intended target |
| 10 | **Interleaved abort + commit crash filtering and `CommitVersion`-ordered replay** | (a) Txn A appends Hot Log `LSN 10` then aborts. Txn B appends Hot Log `LSN 11`, commits in `MetaStore`, and immediately crashes before restart. (b) Transaction C writes key `kc` at `LSN 20`, then transaction D writes a different key `kd` at `LSN 21`. Commit D before C. Crash and restart before either transaction is flushed to Cellar | (a) Restart recovers **ONLY B and NEVER resurrects aborted A (LSN 10)**. (b) Trace replay and verify that D is applied before C, each exactly once. Check the recovered values of `kd` and `kc` against the original writes and their respective `CommitVersion` values against the pre-crash commit records |
| 11 | **In-flight active transaction `vat_flushed_lsn` barrier and `MetaStore` commit-record pinning** | Txn A writes Hot Log `LSN 10` and stays active/committable; Txn B writes `LSN 11`, commits, and triggers background `Vat` Flush plus `MetaStore` watermark cleanup; verify watermarks and retained commit records, then commit Txn A and immediately inject a crash before restart | After Flush and watermark cleanup, `head.vat_flushed_lsn` stays strictly `< 10` (segment holding LSN 10 is not truncated) and all recovery-required unflushed `MetaStore` `commit/<ver>` records remain pinned without premature pruning; after A commits and crashes, restart recovers both A and B cleanly in exact `CommitVersion` order with zero loss and zero duplication |
