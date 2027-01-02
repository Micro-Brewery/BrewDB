# BrewDB Ledger, Cellar Catalog and transaction protocols

[中文](../../zh/design/ledger-txn.md) · English

> **Target architecture.** Cellar defines one catalog contract. Standalone tables use the built-in `ObjectNativeCatalog`. For managed tables, `BrewCatalog` delegates all table metadata to `brew-ledger`. Head Log, lease, metadata object paths and object-store 2PC procedures below apply only to standalone tables.

This is the fourth subsystem detailed design document for the BrewDB rewrite. It translates [Product Positioning and Design Goals (L0)](../arch/goal.md), Sections 1, 3, 5, and 6 of [System Architecture (L1)](../arch/architecture.md), [Cargo Workspace, Crate Topology, and Foundational Contracts](workspace.md), and the resource/data-plane contracts in [runtime.md](runtime.md) and [vector-engine.md](vector-engine.md) into an implementation-ready specification for `brew-ledger`, `brew-txn`, `brew-cellar` (transaction and concurrency protocol plane), and `brew-catalog`. It covers Store Contract (C1–C9), `cellar/v1/` storage layout and native Cellar binary encoding, Head/Window/Batch/Copy Rule, uncertain writes, lease fencing, read path and dual numbering (`commit` vs `seq`), cross-table 2PC and consistency boundaries, concurrent writers and maintenance beside the writer, SQL Catalog coordination, protocol invariants (I1–I16), and model-checking plus fault-injection acceptance criteria.

## 1. Metadata ownership and commit boundaries

### 1.1 Module responsibilities

In standalone mode, both data files and metadata reside together in the target `location` (`s3://`, `gs://`, `az://`, `file://`, or `mem://`); when targeting object storage, local disk acts strictly as a discardable cache, and **no commit ever spans local disk and remote object storage**.

| Crate | Layer | Direct internal dependencies | Core responsibilities | Strictly forbidden |
| --- | --- | --- | --- | --- |
| `brew-filesystem` | Layer 0 | `brew-common` | Paths and URIs, handles, capabilities, conditional writes and local direct I/O fallback. | `brew-runtime` |
| `brew-ledger` | Layer 1 | `brew-common` | Provides versioned key-value storage, atomic publication and recovery for system objects and managed tables. The embedded backend uses SlateDB. | No dependencies on Cellar, SQL or external metadata databases |
| `brew-txn` | Layer 1 | `brew-common`, `brew-runtime` | Generic per-database transaction protocol traits (`TransactionManager`, `Transaction`), cross-database `MetaTransaction` (on-demand database enlistment enforcing multi-DB read / single persistent write DB), and session `TransactionContext` (`Idle`/`InTransaction`/`Failed` + `TxnState` two-layer state machine) | No dependency on specific storage formats or store backends; no SQL parsing or Catalog logic |
| `brew-cellar` | Layer 2 | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-filesystem`, `brew-vortex` | Owns `CellarCatalog`, table metadata, replay and read/write semantics. Includes the object-native implementation and its transaction protocol. | No dependency on `brew-txn`, `brew-ledger`, `brew-catalog`, SQL parse/plan/exec layers, or heavy third-party format ecosystems |
| `brew-catalog` | Layer 2 | `brew-common`, `brew-ledger`, `brew-txn`, `brew-cellar` | Unified SQL catalogs, name resolution, object dependencies and DDL coordination. Implements `BrewCatalog` for Engine injection into Cellar. | Never bypass `brew-cellar` to publish table definitions independently; owns no physical data files |

### 1.2 One table contract, two metadata authorities

`brew-catalog` resolves SQL names, checks dependencies and routes requests. The Engine binds the implementation from the database registration. For `warehouse.sales.orders`, BrewDB stores the registration of `warehouse`. The selected Cellar catalog owns the identity, versions and commits of `sales.orders`. SQL directory caches are disposable.

| Durable state | Standalone · `ObjectNativeCatalog` | Fully managed · `BrewCatalog` |
| --- | --- | --- |
| Namespaces, table names to UUIDs, schemas, constraints and properties | Cellar registry and table logs | BrewDB Ledger |
| Actions, snapshots, checkpoints, inline records and transaction decisions | Head logs, batches, root checkpoints, manifest leaves and transaction objects | BrewDB Ledger, including history needed for recovery |
| FileSeq reservation high-water mark | Head CAS guarded by the writer generation | Conditional Ledger transaction per TableId |
| Data files, external DVs, indexes and blobs | Immutable files at the table location | Same file format and table location, with references held by Ledger |
| Publication point | Single-table head CAS or the cross-table 2PC decision below | Durable atomic decision in Ledger |

`brew-cellar` defines `CellarCatalog` for namespace and table creation, listing, loading, rename and removal, versioned views, expected-version checks, committing changes and resolving uncertain writes. Clients submit logical changes without ETags or Head paths. Both implementations share Action semantics, deterministic replay, conflict rules and snapshot visibility. Cross-table writes are atomic. Cross-table snapshot isolation is outside the guarantee.

The M2.1c [CellarCatalog contract](cellar.md#catalog-contract) provides one decision for a group of table commits within one catalog. Resolve names at open and use stable IDs thereafter. The Catalog must retain history to load specific commits. A table commit number cannot be converted to a Ledger Revision. In managed mode, `BrewCatalog` in `brew-catalog` adapts the database transaction protocol. For the same transaction, map Cellar’s `CommitStatus::Committed` and `Aborted` to `Some(Decision::Committed)` and `Some(Decision::Aborted)` respectively. Map `Unknown` to `None` and propagate lookup errors separately. Standalone resolution stays inside Cellar.

Engine, Cellar and Ledger each own an unordered `TxnId`. For a one-to-one commit the adapter can explicitly reconstruct the destination ID from the same UUID. Independent subtransactions require distinct IDs and a recoverable mapping. SlateLedger v1 decision keys retain the prefix `0x01` and the original 16 UUID bytes. Resolve outstanding pre-upgrade transactions with the original attempt UUID.

### 1.3 Managed commits and recovery

1. Write immutable files and confirm readability. Submit stable table IDs, expected versions, transaction ID, Actions and new file references.
2. `BrewCatalog` in `brew-catalog` maps the changes to Ledger. For DDL spanning directory and table state or multi-table writes, validate all preconditions and publish atomically. Conflicts must leave no partial changes. Acknowledge only after a durable decision.
3. On a lost reply, resolve the original transaction ID. Preserve candidate references while undecided, without issuing a fresh logical commit or collecting files early. Restore the directory, snapshots and decisions from Ledger on restart. Fail on unavailability without falling back to an object Head.
4. Each table has one write authority at a time. Managed writes create no parallel Head Log. Changing modes requires explicit migration, fencing previous writers and checking versions and reachable files. Online migration is outside the initial scope.

The embedded backend uses SlateDB. Distributed deployment remains open. Test identical operation sequences against both implementations, concurrent version conflicts, lost acknowledgements, restart, rollback, multi-table atomicity and absence of dual writes. Store C1–C9 alone cannot validate managed operation.

#### M1.2b · Ledger transactions

Asynchronous methods on `Arc<dyn Ledger>` return a boxed `Send` future borrowing the implementation and its inputs. This costs one allocation per call for the current in-memory backend. The contract depends only on `brew-common` and exposes no executor or storage types. Await operations outside compute workers. `MemoryLedger` does synchronous work under its mutex in one poll without suspending. Contention can block the polling thread.

An unpolled commit has no effect. After polling, cancellation, timeout or lost replies may leave the outcome unknown. Keep all operations and file references. Query the original TxnId first. If unresolved, retry only with that ID and identical operations. Never infer rollback or release files.

Successful publications strictly increase the revision, possibly with gaps. A persistent ledger must never reuse a revision after restart. Use the backend’s MVCC for active views. Cellar owns durable business history and time travel.

The [Ledger contract](../../../crates/brew-ledger/src/lib.rs) isolates system and database keys with `System` and `Database(DatabaseId)`. Keys contain nonempty bytes. Business identities and key and value encoding belong to callers. All mutations in a commit share one revision. Deleting and recreating a key invalidates previous revision checks even for identical bytes.

Use `LedgerRead` for point reads and scans. Live reads see the latest state. Call `Ledger::snapshot()` before the first page and retain that view for all pages. An initially empty view stays empty. There is no arbitrary historical lookup by revision. Scan one namespace in byte order with a positive limit. Empty prefixes match all keys. Only return an exclusive continuation if more visible entries exist. Live scans reject continuations. Keep staged changes stable across transaction pages.

A short `LedgerTransaction` from `Ledger::begin(txn_id)` reads its starting snapshot plus staged changes. Staged records have no revision. Synchronous `apply` stages one operation per key. `Put` and `Check` require absence for `None` or the exact revision for `Some`. `Delete` requires an exact revision. Reject commits after staging errors or without mutations. Rollback and abandonment record no decision.

Validate all conditions atomically at commit. Any change since begin to a read or written key or the entire scanned namespace prefix conflicts, including missing reads, phantoms across pages and insertions followed by deletion. Bind the transaction ID to sorted operations with conditions and payloads, the read key set and namespace-prefix set. Implicit reads bind neither results nor starting revision. Use explicit Check to bind a required version. Match recorded decisions before conflict validation. Reject changed intent and return the original outcome on identical retries. Publish mutations and decision together on success. Record only intent and terminal Conflict on conflict.

[`MemoryLedger`](../../../crates/brew-ledger/src/memory.rs) creates independent volatile instances. Views share an ordered index. The first write to a shared index copies keys and record pointers. Old views release their index on drop. Deletion revisions only protect active transactions against insert-delete races. For idempotency the ledger retains intents including payloads and terminal decisions including conflicts for its lifetime. This memory grows with the number of transactions. [Contract tests](../../../crates/brew-ledger/tests/contract.rs) exercise the public implementation.

Persistent backends must durably record decisions and any changes before acknowledgement. M1.2 uses SlateDB and covers format validation, exclusive writer ownership, durable initialization, bounded recovery and safe handling of damaged or missing data. M1.3 verifies atomic publication and decision recovery.

#### M1.2c-1 · SlateDB integration checks

At this stage `brew-ledger-slate` provides a [local integration test](../../../crates/brew-ledger-slate/tests/slate_contract.rs) only. Run `cargo test -p brew-ledger-slate --test slate_contract`. It uses Rust 1.91, SlateDB 0.19.0 and object_store 0.14.2's `LocalFileSystem` with `with_fsync(true)`, periodic flushing disabled and GC off. Engine integration with a persistent Ledger remains pending.

- A single `SerializableSnapshot` transaction writes a sample record and decision. Default reads see them after commit, while `DurabilityLevel::Remote` hides both before the explicit flush. The writer calls `flush`, waits for `await_durable()`, verifies a shared commit sequence and exits without closing the database. Another process reopens it and checks both payloads and the original sequence. This exercises process exit. Power loss and mapping SlateDB sequences to Ledger revisions require separate validation.
- After a missing point read, an empty prefix scan or a scan stopped at its first record, a concurrent insertion in the corresponding range must cause a conflict. A transaction reading an unrelated prefix can still commit. The adapter must address durable conflict decisions, retries with the same TxnId and limiting public reads to durable data.
- The native object_store local backend lacks conditional overwrite (If-Match). The native probe disables GC. Production uses BrewDB mounts with conditional writes as described in M1.2c-3b.

**Storage adapter boundary.** BrewDB uses `brew_filesystem::FileSystem` for both local directories and object storage. The host resolves the mount in its storage scope and passes an `Arc<dyn FileSystem>` to the persistent Ledger backend. Only the private `SlateFileSystem` in `brew-ledger-slate` implements Arrow’s `ObjectStore` for SlateDB and forwards requests to that mount. The generic Ledger and filesystem APIs expose no Arrow types. The S3 backend currently uses the `object_store` SDK internally and can replace its SDK and HTTP client independently.

The adapter must confine keys to the Ledger prefix and preserve version conditions, error categories and durability guarantees. Never emulate CAS with a read followed by an unconditional write. Return unsupported for operations that cannot meet their guarantees and verify capabilities before enabling features that depend on them. The direct local tests cover native SlateDB semantics only.

#### M1.2c-2 · Persistent SlateLedger backend

The host supplies a scoped mount and a dedicated nonempty prefix to [SlateLedger](../../../crates/brew-ledger-slate/src/lib.rs) on a Tokio runtime. `create` requires an empty prefix, conditionally creates `IDENTITY` and persists the same identity inside `db/`. `open` verifies the format, manifest and internal identity. Interrupted initialization requires explicit recovery. Use one active writer per prefix and call `close` before handoff. Engine integration is pending. Power-loss recovery needs separate testing.

The [codec](../../../crates/brew-ledger-slate/src/codec.rs) separates internal metadata, decisions, system keys and database keys with byte tags. Database keys include a fixed-width database ID and preserve application byte ordering. Encoded keys are limited to 65535 bytes. Records and successful decisions use the native SlateDB commit sequence as their Revision. Every successful transaction writes the latest success marker. Only this blind marker write uses `unmark_write` to avoid unrelated conflicts. An absent marker denotes no successful commit. A conflict persists only a terminal decision and leaves the Revision unchanged. Decisions retain canonical operations, payloads and read dependencies, so storage grows with the number of transactions.

[Transactions](../../../crates/brew-ledger-slate/src/transaction.rs) use `SerializableSnapshot` and native MVCC. Pagination registers the entire prefix range. Concurrent publishers share a barrier through `await_durable` and use SlateDB’s periodic group flush. New views briefly take exclusive access to pin their sequence and may wait for outstanding flushes. Existing snapshots remain readable. Once polled, the background commit survives cancellation of the caller. Uncertain durability blocks new views until reopening and resolving the original TxnId. Concurrent retries resolve the winning decision.

The [filesystem adapter](../../../crates/brew-ledger-slate/src/fs.rs) stays private to the backend. Blocking directory operations run on Tokio blocking threads. Multipart uploads buffer parts until publication, increasing memory use for large objects. Resource admission and performance remain under evaluation.

#### M1.2c-3a · Writer exclusion and explicit takeover

`open` rejects a second writer. For a clean handoff await successful `close` before reopening. Give each Ledger a dedicated, non-overlapping prefix controlled by a trusted host.

- Local mounts with `PREFIX_LOCK` try to lock the directory inode exclusively on a blocking thread. Contention fails immediately, even for `takeover`. Never move or replace the directory externally or mix mount mechanisms. Process exit releases the lock. `ExpectCurrent` checks the SlateDB manifest writer epoch.
- Object backends publish `OWNER` by conditional create or CAS. It records a format version, reserved SlateDB writer epoch, free/active/initializing state and unique token to prevent repeated content-derived ETags. Incomplete initialization blocks opening and takeover. Clean close shuts down the database before conditionally releasing the original ETag and retaining the epoch. There is no timeout or heartbeat. Process exit, lost close acknowledgement and dropping a handle do not prove release.
- Invoke `SlateLedger::takeover(fs, prefix)` explicitly for recovery. Reserve one more than the larger of the stored reservation and manifest epoch. SlateDB uses `AssignIfGreater` to fence the previous writer and WAL. A stalled opener cannot retry with a higher epoch. Stop all older writers before migrating legacy object stores without OWNER. Never run mixed versions. Corrupt OWNER or incomplete initialization needs manual recovery. Never delete control objects to unlock a store.
- OWNER coordinates opening and releasing the prefix. The last ownership check is part of connection setup. Reserving OWNER does not complete the handoff. A previous writer can still confirm a durable transaction before SlateDB fences its epoch and WAL. The successor must recover that transaction and decision. Treat takeover as successful only after the new handle returns. Resolve uncertain commits on the successor by original TxnId.
- Normal reads, scans, transaction operations and commits do not fetch OWNER. They inspect local Ledger state and SlateDB's native close notification. SlateDB refreshes the writer manifest in the background (default interval one second) and can detect a fence during WAL publication. No additional heartbeat runs. A new mutation must pass native fencing and durable confirmation. An existing decision can be replayed without a new mutation.
- The old instance can serve stale metadata, including a missing decision, until it observes the fence. This window has no guaranteed upper bound during a pause or network failure. Route clients away from the old instance before relying on the replacement. Once closure is observed, reject new reads even on pinned views and transaction-local data. In-flight calls can overlap the handoff.

#### M1.2c-3b · Native GC and compaction

`SlateLedger` starts SlateDB’s [background collector](../../../crates/brew-ledger-slate/src/gc.rs) on create, open and explicit takeover. The 0.19 directory defaults check every 600 seconds with a minimum file age of 300 seconds. Compaction checkpoints default to 15 minutes and can continue to protect input SSTs. Age only determines eligibility. References and resource-specific safety boundaries govern deletion. Production exposes no retention override and disables clone detachment.

| Resource | Policy |
|---|---|
| Manifest and compaction metadata | Enable `boundary_files_enabled`. Advance each durable boundary by conditional write before deleting obsolete files. Failure to advance skips deletion for that resource. |
| Ordinary WAL and SST files | SlateDB checks recovery ranges, live references and compaction progress. |
| Zero-byte WAL fences | Set `wal_fence_options = None` to prevent a stalled writer from reusing a fenced position. |
| `OWNER`, `IDENTITY` and transaction decisions | Ownership and identity objects live outside the database directory. Both committed and conflicting decisions remain live keys without expiry. Decisions and fences keep consuming space as attempts and handoffs accumulate. |

Fault tests resume a writer after collection of its target manifest. The underlying conditional create can succeed again. SlateDB checks the durable boundary after writing and rejects that writer. A subsequent sweep removes the orphan. Successful completion of the administrative call does not establish success of every task. Verify boundaries, actual objects and reopened state.

Backend tests accelerate collection on isolated prefixes and verify physical manifest deletion and second-pass boundary CAS on local directories and MinIO. A local child exits immediately after its first deletion. The parent reopens and resumes collection. Zero minimum age applies only to controlled tests. These checks do not cover power loss, real cloud services or Cellar table GC.

#### M1.2c-3c · Ledger observations

During startup, pass the service registry to `MemoryLedger::with_metrics` or the `SlateLedger` constructors `create_with_metrics`, `open_with_metrics` and `takeover_with_metrics`. The original constructors leave observations off. One registry accepts one registration per backend. The host shares the resulting handles. A failed Slate open publishes no descriptors. Retire its registry when replacing a registered instance. The current contract does not support hot replacement in the same registry.

- Both backends use [LedgerMetrics](../../../crates/brew-ledger/src/metrics.rs) directly. `ledger.operations`, `errors` and `duration` count completed API calls by backend and operation. Latency uses whole microseconds capped at 60 seconds. A failed operation contributes both a completion and an error. Active views count live client snapshots and transactions. An unpolled commit has no outcome. A submitted Slate task records its outcome even if its waiter disappears. Its timer starts inside the task. `ledger.transactions` separates committed, conflict, verified replay and error. Conflicts are valid decisions.
- `ledger.fenced` records the first observation of native `Closed(Fenced)` per registered handle. An idle handle may only record it on the next call or close. `ledger.durable_wait` covers the native durability wait during publication. These intervals can overlap other calls. The [Slate adapter](../../../crates/brew-ledger-slate/src/metrics.rs) reads one native snapshot per collection and aggregates compactor workers. Fixed labels cover cache outcomes, entry kinds and GC resources. No keys, prefixes, attempts or worker IDs enter the registry.
- Enable [key operations](../../../crates/brew-filesystem/src/metrics.rs) with `with_metrics` on a local, memory or S3 mount before sharing it. Count completed primitives, errors including failed conditions, latency in nanoseconds and successful payload bytes. A composite operation can issue several primitives. The S3 HTTP counter includes probes and retries. Use interval deltas on a dedicated mount to measure amplification. Background maintenance can contribute to the same window. See the [measurements](../../perf/6-ledger.md).

#### M2.2 · Cellar encoding and catalog persistence

M1 Ledger provides generic keys, namespaces, snapshots, conditional transactions and decision lookup. `DatabaseId` isolates storage scopes. Database registration records, business indexes and their encoding remain outside M1.

M2.2a–d define [table metadata](cellar.md#cellar-metadata), commit, manifest and checkpoint encoding in `brew-cellar`. Verify recovery before managed catalog integration. Ledger stores opaque bytes.

M2.2e reviews logical models for databases, schemas, tables and views in `brew-catalog`. Define identity, naming conflicts, dependencies, lifecycle and transaction visibility. Distinguish SQL catalog objects, registration data needed for recovery and live attachments.

M2.2f derives persistence from the approved semantics. Separate durable facts from rebuildable state before selecting records, indexes, version compatibility and atomic update conditions. Introduce separate persistence types only where the mapping requires them. Keep SQL models out of the generic Ledger interface.

**M3.4 assembly**. In `brew-engine`, `DatabaseManager` opens and reuses an `AttachedDatabase` on demand. Detach releases only the runtime attachment. A private constructor dispatches by engine name. Cellar starts with managed `BrewCatalog` and will select `ObjectNativeCatalog` by property when standalone mode lands. Both use the same Cellar engine. Opening an unknown engine fails. Defer a separate factory and extension registry.

#### M1.3 · Conditional transactions and decision recovery

The [SlateLedger commit path](../../../crates/brew-ledger-slate/src/transaction.rs) writes the mutations, latest successful revision marker and success decision in one native transaction. On a failed condition or native conflict, discard the data transaction before conditionally recording rejection in a separate transaction. If a competing publisher records the decision first, wait for publication and compare the original intent. Only a successful data commit advances the Ledger revision.

| Observation | Caller action |
| --- | --- |
| `Some(Committed(r))` | Use the original revision r without publishing again. |
| `Some(Conflict)` | The transaction is terminal. Use a fresh ID for a revised plan after rereading. |
| `None` or lookup error | Retain the transaction ID and referenced files. Query again after recovery. If necessary, retry with identical ID, conditions, payloads and read dependencies. Never infer rollback. |

Local Unix process tests pause a child at three boundaries before the parent kills it and reopens the directory. F1 precedes native commit and must leave both mutations and decision absent. F2 follows native commit before the durability wait. The test disables periodic flushing and checks that the durable sequence is still below the commit sequence. F3 follows durable confirmation before the reply and must recover all mutations and the original decision. In general a crash during the wait may occur after persistence. Recovery allows only a complete commit or no commit. Process termination does not simulate physical power loss. MinIO separately exercises decision recovery across explicit takeover.

Local verification on Unix

```sh
cargo test --locked -p brew-ledger-slate --test ledger mixed_transactions_match_memory_and_local_slate
cargo test --locked -p brew-ledger-slate --lib transaction::recovery::crash_boundaries
```

**TODO · Decision retention**. Keep complete transaction records until retry deadlines, caller recovery progress and rejection of expired attempts are defined. Keep WAL flushing and publication locking unchanged.

### 1.4 Standalone protocol scope

Section 2 specifies conditional writes in `brew-filesystem`. Subsequent Head Log, lease, registry layout, checkpoint, 2PC file and GC protocols and fault cases belong to `catalog::object_native` inside `brew-cellar`. Standalone callers can operate without BrewDB or its Ledger.

## 2. Storage primitives, local durability boundary, and Store Contract (C1–C9)

### 2.1 Only two conditional-write primitives required

The entire metastore and data commit protocol requires no external database, ZooKeeper/etcd, or coordination service—only two conditional-write primitives from the target store:

1. **Create-if-absent (`put_immutable`):** Used for immutable log objects (`wal/` batches, `checkpoints/`, spilled `records/`), cross-table transaction decisions (`transactions/<id>/decision`), and new data files, Deletion Vectors, and blobs. S3 uses `If-None-Match: *`, GCS uses `ifGenerationMatch=0`, and a local directory writes a staged file then `link`s it into place. On failure (including transport errors), the caller reads the object back and accepts equal bytes (locally establishing file and directory durability before returning success).
2. **Compare-and-Swap on version (`CAS` / `If-Match` on ETag):** Used exclusively for the two mutable objects—each Head Log's `head` and `leases/*.json`. At open, **`probe_conditional_writes`** must run and refuse any store that accepts conditions while silently ignoring them (re-sending on dropped connections and reading back the dedicated probe object to detect whether an earlier write landed).

Key operational invariants:
- **A version never repeats:** Once `head` advances from version `V`, no subsequent write may produce `V`'s ETag again (otherwise a delayed CAS conditioned on `V` could apply). Because `commit`, `lease` generation, and `floor` strictly grow, `head` bytes never repeat.
- **Independent parallel uploads vs. Head CAS:** Data files, blobs, and spilled payloads upload concurrently with no single-writer funnel; ordering applies only to writes targeting the same key.

### 2.2 Local directory (`file://`) durability mechanism and guarantee boundary

Local directories execute the **exact same Head Log, Lease Fencing, Copy Rule, and recovery protocol** as object storage. Intended for development, testing, and single-node operation, a local directory promises **process crash/kill (`SIGKILL`) safety only—explicitly NO guarantee for OS crashes or power loss**:

- **Immutable create (`put_immutable`):** Write staged file → `sync_all` (`F_FULLFSYNC` on macOS) → `link` to final key → `sync_all` on parent directory. Bypasses mutable publication locks; equal-byte retries still establish file and directory durability before succeeding.
- **Mutable put / CAS (`head` / `lease`):** Persist the per-directory timestamp floor and sync the staged file before taking the publication lock. The lock stripe serializes version recheck and atomic rename. Sync the directory ancestry after publication.
- **Uncertain-write read-back barrier:** Local reads used to resolve uncertain writes sync the returned file descriptor and its directory ancestry before accepting a visible `head`.
- **No cross-medium commits:** When targeting object storage, every data file, DV, and blob referenced by a Head or Record is uploaded to the target `location` before commit; local disk is strictly a discardable cache.

### 2.3 Store Contract (C1–C9)

All backends (S3/GCS/Azure, `file://`, `mem://`) must satisfy the following 9 store requirements. Each requirement carries a conformance test plus a negative control wrapper (e.g., dropping conditions, reissuing versions, delaying writes, or losing unsynced writes) that must fail the test:

M0.4a defines asynchronous key operations on `FileSystem`. `LocalFileSystem::at` requires an exclusively managed Unix directory with flock, hard links and nanosecond mtimes. Each parent stores its timestamp floor and lock stripes under `.brew-fs`. Interrupted writes can leave hidden staging files. Dispatch blocking operations on I/O workers. `S3FileSystem` owns no executor. S3 compatibility tests cover MinIO only.

| # | The store must | Why required | Conformance verification |
| --- | --- | --- | --- |
| **C1** | Accept at most one concurrent create of a given name and permanently retain the winner's bytes | Immutable objects never change; safe concurrent batch sealing and unique 2PC decision | Multiple clients race to create one key across rounds: exactly 1 succeeds, others conflict, read returns winner's bytes |
| **C2** | Apply a write conditioned on version `V` only while the object is at `V`, accept at most one concurrent writer on `V`, and return the new version | Head CAS is the sole commit and ordering point | Concurrent CASes on `V` across rounds: exactly 1 winner per round; stale CAS refused; returned version conditions next CAS |
| **C3** | Enforce conditions rather than silently accepting and ignoring them | Otherwise acknowledged commits are silently lost | `probe_conditional_writes` at open; condition-dropping wrapper must fail C1/C2 |
| **C4** | Never reissue a previously seen version (ETag) for different bytes | Prevents a delayed CAS conditioned on `V` from overwriting a newer Head | Rewrite object with different bytes, then CAS on initial version: must be refused |
| **C5** | Evaluate delayed or retried conditional writes against the version at actual application time | Lost responses leave in-flight CAS copies | Proxy holds a CAS while a competing write lands, then releases it: stale CAS must be refused |
| **C6** | Return a succeeded write (or a newer one) to every subsequent GET | Missing referenced objects are hard errors, never empty results (I4) | After each succeeded write, a second client's GET returns that version or newer |
| **C7** | Answer `If-None-Match` with current version using `304` (empty body), and older version with full body | One-request warm polling | Conditional GETs with current vs. older versions return `304` and `200` respectively |
| **C8** | Set `LastModified` from the store's clock with inter-server skew within margin | GC compares Head and object ages on the store's clock without comparing host clocks | Sequential writes across clients never move `LastModified` backward beyond margin |
| **C9** | For local directories: preserve every returned write across a process crash | Acknowledged state survives restart | Process-kill suite: random `SIGKILL` between operations, reopen, every returned write is present |

> Note: GC requires only eventual completeness from `LIST` (an object missed by one listing is simply collected by a later sweep and never affects safety).

## 3. Storage layout (`cellar/v1/`) and encoding rules

### 3.1 Unified `cellar/v1/` storage layout

All databases and tables live under `<location>/cellar/v1/` using prefix-isolated, non-repeating object names:

```text
<location>/cellar/v1/
├── catalog/                                   # Name Registry: isomorphic Head Log (namespaces, DB/table folder map, SQL definitions & deps)
│   ├── head                                   # Mutable, CAS only
│   ├── wal/<first_commit>                     # 20-digit zero-padded immutable batch objects
│   └── checkpoints/<commit>                   # 20-digit zero-padded checkpoint
├── leases/
│   └── consumer-<slot>-<digest>.json          # Multi-table consumer-slot write-unit lease (and its -request.json handoff)
├── transactions/
│   └── <txn_id>/
│       ├── intent                             # Cross-table 2PC intent (native Cellar binary): participants, lease generations, deadline
│       └── decision                           # Cross-table 2PC unique decision (native Cellar binary, create-if-absent: Commit | Abort)
└── tables/
    └── <slug>-<uuidv7>/                       # Independent per-table folder and Head Log (recreate mints a fresh folder)
        ├── head                               # Mutable, CAS only: format, features, incarnation, commit, window, batches, floor, floor_checkpoint, newest_payload, lease
        ├── wal/<first_commit>                 # Immutable batch object (20-digit zero-padded, e.g., 00000000000000000041), raw record bytes in order
        ├── records/<commit>-<attempt>         # Spilled record payload (> 16 KiB), verified by BLAKE3 digest
        ├── checkpoints/<commit>               # Checkpoint with the complete manifest root
        ├── manifests/<uuidv7>                 # Shared immutable leaf
        ├── objects/blobs/<blake3>             # Content-addressed blobs for tables whose data path sits outside location
        ├── leases/
        │   ├── writer.json                    # Per-table writer lease (JSON)
        │   └── writer.json-request.json       # Polite handoff request (JSON)
        ├── dropped                            # Table drop marker (its store timestamp starts drop retention)
        └── data/
            ├── <shard>/<file_seq>.vortex      # Immutable file derived from FileSeq
            └── <table_id>/
                ├── deletions/
                │   └── delete_<uuidv7>.arrow  # Key/position Deletion Vectors (merged file with delete_sequence)
                ├── blobs/
                │   └── <uuidv7>               # Schema, table stats, NDV HLL sketches, cold stats/blooms, global dictionary blocks
                └── index/
                    ├── pk/
                    │   └── <file_id>.sst      # In-house 4 KiB-aligned immutable full-table PK LSM-SST (primary_key_lsm_v1, hosted in Head Log & Checkpoint)
                    └── sec/
                        └── <index_id>/
                            └── <file_id>.idx  # Optional secondary/skipping segments (e.g., 64-bit 3-gram signature segments)
```

Naming invariants:
- **20-digit zero-padded commit numbers:** Commit numbers in `wal/<first_commit>` and `checkpoints/<commit>` are zero-padded to 20 digits so lexical order equals numeric order.
- **Non-repeating, host-agnostic names:** Object keys derive from commit numbers, `cas_nonce`, `FileSeq`, or `uuidv7` and never embed hostnames, PIDs, or local paths.
- **Future owner prefix for concurrent writers:** When multiple write units create objects concurrently on one table, names include `<kind><unit>.<generation>` so distinct units or generations never collide.
- **Relative placement path:** Tables inside `location` store `tables/<slug>-<uuidv7>/data` relative to `location` and resolve against the open URL so copied or relocated storage remains self-contained.

### 3.2 Encoding specification (native Cellar binary + JSON Lease)

| Object class | Encoding | Evolution and validation rules |
| --- | --- | --- |
| `head`, Record, `wal/` Batch, Checkpoint, `transactions/<id>/{intent,decision}` | **Native Cellar binary** | Share encoding primitives across object-specific layouts. Preserve original record bytes in Head and Batch and copy them unchanged when sealing. Sort map entries, exclude floating-point protocol fields and distinguish zero from absence. Reject unknown formats, required reader features or Actions (I11). Enforce new write constraints during record construction so `apply` can replay historical logs and checkpoints. |
| `leases/*.json`, `<lease>-request.json` | **JSON** | Human-readable for operational diagnostics; holds instance identity, process ID, lease `generation`, handoff target, and request ID |

**Per-table format evolution (`format` + `features`):**
- `head.format` specifies the base encoding version for Head, Records, and Batches.
- `head.features` lists required named features beyond `format`: protocol built-in **`newest-payload`** (indicating the Head may inline the newest spilled record's payload), alongside BrewDB features (such as **`vortex_brew_ext_v1`**, **`primary_key_lsm_v1`**, and **`global_dictionary_v1`**, detailed in [cellar.md](cellar.md) Sections 2–5). Any reader or writer lacking a listed feature fails closed immediately so an older build cannot silently drop fields on its next CAS.

## 4. Head, write path, Copy Rule, and uncertain writes

### 4.1 Head fields

`head` is the sole metadata object mutated by CAS in a Head Log; its encoded size excluding `newest_payload` is strictly bounded by `H = 128 KiB`:

| Field | Meaning | Why it exists |
| --- | --- | --- |
| `format` | Encoding version of the Head, Records, and Batches | Unknown versions are refused fail-closed (I11), and all sealers emit byte-identical batches |
| `features` | Named features used beyond `format` (e.g., `newest-payload`, `vortex_brew_ext_v1`) | Semantic additions fail closed on older builds without bumping `format` (I11) |
| `incarnation` | Random 16-byte ID fixed at log creation | Prevents a recreated table under the same name from mixing with prior objects or attempts |
| `commit` | Dense commit number (`CommitNumber`) of the newest accepted record | Uniquely names current state for polling, recovery, and GC |
| `window` | Newest accepted records ending at `commit`, oldest first, as original raw bytes | Enables 1-GET warm polls and 2-RTT commits under budget `H` |
| `batches` | Last commit number of each sealed batch in order, covering `floor + 1` to `window` first commit `- 1` | Variable-length batches cannot be derived arithmetically; cold open fetches exact listed keys without `LIST` |
| `floor` | Commit number of the newest published Checkpoint | Cold-open starting point and GC log reclamation boundary, updated atomically with commits |
| `floor_checkpoint` | BLAKE3 digest of `checkpoints/<floor>` | Defeats a fenced writer's delayed upload recreating a deleted checkpoint with different bytes |
| `newest_payload` | Inline copy of the newest spilled record's payload (when `<= 4 MiB`, outside `H`) | Lets `records/<commit>-<attempt>` upload concurrently beside the Head CAS (saving 1 RTT); next Head must ensure the object exists first |
| `file_seq_high_water` | Largest reserved file number on a table Head, initially zero | Fence by lease and CAS against the previous value. A reservation alone changes the Head version and bound without advancing commit or seq. Subsequent writes preserve the latest bound. |
| `lease` | Generation (`LeaseGeneration`) of the primary writer lease | One takeover CAS bumps `lease` and fences every stale writer immediately; maintenance/concurrent-writer unit generations live in table state |

Each record carries `cas_nonce`, the writer's `lease` generation, and its payload (Cellar Actions, Guards, and the relative key, length, and BLAKE3 digest of every referenced blob). Per-table `seq` high-water marks, unresolved `Prepare` reservations, and source positions live in table state rather than top-level Head fields so the Head does not grow with partitions or transactions.

The standalone backend uses a private `cas_nonce` for each physical conditional write and keeps it stable on identical resends. Prepare and Resolve share a logical Cellar `txn_id` but require separate evidence of publication.

### 4.2 Complete protocol constants

All values below are internal protocol constants (not user-facing tuning knobs):

| Constant | Meaning | Value |
| --- | --- | --- |
| `H` | Head byte budget excluding `newest_payload` | **128 KiB** |
| `B`, `K` | Batch byte budget and record-count limit | **64 KiB**, **64 records** |
| `R` | Largest record inline/spill boundary | Max **32 KiB**; payloads **`> 16 KiB`** spill to `records/<commit>-<attempt>` with BLAKE3 digest |
| `Newest payload bound` | Largest spilled payload also carried inline in committing Head | **4 MiB** |
| `M` | Head overhead outside `window` (fixed fields + batch index up to **1,024** entries) | Derived; config validation enforces **`R <= B`** and **`H >= B + R + M`** |
| `Checkpoint cadence` | Sealed batches above `floor` before triggering background Checkpoint | **8 batches** (or half max batch index if smaller); backpressure if lagging **32 batches** |
| Manifest leaf uploads | Concurrent new leaf writes before root publication | **32** (object store), **2** (local directory) |
| `Log retention` | Retention of log objects (batches, spilled records, old checkpoints) past `floor` | **10 min** (on store `LastModified`) |
| `T` | Retention of retired data files, Deletion Vectors, and blobs | **1 h** (GC waits **`T + T/12`** to cover clock-rate drift) |
| `S` | Replica view lag: replica queries observe every commit acknowledged at least `S` earlier | Default **1 s** (`S = 0` for strict linearizable reads), counted from confirming GET's send time |
| `G` | Head-read deadline (`HEAD_CONFIRM_DEADLINE`) | **10 s**, counted from confirming GET's send time |
| `Evidence horizon` | Retention of accepted `cas_nonce`s in Checkpoints | **1 h** (measured on store time of the batch that first carried the record) |
| `Lease duration` | Writer lease duration and renewal cadence | **30 s**, renewed every **`1/3`** (**10 s**); writer gate closes **`1/12`** (**2.5 s**) early |
| `READ_BACK_WAIT` | Maximum time catalog reads on the writing node block awaiting unknown-outcome resolution | **1 min** |
| `2PC Coordinator deadline` | Coordinator retry deadline to record a cross-table `commit` decision | **60 s** |

### 4.3 Write path and Group Commit

Writes accumulate in the writer's Mem-tier buffer and become durable in one remote commit at the next acknowledgement point (SQL `COMMIT`, streaming source position, freshness or buffer bound). `Writer::prepare_group` folds pending payloads waiting behind an in-flight CAS into a single record (Group Commit) so throughput scales with group size while any commit waits behind at most one prior CAS.

```mermaid
sequenceDiagram
    autonumber
    participant C as SQL Client / Source
    participant W as Writer (Cellar)
    participant M as In-Memory State / Mem-tier
    participant S as Target Location

    C->>W: DML bursts / INSERT / UPSERT
    loop buffer until acknowledgement point
        W->>W: allocate per-table seq
        W->>M: publish locally (Mem-tier, deletion index, PK index)
    end
    Note over W: Acknowledgement point (SQL COMMIT / source checkpoint / threshold)
    opt Insufficient reserved file numbers
        W->>S: Fenced Head CAS to reserve a fresh FileSeq range
        S-->>W: Confirm new Head version before issuing IDs
    end
    W->>S: Parallel PUT data/<shard>/<file_seq>.vortex, deletions/delete_<uuidv7>.arrow, blobs/<uuidv7>
    W->>W: Evaluate guards locally against state at Head version V (incl. seq monotonicity)
    opt window exceeds H or count budget
        W->>S: Ensure oldest final batch wal/<first_commit> exists (put_immutable)
    end
    W->>S: CAS PUT head (If-Match: V) with window + new record (+ concurrent newest_payload object if spilled <= 4 MiB)
    alt 200 OK (Accepted)
        S-->>W: new ETag
        W->>M: state.apply(&commit) & mark committed
        W->>C: Acknowledge SQL COMMIT / source position
    else 412 or transport error (Ambiguous!)
        W->>S: GET head & resolve cas_nonce via PreparedAttempt
        Note over W: Single writer: fenced or resolve/resend<br/>Concurrent writers: check guards/footprints & retry
    end
    W-->>S: Background: seal final batch wal/<first_commit>, stage checkpoints/<commit> (published on next CAS)
    Note over W,S: NEVER acknowledge client or source before Head CAS succeeds (I2)
```

Key write-path rules:
- **Never acknowledge before Head CAS succeeds (I2):** Uploaded files or buffered changes never justify acknowledging a SQL `COMMIT` or streaming source position.
- **`newest_payload` concurrent-upload guard:** When a spilled payload is `> 16 KiB` and `<= 4 MiB`, it rides in `head.newest_payload` while `records/<commit>-<attempt>` uploads concurrently beside the CAS (eliminating 1 RTT). Before preparing the next Head, whichever writer proceeds (same writer or takeover writer) must ensure the spilled object exists—materializing it from `head.newest_payload` if the concurrent upload failed—before publishing a Head without `newest_payload`.

### 4.4 The Copy Rule

Every record above `floor` that is no longer inline in `window` must exist in an immutable batch listed in `head.batches`, and that batch must exist before `head` stops carrying the record. All six sub-rules are mandatory (each verified by a negative control in protocol model checking):

1. **Deterministic cut:** The batch beginning at `window`'s first commit `a` ends at `c = min(a + K - 1, largest c where raw bytes of records[a..=c] <= B)`. The cut depends solely on immutable records `a..`, never on which Head a sealer observed.
2. **Seal only final batches from an observed Head:** Batch `a..=c` is **final** only once an observed Head holds record `c + 1` inline or reaches `c = a + K - 1`. **Never seal from a planned, unpublished Head**, lest racing sealers write a losing proposal under the same batch name.
3. **Anyone may seal:** Any writer or maintenance node observing a final batch may create `wal/<a>` via `put_immutable`; every valid sealer produces byte-identical content.
4. **Drop only after the batch exists, and list the exact dropped range:** Only after confirming `wal/<a>` exists may the Head CAS drop `a..=c` from `window` and append `c` to `batches`.
5. **Raw-byte budgets without re-encoding:** `B` and `H` measure original encoded record bytes; sealers copy raw bytes verbatim.
6. **`floor` moves only to batch boundaries; Checkpoints bound the batch index:** `floor` always advances to a sealed batch end `c` so every batch is wholly live or wholly reclaimable. Background checkpointing every 8 sealed batches (with backpressure at 32 batches behind) keeps `batches` far below its 1,024-entry cap.

### 4.5 Uncertain writes protocol

Every failed Head CAS—**including `412 Precondition Failed`** (since HTTP/object-store clients may retry after 5xx and fail their own precondition)—is ambiguous. Every record fixes a unique `cas_nonce` before sending and retains its `PreparedAttempt` (exact encoded bytes + original condition `V`). Every failed CAS must resolve from the Head to **`accepted`**, **`rejected`**, or **`unresolved`**:

| Head observed on read-back | Resolution and mandatory action |
| --- | --- |
| `head.commit > n`, and commit `n + 1` (in `window` or a listed batch) matches our `cas_nonce` | **`accepted`:** Commit landed; apply locally and acknowledge |
| `head.commit > n`, and commit `n + 1` holds another `cas_nonce` | **`rejected`:** Attempt definitely lost; safe to re-plan a new attempt |
| `head.commit == n` and ETag is still `V` | **Idempotent Resend only** using the exact `PreparedAttempt` (same bytes, same `If-Match: V`); if `PreparedAttempt` is absent, treat as `unresolved`; a failed resend is equally ambiguous and resolves from the Head again |
| `head.commit == n` with ETag different from `V` (e.g., takeover raised `lease`) | **`rejected`:** Version `V` can never hold again |
| Commit `n + 1` is below `floor` | **`accepted`** if the `floor` Checkpoint's Attempt Evidence still names our `cas_nonce`, else **`unresolved`** (never `rejected`) |
| Head unreadable (timeout or store error) | **`unresolved`:** Retry reading the Head later; never resend or send a new attempt meanwhile |

Five invariants:
1. **Parallel idempotent resend:** If an initial CAS has no answer after **2 s**, read the Head and while it remains at `V`, resend the identical `PreparedAttempt` alongside the first in-flight copy, up to **3 concurrent copies**; a Head GET unanswered after **5 s** counts as unreadable. At most one copy lands on `V`.
2. **Never send a new attempt before confirmed `rejected`:** Issuing a new `cas_nonce` while the Head is unreadable, after a failed resend, or while `unresolved` can apply an acknowledged write twice (violating I5).
3. **Evidence Horizon (1 h):** Checkpoints retain accepted `cas_nonce`s with the store timestamp of the immutable batch that first carried them, pruning entries older than **1 h** to bound checkpoint size. Beyond the horizon, absent evidence resolves to `unresolved` (never `rejected`), making any horizon safe.
4. **Background convergence and `READ_BACK_WAIT`:** While `unresolved`, log **`commit outcome unknown`**, stop accepting new writes on that table, withhold client/source acknowledgement, and converge in the background: if read-back confirms acceptance at the same commit and generation, resume cleanly; otherwise (including still at `V`) **reopen and take over the log at a new lease generation**, fencing any in-flight copy of the attempt before replaying committed state. Meanwhile, catalog reads on the writing node block for up to **`READ_BACK_WAIT = 1 min`** (failing on timeout) so no caller reads stale state and blindly retries a landed commit.
5. **Zero data loss:** Because an `unresolved` attempt was never acknowledged, a takeover owner resumes cleanly from committed state and replays remaining source/client work.

## 5. Ownership, lease fencing, and multi-instance sharing

### 5.1 Write-unit leases and `-request.json` polite handoff

- **Write units:** A standalone table uses `tables/<slug>-<uuidv7>/leases/writer.json`. Multiple tables sharing one replication consumer slot share `<location>/cellar/v1/leases/consumer-<slot>-<digest>.json`, and the slot holder must also hold every member's own `leases/writer.json` (all-or-none, preventing split writes when instances disagree on grouping).
- **Takeover sequence:** A new owner CASes the lease JSON to `generation = g + 1` (above every observed member Head's `lease`), then CASes every member table's `head.lease` to `g + 1`. Data writes open only after every member Head is taken over.
- **Polite handoff (`<lease>-request.json`):** A requester writes `<lease>-request.json` naming its request ID and the holder it asks. On its first check in a new generation, a holder marks pre-existing requests handled without yielding; for new requests it hands over the lease at a commit boundary, naming the requester as target. Requests are withdrawn on cancel or graceful shutdown.

### 5.2 Safety rests solely on Head `lease` generation (never clocks)

- **Head generation is the fencing authority:** Lease JSON coordinates who should write (availability and avoiding thrashing); safety comes exclusively from `head.lease` generation. Every committer (including background stats, compaction, and cold promotion) carries the generation, so a takeover CAS makes every stale writer's next CAS fail immediately, discarding its unacknowledged buffer.
- **Immediate same-identity restart takeover (at most once per process per lease):** Leases record instance identity and process ID. The first time a process decides on a lease path, if it sees a live lease owned by the same instance identity under a different process with no handoff target, it takes over immediately without waiting 30 s for expiry (fast pod restart). If the prior process is a misconfigured live duplicate, it sees the lease change on next renewal, recognizes it has already seen that lease, stands by, and logs a duplicate-identity alert—taking over **at most once per process per lease path** prevents flapping while guaranteeing only one ever commits.
- **Writer's gate and renewal during slow loads:**
  - Leases last **30 s** and renew every **`1/3` (10 s)** starting immediately upon acquisition—**continuously throughout startup and slow log loads**, so a slow load never lapses a healthy lease.
  - The writer serves its own state and accepts writes only while its gate is open, timed from each renewal's send on a monotonic clock that **keeps counting through host suspend**, closing **`1/12` (2.5 s) early** to cover clock-rate differences. Past the gate, writes fail naming the writer.
- **Per-unit fencing for maintenance and concurrent writers:** `head.lease` remains the primary ingest writer's generation; maintenance units and concurrent source-partition units hold their own leases with their current generations stored inside table state. A turnover commits a generation bump to the Head, fencing only that unit's stale holder.
- **`catalog/` Name Registry coordination:** The Name Registry is its own write unit. Table creation commits conditionally only while the table name maps to no folder and registers only the folder it created; a create fenced by a registry handoff restarts in a fresh folder while the unnamed folder ages out.

## 6. Readers, consistency model, and dual numbering (`commit` vs `seq`)

### 6.1 Cold open, warm polling, and fail-closed error semantics

- **Two dependent rounds on cold open.** Read the Head, then fetch the floor checkpoint and listed batches in parallel. Replay batches and the window to recover the root and pending changes. Queries fetch leaves and blobs on demand.
- **Warm polling via conditional GET:** Replicas poll `head` with `If-None-Match`; unchanged heads return `304` with zero body, while changed heads return `200` with the new `window` (fetching any missed listed batches in parallel). Queried tables refresh in the background every **`S/2`**, costing ~2 Head GETs per `S` regardless of query QPS. The writer never polls its own tables.
- **Timers always start at GET send time:** Replica view lag `S` (`std::time::Duration`, default `1 s`, canonicalizing `Duration::ZERO` to `Linearizable`; write-statement reads enforce `S = 0`), head-read deadline `G = 10 s`, and query data retention `T = 1 h` (`brew-cellar::Snapshot` enforces `T > max(S, G)` and expires at `now >= deadline`) are **strictly measured from when the confirming `GET head` was sent** (never from response arrival), preventing a stalled response from making an old Head appear fresh.
- **Primary-Key LSM-SST switching and schema widening:**
  - When following a new version, replicas atomically adopt the committed L0/L1+ PK LSM-SST run list from `TableState` (updated via Head Log `AddPkSst`/`ReplacePkSstRuns` and Checkpoints) together with the file list, schema, and statistics; SST Filter/Index/Data blocks load lazily through the shared `BufferManager` S3-FIFO cache without blocking on full index preloading.
  - Replicas adopt widened schemas (added column, widened type, relaxed nullability) automatically and refuse incompatible changes until reload; already-planned queries project by column name with checked casts.
- **Missing referenced objects are explicit errors (I4):** Any missing or unreadable Batch, Checkpoint, manifest leaf, spilled payload, Data File, Deletion Vector, or Blob fails with a typed error (`DataFileError::Missing` / `DataFileError::Unreadable` / `Corruption`) and **never returns partial or empty rows silently**. A cold open that hits a log object reclaimed after `floor` moved restarts cleanly from the newer Head, never mixing generations.

### 6.2 Dual numbering separation (`commit` vs `seq`)

| Dimension | Commit number `commit` (`CommitNumber: u64`) | Sequence number `seq` (`SequenceNumber: i64`) |
| --- | --- | --- |
| Counts | Every accepted Head Log record (data, maintenance, schema changes, `Resolve`) | Data mutations (append draws 1; upsert draws a delete `seq` and a higher insert `seq`) |
| Density | **Dense** (exact `+1` per accepted CAS) | **Sparse** (a crashed buffer leaves a gap) |
| Scope | Per Head Log (per table or `catalog/`) | Per table (independent allocator and high-water mark) |
| Assigned by | The Head CAS that accepts the record | The writer's table allocator while buffering |
| Primary uses | Naming log states, `wal/` batches, checkpoints, `floor`, polling, exact `n + 1` uncertain-write lookup, local cache-release pins | Row visibility, Deletion Vectors, compaction/bake cutoffs, high-water enforcement |

Core invariants:
- **Per-table strict monotonicity:** Within each table, every `seq` in a newly accepted record must strictly exceed every `seq` in earlier committed records (`AdvanceSeq` moves strictly forward), keeping cross-key cutoffs aligned with commit order.
- **Maintenance draws zero `seq`:** Compaction, bake, and cold promotion outputs inherit their inputs' `seq` ranges and record the committed cutoff they applied without drawing a fresh `seq` (avoiding collision with lower buffered `seq`s and separating maintenance/schema states cleanly by `commit`).

## 7. Cross-table transactions (2PC), consistency boundary, and `brew-txn`

### 7.1 Single-table and cross-table two-phase commit (2PC)

- **Single-table transaction:** Encoded as **one atomic record** on that table's Head Log, ordered and accepted by a single Head CAS.
- **Multi-table transaction across tables:** Executed via 5-step 2PC over `transactions/<id>/{intent,decision}` and each participant's Head Log:

1. **Write Intent:** The coordinator writes `transactions/<id>/intent` (native Cellar binary) listing every participating table, the lease `generation` it holds on each, and its deadline (internal constant **`60 s`**).
2. **Per-table `Prepare`:** Under the lease generation named in `intent`, the coordinator CASes a `Prepare` record onto each participant's Head. Acceptance requires the record's guards to hold and **no unresolved `Prepare` with an intersecting footprint**. While unresolved: ① the footprint remains **reserved**, rejecting intersecting writes or `Prepare`s (`Resolve` does not re-evaluate mutable guards); ② prepared actions remain invisible to readers; ③ maintenance delete-clearing cutoffs on that table are capped strictly below the `Prepare`'s lowest `seq` (Cutoff Cap); ④ referenced files/DVs/blobs are protected from GC and orphan sweeps, and Checkpoints persist unresolved `Prepare`s.
3. **Unique `Decide` (`create-if-absent`):** Once every participant accepts `Prepare`, the coordinator writes `transactions/<id>/decision = Commit` via `put_immutable`. If `Commit` is not confirmed before the `60 s` deadline, the coordinator abandons in-flight attempts and records `Abort`; any process may record `Abort` after the deadline or once every participant's Head `lease` has advanced past the intent's generation (guaranteeing no further `Prepare` can land). `create-if-absent` ensures exactly one outcome.
4. **Per-table `Resolve`:** The coordinator or any recovery process reads `decision` and writes a `Resolve` record onto each participant (**no lease-generation guard**; accepted iff an unresolved `Prepare` with matching `txn_id` and footprint exists, exempting only that `Prepare`'s own reservation). **`Resolve` copies the decision into the table's log so readers never consult `decision`**, preserving deterministic log replay (I6, I8).
5. **Cleanup (`intent` first, then `decision`):** Once every prepared participant resolves and no `Prepare` remains in flight, delete **`intent` first, then `decision`**. The coordinator **may report a read `decision` only while `intent` still exists**—if `intent` is gone, another process already finished the transaction and a late `Commit` landing afterward must never be misreported as committed; the coordinator returns **`outcome unknown`** (instructing the client to check visible state before retrying).

> **CRITICAL · Consistency Boundary (No Cross-Table Atomic Snapshot Isolation)**
> - Cross-table 2PC strictly guarantees **write-side atomic commits (all-or-nothing, Invariant I6)** and full internal consistency per table.
> - **This architecture explicitly does NOT provide cross-table atomic snapshot isolation.** Each table's changes become visible independently as its own Head Log commits `Resolve`; concurrent readers during the brief resolution window may observe Table A updated while Table B still shows its prior version.
> - No document, API, or acceptance test may promise single-database cross-table snapshot isolation or atomic cross-table read snapshots. If cross-table atomic reads are ever needed for tightly coupled tables, **co-locating those tables on one shared Head Log** (trading per-table CAS throughput) or introducing a global `(table, commit)` consistent frontier vector remains an explicit future trade-off.

### 7.2 `brew-txn` generic traits and two-layer session state machine

A session owns a separate `TransactionContext`. One `MetaTransaction` manages each transaction with one stable `brew_txn::TxnId`. M1.4 implements the `brew-txn` contract. M3.4 integrates Session. Background work can use the database protocol directly.

- **Database protocol**. Open a transaction on first access through its `TransactionManager` and reuse it by `DatabaseId`. Async commit and rollback consume the database `Transaction`. A recreated manager can resolve the original `TxnId` after restart. Ledger is an integration test backend only. Evaluate generic DDL participation in M2.2f.
- **Write boundary**. Multiple databases may be read without a shared cross-database snapshot. Engine declares access before mutation. A second persistent writer triggers full rollback. Session temporary writes do not occupy the persistent slot. Database implementations own atomic multi-table writes.
- **Session state**. `SessionState` covers `Idle`, `InTransaction` and `Failed`. Autocommit ends each statement. In an explicit transaction, parsing, binding, execution errors or cancellation after Engine accepts SQL trigger immediate abort and cleanup. Keep the failed state until rollback or commit acknowledgement. The latter must report that nothing committed. Framing and authentication failures before statement admission leave session state unchanged.
- **Transaction state**. `TxnState` moves from `Active` to `Committing` and then `Committed` on success. Rollback passes through `Aborting` to `Aborted`. A definitive write conflict or constraint rejection moves directly from `Committing` to `Aborted`. Fencing alone cannot establish rejection. An uncertain commit enters `OutcomeUnknown`. Retain the writer and transaction identity after a lost reply and resolve by original ID. Missing decisions and lookup errors never establish rollback.

**Commit and cleanup**. Commit the sole persistent writer before publishing session temporary changes. At most one temporary database may be written. Roll back read handles to release their views. Report temporary or cleanup failures separately after a confirmed persistent commit. There is no atomic commit across databases.

**Cancellation and recovery**. Dropping the waiter does not undo a commit in progress. The session keeps pending work and the caller must resume waiting to finish cleanup. Once submitted, the backend must complete the operation or support decision lookup. Save writer and transaction IDs before starting another transaction. The restart test passes transaction IDs through an external test file and opens local SlateLedger in another process to distinguish success, conflict and no decision. M1.4 does not add a session recovery log.

## 8. Concurrent writers and maintenance beside the writer

Beyond the single-writer path, the protocol natively supports **maintenance beside the writer** and **concurrent writers** without requiring users to declare a static write layout:

### 8.1 Maintenance beside the writer and 4-class lost-race classification

Background compaction, bake, and cold promotion lease deterministic file sets (with per-unit generations stored in table state) and race the ingest writer on the Head via file-level `ReplaceFiles` (drawing zero `seq` so ingest buffers stay valid). A losing writer checks the winning records and classifies the race into four outcomes:

- **`compatible`** (retry unchanged), **`rebasable`** (transform actions, e.g., remapping position deletes onto compaction outputs), **`retryable`** (re-plan against new Head), or **`incompatible`** (report conflict).

| Mine \ Theirs | Append | Keyed Write | Maintenance (replacing files) | Position Delete |
| --- | --- | --- | --- | --- |
| **Append** | Commute (`compatible`) | Commute | Commute | Commute |
| **Keyed Write** | Commute | Blind upserts commute (later `seq` wins); read-dependent writes are `retryable` | Commute (outputs inherit input `seq` ranges) | Commute |
| **Maintenance** | Commute | Commute | Conflict iff input files intersect | `retryable` (`applied_deletes` guard refuses & re-plans); later `rebasable` (remap row positions) |
| **Position Delete** | Commute | Commute | `retryable` (live-target check refuses & re-plans); later `rebasable` (remap `(input, row) -> (output, row)` keeping `seq`) | Commute |

### 8.2 Key Footprints, serializable read-dependent writes (I12), and lost-race `seq` restoration

1. **Hierarchical Key Footprints (cheapest first):** ① PK hash buckets → ② per-file key-column `min/max` → ③ sorted **64-bit key digests** merged linearly in `O(n + m)` (small lists inline in the Record; large lists stored as a blob counted against `H` by reference only; collisions cause only false conflicts, never missed conflicts).
2. **Serializable read-dependent writes (Invariant I12):** `UPDATE ... WHERE`, `DELETE ... WHERE`, `INSERT ... ON CONFLICT`, `INSERT ... SELECT`, and multi-statement `BEGIN ... COMMIT` record a read footprint (looked-up keys including absent ones + scanned predicates and aggregates). On a lost race, validate against **every** record committed since the snapshot: conflict if any winner wrote a written/looked-up key or modified a row matching a predicate before (old snapshot) or after (winner's new rows) the change. Conflict-free races retry under the `seq` rule; conflicts re-run on the new Head up to a bounded retry count (non-deterministic predicates conservatively conflict with any table change).
3. **Lost-race `seq` restoration (two options):**
   - **Option A (Buffer Shift, default preferred):** For each table touched by a winner, uniformly shift all buffered `seq`s (Mem-tier segments, PK OCC stamps, deletion-index tombstones, pending record metadata) above the winner's high-water mark atomically under the local publish lock, preserving intra-window order (non-uniform renumbering violates I9).
   - **Option B (Eager Coalesce & Stamp-at-Commit):** Track affected keys and latest inserted rows in the buffer overlaid on committed state and stamp final `seq`s once after CAS succeeds (adopted if benchmarks show large-window shift cost rivals a remote retry RTT).
4. **Randomized backoff and Group Commit:** Concurrent writers sharing a Head must combine **randomized backoff** with **Group Commit** to prevent starvation and extreme tail latency under contention.

<a id="sql-catalog"></a>

## 9. `brew-catalog` namespaces, dependencies, and atomic DDL

### M2.2e · Logical catalog

[Entries](../../../crates/brew-catalog/src/entry.rs) belong to one database. A `DatabaseEntry` records the registration name, `DatabaseId`, version, engine and properties. The engine validates configuration at open. Detach releases the runtime instance and preserves registration. Recreation requires a new ID. Schemas, tables and views share a `CatalogEntry` with an `ObjectId`, name and definition version. Versions start at one. Replacement and rename preserve identity and advance one version without wrapping. Ledger revision, SQL definition version, Cellar commit number and table schema ID advance independently.

A managed native table uses identical UUIDv7 bytes for its SQL `ObjectId` and Cellar `TableId`. Derive the columns and primary key of a `TableEntry` from pinned `TableMetadata`. Both domains share [Column and ColumnId](../../../crates/brew-common/src/schema.rs). Cellar owns history and the allocation bound. Rename and reorder preserve column IDs. Recreation needs a fresh column ID. Ordinary writes and file rewrites leave the SQL definition version unchanged. Immutable entries can be shared while transactions determine visibility. Future SQL write defaults bind by column ID. Cellar supplies initial defaults for missing historical columns.

[Catalog](../../../crates/brew-catalog/src/catalog.rs) extends `TransactionManager`. The caller declares access through `TransactionContext` and passes the enlisted database transaction to catalog operations. Each resolved component preserves its spelling and uses ASCII lowercase for lookup. Embedded dots are literal. Reject a Cellar projection if distinct literal column names collide under SQL lookup. Schema names are unique per database. Tables and views share one namespace per schema and a single `get_relation` lookup. Replacement checks the binding, ID, kind, parent and version. Rename requires a vacant destination. Only empty schemas may be renamed or dropped in this slice.

A `ViewEntry` stores SQL text and deduplicated database-local relation IDs. Creation and replacement check for missing references and cycles. Remove dependents before dropping their targets. Rename preserves dependency IDs. A future binder must verify those identities on rebind and fail if it cannot confirm them, even if the original name exists again. The [contract tests](../../../crates/brew-catalog/tests/catalog.rs) use an in-process transaction fixture for read-your-writes, rollback, old readers and competing commits. The fixture only exercises interface semantics.

### M2.2f · Managed integration

One `Arc<BrewCatalog>` supplies SQL `Catalog`, storage `CellarCatalog` and database `TransactionManager` interfaces. The engine coerces the same instance to the trait object each caller needs. Other SQL catalogs need no Cellar interface. The standalone name registry manages only its own directory.

SQL DDL stages directory, dependency and Cellar changes in the enlisted transaction. Never invoke an independently publishing Cellar method inside this transaction. Both entry points share the underlying validation and commit path. Coalesce multiple edits per key into one Ledger operation while preserving original read dependencies and revision conditions. Publish directory and table changes together. Resolve unknown outcomes under the original transaction identity. This design makes no cross-table data snapshot guarantee.

### Subsequent name resolution and publication rules

1. **`CatalogNamespace` groups and stable `UUIDv7` IDs:** Six mutually isolated namespace groups per schema (tables/views, scalar/aggregate/window functions, table functions, indexes, sequences, types). Dropping and recreating any object by name mints a fresh `UUIDv7`, preventing stale dependencies from rebinding by name.
2. **Three-level resolution and `search_path`:** Unqualified names check session `temp` → `search_path` → current DB default schema → `system` views (unqualified `CREATE TABLE` always targets `search_path[0]`). Two-part `x.orders` enforces strict ambiguity checking (if `x` matches both an attached DB and a schema, immediately fail with `ErrorKind::Binding` requiring a 3-part name). Three-part names bypass `temp` and `search_path`.
3. **Dependencies and prepared-statement invalidation (`ResolutionFingerprint`):** Reverse dependencies persist in Ledger so destructive DDL validates or cascades atomically. Before executing a cached prepared statement, the session checks both bound `(ObjectId, entry_version)` and the resolution fingerprint of every 1-part/2-part reference, rebinding immediately upon `search_path` changes or temporary-table shadowing.
4. **Atomic DDL.** Managed publication checks name availability, expected object identities and table versions in one Ledger transaction that publishes both SQL catalog and Cellar changes. Standalone publication uses the registry, table logs and cross-table 2PC described above.

## 10. Protocol invariants (I1–I16) and model-checking / fault-injection verification

### 10.1 Core protocol invariants (I1–I16)

Protocol models, deterministic simulations, and fault-injection suites cite the following 16 invariants by number:

| # | Protocol invariant |
| --- | --- |
| **I1** | Each Head version is followed by at most one accepted record, so each `commit` number maps to exactly one record |
| **I2** | Nothing (SQL `COMMIT` or source position) is acknowledged unless the record covering it is accepted (Head CAS succeeded) |
| **I3** | No record carrying a lease `generation` older than the Head's `lease` is accepted |
| **I4** | No object referenced by current state, an unresolved `Prepare`, or any state within retention `T` is deleted; a missing referenced object is always an explicit error, never an empty result |
| **I5** | Resolution of an uncertain write never reports `accepted` for a rejected attempt or `rejected` for an accepted one; `unresolved` is always permitted |
| **I6** | A cross-table 2PC transaction takes effect in all participating tables or in none, and the state at each `(table, commit)` depends solely on that table's log records up to `commit` |
| **I7** | A query starting from a Head confirmed within staleness bound `S` reads that state consistently for at least `T - max(S, G)`; afterward it returns its rows or an explicit error, never wrong rows |
| **I8** | Replay is deterministic: applying identical records yields identical state, each `commit` uniquely names one state, and a Checkpoint at `commit = n` equals replaying records `1..=n` (including derived collections such as the PK index) |
| **I9** | Per key within a table, visibility follows commit order: valid rows require `row_seq > 0`, a later accepted write wins, and snapshot-pruned deletes hide every version with `row_seq <= effective_del_seq` |
| **I10** | A streaming source position becomes durable only together with the data state it covers in the same atomic record |
| **I11** | A reader encountering an unknown `format`, required reader feature, or Action refuses the table. Writes additionally require support for all mandatory writer features |
| **I12** | The state at every commit equals executing all accepted writes serially in commit order (read-dependent writes included), and each primary key has at most one live row |
| **I13** | Every data file named by committed state exists in the store; a commit names only files whose uploads have returned |
| **I14** | Readers see only data files committed at their Head version, and aborted or abandoned uploads never become visible; unknown outcomes resolve all-or-nothing |
| **I15** | A data file or Deletion Vector is deleted only after the record removing it from the live set and no earlier than `T` (plus `T/12` margin) after GC observes the removal, never while a restore point holds deletions, and forgetting leaves nothing behind |
| **I16** | Every row made durable by a Mem-tier Seal resides in **exactly one** durable location at every commit: the commit registering a Checkpoint's snapshot also clears the Seal's shadow of those same rows in the **same atomic record** |

### 10.2 Model checking (Stateright-style positive + negative controls) and fault-injection acceptance

Beyond unit tests and SQL regressions, the metastore and transaction protocol layer uses a **four-layer verification methodology: finite-state model checking + negative controls + trace replay + fault injection**:

- **Positive runs (`holds`):** Exhaustively or via bounded simulation explore interleavings of writers, readers, remote maintenance, GC, crashes, takeovers, dropped responses, duplicate deliveries, and store clock offsets, asserting I1–I16 across every reachable state.
- **Negative controls (`rule-required`):** Removing any single safeguard—such as CAS, Copy Rule's "batch exists before drop", identical `PreparedAttempt` resend, Head `lease` generation fencing, 2PC `intent`-exists check, `Prepare` Cutoff Cap, `floor_checkpoint` BLAKE3 check, fail-closed unknown Action refusal, or single-record Seal shadow clear + Checkpoint registration—**must deterministically produce the target invariant violation counterexample**.
- **Trace replay & fault injection:** Replay model-generated witnesses and control counterexamples directly against real `brew-filesystem` / `brew-cellar` code behind a fault-injecting store proxy (dropped responses, duplicate deliveries, stalled reads, clock skew, and `SIGKILL`).

| # | Acceptance item | Test setup and fault injection | Pass criteria |
| --- | --- | --- | --- |
| 1 | **Store Contract C1–C9 positive & negative suite** | Run C1–C9 conformance across S3-compatible store, durable `file://`, and `mem://`; re-run behind condition-dropping / ETag-reissuing / sync-dropping negative wrappers; inject random `SIGKILL` on `file://` | Real backends pass C1–C9 100%; negative wrappers fail `probe_conditional_writes` or target checks 100%; every returned write survives `SIGKILL` |
| 2 | **Head / Window / Copy Rule and `newest_payload`** | Stress across `H = 128 KiB`, `B = 64 KiB`, `K = 64`, `> 16 KiB` spill, and `<= 4 MiB` `newest_payload` concurrent upload; fail the spilled object upload and let a takeover writer issue the next CAS | All sealers emit byte-identical batches; no record is dropped before its batch exists; takeover writer materializes `newest_payload` before publishing next Head; removing any Copy Rule fails model check |
| 3 | **Uncertain writes and Evidence Horizon** | Inject disconnect / 5xx / `412` on both landed and non-landed CASes; cover 2 s parallel resend (max 3), unreadable Head, post-`floor` resolution within/beyond 1 h, and `READ_BACK_WAIT` | Holds I5 (zero misclassifications, zero double-apply); unknown outcome blocks catalog reads up to `READ_BACK_WAIT` and converges via new-generation takeover; never sends a new attempt before confirmed `rejected` |
| 4 | **Lease fencing, slow-load renewal, and restart anti-flap** | Simulate expiry takeover, early takeover, slow load > 30 s, immediate same-identity restart, misconfigured live duplicate identity, and mismatched consumer-slot grouping | Safety relies solely on Head `lease` generation (I3); slow load renews continuously without lapse; live duplicate stands by without flapping; grouping mismatch prevents split writes |
| 5 | **Replica freshness (`S`/`G`/`T`) and fail-closed errors** | Verify `S = 1 s` bounded reads, `S = 0` linearizable reads, `If-None-Match` 304 empty body, stalled GET timeout `G = 10 s`, missing referenced object errors, unknown `format`/`features`/Action | All send-time freshness/deadline guarantees hold; missing objects or unknown features fail explicitly with zero silent empty results |
| 6 | **Cross-table 2PC atomicity and no-cross-table-SI boundary** | Inject crashes and takeovers at `intent`, `Prepare`, `decision` (including 60 s timeout to `Abort`), `Resolve`, and late `Commit` after `intent` deletion | All-or-nothing atomicity holds (I6); coordinator checks `intent` presence and never misreports a late decision; readers never read `decision`; docs/APIs explicitly omit cross-table SI |
| 7 | **Concurrent writers, maintenance beside writer, and serializability (I12)** | Race `ReplaceFiles` against appends/key deletes/position deletes; run two mutually intersecting `UPDATE ... WHERE` write-skew cases; test Buffer Shift `seq` restoration and randomized backoff | Lost-race 4-class transitions work accurately; write skew is rejected and serialized by read-footprint validation (I12); `seq` preserves per-table commit order (I9) |
| 8 | **`brew-catalog` ambiguity, new `UUIDv7` recreate, and `ResolutionFingerprint`** | Test `x.orders` DB/schema ambiguity, drop-and-recreate minting fresh `UUIDv7` & folder, and prepared-statement invalidation under `search_path`/temp-table shadowing | Ambiguity deterministically returns `Binding`; recreate never reuses folder or stale dependencies; shadowing triggers rebind 100% of the time |
