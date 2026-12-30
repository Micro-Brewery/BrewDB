# BrewDB Server Layer, Protocol Stack (BrewTap V1 / PG Wire), Auth/Authz, and `system` Observability Detailed Design

[中文](../../zh/design/server.md) · English

> **Architectural Baseline**　Phase 1 of BrewDB runs as a standalone single-node database service over the unified Object-Native Cellar foundation (zero external metadata database or external coordination service). The server layer (Layer 4: `brew-engine`, `brew-tap`, `brew-pgwire`, `brew-server`, `brewdb`, `brewtap`) strictly decouples asynchronous network I/O from synchronous compute execution: BrewTap V1 enforces a single in-flight request per session and bounded-buffer TCP backpressure (without protocol-level credits or per-chunk ACKs); PG Wire v3 supports Simple/Extended Query and ordered pipelining (deferring PG `COPY` wire streams in Phase 1 while bulk import/export uses SQL `COPY FROM/TO`); authorization plugs into a unified `Authorizer` contract defaulting to the Phase 1 fixed two-tier policy (ordinary users vs. administrators) while completely specifying the target **RBAC Plan B** model and seamless cutover path. Single-table transactions satisfy ACID and serializability (I12) via one Head CAS; cross-table transactions guarantee **write-side atomic commits (all-or-nothing, I6)** via 2PC **without providing cross-table atomic snapshot isolation**.

This is the seventh—and final Phase 1—subsystem detailed design document for the BrewDB rewrite. It extends [Product Positioning and Design Goals (L0)](../arch/goal.md) and Sections 1, 3, 5, 7, 8, and 9 of [System Architecture (L1)](../arch/architecture.md), staying 100% aligned with [Cargo Workspace, Crate Topology, and Foundational Contracts](workspace.md), [Runtime & Pipeline](runtime.md), [Vector Engine & Functions](vector-engine.md), [MetaStore & Transactions](metastore-txn.md), [Cellar Storage Engine](cellar.md), and [Query Engine & External Formats](query-engine.md).

## 1. Server Architecture, Crate Boundaries, and Deployment Evolution

### 1.1 Layer 4 Crate Responsibilities and Dependency Guardrails

This design strictly adheres to the finalized Layer 4 crate topology in [workspace.md](workspace.md) (4 library crates and 2 binary entry points, with no extra generic protocol or standalone CLI wrapper crates):

| Crate | Kind | Direct Internal Dependencies | Core Responsibility Boundary | Strictly Forbidden |
| --- | --- | --- | --- | --- |
| `brew-engine` | `lib` | Assembles all Layer 0–3 kernel crates (`brew-common` through `brew-formats`) | Standalone `Engine` lifecycle, assembling unified object-native Cellar against target `location` (`s3://`/`gs://`/`az://`/`file://`/`mem://`), `DatabaseManager` (on-demand attach/reuse and read-only `system` database), `Session` and 3-tier prepared-statement reuse/invalidation, transaction control and cancellation propagation, `Authenticator` and pluggable `Authorizer` (Phase 1 two-tier policy + target RBAC Plan B), `system` virtual tables and async `System Log Writer`, security audit event dispatch | Must never depend on network listeners, TLS transports, or any wire protocol crate (`brew-tap`, `brew-pgwire`, `brew-server`) |
| `brew-tap` | `lib` | `brew-common`, `brew-vector` | BrewTap V1 binary frame codec, columnar batch serialization, and Rust client SDK; compiles codec-only by default, with the Cargo feature `client` enabling client connectivity and streaming ingest | Must never depend on `brew-engine`, `brew-server`, `brew-pgwire`, or `brew-runtime` (Guardrail #6) |
| `brew-pgwire` | `lib` | `brew-common`, `brew-vector` | PostgreSQL Wire Protocol v3 codec, Simple/Extended Query, ordered pipelining, `CancelRequest` state machine, OID codecs, and deterministic `SQLSTATE` mapping (server-side only) | Must never depend on `brew-engine`, `brew-server`, `brew-tap`, or `brew-runtime` |
| `brew-server` | `lib` | `brew-common`, `brew-engine`, `brew-tap` (**default codec only; `client` feature forbidden**), `brew-pgwire` | Standalone lightweight Tokio network Runtime, independent listeners (BrewTap / PG Wire / read-only Ops HTTP), Direct TLS / PG `SSLRequest` / Unix Socket, handshake and connection throttling, per-frame caps and bounded-buffer backpressure, total request deadlines, OS signal handling, and graceful shutdown draining | Must never enable `brew-tap/client` (Guardrail #7); must never execute SQL planning, vectorized compute, or blocking disk I/O on network threads; Ops HTTP must never expose SQL execution or mutation endpoints |
| `brewdb` | `bin` | `brew-server` | Standalone database server binary: CLI flag parsing, TOML/env config loading, logger initialization, OS signal capture, and launching `brew-server` | Holds no business state machines or storage/protocol logic |
| `brewtap` | `bin` | `brew-common`, `brew-vector`, `brew-tap` (`client` feature enabled) | BrewTap native CLI client: interactive SQL REPL, single/script execution, Ctrl-C cross-connection BrewTap `Cancel`, streaming batch ingest, and `EXPLAIN ANALYZE` Profile rendering | Must never depend on `brew-engine`, `brew-server`, `brew-pgwire`, or `brew-runtime` (Guardrail #6) |

### 1.2 Single-Node In-Process Orchestration Topology

Each standalone service process hosts one `Engine` instance, decoupling the asynchronous network domain (`brew-server`) from the synchronous compute/I/O domain (`brew-runtime`) via bounded channels so long analytical operators never block network heartbeats, handshakes, or cancel dispatch:

```text
+=============================================================================+
| brewdb (bin) · CLI / Config / Signal / Logger Bootstrap                     |
+======================================+======================================+
                                       v
+=============================================================================+
| brew-server (Isolated lightweight Tokio network domain · default 2–4 threads)|
|  +----------------------+  +----------------------+  +-------------------+  |
|  | BrewTap V1 Listener  |  | PG Wire v3 Listener  |  | Ops HTTP Listener |  |
|  | TCP / Direct TLS 1.3 |  | TCP / SSLRequest TLS |  | (strictly RO)     |  |
|  | / Unix Domain Socket |  | Ordered Pipelining   |  | /healthz          |  |
|  | (1 in-flight/session)|  | CancelRequest Router |  | /readyz           |  |
|  +----------+-----------+  +----------+-----------+  | /metrics          |  |
|             | brew-tap(codec)         | brew-pgwire  +---------+---------+  |
|             v                         v                        |            |
|  +----------------------------------------------------+        |            |
|  | Connection Guard / Auth Gate / Bounded Channels    |        |            |
|  | (Unauth holds 0 Sessions · buffers in PoolBudget)  |        |            |
|  +-------------------------+--------------------------+        |            |
+============================|===================================|============+
                             | Bounded request / batch channels  | RO snapshot
                             v                                   v
+=============================================================================+
| brew-engine (Single-node orchestration layer · one Engine per process)      |
|  +------------------+  +-------------------+  +--------------------------+  |
|  | SessionRegistry  |  | Authenticator &   |  | DatabaseManager          |  |
|  | - SessionId/User |  | Authorizer Trait  |  | - system (RO views+hist) |  |
|  | - CancelRegistry |  |   Phase1: TwoTier |  | - AttachedDatabase (lazy)|  |
|  | - Prepared Cache |  |   Target: RBAC-B  |  | - catalog/ Name Registry |  |
|  +--------+---------+  +---------+---------+  +------------+-------------+  |
|           |                      |                         |                |
|           +----------------------+-------------------------+                |
|                                  v                                          |
|  +-----------------------------------------------------------------------+  |
|  | Query Engine (brew-parser / brew-planner / brew-exec / brew-formats)  |  |
|  | Transaction Coordinator (brew-txn: multi-DB RO / 1 durable write /2PC)|  |
|  | Cellar & MetaStore (brew-cellar / brew-metastore / brew-vortex)       |  |
|  | Async System Log Writer (bounded buffer · internal txn) & Audit Sink  |  |
|  +----------------------------------+------------------------------------+  |
+=====================================|=======================================+
                                      v
+=============================================================================+
| brew-runtime & brew-pipeline (Layer 0 · Sync compute + Async storage I/O)   |
|  WorkerPool (3 priorities) · MemoryManager (EngineBudget + 8% Headroom)     |
|  BufferManager (Sharded S3-FIFO) · IoManager (io_uring/O_DIRECT) · Metrics  |
+=============================================================================+
```

### 1.3 Multi-Instance Shared Object Storage Scale-Out Path (Phase 2+ Smooth Evolution)

Although Phase 1 focuses on a single-node standalone service, both the control plane and storage plane build on the unified object-native `cellar/v1/` protocol ([metastore-txn.md](metastore-txn.md)) from Day 1 with **zero shared-memory external coordinator (no etcd, ZooKeeper, or external metadata DB)**, establishing a direct scale-out path across multiple instances sharing one `<location>` (`s3://`/`gs://`/`az://`):

- **Single-writer / multi-reader via write-unit leases:** Each table (`tables/<slug>-<uuidv7>/leases/writer.json`) or multi-table consumer slot (`leases/consumer-<slot>-<digest>.json`) is owned by one writer instance at a time; handoff uses `-request.json` polite transfer and monotonic `head.lease` generation increments for absolute fencing (Invariant I3) without external lock services.
- **Read-only replicas governed by view lag `S`/`G`/`T`:** Replicas perform **zero writes** to storage, refreshing hot-table Heads via conditional GET (`If-None-Match`, `304` zero-body on unchanged Heads) at `S/2` intervals to serve bounded-lag reads (default `S = 1 s`) or strictly linearizable reads (`S = 0`) stably across the `T = 1 h` retention window minus `max(S, G)` (Invariant I7).
- **Cross-node stable identifiers reserved:** `system` views, diagnostic history, and audit events include `node_id`, `query_id` (UUIDv7), and stable `UUIDv7` object IDs from Phase 1, and physical plans remain decoupled from execution state so scaling out to read-replica pools, side-by-side maintenance nodes, or multi-node MPP requires no breaking protocol or system-table schema changes.

## 2. Engine, DatabaseManager, Session, and Lifecycle Governance

### 2.1 Cold Startup Sequence (Deterministic 8 Steps & Fail-Closed Boundaries)

`Engine::start(config)` advances deterministically through 8 ordered stages; failure at any of steps 1–5 aborts startup immediately (Fail-Closed), exits non-zero, and leaves `/readyz` unavailable:

| Step | Action | Failure Policy (Fail-Closed / Degraded Boundary) |
| --- | --- | --- |
| **1. Config load & static validation** | Resolve built-in defaults → TOML file → environment variables → CLI flags; validate tiered constraints (`soft < spill < hard <= 0.95`, `vector.chunk_size` multiple of `1024`, non-loopback/token TLS policy, port conflicts, path validity) | Refuse startup on any validation failure with explicit field-level diagnostics |
| **2. Initialize `brew-runtime`** | Instantiate `WorkerPool` (physical cores + 25% background quota), `MemoryManager` (`EngineBudget` 75%–80% RAM + 8% `ReservedHeadroom`), sharded S3-FIFO `BufferManager`, `FileSystem`, `IoManager` (probe `O_DIRECT` & `io_uring`, warn and fall back on restricted filesystems), and one process-wide `MetricsRegistry`. [Register the five managers and optional Keg once](runtime.md#72-runtime-metrics) before publishing the registry | Refuse startup if registration fails, core pools cannot allocate or data/Spill directory capability checks fail |
| **3. Initialize store backend & `probe_conditional_writes`** | Construct the unified conditional-write store backend for target `location` (`s3://`/`gs://`/`az://`/`file://`/`mem://`) and run **`probe_conditional_writes`** to enforce Store Contract C1–C3 (rejecting pseudo-compatible backends that silently ignore `If-None-Match` / `If-Match`) | Refuse startup immediately if probe fails or store is unreachable; never bypass conditional-write guards |
| **4. Open `catalog/` Name Registry Head Log** | Cold-open `<location>/cellar/v1/catalog/` (or initialize if configured on an empty location), verify `head.format`/`head.features`, Checkpoint Pack BLAKE3 checksums, and log integrity, and rebuild database registrations, object dependencies, and auth/authz metadata | **Strict Fail-Closed startup refusal on `catalog/` corruption or unknown `format`/`features`/Action (I11)** |
| **5. Assemble `system` DB, built-ins, security state, & diagnostic logs** | Have `DatabaseManager` mount the reserved read-only `system` database; call `brew_functions::register_builtins` once to populate the `system` Catalog (no separate `FunctionRegistry`); load `Authenticator` credentials snapshot and `Authorizer` (`TwoTierAuthorizer` in Phase 1 or target `RbacPlanBAuthorizer`); start `System Log Writer` and reopen diagnostic history tables by persisted ID | Fail startup if built-ins or auth state fail to load; **degraded startup is permitted ONLY when the fault is strictly confined to opening `system` diagnostic history tables** (surface explicit degraded warning while user databases and live `system` views serve normally) |
| **6. Scan & converge unresolved cross-table 2PC transactions** | Scan `<location>/cellar/v1/transactions/` for leftover `intent`/`decision` entries: if `decision` exists, drive `Resolve` on every participant table then delete `intent` followed by `decision`; if past the `60 s` coordinator deadline or all participant leases advanced, write `Abort` via `create-if-absent` and complete cleanup | Background/startup convergence clears stuck `Prepare` Cutoff Caps; a corrupt table is isolated without blocking healthy tables |
| **7. On-demand database attach & background maintenance registration** | `DatabaseManager` registers discovered attached-database metadata **without eagerly opening every user database or table at startup**; as databases/tables open on demand, start per-table write-unit lease acquisition and `10 s` (`1/3` lease) renewal (same-identity restart fast takeover with anti-flap), plus background Head Log sealing/checkpointing, Data/Index Compaction, TTL, and 3-part GC scheduling | Corrupt/missing objects or unknown table features fail-closed on that single table while healthy tables and live `system` queries remain unaffected |
| **8. Start protocol listeners & flip readiness** | Bind enabled BrewTap V1, PG Wire v3, and read-only Ops HTTP listeners (loading TLS certificates/keys); once all enabled listeners bind cleanly, atomically flip `readiness = Ready` so `/readyz` returns `200 OK` | Roll back open handles and refuse startup if any enabled listener bind or TLS cert validation fails |

### 2.2 Graceful Shutdown Sequence (Deterministic 6 Steps & Zero Resource Leakage)

On `SIGTERM` / `SIGINT` (or internal shutdown command), `brew-server` and `brew-engine` execute 6 strictly ordered stages ensuring **in-progress commits are never torn down mid-flight and zero runtime resources leak**:

```mermaid
sequenceDiagram
    autonumber
    participant OS as OS Signal (SIGTERM/SIGINT)
    participant Srv as brew-server (Listeners & Ops)
    participant Eng as brew-engine (Session & Txn)
    participant Rt as brew-runtime & SpillManager
    participant Cel as brew-cellar & brew-metastore

    OS->>Srv: SIGTERM / SIGINT
    Srv->>Srv: 1. /readyz -> 503 Not Ready; stop accepting new connections
    Srv->>Eng: 2. Enter shutdown_grace_period_ms (default 30 s) to drain in-flight requests
    Note over Eng: Reject new statements; let finishing reads/writes complete naturally
    alt Grace period expires with abortable queries / uncommitted txns remaining
        Eng->>Rt: 3. Broadcast CancelToken to all abortable tasks & roll back uncommitted txns
        Rt-->>Eng: Wait for inflight_io == 0 & WorkerLease return on all cancelled tasks
    end
    Eng->>Cel: 4. Wait for all Committing Head CAS / 2PC txns to finish resolution & persistence
    Note over Cel: Log structured alert on CommitOutcomeUnknown; NEVER report as rolled back
    Eng->>Cel: 5. Withdraw pending -request.json; flush accepted writes & politely hand off/release leases; wait up to 10 s for self-abort of cancelled multiparts
    Eng->>Rt: 6. Flush final System Log & Audit batches; assert MemoryReservation==0 & Spill temp files==0; close WorkerPool / IoManager / Store handles
    Srv-->>OS: Process exit (exit 0)
```

Six shutdown hard invariants:
1. **Immediate traffic shedding:** Flip `/readyz` atomically to `503 Service Unavailable` and stop listener `accept` immediately so load balancers stop routing traffic.
2. **In-flight drain vs. cancel boundary:** Within the grace period, active queries finish naturally while new statements on existing connections are rejected; once the grace period expires, all queries and explicit transactions not yet in `Committing` receive `CancelToken` and roll back.
3. **Uninterruptible commits & no false rollback reporting:** Transactions already in `TxnState::Committing` (running Head CAS or 2PC `Decide`/`Resolve`) are immune to normal cancellation and must complete resolution and durability (bounded by `shutdown_commit_wait_ms`). If remote storage errors leave `CommitOutcomeUnknown`, log and report it explicitly—**never misreport it as rolled back**.
4. **Polite lease handoff & multipart self-abort:** After accepted writes commit, withdraw any outgoing `-request.json`, honor pending handoff requests or release held write-unit leases cleanly, and wait up to **10 s** per [cellar.md](cellar.md) Section 6.2 so cancelled multipart uploads finish self-aborting cleanly.
5. **Zero budget and temp-file residue:** Flush bounded audit and diagnostic tail batches, then assert all `QueryBudget`, `MemoryReservation`, and `BufferPin`/`CachedBlockPin` counters equal zero and `SpillManager` private temporary directories contain zero leftover files.

### 2.3 `Session` State Model, Concurrency Admission, and End-to-End Cancellation

One long-lived client connection maps 1:1 to one `Session` **sharing a stable identifier (`SessionId: u64`) with separated lifecycles**: disconnect immediately cancels abortable in-flight work and rolls back uncommitted explicit transactions, whereas underlying transactions already in `Committing` stay owned by the Engine until resolved.

```rust
pub struct SessionState {
    pub session_id: SessionId,
    pub protocol: ProtocolKind,                    // BrewTapV1 | PgWireV3
    pub principal: AuthenticatedPrincipal,         // UserId, username, auth_method, peer_addr, authz_snapshot
    pub current_db: DatabaseId,
    pub search_path: Vec<(DatabaseId, SchemaId)>,  // First entry sets default DB/Schema & unqualified CREATE TABLE target
    pub temp_catalog: TempCatalog,                 // Session-private temp tables; dropped on close, never persisted
    pub settings: SessionConfigOverrides,          // Session overrides (view_lag_ms, query_timeout_ms, profile_mode, etc.)
    pub txn_ctx: TransactionContext,               // brew-txn: Idle | InTransaction | Failed
    pub prepared: PreparedStatementStore,          // 3-tier plan cache (AST / Bound LogicalPlan / PhysicalPlan)
    pub active_query: Option<ActiveQueryHandle>,   // Active QueryId + CancelToken + QueryBudget + CommitPin
    pub pg_backend_key: Option<(i32, i32)>,        // PG Wire CancelRequest verification key
}
```

Key execution and resource governance contracts:

1. **Zero Engine resource consumption before authentication:** TCP/TLS handshakes and credential verification execute entirely inside `brew-server`'s admission gate. Until `Authenticator` yields a valid `AuthenticatedPrincipal`, **no `Session` is created, no `QueryBudget` is registered, and no `WorkerPool` thread is consumed**; `max_unauthenticated_connections` and `auth_handshake_timeout_ms` guard against connection floods.
2. **Basic concurrency admission & `QueryBudget` binding:** Per L1, Phase 1 defers complex multi-queue admission schedulers and enforces deterministic caps: `max_sessions` (concurrent authenticated sessions), `max_concurrent_queries` (global concurrent active queries), and `query_memory_limit_bytes` (per-query `QueryBudget` bound inside `EngineBudget`). Each query allocates an isolated `QueryContext` holding its `QueryId`, `QueryBudget`, `CancelToken`, `QueryProfiler`, and per-table Cellar `commit` Pins.
3. **End-to-end `< 100 ms` cancellation propagation:** Five triggers activate a query's `CancelToken`—(i) BrewTap same-connection or cross-connection `Cancel(query_id)`, (ii) PG Wire `CancelRequest(pid, secret_key)`, (iii) client TCP disconnect (EOF/RST), (iv) total request deadline `query_timeout_ms` (covering admission, execution, and data transfer), and (v) shutdown grace expiry. Setting `CancelToken` (`Relaxed` reads at every Chunk/Morsel/wakeup safe point) immediately:
   - Wakes all `PipelineTask`s parked in `WaitCause::{SlowIo, ExternalInput, OutputBackpressure}` so they converge directly to `Done`;
   - Calls `IoManager::cancel_io(token)` for abortable in-flight I/O;
   - Once `inflight_io == 0`, deterministically releases via RAII every `WorkerLease`, `BufferPin`/`CachedBlockPin`, `MemoryReservation`, `SpillManager` temp file, and Cellar `commit` Pin (target end-to-end release latency **`< 100 ms`**).
4. **Cross-connection cancel authorization & terminal decoupling:** `CancelRegistry` maps each active `QueryId` to `(owner_user_id, CancelToken)`. Cross-connection cancels pass through `Authorizer` (ordinary users may cancel only their own `UserId`; `CANCEL_ANY` / administrators may cancel any query). **Cancel acceptance confirms signal delivery only and is strictly decoupled from the original request's terminal outcome**, which still resolves on its own stream as `Cancelled`, `Completed`, `Committed`, or `Error`.

### 2.4 External Transaction and Consistency Contracts

The server layer exposes and enforces four explicit consistency contracts across BrewTap V1, PG Wire, and SQL diagnostics (100% consistent with [metastore-txn.md](metastore-txn.md) Section 7 and [query-engine.md](query-engine.md) Section 6.4):

| Dimension | Formal External Contract | Protocol Error & Behavioral Rules |
| --- | --- | --- |
| **Single-table transaction** | Full ACID + Read-Your-Writes + **read-dependent-write serializability (Invariant I12)**; all changes fold into one atomic Head Log record ordered by one Head CAS | Read-dependent-write conflicts auto-retry up to `dml_conflict_max_retries` (autocommit without non-replayable side effects only), otherwise return `WriteConflict` |
| **Cross-table transaction (`BEGIN ... COMMIT`)** | 2PC via `transactions/<id>/{intent,decision}` guarantees **write-side atomic all-or-nothing commits (Invariant I6)**; **explicitly provides no cross-table atomic snapshot isolation** | Concurrent readers may briefly observe Table A `Resolve`d while Table B remains on its prior version; no API comment or error message may promise cross-table snapshot isolation; multi-DB read / single persistent write-DB boundary still applies |
| **Batch API vs. explicit SQL transaction** | Each BrewTap structured batch-stream request commits or rolls back atomically as **one standalone transaction** and never joins an explicit `BEGIN` transaction; ordinary SQL sessions share explicit transactions across requests | Any accepted SQL error or cancellation (including `COPY TO`) inside an explicit transaction moves the session to `Failed`, rejecting ordinary SQL until `ROLLBACK` or `COMMIT` (the latter explicitly reports uncommitted) |
| **Uncertain commit outcome (`CommitOutcomeUnknown`)** | When Head CAS times out/disconnects into `unresolved`, or 2PC reads a `decision` after `intent` disappeared, **never misreport as rolled back and never blindly resend a fresh attempt** | Return structured `ErrorKind::CommitOutcomeUnknown` (`retryable = false`) carrying **`txn_id`**, affected `table_ids`, `attempt_id`, and verification instructions; writer blocks catalog reads on affected tables up to **`READ_BACK_WAIT = 1 min`** while converging via new-generation takeover, and clients must verify business state before retrying |

## 3. BrewTap V1 Native Client Protocol (`brew-tap` and `brewtap` CLI)

> **Naming & L1 Boundary Statement:** The sole official protocol name is **BrewTap** (lowercase `brewtap`). Strictly honoring L1 ([architecture.md](../arch/architecture.md) Section 1), BrewTap V1 enforces a **single in-flight request per session** (no SQL pipelining and no connection multiplexing) and performs flow control via **per-chunk size limits + bounded buffers counted in `MemoryManager` + TCP backpressure** (**no protocol-level credits or per-chunk ACKs**).

### 3.1 Transport Security, Single-In-Flight Concurrency, and Request Constraints

1. **Transports:** Supports raw TCP, **Direct TLS 1.3** (TLS handshake immediately upon connect, zero plaintext upgrade round-trip), and local **Unix Domain Socket** (UDS). **Non-loopback listeners and API Token authentication enforce TLS by default** (`require_tls_non_loopback = true`), downgradable only by explicit operator override for isolated benchmarks.
2. **Strict single in-flight request per session:** Each BrewTap connection maps to one `Session` and allows at most **1 in-flight business request** (`Query`, `Prepare`, `Execute`) at a time. Sending another business request before receiving the terminal frame (`CommandComplete` or `ErrorResponse`) is rejected immediately as a protocol state error (cross-request concurrency uses client connection pools). **Exception:** Bidirectional control frames remain allowed during execution (`Cancel` and `Ping` client→server; `StopInput` and `Pong` server→client).
3. **Single-statement & unidirectional data-stream constraints:**
   - Each `Query` or `Prepare` accepts exactly **1 SQL statement** (multi-statement strings are rejected after parsing and before execution);
   - `Query` may supply an external `InputSchema` for streaming batch ingest; `Execute` reuses the prepared input contract and returns at most one result set;
   - Each request allows **unidirectional business data streaming only**: combining client streaming `InputBatch` upload with server streaming `DataBatch` output (e.g., streaming ingest with `RETURNING`) is rejected before planning (`ErrorKind::Unsupported`).
4. **`QueryId` & cross-connection cancel:** Clients may supply a `QueryId(UUIDv7)` per request (otherwise server-generated and echoed in the first response frame). Any authenticated connection may send `Cancel { target_query_id }`, receiving `CancelAck { accepted: bool }` after `Authorizer` checks, strictly decoupled from the original request's terminal outcome.

### 3.2 Length-Prefixed Binary Frame Format (Fixed 16-Byte Header)

Every BrewTap V1 message travels in a big-endian (network byte order) length-prefixed binary frame with a fixed 16-byte header reserving version and flag extension bits cleanly:

```text
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                Magic = "BTAP" (0x42 0x54 0x41 0x50)           |  bytes 0..4
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|  Version (1)  |     Flags     |          MsgType (u16)        |  bytes 4..8
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       PayloadLength (u32)                     |  bytes 8..12
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                ReservedExt (u32, V1 must be 0)                |  bytes 12..16
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                   Payload (0 .. PayloadLength)                |  bytes 16..
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

Header fields and safety validation:
- **`Magic` (4B):** Fixed ASCII `"BTAP"`; mismatch on the first frame immediately closes the connection.
- **`Version` (1B):** Fixed to `1` in V1; unknown newer versions return `HandshakeError(UnsupportedVersion)` during handshake.
- **`Flags` (1B):** Bitmask—`bits 0..1` payload compression (`00` = None, `01` = LZ4, `10` = Zstd, allowed only when negotiated during handshake); `bit 2` = `END_OF_STREAM`; `bits 3..7` reserved and must be `0` (non-zero reserved bits fail closed).
- **`MsgType` (2B):** Unsigned message type opcode (Section 3.3).
- **`PayloadLength` (4B):** Payload byte length, strictly checked against `PayloadLength <= brewtap_max_frame_bytes` (default `16 MiB`); oversize frames immediately error and close the connection to prevent allocation DoS.
- **`ReservedExt` (4B):** Must be `0` in V1 (**never used as a multiplexing StreamId**); reserved for future protocol evolution.

### 3.3 Message Catalog and Session State Machine

| `MsgType` Range | Message Name | Direction | Payload Semantics (Control messages encoded via lightweight `prost` Protobuf) |
| --- | --- | --- | --- |
| `0x0001` / `0x0002` | `ClientHello` / `ServerHello` | C↔S | Protocol version, capability bitmask (`LZ4`/`Zstd`, columnar codecs `brew_vec_v1`/`arrow_ipc_v1`, max frame bytes), server-assigned `session_id`, supported auth methods |
| `0x0010`–`0x0013` | `AuthInit` / `AuthChallenge` / `AuthResponse` / `AuthOk` | C↔S | SCRAM-SHA-256 challenge-response, API Token verification, or UDS Peer auth; `AuthOk` returns `user_id`, `default_db`, and initial session settings |
| `0x0020` | `Query` | C→S | Optional `query_id`, single `sql` string, optional `params`, optional `input_schema` (declaring subsequent streaming `InputBatch` layout), per-request timeout & profile flag |
| `0x0021` / `0x0022` | `Prepare` / `PrepareOk` | C↔S | Single `sql` + optional `input_schema`; returns `stmt_id`, parameter type descriptors, and output `Schema` |
| `0x0023` / `0x0024` | `Execute` / `ClosePrepared` | C→S | Reuses `stmt_id` (with bound params and optional streaming `InputBatch` flag) or releases a prepared statement |
| `0x0030` / `0x0031` | `InputBatch` / `InputEnd` | C→S | Columnar batch frames for bulk writes / streaming ingest (fed directly into `brew-exec` write operators & Cellar write path); `InputEnd` marks end-of-input and triggers commit |
| `0x0040` / `0x0041` | `ResultMeta` / `DataBatch` | S→C | Output `Schema` + confirmed `query_id`; streaming columnar result batches (capped by `brewtap_max_chunk_bytes`) |
| `0x0042` / `0x0043` | `CommandComplete` / `ErrorResponse` | S→C | Terminal frames: `CommandComplete` includes `query_id`, `rows_affected`, session transaction state (`Idle`/`InTransaction`/`Failed`), and diagnostic summary (timing, warnings, optional `ExplainAnalyzeReport`); `ErrorResponse` carries `error_code`, `ErrorKind`, `sqlstate`, `retryable`, `message`, optional `txn_id`/`attempt_id`/`table_ids`, and current transaction state |
| `0x0050`–`0x0053` | `Cancel` / `CancelAck` / `StopInput` / `Ping`·`Pong` | C↔S | Bidirectional control frames: `Cancel(target_query_id)` for same/cross-connection cancel; `StopInput(reason)` telling client to abort streaming upload; `Close(0x00FF)` for clean disconnect |

Session state machine and mid-upload bounded draining:

```text
[Connected] --ClientHello/ServerHello--> [Authenticating] --AuthOk--> [Ready (Idle / InTxn / Failed)]
                                                                         |       ^
                                              Query / Execute / Prepare  |       | CommandComplete / ErrorResponse
                                                                         v       |
                                                                [InFlight (Querying / Ingesting)]
                                                                         |
                                      Mid-upload error or Cancel / StopInput v
                                                               [DrainingInput (bounded bytes/time)]
                                                                 /                       \
                                              InputEnd seen within bounds &           Bounds exceeded or
                                              framing/txn state clear -> [Ready]      state unclear -> [Closed]
```

When a client sends `Cancel` mid-upload (`Ingesting`), or the server emits `StopInput` early on a constraint/type failure, the server enters `DrainingInput` and discards incoming `InputBatch` frames up to **`brewtap_drain_max_bytes` (default `8 MiB`)** and **`brewtap_drain_timeout_ms` (default `2000 ms`)** until `InputEnd` arrives. If framing and transaction boundaries clear within limits, the server sends the terminal `ErrorResponse` and reuses the session cleanly; otherwise it sends the terminal error and closes the TCP connection so no truncated frame can corrupt subsequent requests.

### 3.4 Backpressure Flow Control and Columnar Batch Serialization Boundary

1. **Zero protocol credits, strictly bounded memory backpressure:**
   - Each BrewTap connection bridges `brew-server` and `brew-engine` through a **bounded outbound channel** (default `brewtap_outbound_channel_chunks = 4` chunks, byte cap `brewtap_outbound_max_bytes = 32 MiB`, accounted against the query's `QueryBudget` or `PoolBudget::IoBuffer`) and a **bounded inbound channel** (`4` chunks / `32 MiB`) for streaming `InputBatch` ingestion.
   - When a slow client stops reading from its TCP socket, the OS TCP send buffer fills, suspending `brew-server`'s async socket writer and filling the bounded outbound channel.
   - When `brew-exec`'s output Sink attempts to push the next `Chunk` into a full channel, it returns `WaitToken(WaitCause::OutputBackpressure)`, causing `brew-pipeline` to park the `PipelineTask` via the lossless-wakeup state machine and immediately release its `WorkerLease` (**zero compute thread stalling, zero unbounded result-set buffering OOM**).
   - Once the client drains TCP and frees channel slots, `brew-server` invokes `TaskWaker` to resume the Pipeline; if the stall exceeds `query_timeout_ms`, `CancelToken` terminates the query and reclaims all memory and pins.
2. **Ownership-decoupled columnar batch encoding (`brew_vec_v1` and `arrow_ipc_v1`):**
   - Wire codecs reside in `brew-tap`, transmitting logical result headers once via `brew-common::Schema` (no table `ColumnId`; natively permitting duplicate self-join/projection names and derived expressions) followed by read-only streaming views over schema-free hot-path `brew-vector::Chunk`s (validated at codec boundaries via `validate_against(&brew_common::Schema)`, never leaking internal `BufferPin`s, memory addresses, or arena lifetimes onto the wire) under two negotiated payload encodings:
     - **`brew_vec_v1` (default compact native wire format):** Serializes row count, compact `Validity` (`AllValid`/`AllInvalid` sentinels take 1 byte with zero bitmap expansion), and core columnar forms (`Flat`, `Constant`, `Rle`, `BitPacked`, `Dictionary`, compact `StringView` offsets+bytes, nested `List`/`Struct`; `Gathered`/`Fsst` transmitted or normalized per negotiated capabilities), optionally wrapped with frame-level LZ4/Zstd compression to minimize bandwidth and client decode cost.
     - **`arrow_ipc_v1` (ecosystem interop mode):** Negotiable by Python/Java/Go clients to receive/send standard Arrow IPC `RecordBatch` payloads (converted streaming one `Chunk` at a time via `brew-formats::arrow` with zero full-table accumulation).
   - The `brewtap` CLI and external Rust collectors depend solely on `brew-tap` (with `client` feature), supporting connection pooling, streaming `IngestWriter`, `Ctrl-C` cross-connection cancellation, and tree-formatted `EXPLAIN ANALYZE` output.

## 4. PostgreSQL Wire Protocol v3 Compatibility Layer (`brew-pgwire`)

### 4.1 Handshake, TLS Upgrade, and `CancelRequest` Routing

`brew-pgwire` implements the PostgreSQL Frontend/Backend Protocol v3.0 server state machine so mainstream drivers (`psql`, `tokio-postgres`, `psycopg`, PostgreSQL JDBC) work out of the box:

- **Connection bootstrap:** Handles standard `SSLRequest` (code `80877103`), replying `'S'` and upgrading to TLS 1.3 when TLS is enabled, then parses `StartupMessage` (protocol `3.0` = `196608`, capturing `user`, `database`, `application_name`, `search_path`, etc.). Non-loopback connections omitting `SSLRequest` or presenting API Tokens without TLS are rejected under the default security policy (`FATAL` + `SQLSTATE 28000`).
- **Authentication:** Defaults to standard **`SASL` / `SCRAM-SHA-256`** (with optional `SCRAM-SHA-256-PLUS` channel binding); permits `CleartextPassword` carrying an API Token only when explicitly enabled over TLS or UDS.
- **Backend key & `CancelRequest`:** Upon authentication, registers a random per-session `BackendKeyData(pid: i32, secret_key: i32)` in `SessionRegistry`, emits `ParameterStatus` (`server_version`, `client_encoding = UTF8`, `DateStyle = ISO, MDY`, `TimeZone = UTC`, `standard_conforming_strings = on`, `integer_datetimes = on`), and sends `ReadyForQuery('I')`. An incoming `CancelRequest` (code `80877102`) on a separate socket verifies `(pid, secret_key)`, triggers the target session's active `QueryId` `CancelToken`, and immediately closes the cancel connection without leaking session existence.

### 4.2 Simple Query, Extended Query, and Ordered Pipelining

- **Simple Query (`Q`):** Executes a single SQL statement, emitting `RowDescription` → streaming `DataRow` (subject to the same bounded outbound channel and `WaitCause::OutputBackpressure`) → `CommandComplete` → `ReadyForQuery('I'|'T'|'E')`.
- **Extended Query (`P`/`B`/`D`/`E`/`H`/`C`/`S`):** Full support for `Parse` (backed by the Session's 3-tier prepared-statement cache), `Bind` (text and binary parameter format codes creating an isolated Portal bound to the executing `QueryBudget`), `Describe` (Statement/Portal returning `ParameterDescription` and `RowDescription`), `Execute` (supporting `max_rows` batched fetches emitting `PortalSuspended`), `Flush`, `Close`, and `Sync`.
- **Ordered Pipelining (Aligned with L1):** Unlike BrewTap's single-in-flight model, PG Wire v3 allows clients to pipeline multiple `Parse`/`Bind`/`Describe`/`Execute` messages ahead of a `Sync` boundary. `brew-pgwire` feeds pipelined requests strictly in FIFO order to the owning `Session` and returns responses strictly in order; on error, it emits `ErrorResponse` and skips remaining queued pipeline messages until the next `Sync` (transitioning an explicit transaction to `Failed` and returning `ReadyForQuery('E')`).
- **Failed explicit transaction alignment:** Issuing `COMMIT` while in `Failed` confirms the underlying transaction has rolled back and replies with `CommandComplete("ROLLBACK")` plus `ReadyForQuery('I')` per PostgreSQL semantics (whereas BrewTap returns an explicit uncommitted error and resets to `Idle`); both enforce identical transactional state.

### 4.3 Type OID Codecs and Deterministic `SQLSTATE` Mapping

#### 1. Core Type OID & Codec Mapping (Text and Binary Formats)

| BrewDB `LogicalType` | PG Type Name | PG OID | Text Format | Binary Format (Network Byte Order) |
| --- | --- | --- | --- | --- |
| `BOOLEAN` | `bool` | `16` | `'t'` / `'f'` | 1 byte `0x01` / `0x00` |
| `INT16` / `INT32` / `INT64` | `int2` / `int4` / `int8` | `21` / `23` / `20` | Decimal ASCII | Big-Endian 2B / 4B / 8B signed integer |
| `FLOAT32` / `FLOAT64` | `float4` / `float8` | `700` / `701` | Shortest round-trip decimal / `NaN` / `Infinity` | Big-Endian IEEE-754 4B / 8B |
| `DECIMAL(p, s)` | `numeric` | `1700` | Exact decimal string | PG base-10000 `numeric` binary wire struct |
| `VARCHAR` / `BLOB` | `text` / `bytea` | `25` / `17` | UTF-8 / `\x...` hex | Raw UTF-8 / raw byte slice |
| `DATE` | `date` | `1082` | `YYYY-MM-DD` | Big-Endian `i32` (days since `2000-01-01`) |
| `TIME` | `time` | `1083` | `HH:MM:SS.ffffff` | Big-Endian `i64` (microseconds) |
| `TIMESTAMP` / `TIMESTAMPTZ` | `timestamp` / `timestamptz` | `1114` / `1184` | ISO-8601 | Big-Endian `i64` (microseconds since `2000-01-01 00:00:00`) |
| `UUID` | `uuid` | `2950` | Standard 36-char hyphenated string | 16 raw big-endian bytes |
| `INTERVAL` | `interval` | `1186` | ISO/PG interval string | `i64` microseconds + `i32` days + `i32` months |
| `LIST<T>` / `STRUCT` | `_<elem>` / `json` text | Matching array OID / `114` | PG array `{...}` / composite JSON | Standard PG array header + elements (text preferred for `STRUCT`) |

> Note: Unsigned integers (`UINT8`/`UINT16`/`UINT32`/`UINT64`) and `INT128` widen losslessly over PG Wire to `int2`/`int4`/`int8`/`numeric` (`1700`) to avoid truncation; native full-precision types are exposed directly over BrewTap V1.

#### 2. Deterministic `BrewError::ErrorKind` → `SQLSTATE` Mapping

| `BrewError::ErrorKind` | PostgreSQL `SQLSTATE` | BrewTap `ErrorCode` | `retryable` | Structured `DETAIL` / Additional Semantics |
| --- | --- | --- | --- | --- |
| `Syntax` | `42601` | `1001` (`SYNTAX_ERROR`) | `false` | Lexer/parser source `Span` |
| `Binding` | `42P01` / `42703` / `42702` | `1002` (`BINDING_ERROR`) | `false` | Distinguishes missing object, missing column, and 2-part ambiguity |
| `Type` | `42804` / `22P02` | `1003` (`TYPE_ERROR`) | `false` | Type mismatch or invalid cast/literal |
| `Unsupported` | `0A000` (`feature_not_supported`) | `1004` (`UNSUPPORTED`) | `false` | Unknown `format`/`features`, PG `COPY` wire stream, streaming input + `RETURNING`, etc. |
| `InvalidInput` | `22023` (`invalid_parameter_value`) | `1005` (`INVALID_INPUT`) | `false` | Invalid configuration key/value, out-of-range parameter, or API argument error |
| `NotFound` | `42704` (`undefined_object`) | `1006` (`NOT_FOUND`) | `false` | Target resource, config key, or catalog entry absent (SQL table lookup may override `42P01`) |
| `AlreadyExists` | `42P07` (`duplicate_table`) | `1007` (`ALREADY_EXISTS`) | `false` | Target object or catalog entry already exists |
| `ConstraintViolation` | `23505` / `23502` / `23514` | `2001` (`CONSTRAINT_VIOLATION`) | `false` | PK uniqueness, NOT NULL, Check, or `SingleJoin` multi-row error |
| `WriteConflict` | `40001` (`serialization_failure`) | `2002` (`WRITE_CONFLICT`) | `true` | I12 read-dependent-write conflict or table definition version mismatch |
| `Fenced` | `40001` / `57P01` | `2003` (`FENCED`) | `true` | Stale write/maintenance-unit lease generation; node fenced (unified `ErrorKind::Fenced`) |
| `CommitOutcomeUnknown` | `40000` (uncertain transaction outcome class) | `2004` (`COMMIT_OUTCOME_UNKNOWN`) | **`false`** | **Mandatory `DETAIL`: `txn_id=<uuidv7> attempt_id=<uuidv7> tables=<ids>`; never report rolled back** |
| `QueryExpired` | `40001` / `57014` | `3001` (`QUERY_EXPIRED`) | `true` | Query outlived Cellar retention window `T = 1 h`; re-run on fresh snapshot |
| `DataFileMissing` | `58P01` (`undefined_file`) | `3002` (`DATA_FILE_MISSING`) | `false` | Missing committed object (Invariant I4; never empty result) |
| `DataFileUnreadable` | `58030` (`io_error`) | `3003` (`DATA_FILE_UNREADABLE`) | `false` | Unreadable committed object or ETag validation failure |
| `IoError` | `58030` (`io_error`) | `3004` (`STORAGE_IO_ERROR`) | `false` | Underlying local filesystem or object-store I/O error (preserves `io::ErrorKind` and source chain) |
| `ResourceExhausted` | `53200` (`out_of_memory`) / `53100` | `4001` (`RESOURCE_EXHAUSTED`) | `false` | Exceeded 92% memory hard limit, `max_query_pin_bytes`, connection cap, or Spill space |
| `Cancelled` | `57014` (`query_canceled`) | `4002` (`CANCELLED`) | `false` | Explicit cancel or client disconnect |
| `Timeout` | `57014` (`query_canceled`) | `4003` (`TIMEOUT`) | `false` | Total request deadline or Head confirm timeout `G = 10 s` |
| `Authentication` | `28P01` / `28000` | `5001` (`AUTH_FAILED`) | `false` | Invalid credentials or violation of non-loopback/Token TLS policy |
| `PermissionDenied` | `42501` | `5002` (`PERMISSION_DENIED`) | `false` | Unauthorized access or attempt to mutate read-only `system` DB |
| `Internal` | `XX000` | `6000` (`INTERNAL_ERROR`) | `false` | Unexpected internal invariant failure |
| `Corruption` | `XX001` (`data_corrupted`) | `6001` (`DATA_CORRUPTION`) | `false` | Fail-Closed integrity failure (BLAKE3/CRC32C/Pack corruption) |

### 4.4 Minimal Compatibility Catalog Views and Phase 1 Non-Goals

1. **Minimal `pg_catalog` & `information_schema` compatibility views:** Exposed as built-in read-only views under `system` backed live by `DatabaseManager` and `brew-catalog` metadata, covering driver bootstrap, schema introspection, and ORM probing:
   - `pg_catalog`: `pg_database`, `pg_namespace`, `pg_class`, `pg_attribute`, `pg_type`, `pg_tables`, `pg_views`, `pg_indexes`, `pg_settings`, `pg_stat_activity` (mapped to `system.sessions` + `system.running_queries`), `pg_proc`, plus helper functions `version()`, `current_database()`, `current_schema()`, `current_schemas(bool)`, `pg_backend_pid()`, `pg_get_userbyid()`, `format_type()`, and `pg_table_is_visible()`;
   - `information_schema`: `schemata`, `tables`, `views`, `columns`, `table_constraints`, `key_column_usage`.
   - All compatibility views enforce the exact same `Authorizer` filtering and never bypass isolation.
2. **Explicit Phase 1 Non-Goals (Aligned with L0 & L1):**
   - **PG Wire `COPY IN/OUT` wire protocol streams are deferred in Phase 1** (`CopyInResponse` / `CopyOutResponse` / `CopyData` return explicit `SQLSTATE 0A000`; bulk file import/export uses SQL `COPY ... FROM/TO` via `brew-formats`, and client streaming batch ingest uses BrewTap V1 `InputBatch`);
   - PL/pgSQL, stored procedures/triggers, `LISTEN`/`NOTIFY`, PG logical/physical replication protocols, external `PREPARE TRANSACTION` two-phase SQL syntax, large objects (`lo_*`), cross-transaction server-side `DECLARE CURSOR`, and custom PG extension OIDs are out of scope.

## 5. Authentication, Phased Authorization (Phase 1 Two-Tier + RBAC Plan B Target Design), and Security Auditing

### 5.1 Unified Authentication Backend and Transport Security Policy

`brew-engine` defines a single `Authenticator` trait shared identically across BrewTap V1 and PG Wire so both protocols enforce identical credential verification and cryptography:

| Auth Method | Credential Storage & Verification | Transport & Scope Boundary |
| --- | --- | --- |
| **SCRAM-SHA-256** (default) | RFC 5802 / RFC 7677: unique 16B random salt per user, `>= 4096` iterations (default `15,000`); `catalog/` persists only `(salt, iterations, stored_key, server_key)`—**never plaintext or reversible passwords** | Supported on both BrewTap V1 and PG Wire; non-loopback access requires TLS 1.3 by default |
| **API Token / API Key** | Recognizable prefix (e.g., `btk_<token_id>_<secret>`); server persists only `token_id`, owning `user_id`, `BLAKE3`/`SHA-256(secret)` digest, creation time, optional `expires_at`, and revocation flag | Designed for collectors, BI tools, and scripts; **enforces TLS 1.3 (or UDS) by default**, rejecting plaintext non-loopback connections |
| **TLS 1.3 / optional mTLS** | When a client CA trust bundle is configured for mTLS, maps client certificate `SAN` / `CN` to a registered account (optionally stacked with SCRAM/Token as 2FA) | Suits zero-trust microservices and automated pipelines |
| **Unix Domain Socket Peer** | Reads kernel `SO_PEERCRED` (`uid`/`pid`) and maps via explicit `peer_user_map` to a local administrative account | Strictly local same-host UDS only; never over network sockets |

### 5.2 Unified Pluggable `Authorizer` Contract and Phase 1 Default Two-Tier Policy

Following L1 ([architecture.md](../arch/architecture.md) Sections 1 & 7), `brew-engine` invokes one pluggable **`Authorizer`** trait at every Binder check, Session cancel check, admin command, and `system` view scan:

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthzObject {
    System,
    Database(DatabaseId),
    Schema(DatabaseId, SchemaId),
    Table(DatabaseId, SchemaId, TableId),
    Column(DatabaseId, SchemaId, TableId, ColumnId),
    Function { db_id: DatabaseId, schema_id: SchemaId, name: String },
    Query { owner_id: UserId, query_id: QueryId },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PrivilegeAction {
    Select, Insert, Update, Delete,
    Create, Alter, Drop, Usage, Execute,
    Rewrite,        // Manual REWRITE TABLE / maintenance trigger
    DiagnoseRead,   // Cross-account read-only system diagnostics, others' SQL/params/detailed Profiles
    CancelAny,      // Cross-account query cancellation
    ManageAuth,     // Manage users, tokens, roles, and grants
    ManageConfig,   // Dynamically update system-level settings
}

pub trait Authorizer: Send + Sync {
    /// Fine-grained authorization check; denials return ErrorKind::PermissionDenied and emit a security audit event.
    fn authorize(
        &self,
        principal: &AuthenticatedPrincipal,
        action: PrivilegeAction,
        object: &AuthzObject,
        catalog_commit: CommitNumber,
    ) -> Result<(), BrewError>;

    /// Determines whether the principal may view sensitive diagnostic fields (SQL text, params, detailed Profile) owned by target_owner.
    fn can_view_sensitive_diagnostics(
        &self,
        principal: &AuthenticatedPrincipal,
        target_owner: UserId,
        catalog_commit: CommitNumber,
    ) -> bool;
}
```

**Phase 1 Default Implementation (`TwoTierAuthorizer`, `authz_mode = "two_tier"`):**
- Targets a single trusted team with two fixed account tiers: **Ordinary User (`StandardUser`)** and **Administrator (`Admin`)**.
- **Ordinary Users:** Share DDL/DML/query access and business catalog views across user databases; can inspect their own running queries, historical summaries, and detailed Profiles across sessions and cancel their own queries; **cannot** manage users/tokens, alter system settings, inspect another user's sensitive SQL/parameters/detailed Profiles, or cancel another user's queries.
- **Administrators:** Hold all business privileges plus administrative capabilities (`REWRITE`, cross-account diagnostics and cancellation, user/token lifecycle management, and system configuration).
- **Non-bypass invariant:** Direct calls to underlying table functions or scans of internal `system` tables pass through the exact same `Authorizer` check and row-level redaction as top-level `system.*` views.

### 5.3 Target Authorization Model: Complete RBAC Plan B Design (Seamless Cutover)

When deployments evolve to multi-team or multi-tenant fine-grained isolation, enabling **`RbacPlanBAuthorizer` (`authz_mode = "rbac_b"`)** under the exact same `Authorizer` trait requires zero changes to Binder, Session, or protocol layers. **RBAC Plan B** specifies:

1. **Dual-Track Grant Model (Direct User Grants + Role Grants & Inheritance):**
   - Simultaneously supports **direct grants to Users** (`GRANT <action> ON <object> TO USER <u_name>`) and **grants to Roles** (`GRANT <action> ON <object> TO ROLE <r_name>`) combined with multi-level User/Role membership inheritance (`GRANT ROLE <parent_role> TO USER <u_name> | ROLE <child_role>`).
   - **Effective privilege union:** A user `U`'s effective privileges under their active role set equal:
     $$\text{EffectiveGrants}(U) = \text{DirectGrants}(U) \cup \bigcup_{R \in \text{ReachableActiveRoles}(U)} \text{RoleGrants}(R)$$
     where `ReachableActiveRoles(U)` is the transitive closure of ancestor roles reachable from `U`'s directly active roles (supporting optional `SET ROLE` narrowing; all granted roles active by default).
2. **Mandatory Acyclic DAG Enforcement (Cycle Prevention):**
   - Role inheritance edges form a directed graph $G = (V_{\text{roles}}, E_{\text{inherit}})$. Every `GRANT ROLE parent TO ROLE child` validates reachability in the `catalog/` Head Log commit guard before CAS: if `parent == child` or `child` can already reach `parent` (introducing a cycle of any length), the commit is **rejected immediately with `ErrorKind::ConstraintViolation` (`cyclic role inheritance detected`)**.
   - Because `catalog/` Head CAS strictly serializes role-graph mutations, even two concurrent sessions issuing `GRANT ROLE A TO ROLE B` and `GRANT ROLE B TO ROLE A` have at most one CAS land while the second deterministically detects the cycle against the new Head and fails—**100% eliminating concurrent cycle races**.
3. **6-Level Object Hierarchy & Privilege Actions:**
   - Object hierarchy is strictly **`System` → `Database` → `Schema` → `Table` → `Column` / `Function`**.
   - Table-level `SELECT` is satisfied either by a table-level `SELECT` grant or by column-level `SELECT` grants covering every referenced column; accessing objects inside a database/schema requires `USAGE` on the enclosing database/schema (or higher-scope administrative privilege); `REWRITE`, `DIAGNOSE_READ`, `CANCEL_ANY`, `MANAGE_AUTH`, and `MANAGE_CONFIG` act as first-class privileges participating uniformly in user grants and role inheritance.
4. **Atomic `catalog/` Head Log Persistence & Versioned Cache Invalidation:**
   - **Unified persistence:** Users (`UserId` + SCRAM credentials + status), API Tokens (digest + expiry), Roles (`RoleId`), inheritance edges `(member_id, role_id, admin_option)`, and Grant records `(grantee_kind, grantee_id, object_ref, action, grant_option)` are encoded as strongly typed Protobuf Actions persisted atomically via CAS in `<location>/cellar/v1/catalog/` Name Registry Head Log (and its incremental Checkpoint Packs), with zero external authorization DB.
   - **`catalog_commit`-versioned cache invalidation:** Each server node caches an immutable `Arc<AuthzCatalogSnapshot>` tagged with `catalog_commit: CommitNumber`, precomputing per-role transitive closures and privilege indexes. Whenever any `GRANT`/`REVOKE`/`DROP ROLE`/`DROP USER` advances `catalog/` Head `commit` (immediately on writer CAS; via `catalog/` Head poll on replicas), the engine atomically swaps `Arc<AuthzCatalogSnapshot>`.
   - **Immediate revocation guarantee:** Every new SQL statement binds the latest `catalog_commit` authorization snapshot during Binder validation; any committed `REVOKE` **takes effect immediately on the very next statement** across the issuing and all other sessions (zero fixed-TTL stale cache window). Revoked API Tokens or disabled accounts fail immediately with `ErrorKind::Authentication` / `PermissionDenied` on the next request or cross-connection action.
5. **Smooth Cutover from Phase 1 Two-Tier to RBAC Plan B:**
   - The `catalog/` Protobuf schema reserves Role and Grant Action definitions from Phase 1.
   - Switching to `authz_mode = "rbac_b"` automatically binds existing `Admin` accounts to the built-in `brew_admin` role (full privileges) and maps existing `StandardUser` accounts to a default team role for backward-compatible cutover before administrators tighten grants incrementally.

### 5.4 Structured Security Audit Log (Strictly Decoupled from Diagnostic Logs)

To avoid conflicting with L1 Section 7 (where diagnostic query logs may drop records under overload and are not a reliable audit trail), security auditing runs on a **strictly separate pipeline**:

- **Audited events:** (i) Authentication successes and failures (client IP, protocol, auth method, failure reason); (ii) authorization denials (`PermissionDenied` with principal, target object, and attempted action); (iii) all user/token/role/inheritance/`GRANT`/`REVOKE` mutations; and (iv) destructive DDL (`DROP`/`ALTER`), `ATTACH`/`DETACH`, and `REWRITE` administrative operations.
- **Output & secret redaction:** Emitted to a dedicated `audit_log` sink (rotated local JSONL file, syslog, or dedicated object-store archive stream) with monotonic sequence, UTC timestamp, `node_id`, `session_id`, `query_id`, `user_id`, `client_addr`, `event_type`, and `outcome`. **Plaintext passwords, SCRAM salts/keys, plaintext API Tokens, and TLS private keys must never appear in audit logs, runtime logs, or diagnostic logs.**

## 6. System Tables (`system`), Observability, Diagnostic Logs, and Read-Only Ops HTTP

### 6.1 Reserved `system` Database Mechanism and Read Paths

Strictly implementing L1 ([architecture.md](../arch/architecture.md) Section 7):

- **Read-only & lifecycle isolation:** `DatabaseManager` mounts the reserved `system` database at Engine startup; users query views via standard three-part names (`system.main.running_queries` or shorthand `system.running_queries`), and any DDL, DML, or `DETACH` targeting `system` fails immediately at the Binder with `ErrorKind::PermissionDenied`.
- **Zero source duplication, unified `PhysicalTableScan`:** Live virtual views register as built-in `TableFunction`s taking point-in-time snapshots directly from `DatabaseManager`, `SessionRegistry`, `WorkerPool`, `MemoryManager`, `BufferManager`, `IoManager`, and Cellar `TableState` tagged with `sampled_at`; diagnostic history tables are ordinary internal Cellar native tables scanned under transaction read views. Both execute through standard `PhysicalTableScan` on `brew-pipeline`, supporting arbitrary SQL filters, projections, aggregations, and joins (e.g., joining `running_queries` with `memory_pools`) without a dedicated Virtual Table Provider.
- **Multi-node schema readiness:** Every live and historical view includes `node_id` and unified `query_id`, populated locally in Phase 1 to support seamless cross-node aggregation later.

### 6.2 Complete `system` System Table View Catalog

The table below specifies all 18 read-only `system` views, their backing implementation, data sources, and access-control rules:

| Category | System View Name | Backing Kind | Data Source | Key Columns & Isolation Rules |
| --- | --- | --- | --- | --- |
| **Catalog Metadata** | `system.databases` | Virtual | `DatabaseManager` + `catalog/` | `node_id`, `database_id`, `database_name`, `location`, `state`, `is_read_only`, `attached_at` |
| | `system.schemas` | Virtual | Per-DB `brew-catalog` | `database_name`, `schema_id`, `schema_name`, `is_default` |
| | `system.tables` | Virtual | Per-DB `brew-catalog` + Cellar | `database_name`, `schema_name`, `table_id`, `table_name`, `table_type`, `schema_version`, `has_primary_key`, `partition_spec`, `sort_order`, `ttl_spec`, `estimated_rows`, `exact_stats` |
| | `system.columns` | Virtual | Per-DB `brew-catalog` | `database_name`, `schema_name`, `table_name`, `column_id`, `column_name`, `ordinal_position`, `logical_type`, `nullable`, `has_initial_default`, `has_write_default` |
| | `system.functions` | Virtual | `system` Catalog | `function_name`, `category` (`scalar`/`aggregate`/`window`/`table`), `signatures`, `volatility`, `null_behavior`, `parallel_safe` |
| **Sessions & Queries** | `system.sessions` | Virtual | `SessionRegistry` | `node_id`, `session_id`, `protocol`, `user_id`, `username`, `client_addr`, `current_db`, `txn_state`, `view_lag_ms`, `connected_at`, `active_query_id`, `sampled_at` (ordinary users see only own or redacted peer metadata) |
| | `system.running_queries` | Virtual | `SessionRegistry` + `QueryContext` | `node_id`, `query_id`, `session_id`, `user_id`, `username`, `state`, `priority`, `sql_text` (redacted cross-account), `started_at`, `elapsed_us`, `memory_used_bytes`, `memory_peak_bytes`, `pinned_bytes`, `spilled_bytes`, `wait_cause`, `sampled_at` |
| | `system.query_history` | Internal persistent | Cellar native history table | `node_id`, `query_id`, `session_id`, `user_id`, `username`, `status`, `error_kind`, `sql_text`, `plan_time_us`, `exec_wall_us`, `total_cpu_us`, `rows_read`, `rows_returned`, `rows_written`, `peak_memory_bytes`, `spilled_bytes`, `wait_breakdown_json`, `started_at`, `finished_at` (`Authorizer`-isolated sensitive SQL/params) |
| | `system.query_profiles` | Internal persistent | Cellar native history table (on-demand) | `node_id`, `query_id`, `user_id`, `profile_json` (100% identical schema to `EXPLAIN ANALYZE`'s `ExplainAnalyzeReport`), `created_at` (ordinary users see only their own `query_id`) |
| **Memory & I/O** | `system.memory_pools` | Virtual | `MemoryManager` + `SpillManager` | `node_id`, `domain` (`engine`/`buffer_manager`/`metastore`/`io_buffer`/`background`/`query`), `query_id`, `used_bytes`, `reserved_bytes`, `limit_bytes`, `headroom_used_bytes`, `spill_triggers_total`, `spilled_bytes_total`, `reclaimed_bytes_total`, `sampled_at` |
| | `system.io_stats` | Virtual | `BufferManager` + `IoManager` | `node_id`, `database_id`, `purpose`, `logical_requests`, `logical_bytes`, `backend_bytes`, `read_amplification`, `cache_hits`, `cache_misses`, `pinned_bytes`, `queue_latency_p99_us`, `exec_latency_p99_us`, `errors`, `cancellations`, `sampled_at` |
| **Cellar State** | `system.cellar_tables` | Virtual | `brew-cellar` `TableState` | `node_id`, `database_name`, `table_id`, `table_name`, `head_commit`, `head_floor`, `batches_count`, `max_seq`, `live_data_files`, `live_data_bytes`, `dv_files`, `inline_dv_count`, `pk_sst_files`, `mem_tier_bytes`, `retired_files`, `retired_bytes`, `active_commit_pins`, `status` (`healthy`/`isolated`), `sampled_at` |
| | `system.cellar_files` | Virtual | `brew-cellar` `TableState` | `database_name`, `table_id`, `file_kind` (`vortex`/`dv`/`pk_sst`/`sec_idx`/`blob`), `file_seq`, `relative_path`, `row_count`, `byte_size`, `min_seq`, `max_seq`, `lsm_level`, `partition`, `sort_order_id`, `sketch_pending` |
| | `system.cellar_maintenance` | Virtual | Cellar leases/Compaction/GC/2PC | `node_id`, `table_id`, `lease_unit`, `lease_generation`, `lease_holder`, `lease_expires_at`, `compaction_state`, `last_compaction_at`, `last_gc_floor_commit`, `gc_retired_deleted_total`, `gc_orphans_retired_total`, `unresolved_prepares_count`, `sampled_at` |
| **Config & Security** | `system.settings` | Virtual | Config Manager + Session | `name`, `value`, `default_value`, `scope` (`startup_frozen`/`dynamic_system`/`session`), `description`, `is_overridden` |
| | `system.users` | Virtual | `catalog/` security snapshot | `user_id`, `username`, `tier` (`admin`/`standard`), `is_disabled`, `auth_methods`, `created_at` (non-admins see only their own row) |
| | `system.authz_grants` | Virtual | `catalog/` security snapshot | `grantee_kind` (`user`/`role`), `grantee_name`, `role_parent`, `object_type`, `object_name`, `privilege`, `with_grant_option`, `catalog_commit` (Phase 1 exposes effective two-tier view; RBAC Plan B exposes full User/Role inheritance & grants; non-admins see only their own effective grants) |
| **Health Metrics** | `system.metrics` | Virtual | `MetricsRegistry` | `node_id`, `metric_name`, `metric_type` (`counter`/`gauge`/`histogram`), `labels_json`, `value`, `sampled_at` (100% shared source with Ops HTTP `/metrics`) |

### 6.3 Asynchronous Diagnostic Log Writer (`System Log Writer`), Overload Protection, and Retention

- **Bounded async buffer with zero commit blocking:** At query completion, `QueryProfiler` emits a summary record (default on) and an optional detailed Profile (when `profile_mode` or slow-query capture is enabled) into an Engine-managed bounded memory ring buffer (default `diag_log_buffer_max_bytes = 32 MiB`, accounted under `PoolBudget::Background`). **User transaction commits never wait for diagnostic logs to flush.** A background `System Log Writer` runs at `Background` priority, batching by interval (`2 s`) or row count (`1,024`) and committing via the generic Table Writer in an independent internal transaction to `system.query_history` / `system.query_profiles`. Log writes and retention cleanup set `skip_diagnostic_logging = true` to prevent recursive self-logging.
- **Overload drop priority & explicit gap reporting:** When the bounded buffer fills, foreground queries never block and memory never grows unboundedly. Eviction strictly enforces priority: **drop ordinary successful fast-query summaries first while preserving failed-query (`status != 'ok'`) and slow-query (`>= slow_query_threshold_ms`) summaries**. Every drop increments `system_log_dropped_total` (by category) and updates the latest gap window exposed in `system.metrics` and operational logs.
- **Durable recovery & fault isolation:** Newly created internal history tables use the default native `TableStorage` (object-native Cellar); on restart, existing history tables reopen using their persisted storage IDs and locations in `catalog/`, staying decoupled from any specific Cellar version. Uncommitted tail batches may be lost on crash, matching the non-audit contract. **Degraded startup is permitted only when faults are strictly confined to diagnostic history:** the server flags `diagnostic_history_degraded = true`, queries to history tables return an explicit unavailability error, and all user databases, live `system` views, and `/metrics` remain fully operational.
- **Retention and storage budget cleanup:** Each diagnostic category defines a retention window (`diag_history_retention_hours = 168 h` / `diag_profile_retention_hours = 72 h`) and capacity budget (`diag_storage_budget_bytes`). Under budget pressure, **early cleanup strictly deletes older detailed `system.query_profiles` first, deleting oldest `system.query_history` only if still over budget**. Cleanup reuses standard Cellar deletion and 3-part safe GC honoring active read views; user tables are never affected unless explicitly configured with `TtlSpec`.

### 6.4 Structured Runtime Logs and Key Diagnostic Events

M0.3f implements [process logging](workspace.md#46-process-logging). Each JSON or text line includes Unix milliseconds, severity, target and a message. Stable `event_code`, `query_id`, execution-local `task_id` and pool-local `worker_id` are included when available. JSON keeps user fields under `fields`, preserves booleans and numbers, and maps nonfinite floats to null. String quoting escapes line breaks and controls in both formats.

Runtime emits WARN `IO_URING_FALLBACK` when requested ring startup falls back to POSIX and WARN `DIRECT_IO_FALLBACK` on the first degradation per FileSystem. ERROR `WORKER_TASK_PANIC` and `PIPELINE_CALLBACK_PANIC` identify caught failures. After filtering the producer copies [CurrentThread](current-thread.md). Outside a slice all three IDs are absent. A nil query or failed lookup leaves only the worker ID. A valid unnumbered task omits only the task ID. A drop-only panic may name `failed_worker_id` after restoration. Emit outside component locks. Never log inside the allocator. Keep raw paths, SQL, credentials, error strings and panic payloads out of messages, targets, codes and fields. [Field masking](../../../crates/brew-runtime/src/logging/record.rs) replaces recognized sensitive values before enqueue, including password, token, SQL, key and path names. Free text and arbitrary keys require caller review. Rust panic hooks are separate from this writer.

The service installs one `RuntimeLogger` through the common facade. Before registration WARN and ERROR write a minimal escaped stderr line without fields or identity. After shutdown or on a failed primary write Runtime uses synchronous best-effort stderr with the masked record and its captured identity. Writer-thread macros are suppressed. A flush failure is reported at shutdown without replay. Process logs have no rotation, audit or history-table guarantees.

Later owners supply `session_id`, `txn_id`, `database_id` and `table_id` when their task bindings exist. The slow-query record and the following kernel events are future contracts.

- **Slow-query log:** Queries whose wall-clock duration reaches `>= slow_query_threshold_ms` (default `1000 ms`) automatically emit a structured slow-query record carrying `query_id`, `user_id`, redacted SQL, plan/exec/wait latency breakdown, peak memory, spilled bytes, and scan file/pruning counts.
- **Key kernel diagnostic events** (always tagged with a stable `event_code`):

| `event_code` | Level | Key Structured Fields | Trigger & Diagnostic Value |
| --- | --- | --- | --- |
| `HEAD_CAS_CONFLICT` | `INFO` / `WARN` | `table_id`, `head_commit`, `attempt_id`, `conflict_class`, `retry_count` | Tracks single-table Head CAS contention, 4-class race outcomes, and backoff rate |
| `LEASE_EVENT` | `INFO` / `WARN` | `lease_unit`, `action` (`acquire`/`handoff`/`takeover`/`fenced`), `old_gen`, `new_gen`, `holder` | Tracks write-unit lease handoff, fast restart takeover, and stale-writer fencing |
| `TXN_OUTCOME_UNKNOWN` | `ERROR` | `txn_id`, `attempt_id`, `table_ids`, `read_back_wait_ms`, `reason` | Alerts on uncertain Head CAS or missing-`intent` 2PC entering background convergence |
| `READ_DEADLINE_EXCEEDED` | `WARN` | `query_id`, `table_id`, `deadline_kind` (`head_confirm_G`/`retention_T`), `elapsed_ms` | Diagnoses replica Head confirm timeout `G = 10 s` or retention expiry `T = 1 h` |
| `MEMORY_SPILL_TRIGGERED` | `INFO` / `WARN` | `query_id`, `operator`, `reclaim_source`, `spilled_bytes`, `engine_used_ratio` | Attributes operator spill at 85% watermark or per-query budget pressure |
| `MEMORY_HARD_LIMIT_REJECT` | `WARN` | `query_id`, `requested_bytes`, `engine_used_bytes`, `hard_limit_bytes`, `wait_ms` | Attributes 92% hard-limit OOM rejections protecting `ReservedHeadroom` |
| `TABLE_ISOLATED_FAIL_CLOSED` | `ERROR` | `database_id`, `table_id`, `error_kind`, `object_key` | Alerts when single-table corruption or unknown features isolate a table fail-closed |
| `PERF_INTERVAL_TRACE` | `DEBUG` (on-demand) | `query_id`, `pipeline_id`, `task_id`, `os_tid`, `start_ns`, `end_ns` | Exports Task-to-OS-thread execution intervals for offline `perf` flamegraph attribution |

### 6.5 Lightweight Read-Only Ops HTTP Endpoints

`brew-server` serves Ops HTTP on a dedicated listener port (default `127.0.0.1:9100`, toggleable), **accepting `GET`/`HEAD` only and strictly exposing zero SQL execution, table mutation, or config-change endpoints** (all administration runs over authenticated SQL sessions):

| Endpoint | HTTP Status & Payload Semantics | Backing Source |
| --- | --- | --- |
| `GET /healthz` | Returns `200 OK` (`{ "status": "ok", "node_id": "..." }`) while process and Tokio/Runtime loops respond; `503` on fatal stall | Lightweight non-blocking probe; zero remote storage I/O |
| `GET /readyz` | Returns `200 OK` only after all 8 startup steps succeed, `catalog/` is healthy, shutdown drain has not started, and enabled protocol listeners are live; returns `503 Service Unavailable` with JSON reason otherwise (carries `diagnostic_history_degraded` warning flag without blocking readiness) | Atomic `Engine` `ReadinessState` |
| `GET /metrics` | Prometheus Text Exposition Format (`text/plain; version=0.0.4`) | Shares the exact same `MetricsRegistry` as `system.metrics` (QPS/latencies, sessions, 3-tier memory watermarks & spill, S3-FIFO hit rate, I/O read amplification, Cellar Head CAS/Lease/GC/2PC, diagnostic drop counts) |

## 7. Modular Dotted Configuration System (`brew-common::config`)

### 7.1 Six-Level Source Precedence, Mutability Scopes, and `SHOW`/`RESET` Semantics

All configuration runs on `brew-common::config`'s modular dotted framework (`<prefix>.<field>`, e.g., `server.location`, `runtime.memory.soft_limit_ratio`, `vector.chunk_size`, `cellar.compaction_interval_ms`, `session.view_lag_ms`), resolving across restarts and runtime strictly in **six source precedence levels (low → high)**:

`Default < ConfigFile (TOML) < Env (BREWDB_*) < DynamicSystem (catalog/ ALTER SYSTEM) < Cli < Session`

- **Dotted environment mapping:** `BREWDB_<PREFIX>__<FIELD>` (double underscores separate all path segments and single underscores are preserved, e.g. `BREWDB_RUNTIME__WORKER__THREADS` selects `runtime.worker.threads`); CLI flags outrank persisted `DynamicSystem` overrides so operators can apply emergency boot-time overrides cleanly.
- **Four-layer runtime snapshots:** (i) `Static` (startup-frozen); (ii) `Arc<ConfigOptions>` (dynamic system config atomically replaced via `clone -> batch apply -> Extension::validate() + CrossValidator -> atomic publish`); (iii) `SessionConfigOverrides` (sparse session overrides validating scope and `ceiling_key` on write); (iv) `QueryConfig` (immutable per-query `Arc<ConfigOptions>` providing O(1) lock-free `extension::<T>()` on hot paths).
- **`SHOW` / `RESET` / `ALTER SYSTEM RESET` semantics:**
  - `SHOW <prefix>.<field>` / `SHOW ALL` enumerates registered entries with redaction (`sensitive = true` secrets/credentials always masked, sharing a single source with `system.settings` and `pg_catalog.pg_settings`);
  - `RESET <prefix>.<field>` / `RESET ALL` removes matching overrides from `SessionConfigOverrides`, falling back immediately to the active system baseline (`Cli` / `DynamicSystem` / `Env` / `ConfigFile` / `Default`);
  - `ALTER SYSTEM RESET <prefix>.<field>` (requires `PrivilegeAction::ManageConfig`) removes the persisted `DynamicSystem` entry from `catalog/` Head Log, atomically reverting to the boot baseline (`Cli` / `Env` / `ConfigFile` / `Default`).

| Mutability Scope (`ConfigMutability`) | Mutation Path | Effective Scope & Durability | Representative Dotted Keys |
| --- | --- | --- | --- |
| **Startup-Frozen (`StartupFrozen`)** | Boot-time Default/TOML/Env/CLI only; `ALTER SYSTEM` and `SET` both rejected | Immutable for the entire Engine lifetime | `server.location`, `server.brewtap_listen_addr`, `runtime.worker.threads`, `runtime.memory.limit_ratio`, `vector.chunk_size`, `runtime.io.direct_enabled`, `server.authz_mode` |
| **Dynamic System (`DynamicSystem`)** | Administrator via `ALTER SYSTEM SET / RESET`, atomically committed to `catalog/` Head Log | Persists across restarts; applies immediately to new queries and background tasks (replicated via `catalog/` Head) | `pipeline.chunks_per_slice`, `runtime.memory.soft_limit_ratio`, `runtime.memory.spill_limit_ratio`, `runtime.memory.hard_limit_ratio`, `server.slow_query_threshold_ms`, `server.max_concurrent_queries`, `cellar.compaction_interval_ms` |
| **Session-Only (`SessionOnly`)** | Any session via `SET` / `RESET` or protocol startup params | Scoped to current `Session` only; non-persistent | `session.search_path`, `session.profile_mode` |
| **Dynamic Default + Session Override (`DynamicSystemWithSessionOverride`)** | System default mutated via `ALTER SYSTEM`; session overrides via `SET` bounded by `ceiling_key` | System default persists; session override is non-persistent | `session.view_lag_ms` (`S < T`), `session.query_timeout_ms` (capped by `server.max_query_timeout_ms`), `session.query_memory_limit_bytes` (capped by `server.max_query_memory_limit_bytes`) |

Mandatory validation rules (enforced atomically at boot, `ALTER SYSTEM`, and `SET`, covering cross-field invariants V1–V8):
- Memory watermarks must satisfy `0.50 <= runtime.memory.soft_limit_ratio < runtime.memory.spill_limit_ratio < runtime.memory.hard_limit_ratio <= 0.95` (V1, protecting at least 5%–8% `ReservedHeadroom`);
- `vector.chunk_size` must be a multiple of `1024` within `1024..=65536` and align with `cellar.vortex_part_rows` / `cellar.vortex_row_group_rows` (V3);
- Any non-loopback listener with `server.require_tls_non_loopback == true` must supply a valid, parseable TLS certificate and private key with zero port conflicts (V4);
- Session `session.query_memory_limit_bytes` and `session.query_timeout_ms` cannot exceed `server.max_query_memory_limit_bytes` / `server.max_query_timeout_ms` (V5), and `session.view_lag_ms < T` (V2).

### 7.2 Core Server-Layer Dotted Configuration Reference

(Kernel `runtime.*`, `pipeline.*`, `vector.*`, `cellar.*`, and `exec.*` parameters reside in their respective subsystem design documents; the table below summarizes `server.*` and `session.*` keys):

| # | Dotted Key (`<prefix>.<field>`) | Default | Scope | Purpose & Safety Bound |
| --- | --- | --- | --- | --- |
| 1 | `server.location` | Required (e.g., `file://...` / `s3://...`) | `StartupFrozen` | Root URI for unified object-native Cellar data and metadata |
| 2 | `server.node_id` | Auto-generated UUIDv7 (overrideable) | `StartupFrozen` | Stable node identity written to leases, diagnostics, system views, and audit logs |
| 3 | `server.brewtap_listen_addr` | `127.0.0.1:5433` (or UDS path) | `StartupFrozen` | BrewTap V1 listener address (empty disables listener) |
| 4 | `server.pgwire_listen_addr` | `127.0.0.1:5432` | `StartupFrozen` | PG Wire v3 listener address (empty disables listener) |
| 5 | `server.ops_http_listen_addr` | `127.0.0.1:9100` | `StartupFrozen` | Read-only Ops HTTP (`/healthz`/`/readyz`/`/metrics`) listener address |
| 6 | `server.io_threads` | `min(4, max(2, cores / 4))` | `StartupFrozen` | Worker thread count of `brew-server`'s isolated lightweight Tokio pool |
| 7 | `server.require_tls_non_loopback` | `true` | `StartupFrozen` | Enforces TLS 1.3 for non-loopback access and API Token authentication |
| 8 | `server.authz_mode` | `two_tier` (or `rbac_b`) | `StartupFrozen` | Authorization engine mode: Phase 1 fixed two-tier policy or target RBAC Plan B |
| 9 | `server.max_sessions` | `1024` | `DynamicSystem` | Maximum concurrent authenticated sessions (separate `128` cap for unauthenticated sockets) |
| 10 | `server.max_concurrent_queries` | `max(16, runtime.worker.threads * 2)` | `DynamicSystem` | Global concurrent query admission cap |
| 11 | `server.brewtap_max_frame_bytes` | `16777216` (`16 MiB`) | `StartupFrozen` | Hard maximum payload size per BrewTap V1 frame |
| 12 | `server.brewtap_outbound_max_bytes` | `33554432` (`32 MiB`) | `DynamicSystem` | Bounded outbound channel byte cap per connection (counted in managed memory, driving TCP backpressure) |
| 13 | `server.brewtap_drain_max_bytes` / `server.brewtap_drain_timeout_ms` | `8 MiB` / `2000 ms` | `DynamicSystem` | Byte and time caps for draining mid-upload input to cleanly reuse a session |
| 14 | `session.view_lag_ms` (`S`) | `1000` ms (`0` = linearizable) | `DynamicSystemWithSessionOverride` | Replica read view lag bound `S` (writes enforce `S = 0` internally; requires `S < T`) |
| 15 | `session.query_timeout_ms` | `300000` ms (`5 min`) | `DynamicSystemWithSessionOverride` | End-to-end request deadline (capped by `server.max_query_timeout_ms`; `0` = system cap) |
| 16 | `server.shutdown_grace_period_ms` | `30000` ms (`30 s`) | `DynamicSystem` | Grace period to drain in-flight requests during graceful shutdown |
| 17 | `server.slow_query_threshold_ms` | `1000` ms | `DynamicSystem` | Slow-query structured log threshold and diagnostic buffer priority line |
| 18 | `server.diag_log_buffer_max_bytes` | `33554432` (`32 MiB`) | `StartupFrozen` | Bounded memory cap of `System Log Writer`'s async diagnostic ring buffer |
| 19 | `server.diag_history_retention_hours` / `server.diag_profile_retention_hours` | `168` h / `72` h | `DynamicSystem` | Retention windows for `system.query_history` and `system.query_profiles` |
| 20 | `server.audit_log_path` | Configured independently | `StartupFrozen` | Dedicated JSONL security audit sink path (never shared with droppable diagnostic buffer) |

## 8. Acceptance Test Matrix and Fault Injection Checklist

All server-layer capabilities must pass the following 6 automated end-to-end acceptance and fault-injection test suites (aligned item-for-item with L1 Section 9 and every invariant in this specification):

| # | Acceptance Suite | Test Construction & Fault Injection | Pass Criteria |
| --- | --- | --- | --- |
| **1** | **BrewTap V1 round-trip, single in-flight, backpressure, & `< 100 ms` cancel release** | (i) Exercise `ClientHello`/TLS/UDS/SCRAM/Token, `Query`/`Prepare`/`Execute`, `brew_vec_v1` and `arrow_ipc_v1` round-trips, plus pre-execution rejection of multi-statement and streaming input + `RETURNING`; (ii) send a second `Query` on the same connection while one is in flight; (iii) pause reading on a throttled slow client over a 10 GiB result set while monitoring outbound channel and `QueryBudget`; (iv) issue cross-connection `Cancel(query_id)` and time `MemoryReservation`, `BufferPin`/`CachedBlockPin`, and Cellar `commit` Pin release; (v) trigger client `Cancel` and server `StopInput` mid-upload (both within and exceeding drain limits) | (i) Both codecs round-trip 100% faithfully and illegal combinations reject before execution; (ii) concurrent in-flight business requests on one connection are deterministically rejected; (iii) slow client memory caps at `server.brewtap_outbound_max_bytes` with zero OOM while `PipelineTask` parks on `WaitCause::OutputBackpressure` releasing its worker; (iv) cancel acceptance decouples from terminal state and resource/pin release completes in **`< 100 ms`**; (v) bounded drain reuses session cleanly while over-limit drain closes connection |
| **2** | **PG Wire v3 driver compatibility suite** | Connect with real `psql`, `tokio-postgres`, `psycopg`, and PostgreSQL JDBC drivers: (i) `SSLRequest` TLS 1.3 upgrade + SCRAM-SHA-256; (ii) Simple & Extended Query (`Parse`/`Bind`/`Describe`/`Execute`/`Sync`/`Flush`/`Close`) across text and binary codecs; (iii) multiple pipelined queries before one `Sync` verifying **ordered pipelining** and error skip-to-`Sync`; (iv) `CancelRequest(pid, secret_key)` on a second socket terminating a running query; (v) `COMMIT` inside a `Failed` explicit transaction; (vi) query `pg_catalog` & `information_schema` views; (vii) send PG `COPY IN/OUT` wire stream vs. SQL `COPY FROM/TO` | (i) All four drivers complete handshake, type codecs, introspection, and prepared statements cleanly; (ii) ordered pipelining preserves exact response ordering; (iii) `CancelRequest` terminates target query accurately; (iv) `COMMIT` in `Failed` returns `ROLLBACK` tag and `ReadyForQuery('I')`; (v) PG `COPY` wire stream returns `SQLSTATE 0A000` while SQL `COPY FROM/TO` via `brew-formats` succeeds |
| **3** | **Auth security policy, Phase 1 two-tier authz, & RBAC Plan B full matrix** | (i) Test SCRAM-SHA-256, API Token, mTLS, and UDS Peer; verify default TLS enforcement on non-loopback and API Tokens; open 200 stalled unauthenticated sockets checking Engine sessions & budgets; (ii) under `authz_mode = two_tier`, verify ordinary-user vs. admin isolation including direct calls to underlying table functions; (iii) under `authz_mode = rbac_b`, test direct User grants, Role grants + 4-level Role inheritance union, self/indirect/concurrent cyclic `GRANT ROLE`, 6-level object hierarchy + `REWRITE`/`DIAGNOSE_READ`/`CANCEL_ANY`, `catalog/` CAS persistence across restarts, and Session B executing immediately after Session A `REVOKE`s; (iv) inspect security audit logs | (i) Unauthenticated sockets consume `0` Engine sessions and `0` `QueryBudget`; plaintext non-loopback/Token rejected by default; (ii) two-tier isolation and table-function non-bypass hold 100%; (iii) RBAC Plan B unions match exact specs, all sync and concurrent cycles fail DAG checks, and `REVOKE` takes effect on the very next statement with zero stale TTL window; (iv) all auth/denial/grant events record to audit log with zero plaintext passwords or tokens leaked |
| **4** | **Fail-Closed startup, graceful shutdown, & 2PC/`CommitOutcomeUnknown` contracts** | (i) Inject a condition-ignoring store backend (`probe_conditional_writes`), corrupt `catalog/`, and single-table corruption; (ii) send `SIGTERM` while a long read, an uncommitted write txn, and active `Committing` single-table & cross-table 2PC txns run concurrently, measuring `/readyz` flip latency and drain behavior; (iii) inject storage timeout during `Committing` to induce `CommitOutcomeUnknown`, verifying `txn_id` in response and `READ_BACK_WAIT` convergence; (iv) crash mid-2PC and restart | (i) Broken store and corrupt `catalog/` fail startup closed; single-table corruption isolates only that table; (ii) `/readyz` flips `503` immediately, new connections fail, abortable work cancels after grace expiry, and all `Committing` txns finish resolution & persistence before polite lease release; (iii) `CommitOutcomeUnknown` includes `txn_id` with `retryable = false` and never reports rolled back; (iv) restart converges pending 2PC and shutdown leaves `0` `MemoryReservation`s and `0` `SpillManager` temp files |
| **5** | **System tables, `EXPLAIN ANALYZE`, & `/metrics` ledger consistency** | (i) Run concurrent queries (inducing Spill and cache Pins) and writes while reconciling `system.sessions`, `system.running_queries`, `system.memory_pools`, `system.io_stats`, `system.cellar_tables`, `system.cellar_maintenance`, and Ops HTTP `/metrics` against internal Engine/Runtime/Cellar counters; (ii) compare `EXPLAIN ANALYZE` against `system.query_profiles` for the same query; (iii) attempt `INSERT`/`DROP` on `system.*` and `DETACH system`; (iv) send `POST`/`PUT` and invalid routes to Ops HTTP | (i) `system.*` and `/metrics` match live Runtime/Cellar accounting (active queries, managed memory, spill bytes, Head `commit`/`floor`/files/lease generation) **100%**; (ii) `EXPLAIN ANALYZE` and `system.query_profiles` match node-for-node and metric-for-metric; (iii) all mutations/detaches of `system` fail with `PermissionDenied`; (iv) Ops HTTP stays strictly read-only |
| **6** | **Async diagnostic log overload protection & history fault degradation** | (i) Pause `System Log Writer`, commit a user write, and verify fresh views immediately see user data while `system.query_history` does not yet; (ii) flood a mix of fast, slow, and failed queries past buffer capacity, resume writer, and reconcile counts; (iii) trigger storage-budget early cleanup; (iv) corrupt only `system.query_history` storage objects and restart | (i) User commit latency is unaffected by paused diagnostic writer with zero recursive self-logging; (ii) overload retains slow and failed summaries preferentially and `system_log_dropped_total` reports exact drops; (iii) early cleanup removes oldest `query_profiles` before oldest `query_history` without touching user tables; (iv) history-only corruption boots in degraded mode with `/readyz` warning flag while user databases and live `system` views operate normally |
