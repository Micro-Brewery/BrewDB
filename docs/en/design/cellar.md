# Cellar open table format, catalogs and Vortex storage

[中文](../../zh/design/cellar.md) · English

> **First release**  BrewDB defaults to the MetaStore Catalog and prioritizes snapshot isolation and atomic commits across tables in one database. The FS Catalog runs independently of MetaStore. Full cross-table isolation on FS is a later goal. Work on `brew-vat` is on hold. Its protocols, dependencies and tests are for evaluation only.

Cellar defines a portable table format, transaction rules and a catalog interface. This design follows the [goals](../arch/goal.md) and [architecture](../arch/architecture.md). See the [workspace](workspace.md) for module boundaries, [MetaStore and transactions](metastore-txn.md) for managed commits, and the [runtime](runtime.md) and [vector engine](vector-engine.md) for I/O and vector contracts.

## 1. Table format and catalog boundaries

### 1.1 Module Responsibility Boundaries and Dependency Guardrails

Different catalog backends can manage the same immutable table format. Exactly one backend may publish versions of a given table at a time.

| Crate | Layer | Direct Internal Dependencies | Core Responsibility Boundary | Strictly Forbidden Behaviors |
| --- | --- | --- | --- | --- |
| `brew-vortex` | Layer 1 | `brew-common`, `brew-vector`, `brew-runtime` | In-house Vortex columnar file codecs and Reader/Writer: Row Group / Part physical layout, 13 `main`-parity integer/string codecs with bounded cascading, sampled `Chooser` and `tally` telemetry, inline file/Part statistics plus mergeable HLL/KMV sketches, predicate/Runtime Filter pruning and late column fetch, and scan-boundary mapping to `brew-vector` compressed forms; implements the unified `FileFormat` contract | **Zero heavy third-party format dependencies (must never pull in `arrow`, `parquet`, or `csv`)**, zero SQL/Catalog/transaction/network dependencies; unaware of table snapshots, Manifests, or the hot write tier |
| `brew-cellar` | Layer 2 | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-txn`, `brew-vortex` | Table format, scans, maintenance, native transactions and OCC. Defines `CellarCatalog` and provides the standalone FS path | No dependency on `brew-metastore`, its implementations, SQL Catalog, Vat or the query execution layer |

Both backends follow these conventions.

1. `FileId(UUIDv7)` names immutable files. `FileSeq(u64)` and `ColumnId(u32)` identify files and columns within a table. Each table advances its own `TableVersion(u64)`. `TxnId(UUIDv7)` identifies a transaction and conveys no commit order.
2. **Default execution batch size and SIMD alignment:** `VECTOR_SIZE = 8192` rows (`8 ×` FastLanes 1024-value SIMD lanes), matching `.vortex`'s default `Part = 8,192` rows and `Row Group = 122,880` rows (`15 × 8192`).
3. **Unified I/O and cache contract:** Linux production deployments default to **`io_uring + O_DIRECT` (4 KiB block alignment)** through `brew-runtime::IoManager`; Cellar-managed rereadable blocks (`.vortex` data/stats blocks, PK SST blocks, shared DV packs, AMT Manifest nodes) flow through **`BufferManager`'s sharded S3-FIFO** cache and expose zero-copy read-only `RawBufferPin` handles to `brew-vector`, whereas private file writes, Hot Log appends, Spill files, and external raw `.vortex` scans bypass the shared block cache.
4. The catalog manages table references, commit records and retention. Cellar files define the authoritative schema, layout and indexes. MetaStore holds control metadata and rebuildable caches only. User rows stay in data files.

### 1.2 Two backends and a shared file layout

The SQL Catalog resolves names and checks dependencies. `CellarCatalog` resolves table IDs to protected committed versions, accepts transaction changes and returns commit outcomes. Applications can also use Cellar directly without a SQL engine.

```text
      Native client              SQL Catalog + Engine
             |                            |
             +---- Cellar transaction ----+
                            |
                CellarCatalog interface  <--- REST client via catalog server
                            |
                   one authority per table
                  /                       \
        FileSystemCatalog             MetaStoreCatalog
        per-table Head CAS            MVCC + Atomic Batch
        intent / decision             table heads + history
                  \                       /
                   TableMetaRef per table
                            |
             immutable Table Metadata JSON
               /            |            \
         Data AMT      Index Section     Dictionary Section
       Vortex + DV       PK SST / idx          dict
```

The following tree shows local managed storage. Standalone FS uses the same `tables/` contents and the control objects in Section 1.4.

```text
<data_dir>/
├── metastore/                                  # Global control plane (brew-metastore-local, zero user rows)
│   ├── LOCK                                    # Process-level exclusive directory lock (flock)
│   ├── CURRENT                                 # Atomic pointer to active Checkpoint + CRC32C
│   ├── checkpoint.<seq>.meta                   # Authoritative-domain snapshot + CRC32C
│   └── wal.<seq>.log                           # Sequential Commit WAL segments
└── db/
    └── <db_id>/                                # Per-database physical directory keyed by DatabaseId(UUIDv7)
        └── tables/
            └── <table_id>/                     # Per-table Cellar Open Format root keyed by TableId(UUIDv7)
                ├── metadata/
                │   └── meta.<file_id>.json     # Immutable versioned root Table Metadata (JSON)
                ├── manifest/
                │   └── <file_id>.amt           # Immutable compact binary AMT Data Manifest / Index list (+ CRC32C)
                ├── dictionary/
                │   └── <file_id>.dict          # Immutable column dictionary blocks and index
                ├── data/
                │   └── <file_id>.vortex        # Immutable columnar data file (FileId = UUIDv7)
                ├── dv/
                │   └── <file_id>.dv            # 4 KiB-aligned immutable shared RoaringBitmap DV pack (+ dir + CRC32C)
                └── index/
                    ├── pk/
                    │   └── <file_id>.sst       # 4 KiB-aligned immutable PK LSM-SST (Bloom/Ribbon + 2-Level Index)
                    └── sec/
                        └── <index_id>/
                            └── <file_id>.idx   # Optional secondary/skip accelerant segment (e.g., 64-bit 3-gram)
```

### 1.3 Snapshot and commit contract

**There is no Database Manifest.** The catalog keeps a head and history for each table. The namespace registry handles name and identity changes only. Ordinary DML neither updates a database-wide table list nor checks a shared database head. File existence cannot establish commitment. A multi-table write requires one transaction domain on one backend. Reject mixed FS and managed writes before prepare.

| Operation | Contract |
| --- | --- |
| `begin_snapshot` | Acquire and pin a `CatalogSnapshot` at first database access before resolving catalog objects. The backend returns an opaque protected handle or rejects the requested isolation level before execution. |
| `load_table_at(snapshot, table_id)` | Resolve the definition, `TableVersion` and `TableMetaRef` in the same view. Construct each `TableSnapshot` on demand, even for a table first touched later. |
| `commit(txn_id, snapshot, changes)` | Supply expected versions, immutable new references, write sets and catalog dependencies for affected tables. Return committed, definitively aborted or outcome unknown for the transaction. Check repeated requests by transaction identity. Never blindly replay an unknown outcome. |
| Release snapshot | Release protection after transactions, scans and maintenance finish. Retain versions needed by recovery, pending transactions or active views. |

Readers overlay their own private changes. Writers persist data, DVs, synchronous indexes and table metadata, then validate logical rows, unique keys, schemas and catalog dependencies. Protect validation until publication. A changed head requires revalidation. Only proven independent changes may be rebased by rebuilding affected metadata, reconciling `FileSeq` allocation and index references. Never overwrite a newer head unconditionally. The caller decides whether to retry a logical conflict as a whole transaction.

### 1.4 Standalone FileSystemCatalog

Local filesystems or object stores handle publication and recovery without a MetaStore or SQL service. The paths below are logical. The format specification will define their encoding.

```text
catalog/registry
tables/<table_id>/_meta/head
tables/<table_id>/_meta/{commits,checkpoints}/...
transactions/<txn_id>/{intent,decision}
```

- **Single table.** Readers pin a committed table version and its references for a stable view across later writes. One mutable head references the table log and checkpoints. Persist immutable objects first. A successful conditional replacement of the expected head publishes the change. Different tables advance independently. Partitions within one table publish together. Reject concurrent writes without reliable CAS or equivalent exclusion and durability.
- **Multiple tables.** The target protocol uses two-phase commit. The coordinator writes an `intent` listing participants and expected versions, then records `Prepare` by CAS on each head and protects the write set. Only after all prepare successfully can it create the unique `decision=commit` object conditionally. Abort competes for the same object. Recovery verifies transaction identity and decision and applies `Resolve` idempotently per table. An uncertain decision keeps prepared records and files protected. Never infer abort from uncertainty.
- **Isolation.** Separate resolves may briefly expose a mix of old and new heads. Full cross-table SI is a longer-term goal. It requires consistent capture of table versions and a read protocol that resolves pending publication against one decision or waits. Independent latest-head reads cannot provide this guarantee. Until verified, FS exposes only supported operations and rejects requests for full cross-table SI without silently relaxing isolation.

### 1.5 Managed MetaStoreCatalog

In the first release, `brew-engine` assembles the adapter. MetaStore keeps per-table heads, history, transaction outcomes and participating SQL catalog records under database prefixes in one atomic scope. One `atomic_commit_batch` validates affected tables and dependencies, changes all references and records the decision atomically. Group commit may share a sync while preserving individual outcomes. Managed commits never mirror writes into FS heads or FS decision objects. Immutable table files still require durability before publication.

A managed snapshot pins a published MetaStore MVCC read version. The backend orders commits without requiring writers to compare the previous database commit number. One snapshot resolves each table's historical reference despite different table versions. Suppose a commit moves A from 10 to 11 and B from 20 to 21. A transaction that read A at 10 must still read B at 20 even if it first accesses B after publication. A new transaction sees 11 and 21. Protection covers definitions and all reachable files.

### 1.6 REST, standalone reads and backend migration

The REST Catalog exposes the same contract remotely. The server selects FS or MetaStore and preserves snapshot scope, transaction identity and error semantics. External writers to managed tables must commit through the authoritative service. With a protected committed `TableMetaRef` and file access, a reader can independently scan that table version. Latest-version discovery, protection and publication require the authority. External snapshot leases and user time travel remain outside the first release.

Fence new commits on the old backend before migration, resolve in-flight and uncertain transactions, and retain references for active readers. Verify table identities, history and reachable objects before transferring exclusive write authority. A failed migration must never enable two writers on different backends. An unavailable managed backend never authorizes fallback FS writes.

## 2. In-House `brew-vortex`: Codec Suite, Cascading Selection, and `brew-vector` Mapping

`brew-vortex` sits in Layer 1 with zero heavy third-party format dependencies. Its mandate is to **fully comply with official Vortex standard encodings and wire formats** while achieving **100% parity with (or exceeding) the legacy `brewdb main` branch in compression ratio and scan throughput**, guaranteeing zero regressions after the rewrite.

### 2.1 Physical Chunking Layout and Native Inline Statistics Generation

1. **Two-level cross-column aligned physical granularity:**
   - **Row Group:** Defaults to **`vortex_row_group_rows = 122,880` rows** (exact `15 × 8192`, aligned to `brew-vector`'s `VECTOR_SIZE = 8192`). Local dictionary construction, FSST symbol table training, multi-column shared strategies, and cascading decisions operate per Row Group so statistics are rich while writer memory stays bounded;
   - **Part:** Within each Row Group, every column is partitioned into cross-column aligned **`vortex_part_rows = 8,192`-row Parts**, allowing a shorter trailing Part at file end; very wide string or nested columns may sub-page within a Part (e.g., at `1 MiB` byte caps) to fit `BufferManager` block granularity;
   - **4 KiB block friendliness:** Column blocks, stats sections, and footers align to 4 KiB boundaries wherever practical to minimize `O_DIRECT` read amplification.

```text
+------------------------------------------------------------------------------+
| .vortex Physical File Layout (Little-Endian, 4 KiB-friendly, Footer CRC32C)  |
+------------------------------------------------------------------------------+
| File Header (8B): magic "VTXF" (4B) + format_ver (u16) + flags (u16)         |
+------------------------------------------------------------------------------+
| Row Group 0 (122,880 rows = 15 × 8,192 Parts)                                |
|   ├── Column 0 [Part 0..14]: Validity Bitmap + Encoded Payload (Std/Ext ID)  |
|   ├── Column 1 [Part 0..14]: Validity Bitmap + Encoded Payload               |
|   └── Multi-Column Group (optional SHARED_TABLE / SHARED_DICT + code streams)|
+------------------------------------------------------------------------------+
| Row Group 1 ... Row Group K-1 (final RG may be < 122,880 rows / short Part)  |
+------------------------------------------------------------------------------+
| Inline Statistics & Sketches Section                                         |
|   ├── File-Level Stats: row_count, null_count, exact min/max, avg_byte_width |
|   ├── Part-Level Stats: per-col per-part [row_count, null_count, min, max]   |
|   └── Sketches: HyperLogLog (12-bit / 4 KiB) NDV + KMV Bottom-k (k=4096)     |
+------------------------------------------------------------------------------+
| Layout Metadata (Compact Binary): RG offsets, codec trees, extension list    |
+------------------------------------------------------------------------------+
| Postscript (32B): layout_off, layout_len, stats_off, stats_len, crc32c, "VTXF"|
+------------------------------------------------------------------------------+
```

2. **Native inline statistics and sketches generated at write time (zero second pass):**
   While streaming a `.vortex` file, the writer synchronously emits two classes of metadata without waiting for background `ANALYZE`:
   - **Exact pruning evidence (strictly consistent with the read view):** File-level and Part-level `row_count`, `null_count`, exact `min`/`max` (under `brew-common::LogicalType` ordering; strings store exact bounds rather than lossy truncations so pruning never produces false negatives), and `avg_byte_width`;
   - **Mergeable optimizer and multi-column sketches:**
     - **HyperLogLog (12-bit precision, 4,096 registers / `4 KiB`):** Provides mergeable NDV (distinct count) estimates with `< 1.6%` relative error, merged losslessly by element-wise maximum across files and partitions for optimizer cardinality estimation;
     - **KMV (Bottom-k) sampling sketch (default `vortex_kmv_sketch_k = 4096`, persisted stable 64-bit hash):** Retains the `k` smallest distinct hashes in a single pass, enabling both unbiased NDV estimation and accurate **Jaccard similarity** via set intersection between column sketches (avoiding noisy HLL inclusion-exclusion differences on low-overlap pairs) to pre-screen cross-column `SHARED_DICT` candidates in microseconds.

```rust
use brew_common::{ColumnId, LogicalType, ScalarValue};

#[derive(Debug, Clone)]
pub struct VortexWriteOptions {
    pub row_group_rows: usize,             // Default 122_880 (15 * 8192)
    pub part_rows: usize,                  // Default 8_192 (aligned with VECTOR_SIZE)
    pub chooser_mode: ChooserMode,         // Default ChooserMode::Sampled
    pub max_int_cascade_depth: u8,         // Default 3
    pub max_str_cascade_depth: u8,         // Default 2
    pub interop_strict_standard: bool,     // Default false (true writes official std codecs only)
    pub kmv_sketch_k: usize,               // Default 4096
    pub enable_hll_sketch: bool,           // Default true (12-bit / 4 KiB)
}

#[derive(Debug, Clone)]
pub struct PartStats {
    pub part_index: u32,
    pub row_count: u32,
    pub null_count: u32,
    pub min_value: Option<ScalarValue>,
    pub max_value: Option<ScalarValue>,
}

#[derive(Debug, Clone)]
pub struct ColumnFileStats {
    pub column_id: ColumnId,
    pub logical_type: LogicalType,
    pub row_count: u64,
    pub null_count: u64,
    pub min_value: Option<ScalarValue>,
    pub max_value: Option<ScalarValue>,
    pub avg_byte_width: f32,
    pub hll_registers: Option<Box<[u8; 4096]>>, // 12-bit HLL (4 KiB)
    pub kmv_hashes: Option<Vec<u64>>,           // Sorted Bottom-k persisted hash sample
    pub part_stats: Vec<PartStats>,
}
```

### 2.2 Full `brewdb main`-Parity Codec Families and Bounded Cascading

All scalar codecs compose through **bounded-depth recursive cascading**: any integer child stream emitted by a codec (dictionary codes, RLE run lengths, Front Coding prefix lengths, Delta residuals, Sparse exception indices) feeds recursively into the integer chooser, while dictionary string entries feed recursively into the string chooser. High-leverage combinations such as `RLE(DICT(BITPACK))` and `DICT(FRONT(FSST))` emerge naturally by construction without hard-coding combinatorial special cases.

#### 1. Integer Family (7 Codecs + Bounded Cascade Depth `MAX_DEPTH = 3`)

Narrow integer types (`i8`/`i16`/`i32` as well as `DATE`/`TIMESTAMP`/`DECIMAL64`) encode losslessly by value range rather than declared type width:

| # | Codec Name | Wire Format and Physical Structure | Cascading Behavior and Target Workloads |
| --- | --- | --- | --- |
| 1 | `Constant` | Single `v: i64` + row count `n` (zero array payload) | Terminal; constant columns, constant partition keys, zero-residual deltas |
| 2 | `BitPacked` | **FastLanes 1024-value** block Frame-of-Reference `base` + fixed `bit_width` (`0..=64`; `bit_width = 64` acts as zero-overhead raw passthrough fallback) | Terminal; tracks drifting timestamps and auto-increment IDs per 1024-value unit; foundation of all integer cascades |
| 3 | `Delta` | Leading anchor `first` + ZigZag-encoded adjacent differences (recursively fed to integer cascade) | `depth + 1`; monotonic or near-monotonic timestamps, ordered sequences, and trend metrics |
| 4 | `Rle` | Run values `values` + run lengths `run_lengths` (**each independently** fed to integer cascade) | `depth + 1`; sort-clustered partition columns, repeated status codes, low-churn attributes |
| 5 | `Dict` | Distinct dictionary `dict` + compact integer `codes` (both recursively eligible for integer cascade) | `depth + 1`; low-to-medium cardinality integer enums and ID sets (composes with `Rle`/`BitPacked` codes for high ratios) |
| 6 | `Sparse` | Dominant value `dominant` + exception `patch_indices` + `patch_values` (both recursively cascaded) | `depth + 1`; 95%+ default/zero columns punctuated by rare outliers or error codes |
| 7 | `Strided` | Base `base` + constant stride `stride` + step counts `steps` (`steps` recursively fed to integer cascade, supporting non-monotonic multiples) | `depth + 1`; second/millisecond-aligned timestamps, quantized price tiers, constant-stepped IDs |

#### 2. String Family (6 Codecs + Bounded Cascade Depth `MAX_DEPTH = 2`) and Multi-Column Strategies

| # | Codec / Strategy | Wire Format and Physical Structure | Cascading Behavior, Search Capability, and Target Workloads |
| --- | --- | --- | --- |
| 1 | `Constant` | Single string value + row count `n` | Terminal; constant string columns |
| 2 | `Plain` | Length integer stream (via integer cascade) + contiguous raw bytes (aligned to `VarBinView`, zero-copy convertible to 16B `StringView`) | Baseline fallback; high-entropy random IDs or very short columns |
| 3 | `Fsst` | 255-entry FSST symbol table (trained on `64 KiB` column sample) + compressed byte stream + length stream | Supports **compressed-space equality matching** (pre-encoded constants) and **`Sequence` byte-automaton `LIKE` matching without decompression** (precomputed per-code state transitions per chunk) |
| 4 | `Dict` | Distinct dictionary string column (recursively fed into string `Chooser`, naturally producing **`DICT(FSST)`** and **`DICT(FRONT(FSST))`**) + integer `codes` stream (fed to integer cascade, naturally yielding RLE-over-Dict) | `depth + 1`; ClickBench `URL`/`Referer`/`Title`, AI Agent `service_name`/`model_name`, core categorical text |
| 5 | `Front` | Shared prefix lengths with predecessor (via integer cascade) + remaining suffix bytes (further compressible via `Fsst` or `Lz`) | `depth + 1`; sorted dictionaries and prefix-heavy URLs/paths/trace hierarchies (closes the gap between FSST's 8B symbol cap and block compressors) |
| 6 | `Lz` | Enabled only when total column bytes `>= LZ_FLOOR` (`4096` bytes); sliding-window `(back_distance, match_len)` back-reference tokens + literal residuals (tokens via integer cascade) | `depth + 1`; long JSON payloads, repeated HTML/prompt fragments, multiline log messages |
| Ext A | `SHARED_TABLE` | Single 255-entry FSST symbol table trained over a multi-column sample (each column contributes at least `FLOOR_SAMPLE_BYTES = 2 KiB` into a `64 KiB` combined sample), with each column front-coded and compressed against the shared table | Co-alphabet text columns in the same table (e.g., `URL`, `Referer`, `Title`), markedly improving compression on smaller columns |
| Ext B | `SHARED_DICT` | Candidate column groups pre-screened via **KMV Sketch Jaccard similarity**; stores one union dictionary (recursively passed through string `Chooser`, gaining `FRONT` + `FSST`) while each participating column stores only integer codes into it | Overlapping value domains (`URL` & `Referer`, `src_service` & `dst_service`), storing shared values once across columns |

#### 3. Floating-Point, Nested, and Generic Block Fallback Codecs

| Codec Category | Codec Name | Physical Layout and Engineering Rules |
| --- | --- | --- |
| Floating-Point | `ALP` (Adaptive Lossless Floating-Point) | Losslessly converts finite-decimal IEEE-754 `f32`/`f64` values into fixed-point integers fed to the integer cascade (e.g., `BitPacked`), storing non-conforming floats in a compact patch list; lossless multi-GB/s decode |
| Float Fallback | `Primitive` | Raw IEEE-754 arrays for high-entropy scientific floats or embedding vectors (optionally paired with byte shuffling or block compression) |
| Nested Types | `Struct` / `List` | `Struct` recursively encodes each child field independently; `List` routes `offsets` (or `lengths`) through the integer cascade and recursively encodes `child` independently (fixed-size `ARRAY` omits offsets; SQL `MAP` rides on `List<Struct<K, V>>`) |
| Generic Fallback | `LZ4` / `Zstd` | Optional block-level generic compression fallback for high-entropy unstructured text or binary residuals when net size reduction exceeds threshold; decompressed into `BufferManager` or `Owned` buffers at scan boundary |

### 2.3 Official Vortex Interoperability Boundary and Extension Encoding Registration

`brew-vortex` cleanly separates **official Vortex standard encodings** from **`main`-parity extension encodings** at the encoding-ID layer, supporting both maximum native efficiency and zero-extension ecosystem interoperability:

| Classification | Codec Set | Wire Format and Registration Rules | Cellar Feature Declaration and Interop Behavior |
| --- | --- | --- | --- |
| **Official Vortex Standard Encodings** | `Constant`, `FastLanes BitPacked` / `FOR` / `Delta`, `RunEnd/RLE`, `Dict`, `FSST`, `ALP`, `Sparse`, `VarBinView` (`Plain`), `Struct` / `List`, `LZ4` / `Zstd` | **100% official Vortex standard Encoding IDs and wire format**, zero proprietary divergence | Covered by base feature `vortex_core_v1`; **supports bidirectional cross-read/write with the official Vortex reference implementation** (files written by official Vortex read cleanly in `brew-vortex`, and standard files written by `brew-vortex` read cleanly in official Vortex) |
| **`main`-Parity Extension Encodings** | `brew.strided` (`Strided`), `brew.front` (`Front`), `brew.lz` (`Lz`), `brew.shared_dict` (`SHARED_DICT`), `brew.shared_table` (`SHARED_TABLE`) | Registered under official Vortex's reserved **Extension Encoding ID** namespace with self-describing codec trees | Any table writing extension encodings explicitly declares `vortex_brew_ext_v1` in both `reader_features` and `writer_features` of its Cellar Table Metadata; unsupported third-party readers reject the table per the L1 matrix rather than misinterpreting bytes |
| **Pure-Standard Write Mode** | Enabled via **`vortex_interop_strict_standard = true`** (table or writer option) | `Chooser` excludes all `brew.*` extension candidates and optimizes strictly within the official Vortex standard codec subset | Emits 100% extension-free standard `.vortex` files (table requires only `vortex_core_v1`) for seamless zero-extension third-party consumption (DuckDB / DataFusion / official Vortex tools) |

### 2.4 Codec Chooser (`Chooser`) and `tally` Telemetry Gate

Measurements on 1M ClickBench `hits` rows in legacy `brewdb main` showed that exhaustively encoding every candidate per Row Group spent **62.9%** of encoder CPU time on four rarely-kept codecs (`String::FRONT`, `String::FSST`, `Int::DELTA`, `String::PLAIN`). `brew-vortex` strictly separates codec execution from search policy (`Chooser`):

1. **Default Contiguous-Window Sampled `Chooser` (`ChooserMode::Sampled`):**
   - Extracts an **`8,192`-row contiguous window sample** across the `122,880`-row Row Group (either one central contiguous window or 2–4 evenly spaced contiguous sub-windows totaling `8,192` rows—**never scattered random row sampling**, preserving adjacency so `Rle`, `Delta`, `Strided`, and `Front` are evaluated faithfully);
   - Runs the bounded cascade search (`MAX_DEPTH = 3` for integers, `MAX_DEPTH = 2` for strings) on the sample to settle the winning codec tree (`ChosenShape`), then **replays** that exact shape once over the full `122,880`-row Row Group;
   - **Trailing-segment stability slack `CODED_SLACK = 64` bytes:** Allows a structured candidate to remain within `64` bytes of `Plain` so short trailing segments do not churn back to `Plain` due to tiny dictionary/table header overhead;
   - **`Exhaustive` baseline mode (`ChooserMode::Exhaustive`):** Retained for offline compression-ratio benchmarking and regression testing to verify that `Sampled` stays within `< 2%` of theoretical optimum.
2. **Built-in `tally` Encode-Time / Keep-Rate Telemetry Gate:**
   - Maintains lightweight process-wide atomic counters per top-level codec slot (`offers: AtomicU64`, `kept: AtomicU64`, `nanos: AtomicU64`) costing only 2 clock reads and 3 `Relaxed` atomic adds per Row Group candidate;
   - Exported to `system` observability views and write diagnostics; enforces the engineering gate that **no codec on the `Sampled` write path may consume `> 5%` of total encode time while being kept in `< 1%` of offers**, preventing expensive low-yield codecs from throttling ingestion throughput.

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChooserMode {
    /// Default production mode: pick codec tree on an 8,192-row contiguous sample and replay.
    Sampled { sample_rows: usize },
    /// Offline benchmark and test mode: evaluate every bounded cascade candidate exhaustively.
    Exhaustive,
}

#[derive(Debug, Clone, Copy)]
pub struct CodecTallyEntry {
    pub family: CodecFamily, // Integer | String | MultiColumn | Float
    pub codec_name: &'static str,
    pub offers: u64,
    pub kept: u64,
    pub encode_nanos: u64,
}
```

### 2.5 Scan-Boundary Mapping to `brew-vector` and Two-Level Late Materialization

Respecting the encoding ownership boundary in Section 4.2 of [vector-engine.md](vector-engine.md) (11 controlled `Form` variants, never leaking arbitrary physical codec trees into all SQL operators), the `brew-vortex` Reader maps `.vortex` physical encodings deterministically at the scan boundary:

| `.vortex` Physical Encoding | Mapping Condition | Target `brew-vector::Form` | Buffer Ownership and Zero-Copy Rules |
| --- | --- | --- | --- |
| `Constant` | Always | `Form::Constant` | Zero array allocation, O(1) construction |
| `Rle` / `RunEnd` | Average run length `>= 3` with directly mappable child values | `Form::Rle` (avg run `< 3` decodes to `Flat` to avoid negative optimization) | `run_ends` and `values` borrow `Pinned` or `Owned` |
| `Strided` | Contiguous single-step arithmetic progression | `Form::Sequence` (non-unit steps unpack to `BitPacked` or `Flat`) | Zero array allocation, O(1) interval representation |
| `BitPacked` (FastLanes FOR+BitPack) | `bit_width < 64` and downstream benefits from packed execution (filter/agg/Tier-1 `Fused`) | `Form::BitPacked` (`bit_width == 64` emits `Form::Flat` directly) | Cellar-managed blocks borrow `Buffer::Pinned(RawBufferPin)` zero-copy |
| `Dict` / `SHARED_DICT` | Cardinality within dictionary threshold | `Form::Dictionary` (`is_stable = true` for shared/stable dictionaries) | Dictionary values shared across Parts via `Arc<Vector>`; codes zero-copy or unpacked |
| `brew.global_dict` | Cellar resolves the dictionary reference in the snapshot (§3.4) | `Form::Dictionary` shares the resolved values vector | Keep global codes and check dictionary identity and comparison semantics across batches. If the full values vector exceeds the budget, decode only blocks needed by selected rows |
| `Fsst` / `SHARED_TABLE` | Downstream equality/`LIKE` predicate or deferred decompression | `Form::Fsst` (exposes symbol table + compressed stream for equality and `Sequence` automaton `LIKE`) | Symbol table shared via `Arc<FsstSymbolTable>`, code bytes zero-copy `Pinned` |
| `Plain` / `VarBinView` | Always | `Form::StringView` (16B `StringView` + single arena) | Cellar-managed arena borrows `Buffer::Pinned(RawBufferPin)` zero-copy; external raw files use `Owned` |
| `Struct` / `List` | Always | `Form::Struct` / `Form::List` | Child columns map recursively per this table; unprojected fields perform zero I/O |
| Deep cascades or specialized codecs (`Delta(Rle)`, `Front(Fsst)`, `Lz`, `ALP`, complex `Sparse`, `LZ4`/`Zstd`) | Scan boundary determines pass-through is unprofitable | Vectorized decode at scan boundary to `Form::Flat` or `Form::StringView` | Decodes into `MemoryManager`-accounted `Owned` buffers, preventing upper slow-path regressions |

**Two-level late materialization and zero-hit Part skipping:**
1. **File and Part metadata pruning:** `TableStorage::prune` and `VortexReader` apply static predicates, Hash Join **Runtime Filters**, and dynamic TopN bounds against Manifest file stats and `.vortex` exact Part Min/Max to discard non-matching files and Parts outright;
2. **Predicate-column-first `Selection` construction:** For surviving Parts, read only predicate and Runtime Filter columns first, evaluate 64-row word masks directly over compressed forms (`BitPacked`/`Rle`/`Dict`/`Fsst`), and intersect with the file's RoaringBitmap DV to obtain the batch `Selection`;
3. **Zero-hit skip and lazy projected column fetch:** When `sel.kept() == 0`, **skip all remaining projected column reads and decodes for that Part completely**; when `sel.kept() > 0`, lazily fetch projected columns (using sparse per-row decompression for `Fsst`/`StringView` when selectivity is low) while honoring `BufferManager`'s per-query pin cap `max_query_pin_bytes`.

## 3. Cellar Table Metadata (Versioned JSON) and AMT Data Manifest (Compact Binary)

Versioned Table Metadata JSON references the compact binary AMT, index and dictionary manifests. Unchanged branches can be shared across versions.

### 3.1 Root Table Metadata (Versioned JSON) Schema

Table changes and maintenance write a new root to `tables/<table_id>/metadata/meta.<file_id>.json`. The catalog atomically registers a `TableMetaRef` binding table identity and version to that root. Data versions in files are table-local and independent of backend MVCC timestamps. Physical maintenance may publish a new root but must preserve the logical version of unchanged rows.

```rust
use brew_common::{ColumnId, TableVersion, FileId, FileSeq, TableId};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CellarTableMetadata {
    pub format_version: u32,                     // Cellar Format V1 = 1
    pub table_id: TableId,                       // Globally stable UUIDv7
    pub reader_features: Vec<String>,            // Required capabilities for correct reading
    pub writer_features: Vec<String>,            // Required capabilities for safe writing & maintenance
    pub optional_features: Vec<String>,          // Optional accelerants with safe fallback paths
    pub table_version: TableVersion,           // Table version that produced this file
    pub current_schema_id: u32,
    pub schemas: Vec<SchemaSpec>,                // Historical schemas with stable ColumnId(u32)
    pub current_partition_spec_id: u32,
    pub partition_specs: Vec<PartitionSpec>,     // Historical partition specifications
    pub current_sort_order_id: u32,
    pub sort_orders: Vec<SortOrderSpec>,         // Historical per-file sort order specs
    pub ttl_spec: Option<TtlSpec>,               // Explicit time ColumnId + retention_ms
    pub index_definitions: Vec<IndexDefinition>, // Primary key & optional secondary index specs
    pub next_column_id: u32,                     // Strictly monotonic ColumnId allocator
    pub next_file_seq: FileSeq,                  // Strictly monotonic per-table FileSeq allocator
    pub data_manifest_root: Option<FileId>,      // Root FileId of the AMT Data Manifest tree
    pub index_section_root: Option<FileId>,      // Root FileId of the Index Section manifest
    pub dictionary_section_root: Option<FileId>, // Dictionary Section manifest, absent on older tables
    pub table_stats_summary: TableStatsSummary,  // Live rows, file count, byte size, HLL summary ref
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnSpec {
    pub column_id: ColumnId,                     // Stable per-table ID (preserved on rename/reorder; fresh on drop+recreate)
    pub name: String,
    pub logical_type: LogicalType,
    pub nullable: bool,
    /// Immutable constant frozen at ADD COLUMN to backfill older files lacking this ColumnId;
    /// NEVER altered by subsequent ALTER COLUMN SET DEFAULT.
    pub initial_default: Option<ScalarValue>,
    /// Default value for future writes omitting this column (mutable via ALTER COLUMN SET DEFAULT).
    pub write_default: Option<ScalarValue>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TtlSpec {
    pub timestamp_column_id: ColumnId,           // Must reference a non-null timestamp column; zero hidden columns
    pub retention_ms: u64,
}
```

Illustrative versioned JSON root metadata document:

```json
{
  "format_version": 1,
  "table_id": "0194b7c0-7a10-7c21-9b34-1f0a2b3c4d5e",
  "reader_features": ["vortex_core_v1", "vortex_brew_ext_v1", "delete_vector_roaring_v1"],
  "writer_features": ["vortex_core_v1", "vortex_brew_ext_v1", "delete_vector_roaring_v1", "primary_key_lsm_v1", "explicit_ttl_v1"],
  "optional_features": ["optional_ngram_index_v1"],
  "table_version": 4821,
  "current_schema_id": 3,
  "schemas": [ "...historical SchemaSpecs keyed by ColumnId..." ],
  "current_partition_spec_id": 2,
  "partition_specs": [ "...historical PartitionSpecs..." ],
  "current_sort_order_id": 1,
  "sort_orders": [ "...historical SortOrderSpecs..." ],
  "ttl_spec": { "timestamp_column_id": 2, "retention_ms": 2592000000 },
  "index_definitions": [ "...PK and optional 3-gram index definitions..." ],
  "next_column_id": 18,
  "next_file_seq": 9412,
  "data_manifest_root": "0194b7c0-7f99-7e12-8a11-0099aabbccdd",
  "index_section_root": "0194b7c0-7f9a-7e13-8a12-112233445566",
  "dictionary_section_root": null,
  "table_stats_summary": { "live_rows": 148209112, "data_files": 1240, "total_bytes": 19482716420 }
}
```

### 3.2 Format Version and Reader/Writer Feature Flags Four-State Compatibility Matrix

Cellar Format V1 decouples format capability evolution from routine commits via explicit Feature Flags (ordinary DML never bumps `format_version` or feature sets). Core V1 Feature Flags:

| Feature Flag | Category | Semantics | Behavior When Unknown / Unsupported |
| --- | --- | --- | --- |
| `vortex_core_v1` | Required Read + Write | Official Vortex standard codec and layout read/write support | Missing capability cannot decode base data files; reject read & write |
| `vortex_brew_ext_v1` | Required Read + Write (per-table opt-in) | `brew-vortex` extension codecs (`Strided`/`Front`/`Lz`/`SHARED_DICT`/`SHARED_TABLE`); omitted by strict-standard tables | Unsupported readers cannot decode extension columns; reject read & write |
| `global_dictionary_v1` | Required read + write on explicit table opt-in | Allows `brew.global_dict` pages to reference a table-column dictionary. Also requires `vortex_brew_ext_v1` | Reject reads and writes without support. Strict standard output excludes this encoding |
| `delete_vector_roaring_v1` | Required Read + Write | RoaringBitmap inline and shared-pack Delete Vector visibility semantics | Missing capability cannot guarantee row visibility; reject read & write |
| `primary_key_lsm_v1` | Required Write (read-only scan needs only data + DV) | 4 KiB-aligned PK LSM-SST maintenance, uniqueness enforcement, and atomic locator updates | Missing capability allows read-only scans (if all read features hold); blocks writes and maintenance |
| `explicit_ttl_v1` | Required Write | Explicit time-column TTL evaluation and batched atomic expiration | Missing capability allows read-only scans; blocks writes and maintenance |
| `optional_ngram_index_v1` | Optional Accelerant (with fallback) | Per-row 64-bit `3-gram` skip-signature index segments inside `Index Section` | **Safely ignored** when unsupported; transparently falls back to general `.vortex` scan and `Sequence`/string filtering |

Strict enforcement of the **L1 Four-State Compatibility Matrix** from Section 6 of [architecture.md](../arch/architecture.md):

| Compatibility State | Detection Condition | Mandatory Action | Protected Invariant |
| --- | --- | --- | --- |
| **State 1: Reject Read & Write** | `format_version` exceeds supported version, or any required `reader_features` flag is missing | Immediately return `ErrorKind::Unsupported` for all reads, writes, and maintenance | Never exposes silent visibility corruption or misdecoded data |
| **State 2: Read-Only Mode** | `format_version` and all `reader_features` are supported, but one or more `writer_features` are missing | Allow ordinary `SELECT` scans and lookups; reject all DML, DDL, Compaction, and TTL writes | Prevents older writers from violating newer constraints, indexes, or cleanup invariants |
| **State 3: Ignore Accelerant & Fallback** | All required read/write features hold; only an `optional_features` accelerant with a defined fallback is unknown | Ignore the unknown accelerant section on read and execute the general `.vortex` + DV scan path; record coverage gap or skip incremental update on write | Smooth cross-version query compatibility with 100% equivalent results |
| **State 4: Explicit Per-Table Atomic Upgrade** | Administrator explicitly upgrades table format/features (software upgrade never auto-mutates tables) | Re-verify data/index compatibility before commit and publish atomically with a `CellarCatalog` table version guard so concurrent older writers cannot overwrite new requirements; protected old `ReadView`s keep reading the prior version | **Implicit downgrade is strictly forbidden**; failed upgrade leaves zero side effects |

### 3.3 AMT Data Manifest (Compact Binary Frames + CRC32C)

To prune 100,000+ `.vortex` files in microseconds without JSON parsing overhead or full-manifest commit write amplification, the Data Manifest uses an Iceberg v4-inspired **Adaptive Metadata Tree (AMT)** compact binary format (`.amt`, 4 KiB-friendly nodes cached in `BufferManager`):

- **High-fanout immutable path copying (persistent tree):** Branch nodes use a fanout of **`64–256`** children (2–3 levels cover over a million data files). Each commit writes only modified Leaf nodes plus the 1–2 Branch nodes along the root path, reusing 99%+ untouched subtrees zero-copy by immutable `FileId`;
- **Co-located pruning summaries:** Every Branch slot embeds aggregated child partition bounds and key-column Min/Max summaries (`ChildPruningSummary`), pruning entire subtrees in memory/cache in microseconds without reading pruned Leaf nodes from disk;
- **Per-node Fail-Closed checksums:** Every `.amt` node starts with magic `"CAMT"` and version and ends with a full-node `crc32c`; any bit flip immediately fails closed with `ErrorKind::Corruption`.

```text
+------------------------------------------------------------------------------+
| AMT Data Manifest Persistent Tree & Compact Binary Node (manifest/<id>.amt)  |
+------------------------------------------------------------------------------+
|  Commit V1 Root (Branch A)                 Commit V2 Root (Branch A')        |
|    ├── Child 0 -> Leaf L0 (reused)    <───────┼── Child 0 -> Leaf L0 (reused)|
|    ├── Child 1 -> Leaf L1 (reused)    <───────┼── Child 1 -> Leaf L1 (reused)|
|    └── Child 2 -> Leaf L2                     └── Child 2 -> Leaf L2' (new)  |
|                                                                              |
| Binary Node Frame:                                                           |
| +------------+---------+------------+------------+-------------------+------+|
| | magic "CAMT"| ver(2B) | kind(1B)   | count(2B)  | entries (compact  |crc32c||
| | (4B)       | +flags  | Branch/Leaf| (64..256)  | fixed + var tail) | (4B) ||
| +------------+---------+------------+------------+-------------------+------+|
+------------------------------------------------------------------------------+
```

Each AMT Leaf `DataFileEntry` stores the following exact fields:

```rust
use brew_common::{TableVersion, FileId, FileSeq};

#[derive(Debug, Clone)]
pub struct DataFileEntry {
    pub file_seq: FileSeq,                  // Compact per-table commit-time u64 anchor (PK/DV hot paths)
    pub file_id: FileId,                    // Globally unique UUIDv7 filename (data/<file_id>.vortex)
    pub schema_id: u32,                     // Schema version active when this file was written
    pub partition_spec_id: u32,             // PartitionSpec version active when this file was written
    pub partition_values: Vec<ScalarValue>, // Canonical partition values for partition_spec_id
    pub sort_order_id: u32,                 // 0 = unsorted; >0 = file strictly satisfies this SortOrder
    pub row_count: u64,                     // Total physical rows in file (before DV masking)
    pub live_row_count: u64,                // Logical live rows after subtracting cumulative DV
    pub byte_size: u64,                     // Exact byte length of the .vortex file
    pub origin_table_version: TableVersion, // First table version that published this file
    pub file_stats: FileStatsSummary,       // Per-column exact Min/Max, null counts, in-file HLL ref
    pub dv_ref: DvRef,                      // None / Inline Roaring (<= 4 KiB) / SharedPack offset ref
}
```

### 3.4 Table-column Global Dictionary

Follow the Cask semantics in BrewDB `main` (`63db6a1a`, `crates/brew-storage-cask/src/{prepare,writer,reader}.rs`). One `VARCHAR` or `BLOB` column of one table can reuse stable integer codes across files. `SHARED_DICT` shares values across columns within a Row Group. The scopes are independent. Each column page selects one encoding.

**Construction and demotion.** Foreground writes and Vat Flush may emit locally encoded files without waiting for table-wide code assignment. Data Compaction, including manual Rewrite, builds local dictionaries in parallel by Row Group and merges distinct values per column into the global dictionary. Check exact bytes after a hash hit, reuse existing codes, append new `u32` codes and represent NULL through validity. Build one local-to-global mapping per group and use it to rewrite the output code stream in batches.

- Start with the `main` heuristics. For groups of at least 4,096 rows, skip global encoding on the first group if distinct values exceed 90% of rows. For later groups apply the same test to newly added values and stop extending the dictionary if it fails. Start with a combined table dictionary build cap of 512 MiB, subject to the Runtime budget. Under pressure demote the column with the fastest recent growth first. Calibrate these parameters in benchmarks and keep them out of the format.
- After demotion or code exhaustion, later pages use local dictionaries or plain encoding. Published pages keep their dictionary references. Determine coverage from each page's encoding and reference. Dictionary size cannot establish `COUNT(DISTINCT)` over visible rows, and a dictionary miss cannot exclude uncovered rows.

**Snapshots and physical references.** `dictionary_section_root` points to an immutable `.amt` manifest. It identifies a generation by `ColumnId` and the `FileId` of the first dictionary object, recording cumulative value counts, code ranges and the corresponding `.dict` objects for each version. Each object stores blocked value bytes, an offset index and block checksums. Page headers carry the generation, required version and column identifier. The payload contains only codes and validity. Cellar resolves references in the table snapshot and supplies the values needed by `brew-vortex`. Standalone reads of these pages require the table version entry and its dictionary files. Export to a standalone file re-encodes these columns with all required values in the file. Report missing references, out-of-range codes and checksum failures as errors.

A generation is append-only and preserves existing code meanings. Renumbering requires a new generation. A maintenance transaction validates the base dictionary version and input files, then atomically publishes the dictionary manifest, data files and dependent DV and index changes. If a concurrent extension changes the base, discard the stale mapping and rebuild it. Retain old objects under §7.4 while protected snapshots or reachable files still need them.

**Unified reads.** Exclude superseded rows according to the Vat and Cellar read view. Before grouping or joining on codes, check mappings as described in [Vector Engine §4.2](vector-engine.md). Reconcile mixed Vat values, local codes and other generations into one mapping or decode the affected values.

## 4. Delete Vector (RoaringBitmap) Physical Format and Shared Object Repacking

### 4.1 RoaringBitmap Encoding and Two-Tier Storage Layout

Cellar encodes per-file deleted row sets with standard **RoaringBitmap** over 32-bit in-file row ordinals `RowIdx`: the upper 16 bits address 65,536-row chunks, while the lower 16 bits adaptively choose among **Array Containers** (sparse deletes, `<= 4096` sorted `u16`s), **Bitmap Containers** (dense random deletes, fixed `8 KiB`), and **Run Containers** (contiguous deleted ranges such as TTL or range deletes stored as `(start, len)` runs).

To eliminate both small-DV file proliferation and Manifest bloat, Delete Vectors use a **two-tier storage layout**:

1. **Inline DV (`DvRef::Inline`):** Whenever a file's cumulative serialized RoaringBitmap is **`<= dv_inline_max_bytes` (default `4096` B / `4 KiB`)**, it is stored directly inside the AMT Manifest Leaf `DataFileEntry::dv_ref`, requiring **zero extra file reads** during scans or lookups.
2. **Shared Immutable DV Pack (`DvRef::SharedPack`, stored at `dv/<file_id>.dv`):** When a transaction or compaction updates large DVs (`> 4 KiB`) or modifies DVs across multiple target `.vortex` files, all updated DV blocks are packed contiguously into **one 4 KiB-aligned immutable shared pack file `dv/<file_id>.dv`**, cached by `BufferManager` (S3-FIFO) on reads.

```text
+------------------------------------------------------------------------------+
| Shared Immutable DV Pack Layout (tables/<table_id>/dv/<file_id>.dv, 4 KiB)   |
+------------------------------------------------------------------------------+
| Header (64B, offset 0):                                                      |
|   magic "CDVP"(4B) | fmt_ver(2B) | flags(2B) | entry_count(4B) |             |
|   dir_offset(8B)   | dir_len(4B) | reserved(36B) | header_crc32c(4B)         |
+------------------------------------------------------------------------------+
| Contiguous DV Payload Blocks (4 KiB-aligned or packed, per-block CRC32C):    |
|   [DV Block 0: RoaringBitmap bytes + block_crc32c(4B)]                       |
|   [DV Block 1: RoaringBitmap bytes + block_crc32c(4B)]                       |
|   ...                                                                        |
+------------------------------------------------------------------------------+
| FileSeq-Sorted Offset Directory Table (strictly sorted by FileSeq for bsearch)|
|   Entry i: { file_seq: u64, block_offset: u64, block_len: u32,               |
|              deleted_rows: u32, block_crc32c: u32, reserved: u32 } (32B)     |
+------------------------------------------------------------------------------+
| Footer (32B, 4 KiB-aligned end): dir_offset(8B), dir_len(4B), dir_crc32c(4B),|
|                                  total_blocks(4B), reserved(8B), magic "CDVP"|
+------------------------------------------------------------------------------+
```

```rust
use brew_common::{FileId, FileSeq};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DvRef {
    /// No deleted rows in this data file (zero DV overhead on scan fast path).
    None,
    /// Inline standard RoaringBitmap when serialized size <= dv_inline_max_bytes (default 4 KiB).
    Inline {
        deleted_rows: u32,
        roaring_bytes: Box<[u8]>,
    },
    /// Reference to one block inside a shared immutable DV pack dv/<file_id>.dv.
    SharedPack {
        pack_file_id: FileId,
        file_seq: FileSeq,
        block_offset: u64,
        block_len: u32,
        deleted_rows: u32,
        block_crc32c: u32,
    },
}
```

### 4.2 Cumulative Semantics and Shared Object Repacking Reclamation

1. **Single-hop cumulative semantics (zero delta-chain merging):** Every committed `DataFileEntry::dv_ref` points directly to the **complete cumulative RoaringBitmap** for that `FileSeq` at that table version. Even with a completely cold `BufferManager`, readers fetch one block to determine exact row visibility without chasing historical delta DV chains.
2. **Reference isolation and deferred deletion:** Because one `dv/<file_id>.dv` shared pack holds DV blocks for multiple `FileSeq`s, subsequent updates to one file may leave other blocks still referenced by the active layout or older snapshots. **As long as even 1 block in an older shared pack is referenced by the active layout or any protected historical snapshot, GC must never delete that pack file.**
3. **Decoupled reclamation via Metadata Compaction:** Once an older shared pack's live-block ratio drops below threshold (e.g., `< 50%`) or pack fragmentation grows, background **Metadata Compaction** copies only the DV blocks still referenced by the current active Manifest into a fresh compact `dv/<new_file_id>.dv` and atomically switches Manifest `DvRef::SharedPack` references (**without rewriting any `.vortex` data files**). Once the last historical snapshot referencing the old pack exits, GC safely unlinks the entire old `dv/<old_file_id>.dv`.

## 5. Primary-Key LSM-SST (4 KiB-Aligned In-House Format) and Optional Secondary Index Boundary

### 5.1 Table-Wide Unique Primary Key Semantics and Cross-Partition Update Atomicity

BrewDB enforces a strict **table-wide primary key uniqueness invariant**:

- **Partition columns are independent of the primary key:** A table may partition by event day or hour while declaring an independent business key (`trace_id`, `order_id`) as its primary key; **uniqueness holds across the entire table, never merely within a single partition**;
- **Atomic cross-partition update flow:** When an update changes a row's partition timestamp column from `2026-12-27` to `2026-12-28` by primary key alone, a single atomic transaction performs three actions: (1) locate `(old_file_seq, old_row_idx)` via PK LSM and mask it in the old file's cumulative DV; (2) write the updated row into a new `.vortex` under the new partition yielding `(new_file_seq, new_row_idx)`; (3) append a PK LSM `Put -> (new_file_seq, new_row_idx)` stamped with the new `TableVersion`. After atomic `CellarCatalog` publication, old snapshots see only the old partition row and new snapshots see only the new partition row—never duplicates or missing keys.

### 5.2 4 KiB-Aligned In-House SSTable Physical Format (`index/pk/<file_id>.sst`)

Rather than embedding RocksDB or external KV engines, `brew-cellar` builds its own **strictly 4 KiB-aligned immutable SSTable** (`tables/<table_id>/index/pk/<file_id>.sst`), engineered specifically for `IoManager` `O_DIRECT` and `BufferManager` S3-FIFO caching:

```text
+------------------------------------------------------------------------------+
| PK LSM-SST Physical Format (tables/<table_id>/index/pk/<file_id>.sst, 4 KiB) |
+------------------------------------------------------------------------------+
| Data Block 0 (4 KiB ~ 16 KiB, strictly 4 KiB aligned)                        |
|   ├── Entries: [shared_len(var) | unshared_len(var) | key_delta | PkValue] * |
|   ├── Restart Array: 1 full-key restart every 16 keys (u32[]) + num_restarts |
|   └── Padding to 4 KiB - 4B + block_crc32c (4B)                              |
+------------------------------------------------------------------------------+
| Data Block 1 ... Data Block M-1 (each block strictly 4 KiB aligned)          |
+------------------------------------------------------------------------------+
| Filter Block (4 KiB aligned): Split-Block Bloom / Ribbon Filter (10 bits/key)|
|   └── Covers all keys in SST; < 1% FP rate; zero Data Block I/O on misses    |
+------------------------------------------------------------------------------+
| Two-Level Sparse Index Block (4 KiB aligned):                                |
|   ├── Level-1 Leaf Index Blocks: [(separator_key, data_block_off, len)]      |
|   └── Level-0 Root Index Block:  [(top_key, leaf_idx_off, len)] + crc32c     |
+------------------------------------------------------------------------------+
| Footer (4 KiB-aligned tail block, fixed encoding):                           |
|   magic "CPKS"(4B) | fmt_ver(2B) | lsm_level(u16) | entry_count(u64) |       |
|   min_key / max_key | filter_off/len | root_index_off/len | footer_crc32c    |
+------------------------------------------------------------------------------+
```

Core physical encoding rules:

1. **Order-Preserving Key Encoding:** Composite primary keys are encoded in column order into raw lexicographically comparable byte slices (sign-bit-flipped big-endian signed integers; IEEE-754 floats mapped to unsigned big-endian order; unambiguous escaped-terminator byte encoding for `VARCHAR`/`BLOB`), enabling pure `memcmp` binary search and merge without deserializing SQL types.
2. **Restart-point prefix compression (every 16 keys):** Adjacent keys store only shared prefix length and delta suffix, inserting a full-key restart (`shared_len = 0`) every `16` keys with a trailing offset array; in-block lookup binary-searches restart points then scans at most 16 entries, combining strong prefix compression with nanosecond lookup.
3. **Compact locator value `PkLocatorValue`:**

```rust
use brew_common::{TableVersion, FileSeq};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PkEntryOp {
    Put = 1,
    Delete = 2,
}

/// Compact primary-key locator value persisted in SST Data Blocks (~17–21B, further varint-compressible).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PkLocatorValue {
    pub op: PkEntryOp,
    pub file_seq: FileSeq,             // Compact per-table 64-bit file seq (mapped to FileId via Manifest)
    pub row_idx: u32,                  // 32-bit in-file physical row ordinal
    pub table_version: TableVersion, // Logical table version of this PK entry
}

#[derive(Debug, Clone)]
pub struct PkSstFooter {
    pub magic: [u8; 4],                // b"CPKS"
    pub format_version: u16,
    pub lsm_level: u16,                // 0 = L0, 1.. = L1+
    pub entry_count: u64,
    pub filter_offset: u64,
    pub filter_len: u32,
    pub root_index_offset: u64,
    pub root_index_len: u32,
    pub min_key: Box<[u8]>,
    pub max_key: Box<[u8]>,
    pub footer_crc32c: u32,
}
```

4. **Split-Block Bloom / Ribbon Filter zero-page-I/O rejection:** Every SST carries a SIMD-friendly **Split-Block Bloom Filter** (8 probes within one 256-bit cache block, or an even tighter **Ribbon Filter** for immutable deep L1+ levels) configured at **`pk_sst_bloom_bits_per_key = 10`** (`< 1%` false positive rate). Missing point lookups and `INSERT` uniqueness checks short-circuit in cached Filter Blocks with **zero Data Block I/O** for 99%+ of non-existent keys.

### 5.3 LSM Levels, Batch Lookup (`batch_lookup`), and Optional Secondary Index Boundary

1. **LSM hierarchy (managed under `Index Section`):**
   - **L0:** Multiple `Sorted Run`s with overlapping key ranges (each PK-changing commit appends a new L0 Sorted Run), probed in reverse commit order (newest to oldest); reaching `pk_l0_compaction_trigger` (default `4`) schedules background **Index Compaction**;
   - **L1+ (Leveled Compaction):** At most one `Sorted Run` per level composed of strictly key-disjoint SSTs; binary search over `min_key`/`max_key` narrows each key to **at most 1 candidate SST per level**.
2. **Batch primary-key lookup (`batch_lookup`) and coalesced column fetch (`batch_fetch`):**
   - Accepts a batch of raw keys (preserving input ordinals, duplicate keys, and misses), deduplicates and sorts them internally;
   - Check private writes first, then L0 and L1+ from newest to oldest in the table snapshot’s Index Section. Select the newest entry with `table_version <= table_snapshot.version`. A `Put` returns `(FileSeq, RowIdx, TableVersion)`. A `Delete` ends the lookup without reviving older values.
   - Sorts and groups all resolved `(FileSeq, RowIdx)` coordinates by **`(FileSeq asc, RowIdx asc)`** for coalesced sequential `VortexReader` column fetches, then reconstructs input ordering and duplicates via an index map. Physical `(FileSeq, RowIdx)` coordinates remain strictly encapsulated inside `brew-cellar`.
3. **Optional secondary / skip index boundary (`Index Section`):**
   - Accelerants such as per-row **64-bit `3-gram` signature** segments for long-text `LIKE '%foo%bar%'` (pre-filtering 95%+ non-matching rows via `row_gram & pattern_needs == pattern_needs` before running `brew-vortex`'s `Sequence` automaton), future vector indexes, or inverted segments reside strictly under `tables/<table_id>/index/sec/<index_id>/<file_id>.idx` with explicit covered `FileSeq` sets recorded in `Index Section`;
   - All such segments are declared under `optional_features` as **optional accelerants with guaranteed fallback paths**, never polluting base `.vortex` files; reads verify visibility and automatically fall back to scanning uncovered new files.

## 6. Schema Evolution, Partitioning, Sort Order, and Explicit Time-Column TTL

### 6.1 Metadata-only Schema Evolution

A single table snapshot may reference `.vortex` files written under multiple historical Schema generations. Cellar maps every file to the read view's target Schema strictly via stable per-table **`ColumnId(u32)`**, making compatible schema evolution **metadata-only with zero physical data rewrite**:

| Schema Evolution Op | Metadata and `ColumnId` Rules | Read Behavior on Older Files | Constraints and Rejection Boundary |
| --- | --- | --- | --- |
| **Add Column (`ADD COLUMN`)** | Allocates fresh `ColumnId` from `next_column_id`; records both immutable **`initial_default`** (frozen constant or `NULL` at `ADD COLUMN`) and mutable **`write_default`** | Older `.vortex` files lacking `ColumnId` emit `Form::Constant(initial_default)` with zero disk read; **explicitly persisted `NULL` values are NEVER treated as missing columns and NEVER replaced by `initial_default`** | Later `ALTER COLUMN SET DEFAULT` updates only `write_default` and **never mutates `initial_default`**, guaranteeing historical row values never drift |
| **Rename / Reorder** | Preserves existing `ColumnId`; updates only column name or display ordinal in `SchemaSpec` | Zero rewrite; old snapshots still query by old names and new snapshots read seamlessly under new names | Name uniqueness within the schema is enforced atomically by `brew-catalog` |
| **Drop & Recreate Same Name** | Removes `ColumnId` from active `SchemaSpec`; recreating a column with the same name **must allocate a brand-new `ColumnId`** | Old files' dropped `ColumnId` becomes invisible; the recreated column backfills its own `initial_default` on old files and **never reads back dropped values** | Rejected before commit if referenced by PK, index, partition, sort order, TTL, or dependent view unless dependencies are explicitly handled |
| **Safe Type Widening** | Preserves `ColumnId`; updates `logical_type` to the widened type | Accepts only widenings mathematically proven **lossless and order-preserving without scanning** (e.g., `INT16 -> INT32 -> INT64`, `FLOAT32 -> FLOAT64`, same-scale `DECIMAL` precision widening), widened on the fly at scan boundary | Any cast requiring full-data validation, changing sort order, breaking PK/index encodings, or risking loss (e.g., `VARCHAR -> INT`, narrowing, changing `DECIMAL` scale) **rejects metadata-only evolution** and requires explicit rewrite migration |

### 6.2 Partition Evolution and Sort Order Evolution

1. **Multi-generation Partition Spec coexistence:**
   - Users declare a `Partition Spec` composed of standard format transforms (`identity(col)`, `year/month/day/hour(ts)`, `bucket(N, col)`, `truncate(W, col)`); Cellar routes and manages partitions automatically without explicit named partition objects;
   - Evolving partitioning (e.g., daily → hourly) increments `current_partition_spec_id` via metadata only and **never triggers an automatic full-table rewrite**;
   - Every `DataFileEntry` carries its own `partition_spec_id` and `partition_values`. During query pruning, Cellar evaluates each file against its own `partition_spec_id`, skipping a file **only when unsatisfiability is strictly proven**.
2. **Multi-generation Sort Order coexistence and strict order utilization:**
   - `Sort Order` enforces **within-file row order** for newly written `.vortex` files (key ranges across files may overlap); evolving `Sort Order` is metadata-only—new writes and Data Compaction adopt the new order while untouched older files retain their original `sort_order_id`;
   - The optimizer and executor **must never assume global order from per-file order alone**; global sort elision or lightweight merge-sort is permitted **only** when `TableStorage::prune` proves that **every surviving candidate file satisfies a compatible `sort_order_id` AND their sort-key `[min, max]` intervals are strictly mutually disjoint**.

### 6.3 Explicit Time-Column TTL (Three-Tier Acceleration and Batched Atomic Maintenance)

TTL operates independently of partitioning under crisp, deterministic concurrency semantics:

1. **Explicit time-column semantics (zero hidden columns):** `TtlSpec` names a non-null user timestamp column `timestamp_column_id` and `retention_ms`. A row expires at a round's cutoff `cutoff_ts` when **`row[ts_col] + retention_ms <= cutoff_ts`**. Updating that timestamp column changes expiration; updating other columns or running Compaction never renews TTL.
2. **Late-arriving writes:** Even if an incoming late record is already past expiration on arrival, it follows normal transaction, PK, and constraint rules, remains visible and holds its PK until cleaned, and is later removed uniformly by background TTL maintenance.
3. **Three-tier cleanup acceleration:**
   - **Tier 1 (Partition Pruning):** Entire partition bounds satisfy `partition_max_ts + retention_ms <= cutoff_ts` → drop all files in the partition from the Manifest;
   - **Tier 2 (Manifest Pruning):** Individual file exact stats satisfy `file_max_ts + retention_ms <= cutoff_ts` → drop the whole file from the Manifest without scanning rows;
   - **Tier 3 (Row-Level DV Masking):** Only straddling files (`file_min_ts + retention_ms <= cutoff_ts < file_max_ts + retention_ms`) read the timestamp and PK columns to emit RoaringBitmap DV masks for expired rows.
4. **Batched atomic maintenance and concurrent-rescue protection:**
   - Each TTL round freezes a single `cutoff_ts` and processes at most **`ttl_batch_max_files` (default `64` files/batch)** per maintenance transaction to bound memory and commit latency;
   - Each batch atomically publishes Manifest file removals, partial-file DVs, and corresponding PK LSM `Delete` tombstones in one `CellarCatalog` commit so point lookups and scans stay 100% consistent;
   - Pre-commit reconciliation inspects concurrent foreground commits: any row concurrently updated back inside the retention window or newly inserted is **strictly preserved**; if safe reconciliation cannot be proven, the batch aborts quietly and retries on a fresh snapshot.

## 7. Three Independent Compactions (Data / Index / Metadata) and Safe GC

Cellar separates physical maintenance into **three independent Compactions** plus **safe physical GC**, all scheduled under [runtime.md](runtime.md)'s `Background` priority quota (default 25% of cores, yielding at Chunk boundaries on foreground arrival):

| Maintenance Task | Execution Engine | Rewrites `.vortex`? | Primary Responsibility | Concurrency & User-Conflict Policy |
| --- | --- | --- | --- | --- |
| **1. Data Compaction** (incl. manual Rewrite) | `brew-pipeline` (Morsel-parallel) | **Yes** | Merge small `.vortex` files, physically purge DV dead rows, merge/re-sort to current `Sort Order`, migrate layout to current Schema/Partition | Never claims `active_intents`; masks concurrently mutated/deleted rows in new outputs via DV — **zero user write conflicts** |
| **2. Index Compaction** | `brew-runtime` bg task | **No** | PK LSM L0 → L1+ Leveled Compaction, safe-watermark `Delete` tombstone purging, independent secondary index segment merging | Atomically replaces `Index Section` references only; never touches data files |
| **3. Metadata Compaction** | `brew-runtime` bg task | **No** | Repack fragmented shared DV packs `dv/<file_id>.dv`, rebalance/compact AMT Data Manifest and Index Section trees | Atomically replaces Manifest and `DvRef` pointers only; never touches data files |
| **4. Safe Physical GC** | Plain `brew-runtime` bg task (**no Pipeline**) | **No** | Physically unlink obsolete files exited from all snapshots, cold baselines, in-flight I/O, and recovery points | Strict logical-before-physical order; never guesses from directory timestamps |

### 7.1 Data Compaction (Reusing `brew-pipeline`, Shared with Manual Rewrite)

1. **Unified pipeline:** Routine small-file compaction, dead-row reclamation (e.g., DV ratio `>= 20%`), and administrator-triggered manual `REWRITE` (migrating older files to evolved Schema, Partition Spec, or Sort Order) all share one `DataCompactionPipeline` built directly on `brew-pipeline` (`VortexScanSource` → Schema adaptation / partition routing / merge-or-resort `Operator` → `VortexFileSink` + PK remap collector), bypassing SQL parsing and planning.
2. **Stable `LogicalRowId` preservation for keyless tables:** On keyless tables, compacted `.vortex` outputs preserve each row's original `LogicalRowId(origin_file_seq, origin_row_idx)` assigned on first insert, keeping identical duplicate rows distinguishable and ensuring physical relocation produces **zero conflicts** with concurrent user `UPDATE`/`DELETE`.
3. **Conditional pre-publish reconciliation (zero user write conflicts):**
   - Compaction runs lock-free against base snapshot `base_ver`;
   - Before publication, validate changes from the base table version through the current head and check in-flight writes.
     - On incompatible DDL (e.g., dropped column or incompatible type migration), quietly discard outputs and reschedule on a fresh snapshot;
     - **Conditional PK locator update:** Update PK LSM locators to `(new_file_seq, new_row_idx)` **only** for rows still matching their original identity, logical version, and physical location `(old_file_seq, old_row_idx)`;
     - **DV masking for concurrent foreground mutations:** For any input row concurrently updated or deleted by foreground users during compaction, **attach a RoaringBitmap DV mask to the newly written output `.vortex` row** so foreground commits win unconditionally;
     - One atomic `CellarCatalog` commit swaps in the new data files, DVs, and PK locator updates while older snapshots continue reading old files undisturbed.

### 7.2 Index Compaction (No `.vortex` Rewrite)

- **PK LSM Leveled Compaction:** Triggered when L0 overlapping Sorted Runs reach `pk_l0_compaction_trigger` (default `4`) or a deep level exceeds its byte budget. Background workers merge target L0 Runs with key-overlapping L1 SSTs into new strictly key-disjoint 4 KiB-aligned SSTs (rebuilding Split-Block Bloom/Ribbon Filters and two-level sparse indexes) and atomically swap `Index Section` references with **zero `.vortex` rewrites**.
- **Safe tombstone purging invariant:** Older versions of a key are retained while required by `active_snapshots`. A `PkEntryOp::Delete` tombstone may be physically dropped **only when both conditions hold simultaneously**:
  1. `tombstone.table_version <= table_safe_version` (no active snapshot can still observe pre-delete state);
  2. The merge target is the bottommost LSM level (or no deeper SST's `[min_key, max_key]` overlaps that key), guaranteeing older `Put` entries can never resurrect.
- **Optional secondary index merging:** Secondary accelerants (`3-gram` segments, future vector/inverted segments) merge independently and swap `Index Section` coverage lists atomically.

### 7.3 Metadata Compaction (No `.vortex` Rewrite)

- **Shared DV pack repacking:** Scans the active Manifest, gathers live DV blocks still referenced from fragmented `dv/<old_file_id>.dv` packs, writes them contiguously sorted by `FileSeq` into a fresh `dv/<new_file_id>.dv`, and atomically swaps AMT Manifest `DvRef` entries—releasing the active layout's references to old packs.
- **AMT Data Manifest and Index Section rebalancing:** Coalesces sparse AMT leaves left by high-frequency commits, bounds tree depth to `2–3` levels across 100k+ files, and refreshes branch pruning summaries to control metadata read amplification.

### 7.4 Safe Physical GC (Plain `brew-runtime` Background Task, No Pipeline)

Physical file reclamation executes as a lightweight `brew-runtime` background task (without constructing a `brew-pipeline`), enforcing a **four-gate safety invariant**:

1. **Logical retirement.** Derive each `table_safe_version` from protected snapshots, cold-table baselines and maintenance. Reclaim an object only when no retained reference reaches it. Never compare a backend read version directly to a table version.
2. **Zero active snapshots or cache pins:** No active `ReadView`, running scan, or `BufferManager` block with `pin_count > 0` references the file;
3. **Exclude in-flight and recovery references.** Require `inflight_io == 0` and check prepared transactions, uncertain commits, FS logs, backend checkpoints and migration pins.
4. **No directory-mtime heuristics:** GC must never infer uncommitted/orphaned files from directory enumeration or file modification timestamps; aborted or crashed uncommitted private files are explicitly queued for deletion only by transaction abort tracking or post-recovery reconciliation against authoritative committed sets.

## 8. Deferred `brew-vat` hot tier and flush state machine

`brew-vat` (fermentation vat) sits in Layer 2 as a per-database real-time hot write tier above `brew-cellar`, eliminating small-file storms and DV fragmentation under high-frequency small transactions and hot-key AI Agent `traces`/`spans` `UPSERT` workloads while keeping `brew-cellar` 100% pure.

### 8.1 Per-Database Isolated Sequential Hot Log (`db/<db_id>/vat/hot.<seg>.log`)

Each native database maintains an independent segmented sequential Hot Log under `<data_dir>/db/<db_id>/vat/` (`hot.00000001.log`, `hot.00000002.log`, ..., path-aligned with Section 6 of [metastore-txn.md](metastore-txn.md)):

- **Durability and rolling:** Appends 4 KiB-aligned frames sequentially via `brew-runtime::IoManager`'s reserved high-priority commit I/O slots with independent Group Commit `fdatasync`; rolls to a fresh segment at frame boundaries upon reaching `vat_hot_log_segment_bytes` (default `64 MiB`) so flushed segments can be unlinked cleanly.
- **Single-frame binary format (CRC32C protected):**

```text
+------------------------------------------------------------------------------+
| Vat Hot Log Frame Binary Layout (db/<db_id>/vat/hot.<seg>.log, Little-Endian)|
+-----------+-----------+----------+-----------+----------+--------------------+
| magic(4B) | fmt_ver   | flags    | frame_len | lsn(8B)  | txn_id (UUIDv7)    |
| "BVHL"    | (u16)     | (u16)    | (u32)     | monotonic| (16B)              |
+-----------+-----------+----------+-----------+----------+--------------------+
| table_id (UUIDv7, 16B) | op_kind(1B) | row_count(4B) | compact columnar      |
|                        | Append(1)   |               | micro-batch payload   |
|                        | PkUpsert(2) |               | (columnar batch / PK+ |
|                        | PkDelete(3) |               |  cols / deleted PKs)  |
+------------------------+-------------+---------------+-----------------------+
| frame_crc32c (4B covering all bytes from magic through end of payload)       |
+------------------------------------------------------------------------------+
```

- **Exact per-commit `(txn_id, vat_lsn_refs)` filtering and `CommitVersion`-ordered recovery anchored solely in `MetaStore`** (ruling out abort resurrection under interleaved concurrent Hot Log writes):
  - Inside `MetaStore`'s `0x01 / db/<db_id>/commit/<ver>` records, every hot-tier transaction persists explicit frame references **`(txn_id, vat_lsn_refs)`** (the exact list/ranges of Hot Log frame LSNs committed by that transaction, never a single scalar max LSN); moreover, **`MetaStore` watermark pruning (`safe_watermark`) strictly pins all `commit/<ver>` records whose Vat data has not yet flushed durably to `brew-cellar`** (`safe_watermark <= vat_flushed_commit_ver`), forbidding premature pruning until Flush completes and advances watermarks;
  - On restart, `MetaStore` first reads `head` (`head_commit_ver`, `vat_flushed_commit_ver`, `vat_flushed_lsn`) and scans all committed `commit/<ver>` with `ver > vat_flushed_commit_ver` to construct the authoritative mapping `CommittedRefs: {(txn_id, lsn) -> CommitVersion}`;
  - `brew-vat` scans Hot Log frames sequentially after `vat_flushed_lsn` and **filters every frame strictly against `CommittedRefs`**: any frame absent from `CommittedRefs` (e.g., aborted Txn A at `LSN 10` interleaved before committed Txn B at `LSN 11`, uncommitted frames, or torn tail frames) is unconditionally skipped/discarded—**never blindly replaying a raw scalar LSN span that would resurrect aborted transactions**; if any frame referenced in `CommittedRefs` is missing or fails CRC32C, recovery immediately fails closed for that database (isolating healthy sibling databases);
  - All validated committed frames are applied into `VatMemTable` **strictly in ascending `MetaStore` `CommitVersion` order** (preserving exact commit serialization even when Hot Log append LSN order differs from commit order), followed by truncating uncommitted dirty tails beyond the max referenced LSN.

### 8.2 In-Memory Visible Projection `VatMemTable`, In-Place Hot-Key Coalescing, and Unified Read View

Each active hot table maintains one writable **`ActiveMemTable`** plus a freeze-ordered queue of read-only **`ImmutableMemTable`**s (corresponding to `FrozenMemTable` in [metastore-txn.md](metastore-txn.md)), all rigorously accounted via `MemoryReservation` under `MemoryManager`:

```rust
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use brew_common::{CommitVersion, TableId, TxnId};
use brew_vector::Chunk;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum VatOpKind {
    Append = 1,
    PkUpsert = 2,
    PkDelete = 3,
}

/// In-memory hot-key version entry supporting MVCC snapshots and Flush-time coalescing.
#[derive(Debug, Clone, Copy)]
pub struct HotRowVersion {
    pub commit_ver: CommitVersion,
    pub op: VatOpKind,
    pub chunk_idx: u32,
    pub row_idx: u32,
}

/// Per-table in-memory hot projection (Active or frozen Immutable).
pub struct VatMemTable {
    pub table_id: TableId,
    pub min_lsn: u64,
    pub max_lsn: u64,
    pub created_at_ms: u64,
    pub approx_bytes: usize,
    /// Columnar micro-batch chunks deliverable directly to brew-exec without transposition.
    pub chunks: Vec<Chunk>,
    /// Per-chunk commit versions for snapshot visibility filtering on keyless tables.
    pub chunk_commit_versions: Vec<CommitVersion>,
    /// Lightweight in-memory PK index: order-preserving encoded PK -> descending CommitVersion chain.
    pub pk_index: Option<BTreeMap<Box<[u8]>, Vec<HotRowVersion>>>,
}

/// Unified read view exposed upward to brew-exec: VatMemTable(<= read_ver) ∪ Cellar TableSnapshot(read_ver).
pub struct VatTableReadView {
    pub read_ver: CommitVersion,
    pub active_snapshot: Arc<VatMemTable>,
    pub immutables: Vec<Arc<VatMemTable>>, // Newest-to-oldest freeze order
    pub cellar_snapshot: Arc<CellarTableSnapshot>,
}
```

Two core performance mechanisms:

1. **In-place hot-key coalescing (eliminating 90%+ cold-tier DV fragmentation):**
   - In AI Agent observability workloads, a single `trace_id`/`span_id` often receives dozens of status, token, and cost `UPSERT`s within seconds. All updates land in `ActiveMemTable::pk_index` version chains in memory (older versions serve only transient active snapshots);
   - During background Flush of a frozen `ImmutableMemTable`, each hot key is collapsed to its **single final effective state** within the freeze window (e.g., 50 consecutive `UPSERT`s emit **1 physical row** into `.vortex` and at most 1 cold-tier DV bit; a key ending in `PkDelete` emits zero `.vortex` rows, only a cold-tier DV mask and PK tombstone), cutting cold write amplification by an order of magnitude.
2. **Unified read view `TableReadView = VatMemTable(<= read_ver) ∪ Cellar TableSnapshot(read_ver)`:**
   - **Hot-first point lookup:** Checks `ActiveMemTable` → `ImmutableMemTable[]` (newest→oldest) for the first version `<= read_ver`; a visible `Put` returns immediately from memory with zero disk I/O, a visible `PkDelete` terminates immediately as a miss, and only misses fall through to Cellar PK LSM;
   - **Merged full/range scan:** Emits visible hot-tier `brew-vector::Chunk`s while attaching a lightweight hot-key/row-id shadow filter onto the Cellar scan pipeline so stale cold `.vortex` copies superseded or deleted in the hot tier are masked cleanly—guaranteeing **100% row-for-row equivalence between point lookups and scans** at every `read_ver`.

### 8.3 Size/Interval Batch Flush State Machine and Bulk Bypass

1. **Bulk direct bypass (zero double-write amplification):**
   Write operators route by net transaction payload against **`vat_small_txn_threshold_bytes` (default `4 MiB`)**:
   - `< 4 MiB` small transactions and hot-key `UPSERT`/`UPDATE`/`DELETE` → `brew-vat` (sequential Hot Log + `VatMemTable`);
   - `>= 4 MiB` bulk loads (`INSERT ... SELECT`, large `COPY`, bulk streaming ingest) → **bypass `brew-vat` directly into `brew-cellar`** parallel `.vortex` + L0 SST writers, eliminating double-write amplification (while preserving hot-over-cold version ordering if overlapping keys exist).
2. **Three Flush triggers and deterministic state machine:**
   `brew-runtime` schedules a background `VatFlushTask` whenever any condition holds:
   - **Size trigger:** Accumulated `ActiveMemTable` bytes reach **`vat_flush_bytes`** (default **`64 MiB`**);
   - **Interval trigger:** Oldest unflushed committed record age exceeds **`vat_flush_interval_ms`** (default **`2000 ms`**);
   - **Memory-pressure trigger:** `MemoryManager` hits `75% SoftLimit` and fires its write-buffer reclamation hook.

```text
+------------------------------------------------------------------------------+
| brew-vat Background Batch Flush State Machine (Zero Loss, Zero Duplication)  |
+------------------------------------------------------------------------------+
|                                                                              |
|  [1. Active Hot Ingestion]                                                   |
|     Trigger: bytes >= vat_flush_bytes (64 MiB)                               |
|           OR age   >= vat_flush_interval_ms (2000 ms)                        |
|           OR MemoryManager 75% SoftLimit reclaim callback                    |
|          |                                                                   |
|          v (atomic swap; foreground switches immediately to fresh Active)    |
|  [2. Freeze -> ImmutableMemTable (pins contiguous target_flush_commit_ver)]    |
|          |                                                                   |
|          v (lock-free background physical output)                            |
|  [3. Coalesce & Write Cellar + Compute Safe Truncation Barrier]              |
|     - Collapse repeated hot-key Upserts/Deletes to 1 final state per key     |
|     - Write high-quality large .vortex + required cold DVs + new L0 SST      |
|     - Compute next_vat_flushed_lsn = min(flushed_max_lsn,                    |
|         min_active_committable_lsn - 1, min_unflushed_committed_lsn - 1)     |
|       (NEVER crosses min LSN of any active committable txn, e.g., A LSN 10)  |
|          |  (crash here: orphan .vortex GC'd; recovery replays unflushed)    |
|          v                                                                   |
|  [4. Atomic MetaStore Commit & Unpin Flushed commit/<ver>]                   |
|     - Single MetaStore::atomic_commit_batch publishes new TableMetaRefs,     |
|       advancing vat_flushed_commit_ver and barrier-clamped vat_flushed_lsn   |
|     - Routine Flush never bumps schema_version; only after this commit may   |
|       MetaStore watermark pruning unpin and prune flushed commit/<ver> rows  |
|          |  (crash after: recovery skips <= vat_flushed_commit_ver; 0 dups)  |
|          v                                                                   |
|  [5. Drain & Truncate]                                                       |
|     - Wait until all snapshots with read_ver < flush_commit_ver exit         |
|     - Free ImmutableMemTable memory back to MemoryManager                    |
|     - Unlink/truncate only hot.<seg>.log segments with max_lsn <= flushed_lsn|
+------------------------------------------------------------------------------+
```

## 9. Configurable Parameters and Module-Level Acceptance / Fault-Injection Checklist

### 9.1 Core Configurable Parameters

The table below lists the 16 core configurable parameters across `brew-vortex`, `brew-cellar`, and `brew-vat` (shared `brew-vat` parameters match Section 8.1 of [metastore-txn.md](metastore-txn.md) 100%):

| # | Parameter Name | Default Value | Scope | Purpose and Engineering Tuning Bounds |
| --- | --- | --- | --- | --- |
| 1 | `vortex_row_group_rows` | `122880` rows (`15 × 8192`) | Table / Runtime | Default `.vortex` Row Group size, aligned to `VECTOR_SIZE = 8192`; balances dictionary/FSST sample richness vs. write memory |
| 2 | `vortex_part_rows` | `8192` rows | Startup / Table | Cross-column aligned `.vortex` Part size (aligned to `VECTOR_SIZE = 8192` and FastLanes 1024-value blocks) |
| 3 | `vortex_codec_chooser` | `sampled` (or `exhaustive`) | Runtime | Codec search policy: default `8,192`-row contiguous-window sampling + replay; `exhaustive` reserved for offline ratio baselines |
| 4 | `vortex_max_int_cascade_depth` | `3` | Table / Runtime | Maximum recursive cascade depth for integer codecs (captures `Dict -> Rle/BitPacked` while ruling out exponential search) |
| 5 | `vortex_max_str_cascade_depth` | `2` | Table / Runtime | Maximum recursive cascade depth for string codecs (captures `Dict(Front(Fsst))`, `Dict(Fsst)`, etc.) |
| 6 | `vortex_interop_strict_standard` | `false` | Table / Runtime | When `true`, disables all `brew.*` extension codecs and emits 100% official Vortex standard encodings for third-party interop |
| 7 | `vortex_kmv_sketch_k` | `4096` | Runtime | Bottom-k persisted hash sketch size (`< 2%` relative error) used for cross-column `SHARED_DICT` Jaccard pre-screening |
| 8 | `dv_inline_max_bytes` | `4096` (`4 KiB`) | Runtime | Maximum serialized RoaringBitmap size inlined into AMT Manifest leaves; larger DVs pack into shared `dv/<file_id>.dv` |
| 9 | `pk_sst_block_bytes` | `4096` (`4 KiB`, range `4–16 KiB`) | Runtime | Target Data Block size for PK LSM-SSTs (strictly 4 KiB aligned for `O_DIRECT` and S3-FIFO) |
| 10 | `pk_sst_bloom_bits_per_key` | `10` bits/key | Runtime | Split-Block Bloom / Ribbon Filter density for PK SSTs (`< 1%` FP rate), achieving zero Data Block I/O on missing keys |
| 11 | `pk_l0_compaction_trigger` | `4` Sorted Runs | Runtime | Number of overlapping L0 Sorted Runs triggering background PK LSM Index Compaction into L1+ |
| 12 | `ttl_batch_max_files` | `64` files | Runtime | Maximum expired/straddling files processed per atomic TTL maintenance batch to bound commit latency and memory |
| 13 | `vat_small_txn_threshold_bytes` | `4194304` (`4 MiB`) | Runtime | Hot/cold write routing boundary: `< 4 MiB` routes through `brew-vat`, `>= 4 MiB` bulk writes bypass directly to `brew-cellar` |
| 14 | `vat_flush_bytes` | `67108864` (`64 MiB`, rec. `32–64 MiB`) | Runtime | Per-database/table `ActiveMemTable` byte threshold triggering freeze and background bulk Flush into `brew-cellar` |
| 15 | `vat_flush_interval_ms` | `2000` ms (rec. `1000–5000` ms) | Runtime | Maximum residency age of the oldest unflushed committed hot record before triggering background Flush |
| 16 | `vat_hot_log_segment_bytes` | `67108864` (`64 MiB`) | Runtime | Per-database sequential `hot.<seg>.log` segment roll size enabling clean whole-segment deletion as `vat_flushed_lsn` advances |

### 9.2 Module-Level Acceptance, Interop, and Fault-Injection Checklist

These scenarios are acceptance criteria for future implementations. Cases 10–12 and other Vat branches are deferred. Verify cross-table FS capabilities separately under Section 1.4.

| # | Acceptance Item | Test Setup and Fault-Injection Method | Pass Criteria |
| --- | --- | --- | --- |
| 1 | **Official Vortex bidirectional interop + `main`-parity 13-codec ratio & scan microbenchmark** | (1) Enable `vortex_interop_strict_standard = true` and cross-read/write with the official Vortex reference implementation (dev-dependency) across all standard encodings, NULLs, and short trailing Parts; (2) Enable extensions and benchmark all 7 integer + 6 string codecs, `ALP`, and `SHARED_TABLE`/`SHARED_DICT` on ClickBench samples and synthetic integer/URL/long-text suites | Bidirectional official standard cross-read/write matches 100% row-by-row and NULL-by-NULL; all 13 `main`-parity codecs match or beat legacy `brewdb main` compression ratios and scan throughput with zero regression |
| 2 | **`Chooser` sampled vs. exhaustive parity and `tally` overhead gate** | Run both `ChooserMode::Sampled` (`8,192`-row contiguous window) and `ChooserMode::Exhaustive` over representative ClickBench multi-column Row Groups, collecting ratios, per-codec `tally` time share, and keep rates; test 16–128 row trailing segments for `CODED_SLACK = 64` | `Sampled` stays within `< 2%` of `Exhaustive` ratio with markedly higher write throughput; no codec in `tally` exceeds `5%` encode time while kept `< 1%` of offers; trailing segments do not churn to `Plain` |
| 3 | **`brew-vector` compressed direct mapping & two-level late fetch equivalence** | Scan `.vortex` files containing `Rle` (run length `>= 3` and `< 3`), `BitPacked`, `Dictionary`, `Fsst` (equality and `Sequence` automaton `LIKE`), `StringView` (`Pinned`), and deep cascades under static predicates, Runtime Filters, and DVs; compare compressed late-fetch output against forced full-column `Flat` scans | 100% row-and-NULL equivalence; zero-hit Parts read strictly `0` bytes of non-predicate projected columns; Cellar-managed blocks zero-copy borrow `Pinned` via `BufferManager` with zero pin leaks on exit |
| 4 | **Format Version & Reader/Writer Feature Flags four-state matrix + concurrent upgrade guard** | Construct 4 table metadata fixtures: (1) unknown `format_version` or missing required read feature; (2) missing required write feature; (3) missing optional `optional_ngram_index_v1`; (4) concurrent stale-metadata writer racing an explicit per-table feature upgrade | (1) Rejects read & write with `Unsupported`; (2) Read-only succeeds while writes/maintenance fail; (3) Ignores accelerant and falls back cleanly with identical results; (4) Stale writer is rejected by CAS guard without overwriting new requirements; old snapshots continue reading prior version |
| 5 | **AMT Data Manifest 100,000-file microsecond pruning & CRC32C corruption rejection** | Populate a table's AMT Manifest with `100,000` partitioned `DataFileEntry` records, time selective partition and Min/Max range pruning; then flip 1 random bit in Branch and Leaf `.amt` nodes and reopen | 100k-file pruning completes in microseconds/sub-millisecond with zero disk reads for pruned leaves; any 1-bit corruption deterministically fails closed with `ErrorKind::Corruption` |
| 6 | **Inline / shared RoaringBitmap DV and Metadata Compaction repacking reclamation** | Exercise both `<= 4 KiB` inline DVs (asserting zero external DV reads) and multi-file `> 4 KiB` DVs packed into one `dv/<file_id>.dv`; hold historical snapshot `S1`, update 80% of files' DVs, run Metadata Compaction + GC, then release `S1` and rerun GC | Small DVs stay inline; Metadata Compaction repacks live blocks with zero `.vortex` rewrites; while `S1` is open, the old shared pack is preserved and `S1` reads exact results; after `S1` exits, GC unlinks the old shared pack cleanly |
| 7 | **PK LSM 4 KiB `O_DIRECT` + Bloom Filter zero-page-I/O + cross-partition PK update** | Load `1,000,000` primary-keyed rows across daily partitions with multiple Flushes and L0→L1 compactions: (1) issue `10,000` missing-key point lookups and count Data Block reads; (2) attempt duplicate PK insert into a different day partition; (3) update event timestamp across days by PK only and compare point lookup vs. scan on old and new snapshots | All SST blocks align strictly to 4 KiB for `O_DIRECT`; missing-key lookups incur near-zero Data Block reads (`< 1%` Bloom FP); cross-day duplicate raises `ConstraintViolation`; cross-partition move shows exactly 1 row per snapshot with lookup-scan parity |
| 8 | **Schema/Partition/Sort evolution and TTL concurrent-rescue / late-write verification** | (1) `ADD COLUMN` with `initial_default = 1` then `ALTER DEFAULT = 2`, mixing old rows, new rows, and explicit `NULL`s, plus drop-and-recreate and safe/unsafe type casts; (2) evolve daily→hourly partitioning and change Sort Order; (3) during batched TTL, concurrently rescue expiring rows back into retention and insert late already-expired rows | Old rows read `1`, new rows read `2`, explicit `NULL` remains `NULL`, recreated column gets a fresh `ColumnId` and never reads dropped values; mixed partition/sort pruning and global sorts match full scans; TTL preserves concurrently rescued and unselected late rows with lookup-scan parity |
| 9 | **Three independent Compactions with zero foreground user write conflicts** | (1) Insert 2 identical rows into a keyless table and concurrently update/delete 1 during Data Compaction; (2) concurrently mutate/delete PK rows during Data Compaction; (3) run Index Compaction and Metadata Compaction independently while monitoring `.vortex` bytes written | 100% of foreground user transactions commit with zero write conflicts; keyless table retains exactly 1 row; PK compaction masks concurrently mutated rows via DV and remaps untouched rows accurately; Index and Metadata Compactions write strictly `0` bytes of `.vortex` files |
| 10 | **`brew-vat` 50-Upsert hot-key coalescing into 1 Flush row & mid-Flush/truncation crash recovery** | (1) Commit 50 consecutive `< 4 MiB` `UPSERT`s to one hot PK and trigger Flush, inspecting emitted `.vortex` physical row count and cold DV; (2) inject crashes at 3 points—after `.vortex` write before `MetaStore` advances `vat_flushed_commit_ver`/`vat_flushed_lsn`, after `MetaStore` advances before old `hot.<seg>.log` unlink, and with uncommitted dirty tail frames—then restart | 50 hot-key Upserts coalesce into **1 physical `.vortex` row** on Flush (zero small-file storm); all 3 crash points recover with 100% zero data loss and zero duplication, dirty tails are skipped and truncated, and unified `Vat ∪ Cellar` reads match cold-tier reads identically |
| 11 | **`brew-vat` interleaved abort + commit crash filtering & `CommitVersion`-ordered replay** | (1) Txn A appends Hot Log `LSN 10` then aborts. Txn B appends Hot Log `LSN 11`, commits in `MetaStore`, and immediately crashes before restart. (2) Transaction C writes key `kc` at `LSN 20`, then transaction D writes a different key `kd` at `LSN 21`. Commit D before C. Crash and restart before either transaction is flushed to Cellar | (1) Restart recovers **ONLY B and NEVER resurrects aborted A (LSN 10)**. (2) Trace replay and verify that D is applied before C, each exactly once. Check the recovered values of `kd` and `kc` against the original writes and their respective `CommitVersion` values against the pre-crash commit records |
| 12 | **In-flight active transaction `vat_flushed_lsn` barrier & `MetaStore` commit-record pinning** | Txn A writes Hot Log `LSN 10` and remains active/committable; Txn B writes `LSN 11`, commits, and triggers background `Vat` Flush plus `MetaStore` watermark cleanup; verify watermarks and pinned commit records, then commit Txn A and immediately inject a crash before restart | After Flush and watermark cleanup, `vat_flushed_lsn` stays strictly `< 10` (segment holding LSN 10 is never truncated early) and all recovery-required unflushed `MetaStore` `commit/<ver>` records remain pinned without premature pruning; after A commits and crashes, restart recovers both A and B cleanly in exact `CommitVersion` order with zero loss and zero duplication |
| 13 | **Global dictionary and mixed coverage** | Mix repeated values across files, equal codes for different values, different codes for equal values, NULL, demotion, Vat corrections and DV deletions. Interleave two extensions, retain an old snapshot and inject a missing dictionary block | Filters, groups, DISTINCT and equality joins match full decoding. Concurrent extensions cannot reuse conflicting codes. Old snapshots remain readable and missing required blocks raise an error. Compare build memory, total file size and query time |
| 14 | Standalone read and dependencies | Scan local files with a protected reference offline without MetaStore or SQL | Correct schema, DV and PK visibility. No MetaStore dependency in the graph |
| 15 | Concurrent FS publication | Write separate tables, then race two writers against the same head | Both separate tables succeed. At most one replacement per expected head. The loser cannot overwrite committed changes |
| 16 | Managed cross-table SI | Read A, commit A, B and catalog changes together, then first read B in the old transaction. Crash before and after durability | Entirely old or entirely new views. No partial recovery. Unrelated tables never fail a database-wide guard |
| 17 | FS two-phase recovery and capabilities | Interrupt after prepare, decision and partial resolution. Repeat recovery | One decision, pending objects protected, same outcome after recovery. Refuse full SI until verified |
| 18 | Exclusive publication | Disconnect during migration, retry an old writer or repeat a REST transaction | No dual or duplicate publication. Uncertain outcomes can be checked and protected versions remain readable |
