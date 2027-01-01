# Cellar Object-Native Table Format, State Machine, Vortex, Mem-tier, and 3-Part GC Detailed Design

[中文](../../zh/design/cellar.md) · English

> **Target architecture.** Cellar defines one [Catalog contract](ledger-txn.md). Standalone tables use the built-in `ObjectNativeCatalog`. For managed tables, `BrewCatalog` delegates all table metadata to `brew-ledger`. Head Log, lease, metadata object paths and object-store 2PC procedures below apply only to standalone tables.

This document extends [Product Positioning and Design Goals (L0)](../arch/goal.md) and [System Architecture (L1)](../arch/architecture.md). See [Workspace](workspace.md) for crate boundaries, [Ledger & Transactions](ledger-txn.md) for Head Log, Store Contract (C1–C9), lease fencing, uncertain writes, cross-table 2PC, and protocol invariants (I1–I16), and [Runtime](runtime.md) and [Vector Engine](vector-engine.md) for I/O and vector contracts.

## 1. Cellar module boundaries, unified storage path, and final-key writes

### 1.1 Crate responsibilities and catalog boundary

| Crate | Layer | Direct internal dependencies | Core responsibilities | Strictly forbidden |
| --- | --- | --- | --- | --- |
| `brew-vortex` | Layer 1 | `brew-common`, `brew-vector`, `brew-runtime` | In-house Vortex columnar codec and Reader/Writer: Row Group / Part physical layout, 13 `main`-parity integer/string encodings (official standard encodings + `brew.*` extension encoding IDs), sampled `Chooser` and `tally`, synchronous footer statistics and HLL/KMV sketches, predicate/Runtime Filter pruning and late materialization, compressed-form mapping to `brew-vector`; implements unified `FileFormat` contract | **Zero heavy third-party format dependencies (`arrow`/`parquet`/`csv` forbidden)**; zero SQL/Catalog/transaction/network dependencies; unaware of Head Logs or table state |
| `brew-cellar` | Layer 2 | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-filesystem`, `brew-txn`, `brew-vortex` | The table engine builds `catalog/` Name Registry and per-table Head Logs in standalone mode, deterministic `apply(state, record)`, content-defined incremental Checkpoint Packs, dual numbering (`commit`/`seq`), native Mem-tier (Seal & Checkpoint), key/position Deletion Vectors, in-house 4 KiB-aligned full-table primary-key LSM-SST (`primary_key_lsm_v1`, `batch_lookup`/`batch_fetch`, L0/L1+ & independent Index Compaction), table/file statistics, explicit time-column TTL, in-place `ReplaceFiles` and horizontal/vertical Data Compaction (reused by manual `REWRITE`), maintenance beside the writer, cross-table 2PC, and 3-part reader-write-nothing GC | Forbidden from depending on `brew-catalog`, Layer 3 SQL crates, `brew-formats` (`parquet`/`csv`), or Layer 4 crates |

### Catalog and table engine

`brew-cellar` owns the table format, Actions, `TableState`, snapshots, reads and writes, primary-key indexes and maintenance. Its `catalog` module defines `CellarCatalog`. The `object_native` submodule implements `ObjectNativeCatalog` with registry, Head Log, leases, checkpoints and cross-table 2PC. These ship inside Cellar without separate log or native catalog crates.

BrewDB injects `BrewCatalog`. Table operations and maintenance consume confirmed views, versions and commit outcomes. GC derives reachability from the selected catalog. Managed operation never scans standalone log directories. See the [Catalog contract](ledger-txn.md) for ownership and failure recovery.

Core storage contracts follow.
1. **Per-table scoped storage handle (`TableStorage`):** Each table binds `{filesystem, prefix, local_root}` and refuses any path outside its prefix. Every read, write, delete, and list of data files, Deletion Vectors, primary-key LSM-SSTs, and blobs goes through `brew-filesystem` across S3/GCS/Azure, durable `file://`, and `mem://`. When targeting object storage, local disk acts strictly as a cache (accelerated by `BufferManager` S3-FIFO and Linux `io_uring + O_DIRECT`), and **no commit ever spans local disk and remote object storage**.
2. **Direct final-key writes (zero `_staging/` or copies):** Every new `.vortex` file writes directly to its unique final key `data/<table_id>/<write_id>_<n>.vortex`, Deletion Vectors to `data/<table_id>/deletions/delete_<uuidv7>.arrow`, primary-key LSM-SSTs to `data/<table_id>/index/pk/<file_id>.sst` (table-relative path `index/pk/<file_id>.sst`), and blobs to `data/<table_id>/blobs/<uuidv7>`. Naming the key in a committed Head record publishes it atomically—zero copies, zero renames. Retries mint fresh `WriteId`/`UUIDv7` keys and never overwrite an existing key.
3. **Committed state is the sole authority for the live set (never infer liveness by listing):** Scans, compaction file selection, sizing, and write manifests read **only committed table state or this process's `UncommittedFiles` record**. Corrupt state or missing objects fail explicitly and never fall back to `LIST` (listing would adopt crashed or fenced uploads). In normal operation, **only the orphan sweep calls `LIST`**.
4. **Flat per-table directory and relative placement:** All generations share the flat directory `<table_id>/` (never a folder per generation); manifests store table-relative paths and table entries store `tables/<slug>-<uuidv7>/data` relative to `location` so copied or relocated storage stays self-contained.

### 1.2 `cellar/v1/` physical layout overview

See [ledger-txn.md](ledger-txn.md) Section 3.1 for the complete directory tree; per-table object relationships follow:

```mermaid
flowchart LR
    HEAD["tables/&lt;slug&gt;-&lt;uuidv7&gt;/head<br/>format · features · commit · window · batches · floor · floor_checkpoint · lease"]
    CKPT["checkpoints/&lt;commit&gt;<br/>Incremental Checkpoint Pack + Attempt Evidence"]
    WAL["wal/&lt;first_commit&gt;<br/>20-digit zero-padded immutable batch"]
    REC["records/&lt;commit&gt;-&lt;attempt&gt;<br/>&gt; 16 KiB spilled payload (BLAKE3)"]
    VX["data/&lt;table_id&gt;/&lt;write_id&gt;_&lt;n&gt;.vortex<br/>Flat immutable Vortex data files"]
    DV["data/&lt;table_id&gt;/deletions/delete_&lt;uuidv7&gt;.arrow<br/>Key/Position Deletion Vectors"]
    BLOB["data/&lt;table_id&gt;/blobs/&lt;uuidv7&gt;<br/>Schema · Stats · NDV HLL · Global Dict"]
    PKSST["data/&lt;table_id&gt;/index/pk/&lt;file_id&gt;.sst<br/>4 KiB-aligned Full-Table PK LSM-SST (primary_key_lsm_v1)"]

    HEAD -->|"1 · GET head"| APPLY["Deterministic apply(state, record)"]
    HEAD -->|"2 · parallel GET"| CKPT
    HEAD -->|"2 · parallel GET"| WAL
    WAL -.->|"spilled ref"| REC
    CKPT -->|"3 · root"| APPLY
    WAL -->|"3 · batches + window"| APPLY
    APPLY -->|"4 · in-memory TableState"| MEM["Queries / Write Guards"]
    MEM -.->|"lazy load"| BLOB
    MEM -.->|"batch_lookup / cache probe"| PKSST
    MEM -.->|"scan / batch_fetch"| VX
    MEM -.->|"parallel cold load"| DV
```

## 2. In-house `brew-vortex`: 13 `main`-parity encodings, cascade chooser, and `brew-vector` mapping

`brew-vortex` is BrewDB's confirmed orthogonal columnar file foundation (Layer 1, zero heavy third-party dependencies), preserving full compatibility with official Vortex standard encodings while achieving 100% parity with (or exceeding) original `brewdb main` compression ratios and scan throughput.

### 2.1 Physical blocking layout and synchronous footer statistics

1. **Two-level column-aligned granularity:**
   - **Row Group:** Default `vortex_row_group_rows = 122,880` rows (exact `15 × 8192`, aligned with `brew-vector`'s `VECTOR_SIZE = 8192`), governing local dictionary training, FSST symbol table training, cross-column shared encodings, and cascade selection.
   - **Part:** Columns within each Row Group align strictly at `vortex_part_rows = 8,192` rows/Part (with shorter final tail parts; ultra-wide columns may sub-split by byte cap).
   - **4 KiB block-friendly alignment:** Column chunks, statistics, and footer align to 4 KiB boundaries where practical to eliminate Linux `O_DIRECT` read amplification.

```text
+------------------------------------------------------------------------------+
| .vortex Physical File Layout (Little-Endian, 4 KiB aligned, CRC32C footer)   |
+------------------------------------------------------------------------------+
| File Header (8B): magic "VTXF" (4B) + format_ver (u16) + flags (u16)         |
+------------------------------------------------------------------------------+
| Row Group 0 (122,880 rows = 15 × 8,192 Parts)                                |
|   ├── Column 0 [Part 0..14]: Validity Bitmap + Encoded Payload (Std / Ext ID)|
|   ├── Column 1 [Part 0..14]: Validity Bitmap + Encoded Payload               |
|   └── Multi-Column Group (optional SHARED_TABLE / SHARED_DICT + code streams)|
+------------------------------------------------------------------------------+
| Row Group 1 ... Row Group K-1                                                |
+------------------------------------------------------------------------------+
| Inline Statistics & Sketches Section (computed synchronously during write)   |
|   ├── File-Level Stats: row_count, null_count, exact min/max, sum, uncomp_sz |
|   ├── Part-Level Stats: per-col per-part [row_count, null_count, min, max]   |
|   └── Sketches: HyperLogLog (12-bit / 4 KiB) NDV + KMV Bottom-k (k=4096)     |
+------------------------------------------------------------------------------+
| Layout Metadata: RG offsets, column encoding trees, extension encoding list  |
+------------------------------------------------------------------------------+
| Postscript (32B): layout_off, layout_len, stats_off, stats_len, crc32c, "VTXF"|
+------------------------------------------------------------------------------+
```

2. **Single-pass synchronous statistics & sketches:** During write, the writer produces exact file- and part-level statistics (`row_count`, `null_count`, exact `min`/`max`, NaN flags, `sum`, uncompressed size) plus 12-bit HLL (4 KiB) and KMV Bottom-k (`k = 4096`, for microsecond Jaccard similarity pre-screening of `SHARED_DICT`). File-level footer stats are immediately stored in Cellar's `DataFile.stats` at commit—**readers never write statistics back**.

### 2.2 13 `main`-parity integer/string encodings and bounded cascading

Any sub-integer array produced by an encoding recursively enters the integer cascade, and dictionary string values recursively enter the string cascade, naturally yielding compositions such as `RLE(DICT(BITPACK))` and `DICT(FRONT(FSST))`:

#### 1. Integer family (7 encodings, max cascade depth `MAX_DEPTH = 3`)

| # | Codec | Wire format and structure | Cascade behavior and target workloads |
| --- | --- | --- | --- |
| 1 | `Constant` | Single `v: i64` + row count `n` (zero payload array) | Terminates cascade; constant columns, partition constants, zero residuals |
| 2 | `BitPacked` | **FastLanes 1024-value** block FOR `base` + fixed `bit_width` (`0..=64`) | Terminates cascade; universal integer cascade foundation tracking slow-drifting bases |
| 3 | `Delta` | Base `first` + ZigZag adjacent differences (cascades into integer family) | `depth + 1`; monotonic/near-monotonic timestamps and ordered IDs |
| 4 | `Rle` | Run `values` + `run_lengths` (each cascades independently into integer family) | `depth + 1`; clustered sort columns, repeated status codes |
| 5 | `Dict` | Distinct `dict` values + compact `codes` (both cascade into integer family) | `depth + 1`; low/medium-cardinality integer enums and ID sets |
| 6 | `Sparse` | `dominant` value + `patch_indices` + `patch_values` | `depth + 1`; 95%+ default/zero sparse metrics or error codes |
| 7 | `Strided` | `base` + fixed `stride` + `steps` (cascades into integer family) | `depth + 1`; millisecond/second-aligned timestamps, stepped pricing |

#### 2. String family (6 encodings, max cascade depth `MAX_DEPTH = 2`) and cross-column sharing

| # | Codec / strategy | Wire format and structure | Cascade behavior, search capability, and workloads |
| --- | --- | --- | --- |
| 1 | `Constant` | Single string + row count `n` | Terminates cascade; uniform string columns |
| 2 | `Plain` | Length integer stream + contiguous bytes (`VarBinView`-aligned, zero-copy 16B `StringView`) | Baseline fallback; high-entropy short random IDs |
| 3 | `Fsst` | 255-entry FSST symbol table (64 KiB sample) + compressed bytes + lengths | Supports compressed-space equality and `Sequence` byte-automaton `LIKE` without decompression |
| 4 | `Dict` | Distinct dictionary strings (cascades into string `Chooser`, yielding `DICT(FSST)` / `DICT(FRONT(FSST))`) + integer codes | `depth + 1`; `URL`/`Referer`/`Title`/`service_name` text columns |
| 5 | `Front` | Adjacent shared prefix lengths + suffix bytes (may cascade into `Fsst`/`Lz`) | `depth + 1`; sorted dictionaries and high-prefix URLs/paths |
| 6 | `Lz` | Enabled when column bytes `>= LZ_FLOOR` (`4096` B); sliding-window `(back_distance, match_len)` + literals | `depth + 1`; long JSON payloads, prompts, multi-line logs |
| Ext A | `SHARED_TABLE` | Single 255-entry FSST symbol table trained jointly across columns (`>= 2 KiB`/col, `64 KiB` total) | Multiple same-corpus text columns sharing one symbol table |
| Ext B | `SHARED_DICT` | High-overlap column pairs pre-screened via KMV Jaccard share one joint dictionary (cascading `FRONT`+`FSST`) | Shared-domain column pairs (e.g., `URL`/`Referer`) |

Floating-point columns use lossless **`ALP`** (falling back to `Primitive`), nested types use recursive **`Struct`/`List`**, and high-entropy residual blocks optionally fall back to **`LZ4`/`Zstd`**.

### 2.3 Official Vortex standard boundary and Cellar `features` declaration

| Category | Encodings | Wire format and registration | Cellar Head `features` and interop |
| --- | --- | --- | --- |
| **Official Vortex standard** | `Constant`, `FastLanes BitPacked`/`FOR`/`Delta`, `RunEnd/RLE`, `Dict`, `FSST`, `ALP`, `Sparse`, `VarBinView`, `Struct`/`List`, `LZ4`/`Zstd` | 100% official Vortex standard Encoding IDs and wire format | Base capability `vortex_core_v1`; bidirectional cross-read/write with official Vortex reference implementation |
| **`main`-parity extensions** | `brew.strided`, `brew.front`, `brew.lz`, `brew.shared_dict`, `brew.shared_table` | Official Vortex **Extension Encoding ID** namespace | Tables using extensions declare **`vortex_brew_ext_v1`** in Cellar Head `features`; unsupported readers fail closed (I11) |
| **Strict standard mode** | Enabled via `vortex_interop_strict_standard = true` | `Chooser` masks out all `brew.*` candidates | Emits 100% zero-extension standard `.vortex` readable directly by third-party engines |

### 2.4 Sampled `Chooser`, `tally` gate, `brew-vector` mapping, and global dictionary

1. **Contiguous-window sampled `Chooser`:** Default `ChooserMode::Sampled` takes an **`8,192`-row contiguous window** from each `122,880`-row Row Group (never random row sampling, preserving adjacency locality), picks the winning `ChosenShape`, and replays it over the full Row Group; uses **`CODED_SLACK = 64` bytes** against `Plain` to avoid tail-part fallback churn. `ChooserMode::Exhaustive` remains available for offline benchmarking (targeting `< 2%` ratio gap).
2. **`tally` telemetry gate:** Lightweight atomic per-codec counters (`offers`/`kept`/`encode_nanos`) exported to `system` metrics; any candidate consuming **`> 5%`** of encode CPU time with **`< 1%`** keep rate must tighten pre-screening.
3. **Scan-boundary mapping to `brew-vector`'s 11 controlled `Form`s & 2-layer late materialization:** Maps `Constant` → `Form::Constant`, `Rle` (avg run `>= 3`) → `Form::Rle`, uniform `Strided` → `Form::Sequence`, `BitPacked` → `Form::BitPacked`, `Dict`/`SHARED_DICT` → `Form::Dictionary`, `Fsst`/`SHARED_TABLE` → `Form::Fsst`, `Plain` → `Form::StringView`, `Struct`/`List` → nested forms, and canonicalizes deep cascades to `Form::Flat`/`StringView` at the scan boundary. Scans prune files/parts using stats + static predicates + Runtime Filters, evaluate predicates first to form `Selection` masked by Deletion Vectors, and skip all remaining projected columns for zero-hit Parts.
4. **Optional table-column Global Dictionary (`global_dictionary_v1`):** Preserves `main` Cask semantics for append-only `u32` cross-file dictionaries built during Data Compaction (degrading when distinct ratio `> 90%` on groups `>= 4,096` rows, capped at `512 MiB` subject to Runtime budget). Dictionary value blocks live as immutable blobs under `data/<table_id>/blobs/<uuidv7>`, tracked in Cellar `TableState` with Head `features` declaring `global_dictionary_v1` and `vortex_brew_ext_v1`, and reclaimed via Section 6's 3-part GC after `T = 1 h`.

## 3. Table state machine, deterministic `apply`, and content-defined incremental Checkpoint Packs

<a id="cellar-metadata"></a>
### Table definitions, state and snapshots

M2.1a implements [table definitions](../../../crates/brew-cellar/src/table_metadata.rs) and [data file metadata](../../../crates/brew-cellar/src/data_file.rs). Replay, version pins, file statistics and physical layouts below belong to later slices.

- `TableMetadata` describes one definition of a stable `TableId`. The catalog owns namespace and name bindings. The runtime object will use the name `Table` and provide read and write operations.
- `TableMetadata::try_new` validates a complete `TableMetadataParts`. Table-local schema versions use increasing `u32` values independent of the SQL namespace `SchemaId`. The last version is current. Primary key columns must exist and be non-null in every version. Supported changes include lossless integer widening, `Float32` to `Float64` and lossless decimal widening. Temporal and nested types must remain identical. TTL requires a current non-null timestamp column and positive retention in milliseconds.
- `TableSchema` pairs each logical `Field` with a stable table-local `ColumnId`. Schema, partition and sort definitions have independent table-local versions. Resolve each file against its original versions. Changing defaults affects future writes. Retain historical definitions until reclamation can prove all references have expired.
- `DataFile` identifies a file by table-local `FileSeq` and its physical generation by `GenerationId`. Multiple appends and small-file merges may share a generation. Partition values follow field order. The write path will define their encoding.
- In subsequent slices `TableState` shares an `Arc<TableMetadata>` and tracks the commit, sequence high-water mark and file set. A query's `Snapshot` pins one `Arc<TableState>` identified by `(TableId, CommitNumber)`. It can include the current generation and protected file groups. The transaction coordinates pins across tables.

<a id="persistent-btree"></a>
### Cellar's private persistent B+ tree

M2.1b-1 implements `PersistentBTree<K, V>` privately in [btree.rs](../../../crates/brew-cellar/src/btree.rs). Persistence here means that multiple in-memory versions can coexist. The selected catalog handles durable recovery.

- Cloning shares the root. Updates take exclusive access to one version and copy shared nodes along the modified path. Splits, borrowing and merges affect only the involved nodes. Older versions remain readable. Each node holds up to 32 entries and each non-root node holds at least 16. The planned file map will share metadata through `Arc<DataFile>`.
- Traversal and ranges follow key order. A diff skips subtrees with identical node pointers, compares remaining entries by key and reports additions, removals and changes in ascending order. Tree shape can differ after splits or merges without changing the logical result.
- The [benchmark](../../perf/7-persistent-btree.md) uses `imbl` in an isolated program. M2.1b-1 compiles the module in crate unit tests and the standalone benchmark. M2.1b-2 will remove the module's test condition when integrating the tree into `DataFiles` and `TableState`.

### 3.1 `State = Checkpoint + Listed Batches + Window`

Every table maintains one authoritative in-memory **`TableState`**, uniquely defined as:

```text
TableState(commit = n) = fold(apply, Checkpoint(floor), Batches(floor+1 .. window_start-1) ++ Window(window_start .. n))
```

- **Sole state mutator:** Deterministic pure function **`apply(state, record)`** (including guard checks) is shared by the writer post-commit, polling replicas, and cold-open recovery; nothing in storage is ever mutated in place (I8).
- **Validation placement rule:** Newly tightened validation checks (such as verifying a position delete's target file is live) execute on the **Writer build path, NEVER inside `apply` replay**, guaranteeing older logs and checkpoints remain replayable across upgrades.
- **Table compatibility (I11)**. M2.1a supports the base model of format 1 with no optional extensions. Reject unknown formats and unsupported required reader features on open. Writers must also call `validate_write()` to reject unsupported required writer features. Preserve writer-only requirements on read. Replay will reject unknown Actions except explicitly recognized historical no-ops.

### 3.2 Content-defined incremental Checkpoint Pack format

To prevent Checkpoint size from scaling with total file count rather than delta size, Cellar splits the Checkpoint root into content-defined pages packed into a **single-object incremental Pack** (one `put_immutable` write per Checkpoint, avoiding per-page `sync_all` stalls on local directories):

1. **Content-defined chunking:** The root expands into a deterministic sequence of Action items (table entry before files/index entries). A page boundary ends after an item with probability `item_bytes / 16 KiB` drawn deterministically from the item's **BLAKE3 hash**, so unchanged sequences cut identically and localized edits perturb only neighboring pages.
2. **Persistent-tree incremental diff:** Using structural diffs from Cellar's private B+ tree, the writer skips shared subtrees and re-encodes only changed items and their containing pages; a failed upload or replaced `floor` resets to full encoding.
3. **Single-object Pack layout (`checkpoints/<commit>`):**

```text
+------------------------------------------------------------------------------+
| Incremental Checkpoint Pack Single-Object Layout (checkpoints/<20-digit>)    |
+---------------+-------------------+------------------------------------------+
| Magic (8B)    | Index Length (8B) | Page Index: [(BLAKE3: 32B, len: u32)] *  |
| Header magic  | Little-Endian     | Ordered digests & lengths of new pages   |
+---------------+-------------------+------------------------------------------+
| New Pages Payload: contiguous bytes of new pages (1 ranged GET fetches pack) |
+------------------------------------------------------------------------------+
| Encoded Checkpoint Protobuf:                                                 |
|   - incarnation, commit, attempt_evidence (1 h Evidence Horizon)             |
|   - packs: [(commit, index_blake3, index_len, pages_len, RoaringBitmap)]     |
|   - runs:  [(pack_slot, page_count)] (ascending positions per pack)          |
+-----------------------------------+------------------------------------------+
| Checkpoint Length (8B LE)         | Trailer Magic (8B; non-pack refused)     |
+-----------------------------------+------------------------------------------+
```

4. **Reuse, rewrite, and verification rules:**
   - **Reuse pages ONLY from `floor`:** A new Checkpoint may keep a page only if `floor`'s Checkpoint actively uses it; never reuse a page merely found present in storage (a collector may be deleting that older Pack).
   - **Pack count and sparse rewrite bounds:** Total Packs listed (including self) must not exceed **`MAX_PACKS = 16`**. If an older Pack's utilization falls **`< 50%`** by page count (RoaringBitmap cardinality / index length) or by byte count, its surviving pages are merged into the new Pack (oldest first, fetched via ranged reads of live runs only), capping reader requests at `MAX_PACKS` and read amplification at ~2×.
   - **Ascending page order:** Pages kept from the same older Pack must stay in ascending order; any out-of-order page is rewritten into the new Pack.
   - **Full reader verification:** Readers fetch `checkpoints/<floor>` and parallel ranged reads of older Packs, verifying every index BLAKE3, every page BLAKE3 and length, and exact once-each run coverage across all used bitmap positions; any mismatch or non-pack checkpoint fails closed.

### 3.3 Complete `TableState` mapping

| State collection | Key fields & Actions | Semantics and invariants |
| --- | --- | --- |
| **Table definition and state** | `table_id`, Schema Blob Ref, PK & `on_conflict` config, relative data path `tables/<slug>-<uuidv7>/data`, current generation ID, `seq` high-water mark, `PartitionSpec`, `SortOrder`, `TtlSpec`, Global Dictionary manifest (`CreateTable`/`SetSchema`/`SetConfig`/`SetCurrentGeneration`/`DropTable`/`AdvanceSeq`) | All mutations guarded; `AdvanceSeq` moves strictly forward; table-level `SetConfig` directly reuses `brew-common::config`'s `ConfigField`/`ConfigExtension` (accepting only `table_overridable == true` fields as sparse `TableConfigOverrides`) |
| **Live Files** | `DataFile` keyed by `(generation, path)`: compact intra-table `FileSeq`, table-relative path, rows, bytes, `min_seq`/`max_seq`, `partition` tag, `partition_spec_id`, `sort_order_id`, `schema_id`, digest, optional write **ETag** (verified via `If-Match` on reads by default), Vortex footer stats (`DataFile.stats`), and `sketch_pending` flag (`AddFiles`/`AddFilesFrom`/`RemoveFiles`/`ReplaceFiles`) | Stats live and depart with `DataFile`; readers write nothing; maintains `FileSeq ↔ relative path` map for PK LSM locators |
| **File Groups** | Protected generations with per-group delete fences (`SetGroup`/`RemoveGroups`) | Isolates keyed writes/upserts; merged by Bake |
| **Deletion Vectors** | Path (object key or `inline:<uuid>`), kind (Key or Position), target file for position deletes, `seq`, `reinsert_seq`, count, bytes (`AddDeleteFiles`/`AddInlineDeleteFiles`/`RemoveDeleteFiles`) | `AddInlineDeleteFiles` exclusively for `<= 4 KiB` inline sets; valid rows require `row_seq > 0`, multi-DV pruning selects max `del_seq <= seq_high_water`, and `DeleteKind::Key`/`Position` both hide `row_seq <= del_seq` (aligned with `query-engine.md`); pruned only under strict coverage |
| **Table Stats** | Aggregated column min/max/null counts (inline `ObjRef.inline` up to `8 KiB`, else blob), NDV HLL Sketch blob ref, live row count, and `exact` flag (`SetTableStats`/`ClearTableStats`) + `unsketched` file set (`MarkUnsketched`) | Cleared in the same record as invalidating schema changes |
| **Full-Table PK LSM-SST (`primary_key_lsm_v1`)** | L0/L1+ `SortedRun` lists and immutable SST entries (`file_id`, path `index/pk/<file_id>.sst`, `lsm_level`, `min_key`/`max_key`, `entry_count`, bytes, `max_seq`) hosted in Head Log & incremental Checkpoint Packs via `AddPkSst` / `ReplacePkSstRuns` / `RemovePkSst` | **Retains in-house 4 KiB-aligned PK LSM-SST** (not replaced by lightweight PK blobs or `_lookup_index`); displaced SSTs auto-retire into `retired` for 3-part GC after `T` |
| **Optional Secondary Index Segments** | `index/sec/<index_id>/<file_id>.idx` and covered `FileSeq` sets (e.g., 64-bit `3-gram` skipping segments, declared as optional acceleration with fallback via `AddSecIndexSegment`/`RemoveSecIndexSegment`) | Transparently falls back to full-file scans when absent or unsupported |
| **Small-Write Inline State** | Mem-tier Seal shadow (unpublished inline rows), inline small-commit rows/deletes, and re-insert records | Flushed and cleared atomically at Checkpoint (I16) |
| **Retired Files** | Keys and byte sizes of data files, DVs, PK LSM-SSTs, secondary index segments, and blobs that left the live set (`apply` auto-retirement + orphan sweep `RetireFiles` + post-delete `ForgetRetired`) | No record may ever resurrect a retired key |
| **Replaced Generation Deltas** | Delta chains from replaced generations to subsequent current generations (`SetGenerationDelta`/`ForgetGenerations`), keeping scans valid for `T = 1 h` without Checkpoint blowup | Forgetting a retired file cascades to forget any delta referencing it |
| **Unresolved `Prepare`s** | Cross-table 2PC `txn_id`, reserved footprint, minimum `seq` (maintenance Cutoff Cap), and referenced file roots | Persisted in Checkpoints; blocks GC and orphan sweeps |
| **Source Positions** | Per `(source, partition)` committed cursor (`AdvanceSourcePosition`) | Committed in the exact same atomic record as the state it covers (I10) |

## 4. Hot/small writes, native Mem-tier (Seal & Checkpoint), and Deletion Vectors

**Architectural Change Note:** This design **completely removes any standalone external hot-write tier and dual-log LSN alignment protocol**. High-frequency small transactions, streaming ingest, and hot-key upserts are natively served by Cellar's **Mem-tier + acknowledgement-point Group Commit + Head Log inline small records + Checkpoint flush**, eliminating dual-log split-brain by construction.

### 4.1 Mem-tier, inline small writes, and atomic Seal / Checkpoint (Invariant I16)

1. **Buffering and acknowledgement-point Group Commit:** Small writes and hot-key updates accumulate in the writer's in-memory **Mem-tier** (queryable locally with per-table monotonic `seq`) and commit in one remote Head CAS at the next acknowledgement point (SQL `COMMIT`, source position, freshness or buffer threshold). File count scales with commit cadence, never raw write rate.
2. **Tiny commits inlined in the Head Log:** Single-row `INSERT; COMMIT` or few-KiB micro-batches carry their rows directly inside the Head Log record (within record budget `R`)—requiring **only 1 Head CAS (zero separate data PUT)**—and flush into L0 `.vortex` files at the next Checkpoint.
3. **Seal (Inline Shadow):** Persists Mem-tier rows as an unpublished inline record (**Shadow**, read only by recovery) together with key Deletion Vectors and the acknowledged source position in **one atomic record**. Critical ordering: **the Shadow's `seq` must be reserved while holding the Mem-tier capture lock**, guaranteeing every subsequent apply deletes at a strictly higher `seq` so recovery never lets a stale Shadow outrank a newer acknowledged delete.
4. **Checkpoint flush (Invariant I16):** Writes captured Mem-tier rows into immutable `.vortex` files (into a new protected File Group for keyed tables, or current generation for position-based tables) and **registers the generation AND clears the Seal's shadow of those same rows in the exact same atomic Head record** (alongside the covered source position). Splitting these into two commits allows a crash between them to leave acknowledged rows duplicated in both Shadow and generation.

### 4.2 Deletion Vectors: merged files, `<= 4 KiB` inlining, and strict coverage pruning

1. **One merged key-delete file per Checkpoint or Seal:** Merges all Mem-tier segment key deletes into a single Arrow IPC file **`data/<table_id>/deletions/delete_<uuidv7>.arrow`** with columns `row_key`, `deleted_at`, and **`delete_sequence`** (preserving per-key `seq`; pure deletes and re-inserted keys write at most 2 files total).
2. **Small sets `<= 4 KiB` inlined in the Record (`AddInlineDeleteFiles`):**
   - Any encoded delete set **`<= 4 KiB` (`INLINE_DELETES_MAX_BYTES`)** writes no external object and rides inline inside `DvEntry` via dedicated action **`AddInlineDeleteFiles`** (never `AddDeleteFiles`, so older builds fail closed on the unknown action).
   - Keys encode as **sorted distinct `(varint_len, key_bytes)`**; positions encode as **varint deltas** (multi-sequence merged key sets always use objects).
   - Inline paths use `inline:<uuid>`, never enter `live_keys` or `retired`, and are reclaimed simply by removing the entry.
3. **Concurrent cold-open loading and 64-DV rewrite trigger:**
   - Cold opens fetch external Deletion Vectors concurrently: up to **64 concurrent** on object storage and **8** on local disk, decoded in catalog order; receiving fewer files than listed fails explicitly.
   - Reaching **`64` key Deletion Vectors (`DELETION_VECTOR_RECLAIM_TRIGGER`)** triggers a paced full rewrite of the current generation, dropping vectors at or below its cutoff in the same commit.
4. **Strict coverage rules for pruning deletes:**
   Clearing vectors at or below a `seq` cutoff via `RemoveDeleteFiles` is valid only under full **coverage** (enforced by maintenance):
   - **Covers inline rows (`inline_rows_floor`):** Key-list deletes (`pk IN (...)`) hide inline rows without rewriting them, so every pruning sweep (Bake, orphan-DV sweep, cold-tier clear) caps its cutoff at **`lowest_inline_row_seq - 1` (`inline_rows_floor`)**.
   - **Covers pruned floor:** Subsequent Bakes start their cutoff floor no lower than the newest delete already pruned from the in-memory index, preventing older vectors from resurrecting to hide later upserts on reopen.
   - **Covers cold files:** All cold files capable of holding hidden rows must have applied deletes through the cutoff.
   - **Capped by unresolved `Prepare` (Cutoff Cap):** While any cross-table 2PC `Prepare` is unresolved on the table, every maintenance cutoff must stay strictly below that `Prepare`'s lowest `seq`.
5. **Multi-DV snapshot pruning, range fast paths, and `Snapshot` retention invariants (owned by `brew-cellar`):**
   - **Row-sequence and multi-DV visibility:** Valid data rows strictly require `row_seq > 0` (`SequenceNumber::is_valid_row_seq()`), so zero or negative sentinels are always invisible even on an empty table (`seq_high_water == 0`). When multiple Deletion Vectors overlap, prune first to `0 < del_seq <= seq_high_water` to find the maximum effective `del_seq` inside the snapshot, preventing a post-snapshot tombstone (`del_seq > seq_high_water`) from masking an earlier in-snapshot delete and resurrecting deleted rows. `DeleteKind::Key` and `DeleteKind::Position` share identical equality semantics at `row_seq == del_seq` aligned with [query-engine.md](query-engine.md) Section 4.3: both hide every row with `row_seq <= effective_del_seq` (a subsequent upsert re-insert receives a strictly higher `row_seq > effective_del_seq` and remains visible).
   - **`RangeVisibility` file/Part fast path and transaction overlay:** Scanners first classify file/Part `[min_seq, max_seq]` footer metadata into `RangeVisibility` (`AllVisible` / `NoneVisible` / `Mixed`) to skip per-row sequence checks on wholly visible or invisible ranges; for mixed ranges, evaluate the optional transaction overlay hook (`OverlayVisibility`, covering RYOW private write buffers and unresolved cross-table 2PC `Prepare` masking) before combining the 64-bit bitmap visibility kernel with DV masks into a live `Selection`.
   - **`Snapshot` retention, `pin_once`, and `CommitPinGuard` contracts:** `Snapshot` keeps all fields private and enforces non-nil `TableId`, `seq_high_water >= 0`, `T > max(S, G)`, and exact `(table_id, commit)` match with its RAII `CommitPinGuard`; using an injectable suspend-aware monotonic clock (`CLOCK_BOOTTIME` in production, virtual clock in tests), it precomputes `deadline = confirmed_at + (T - max(S, G))` via `checked_add` (failing cleanly on overflow, never panicking) and expires deterministically at `now >= deadline` with `ErrorKind::QueryExpired`. The transaction enforces per-table **`pin_once`** (refusing to silently overwrite an already-pinned `TableId`, preserving self-join and in-transaction repeatable-read consistency), holds each RAII **`CommitPinGuard`** (releasing local `commit` pins deterministically on drop), and caches **`earliest_deadline`** across pinned tables for O(1) per-Morsel expiry checks (while explicitly not promising cross-table atomic snapshot isolation).

## 5. In-house full-table primary-key LSM-SST (`primary_key_lsm_v1`), Schema/Partition/Sort evolution, and explicit time-column TTL

### 5.1 Full-table primary-key LSM-SST (4 KiB-aligned in-house format, Head Log hosted)

While aligning Cellar with Cayenne's Object-Native Metastore, BrewDB **explicitly retains its in-house 4 KiB-aligned full-table primary-key LSM-SST index (`primary_key_lsm_v1`)** rather than replacing it with Cayenne's lightweight PK keyset blob or optional `_lookup_index` runs. Only its metadata host migrates from the legacy manifest section into **Head Log Protobuf Actions (`AddPkSst` / `ReplacePkSstRuns` / `RemovePkSst`) and content-defined incremental Checkpoint Pack `TableState`**, sharing the exact same atomic commits and 3-part GC pipeline with data files and Deletion Vectors. Keyed tables declare `primary_key_lsm_v1` in Head `features`.

1. **Full-table unique primary-key semantics and cross-partition update atomicity:**
   - Partitioning columns are independent of the primary key; uniqueness strictly spans the entire table and never degrades to per-partition uniqueness.
   - Cross-partition primary-key corrections (e.g., updating event timestamp across days by `trace_id`/`order_id` alone) commit in **one atomic Head Log record**: ① locate `(old_file_seq, old_row_idx)` via PK LSM and mask the old row with a Deletion Vector; ② write the new row to the target partition's `.vortex` yielding a new `FileSeq` and row index; ③ write a new L0 SST (`Put -> (new_file_seq, new_row_idx, seq)`) published atomically with `AddFiles` + `AddPkSst`. Exactly one row per key is visible globally at every commit.
2. **4 KiB-aligned in-house immutable SSTable format (`data/<table_id>/index/pk/<file_id>.sst`):**
   Built directly in `brew-cellar` with zero RocksDB or external KV dependency, strictly 4 KiB aligned for Linux `O_DIRECT` and `BufferManager` S3-FIFO caching:

```text
+------------------------------------------------------------------------------+
| Primary-Key LSM-SST Format (data/<table_id>/index/pk/<file_id>.sst, 4 KiB)   |
+------------------------------------------------------------------------------+
| Data Block 0..M-1 (4 KiB ~ 16 KiB each, strictly 4 KiB aligned):             |
|   ├── Entries: [shared_len(var) | unshared_len(var) | key_delta | PkLocator] |
|   ├── Restart Array: 1 full-key restart every 16 keys (u32[]) + num_restarts |
|   └── Padding to 4 KiB - 4B + block_crc32c (4B)                              |
+------------------------------------------------------------------------------+
| Filter Block (4 KiB aligned): Split-Block Bloom / Ribbon Filter (10 bits/key)|
|   └── < 1% false-positive rate; zero Data Block I/O on missing-key lookups   |
+------------------------------------------------------------------------------+
| Two-Level Sparse Index Block (4 KiB aligned):                                |
|   ├── Level-1 Leaf Index Blocks: [(separator_key, data_block_off, len)]      |
|   └── Level-0 Root Index Block:  [(top_key, leaf_idx_off, len)] + crc32c     |
+------------------------------------------------------------------------------+
| Footer (4 KiB aligned tail block):                                           |
|   magic "CPKS"(4B) | fmt_ver(2B) | lsm_level(u16) | entry_count(u64) |       |
|   min_key / max_key | filter_off/len | root_index_off/len | footer_crc32c    |
+------------------------------------------------------------------------------+
```

   - **Order-preserving composite key encoding:** Encodes multi-column primary keys into raw byte slices directly comparable via `memcmp` with zero SQL type deserialization during binary search or multi-way merge.
   - **16-key restart prefix compression & Split-Block Bloom / Ribbon Filter (`pk_sst_bloom_bits_per_key = 10`):** Rejects 99%+ of absent keys and uniqueness checks directly in cached Filter Blocks with zero Data Block disk I/O.
   - **Compact `PkLocatorValue`:** `{ op: Put(1) | Delete(2), file_seq: FileSeq(u64), row_idx: u32, seq: SequenceNumber(i64) }`, driving snapshot visibility by per-table `seq` and resolving file paths through `TableState`'s `FileSeq ↔ relative path` map.
3. **L0 / L1+ levels, independent Index Compaction, and `batch_lookup` / `batch_fetch`:**
   - **L0 / L1+ structure:** L0 allows multiple key-overlapping `SortedRun`s (each keyed commit or Mem-tier Checkpoint appends an L0 SST via `AddPkSst` in the same record as its data files). Reaching `pk_l0_compaction_trigger` (default `4`) or L1+ level byte budgets triggers independent **Index Compaction**, merging target SSTs into non-overlapping L1+ SSTs published atomically via `ReplacePkSstRuns` (**zero `.vortex` data file rewrites**).
   - **Safe tombstone reclamation:** A `PkEntryOp::Delete` tombstone is physically dropped only when BOTH ① `tombstone.seq <= safe_prune_seq` (strictly respecting `inline_rows_floor`, pruned floor, and unresolved `Prepare` Cutoff Cap) AND ② the merge targets the bottommost level (or no deeper SST has an overlapping `[min_key, max_key]` range).
   - **`batch_lookup` & `batch_fetch`:** Accepts unsorted/duplicate/missing primary keys, deduplicates and sorts them, probes transaction private buffers and Mem-tier first, then searches `TableState`'s L0 → L1+ runs (at most 1 candidate SST per L1+ level via `min_key`/`max_key` binary search, taking the newest entry with `seq <= snapshot_seq`; `Delete` stops lookup). Groups hits by `(FileSeq ascending, RowIdx ascending)` for sequential `VortexReader` part/block fetches and restores input order/duplicates while keeping physical coordinates strictly encapsulated inside `brew-cellar`.
   - **Optional secondary skipping segments:** Accelerated skipping segments such as 64-bit `3-gram` text signatures live under `data/<table_id>/index/sec/<index_id>/<file_id>.idx` as optional `TableState` entries with full-scan fallback when absent.

### 5.2 Metadata-only Schema, Partition, and Sort Order evolution

1. **Metadata-only Schema Evolution:** Keyed by stable intra-table `ColumnId(u32)`. `ADD COLUMN` freezes an immutable `initial_default` (filling missing columns in older files only, never overriding explicit stored `NULL`s) separately from mutable `write_default` (for new writes). Rename/reorder retains `ColumnId`; drop-and-recreate mints a fresh `ColumnId`. Only mathematically lossless, order-preserving widenings are accepted metadata-only.
2. **Single-table Partition Evolution (One Table, Tagged Files):** A `partition_by` table remains **one table with one Head Log** (no per-partition child tables). Writes split output files by current `PartitionSpec` and tag each file in `DataFile.partition` (inline small writes split upon flush). **Cross-partition writes commit in one atomic Head record (zero 2PC overhead)** alongside source positions; evolving `PartitionSpec` updates metadata only and scans prune each file by its own recorded spec.
3. **Sort Order Evolution:** Governs intra-file order for newly written `.vortex` files. Global sort elimination or ordered merge is permitted only when `TableStorage::prune` proves all candidate live files share a compatible sort order with pairwise disjoint `[min, max]` ranges.

### 5.3 Explicit time-column TTL (`TtlSpec`, preserved BrewDB feature)

- **Zero hidden timestamp column:** `TtlSpec` names an explicit non-null timestamp column `timestamp_column_id` and `retention_ms`; a row expires when `row[ts_col] + retention_ms <= cutoff_ts`. Updating that column changes expiration; updating other columns or compacting never renews TTL. Late-arriving expired rows still commit and hold PK constraints normally until TTL maintenance publishes removal.
- **Three-tier accelerated batched cleanup:** ① Partition pruning (drop whole expired partitions via `RemoveFiles`); ② File-stats pruning (`file_max_ts + retention_ms <= cutoff_ts`); ③ Row-level DV masking for boundary-straddling files. Executes in batches (`ttl_batch_max_files = 64`), verifying prior to publish that concurrently rescued rows (whose timestamp moved back inside retention) and newly appended valid rows are never deleted.

## 6. Statistics and three-part reader-write-nothing GC

### 6.1 Hierarchical statistics and NDV HLL Sketch convergence

1. **Per-file statistics (zero reader writes):** Copied from the Vortex footer into `DataFile.stats` at commit (rows, bytes, per-column min/max, nulls, NaN, sum, uncompressed size) and retired with `DataFile`. Files lacking stats read their footer directly without writing back.
2. **Per-table statistics (`<= 8 KiB` inline + NDV HLL Sketch blob):**
   - Aggregated column min/max, null counts, live row count, and `exact` flag ride inline in the record (`ObjRef.inline`) up to **`8 KiB` (`INLINE_TABLE_STATS_MAX_BYTES`)** (spilling to a blob only for very wide tables).
   - 4 KiB-per-column NDV HyperLogLog sketches live in an immutable blob, throttled so a new blob publishes only when any column's estimate shifts **`>= 10%`** or the oldest unpublished write reaches **`10 min`** (reusing the existing blob ref otherwise).
   - **`sketch_pending` convergence:** Newly added files carry `DataFile.sketch_pending = true` until named by a `SetTableStats` record. Background maintenance wakes (default 30 s) or reopen automatically sketches any remaining unsketched files (distrusting `exact` counts on reopen until authoritative) so statistics converge without extra writes.
   - **Full compaction single-record replacement:** Full rewrites replace table statistics and NDV sketches atomically inside the **same Head record** that commits the new generation; subset compaction leaves table statistics untouched.

### 6.2 Three-part GC (readers write nothing)

GC runs on the writer or a dedicated GC unit; **readers write nothing (zero reader leases, read-only permissions suffice)**. Reclamation splits into three independent stages:

#### Part 1: Log objects below `floor`

Executed by `brew-cellar` / `catalog::object_native::Collector` alongside checkpoints **without any durable pending-deletion list**:
1. **Two-step store-clock stamping:** Records each newly observed `floor`'s commit and stamps it with the **`LastModified` of a subsequent higher-commit Head** (guaranteeing the timestamp post-dates floor publication). Once a still-later Head's `LastModified` advances **`10 min` (Log Retention)** past that stamp, reclamation proceeds (restarts re-stamp the current `floor`, only delaying deletion).
2. **`floor_checkpoint` BLAKE3 anti-resurrection check:** Before deleting any checkpoint object, verifies `checkpoints/<floor>`'s BLAKE3 digest matches `head.floor_checkpoint` (defeating a fenced writer's delayed upload recreating a deleted checkpoint with different bytes). Deletes `wal/` batches and spilled `records/` at or below `floor`, plus older checkpoint objects **not referenced by `checkpoints/<floor>`'s Pack list**.

#### Part 2: Retired data files, Deletion Vectors, blobs, and replaced generation deltas

1. **Per-file retirement:** `apply` automatically adds every data file, DV, primary-key LSM-SST (`index/pk/*.sst`), secondary index segment, and blob leaving the live set into `state.retired` (with byte size), persisted in Checkpoints; files carried across generations remain live and never retire.
2. **Timed batched deletion by exact name (zero prefix deletes):** The sweep starts an in-memory timer upon first observing each retired key and waits **`T + T/12`** (`1 h + 5 min`, absorbing host clock-rate differences so replicas stopping at `T` from GET send never hit a deleted file and instead report `QueryExpired`). Once elapsed—and verified unreferenced by live state, unresolved `Prepare`s, or restore points—files delete by exact name in batches (up to **250 keys/batch**), followed by committing `ForgetRetired` (cascading `ForgetGenerations` for expired replaced generation deltas).
3. **Early local cache release pinned by `commit`:** Local `BufferManager` caches need not wait `T` to release retired file blocks. Each table tracks the `commit = c` at which `retired` last changed, and each scan/view pins its read `commit`; once no active pin sits below `c` (or unstamped), local cached blocks release immediately without altering physical deletion at `T`.
4. **Table drop cleanup:** Dropping writes a `dropped` marker and conditionally unregisters the table from `catalog/` (guarded on the registry still naming that folder), deleting the folder in batches after `T + T/12`. If the dropping instance stops, a later catalog open deletes the folder once `registry_head.LastModified - dropped.LastModified > 1 h`.

#### Part 3: Orphan sweep and unfinished multipart upload abort

1. **Retire—never delete directly:** Periodically (once on open, then at most every **15 min** per table), the orphan sweep `LIST`s the table data prefix—the only listing in normal operation. An object is judged orphaned only if ① absent from live state and `retired`, ② absent from this process's `UncommittedFiles`, and ③ store-clock age **`head.LastModified - obj.LastModified > 1 h`**. The sweep **never deletes directly**; it commits a lease-fenced **`RetireFiles`** record (which fails harmlessly if this writer was fenced), handing deletion to Part 2 after `T`.
2. **Aborting unfinished multipart uploads:** After listing objects, pages through unfinished uploads (S3 `ListMultipartUploads`; locally `<key>#<n>` staging files with `n >= 1`, never the `#0` lock), aborting any upload not held open by this process and older than `1 h` on the store clock (after verifying the writer's gate is open and a Head read still shows this instance's lease generation). Graceful shutdown waits up to 10 s for in-flight aborts of cancelled local uploads.

## 7. Compaction (in-place `ReplaceFiles`, horizontal/vertical strategies, and manual `REWRITE`)

All Cellar compactions execute on `brew-pipeline` (Layer 0) Morsel parallelism under `Background` priority (default 25% worker quota, yielding at Chunk boundaries under foreground pressure), preserving BrewDB's horizontal/vertical policies and manual `REWRITE` reuse:

### 7.1 In-place small-file compaction (`ReplaceFiles`)

Routine small-file compaction commits file-level **`ReplaceFiles { table_id, generation_id, inputs, outputs, applied_deletes }`** directly onto the current generation (preserving generation ID, leaving unrelated files and Checkpoint pages untouched):

- **Four commit guards:** ① `generation_id` is still current; ② every `input` is live in the current generation and in no protected File Group; ③ position deletes targeting `inputs` match `applied_deletes` exactly; ④ every `output` is fresh and non-retired.
- **Races are not corruption (`ApplyError::Lost`):** Concurrent deletes or overwrites failing these guards report `ApplyError::Lost` instead of stopping the log—the pass drops its unreferenced `outputs` cleanly and retries later; appends commute with in-place compaction.
- **Primary-key table behavior:** Holds neither writers nor the listing fence across storage I/O (taking the fence only to publish in memory), retires no key tombstones (left for Bake or full rewrite), and inherits input `seq` ranges on outputs; when concurrent writes are active, buffers up to 1 s for **Commit Joining** to piggyback onto a write's Head CAS; emits a companion L0 PK SST updating physical locators only for unchanged rows still matching `(old_file_seq, old_row_idx)` (masking concurrently updated rows in outputs via DV) and registers it via `AddPkSst` in the **exact same atomic record** as `ReplaceFiles`.
- **Independent Index Compaction (zero `.vortex` rewrites):** Background tasks independently merge PK LSM L0 → L1+ SSTs (Section 5.1) and atomically swap SST references in `TableState` via `ReplacePkSstRuns` with **0 `.vortex` bytes written**; displaced SSTs enter `state.retired` for 3-part GC after `T`.

### 7.2 Horizontal/vertical compaction policies and manual `REWRITE` reuse

| Strategy | Trigger conditions | Execution and commit behavior |
| --- | --- | --- |
| **Horizontal Compaction** | Accumulation of small L0 files within a partition / key range | Merges adjacent small files via `brew-pipeline` into target-sized `.vortex` outputs and commits in-place **`ReplaceFiles`** (no generation switch, zero unrelated Checkpoint page rewrites) |
| **Vertical / Full Compaction** | ① Key Deletion Vectors reach **`64`** (`DELETION_VECTOR_RECLAIM_TRIGGER`) or exceed `1/4` of query memory pool; ② Keyed table with position deletes or global `SortOrder` clustering; ③ High dead-row ratio / Bake merging protected File Groups | Rewrites via `brew-pipeline`, materializes deletions and reclaims obsolete DVs/tombstones, commits a new generation, and replaces table statistics and NDV HLL sketches in the **same atomic record** |
| **Manual `REWRITE`** | Explicit administrator migration of historical files to evolved Schema, Partition Spec, Sort Order, or Global Dictionary | **100% reuses the horizontal/vertical Data Compaction pipeline** and concurrent-write avoidance—no separate rewrite code path |

Maintenance beside the writer leases file sets with in-state generation fencing; see [ledger-txn.md](ledger-txn.md) Section 8 for the 4-class lost-race matrix (`compatible`/`rebasable`/`retryable`/`incompatible`) and position-delete row remapping.

## 8. Parameters and module-level acceptance / fault-injection checklist

### 8.1 Protocol constants and tunable parameters

Protocol constants (`H = 128 KiB`, `B = 64 KiB`, `K = 64`, `R = 32 KiB` / `16 KiB` spill, `newest_payload <= 4 MiB`, batch index max `1,024`, checkpoint cadence `8` / backpressure `32`, log retention `10 min`, `T = 1 h`, `S = 1 s`, `G = 10 s`, Evidence Horizon `1 h`, Lease `30 s`, `MAX_PACKS = 16`, `INLINE_DELETES_MAX_BYTES = 4 KiB`, `INLINE_TABLE_STATS_MAX_BYTES = 8 KiB`, `DELETION_VECTOR_RECLAIM_TRIGGER = 64`) are fixed protocol invariants (see [ledger-txn.md](ledger-txn.md) Section 4.2). Tunable parameters for `brew-vortex` and Cellar maintenance (table-scoped fields declare `table_overridable = true` in `brew-common::config` so table-level `SetConfig` Actions reuse sparse `TableConfigOverrides` directly and reject non-overridable fields):

| # | Parameter | Default | Scope | Role and tuning guidance |
| --- | --- | --- | --- | --- |
| 1 | `vortex_row_group_rows` | `122880` rows (`15 × 8192`) | Table / runtime | Default `.vortex` Row Group size aligned to `VECTOR_SIZE = 8192` |
| 2 | `vortex_part_rows` | `8192` rows | Startup / table | Column-aligned `.vortex` Part size (multiple of FastLanes 1024) |
| 3 | `vortex_codec_chooser` | `sampled` (or `exhaustive`) | Runtime | Default `8,192`-row contiguous window sampling; `exhaustive` for offline benchmarks |
| 4 | `vortex_max_int_cascade_depth` | `3` | Table / runtime | Max recursion depth for integer codec cascade |
| 5 | `vortex_max_str_cascade_depth` | `2` | Table / runtime | Max recursion depth for string codec cascade |
| 6 | `vortex_interop_strict_standard` | `false` | Table / runtime | When `true`, disables `brew.*` extensions and emits 100% official standard `.vortex` |
| 7 | `vortex_kmv_sketch_k` | `4096` | Runtime | Bottom-k KMV sample size for `SHARED_DICT` Jaccard pre-screening |
| 8 | `mem_tier_flush_bytes` | `67108864` (`64 MiB`) | Runtime | Mem-tier buffer byte threshold triggering background Checkpoint flush to `.vortex` |
| 9 | `mem_tier_commit_interval_ms` | `2000` ms | Runtime | Upper cadence for streaming acknowledgement-point commits |
| 10 | `compaction_interval_ms` | `30000` ms (`30 s`) | Runtime | Background maintenance wake interval (horizontal/vertical Data Compaction, Index Compaction, and `sketch_pending` NDV convergence) |
| 11 | `pk_sst_block_bytes` | `4096` (`4 KiB`, recommended `4–16 KiB`) | Runtime | Target PK LSM-SST Data Block size (strictly 4 KiB aligned for `O_DIRECT` and S3-FIFO) |
| 12 | `pk_sst_bloom_bits_per_key` | `10` bits/key | Runtime | PK SST Split-Block Bloom / Ribbon Filter density (< 1% false-positive rate for zero-page missing-key lookups) |
| 13 | `pk_l0_compaction_trigger` | `4` Sorted Runs | Runtime | Overlapping L0 run threshold triggering independent background Index Compaction into L1+ |
| 14 | `ttl_batch_max_files` | `64` files | Runtime | Max files per batched explicit time-column TTL maintenance commit |
| 15 | `orphan_sweep_interval_ms` | `900000` ms (`15 min`) | Runtime | Minimum interval between per-table orphan sweeps and multipart upload aborts |

### 8.2 Module-level acceptance and fault-injection checklist

| # | Acceptance item | Test setup and fault injection | Pass criteria |
| --- | --- | --- | --- |
| 1 | **Official Vortex cross-interop + 13 `main`-parity codecs & `Chooser`/`tally` gate** | Cross-read/write with official Vortex reference under `vortex_interop_strict_standard = true`; benchmark all 7 integer + 6 string codecs, `ALP`, `SHARED_TABLE`/`SHARED_DICT`, `Sampled` vs. `Exhaustive`, and `tally` on ClickBench samples | 100% exact standard interop; zero compression/scan regression vs. `main`; `Sampled` within `< 2%` ratio of `Exhaustive`; no codec `> 5%` time with `< 1%` keep rate; Head `features` declares `vortex_brew_ext_v1` |
| 2 | **`brew-vector` compressed mapping & 2-layer late materialization** | Combine `Rle`/`BitPacked`/`Dictionary`/`Fsst`/`StringView` and deep-cascade `.vortex` columns with static predicates, Runtime Filters, and Deletion Vectors vs. forced `Flat` scan | 100% row and NULL parity; zero projected-column bytes read for zero-hit Parts; managed blocks zero-copy `Pinned` with zero pin leaks |
| 3 | **Content-defined incremental Checkpoint Packs & integrity checks** | Chain hundreds of incremental Checkpoints verifying delta page encoding, `MAX_PACKS = 16`, `< 50%` sparse rewrite; flip 1 bit in a page/index or supply a non-pack checkpoint | Write amplification scales with delta size; cold open issues `<= 16` parallel Pack reads; any corruption or non-pack object fails closed; negative controls reusing non-`floor` pages or deleting `floor`-referenced Packs fail model checks |
| 4 | **Mem-tier Seal & Checkpoint atomicity (Invariant I16)** | Inject process kills between Seal and Checkpoint flush comparing single-record (register generation + clear shadow) vs. two-commit negative control; test post-capture `seq` reservation control | Single-record recovery yields exact 1 copy per key (zero duplicates, zero loss); split-commit control reproduces duplicate keys; post-capture reservation control reproduces shadow resurrecting deleted key |
| 5 | **Deletion Vector merging, `<= 4 KiB` inlining, concurrent load & coverage** | Verify `<= 4 KiB` sets emit `AddInlineDeleteFiles` (refused by older builds), multi-segment deletes merge into `delete_sequence` `delete_<uuidv7>.arrow`, parallel cold open (64/8), 64-DV rewrite trigger, and `inline_rows_floor`/pruned-floor/`Prepare` cutoff caps | All coverage bounds hold; short DV read fails explicitly; negative control omitting `inline_rows_floor` resurrects deleted inline rows |
| 6 | **Full-table PK LSM-SST (4 KiB aligned + Bloom zero-page read + cross-partition update + independent Index Compaction), Schema/Partition/Sort evolution & explicit TTL** | Write 1M cross-day keyed rows triggering L0→L1+ Index Compaction: ① issue 10,000 missing-key lookups measuring Data Block I/O; ② test cross-day duplicate insert and cross-day PK migration; ③ verify `batch_lookup`/`batch_fetch` vs. full scan and old SST retirement after `T`; ④ test `initial_default`/`write_default`/drop-recreate/single-table multi-partition writes and batched TTL vs. rescuing updates and late inserts | All SSTs strictly 4 KiB aligned; near-zero Data Block I/O on misses (< 1% FP); cross-day duplicate insert fails with `ConstraintViolation`; cross-day migration commits in 1 record with exact 1 live row per view; Index Compaction writes `0` `.vortex` bytes; TTL never deletes rescued or unselected late rows |
| 7 | **In-place `ReplaceFiles`, horizontal/vertical compaction & manual `REWRITE`** | Race `ReplaceFiles` against appends/position deletes/key deletes/overwrites; run manual `REWRITE` across evolved Schema/Partition/Sort; verify full compaction single-record stats/HLL replacement | Races return `ApplyError::Lost` cleanly without stopping the log; keyed tables commit without holding write locks across I/O; stats and `sketch_pending` converge cleanly |
| 8 | **3-part reader-write-nothing GC & `commit`-pinned early cache eviction** | ① Log below `floor` after `10 min` with fenced-writer checkpoint recreation (`floor_checkpoint` defense); ② Retired files after `T + T/12` batched delete + `commit`-pinned early cache eviction; ③ Orphan `RetireFiles` (with fenced-writer safety) + multipart abort; ④ `dropped` marker cleanup across restarts | Zero reader writes; zero missing files within `T - max(S, G)`; expired queries return `QueryExpired`; zero leaked orphans or prematurely deleted uploads |
| 9 | **Global Dictionary & mixed coverage** | Mix `global_dictionary_v1` files, local dictionaries, Mem-tier rows, and DV deletes; interleave concurrent dictionary extensions while holding snapshots within `T`; inject missing dictionary blob | Filters, grouping, `DISTINCT`, and joins match full-decode results; concurrent extensions never reuse conflicting codes; old blobs survive `T`; missing blobs fail explicitly |
