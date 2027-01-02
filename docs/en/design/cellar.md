# Cellar Object-Native Table Format, State Machine, Vortex, Mem-tier, and 3-Part GC Detailed Design

[中文](../../zh/design/cellar.md) · English

> **Target architecture.** Cellar defines one [Catalog contract](ledger-txn.md). Standalone tables use the built-in `ObjectNativeCatalog`. For managed tables, `BrewCatalog` delegates all table metadata to `brew-ledger`. Head Log, lease, metadata object paths and object-store 2PC procedures below apply only to standalone tables.

This document extends [Product Positioning and Design Goals (L0)](../arch/goal.md) and [System Architecture (L1)](../arch/architecture.md). See [Workspace](workspace.md) for crate boundaries, [Ledger & Transactions](ledger-txn.md) for Head Log, Store Contract (C1–C9), lease fencing, uncertain writes, cross-table 2PC, and protocol invariants (I1–I16), and [Runtime](runtime.md) and [Vector Engine](vector-engine.md) for I/O and vector contracts.

## 1. Cellar module boundaries, unified storage path, and final-key writes

<a id="catalog-contract"></a>
### Hierarchical catalogs, table handles and snapshots

M2.1c defines the asynchronous, dynamically dispatched `CellarCatalog` in [catalog.rs](../../../crates/brew-cellar/src/catalog.rs). Tests use a private in-memory adapter. Durable recovery is a later acceptance gate for each backend.

- **Names.** `NamespaceIdent` is a nonempty sequence of segments. `["a.b"]` and `["a", "b"]` are distinct. List direct children with `None` for the root. `TableIdent` stores the table name separately. BrewDB owns SQL parsing, case rules and managed depth restrictions. Initially only empty namespaces can be renamed or dropped.
- **Handles.** [Table](../../../crates/brew-cellar/src/table.rs) holds the name at open, stable `TableId` and shared Catalog. Create and open resolve identity once. Later operations use that ID across renames. Recreation requires a fresh ID. Dropping or renaming by name must match the expected ID. In managed mode, `BrewCatalog` explicitly maps SQL table and column identities to Cellar. Native creation may reuse the UUID value while keeping the types distinct.
- **Versions.** [Snapshot](../../../crates/brew-cellar/src/snapshot.rs) pins one `Arc<TableState>`. Latest reads follow catalog consistency policy. Exact reads return the requested commit or an error. Loading history must never restart its retention window. The backend must establish continued protection of referenced files. Clones share a local pin until the last reference drops. Remote GC remains subject to retention.
- **Transactional reads.** `SnapshotSet` pins each table once and rejects replacement. Select versions independently in one monotonic clock domain. Linux uses `CLOCK_BOOTTIME` by default. Other platforms must supply a shared suspend-aware clock via `Snapshot::with_clock`. Never reuse boot-relative values after a restart. Cache the earliest deadline for constant-time checks before a new Morsel. See section 4.
- **Publication.** `commit_many` takes a nonempty group with distinct tables and one transaction ID. Check each next commit number, publish all changes under one decision and return snapshots in input order. Single-table commits reuse this path. A confirmed conflict publishes nothing. After a lost response, keep the transaction ID and call `CellarCatalog::resolve` for the entire batch. Only the catalog resolves transactions. Its `CommitStatus` is `Committed`, `Aborted` or `Unknown`. Only a confirmed abort permits a new attempt. A successful lookup with no definitive outcome returns `Unknown`. Lookup failures return `Err`. Keep the original ID and file references in both unresolved cases. A transaction ID cannot identify a different payload. Atomic writes do not imply cross-table snapshot isolation.
- **File numbers.** Confirm `reserve_file_seq` independently per table without changing commit or row sequence numbers. Never restore the allocation bound from historical snapshots.

### 1.1 Crate responsibilities and catalog boundary

| Crate | Layer | Direct internal dependencies | Core responsibilities | Strictly forbidden |
| --- | --- | --- | --- | --- |
| `brew-vortex` | Layer 1 | `brew-common`, `brew-vector`, `brew-runtime` | In-house Vortex columnar codec and Reader/Writer: Row Group / Part physical layout, 13 `main`-parity integer/string encodings (official standard encodings + `brew.*` extension encoding IDs), sampled `Chooser` and `tally`, synchronous footer statistics and HLL/KMV sketches, predicate/Runtime Filter pruning and late materialization, compressed-form mapping to `brew-vector`; implements unified `FileFormat` contract | **Zero heavy third-party format dependencies (`arrow`/`parquet`/`csv` forbidden)**; zero SQL/Catalog/transaction/network dependencies; unaware of Head Logs or table state |
| `brew-cellar` | Layer 2 | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-filesystem`, `brew-vortex` | The table engine builds `catalog/` Name Registry and per-table Head Logs in standalone mode, deterministic `state.apply(&commit)`, manifest roots and shared leaves, dual numbering (`commit`/`seq`), native Mem-tier (Seal & Checkpoint), key/position Deletion Vectors, in-house 4 KiB-aligned full-table primary-key LSM-SST (`primary_key_lsm_v1`, `batch_lookup`/`batch_fetch`, L0/L1+ & independent Index Compaction), table/file statistics, explicit time-column TTL, in-place `ReplaceFiles` and horizontal/vertical Data Compaction (reused by manual `REWRITE`), maintenance beside the writer, cross-table 2PC, and 3-part reader-write-nothing GC | Forbidden from depending on `brew-txn`, `brew-ledger`, `brew-catalog`, Layer 3 SQL crates, `brew-formats` (`parquet`/`csv`), or Layer 4 crates |

### Catalog and table engine

`brew-cellar` owns the table format, Actions, `TableState`, snapshots, reads and writes, primary-key indexes and maintenance. Its `catalog` module defines `CellarCatalog`. The planned `object_native` submodule will implement `ObjectNativeCatalog` with registry, Head Log, leases, checkpoints and cross-table 2PC. These ship inside Cellar without separate log or native catalog crates.

BrewDB injects `BrewCatalog`. Table operations and maintenance consume confirmed views, versions and commit outcomes. GC derives reachability from the selected catalog. Managed operation never scans standalone log directories. See the [Catalog contract](ledger-txn.md) for ownership and failure recovery.

Core storage contracts follow.
1. **Per-table scoped storage handle (`TableStorage`):** Each table binds `{filesystem, prefix, local_root}` and refuses any path outside its prefix. Every read, write, delete, and list of data files, Deletion Vectors, primary-key LSM-SSTs, and blobs goes through `brew-filesystem` across S3/GCS/Azure, durable `file://`, and `mem://`. When targeting object storage, local disk acts strictly as a cache (accelerated by `BufferManager` S3-FIFO and Linux `io_uring + O_DIRECT`), and **no commit ever spans local disk and remote object storage**.
2. **Final keys.** Obtain a table-local `FileSeq` before writing. Derive the immutable path as in §3 and create it exclusively. Publish references atomically at commit. Allocate a fresh number for rewritten bytes and resolve ambiguous commits using attempt evidence before retrying.
3. **Committed state is the sole authority for the live set (never infer liveness by listing):** Scans, compaction file selection, sizing, and write manifests read **only committed table state or this process's `UncommittedFiles` record**. Corrupt state or missing objects fail explicitly and never fall back to `LIST` (listing would adopt crashed or fenced uploads). In normal operation, **only the orphan sweep calls `LIST`**.
4. **Table-relative placement.** All generations share one table root. Relocation preserves its layout and allocation high-water mark.

### 1.2 `cellar/v1/` physical layout overview

See [ledger-txn.md](ledger-txn.md) Section 3.1 for the complete directory tree; per-table object relationships follow:

```mermaid
flowchart LR
    HEAD["tables/&lt;slug&gt;-&lt;uuidv7&gt;/head<br/>format · features · commit · window · batches · floor · floor_checkpoint · file_seq_high_water · lease"]
    CKPT["checkpoints/&lt;commit&gt;<br/>Manifest root + table state + attempt evidence"]
    CKPT --> LEAF["manifests/&lt;uuidv7&gt;<br/>Shared immutable leaf"]
    WAL["wal/&lt;first_commit&gt;<br/>20-digit zero-padded immutable batch"]
    REC["records/&lt;commit&gt;-&lt;attempt&gt;<br/>&gt; 16 KiB spilled payload (BLAKE3)"]
    VX["data/&lt;shard&gt;/&lt;file_seq&gt;.vortex"]
    DV["data/&lt;table_id&gt;/deletions/delete_&lt;uuidv7&gt;.arrow<br/>Key/Position Deletion Vectors"]
    BLOB["data/&lt;table_id&gt;/blobs/&lt;uuidv7&gt;<br/>Schema · Stats · NDV HLL · Global Dict"]
    PKSST["data/&lt;table_id&gt;/index/pk/&lt;file_id&gt;.sst<br/>4 KiB-aligned Full-Table PK LSM-SST (primary_key_lsm_v1)"]

    HEAD -->|"1 · GET head"| APPLY["Deterministic state.apply(&commit)"]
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

**M2.2c-1 · In-memory files.** [brew-vortex](../../../crates/brew-vortex/src/lib.rs) reads and writes complete files in memory. The writer takes a logical `Schema` once and consumes `Chunk` batches. The reader projects fields by ordinal and reads a half-open row range into a `Chunk`. Both paths use `brew-vector` vectors directly. Serialized array descriptors describe the bytes on disk. Decoders may materialize a vector when its physical representation differs from the encoded buffers.

The [Vortex file specification](https://github.com/vortex-data/vortex/blob/0.99.0/docs/specs/file-format.md) defines the container. BrewDB embeds the schema for self-contained reads. The final eight bytes locate the variable-length Postscript, which references the metadata segments. The diagram shows one possible order. Readers follow the segment references.

```text
VTXF (4 bytes)
Data segments + optional padding
DType | Layout | optional Statistics | Footer
Postscript (variable size)
Version (u16 LE) | Postscript length (u16 LE) | VTXF (4 bytes)
```

**Supported subset.** Materialize selections before calling `VortexWriter::write`. A failed write rolls back all segments appended for that batch. A file can span many batches. Each `VortexReader::read` returns at most `MAX_VECTOR_CHUNK_SIZE` rows. Opening validates the directory. Reading decodes intersecting segments of projected columns, slices by physical row and joins the pieces. Structural validation cannot detect every payload bit flip. Cellar verifies leaf checksums in the manifest directory.

- A non-nullable root struct contains signed and unsigned 32/64-bit integers, Bool, Binary, Utf8, List and Struct. Logical List has no element nullability flag, so the supported file schema declares list elements nullable. Empty lists, empty bytes and nulls remain distinct. Each Flat segment holds at most 65,536 rows. Each List segment holds at most 65,536 child elements. Nested constants and inline array trees are unsupported.
- Layouts include standard Struct, Chunked and Flat. Unsigned columns use unpatched FastLanes BitPacked with optional FOR when padded blocks save payload bytes. They decode to Flat vectors. Standard constants, boolean bitmaps and VarBin use the same vector interface.
- [Interop tests](../../../crates/brew-vortex/tests/interop.rs) cover this subset with Vortex 0.99.0. FlatBuffers bindings and Protobuf messages describe the wire format. The official engine runs only in a separate verification project.

**Compatibility gate**. The [isolated reference project](../../../crates/brew-vortex/tests/reference/Cargo.toml) pins Vortex 0.99.0 and explicitly enables `core2026.08.3`. This targets the supported subset above. New standard encodings need both a positive wire check and a rejection case. Preserve old samples when updating the reference.

- The [integer codec](../../../crates/brew-vortex/src/encoding/integer.rs) uses the same `fastlanes 0.8.3` kernels as Vortex 0.99.0 for packing and unpacking blocks of 1,024 values. BrewDB handles FOR bases, width selection, tails, byte order, slicing and vector construction. M2.4 will evaluate Delta and `fsst-rs` and review reuse for ALP, RLE and dictionaries.
- Commit the [upstream schemas](../../../crates/brew-vortex/flatbuffers/) with their generated Rust bindings. Update the pinned upstream version, schemas and reference project together. Use `flatc 26.12.11` with `cargo xtask vortex-bindings` and verify with `cargo xtask vortex-bindings --check`. Set `FLATC` to select a compiler. Ordinary builds need no flatc.
- `cargo test --locked -p brew-vortex` checks the [fixture inventory](../../../crates/brew-vortex/tests/fixtures/manifest.json), CRC32, logical fields, physical encoding trees, metadata bytes and both 7-bit FastLanes payloads without building upstream.
- `cargo xtask vortex-compat` regenerates three official files in a temporary directory, verifies their bytes against the pinned fixtures and cross-reads 17 seeded integer cases plus mixed and nullable data. Both engines compare values against the input rules. Different writers may legally choose different layouts.
- `cargo xtask vortex-compat --full` extends the matrix to 80 cases, including every unpatched width 1–31 for UInt32 and 1–63 for UInt64. Use a toolchain supported by the reference project (tested on Rust 1.98.1). Artifacts remain under `target/vxinterop/`.

**M2.2c-2 · Manifests.** [ManifestRoot::encode](../../../crates/brew-cellar/src/encoding/manifest.rs) returns an `EncodedManifest` with a binary root and immutable Vortex files in directory order. The caller supplies all bytes in memory. M2.2d defines durable references and M2.2f stores managed leaves in Ledger.

- Root v1 uses the Cellar envelope (kind 3), table ID, leaf capacity and leaf count. Each entry records byte length, CRC32C of the complete file, inclusive first and last partition keys (spec ID and opaque nullable tags) and a removal mask. A clean leaf has zero mask words. Otherwise bit `i % 64` in little-endian word `i / 64` hides physical row `i` before filtering. Drop fully masked leaves. The optional inline tail uses the unflagged AddFiles list encoding and contains fewer rows than a leaf.
- Each [leaf](../../../crates/brew-cellar/src/encoding/manifest_leaf.rs) has one row per physical file. Its required columns in order are `file_seq`, `generation_id`, `row_count`, `byte_size` (UInt64), `min_seq`, `max_seq` (Int64), `schema_id`, `partition_spec_id`, `sort_order_id` (UInt32) and `partition` (List of nullable Binary). Empty lists, null tags and empty tags are distinct. Root and individual leaf sizes are capped at 16 MiB each, with separate 16 MiB expanded partition budgets per object. Capacity and leaf count each have a limit of 65,536.
- [Sealed leaves](../../../crates/brew-cellar/src/manifest_leaf.rs) hold immutable `brew-vector` chunks. Sealing converts the sorted input to columns and moves uniform numeric fields into constant vectors. The first encode caches Vortex bytes and CRC32C. A restored leaf keeps the original bytes alongside its decoded columns. Roots share both through `Arc<ManifestLeaf>`. A mask change copies only the affected mask and leaves the original physical ordinals intact.
- `ManifestRoot::decode` verifies every leaf before publishing a usable root. It checks the checksum, schema, row count, file bounds, layout definitions, partition constraints, ordering and directory bounds, including masked rows. Consecutive rows with the same schema, partition spec and sort order can reuse the layout check. File numbers must be unique across all leaves and the inline tail. `VortexReader::segment_range` keeps partition reads within one List segment to bound expansion.
- For an encoded image, `read_file` takes a leaf ordinal and original row. `files_for_partition` skips disjoint leaves and checks exact tags in candidates and the inline tail. Both verify the full checksum of every selected leaf. These operations check only the requested subset. Use full restore for global validation.
- [Snapshot tests](../../../crates/brew-cellar/tests/data_file.rs) cover mask placement across batch boundaries, schema history and leaf sharing. The [benchmark](../../perf/8-manifest.md) separates building columns, encoding, restoring and materializing owned file descriptions.

**M2.2d · Checkpoints.** The [checkpoint codec](../../../crates/brew-cellar/src/encoding/checkpoint.rs) encodes a pinned table version as a root and leaf bytes keyed by `LeafId`. A caller can list `LeafRef` values from the root to obtain UUIDv7, length and CRC32C before fetching leaves.

- The CLLR v1 root (kind 4) contains the table ID (16 bytes), commit number, sequence high-water mark and generation (8 bytes each, little-endian), complete TableMetadata and ManifestRoot objects (each prefixed by a 4-byte little-endian length), then an unsigned varint count and UUIDv7 values in directory order (16 bytes each in network order). Lengths and checksums come from the kind 3 directory. Encoding fails if the whole root including its header exceeds 16 MiB. Each separate leaf retains its existing limit.
- Assign an ID when a new leaf first participates in a checkpoint. Old snapshots, mask-only changes and restored leaves retain the ID. Reclustering creates new leaves with fresh IDs. Independent replays of the same history may yield different physical IDs. CRC32C detects accidental corruption. The publisher must still protect the authenticity and version of the root.
- Recovery checks table, generation and references, resolves leaves by ID, verifies all physical rows and replays consecutive commits through the requested target. Table overrides use the caller's registered configuration baseline. [Replay tests](../../../crates/brew-cellar/tests/table_state.rs) compare logical state. This slice operates on bytes in memory. The catalog owns persistence, commit evidence, publication and file number reservations. Restoring an old version must never rewind reservations.

**M2.4 · Data files.** The following alignment, statistics and encoding policies target large data files. Small in-memory files need no 4 KiB padding per column.

1. **Two-level column-aligned granularity:**
   - **Row Group:** Default `vortex_row_group_rows = 122,880` rows (exact `15 × 8192`, aligned with `brew-vector`'s `VECTOR_SIZE = 8192`), governing local dictionary training, FSST symbol table training, cross-column shared encodings, and cascade selection.
   - **Part:** Columns within each Row Group align strictly at `vortex_part_rows = 8,192` rows/Part (with shorter final tail parts; ultra-wide columns may sub-split by byte cap).
   - **4 KiB block-friendly alignment:** Column chunks, statistics, and footer align to 4 KiB boundaries where practical to eliminate Linux `O_DIRECT` read amplification.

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
4. **Optional table-column Global Dictionary (`global_dictionary_v1`):** Preserves `main` Cask semantics for append-only `u32` cross-file dictionaries built during Data Compaction (degrading when distinct ratio `> 90%` on groups `>= 4,096` rows, capped at `512 MiB` subject to Runtime budget). Dictionary value blocks live as immutable blobs under `data/<table_id>/blobs/<uuidv7>`, tracked in Cellar `TableState` with Head `features` declaring `global_dictionary_v1` and `vortex_brew_ext_v1`, and reclaimed via Section 6's 3-part GC after `T = 1 h`. Storage assigns and persists a distinct `DictId` per table, column and dictionary generation. Appends retain it. Rebuilds, recoding and independently writable forks require a fresh ID.

## 3. Table state machine, deterministic `apply` and manifest snapshots

<a id="cellar-metadata"></a>
### Table definitions, state and snapshots

M2.1a implements [table definitions](../../../crates/brew-cellar/src/table_metadata.rs) and [data file metadata](../../../crates/brew-cellar/src/data_file.rs). Replay, version pins, file statistics and physical layouts below belong to later slices.

- `TableMetadata` describes one definition of a stable `TableId`. The catalog owns namespace and name bindings. The runtime object will use the name `Table` and provide read and write operations.
- `TableMetadata::try_new` validates a complete `TableMetadataParts`. Table-local schema versions use increasing `u32` values independent of the SQL namespace `ObjectId`. The last version is current. Primary key columns must exist and be non-null in every version. Supported changes include lossless integer widening, `Float32` to `Float64` and lossless decimal widening. Temporal and nested types must remain identical. TTL requires a current non-null timestamp column and positive retention in milliseconds.
- `TableSchema` pairs each logical `Field` with a stable table-local `ColumnId`. Schema, partition and sort definitions have independent table-local versions. Resolve each file against its original versions. Changing defaults affects future writes. Retain historical definitions until reclamation can prove all references have expired.
- `DataFile` identifies a file by table-local `FileSeq` and its physical generation by `GenerationId`. Multiple appends and small-file merges may share a generation. Partition values follow field order. The write path will define their encoding.
- `TableState` shares an `Arc<TableMetadata>` and tracks the commit, sequence high-water mark and file set. A query's `Snapshot` pins one `Arc<TableState>` identified by `(TableId, CommitNumber)`. It can include the current generation and protected file groups. The transaction coordinates pins across tables.

### TableMetadata v1 encoding

M2.2a encodes one immutable table definition. The [golden fixture](../../../crates/brew-cellar/tests/encoding.rs) fixes the bytes independently of the encoder. The catalog supplies storage and atomic publication. The object carries no snapshot, transaction, path or lease.

The 16-byte header holds ASCII `CLLR`, kind 1 and encoding version 1 (one byte each), header length 16 (u16), body length (u32) and CRC32C (u32). The checksum covers bytes 0–11 followed by the entire body. All fixed-width integers are little-endian. A UUID uses its 16 bytes in canonical UUID order. The table format version and feature requirements evolve independently of this encoding version.

The body starts with the table UUID and five u32 values in order — format version, current schema ID, last column ID, default partition spec ID and default sort order ID. Sections follow immediately until the exact end of the body. Each section has a u16 tag, a byte length and a payload. The high tag bit marks a required section. The low 15 bits are strictly increasing nonzero IDs. All known v1 sections set the high bit. Omit section 6 when TTL is absent. Encode all other sections, even empty collections.

Lengths and element counts use shortest-form unsigned LEB128 (u32). Strings contain a byte length followed by UTF-8. Sequences start with their element count. Booleans use one byte, 0 or 1. IDs inside sections use u32. Sets and property keys are ordered by UTF-8 bytes without duplicates.

| ID | Payload |
| --- | --- |
| 1 | Reader feature strings, then writer feature strings, each a sequence |
| 2 | Schemas in version order, each with ID and a sequence of columns (ID, field) |
| 3 | Primary key column IDs in key order |
| 4 | Partition specs, each with ID and a sequence of source column IDs paired with transforms |
| 5 | Sort orders, each with ID and a sequence of (source column ID, descending, nulls first) |
| 6 | Timestamp column ID and retention in milliseconds (u64) |
| 7 | Sequence of property key and value string pairs |

```text
type 0..7    Null Bool Int8 Int16 Int32 Int64 Int128 UInt8
     8..15   UInt16 UInt32 UInt64 Float32 Float64 Decimal128 Date32 Time64
     16..23  Timestamp Interval Uuid Utf8 Binary FixedSizeBinary List Struct
time 0..3    Second Millisecond Microsecond Nanosecond
transform 0..6  Identity Year Month Day Hour Bucket Truncate
```

A field contains its name, nullable flag and type. Type, time unit and transform codes each occupy one byte. Decimal128 adds precision (u8) and scale (i8). Time64 adds a unit. Timestamp adds a unit, a presence flag and the optional timezone string. FixedSizeBinary, Bucket and Truncate add a u32 argument. List adds one nested type and Struct adds a sequence of fields.

Use `TableMetadata::decode_with_config` with the registered baseline when properties are present. Validate overrides together so a valid pair can be restored even if setting the first key alone would fail. Plain `decode` uses an empty registry. Unknown required sections prevent reading. Unknown optional sections permit inspection but block writing and re-encoding. A writer must understand all writer features. Reject malformed lengths, trailing data and invalid metadata before publishing a result.

V1 limits the complete object to 16 MiB, each collection to 65,536 entries and nested types to 64 levels including the root. New sections use IDs above 7. Validate the original metadata before deriving a replacement from its known fields.

<a id="manifest-root"></a>
### File numbers and manifest root

M2.1b-1 implements [file identity and range allocation](../../../crates/brew-cellar/src/data_file.rs) and the [in-memory manifest](../../../crates/brew-cellar/src/manifest.rs). M2.2c-2 adds in-memory reads of encoded leaves. M2.2d adds checkpoint encoding and recovery. Catalog persistence, on-demand storage I/O and PK reads belong to later slices.

- **Allocation.** The Catalog stores each table’s greatest allocated number `h`, initially zero. `FileSeqRange::reserve` checks a positive `count` and addition overflow. The persistence callback advances the bound from `h` to `h + count` conditionally. Only after confirmed success may concurrent writers consume nonzero u64 values in `(h, h + count]` via `try_next()`. A range of 4096 is illustrative. Refresh and retry on conflict. Abandon ambiguous reservations because observing the new bound cannot prove ownership.
- **Recovery.** Managed tables use a conditional Ledger transaction. Standalone tables use a lease-checked Head CAS. Reservation is independent of data transactions. Abort, snapshot rollback and generation changes must preserve the bound. Restart and takeover discard unused numbers and reserve anew. Fenced writers lose publication rights. Gaps and out-of-order commits are legal. Never recycle numbers. Fail on exhaustion.
- **Path.** `FileSeq::relative_path()` resolves `format!("data/{:04x}/{:016x}.vortex", id >> 16, id)` under the table root. The shard has at least four hex digits. File identity is independent of row visibility `seq` and publication order `commit`. No persistent FileDirectory is required.
- **Manifest.** `ManifestRoot` follows a two-level AMT layout. The root holds inline files and references immutable leaves clustered by partition spec version, partition values and file number. Versions share unchanged leaves. A root bitmap masks file entries by their original position in each leaf. Row DVs still address rows or keys. Reclustering collects only live entries and assigns fresh positions while preserving file numbers, data paths and PK SSTs. Older roots retain their original masks.
- **Reading a snapshot.** `ManifestRoot::files()` and `files_for_partition()` yield a borrowed `DataFileRef` for each live entry. Numeric accessors read the requested field and `partition()` borrows nullable byte slices. Call `to_owned()` to keep a `DataFile` past the snapshot lifetime. Partition lookup binary-searches sorted batches by spec ID and opaque bytes and checks the inline tail separately. The ordering carries no SQL semantics.
- **Changes.** `with_changes` applies additions and removals. Explicit `recluster` rebuilds leaves from live entries and can fail when regrouping exceeds a leaf budget. The previous snapshot remains valid. The reservation protocol prevents historical file number reuse.

<a id="table-state"></a>
### 3.1 Single-table commits and deterministic replay

M2.1b-2 defines [Action and Commit](../../../crates/brew-cellar/src/commit.rs) together. An `Action` describes one logical change. A `Commit` binds a nonempty set of changes to a table ID, commit number, transaction ID and data sequence high-water mark. The caller supplies the transaction ID. The Catalog resolves uncertain outcomes and deduplicates transactions. Standalone log records may carry lease and encoding details. Managed tables use Ledger directly.

[TableState](../../../crates/brew-cellar/src/table_state.rs) starts with validated metadata, an initial generation, an empty manifest and both counters at zero. Each `state.apply(&commit)` accepts only the next commit number for the same table. It returns a new state without I/O. Failure leaves the original intact. The Catalog separately owns the file reservation high-water mark.

| Action | Rule |
| --- | --- |
| `SetMetadata` | Optional, once and first. Preserve table identity, primary key, schema history, partition specs and sort orders. Validate new files against the resulting definition. Metadata alone preserves the sequence bound. |
| `AddFiles` | New files belong to the current generation. All row sequences exceed the old bound. The new bound equals the largest added sequence. |
| `RemoveFiles` | Logical removal of live files advances the data sequence bound. Removed numbers cannot be reused. |
| `ReplaceFiles` | Each replacement group inherits the aggregate minimum and maximum sequences of its own live inputs. Multiple groups may coexist. Exclude logical additions and removals. Maintenance preserves the bound (I9). |

Writers use `apply_for_write` to check required writer features on both existing and proposed definitions. Publish the candidate to readers only after Catalog confirmation. Historical `apply` and `replay` enforce structural and transition rules while preserving unknown writer-only features. Decoders must reject unknown formats, required reader features and uninterpretable Actions (I11).

`checkpoint()` returns a `TableState` at the same commit, sharing the metadata and manifest root. Explicit `recluster()` repacks only the live file metadata. For valid histories, replay from genesis through n must equal a logical checkpoint at k followed by commits k+1 through n (I8). Compare live metadata by file number independent of leaf boundaries, entry order and mask layout. Standalone suffixes come from listed batches and the Head window. The next section covers future durable storage.

#### Commit v1 encoding

M2.2b encodes one table commit as a `CLLR` object of kind 2. The same 16-byte header, checksum, UUID byte order and little-endian fixed integers apply as for TableMetadata. The 52-byte body prefix holds the table UUID, commit number (u64), Cellar transaction UUID, sequence high-water mark (i64) and action count (u32). All commits participating in the same multi-table transaction share one UUID. The catalog owns the atomic decision.

Every action starts with kind (u16), version (u8, 1), flags (u8) and payload byte length (u32). Preserve action and file order. Reject unknown kinds, versions, reserved flags and trailing bytes. Length framing cannot make an unknown operation safe to skip.

| Kind | Action | Payload |
| --- | --- | --- |
| 1 | SetMetadata | One complete TableMetadata object, including its checksum. Use `Commit::decode_with_config` to restore registered table properties. |
| 2 | AddFiles | One added group |
| 3 | RemoveFiles | One removed group |
| 4 | ReplaceFiles | One removed group followed by one added group. Keep each replacement in its own action. |

Each group starts with a nonzero count. Within groups, integers use shortest-form unsigned LEB128. Counts, lengths and schema, partition spec and sort order IDs use u32. Other file values use u64. A removed group contains only file numbers after its count. An added group writes any shared tuple and shared partition, then one row per file. Each row contains file number, row count, byte size, minimum and maximum sequence, then any unshared tuple and partition. The tuple contains generation, schema, partition spec and sort order IDs. A partition starts with its field count. Each value uses length plus one and the raw bytes. Zero denotes NULL and one denotes a present empty value.

The flag choice is canonical. Flags apply only to groups of at least two files. Bits 0 and 1 select delta coding for strictly increasing removed and added numbers respectively. The first number is absolute. Subsequent positive deltas must fit without wrapping. Unordered groups retain absolute numbers. Bits 2 and 3 independently move identical tuples and identical partitions to the added group header. Single-file groups omit all optimizations.

The object limit is 16 MiB. A commit allows up to 65,536 actions and 65,536 file references in total, counting both sides of each replacement. Expanded partitions have a separate 16 MiB budget across actions, counting 24 bytes per component plus its data for every file even when shared on disk. This bounds expansion before cloning shared values. Decoding cannot establish which input files were live or what bounds they carried. [Replay tests](../../../crates/brew-cellar/tests/table_state.rs) check these transitions against the original state after decoding.

### 3.2 Manifest checkpoints and recovery

1. **Deltas.** Committed Actions describe additions, removals and replacements directly. Standalone tables replay §3.1 and log small commits between checkpoints. BrewCatalog publishes the same logical state in Ledger for managed tables without a second object log.
2. **Publication.** A standalone writer pins a committed version, writes new leaves under `manifests/<uuidv7>` and reuses leaves still referenced by that version. It then writes `checkpoints/<commit>` with the manifest root, remaining table state and attempt evidence. The root stores inline entries, leaf references, invalidation masks, partition summaries, lengths and digests. A lease-checked Head CAS publishes the floor and root digest while preserving later log records. Failed candidates stay invisible. Scattered removals can update only the masks. Each checkpoint still writes a root and reclustering may write new leaves.
3. **Recovery.** The first two standalone cold-open rounds restore the root and deltas. Lazy reads must account for both committed deltas and root masks at the same version. Skip only leaves proven irrelevant and read conservatively when summaries are missing. Validate identity, length, checksum and mask bounds for the root and each accessed leaf. Fail on missing, corrupt or inconsistent references. GC must traverse all relevant leaves for reachability.

### 3.3 Target state including later milestones

| State collection | Key fields & Actions | Semantics and invariants |
| --- | --- | --- |
| **Table definition and state** | `table_id`, Schema Blob Ref, PK & `on_conflict` config, relative table root `tables/<slug>-<uuidv7>`, current generation ID, `seq` high-water mark, `PartitionSpec`, `SortOrder`, `TtlSpec`, Global Dictionary manifest (`CreateTable`/`SetSchema`/`SetConfig`/`SetCurrentGeneration`/`DropTable`/`AdvanceSeq`) | All mutations guarded; `AdvanceSeq` moves strictly forward; table-level `SetConfig` directly reuses `brew-common::config`'s `ConfigField`/`ConfigExtension` (accepting only `table_overridable == true` fields as sparse `TableConfigOverrides`) |
| **Live Files** | `DataFile` in the manifest: compact intra-table `FileSeq`, generation, rows, bytes, `min_seq`/`max_seq`, `partition` tag, `partition_spec_id`, `sort_order_id`, `schema_id`, digest, optional write **ETag** (verified via `If-Match` on reads by default), Vortex footer stats (`DataFile.stats`), and `sketch_pending` flag (`AddFiles`/`AddFilesFrom`/`RemoveFiles`/`ReplaceFiles`) | Stats live and depart with `DataFile`; readers write nothing. Derive paths from file numbers |
| **File Groups** | Protected generations with per-group delete fences (`SetGroup`/`RemoveGroups`) | Isolates keyed writes/upserts; merged by Bake |
| **Deletion Vectors** | Path (object key or `inline:<uuid>`), kind (Key or Position), target file for position deletes, `seq`, `reinsert_seq`, count, bytes (`AddDeleteFiles`/`AddInlineDeleteFiles`/`RemoveDeleteFiles`) | `AddInlineDeleteFiles` exclusively for `<= 4 KiB` inline sets; valid rows require `row_seq > 0`, multi-DV pruning selects max `del_seq <= seq_high_water`, and `DeleteKind::Key`/`Position` both hide `row_seq <= del_seq` (aligned with `query-engine.md`); pruned only under strict coverage |
| **Table Stats** | Aggregated column min/max/null counts (inline `ObjRef.inline` up to `8 KiB`, else blob), NDV HLL Sketch blob ref, live row count, and `exact` flag (`SetTableStats`/`ClearTableStats`) + `unsketched` file set (`MarkUnsketched`) | Cleared in the same record as invalidating schema changes |
| **Full-Table PK LSM-SST (`primary_key_lsm_v1`)** | L0/L1+ `SortedRun` lists and immutable SST entries (`file_id`, path `index/pk/<file_id>.sst`, `lsm_level`, `min_key`/`max_key`, `entry_count`, bytes, `max_seq`) hosted in Head Log & manifest checkpoints via `AddPkSst` / `ReplacePkSstRuns` / `RemovePkSst` | **Retains in-house 4 KiB-aligned PK LSM-SST** (not replaced by lightweight PK blobs or `_lookup_index`); displaced SSTs auto-retire into `retired` for 3-part GC after `T` |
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

Keyed tables declare `primary_key_lsm_v1`. Cellar manages the 4 KiB-aligned full-table PK LSM-SST via `AddPkSst`, `ReplacePkSstRuns` and `RemovePkSst`. The index, manifest and row DVs share atomic publication and GC rules.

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
   - **Compact `PkLocatorValue`:** `{ op: Put(1) | Delete(2), file_seq: FileSeq(u64), row_idx: u32, seq: SequenceNumber(i64) }`, driving snapshot visibility by per-table `seq`. Derive paths directly from file numbers.
3. **L0 / L1+ levels, independent Index Compaction, and `batch_lookup` / `batch_fetch`:**
   - **L0 / L1+ structure:** L0 allows multiple key-overlapping `SortedRun`s (each keyed commit or Mem-tier Checkpoint appends an L0 SST via `AddPkSst` in the same record as its data files). Reaching `pk_l0_compaction_trigger` (default `4`) or L1+ level byte budgets triggers independent **Index Compaction**, merging target SSTs into non-overlapping L1+ SSTs published atomically via `ReplacePkSstRuns` (**zero `.vortex` data file rewrites**).
   - **Safe tombstone reclamation:** A `PkEntryOp::Delete` tombstone is physically dropped only when BOTH ① `tombstone.seq <= safe_prune_seq` (strictly respecting `inline_rows_floor`, pruned floor, and unresolved `Prepare` Cutoff Cap) AND ② the merge targets the bottommost level (or no deeper SST has an overlapping `[min_key, max_key]` range).
   - **`batch_lookup` & `batch_fetch`:** Accepts unsorted/duplicate/missing primary keys, deduplicates and sorts them, probes transaction private buffers and Mem-tier first, then searches `TableState`'s L0 → L1+ runs (at most 1 candidate SST per L1+ level via `min_key`/`max_key` binary search, taking the newest entry with `seq <= snapshot_seq`; `Delete` stops lookup). Groups hits by `(FileSeq ascending, RowIdx ascending)` for sequential `VortexReader` part/block fetches and restores input order/duplicates while keeping physical coordinates strictly encapsulated inside `brew-cellar`.
   - **Optional secondary skipping segments:** Accelerated skipping segments such as 64-bit `3-gram` text signatures live under `data/<table_id>/index/sec/<index_id>/<file_id>.idx` as optional `TableState` entries with full-scan fallback when absent.

#### Consistency between PK lookup and scans

- Pin one Snapshot for a full-key lookup. Resolve the private write set, Mem-tier and corresponding tombstones before consulting that version’s authoritative PK index. The latest visible `Delete` returns absent. A `Put` resolves directly to a path and row without reading manifests or row DVs. Ordinary scans still prune manifests and filter DVs. Only a complete index covering the pinned version qualifies.
- Inserts and updates publish `Put` and invalidate superseded positions for scans. Predicate deletes, TTL and whole-file or partition removal must enumerate affected live keys, recheck concurrent changes and atomically publish tombstones with scan-side changes. Reject publication if this cannot be maintained. Data compaction relocates only keys still pointing at their original positions, preserves logical versions and gives relocated pointers precedence in the new snapshot. Older snapshots retain old SSTs and files.
- Generic Vortex footer metadata carries `cellar.schema_id` and `cellar.file_seq`. The physical schema carries stable field IDs. Cellar resolves historical and target schemas in the pinned Snapshot by `ColumnId` and applies §5.2 defaults and widenings. Verify file identity, footer checksum, schema and row bounds. Missing, corrupt or mismatched data is an error and must never produce a key miss.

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
2. **Protect shared leaves.** Verify the BLAKE3 digest of `checkpoints/<floor>` against `head.floor_checkpoint` before collection. Delete covered batches and spills only after the safety interval. Traverse the current root, retained versions, protected generations and unresolved prepares. Retire only unreachable older roots and leaves, rechecking concurrent publication. Stop on uncertain reachability. Ledger reclaims managed metadata under the same version retention rules.

#### Part 2: Retired data files, Deletion Vectors, blobs, and replaced generation deltas

1. **Per-file retirement:** `apply` automatically adds every data file, DV, primary-key LSM-SST (`index/pk/*.sst`), secondary index segment, and blob leaving the live set into `state.retired` (with byte size), persisted in Checkpoints; files carried across generations remain live and never retire.
2. **Timed batched deletion by exact name (zero prefix deletes):** The sweep starts an in-memory timer upon first observing each retired key and waits **`T + T/12`** (`1 h + 5 min`, absorbing host clock-rate differences so replicas stopping at `T` from GET send never hit a deleted file and instead report `QueryExpired`). Once elapsed—and verified unreferenced by live state, unresolved `Prepare`s, or restore points—files delete by exact name in batches (up to **250 keys/batch**), followed by committing `ForgetRetired` (cascading `ForgetGenerations` for expired replaced generation deltas).
3. **Early local cache release pinned by `commit`:** Local `BufferManager` caches need not wait `T` to release retired file blocks. Each table tracks the `commit = c` at which `retired` last changed, and each scan/view pins its read `commit`; once no active pin sits below `c` (or unstamped), local cached blocks release immediately without altering physical deletion at `T`.
4. **Table drop cleanup:** Dropping writes a `dropped` marker and conditionally unregisters the table from `catalog/` (guarded on the registry still naming that folder), deleting the folder in batches after `T + T/12`. If the dropping instance stops, a later catalog open deletes the folder once `registry_head.LastModified - dropped.LastModified > 1 h`.

#### Part 3: Orphan sweep and unfinished multipart upload abort

1. **Retire—never delete directly:** Periodically (once on open, then at most every **15 min** per table), the orphan sweep `LIST`s the table data and manifest leaf prefixes—the only listing in normal operation. An object is judged orphaned only if ① absent from live state and `retired`, ② absent from this process's `UncommittedFiles`, and ③ store-clock age **`head.LastModified - obj.LastModified > 1 h`**. The sweep **never deletes directly**; it commits a lease-fenced **`RetireFiles`** record (which fails harmlessly if this writer was fenced), handing deletion to Part 2 after `T`.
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

Protocol constants (`H = 128 KiB`, `B = 64 KiB`, `K = 64`, `R = 32 KiB` / `16 KiB` spill, `newest_payload <= 4 MiB`, batch index max `1,024`, checkpoint cadence `8` / backpressure `32`, log retention `10 min`, `T = 1 h`, `S = 1 s`, `G = 10 s`, Evidence Horizon `1 h`, Lease `30 s`, `INLINE_DELETES_MAX_BYTES = 4 KiB`, `INLINE_TABLE_STATS_MAX_BYTES = 8 KiB`, `DELETION_VECTOR_RECLAIM_TRIGGER = 64`) are fixed protocol invariants (see [ledger-txn.md](ledger-txn.md) Section 4.2). Tunable parameters for `brew-vortex` and Cellar maintenance (table-scoped fields declare `table_overridable = true` in `brew-common::config` so table-level `SetConfig` Actions reuse sparse `TableConfigOverrides` directly and reject non-overridable fields):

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
| 3 | **Ranges and manifest checkpoints** | Concurrent allocation, conflicts, ambiguity, restart, takeover, overflow, scattered deletes, reclustering, corrupt references, shared-leaf GC and PK lookup against scans | No reuse or overwrite. Preserve old versions and reject corruption. Count I/O to verify full-key probes skip manifests and DVs across TTL, concurrent relocation and schema changes |
| 4 | **Mem-tier Seal & Checkpoint atomicity (Invariant I16)** | Inject process kills between Seal and Checkpoint flush comparing single-record (register generation + clear shadow) vs. two-commit negative control; test post-capture `seq` reservation control | Single-record recovery yields exact 1 copy per key (zero duplicates, zero loss); split-commit control reproduces duplicate keys; post-capture reservation control reproduces shadow resurrecting deleted key |
| 5 | **Deletion Vector merging, `<= 4 KiB` inlining, concurrent load & coverage** | Verify `<= 4 KiB` sets emit `AddInlineDeleteFiles` (refused by older builds), multi-segment deletes merge into `delete_sequence` `delete_<uuidv7>.arrow`, parallel cold open (64/8), 64-DV rewrite trigger, and `inline_rows_floor`/pruned-floor/`Prepare` cutoff caps | All coverage bounds hold; short DV read fails explicitly; negative control omitting `inline_rows_floor` resurrects deleted inline rows |
| 6 | **Full-table PK LSM-SST (4 KiB aligned + Bloom zero-page read + cross-partition update + independent Index Compaction), Schema/Partition/Sort evolution & explicit TTL** | Write 1M cross-day keyed rows triggering L0→L1+ Index Compaction: ① issue 10,000 missing-key lookups measuring Data Block I/O; ② test cross-day duplicate insert and cross-day PK migration; ③ verify `batch_lookup`/`batch_fetch` vs. full scan and old SST retirement after `T`; ④ test `initial_default`/`write_default`/drop-recreate/single-table multi-partition writes and batched TTL vs. rescuing updates and late inserts | All SSTs strictly 4 KiB aligned; near-zero Data Block I/O on misses (< 1% FP); cross-day duplicate insert fails with `ConstraintViolation`; cross-day migration commits in 1 record with exact 1 live row per view; Index Compaction writes `0` `.vortex` bytes; TTL never deletes rescued or unselected late rows |
| 7 | **In-place `ReplaceFiles`, horizontal/vertical compaction & manual `REWRITE`** | Race `ReplaceFiles` against appends/position deletes/key deletes/overwrites; run manual `REWRITE` across evolved Schema/Partition/Sort; verify full compaction single-record stats/HLL replacement | Races return `ApplyError::Lost` cleanly without stopping the log; keyed tables commit without holding write locks across I/O; stats and `sketch_pending` converge cleanly |
| 8 | **3-part reader-write-nothing GC & `commit`-pinned early cache eviction** | ① Log below `floor` after `10 min` with fenced-writer checkpoint recreation (`floor_checkpoint` defense); ② Retired files after `T + T/12` batched delete + `commit`-pinned early cache eviction; ③ Orphan `RetireFiles` (with fenced-writer safety) + multipart abort; ④ `dropped` marker cleanup across restarts | Zero reader writes; zero missing files within `T - max(S, G)`; expired queries return `QueryExpired`; zero leaked orphans or prematurely deleted uploads |
| 9 | **Global Dictionary & mixed coverage** | Mix `global_dictionary_v1` files, local dictionaries, Mem-tier rows, and DV deletes; interleave concurrent dictionary extensions while holding snapshots within `T`; inject missing dictionary blob | Filters, grouping, `DISTINCT`, and joins match full-decode results; concurrent extensions never reuse conflicting codes; old blobs survive `T`; missing blobs fail explicitly |
