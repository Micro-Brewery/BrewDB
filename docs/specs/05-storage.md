# Storage: current format and interfaces

The detailed current design is consolidated under [storage](storage/00-README.md), checked against `fd14a363556c3864f4e493d50b132611ba461e3e` on 18 November 2026. This parent chapter summarizes its boundaries. Earlier size projections and experimental results remain [historical evidence](perf/storage/00-README.md).

## 5.1 Own format and compatibility

`brew-native` implements brewdb's own columnar database snapshot format. It is not a DuckDB file-layout implementation. `brew-duckdb-format` remains a scaffold in this checkout, so full-fidelity DuckDB database import/export and in-place attach must not be described as implemented. [Native implementation](../../crates/brew-native/src/lib.rs), [compatibility module](../../crates/brew-duckdb-format/src/lib.rs)

SQL compatibility, external Parquet reading and native file compatibility are separate surfaces. A query accepted through compatible SQL does not establish binary file interoperability. The operating boundary is one process per database file, with transaction concurrency coordinated inside that process.

## 5.2 File layout and publication

The writer emits format 31 and the reader explicitly accepts formats 22 through 31. The 80-byte header holds two generation slots naming committed catalogs. Pages and directories are written and synced before the alternate slot is published and synced.

A top-level catalog names multiple tables and their lazy table directories. The current format is not the old proposal for two 4 KiB roots and exponential block size classes. Unknown required layouts are rejected. [Layout and checksums](storage/01-file-layout.md)

## 5.3 Parts, columns and pruning

Native stripes group up to 64 recorded parts and store each column's part payloads together. A per-column index provides finer locations. Current vectors hold up to 8,192 rows; part row counts are recorded rather than inferred from the earlier 1,024-value tile proposal.

Projected scans avoid unrelated columns. Stripe bounds, part ranges and applicable membership structures can avoid irrelevant row ranges. Retained ranges still need exact predicate evaluation. Exact summary answers require their own proof and visibility checks. [Reading](storage/03-reading-and-cache.md), [statistics](storage/05-statistics-and-certificates.md)

## 5.4 Types, encodings and dictionary domains

The writer uses admitted scalar encodings and stable global dictionaries where appropriate. Dictionary identity must survive slicing and grouping before codes can be compared. Growth policy can demote columns, so a dictionary need not cover every later row.

Nested types and VARIANT persist as row byte strings in variable-length columns. Independent nested child pages and typed VARIANT shredding are not implemented by that path. General cross-column recomputation and shared-codec proposals need concrete encoder/decoder support before being claimed as native layout. [Encoding contract](storage/04-encoding-and-dictionaries.md)

## 5.5 Buffers and memory

Native readers share a second-chance page pool and reader shelves. Operators charge retained state through the shared memory mechanism where wired. Per-column retention floors, dictionaries, mappings and live results have additional ownership and accounting effects.

Configured cache bytes, accounted operator memory and peak RSS are different measures. A universal pointer-swizzled buffer manager and complete allocator accounting from the earlier proposal are not current implementations. [Resources](storage/10-memory-and-io.md)

## 5.6 Write path

Eligible bulk loads stream chunks to a native sink. Stripe preparation and page encoding happen outside the writer lock where possible; shared dictionary merge and placement have their own stages. The directory preserves logical source order separately from completion order.

A load's working set includes concurrent stripes, global dictionaries, remap state and statistics. Measure those stages rather than assuming streaming alone proves bounded process memory. [Writing and checkpoint](storage/02-writing-and-checkpoint.md)

## 5.7 I/O and external sources

The local I/O layer provides positional access and a blocking worker pool with controlled request coalescing. An io_uring backend, direct I/O and object-store range connector are not established by that interface.

Admitted Parquet reads can use cached native mirrors, enabled by default above a configurable threshold. Direct decoder measurements must record mirror and cache state. [I/O](storage/10-memory-and-io.md), [external files and mirrors](storage/09-external-files-and-mirrors.md)

## 5.8 Transactions and maintenance

The database journal durably records eligible changes between checkpoints in a companion WAL directory. Checkpoint publishes a native log anchor before retiring covered segments. Updates, deletes, mutable/frozen structures and derived statistics have explicit visibility and generation rules.

Native extent reuse waits for slot safety and in-process reader holds. VACUUM, compaction and ordinary extent reuse are distinct operations. Optional graph, postings and projection sections must match their generation and retain safe fallback where applicable. [Recovery and reuse](storage/07-transactions-and-recovery.md), [access structures](storage/08-indexes-and-relationships.md)

Storage validation separates source inspection, local regression, crash injection and performance measurement. Current commands and reporting obligations are in [verification](storage/11-measurement-and-testing.md); unresolved proposals are in [remaining work](storage/12-remaining-work.md).
