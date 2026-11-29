# Storage

This is the consolidated storage design for brewdb `fd14a363556c3864f4e493d50b132611ba461e3e`, workspace version `0.10.16`, checked on 18 November 2026. It replaces the earlier versioned storage proposals with a source-based description of current interfaces and separately identified remaining work.

The native format is brewdb's own single-file columnar snapshot format. `brew-native` owns its persistent pages, catalog and table directories. `brew-storage` supplies mutable and frozen row structures; database integration and the WAL establish transactional durability. Native storage is not DuckDB's file layout: `brew-duckdb-format` is still a scaffold in this checkout. [Native format](../../../crates/brew-native/src/lib.rs), [storage structures](../../../crates/brew-storage/src/lib.rs), [database](../../../crates/brew-engine/src/database.rs), [compatibility scaffold](../../../crates/brew-duckdb-format/src/lib.rs)

## Reading map

| Topic | Document | Implementation |
| --- | --- | --- |
| Versions, granularity and directory | [File layout](01-file-layout.md) | `Catalog`, `Table`, `Stripe`, `Reader` |
| Streaming, preparation and publication | [Writing](02-writing-and-checkpoint.md) | `Writer`, `Preparer`, `NativeSink` |
| Projected scans, sparse reads and caching | [Reading](03-reading-and-cache.md) | `Reader`, `PagePool`, executor source |
| Types, codecs and dictionary identities | [Encoding](04-encoding-and-dictionaries.md) | encoding chooser, global dictionaries, nested codec |
| Bounds, summaries, ordering and proof | [Statistics](05-statistics-and-certificates.md) | `Range`, native stats, `Stat<T>` |
| Positions, TopN and deferred payload | [Late materialization](06-late-materialization.md) | late rewrite, fetch, native selection |
| WAL, visibility and extent reuse | [Durability](07-transactions-and-recovery.md) | journal, log, delete vectors, free extents |
| Graph, postings and projections | [Access structures](08-indexes-and-relationships.md) | native sections and key indexes |
| External sources and native mirrors | [Parquet and mirrors](09-external-files-and-mirrors.md) | mirror catalog, builder and config |
| Memory accounting, I/O and mappings | [Resources](10-memory-and-io.md) | memory budget, page pool, I/O pool |
| Correctness and benchmark configuration | [Verification](11-measurement-and-testing.md) | regression workflow and querybrew |
| Coverage and open design work | [Remaining work](12-remaining-work.md) | explicit limits and exit evidence |

## Current format facts

The writer uses numeric format 31; the reader explicitly accepts formats 22 through 31. The magic remains `BREWNV10`, so its suffix is not the numeric format. The header is 80 bytes and holds two directory-generation slots. The top-level catalog names tables; table directories are opened lazily.

Native stripes group up to 64 appended parts. Current execution vectors hold up to 8,192 rows; the hot/frozen stripe directory uses 524,288-row stripes, while MemoryTable retains 122,880-row groups. Native part row counts are recorded rather than inferred from a universal 1,024-row size. These units must not be confused with Parquet row groups or the old proposed fixed native blocks. [Constants and serialization](../../../crates/brew-native/src/lib.rs), [vector width](../../../crates/brew-vector/src/vector.rs), [delete-vector granularity](../../../crates/brew-storage/src/deletes.rs), [memory groups](../../../crates/brew-storage/src/memory.rs)

## Contract and boundaries

Read only required columns where the access path permits it. Preserve encoded representations when consumers can use them. Validate structural metadata and checksums before interpreting bytes. A missing optional optimization retains an ordinary execution path; corruption of required table data is an error.

Exact answers and pruning require evidence valid for the statement's snapshot. Bounds and Bloom-like membership can reject impossible matches without becoming approximate SQL answers. Derived structures need their own generation and coverage checks.

A file can commit all table-directory changes through one catalog slot while transaction commits also depend on the journal. A native snapshot plus a WAL directory is not a claim that every durable write lives in one filesystem object.

## Evidence and ownership

The earlier full-scale investigations, counterexamples and corrections are retained under [historical storage evidence](../perf/storage/00-README.md), with their original measurement conditions. Their timings and file versions are not current baselines. New measurements use [the current runner](../15-brewdb-bench.md#current-runner).

[Engine](../engine/00-README.md) owns execution, [planner](../planner/00-README.md) owns rewrite and fact consumption, and [stats](../stats/00-README.md) and [graph](../graph/00-README.md) elaborate optional structures. This storage account links those interfaces without promoting dated proposals into implementation claims.
