# Scan

## 5.1 Sources

A physical [TableScan](../../../crates/brew-physical-planner/src/operators/table_scan/mod.rs) describes the selected source. The [vectorized builder](../../../crates/brew-exec-vectorized/src/build/table_scan.rs) binds query resources. A [catalog scan](../../../crates/brew-exec-vectorized/src/scan/source.rs) can exploit storage metadata. [File scans](../../../crates/brew-storage-file/src/scan.rs) implement the [scanner contract](../../../crates/brew-storage/src/table_scanner.rs) over format readers. Each execution opens fresh cursors. See [table functions and scans](../functions/34-table-functions-and-scans.md).

## 5.2 Storage boundary

A catalog table supplies projected columns, statistics, graph relationships and row-access capabilities. Native reads preserve supported packed, dictionary, run and compressed-string representations. Parquet uses its page-decoding interfaces. CSV scans parse records into vectors. [Catalog](../../../crates/brew-catalog/src/lib.rs), [native reader](../../../crates/brew-storage-cask/src/lib.rs), [Parquet](../../../crates/brew-formats/src/parquet/mod.rs), [CSV](../../../crates/brew-formats/src/csv/mod.rs)

Native file layout, checkpointing and writer details are documented with storage. The engine consumes those capabilities through reader and catalog APIs. [Native layout](../storage/01-file-layout.md), [streaming load](../storage/02-writing-and-checkpoint.md)

## 5.3 Batched I/O

`brew-io::File` exposes positional reads and writes and accepts batches of `Request` values through `submit`. Completions retain request identity, buffers and errors. `RealFilesystem` implements ordinary file access, and the I/O pool can execute queued reads on dedicated workers. `SimFilesystem` supplies controlled failures and completion behavior for tests. [I/O interface](../../../crates/brew-io/src/lib.rs), [submission](../../../crates/brew-io/src/submit.rs), [I/O workers](../../../crates/brew-io/src/pool.rs), [simulation](../../../crates/brew-io/src/sim.rs)

Parquet groups reads for projected column chunks. Native storage has mapped and cached read paths. Their I/O and ownership costs depend on the path. The execution driver currently reports `Progress::Blocked` as an error, so batched I/O alone does not provide task suspension and resumption. [Parquet chunk reads](../../../crates/brew-formats/src/parquet/chunk.rs), [native pages](../../../crates/brew-storage-cask/src/lib.rs), [driver progress handling](../../../crates/brew-pipeline/src/serial.rs)

## 5.4 Native pages

The native reader retains small indexes independently of larger payload pages. `PagePool` applies a byte budget above each column's retained-page floor and uses a second-chance clock when reclaiming pages. Reader state can retain decoded forms and parent columns that later reads reuse. Last-statement handling records the table and column pairs read more than once, so the reader retains decoded parts for those repeated columns. [PagePool and reader caches](../../../crates/brew-storage-cask/src/lib.rs), [table-specific retention](../perf/96-holding-by-table.md)

## 5.5 File predicates

Parquet tests use metadata ranges and supported predicates to exclude row groups or pages before decoding. Native tests can use per-part ranges, exact keys, encoded comparisons and text summaries. Every skipped region must be justified by a conservative test. Surviving rows still run the remaining predicate. [Parquet tests](../../../crates/brew-formats/src/parquet/reader.rs), [native zones](../../../crates/brew-storage-cask/src/zones.rs), [predicate construction](../../../crates/brew-exec-vectorized/src/scan/source.rs)

## 5.6 Projection and selective reads

Column pruning determines which columns the scan reads. A selective predicate or runtime key restriction can identify surviving rows before other columns are fetched. Native readers expose row gathers and packed access so a narrow selection can avoid decoding an entire part. The scan chooses between contiguous and sparse access according to the shape it can use. [Projection pruning](../../../crates/brew-logical-planner/src/optimizer/columns.rs), [native selection](../../../crates/brew-storage-cask/src/lib.rs), [scan decisions](../../../crates/brew-exec-vectorized/src/scan/source.rs)

The useful byte count is data actually requested and decoded for a projection. Raw file size, page-cache residency and scan output rows answer different resource questions. [Measurement](13-measurement.md#135-bytes)

## 5.7 Late materialization

For eligible TopN plans, the optimizer retains sort keys, filter columns and a physical row number, and inserts a fetch after the row count has been reduced. The fetch retrieves remaining columns at those positions. Graph link reads can also defer parent columns until child rows are known. [Late materialization](../../../crates/brew-logical-planner/src/optimizer/late.rs), [fetch](../../../crates/brew-physical-planner/src/operators/fetch/stream.rs), [link joins](../../../crates/brew-physical-planner/src/operators/link_join/stream.rs)

## 5.8 Encoded predicates and graph restrictions

Native scans compare packed numeric codes and use dictionary or FSST paths for text tests. Gram summaries can reject candidates before an exact text test. Join runtime filters contribute ranges, key sets or row positions. Dense restrictions can stay as key bitmaps, while sparse eligible restrictions can be enumerated through adjacency. [Predicate kernels](../../../crates/brew-expr/src/predicate/compare.rs), [native text tests](../../../crates/brew-storage-cask/src/lib.rs), [runtime filters](../../../crates/brew-physical-planner/src/operators/join/sideways.rs), [scan reduction](../../../crates/brew-exec-vectorized/src/scan/source.rs)

## 5.9 Morsels and validation

A native source can group part ranges into morsels after pruning. Parquet work follows row groups, while CSV exposes split-reading support. Morsel sizing considers available threads and pipeline row cost. Vector width bounds each emitted chunk independently. [Source scheduling](../../../crates/brew-exec-vectorized/src/scan/source.rs), [CSV splits](../../../crates/brew-formats/src/csv/scan.rs), [pipeline widths](../../../crates/brew-pipeline/src/pipeline.rs)

Reader tests cover malformed input, projected reads, short reads, encoding combinations and injected I/O failures. [Parquet corpus](../../../crates/brew-formats/tests/parquet_corpus.rs), [Parquet failure tests](../../../crates/brew-formats/tests/parquet_faults.rs), [native reader tests](../../../crates/brew-storage-cask/src/lib.rs)
