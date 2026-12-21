# BrewDB Product Positioning and Design Goals (L0)

[中文](../../zh/arch/goal.md) · English

BrewDB is an embedded columnar database designed for analytics under sustained writes. The goal is to let applications continuously append rows, update them by primary key, and query the same data with SQL as soon as changes commit, without waiting for a refresh or copying data into another analytics system.

The first release will run inside the application process on a single machine. BrewDB’s own columnar engine will use vectorized execution and multiple CPU cores to accelerate large scans, joins, and aggregations. The aim is to keep interactive queries responsive while complex queries make steady progress.

## Commits and snapshots

- All changes in a transaction take effect atomically. Once a commit succeeds, every new snapshot on any connection to the same engine immediately reflects that commit or a later update.
- Once a long-running query acquires a snapshot, it uses that view of both table definitions and data until it finishes.
- In durable mode, all acknowledged commits must survive a process crash.

## Compatibility and migration

**Analytical SQL.** Priorities include filters, multi-table joins, grouped aggregations, sorting, and subqueries. To help developers assess migration costs, BrewDB will continue to use a pinned version of DuckDB as its SQL reference. Differential tests compare values, column names and types, row order where specified, and error categories. Reports identify differences and gaps in coverage.

**Writes.** SQL and the structured batch API must apply the same rules for type conversion, constraints, conflict handling, and transactions to both appends and updates by primary key. Equivalent writes through either interface must produce the same results and errors and behave identically on commit and rollback.

**Data exchange.** BrewDB will use Apache Arrow to exchange columnar data with external tools. Round-trip tests check column definitions, values, and NULLs for supported types. Conversions at the boundary may require copying data.

**Legacy and external interfaces.** Earlier versions also supported the PostgreSQL dialect and wire protocol and could read CSV and Parquet files. Compatibility claims for the first release require separate tests for SQL statements, driver versions, and sample files in each format. Reusing legacy APIs and opening native database files from earlier releases each require independent verification.

## Performance goals

**Sustained writes and fairness.** Write throughput should remain steady while short and long queries run concurrently, and all three classes of work must keep making progress. For appends only, updates by primary key only, and a mix of both, measure write throughput, P95 and P99 latency for commits and each query class, peak memory, and failure rate. Track wait times and completions over successive intervals for each class. Report results separately when updates concentrate on a few keys. Numerical targets will be set once the hardware and workloads are fixed.

**Single-machine analytics.** Pin a baseline commit on BrewDB’s `main` branch and a candidate commit. Alternate between the two builds in separate single-threaded and multithreaded runs on identical hardware and data with default production settings. Compare median latency and interquartile range for each TPC-H and ClickBench query. A reproducible regression on any query fails the performance criterion, even if the overall score improves.

## Future directions

Future extensions include a standalone service, support for attaching Iceberg-backed databases, distributed execution, and separate compute and storage with S3 as the only external dependency for persistence. Highly concurrent transactions across multiple tables are outside the scope of the first release.

See the [System Architecture (L1)](architecture.md) for details.
