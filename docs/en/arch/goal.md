# BrewDB Product Positioning and Design Goals (L0)

[中文](../../zh/arch/goal.md) · English

BrewDB is designed as a real-time columnar database for general-purpose OLAP and AI agent observability. The first phase focuses on running BrewDB as a standalone database service on a single node.

- **General-purpose OLAP** centers on large scans, joins, and aggregations. BrewDB’s columnar engine will use vectorized execution and multiple CPU cores to keep long reports moving while interactive queries stay responsive.
- **AI agent observability** requires continuous ingestion of traces, spans, and events from model and tool calls while users concurrently query the latest committed data. Users should be able to reconstruct a complete call chain by trace ID and analyze latency percentiles, error rates, token usage, and costs over time windows.

**BrewDB aims to run queries at least ten times as fast as DuckDB on a single node (≥10×) with the same hardware, data, and test conditions. This target is unverified.** TPC-H, ClickBench, and the agent query suite will be evaluated separately.

## Commits and snapshots

- All changes in a transaction take effect atomically. On a single node, once a commit succeeds, every new snapshot on any connection to the same Engine immediately reflects that commit or a later update.
- Once a long-running query acquires a snapshot, it uses that view of both table definitions and data until it finishes.
- In durable mode, the service must recover all acknowledged commits from local storage after a process crash.

## Compatibility and migration

**Analytical SQL.** Priorities include filters, multi-table joins, grouped aggregations, sorting, and subqueries. To help developers assess migration costs, BrewDB will continue to use a pinned version of DuckDB as its SQL reference. Differential tests compare values, column names and types, row order where specified, and error categories. Reports identify differences and gaps in coverage.

**Writes.** SQL and the structured batch API must apply the same rules for type conversion, constraints, conflict handling, and transactions to both appends and updates by primary key. Equivalent writes through either interface must produce the same results and errors and behave identically on commit and rollback.

**Data exchange.** BrewDB will use Apache Arrow to exchange columnar data with external tools. Round-trip tests check column definitions, values, and NULLs for supported types. Conversions at the boundary may require copying data.

**Legacy and external interfaces.** Earlier versions also supported the PostgreSQL dialect and wire protocol and could read CSV and Parquet files. Compatibility claims for the first release require separate tests for SQL statements, driver versions, and sample files in each format. Reusing legacy APIs and opening native database files from earlier releases each require independent verification.

## Sustained writes and performance regressions

Writes, interactive queries, and long reports should all make steady progress under sustained appends, updates by primary key, or a mix of both. Measure write throughput, the delay from ingestion to query visibility, and tail latency for commits and each query class separately.

Independently of the DuckDB target, no TPC-H or ClickBench query may show a reproducible regression against the baseline on BrewDB’s original `main` branch.

## Deployment and extensions

Each service process runs one Engine. Sessions and attached databases share its Runtime. Highly concurrent transactions across multiple tables are outside the scope of the first release.

Distributed execution, Iceberg-backed databases, and separation of compute and storage are possible future extensions.

See the [System Architecture (L1)](architecture.md) for details.
