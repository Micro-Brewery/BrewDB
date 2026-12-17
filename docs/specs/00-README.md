# BrewDB specifications

## Current project

BrewDB is a single-node analytical database with a Rust embedding API, a C interface, the `brew` shell and a PostgreSQL protocol server. It stores native data in Cask. DuckDB SQL compatibility, access to Parquet files and support for DuckDB database files are separate questions. The [native reader](../../crates/brew-storage-cask/src/lib.rs) reads BrewDB snapshots.

This guide follows the 0.12.17 source tree at `467d7f2`. Start with [architecture](04-architecture.md) for the path of a statement, [package layout](18-package-layout.md) for ownership and [configuration](36-configuration.md) for settings. The [workspace manifest](../../Cargo.toml) and [layer rules](../../xtask/layers.toml) define the package inventory and allowed dependencies.

## Implementation guides

| If you are changing | Start here | Follow through to |
| --- | --- | --- |
| Parsing or binding | [DuckDB grammar](20-the-grammar.md), [front end](planner/01-the-front-end.md) | [Logical operators](33-logical-operator-contract.md), [bound expressions](29-bound-expressions.md) |
| Function selection and execution | [Registry](22-function-registry.md), [call contracts](30-function-contracts.md) | [Shared computation](23-common-computation.md), [numeric](24-scalar-numeric-functions.md), [context](25-scalar-context-functions.md), [nested](26-nested-functions.md), [aggregate](27-aggregate-functions.md) and [window](28-window-functions.md) functions |
| Rewrites or physical choices | [Planner](planner/00-README.md), [physical planning](planner/10-physical-planning.md) | [Scan, filter and project](31-physical-scan-filter-project.md), [executable operators](32-physical-operator-contract.md) |
| Running a query | [Execution engine](engine/00-README.md), [expressions and compiler tiers](engine/04-expressions.md) | [Pipeline scheduling](engine/10-scheduler.md), [grouping sets](engine/14-grouping-sets.md), [metrics](engine/13-measurement.md) |
| Reading and writing | [Storage overview](05-storage.md), [storage details](storage/00-README.md) | [Table functions and COPY](34-table-functions-and-scans.md), [Insert and Appender](35-insert.md), [transactions and recovery](storage/07-transactions-and-recovery.md) |

## Validation and measurements

- Put SQL regressions in [tests/slt](../../tests/README.md). [Testing](16-testing.md#161-layers) covers Rust integration and unit test boundaries. Use the [repository instructions](../../AGENTS.md) for the required PR checks.
- [Compatibility integration](14-brewdb-compat.md#current-harness-integration) explains how this checkout runs [brewdb-testing](https://code.fineres.com/users/wenlong/repos/brewdb-testing/browse). The [DuckDB grammar pin](../../crates/brew-parser-duckdb/grammar/VENDOR) and the [test harness revision](../../tests/Cargo.toml) identify different inputs.
- [Benchmark integration](15-brewdb-bench.md#current-runner) gives the current [querybrew](https://code.fineres.com/users/wenlong/repos/querybrew/browse) commands. [Baselines](03-baselines.md), [raw baseline data](baselines/querybrew-2026-11-03.json) and [performance investigations](perf/README.md) describe the recorded revisions, machines and settings. Historical issue numbers may refer to earlier repositories.

## Design history

These documents explain earlier decisions and research. Use the implementation guides above to check what shipped. In particular, the performance targets, proposed compatibility levels, milestone checklists and historical crate layouts describe goals or earlier versions.

| Topic | Original material | Current reference |
| --- | --- | --- |
| Goals and planning | [Rationale](00-design-context.md), [research](01-research-2026.md), [targets](02-the-goal.md), [milestones](17-milestones.md), [open questions](19-open-questions.md) | [Measurement rules](15-brewdb-bench.md#151-reporting-rules) |
| Representation and storage | [Compression](06-compression.md), [transactions](11-transactions.md), [graph](graph/00-README.md), [statistics](stats/00-README.md) | [Encoding](storage/04-encoding-and-dictionaries.md), [certificates](storage/05-statistics-and-certificates.md), [relationships](storage/08-indexes-and-relationships.md) |
| Planning and execution | [Execution](07-execution.md), [code generation](08-codegen.md), [compiler series](compiler/00-README.md), [optimizer](09-optimizer.md) | [Pass pipeline](planner/03-the-pass-pipeline.md), [pipeline lowering](planner/16-pipeline-program.md) |
| Clients and compatibility | [SQL and types](10-sql-and-types.md), [compatibility targets](12-duckdb-compat.md), [ecosystem](13-ecosystem.md), [SQL work plan](sql/duckdb/00-README.md) | [Harness and corpus](14-brewdb-compat.md#current-harness-integration), [file access](34-table-functions-and-scans.md) |
| Benchmark design | [TPC-H series](bench/tpc-h/00-README.md) | [Configured suites](15-brewdb-bench.md#current-runner) |
