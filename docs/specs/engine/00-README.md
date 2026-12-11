# Execution engine

These documents describe revision `fd14a363556c3864f4e493d50b132611ba461e3e`, checked on 18 November 2026. The workspace version is `0.10.16`. The newer [grouping-set contract](14-grouping-sets.md) records its own implementation revision and validation. Each topic links to the types and call sites that implement it.

The public execution path starts in `brew::Database`, whose methods forward to brew-engine. Its database module assembles and owns the instance resources; its session module owns connection-local state and cleanup. Existing query, command, transaction and native services retain their direct paths in transitional adapters with [explicit removal owners](../../../crates/brew-engine/src/adapters/README.md). The default engine is `vectorized`. `SET engine = 'compiled'` selects the query compiler for supported plans, with a return to vectorized execution when compilation declines a plan. [Instance ownership](../../../crates/brew-engine/src/database.rs), [session state](../../../crates/brew-engine/src/session.rs), [query execution](../../../crates/brew-engine/src/adapters/query.rs), [engine settings](../../../crates/brew-engine/src/settings.rs)

| Topic | Design | Implementation entry |
| --- | --- | --- |
| Vectors, strings, nulls and selections | [Data plane](03-data-plane.md) | `brew-vector` |
| Prepared expressions and compilation | [Expressions](04-expressions.md) | `prepared.rs`, `fused.rs`, `brew-qc` |
| Native, Parquet and CSV reads | [Scan](05-scan.md) | `source.rs`, `brew-native`, `brew-parquet` |
| Group keys and join lookups | [Hashing](06-hash.md) | `table.rs`, `lookup.rs`, `key.rs` |
| Aggregation and exact summaries | [Aggregation](07-aggregate.md) | `group.rs`, `group_*`, `build.rs` |
| Hash joins, graph links and runtime filters | [Joins](08-join.md) | `join.rs`, `linkjoin.rs`, `siblings.rs` |
| Ordering, TopN and window frames | [Sort and window](09-sort-and-window.md) | `sort.rs`, `topn.rs`, `window.rs` |
| Pipelines, workers, memory and cancellation | [Scheduler](10-scheduler.md) | `brew-pipeline`, `query.rs`, `Memory` |
| Rewrites, estimates and physical choices | [Optimizer](11-optimizer.md) | `brew-optimizer`, `build.rs` |
| Strategy registry and runtime choices | [Adaptivity](12-adaptivity.md) | `brew-seam`, `register.rs` |
| Grouping sets, rollups and grouping masks | [Grouping sets](14-grouping-sets.md) | `grouping_sets.rs`, `tpcds_validate.py` |
| Metrics, correctness and performance checks | [Measurement](13-measurement.md) | `brew-metrics`, `xtask`, querybrew |

A vector holds at most 8,192 rows. Sources divide their work into morsels according to storage and available workers. Operators share immutable configuration and keep mutable state per pipeline instance. A query executes its pipelines in dependency order, with parallelism inside each eligible pipeline. [Vector width](../../../crates/brew-vector/src/vector.rs), [operator traits](../../../crates/brew-pipeline/src/traits.rs), [query driver](../../../crates/brew-exec/src/query.rs)

Persistent storage exposes encoded columns, exact statistics and graph relationships through the catalog. The executor can filter packed values, group on dictionary codes, close groups in physical key order, and gather parent columns through verified links. These paths coexist with general vector kernels and general join and aggregate implementations. [Plan builder](../../../crates/brew-exec/src/build.rs), [native reader](../../../crates/brew-native/src/lib.rs)

Memory held by buffering operators is charged through a shared `Memory` budget. Native page retention and operator spill files have their own implementations. The supported external sort and aggregate paths, and the limits of memory accounting, are described in [the scheduler](10-scheduler.md#107-memory) and [aggregation](07-aggregate.md#78-combining-and-spilling).

The implemented strategy registry currently contains the chunk compaction alternatives. Other seam names remain visible in `brew_strategies()` with empty implementation fields. Automatic bandit selection returns an error when selected. [Registry assembly](../../../crates/brew-exec/src/register.rs), [strategy table](../../../crates/brew-exec/src/strategies.rs), [policy selection](../../../crates/brew-seam/src/registry.rs)

The former `engine-v2` topics are consolidated here. Superseded surveys, initial baselines, implementation schedules and comparisons between proposed versions were removed. Measured investigations retain their dates and revisions under [perf](../perf/README.md). Current benchmark commands are maintained in [the benchmark integration](../15-brewdb-bench.md#current-runner), and compiler details are maintained under [compiler](../compiler/00-README.md).
