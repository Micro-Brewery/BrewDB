# Execution engine

The [embedding API](../../../crates/brew/src/lib.rs) delegates to [brew-engine](../../../crates/brew-engine/src/lib.rs). Each [database](../../../crates/brew-engine/src/database.rs) owns shared resources. A [session](../../../crates/brew-engine/src/session.rs) holds connection state. A [`QueryContext`](../../../crates/brew-engine/src/query_context.rs) carries the execution identity, timestamps, cancellation and deadline.

The [engine](../../../crates/brew-engine/src/execution.rs) selects a backend. Both consume the [physical operator contract](../operators/32-physical-operator-contract.md). The default vectorized route binds the plan to [pipelines](../../../crates/brew-exec-vectorized/src/build/pipeline_builder.rs). With `SET engine = 'compiled'`, the [compiled driver](../../../crates/brew-exec-compiled/src/driver/mod.rs) may decline a plan before execution. Check actual execution and refusal information when comparing backends.

| Topic | Design | Implementation entry |
| --- | --- | --- |
| Vectors, strings, nulls and selections | [Data plane](03-data-plane.md) | `brew-vector` |
| Prepared expressions and compilation | [Expressions](04-expressions.md) | `brew-expr`, `brew-exec-compiled` |
| Native, Parquet and CSV reads | [Scan](05-scan.md) | `source.rs`, `brew-storage-cask`, `brew-storage-file` |
| Group keys and join lookups | [Hashing](06-hash.md) | `hash.rs`, `lookup.rs`, `key.rs` |
| Aggregation and exact summaries | [Aggregation](07-aggregate.md) | `operators/aggregate/`, `pipeline_builder.rs` |
| Hash joins, graph links and runtime filters | [Joins](08-join.md) | `operators/join/`, `operators/link_join/`, `siblings.rs` |
| Ordering, TopN and window frames | [Sort and window](09-sort-and-window.md) | `sort/`, `top_n/`, `window/` |
| Pipelines, workers, memory and cancellation | [Scheduler](10-scheduler.md) | `brew-pipeline`, `query.rs`, `Memory` |
| Rewrites, estimates and physical choices | [Optimizer](11-optimizer.md) | `brew-logical-planner`, `brew-physical-planner` |
| Strategy registry and runtime choices | [Adaptivity](12-adaptivity.md) | `brew_common::seam`, `register.rs` |
| Grouping sets, rollups and grouping masks | [Grouping sets](14-grouping-sets.md) | `grouping_sets/state.rs`, `tpcds_validate.py` |
| Metrics, correctness and performance checks | [Measurement](13-measurement.md) | `brew_common::metrics`, `xtask`, querybrew |

A vector holds at most 8,192 rows. Sources divide their work into morsels according to storage and available workers. Operators share immutable configuration and keep mutable state per pipeline instance. A query executes its pipelines in dependency order, with parallelism inside each eligible pipeline. [Vector width](../../../crates/brew-vector/src/vector.rs), [execution states](../../../crates/brew-pipeline/src/state.rs), [query driver](../../../crates/brew-exec-vectorized/src/query.rs)

Persistent storage exposes encoded columns, exact statistics and graph relationships through the catalog. The executor can filter packed values, group on dictionary codes, close groups in physical key order, and gather parent columns through verified links. These paths coexist with general vector kernels and general join and aggregate implementations. [Plan builder](../../../crates/brew-exec-vectorized/src/build/pipeline_builder.rs), [native reader](../../../crates/brew-storage-cask/src/lib.rs)

Memory held by buffering operators is charged through a shared `Memory` budget. Native page retention and operator spill files have their own implementations. The supported external sort and aggregate paths, and the limits of memory accounting, are described in [the scheduler](10-scheduler.md#107-memory) and [aggregation](07-aggregate.md#78-combining-and-spilling).

The implemented strategy registry currently contains the chunk compaction alternatives. Other seam names remain visible in `brew_strategies()` with empty implementation fields. Automatic bandit selection returns an error when selected. [Registry assembly](../../../crates/brew-physical-planner/src/register.rs), [strategy table](../../../crates/brew-system-tables/src/strategies.rs), [policy selection](../../../crates/brew-common/src/seam/registry.rs)

[Measurements](../perf/README.md) retain their original revisions and conditions. Use the [benchmark integration](../bench/15-brewdb-bench.md#current-runner) for new runs. The [compiler series](../compiler/00-README.md) records the earlier design.
