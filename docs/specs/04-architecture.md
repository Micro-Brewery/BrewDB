# Architecture

## 4.1 The one-paragraph version

For a planned query, a dialect parser produces the syntax tree, the binder resolves it against a catalog and function view, and the optimizer rewrites a typed logical plan. Both execution backends use the same physical planner. The vectorized backend prepares operators and connects them into pipelines. The compiled backend translates supported physical plans into its own stages and generated code. The engine coordinates execution, transaction visibility and delivery to the caller. Session commands and eligible [direct operations](../../crates/brew-physical-planner/src/direct_exec.rs) have separate entry paths.

## 4.2 Layers

Follow a statement through these boundaries. The rows describe runtime responsibilities. See [package layout](18-package-layout.md) and [the layer checks](../../xtask/layers.toml) for compile-time dependencies.

| Boundary | Owner | What crosses it |
| --- | --- | --- |
| Client and embedding | [Rust API](../../crates/brew/src/lib.rs), [CLI](../../crates/brew-cli/src/main.rs), [C API](../../crates/brew-ffi/src/lib.rs), [PostgreSQL](../../crates/brew-protocol-pg/src/lib.rs) | SQL, parameters, connection operations and results |
| Statement | [Engine](../../crates/brew-engine/src/query.rs), [query scope](../../crates/brew-engine/src/query_scope.rs) | Session settings, cancellation, timestamps and a view of the database |
| Logical planning | [Logical planner](../../crates/brew-logical-planner/src/planner.rs), [expressions](../../crates/brew-expr/src/bound/mod.rs) | Bound operators, expressions, types and facts |
| Physical planning | [Physical planner](../../crates/brew-physical-planner/src/planner/physical_planner.rs) | Validated operators with input layouts, properties and logical identities |
| Execution | [Vectorized builder](../../crates/brew-exec-vectorized/src/build/pipeline_builder.rs), [compiled driver](../../crates/brew-exec-compiled/src/driver/mod.rs) | Execution-local cursors, batches, state and counters |
| Persistence | [Storage interfaces](../../crates/brew-storage/src/engine.rs), [transaction coordinator](../../crates/brew-txn/src/coordinator.rs) | Visible snapshots, read sets and staged writes |

## 4.3 The unit of data

A [Chunk](../../crates/brew-vector/src/chunk.rs) carries columns of equal logical length and can represent rows with no projected columns. A [Vector](../../crates/brew-vector/src/vector.rs) holds up to 8,192 values. Operators must account for validity and logical selection when consuming constant, dictionary, packed or flat inputs. An eligible internal consumer can retain an encoded form. The [result destination](../../crates/brew-engine/src/execution.rs) determines when a caller requires flat columns. See [data representation](engine/03-data-plane.md).

## 4.4 The threading model

The vectorized builder prepares sources, streams and sinks. A materializing sink finishes before a dependent source reads its output. The [pipeline executor](../../crates/brew-pipeline/src/executor.rs) drives dependencies and a worker lease bounds parallelism inside eligible pipelines. Operators keep mutable state local to each execution and combine worker results before finalization. The [I/O pool](../../crates/brew-io/src/pool.rs) can batch blocking operations. Scans still depend on the capabilities of the selected storage interface. See [scheduling](engine/10-scheduler.md).

## 4.5 Front end

The [DuckDB PEG parser](../../crates/brew-parser-duckdb/src/lib.rs) and [PostgreSQL parser](../../crates/brew-parser-pg/src/lib.rs) produce a shared [syntax tree](../../crates/brew-parser/src/lib.rs). The [binder](../../crates/brew-logical-planner/src/bind/statement.rs) resolves names, types and overloads. A statement carries parameters and borrows the binding environment. The [function registry](22-function-registry.md) supplies the selected implementation, which stays attached to the expression through optimization and preparation.

## 4.6 Optimizer

[Correlation lowering and ordered passes](planner/03-the-pass-pipeline.md) operate on logical nodes. [Physical planning](planner/10-physical-planning.md) chooses executable operators and resolves input slots. For example, a catalog scan may absorb a complete filter. A range that can eliminate a block alone does not prove that every remaining row passes. The [scan contract](31-physical-scan-filter-project.md) specifies when row evaluation can move.

## 4.7 Execution tiers

The default engine is vectorized. With `SET engine = 'compiled'`, the [engine](../../crates/brew-engine/src/execution.rs) attempts compiled admission. A refusal before execution can select the vectorized route. A failure after writes begin must propagate without replaying the producer. The [compiler tiers](engine/04-expressions.md#47-query-compilation) select how compiled code runs. They operate within the compiled backend.

## 4.8 Memory

[Memory reservations](../../crates/brew-common/src/memory.rs) charge retained state to a shared budget. Some [sort](engine/09-sort-and-window.md) and [aggregation](engine/07-aggregate.md) paths can spill. Other reservations can fail, including the ordered input buffers described in [Insert](35-insert.md). The [storage cache](storage/03-reading-and-cache.md), retained results and external allocations affect process memory. Report the metric and its coverage alongside any limit.

## 4.9 Errors and cancellation

The [query scope](../../crates/brew-engine/src/query_scope.rs) carries cancellation and deadlines. Operators propagate errors through the driver. Finishing an Insert sink seals input, while the engine retains publication authority. [Read-set preparation](../../crates/brew-physical-planner/src/planner/read_set.rs) builds executable scopes for [serializable validation](../../crates/brew-txn/src/serial.rs). See [recovery](storage/07-transactions-and-recovery.md) for journal, checkpoint and visibility rules. The [C interface](../../crates/brew-ffi/src/lib.rs) handles errors at the ABI boundary.

## 4.10 Scope

BrewDB runs within one node. It supports embedded connections and a [server host](../../crates/brew-server/src/lib.rs). The [storage contract](05-storage.md) separates native Cask snapshots from external data sources. The earlier [ecosystem proposal](13-ecosystem.md) describes additional integration targets. Verify support for each surface against its implementation and tests.
