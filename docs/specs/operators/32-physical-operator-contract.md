# Executable physical operators

## Ownership and identity

[PhysicalPlan](../../../crates/brew-physical-planner/src/plan/plan.rs) holds immutable operators in child-before-parent order. Each entry retains its logical identity for counters and dependency tracking. Physical input indices are local to that plan. Cloning a plan shares configuration. Preparing it again creates fresh cursors, tables, counters, buffers and worker state.

Each [physical node](../../../crates/brew-physical-planner/src/operators/mod.rs) has one definition. A small operator such as Filter fits in a single file. A larger one owns a directory, with its descriptor and preparation in `mod.rs` and its algorithms and execution states alongside it. For example, [Sort](../../../crates/brew-physical-planner/src/operators/sort/mod.rs) binds its keys and creates a [SortSink](../../../crates/brew-physical-planner/src/operators/sort/sink.rs) and [SortSource](../../../crates/brew-physical-planner/src/operators/sort/source.rs) sharing one run's sorted output. The source owns the merge cursor. [Common](../../../crates/brew-physical-planner/src/operators/common/mod.rs) contains primitives used by multiple families, including column assembly, hash tables, stable ordering, buffered reads and parallel work.

The [operator contract](../../../crates/brew-physical-planner/src/plan/operator.rs) exposes input indices, output schema, properties and expression roots. Rewrites rebuild children first and validate the resulting bindings. The original expression owner keeps its types, pools, function leases and parameter tracking. An operator retains its own logical identity for metrics. `logical_output()` identifies its output subtree, including a predicate absorbed into a scan. See [table functions and scans](../functions/34-table-functions-and-scans.md) for source selection.

## Admission and preparation

Plan construction checks reachability, input order and node-specific layouts. Before the vectorized builder opens cursors, `PhysicalPlan::admit_execution` checks execution roles, input counts and implicit fan-out. A terminal sink is legal only at a root that accepts one. A consumer may reuse a materialized result through a fresh scan. Ordinary edges cannot give two consumers the same mutable cursor.

[PrepareContext and ExecutionResources](../../../crates/brew-physical-planner/src/plan/execution.rs) distinguish the short borrow used during preparation from resources that may be retained for the query. The context supplies expression ownership, ordered input schemas, session policy and logical identity. The resources supply the table resolver, memory budget, cancellation token and optional feedback or materialization handles. Self-contained operators can use `create_state`. Operators borrowing from the query implement `prepare_state_for_query`. Specialized multi-input nodes bind each phase separately.

| Physical nodes | Execution |
| --- | --- |
| TableScan, Dummy, Values | Sources. The storage adapter provides a fresh scan cursor. Literal batches preserve zero-column cardinality. |
| [Insert](35-insert.md) | A unary terminal. The engine binds a fresh write state. The producing backend feeds it once and the transaction owner publishes the result. |
| Filter, Project | Streams. Filter evaluates conditions that remain above its input. |
| Limit, LimitTies, Fetch, LateralFunction | Streams with early stop, ordinal fetch or repeated output as appropriate. |
| Sort, TopN, LimitPercent, Distinct, Aggregate, GroupingSets, Window | A sink finalizes before a dependent source reads its output. TopN can feed a cutoff to a scan. Aggregate can use a bound supplied by its parent. |
| Consistent | A reduction binds the input sinks and their filters and exposes the answer as a source. |
| Join, CrossProduct, SetOp | Build and probe follow the selected input order. A probe can stream or produce a second pipeline boundary. |
| LinkJoin | The child drives a direct lookup against the resolved parent snapshot. |
| MaterializedCte, CteScan | Populate a definition once. Each scan gets an independent cursor. |
| RecursiveCte | Finalize the anchor, then drive the term on the existing lease for each delta. |
| Explain | Static formatting skips child execution. Analyze runs the input once. The engine handles code generation reports separately. |
| DependentJoin | Admission rejects this node if subquery unnesting left it in the executable plan. |

## Predicate placement

A catalog [TableScan](../../../crates/brew-physical-planner/src/operators/table_scan/mod.rs) can evaluate a direct logical filter in full. The physical planner binds its expression against the scan output and records the logical filter identity in [ScanPredicate](../../../crates/brew-physical-planner/src/operators/table_scan/predicate.rs). The resulting physical node is a single source. A filter over a projection, a residual predicate or an unsupported source keeps a separate stream. Physical EXPLAIN identifies the scan and its predicate. Profiling charges their work to the scan and connects its output to the logical filter's consumer.

[PredicateBounds](../../../crates/brew-logical-planner/src/optimizer/bounds.rs) separates necessary conditions for skipping a block from proofs about row evaluation. A comparison or a required LIKE fragment can rule out a block. Skipping the entire row test requires complete coverage and a proof for every mapped comparison. An independently proven conjunct can be skipped while other conjuncts still run. A predicate with no usable bounds still needs evaluation. Changing the expression root rebinds its columns, clears storage filters and discards all prior bounds and proofs.

The [vectorized scanner](../../../crates/brew-exec-vectorized/src/scan/source.rs) prepares the expression once per execution. Selection masks and scratch data belong to that execution. The [compiled translator](../../../crates/brew-exec-compiled/src/plan/mod.rs) emits its own filter from the same bound predicate. The [scan driver](../../../crates/brew-exec-vectorized/src/scan_driver.rs) receives the selected physical occurrence and uses its pruning information only. Each surviving row reaches the generated predicate once. A rewrite cannot recover stale pruning hints by looking up an old logical parent.

## Late materialization

[Fetch](../../../crates/brew-physical-planner/src/operators/fetch/mod.rs) is a unary stream. The [planner](../../../crates/brew-physical-planner/src/planner/plan_fetch.rs) maps the logical file Fetch and catalog TableFetch forms to this node. A TableScan produces rows and may carry an ordinal. Fetch evaluates the ordinal from each incoming row. It derives its output from the requested storage columns and, when `keep_input` is set, the input schema as a prefix.

Both backends use [Fetch::gather](../../../crates/brew-physical-planner/src/operators/fetch/stream.rs) to validate BIGINT ordinals, sort and deduplicate them within each batch, request the selected columns and reconstruct the original order and repetitions. This also preserves repeated matches above a join. The [storage adapter](../../../crates/brew-physical-planner/src/operators/fetch/storage.rs) resolves catalog columns against the execution snapshot and uses row access or a row lookup. File readers open lazily per worker, report bytes read and conform to the bound column types. Compiled admission requires a catalog target, an ordinal column and no retained input. Other cases stay on the vectorized path.

## Driving a query

The [vectorized builder](../../../crates/brew-exec-vectorized/src/build/pipeline_builder.rs) binds storage cursors, feedback, metadata shortcuts and execution counters. It connects prepared states into pipelines using the plan's logical identities. A build-side sort and the subsequent collection have separate pipeline identities. Terminal operators close their input directly. For an open root, the caller can supply an external consumer through `build_measured_into`, or use the ordinary result reader.

The [pipeline driver](../../../crates/brew-pipeline/src/serial.rs) prepares the sink once, creates local state for each instance, delivers batches and merges the locals before finalization. A stream returning `Again` retains the input needed to continue. `Done` stops further input. A sink returning `Blocked` must leave the batch unconsumed. A sink with a cancellation-aware `wait_ready` hook can wait for external readiness and retry that delivery. The default reports an unsupported wait. This protocol does not schedule another task on the held lease. Failures stop dependent stages. Cleanup belongs to query-owned resources, including when finalization is skipped.

The [compiled driver](../../../crates/brew-exec-compiled/src/driver/mod.rs) keeps its own translation, fusion, generated code and tier selection. The engine can choose vectorized execution on a compilation refusal before execution begins. `Compiled::run` returns a collected answer. `Compiled::run_into` uses the same stages and sends final batches to a [single ordered consumer](../../../crates/brew-exec-compiled/src/driver/output.rs), returning tier switches and a report. It serializes the terminal feed to preserve delivery order. Intermediate joins, grouping and ordering retain their required state. A trailing limit applies its offset and count during delivery. A failed delivery propagates without running the query again.

The engine retains transaction and publication authority. A successful sink finalization only completes the execution stage.

## Verification

[Shared consumer tests](../../../crates/brew-engine/tests/compiled_differential/output.rs) drive both execution APIs directly. A late arithmetic overflow distinguishes first-batch delivery from whole-result collection. The tests also cover blocked delivery, cancellation, empty input, early stop, ordering, group multisets and failures during delivery and finalization. [Engine routing tests](../../../crates/brew/tests/engine.rs) check that a refused plan runs on the vectorized engine and records its refusal.
