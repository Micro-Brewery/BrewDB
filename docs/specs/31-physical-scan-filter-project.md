# Physical scan, filter and project planning

`brew-execution-common` owns physical planning, executable stored scans and streaming filters/projections, their state and the common pipeline machinery. The vectorized backend assembles the selected operators for execution. `brew-plan::LogicalOperator` remains the bound logical relation contract. Other relation families still use their existing builders.

## Expressions and input layouts

There is one bound expression vocabulary in `brew-expr`. `Expr::Column(ColumnBinding)` identifies a logical relation and column; `Expr::Input(u32)` identifies a column position in the current physical operator's input batch. The containing operator supplies the slot's scope.

`InputBindings::resolve` checks each referenced column against its input layout, including its type. `InputExpressions` overlays only those column leaves and forwards all other expression access to the original owner. Constants, source spans, list pools, selected function leases and prepared parameter read tracking retain their original access path. Physical binding does not modify or deep-copy the logical arena.

`Plan::validate_logical_expressions` rejects an arena containing an execution slot. Its cached arena flag makes the check constant time; logical optimization and physical-planning entry points enforce it in release builds too. A standalone ExprArena can hold either expression form, but its local validation alone does not establish an executable column scope.

`Schema` is the shared ordered field/binding layout in `brew-execution-common`. The old `brew_exec::Schema` path is a re-export. Changing a physical input layout requires updating its slot bindings and validating the plan again. The verifier rejects stale slots, missing columns, mismatched types, invalid children and inconsistent filter placement.

## Physical choices and preparation

Scan, Filter and Project each implement the shared [executable PhysicalOperator contract](32-physical-operator-contract.md). Validation, rewrites and EXPLAIN consume this contract; vectorized preparation binds the same operator Arcs to fresh state through their execution factories.

The query path binds a logical plan, optimizes it, then routes it to an execution backend. In the vectorized backend, `Building::node` tries common physical planning for TableScan/Filter/Project subtrees before entering the legacy node dispatch. A successfully planned subtree is prepared immediately; a named Legacy result lets the existing builder handle the node and visit its children. The initial implementation has no separate physical-optimizer pass.

`brew_physical_planner::plan_physical` produces Scan/Filter/Project operators in child-before-parent order. The planner entry point checks subtree support and dispatches generation to `plan_table_scan.rs`, `plan_filter.rs` and `plan_project.rs`; each module owns the physical generation for its logical node. It selects zone bounds, LIKE needles and filter placement with the existing predicate analysis. A filter immediately above a stored scan remains fused into that scan; a filter above a projection remains a streaming filter. SQL semantics and evaluation order are preserved.

The narrow `SourceResolver` resolves a source and its stored projection once during planning. The temporary `CatalogSources` adapter holds the current catalog/table borrows outside the operators. `SourceId` is local to that preparation context; it is not a persistent table or snapshot identity. Provider snapshots have not been introduced by this change.

The vectorized pipeline_builder admits the whole selected plan before opening resources, then prepares operators in topology order without resolving table names or stored column positions again. Physical Filter and Project own their batch algorithms and prepare fresh programs/scratch for each execution. The [table scan adapter](34-table-functions-and-scans.md) prepares a fresh ScanCursor for the selected source. ScanState retains the same TableScan Arc. The generic PhysicalOperator and PrepareContext interfaces have no ScanProvider. The Cask cursor owns storage decoding, stripe work and fused storage fast paths. Prepared/Step, decimal fusion and private expression evaluation have one implementation in execution-common. Dictionary/probe setup remains lazy until dependencies finish; residual predicates, runtime filters, cutoff and late materialization retain their behavior.

Physical operators carry output schemas. Stored scans are finite; ordering and vector representation are unspecified. This initial family does not establish general required/provided property rules.

## Explanation and migration boundaries

Ordinary EXPLAIN appends vectorized physical plans using the same planner as execution. Plan-local physical IDs are qualified by the originating logical root, shown as `logical_root`, and mapped to logical node IDs. Actual execution retains the existing Shape/Counters identities, including filter work absorbed by a scan. Compiled backend lowering is not yet a consumer of the common plan.

Unmigrated relation families and lambda scopes return explicit `PlanAttempt::Legacy` reasons. Their child scan subtrees can still use physical planning; inherited predicates must remain applied. The existing compiled pruning-only handoff is a separate adapter because it deliberately performs pruning without predicate evaluation. Specialized summary, graph and fetch paths retain their existing ownership until their respective migrations.

Common depends on lower-level expression/plan contracts and reuses optimizer::bounds for predicate analysis. The latter still brings the optimizer's catalog and storage dependencies transitively, although common does not directly access those resources. Engine and concrete backend dependencies point toward common. No second public PhysicalExpr hierarchy, resource owner, transport codec or distributed execution path is introduced.

## Validation

See [physical framework measurements](perf/198-physical-scan-filter-project.md) for the exact candidate, complete regression and paired performance evidence. Tests cover operator-scoped bindings, stale layouts, incorrect scopes/types, logical-stage rejection, fixed filter placement, repeated preparation, reordered/empty projections and the lambda/scan adapter boundary. A test-only observer records successful lowering through the normal build entry, covering each supported root and stored scans below a legacy join. The regression checks this path separately from EXPLAIN and row counts; returning the same rows through the legacy builder cannot satisfy it. The observer adds no production instrumentation.

The generation-module layout, direct PhysicalOperator interfaces and current-candidate validation are recorded in [physical generation measurements](perf/200-physical-generation-modules.md).

Executable state boundaries, the common pipeline executor and current-candidate evidence are recorded in [the executable-operator measurements](perf/203-executable-physical-operators.md).

The merged crate ownership and OperatorState changes are recorded in [shared execution measurements](perf/204-shared-execution-common.md), including the q15 variability observed in both measured binaries.
