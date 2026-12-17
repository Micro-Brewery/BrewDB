# Physical scan, filter and project planning

The [physical planner](../../../crates/brew-physical-planner/src/planner/physical_planner.rs) lowers a logical subtree to a validated `PhysicalPlan`. TableScan, Filter and Project use the same [operator contract](32-physical-operator-contract.md) as joins, aggregates and writes. The plan records operator choices and layouts. Each execution binds its own cursors, expression state and counters.

## Expressions and input layouts

A logical column identifies a producer and an output position. [BoundSchema](../../../crates/brew-expr/src/bound/schema.rs) pairs those bindings with ordered fields. [InputBindings::resolve](../../../crates/brew-expr/src/executor/expressions.rs) checks that referenced columns exist in the input and have the expected types. Its `InputExpressions` view substitutes positional slots for column leaves while retaining the [logical expression owner](../planner/29-bound-expressions.md).

For example, a scan that projects `[a, b]` supplies `b` at slot 1. If a rewrite changes the projection to `[b, a]`, the same logical reference now reads slot 0. A rewrite must rebind downstream expressions even if both columns have the same SQL type. Validation resolves the expected layout again and rejects stale bindings.

## Physical choices and preparation

1. [TableScan](../../../crates/brew-physical-planner/src/operators/table_scan/mod.rs) identifies its catalog or bound source and required output. An execution opens the corresponding [scanner](../functions/34-table-functions-and-scans.md). A prepared plan can run more than once.
2. [Filter planning](../../../crates/brew-physical-planner/src/planner/plan_filter.rs) can attach one complete [ScanPredicate](../../../crates/brew-physical-planner/src/operators/table_scan/predicate.rs) to an eligible catalog scan with no existing predicate. The predicate retains its logical origin, scoped bindings and bounds. A pruning hint may rule out a block while leaving row evaluation necessary. A remaining [Filter](../../../crates/brew-physical-planner/src/operators/filter.rs) preserves its input layout.
3. [Project planning](../../../crates/brew-physical-planner/src/planner/plan_project.rs) binds the expression list against the child output. It checks the name count and creates a numbered output layout for the projected fields.

The [vectorized builder](../../../crates/brew-exec-vectorized/src/build/pipeline_builder.rs) admits the plan before opening execution resources. The [compiled translator](../../../crates/brew-exec-compiled/src/plan/mod.rs) consumes the shared operators and lowers supported expressions. A compilation refusal can return control to the engine before execution.

## Explanation and validation

A fused predicate retains its logical filter identity for metrics and source locations. A metadata shortcut that depends on the original expression must still match that expression after a rewrite. See [predicate placement](32-physical-operator-contract.md#predicate-placement) for the proof requirements.

[Layout tests](../../../crates/brew-physical-planner/tests/physical_plan.rs) check stale and rebound slots. [Planner tests](../../../crates/brew-physical-planner/tests/physical_planner.rs) exercise lowering and [prepared tests](../../../crates/brew-physical-planner/tests/prepared.rs) exercise evaluation over selected batches.

## Migration evidence

The earlier reports cover the [initial scan path](../perf/198-physical-scan-filter-project.md), [generation modules](../perf/200-physical-generation-modules.md), [executable states](../perf/203-executable-physical-operators.md) and [shared execution](../perf/204-shared-execution-common.md). Their crate names, fallback paths and timings belong to those revisions.
