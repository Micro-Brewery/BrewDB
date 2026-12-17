# Plan representation and architecture

## 02.1 Current artifacts

| Artifact | Owner | Present behavior |
| --- | --- | --- |
| AST | `brew-parser` and dialect transforms | Syntax |
| Bound and optimized plan | `brew-logical-planner`, `brew-expr` | Concrete logical operator pools and a shared expression arena |
| Facts and properties | `Stat<T>`, `estimate::Facts`, plan APIs | Evidence shared across consumers |
| Physical plan | `brew-physical-planner` | Child-before-parent operators, validated layouts and execution roles |
| Vectorized pipelines | `brew-exec-vectorized`, `brew-pipeline` | Prepared states and pipeline dependencies |
| Compiled tree, stages and QIR | `brew-exec-compiled` | Backend-specific translation of supported operators |

[Logical plans](../../../crates/brew-logical-planner/src/plan/plan.rs) carry the expression arena and annotations. [Physical plans](../../../crates/brew-physical-planner/src/plan/plan.rs) retain logical identities for attribution. The [compiled tree](../../../crates/brew-exec-compiled/src/plan/mod.rs) is private to compiled lowering.

## 02.2 Arena, bindings and serialization

`NodeRef` indexes a stable identity table in `Plan`; each entry resolves to a slot in a pool of one concrete `LogicalOperator` type. `ExprRef` indexes the shared bound-expression arena owned by `brew-expr` and embedded in `Plan`. Cloning copies typed pools, while replacing an operator retains its identity and source span. Common traversal, rewriting, validation, output bindings and EXPLAIN consume the operator contract. `ColumnBinding` identifies an output by producer index and position, not a permanent base-table ordinal. Replacing or narrowing a producer requires updating its consumers.

Filters and limits can preserve bindings; projections and aggregates establish outputs. `TableScan` has an explicit projection. Fetch nodes distinguish retained positions from values read later. [Logical operator contract](../operators/33-logical-operator-contract.md), [operators](../../../crates/brew-logical-planner/src/plan/mod.rs), [bound expressions](../../../crates/brew-expr/src/bound/expression.rs)

The printer, parser and validator support built-in plan round trips. Extensions supply their own argument formatting and need parser support for new textual syntax. This does not establish serializers for proposed physical or pipeline artifacts. [Printer](../../../crates/brew-logical-planner/src/plan/print.rs), [parser](../../../crates/brew-logical-planner/src/plan/parse.rs), [round trips](../../../crates/brew-logical-planner/tests/plan_roundtrip.rs)

## 02.3 Operator coverage

The [logical operator modules](../../../crates/brew-logical-planner/src/operators/mod.rs) include scans, values, table and lateral functions, filters, projections, aggregates, grouping sets, windows, sorts, limits, TopN, fetches, distinct, joins, dependent joins, CTEs, set operations, `Consistent` and `Insert`.

`DependentJoin` is an intermediate form eliminated before execution. `Consistent` describes an exact reducer for eligible MIN/MAX queries; it is not a general reduction node around every join. Compiler support is narrower than the full plan vocabulary. [Reducer](../../../crates/brew-logical-planner/src/plan/reducer.rs), [compiler admission](../../../crates/brew-exec-compiled/src/plan/mod.rs)

## 02.4 Analyses and invalidation

Column liveness drives pruning. Null behavior constrains movement. Uniqueness and constant-column properties license elimination. Row identity determines whether rows can still be addressed through stored relationships.

Uniqueness and row identity already have plan-owned implementations. Each new operator must state how it transforms them. For unknown extension types, uniqueness and cardinality remain unknown and row identity is unproved; common rewrites retain opaque input layouts and do not move filters across the relation. An unknown property must not become permissive evidence for elimination. [Uniqueness](../../../crates/brew-logical-planner/src/plan/unique.rs), [row identity](../../../crates/brew-logical-planner/src/plan/rid.rs), [shape](../../../crates/brew-logical-planner/src/plan/shape.rs)

Mutation invalidates derived properties whose inputs changed. Statistics must follow the correct binding through projections, casts and joins. No cache may survive a rewrite solely because its old ordinal still exists.

## 02.5 Decision placement

Plan-only rewrites belong in named passes. Implementation choices requiring storage capabilities belong at construction or physical lowering. Actual build keys, vector forms and memory pressure belong at runtime.

The [vectorized builder](../../../crates/brew-exec-vectorized/src/build/pipeline_builder.rs) can still recognize shortcuts that need runtime resources. A choice shared across backends belongs in [physical planning](10-physical-planning.md).

Logical semantics and physical hints currently coexist in `Plan`, including build-side and specialized access information. Any cleaner separation must preserve testable decisions and fallback without adding unused artifacts.

## 02.6 Executable representations

Vectorized operators share configuration and retain mutable state per instance. The compiled engine lowers supported nodes to stages and QIR. They do not execute one shared block program today.

Explicit state, dependencies and independently checkable lowering remain the design goals. [Pipeline program](16-pipeline-program.md) separates current representations from a future shared program. [Specialization](17-specialization.md) covers encodings and tiers.
