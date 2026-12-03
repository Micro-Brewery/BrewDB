# Plan representation and architecture

## 02.1 Current artifacts

| Artifact | Owner | Present behavior |
| --- | --- | --- |
| AST | `brew-parser` and dialect transforms | Syntax |
| Bound and optimized plan | `brew-plan`, binder, optimizer | Concrete LogicalOperator pools and one shared bound-expression arena |
| Facts and properties | `Stat<T>`, `estimate::Facts`, plan APIs | Evidence shared across consumers |
| Vectorized execution graph | `brew-physical-planner`, `brew-exec`, `brew-pipeline` | Physical Scan/Filter/Project preparation and named adapters for remaining families |
| Compiled physical tree | `brew-qc-plan::Rel` | Explicit supported subset and refusals |
| Compiled stages and QIR | `brew-qc-pipe`, `brew-qc-gen`, `brew-qc-ir` | Dependencies and executable lowering |

The proposed `brew-phys` and shared `brew-ir` from September are not the current architecture. Facts already flow through `Context` and plan APIs without a mandatory standalone annotated-plan artifact. [Layers](../../../xtask/layers.toml), [plan](../../../crates/brew-plan/src/plan.rs), [compiled tree](../../../crates/brew-qc-plan/src/lib.rs)

## 02.2 Arena, bindings and serialization

`NodeRef` indexes a stable identity table in `Plan`; each entry resolves to a slot in a pool of one concrete `LogicalOperator` type. `ExprRef` indexes the shared bound-expression arena owned by `brew-expr` and embedded in `Plan`. Cloning copies typed pools, while replacing an operator retains its identity and source span. Common traversal, rewriting, validation, output bindings and EXPLAIN consume the operator contract. `ColumnBinding` identifies an output by producer index and position, not a permanent base-table ordinal. Replacing or narrowing a producer requires updating its consumers.

Filters and limits can preserve bindings; projections and aggregates establish outputs. `Get` has an explicit projection. Fetch nodes distinguish retained positions from values read later. [Logical operator contract](../33-logical-operator-contract.md), [operators](../../../crates/brew-plan/src/operators/mod.rs), [bound expressions](../../../crates/brew-expr/src/bound/expr.rs)

The printer, parser and validator support built-in plan round trips. Extensions supply their own argument formatting and need parser support for new textual syntax. This does not establish serializers for proposed physical or pipeline artifacts. [Printer](../../../crates/brew-plan/src/print.rs), [parser](../../../crates/brew-plan/src/parse.rs), [round trips](../../../crates/brew-plan/tests/roundtrip.rs)

## 02.3 Operator coverage

The 26 built-in operator types cover scans, values, table and lateral functions, filters, projections, aggregates, windows, sorts, limits, TopN, fetches, distinct, joins, `LinkJoin`, dependent joins, materialized and recursive CTEs, set operations and `Consistent`.

`DependentJoin` is an intermediate form eliminated before execution. `Consistent` describes an exact reducer for eligible MIN/MAX queries; it is not a general reduction node around every join. Compiler support is narrower than the full plan vocabulary. [Reducer](../../../crates/brew-plan/src/reducer.rs), [compiler admission](../../../crates/brew-qc-plan/src/lib.rs)

## 02.4 Analyses and invalidation

Column liveness drives pruning. Null behavior constrains movement. Uniqueness and constant-column properties license elimination. Row identity determines whether rows can still be addressed through stored relationships.

Uniqueness and row identity already have plan-owned implementations. Each new operator must state how it transforms them. For unknown extension types, uniqueness and cardinality remain unknown and row identity is unproved; common rewrites retain opaque input layouts and do not move filters across the relation. An unknown property must not become permissive evidence for elimination. [Uniqueness](../../../crates/brew-plan/src/unique.rs), [row identity](../../../crates/brew-plan/src/rid.rs), [shape](../../../crates/brew-plan/src/shape.rs)

Mutation invalidates derived properties whose inputs changed. Statistics must follow the correct binding through projections, casts and joins. No cache may survive a rewrite solely because its old ordinal still exists.

## 02.5 Decision placement

Plan-only rewrites belong in named passes. Implementation choices requiring storage capabilities belong at construction or physical lowering. Actual build keys, vector forms and memory pressure belong at runtime.

This is a rule for new work, not a claim that vectorized construction has no recognizers. `build.rs` still recognizes physical shapes. Move one only after its replacement preserves the admission tests, result and fast path. [Builder](../../../crates/brew-exec/src/build.rs)

Logical semantics and physical hints currently coexist in `Plan`, including build-side and specialized access information. Any cleaner separation must preserve testable decisions and fallback without adding unused artifacts.

## 02.6 Executable representations

Vectorized operators share configuration and retain mutable state per instance. The compiled engine lowers supported nodes to stages and QIR. They do not execute one shared block program today.

Explicit state, dependencies and independently checkable lowering remain the design goals. [Pipeline program](16-pipeline-program.md) separates current representations from a future shared program. [Specialization](17-specialization.md) covers encodings and tiers.
