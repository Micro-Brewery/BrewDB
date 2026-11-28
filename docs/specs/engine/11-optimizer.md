# Optimizer and physical construction

## 11.1 Plan and pass interface

The binder produces a typed arena-backed `brew_plan::Plan`. A `Pass` has a stable name and rewrites that plan with a `Context`. The context carries disabled pass names, shared facts, relationship candidates, rule switches and dialect behavior. Planning reads catalog-derived facts through this context while keeping optimizer dependencies below the executor. [Plan](../../../crates/brew-plan/src/lib.rs), [pass and context](../../../crates/brew-optimizer/src/pass.rs), [dependency ranks](../../../xtask/layers.toml)

## 11.2 Rewrite pipeline

`PASSES` is the authoritative ordered list. The current list has 42 entries, including several implementations that serve related rewrite families. The driver lowers correlated shapes, runs the ordered passes, and validates the resulting plan. Debug builds rerun the sequence to check that the plan has settled. [Pass list and driver](../../../crates/brew-optimizer/src/lib.rs)

The early sequence folds expressions and simplifies distinct and dependent group keys. It shares aggregates, derives totals, pregroups string transformations and factors eligible arithmetic. Predicate pushdown and correlation simplification expose join regions before join ordering. Later work removes unused columns and materializations, pushes limits, introduces TopN and late fetches, selects build sides, and chooses storage-aware aggregate and link paths. The ordering in code determines which earlier facts each pass can consume. [Aggregate rewrites](../../../crates/brew-optimizer/src/shared.rs), [filter pushdown](../../../crates/brew-optimizer/src/filter.rs), [late materialization](../../../crates/brew-optimizer/src/late.rs)

## 11.3 Statistics

`estimate::Facts` shares catalog facts across planning work. Estimates carry classes and provenance, including exact counts, bounded values, statistics-derived estimates and defaults. Exact statistics can justify result rewrites, while estimates guide choices such as build side, join order and table sizing. Disabling `stats_all` withdraws statistics from their consumers. [Facts and estimates](../../../crates/brew-optimizer/src/estimate.rs), [statistics types](../../../crates/brew-common/src/stat.rs), [rule controls](../../../crates/brew-common/src/rules.rs)

Base-column statistics do not establish every conditional or cross-table correlation. Missing facts and broad bounds must retain their uncertainty through plan propagation. Executed row counts and estimate provenance are available for diagnosis. [Estimate propagation](../../../crates/brew-optimizer/src/estimate.rs), [estimate metrics](../../../crates/brew-metrics/src/document.rs)

## 11.4 Join ordering

Inner-join regions expose relations and predicates to a dedicated search. The implementation uses bounded DPccp enumeration for eligible smaller regions and a greedy fallback for larger regions or exhausted search budgets. The present limits are 14 relations and 100,000 scored pairs. Outer and dependent join semantics constrain which regions may be reordered. [Join ordering](../../../crates/brew-optimizer/src/order.rs)

## 11.5 Subqueries and semantics

Correlation lowering produces explicit domain and join work. Delim elimination, mark-to-semi conversion and grouped-key reductions simplify eligible shapes. Null-sensitive `IN` and `NOT IN`, scalar-subquery multiplicity and volatile expressions constrain these transformations. Exact behavior is checked against the pinned engine through the compatibility corpus. [Correlation lowering](../../../crates/brew-optimizer/src/unnest.rs), [delim elimination](../../../crates/brew-optimizer/src/delim.rs), [semi rewrites](../../../crates/brew-optimizer/src/semi.rs), [compatibility](13-measurement.md#139-compatibility)

## 11.6 Physical construction

The executable representation is built by `brew-exec::build` from the optimized plan, schema, catalog and session. It recognizes exact summaries, aggregate forms, graph joins, sideways restrictions and pipeline dependencies. Choices that depend on completed build keys or actual vector forms are made by the relevant runtime operator. [Executor builder](../../../crates/brew-exec/src/build.rs), [runtime choices](12-adaptivity.md)

The default optimizer uses named passes and dedicated local algorithms. A Cascades memo and a global search across every physical alternative remain outside this implementation. The query compiler has a separate supported-plan selection and lowering path described in [compiler](../compiler/00-README.md).

## 11.7 Restrictions through joins

`reach` and `keys` can push eligible key reductions into otherwise unreachable scans or grouped subqueries. Runtime `Sideways` filtering carries concrete build-side restrictions once the build has finished. Stored graph sections provide stronger row-position reductions for verified relationships. Each path is conditional on preserving the surrounding operators' semantics. [Reach rewrites](../../../crates/brew-optimizer/src/reach.rs), [group key pushdown](../../../crates/brew-optimizer/src/keys.rs), [runtime filters](../../../crates/brew-exec/src/sideways.rs)

## 11.8 Plan verification and EXPLAIN

The plan representation supports validation, printing and parsing. Pass tests assert transformed plan shapes and result semantics. `EXPLAIN ANALYZE` connects estimates to actual output rows, pipeline ids and operator metrics. The measured q-error is distinct from end-to-end query time. [Plan APIs](../../../crates/brew-plan/src/lib.rs), [EXPLAIN](../../../crates/brew-optimizer/src/explain.rs), [q-error](../../../crates/brew-metrics/src/qerror.rs)

## 11.9 Controls and diagnosis

`SET disabled_optimizers` names passes using accepted upstream or local spellings. A recognized upstream pass with no local implementation is accepted as having no work to disable. The separate rule controls turn off specific consumers such as direct addressing, graph reduction or closed groups. [Disabled passes](../../../crates/brew-optimizer/src/pass.rs), [session settings](../../../crates/brew-engine/src/settings.rs), [rules](../../../crates/brew-common/src/rules.rs)

A diagnostic comparison records the SQL, settings, plans, revision and raw samples for each control. Use explicit querybrew system configurations for performance comparisons. Existing tests and the compatibility corpus provide correctness checks for the affected rewrites. [Measurement workflow](13-measurement.md)
