# Pass pipeline

## 03.1 Interface and controls

`Pass::name` gives a stable control and diagnostic name. `Pass::run` rewrites a plan with a `Context`. Declining an optimization leaves the plan valid and is not a query error.

`Context` supplies disabled names, shared facts, relationships, rule controls and dialect behavior. It does not add an implemented statement-wide rollback deadline or generic annotated-plan service merely because an earlier design proposed them. [Interface](../../../crates/brew-logical-planner/src/optimizer/pass.rs)

`PRAGMA disable_optimizer` sets `enable_optimizer` to false for the current session. The planner still lowers dependent joins and validates the plan. `PRAGMA enable_optimizer` resumes optional passes with the current `disabled_optimizers` list. A bare `SET enable_optimizer` changes the database default. [Session settings](../../../crates/brew-engine/src/command.rs), [optimizer context](../../../crates/brew-engine/src/query.rs)

`duckdb_optimizers()` returns the 46 names from DuckDB v2.0.0 (`d54cbbe3df`) in registration order. [The planner](../../../crates/brew-logical-planner/src/optimizer/mod.rs) also uses the upstream enum values for `current_setting('disabled_optimizers')` readback. Lists containing BrewDB-specific names retain alphabetical order.

The system table and setting validator share the static slice returned by `brew_logical_planner::optimizer::upstream_optimizers()`. Its length may change with the pin. The public `UPSTREAM` array preserves the original 44 names in alphabetical order for callers that depend on its type, indices or binary search. Both views are computed at compile time from the same declarations.

`SET disabled_optimizers` is global. It accepts these upstream spellings and the local pass names returned by `brew::optimizers()`. Only matching local passes are disabled. Rule controls are a separate axis and can affect several consumers. [Rules](../../../crates/brew-common/src/rules.rs)

## 03.2 Mandatory lowering and ordered passes

`unnest::lower` runs before the optional sequence. `PASSES` currently has 42 entries. The first 14 are counted as rewrite time by `REWRITES`; `join_order` begins the remaining optimization interval. The array replaces the obsolete 11-pass inventory and proposed stage lists. [Sequence and driver](../../../crates/brew-logical-planner/src/optimizer/mod.rs)

| Region | Work |
| --- | --- |
| Early aggregate rewrites | Fold, DISTINCT, dependent groups, shared aggregates, totals, pregrouping and factoring |
| Predicate and correlation exposure | Filter pushdown, delim simplification, consistent extremes and present keys |
| Join optimization | Order, mark/semi conversion, grouped-key restrictions, semi pushdown and elimination |
| Statistics and narrowing | Null/empty simplification, extremes, unused materialization and columns |
| Physical preparation | Filter order, limits, TopN, fetch, eager aggregation, build sides, group and link paths |

The table groups responsibilities; exact order remains in code. Facts are consumed where contracts permit. There is no global annotation barrier separating a fact-free prefix from a fact-consuming suffix.

## 03.3 Dependencies

Folding exposes equal arguments and removable predicates. Pushdown exposes join conditions before search. Correlation simplification removes barriers. Pruning rewrites bindings. Build-side selection precedes reach and link construction that depends on the final join shape.

Later passes must understand specialized nodes left by earlier work. Record a new ordering dependency next to the array and exercise it with a plan or result test instead of maintaining another authoritative pass list here.

## 03.4 Validation and settling

In debug builds the driver validates the plan, checks root output width and reruns the sequence to check its printed form has settled. That second run is an idempotence assertion, not a production fixed-point algorithm. [Driver](../../../crates/brew-logical-planner/src/optimizer/mod.rs), [plan properties](../../../crates/brew-logical-planner/tests/plan_property.rs)

The former proposal for an iterative enabling suffix is unimplemented. A future loop needs a monotone termination measure and evidence that the fixed sequence cannot express the needed work.

## 03.5 Budgets

Join ordering bounds enumeration by relation count and scored pairs and keeps a fallback. A generic statement-wide deadline with transactional pass rollback remains a proposal.

In-place mutation cannot be abandoned safely without an undo mechanism, a retained plan or an algorithm whose partial states are valid. Record planning and execution time separately. [Join search](07-join-ordering.md), [verification](12-explain-and-testing.md)
