# Subquery lowering

## 05.1 Mandatory lowering

The binder makes correlation explicit with `DependentJoin`. `unnest::lower` converts supported shapes into set-based operators before optional optimization. The executor does not implement a generic invocation of the inner plan once per outer row. If a dependency remains, lowering reports the unsupported shape. [Lowering](../../../crates/brew-logical-planner/src/optimizer/unnest.rs)

This is a semantic prerequisite, not an optional pass whose absence merely makes execution slower. Disabling an optimizer name must not leave an executable plan containing unresolved dependencies.

## 05.2 Domain construction

A correlated inner relation can be evaluated for the distinct outer-key domain, carrying the domain keys through filtering and aggregation and joining the result back. This avoids repeated work without discarding duplicate outer rows or confusing an empty input with a missing key.

The current implementation has specialized rules for existence, mark joins, scalar aggregates and scalar projections, including domain forms for predicates that are not simple equalities. It does not claim every possible correlated shape. [Domain helpers](../../../crates/brew-logical-planner/src/optimizer/domain.rs), [rules](../../../crates/brew-logical-planner/src/optimizer/unnest.rs)

## 05.3 Result shapes

| Subquery shape | Required behavior |
| --- | --- |
| `EXISTS` | Existence only; inner duplicates do not multiply outer rows |
| `NOT EXISTS` | Preserve rows with no qualifying inner partner |
| `IN` | Three-valued membership when nulls are possible |
| Scalar projection | Null for no scalar row; preserve the multiple-row error rule |
| Scalar aggregate | Correct empty-group values, including COUNT returning zero |

A rewrite that uses an inner join where existence or scalar semantics were required can silently multiply rows. A correlated COUNT cannot become null merely because a grouped inner relation has no row for that key.

## 05.4 Delim and semi simplification

After lowering, `Deliminator`, mark-to-semi conversion and semi pushdown remove eligible domain and marker work. Grouped-key pushdown can restrict an aggregate to keys the outer query will read. They retain the general lowered plan when their conditions are not proved. [Delim](../../../crates/brew-logical-planner/src/optimizer/delim.rs), [semi rewrites](../../../crates/brew-logical-planner/src/optimizer/semi.rs), [grouped keys](../../../crates/brew-logical-planner/src/optimizer/keys.rs)

## 05.5 Scalar errors and volatility

The multiple-row rule for scalar subqueries is part of correctness. Neither duplicate elimination nor a uniqueness guess may suppress the error. Expression movement also preserves volatile evaluation requirements and casts. A supported fast path must match the general path on errors as well as values.

## 05.6 NOT IN and nulls

A non-matching value tested against a set containing NULL generally produces UNKNOWN, which a WHERE clause does not retain. A plain anti join tests absence of a match and cannot replace nullable NOT IN without the additional null logic.

The empty-set case is separate: membership is false and NOT IN is true even when the tested value is null. A mark join or an explicitly equivalent construction must retain these distinctions, including composite keys where only some components match. [Join semantics](../../../crates/brew-physical-planner/src/operators/join/mod.rs), [membership research](15-research-and-design.md)

## 05.7 Verification

Exercise empty and duplicated inner inputs, nulls on both sides, scalar multiplicity errors, correlated aggregates, nested domains and non-equality predicates. Compare optimized results and errors with the pinned reference and with applicable rewrite controls. Plan-shape tests also assert that supported cases contain no remaining dependency. [Test workflow](12-explain-and-testing.md)
