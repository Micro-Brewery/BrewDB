# Expressions, columns and predicates

## 04.1 Expression simplification

Folding exposes constant predicates, equivalent arguments and simpler join conditions. It must preserve the SQL type, null behavior, overflow rules, evaluation requirements and volatility of the original expression. A rewrite must not evaluate an error-producing branch that SQL would not evaluate. [Folding](../../../crates/brew-logical-planner/src/optimizer/fold.rs), [volatility](../../../crates/brew-logical-planner/src/optimizer/walk.rs)

Aggregate sharing, total reuse, pregrouping and arithmetic factoring are named optimizer work. They are not benchmark-specific branches inside a hot aggregate loop. Their admission tests still have to preserve result widths, rounding and duplicate semantics. [Sharing](../../../crates/brew-logical-planner/src/optimizer/shared.rs), [totals](../../../crates/brew-logical-planner/src/optimizer/total.rs), [factoring](../../../crates/brew-logical-planner/src/optimizer/factor.rs)

## 04.2 Projection pushdown

`UnusedColumns` walks consumer requirements down to producers, retains columns read by expressions and filters and rewrites bindings after narrowing. Hidden join, order, grouping and row-position inputs remain live even when absent from the result.

For a 105-column table, a query reading three output columns may still need predicate columns, but it should not scan the other unrelated columns. This mechanism is implemented, not the first missing pass it was in September. Native and external sources resolve the projected column list. [Pruning](../../../crates/brew-logical-planner/src/optimizer/columns.rs), [source](../../../crates/brew-exec-vectorized/src/scan/source.rs)

Materialized CTEs can have multiple consumers whose requirements must be combined. A projection cannot drop a key merely because one branch does not read it. Late fetch is a separate physical optimization that retains positions and reads payload later.

## 04.3 Predicate pushdown

Filter movement is controlled by the surrounding operator's semantics. The following cases are review constraints; the implementation can admit only the subset for which it has the required proof. [Filter pass](../../../crates/brew-logical-planner/src/optimizer/filter.rs), [null analysis](../../../crates/brew-logical-planner/src/optimizer/nulls.rs)

| Boundary | Constraint |
| --- | --- |
| Projection | Substitute bindings only through safe expressions |
| Inner join | Local predicates may move to their own side; cross-side predicates remain join work |
| Left outer join | A left-only WHERE predicate can move left; right-only movement needs null-rejection reasoning and possibly join conversion |
| Full outer join | Neither side is freely filtered from a WHERE predicate |
| Semi join | Preserve the existence question and left-side multiplicity |
| Anti or single join | Do not remove rows that determine absence, scalar output or multiplicity errors |
| Aggregate | Group-key predicates may move when valid; aggregate-result predicates stay above aggregation |
| Window | Preserve the rows that define each partition and frame |
| Limit or TopN | Filtering below can change which rows are selected |
| Volatile expression | Movement must preserve permitted evaluation behavior |

ON predicates and WHERE predicates are not interchangeable across outer joins. A row-preserving side and a null-extended side have different rules. The same constraints apply to runtime filter wiring.

## 04.4 Equality classes and transitive predicates

Equality classes expose relationships implied by chains such as `a.x = b.y AND b.y = c.z`. Join ordering can use implied edges while restoring the original predicates. Predicate implication and class construction must retain cast and null semantics. [Classes and search](../../../crates/brew-logical-planner/src/optimizer/order.rs), [transitive support](../../../crates/brew-logical-planner/src/optimizer/transitive.rs)

Exact plan-time implication and runtime membership propagation are related but distinct. Inferring a constant restriction is a rewrite; learning which keys actually survived a build requires execution. Both must respect barriers such as outer joins, aggregation and LIMIT.

## 04.5 Ordering predicates

`FilterOrder` can arrange eligible conditions using cost and selectivity information. A cheap selective condition can avoid an expensive string or function evaluation. It must not reorder operations whose errors or volatility make the order semantically significant. [Filter order](../../../crates/brew-logical-planner/src/optimizer/reorder.rs)

## 04.6 Evidence

Verify the output schema and before/after bindings for projection changes, and result equality for null-sensitive movement. For performance, record columns read, parts skipped and rows decoded alongside end-to-end time. A narrower printed plan alone does not prove fewer bytes were read. [Workload measurement](11-clickbench.md), [testing](12-explain-and-testing.md)
