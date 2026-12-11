# Grouping sets

## SQL and binding

Both parser transforms preserve structured grouping items: expressions, empty sets, composite tuples, `ROLLUP`, `CUBE`, and nested `GROUPING SETS`. Ordinary `GROUP BY` retains its existing flat representation. Explicit `ROW(...)` remains a scalar row expression; grouping tuples retain their composite-item meaning.

The binder expands a product of grouping items into ordered set instances. `ROLLUP((a,b),c)` expands to `(a,b,c)`, `(a,b)`, `()`. `GROUPING SETS ((a),(a),())` retains both `(a)` instances. Equal expressions share a key position, and repeated positions within one set are removed; equal set instances are retained. Expansion is bounded at 4096 instances and nesting depth 64. The full key layout is limited to 63 keys.

`GROUPING` and `GROUPING_ID` require 1 to 63 arguments that match bound grouping expressions. They cannot occur in `WHERE` or inside an aggregate argument. The result is `BIGINT`, following the DuckDB reference. Each result bit says whether its argument is absent from the current set; the rightmost argument supplies the least significant bit. An actual NULL key still has a zero bit. Calls over ordinary grouping keys return zero.

Binding completes aggregate arguments before HAVING, windows and final ordering. Complex ORDER BY expressions may read target aliases through a lower projection that materializes each target once. Sorting on a target containing a volatile function or scalar subquery must not run that target again.

Implementation: [grouping AST](../../../crates/brew-parser/src/ast.rs), [expansion and GROUPING binding](../../../crates/brew-logical-planner/src/bind/binder/grouping.rs), [ORDER BY materialization](../../../crates/brew-logical-planner/src/bind/binder/order_limit.rs).

## Relation and physical contract

`GroupingSets` has one input, a binding index, all grouping expressions, an ordered list of active-key-position lists, and aggregate roots. Its output is:

```text
all grouping keys | internal BIGINT mask | aggregate results
```

The mask's fixed position allows binding more aggregate calls without moving existing mask references. Missing keys are typed NULLs. The physical schema marks group fields nullable and the mask required. Set ordinal is runtime identity, not a SQL output column. It distinguishes duplicate instances even when their masks and keys are identical.

The relation is a pipeline breaker, carries no row IDs, and proves no ordinary aggregate uniqueness or input order. Existing ordinary `Aggregate` rewrites do not match it. Input-column pruning reads its keys, aggregate arguments and filters; the mask reads no child column. Expression visitors and physical rewrites retain separate group and aggregate scopes. Physical execution uses the authoritative rewritten expression roots rather than stale arena-list references.

Implementation: [logical operator](../../../crates/brew-logical-planner/src/operators/grouping_sets.rs), [physical operator](../../../crates/brew-physical-planner/src/operators/grouping_sets.rs), [physical planning](../../../crates/brew-physical-planner/src/planner/plan_aggregate.rs).

## Vector execution

One input pipeline feeds all grouping-set states. Each worker settles marked rows and evaluates the required scalar roots once per batch. Each set maps those vectors to its own instance of the existing aggregate kernel. The evaluated-vector list is cleared between batches. Duplicate set instances own distinct states. Aggregate DISTINCT, filters, NULL handling, accumulation and spilling are the ordinary kernel's operations.

All states share the query's `Memory` account. Finalization visits sets sequentially on the existing worker lease; each kernel may use that lease in parallel. The result source numbers chunks across the set buffers and adds omitted-key NULL vectors and the mask while reading each chunk. It does not gather another full copy of all result rows. Empty input produces one row for each empty set and none for a nonempty set. This also holds when the SQL projects no aggregate result.

Cancellation is checked before evaluating a batch and between sets, combining states and finalizing sets. A failed or cancelled execution drops its states; executing a prepared statement again constructs new states.

The compiled backend declines this physical family during preparation. `engine='compiled'` uses the existing vectorized fallback and refusal log. This is not native compiled grouping-set execution.

Implementation: [grouping-set sink/source](../../../crates/brew-exec-vectorized/src/aggregate/grouping_sets.rs), [shared aggregate kernel](../../../crates/brew-exec-vectorized/src/aggregate/group.rs), [pipeline lowering](../../../crates/brew-exec-vectorized/src/build/pipeline_builder.rs).

## Validation and reproduction

[SQL tests](../../../crates/brew/tests/grouping_sets.rs) cover missing and actual NULLs, repeated/empty sets, composite rollups, cubes, bit order, DISTINCT/FILTER/AVG, HAVING/windows, volatile single evaluation, prepared reuse, parallel batches, memory failure and cancellation. [Logical tests](../../../crates/brew-logical-planner/tests/grouping_sets.rs) cover schema, serialization, expansion limits, pruning and optimizer boundaries. Parser tests compare both transforms.
