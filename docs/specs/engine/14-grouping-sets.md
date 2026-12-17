# Grouping sets

## SQL and binding

Both parser transforms preserve structured grouping items: expressions, empty sets, composite tuples, `ROLLUP`, `CUBE`, and nested `GROUPING SETS`. Ordinary `GROUP BY` retains its existing flat representation. Explicit `ROW(...)` remains a scalar row expression; grouping tuples retain their composite-item meaning.

The binder expands a product of grouping items into ordered set instances. `ROLLUP((a,b),c)` expands to `(a,b,c)`, `(a,b)`, `()`. `GROUPING SETS ((a),(a),())` retains both `(a)` instances. Equal expressions share a key position, and repeated positions within one set are removed; equal set instances are retained. Expansion is bounded at 65535 instances and nesting depth 64. The full key layout is limited to 63 keys.

`GROUPING` and `GROUPING_ID` accept up to 63 arguments that match bound grouping expressions. An empty argument list uses every grouping key in binding order. They cannot occur in `WHERE` or inside an aggregate argument. The result is `BIGINT`, following the DuckDB reference. Each result bit says whether its argument is absent from the current set; the rightmost argument supplies the least significant bit. An actual NULL key still has a zero bit. Calls over ordinary grouping keys return zero.

Binding completes aggregate arguments before HAVING, windows and final ordering. Complex ORDER BY expressions may read target aliases through a lower projection that materializes each target once. Sorting on a target containing a volatile function or scalar subquery must not run that target again.

Implementation: [grouping AST](../../../crates/brew-parser/src/ast.rs), [expansion and GROUPING binding](../../../crates/brew-logical-planner/src/bind/binder/grouping.rs), [ORDER BY materialization](../../../crates/brew-logical-planner/src/bind/binder/order_limit.rs).

## Relation and physical contract

`GroupingSets` has one input, a binding index, all grouping expressions, an ordered list of active-key-position lists, and aggregate roots. Its output is:

```text
all grouping keys | internal BIGINT mask | aggregate results
```

The mask's fixed position allows binding more aggregate calls without moving existing mask references. Missing keys are typed NULLs. The physical schema marks group fields nullable and the mask required. Set ordinal is runtime identity, not a SQL output column. It distinguishes duplicate instances even when their masks and keys are identical.

The relation is a pipeline breaker, carries no row IDs, and proves no ordinary aggregate uniqueness or input order. Existing ordinary `Aggregate` rewrites do not match it. Input-column pruning reads its keys, aggregate arguments and filters; the mask reads no child column. Expression visitors and physical rewrites retain separate group and aggregate scopes. Physical execution uses the authoritative rewritten expression roots rather than stale arena-list references.

Implementation: [logical operator](../../../crates/brew-logical-planner/src/operators/grouping_sets.rs), [physical operator](../../../crates/brew-physical-planner/src/operators/grouping_sets/mod.rs), [physical planning](../../../crates/brew-physical-planner/src/planner/plan_aggregate.rs).

## Vector execution

One input pipeline feeds all grouping-set states. Each worker settles marked rows and evaluates the required scalar roots once per batch. Each set maps those vectors to its own instance of the existing aggregate kernel. The evaluated-vector list is cleared between batches. Duplicate set instances own distinct states. Aggregate DISTINCT, filters, NULL handling, accumulation and spilling are the ordinary kernel's operations.

All states share the query's `Memory` account. Finalization visits sets sequentially on the existing worker lease; each kernel may use that lease in parallel. The result source numbers chunks across the set buffers and adds omitted-key NULL vectors and the mask while reading each chunk. It does not gather another full copy of all result rows. Empty input produces one row for each empty set and none for a nonempty set. This also holds when the SQL projects no aggregate result.

Cancellation is checked before evaluating a batch and between sets, combining states and finalizing sets. A failed or cancelled execution drops its states; executing a prepared statement again constructs new states.

The compiled backend declines this physical family during preparation. `engine='compiled'` uses the existing vectorized fallback and refusal log. This is not native compiled grouping-set execution.

Implementation: [grouping-set sink/source](../../../crates/brew-physical-planner/src/operators/grouping_sets/state.rs), [shared aggregate kernel](../../../crates/brew-physical-planner/src/operators/aggregate/sink.rs), [pipeline lowering](../../../crates/brew-exec-vectorized/src/build/pipeline_builder.rs).

For grouping sets containing both the full grouping key and subtotals, the pre-grouping optimizer can aggregate signed integer sums by the full key first. The lower aggregate exports its exact sum state. The upper grouping sets combine those states and a projection finalizes each sum. The 128-bit accumulator holds the sum of up to 2^64-1 signed 64-bit values. DISTINCT, aggregate filters and floating sums keep their original aggregation path. `SET explain_output=OPTIMIZED_ONLY` exposes the resulting logical operators and aggregate calls.

## Validation and reproduction

[SQL tests](../../../crates/brew/tests/grouping_sets.rs) cover missing and actual NULLs, repeated/empty sets, composite rollups, cubes, bit order, DISTINCT/FILTER/AVG, HAVING/windows, volatile single evaluation, prepared reuse, parallel batches, memory failure and cancellation. [Logical tests](../../../crates/brew-logical-planner/tests/grouping_sets.rs) cover schema, serialization, expansion limits, pruning and optimizer boundaries. Parser tests compare both transforms.

The full-result tool uses querybrew's actual SQL selection, preserves repeated output names, compares column names/types, integers and decimals exactly, and applies fixed floating tolerances (absolute `1e-7`, relative `1e-9`). Unordered answers retain duplicate occurrences. Ordered answers permit permutations only inside proven equal visible sort-key groups. A changed LIMIT boundary bag requires an untruncated-reference proof; otherwise the tool reports a pending difference and fails. It never treats execution success as answer correctness.

Use querybrew's prepared Python environment and existing databases. Collection writes DESCRIBE metadata, every original result row, SQL identities, binary/image identity, stderr and execution metrics. Database opens are read-only; collection timings are not benchmark samples.

```sh
../querybrew/.venv/bin/python xtask/src/tpcds_validate.py test
../querybrew/.venv/bin/python xtask/src/tpcds_validate.py collect \
  --querybrew ../querybrew --brew-binary target/release/brew \
  --database /path/to/tpcds.brewdb --output target/querybrew/tpcds-candidate
../querybrew/.venv/bin/python xtask/src/tpcds_validate.py collect \
  --querybrew ../querybrew --duckdb-image duckdb/duckdb:2.0.0 \
  --database /path/to/tpcds.duckdb --output target/querybrew/tpcds-reference
../querybrew/.venv/bin/python xtask/src/tpcds_validate.py compare \
  --querybrew ../querybrew --reference target/querybrew/tpcds-reference \
  --candidate target/querybrew/tpcds-candidate --output target/querybrew/tpcds-comparison.json
```

Collection can select `--engine compiled`, `--threads 1`, or `--graph-sections off`. The query set remains all 103 statements. Querybrew's benchmark runner remains responsible for warmups, repetitions and per-query median/IQR measurements; `cargo xtask bench tpcds` selects its SF10 configuration.

The initial implementation artifacts are under `target/querybrew/tpcds-implementation-2026-12-10/`. A 600,000-row CUBE with 850,038 result groups matched at 1GB, 96MB and 64MB budgets; the bounded run peaked at 53,819,488 bytes. Its file trace proved creation and successful unlinking of 15 aggregate spill files. The existing generic spill writer does not populate `bytes_spilled`, so its zero metric is not evidence of no spilling. Raw file tracing is retained separately.

The fixed 103-query workload passed full-answer comparison at SF1 and SF10. Per-query timings, backend coverage, resource measurements and independent regression checks are recorded in the [TPC-DS performance and correctness report](../perf/210-tpcds-full-query-support.md).
