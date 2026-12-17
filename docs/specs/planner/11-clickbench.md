# Workload effects and ClickBench

## 11.1 What this workload exercises

ClickBench's 43 queries read one wide hits table. There is no multi-table join graph, so query-wide RPT does no work for this suite. Its main planner contributions are projection and predicate placement, aggregate rewrites, representation preservation, metadata answers, TopN and late fetch.

TPC-H, JOB, CEB and TPC-DS exercise different combinations of join order, correlation, key reduction and physical joins. A ClickBench improvement does not establish join robustness, and an RPT result does not explain a single-table ClickBench gain.

## 11.2 Implemented mechanisms

| Query shape | Relevant path | Evidence to retain |
| --- | --- | --- |
| Narrow projection on a wide table | Unused columns and source projection | Columns and bytes read |
| Selective date or numeric predicate | Pushdown, bounds and native filtering | Parts skipped, rows decoded |
| Grouping on string columns | Stable codes or general key path | Actual representation and dictionary domain |
| Small bounded numeric key | Dense aggregation admission | Domain, state size and chosen path |
| Ordered grouping key | Closed-group path | Ordering proof and group completion |
| Exact count, sum or extreme | Supported summary answer | Exact source and whether a scan ran |
| Count TopN | Frequency certificate or bounded grouped output | Proof/fallback and rows processed |
| ORDER BY with LIMIT | TopN and possible late fetch | Candidate count and payload gathered |
| Grouped DISTINCT | Specialized sets, exchanges or rewrite | State, duplicate semantics and merge work |
| String predicates and functions | Prepared expressions and eligible kernels | Calls, decoded bytes and actual form |

The source implementation determines coverage for each shape. No table here promises that every spelling or expression gets the specialized path. [Pruning](../../../crates/brew-logical-planner/src/optimizer/columns.rs), [builder](../../../crates/brew-exec-vectorized/src/build/pipeline_builder.rs), [aggregation](../engine/07-aggregate.md), [expressions](../engine/04-expressions.md)

## 11.3 Reproducing a claim

Use the querybrew workload files and resolved runner configuration rather than a rewritten query that removes casts, functions or ordering. Record native or external input, loaded revision, row count, schema, ordering, statistics and query settings.

The current wrappers run all 43 ClickBench queries and all 22 TPC-H SF10 queries. Workload counts are runner coverage, not a claim that all data is installed or that this documentation change reran them. [Current runner](../bench/15-brewdb-bench.md#current-runner)

Historical official-result totals, September compatibility percentages and expected per-pass speedups are not current brewdb measurements. Dated investigations keep their own revisions and artifacts under [perf](../perf/README.md).

## 11.4 Interpreting an improvement

A summary answer and a faster scan solve different amounts of work. Record whether data was scanned before attributing time to vector kernels. Code grouping avoids string hashing only when a stable dictionary identity is retained. A TopN bound can reduce materialized candidates without eliminating the full input scan or group state.

Keep end-to-end time, phase time, worker CPU, peak RSS, accounted memory and I/O scope distinct. An operator-local gain can lose overall through extra setup, materialization or threads. [Measurement](../engine/13-measurement.md)

## 11.5 Regression comparison

Run baseline and candidate release builds sequentially on the same machine, data and settings, preserving warmups and repetitions. Keep per-query medians, IQRs, failures and raw samples. Explain regressions individually rather than hiding them in a suite total. [Delivery checklist](14-checklist.md)
