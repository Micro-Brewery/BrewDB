# Planner

The [logical planner](../../../crates/brew-logical-planner/src/planner.rs) produces a bound plan. Mandatory correlation lowering precedes the [ordered passes](03-the-pass-pipeline.md). The [physical planner](../../../crates/brew-physical-planner/src/planner/physical_planner.rs) lowers the optimized plan for both execution backends.

For an example, follow a projected scan from [column pruning](04-pushdown.md) through [input binding and filter placement](../operators/31-physical-scan-filter-project.md) to [pipeline preparation](16-pipeline-program.md). For writes, see [Insert](../operators/35-insert.md).

## Reading map

| Topic | Document | Implementation entry |
| --- | --- | --- |
| Parsing, binding and routing | [Front end](01-the-front-end.md) | `Database`, `Binder` |
| Representation and properties | [Plan and architecture](02-what-a-plan-is.md) | `Plan` |
| Rewrites and controls | [Pass pipeline](03-the-pass-pipeline.md) | `PASSES`, `Pass`, `Context` |
| Expressions, columns and predicates | [Pushdown](04-pushdown.md) | `fold`, `filter`, `columns` |
| Correlation and null semantics | [Subqueries](05-subquery-unnesting.md) | `unnest`, `domain`, `semi` |
| Classes, provenance and costs | [Statistics](06-cardinality-and-cost.md) | `Stat<T>`, `Facts` |
| Bounded search | [Join ordering](07-join-ordering.md) | `order` |
| RPT and exact reduction | [Predicate transfer](08-predicate-transfer.md) | `consistent`, `Reducer`, `reach` |
| Build-side filters and feedback | [Runtime decisions](09-runtime-filters-and-adaptivity.md) | `Sideways`, `brew_common::seam` |
| Implementation and layout choices | [Physical planning](10-physical-planning.md) | `PhysicalPlan`, `PhysicalPlanner` |
| Workload effects | [ClickBench](11-clickbench.md) | querybrew, scan and aggregate paths |
| Diagnostics and verification | [EXPLAIN and testing](12-explain-and-testing.md) | plan tests, metrics |
| Coverage and unresolved design | [Remaining work](13-the-plan.md) | capability table and exit criteria |
| Delivery checks | [Checklist](14-checklist.md) | regression workflow |
| Primary sources and limits | [Research](15-research-and-design.md) | bibliography |
| Executable representations | [Pipeline program](16-pipeline-program.md) | `brew-pipeline`, `brew_exec_compiled::pipe`, QIR |
| Encodings and compiler tiers | [Specialization](17-specialization.md) | vector forms, `ExpressionExecutor`, `brew-exec-compiled` |

Start with the architecture, statistics contract and reduction chapters. Plan-only rewrites belong in named passes. Representation choices belong at construction or physical lowering. Decisions requiring actual build keys, vector forms or memory pressure belong at the runtime boundary that has that information.

Correctness-changing rewrites require proof. Exact statistics must apply to the statement's data generation. A Bloom filter may retain extra rows but must never remove a matching row. Exact membership on one edge does not establish complete reduction across a query.

[Execution](../engine/00-README.md) covers scheduling and backend admission. [Storage](../storage/00-README.md) describes persisted statistics and relationships. The [compiler](../compiler/00-README.md), [statistics](../stats/00-README.md) and [graph](../graph/00-README.md) series preserve the earlier proposals.

Use [dated measurements](../perf/README.md) for the evidence behind individual changes and [the current runner](../bench/15-brewdb-bench.md#current-runner) to collect new results.
