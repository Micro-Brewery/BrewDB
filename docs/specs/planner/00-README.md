# Planner

This consolidated design describes brewdb at `fd14a363556c3864f4e493d50b132611ba461e3e`, workspace version `0.10.16`, checked on 18 November 2026. It replaces the September planner designs with one account of the implemented interfaces, their correctness constraints and remaining work. Source links identify current behavior. Proposed interfaces are labeled as proposals.

The binder produces a typed `brew_plan::Plan`. Mandatory correlation lowering precedes 42 ordered optimizer passes. The default vectorized engine constructs executable pipelines directly from the optimized plan. The optional compiled engine has its own physical tree, pipeline graph and QIR lowering, with vectorized fallback when admission declines. [Optimizer](../../../crates/brew-optimizer/src/lib.rs), [construction](../../../crates/brew-exec/src/build.rs), [compiler](../../../crates/brew-qc/src/lib.rs)

## Reading map

| Topic | Document | Implementation entry |
| --- | --- | --- |
| Parsing, binding and routing | [Front end](01-the-front-end.md) | `Database`, `brew-bind` |
| Representation and properties | [Plan and architecture](02-what-a-plan-is.md) | `brew-plan` |
| Rewrites and controls | [Pass pipeline](03-the-pass-pipeline.md) | `PASSES`, `Pass`, `Context` |
| Expressions, columns and predicates | [Pushdown](04-pushdown.md) | `fold`, `filter`, `columns` |
| Correlation and null semantics | [Subqueries](05-subquery-unnesting.md) | `unnest`, `domain`, `semi` |
| Classes, provenance and costs | [Statistics](06-cardinality-and-cost.md) | `Stat<T>`, `Facts` |
| Bounded search | [Join ordering](07-join-ordering.md) | `order` |
| RPT and exact reduction | [Predicate transfer](08-predicate-transfer.md) | `consistent`, `Reducer`, `reach` |
| Build-side filters and feedback | [Runtime decisions](09-runtime-filters-and-adaptivity.md) | `Sideways`, `brew-seam` |
| Implementation and layout choices | [Physical planning](10-physical-planning.md) | `build`, `brew-qc-plan` |
| Workload effects | [ClickBench](11-clickbench.md) | querybrew, scan and aggregate paths |
| Diagnostics and verification | [EXPLAIN and testing](12-explain-and-testing.md) | plan tests, metrics |
| Coverage and unresolved design | [Remaining work](13-the-plan.md) | capability table and exit criteria |
| Delivery checks | [Checklist](14-checklist.md) | regression workflow |
| Primary sources and limits | [Research](15-research-and-design.md) | bibliography |
| Executable representations | [Pipeline program](16-pipeline-program.md) | `brew-pipeline`, `brew-qc-pipe`, QIR |
| Encodings and compiler tiers | [Specialization](17-specialization.md) | vector forms, `prepared`, `brew-qc` |

Start with the architecture, statistics contract and reduction chapters. Plan-only rewrites belong in named passes. Representation choices belong at construction or physical lowering. Decisions requiring actual build keys, vector forms or memory pressure belong at the runtime boundary that has that information.

Correctness-changing rewrites require proof. Exact statistics must apply to the statement's data generation. A Bloom filter may retain extra rows but must never remove a matching row. Exact membership on one edge does not establish complete reduction across a query.

[Engine](../engine/00-README.md) owns current operators and scheduling; [compiler](../compiler/00-README.md) owns compiled lowering; [statistics](../stats/00-README.md) and [graph](../graph/00-README.md) own persisted facts and relationships. This folder states the planner contracts without treating dated proposals as implementation evidence.

The two former designs are merged here. September corpus totals, file-size inventories and implementation schedules are retired as current baselines. Dated measurements remain under [perf](../perf/README.md). This consolidation is a source audit, not a new performance measurement.
