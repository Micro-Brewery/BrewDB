# Coverage and remaining storage work

## 12.1 Implemented baseline

The [storage guide](00-README.md) links each capability to its implementation. The questions below concern coverage beyond those paths.

| Earlier topic | Current implementation | Boundary |
| --- | --- | --- |
| Single-file column storage | Format 31, table catalog and lazy directories | Not DuckDB file compatibility |
| Scalar persistence | Typed page encodings | Concrete type admission remains |
| Nested and VARIANT persistence | Row byte strings in variable-length columns | No nested child-page storage or VARIANT shredding |
| Streaming load | Preparation, dictionary merge, page construction and placement | Working set includes global and in-flight state |
| Stable codes | Admitted global dictionary domains | Demotion and expression boundaries limit coverage |
| Pruning and summaries | Stripe/part ranges, statistics and admitted exact shortcuts | Scope, generation and certificates required |
| Late payload fetch | Eligible plan rewrite and native sparse selection | Not universal across all query shapes |
| Multiple tables | One catalog generation publishes table-directory references | SQL transaction durability also uses WAL |
| WAL and updates | Journal, replay, native overlays and mutable storage primitives | Operation/sync-policy admission matters |
| Space reuse | Free extents with slot and reader holds | One process per database file |
| Access structures | Graph, postings, text sketches, indexes and projections | Each has independent build/admission limits |
| External reuse | Admitted Parquet native mirrors | Separate from direct decoder measurements |
| Page retention | Shared clock-like pool and reader shelves | Not a hard bound on total RSS |
| I/O concurrency | Local blocking worker pool and positional access | Not io_uring, direct I/O or object storage |

The linked topic chapters identify source and consumer entry points. Current coverage cannot be inferred from a historical file-version number or a proposed command.

## 12.2 Work-driven access goals

Read cost should track referenced columns, candidate rows/parts and required output as far as the access path permits. Dictionary predicates can move repeated work from rows to distinct values. Encoded aggregates can work over codes or runs. Late fetch can avoid wide payload before TopN.

These are optimization goals, not universal complexity guarantees in output size. An arbitrary predicate may need to inspect many distinct values to prove one result, and exact high-cardinality grouping may need substantial state. Evaluate total scan, metadata and operator work rather than replacing a lower bound with a slogan.

Scaling tests should vary both rows and the relevant domain, group count, selectivity or output size. A fitted slope on one workload does not establish every case.

## 12.3 Open design questions

**Nested layout and shredding.** Which workloads justify child columns or typed VARIANT subcolumns? Specify residual values, missing/null semantics, reconstruction, field projection and mutation before claiming columnar nested storage.

**Dictionary economics.** How should admission, demotion, payload placement and mixed representations balance write memory, file bytes, expression performance and stable-code reuse? Measure the whole load and query mix.

**Metadata and open cost.** Which eager catalog facts and lazy table structures dominate small queries? Keep required correctness metadata distinct from optional acceleration.

**Fact invalidation.** Which summaries can be widened or patched exactly after each write shape, and which must become Unknown? Match snapshot visibility, not only physical file existence.

**Derived-structure coverage.** How often do postings, graph sections and sorted projections get built and used on native and external workloads? Include construction and rebuild cost.

**Memory envelope.** What state remains outside reservation and cache budgets, and how do per-column floors and live result handles affect it? Prove a bound for the actual path before claiming bounded RSS.

**I/O backends.** Is the worker pool or its copy/coalescing behavior a measured bottleneck? Additional backends need a workload, error/cancellation contract and separate cold-cache evidence.

**Mirror identity and lifecycle.** Which source forms/options can safely reuse mirrors, how is invalidation tested and how is derived cache space managed? Include first-use work in the chosen benchmark scenario.

**Compatibility.** Which DuckDB file versions and operations would a reader or writer support? Verification would need fixtures for each supported version and an independent reader for exported files.

## 12.4 Exit evidence for extensions

Each extension needs a producer/consumer pair, a precise admission rule, integrity and generation behavior, an ordinary fallback where optional and a deliberate test of both paths.

Measure byte cost and build time with read/query effects. Run final baseline/candidate release builds sequentially and report per-query regressions. A smaller native file can load or query more slowly; one dimension cannot stand in for the others.

The historical notes remain available for comparisons and refuted assumptions, but their proposed priorities are not a current implementation schedule. [Evidence](../perf/storage/00-README.md), [measurement](11-measurement-and-testing.md)
