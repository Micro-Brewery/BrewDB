# Coverage and remaining design work

## 13.1 Implemented baseline

This inventory is checked against revision `fd14a363556c3864f4e493d50b132611ba461e3e`. It replaces the old implementation stages and churn counts; it is not a new benchmark result.

| Earlier goal | Present evidence | Remaining boundary |
| --- | --- | --- |
| Projection and predicate pushdown | Named passes and projected scans | Shape-specific semantics and coverage |
| Subquery unnesting | Mandatory lowering, domain/delim and semi rewrites | Unsupported correlated shapes decline |
| Facts with classes | `Stat<T>`, Use API, generation-tagged counts and plan statistics | Not every proposed statistic has a producer/consumer |
| Join ordering | Greedy plus bounded DPccp | No general DPhyp or wall-clock rollback deadline |
| Exact reduction | Graph paths and Consistent MIN/MAX reducer | No universal LargestRoot/SafeSubjoin transfer phase |
| Physical plan | Compiled `Rel`; vectorized builder choices | No common explicit physical artifact for both engines |
| Pipeline representation | Vectorized graph; compiled stages and QIR | No common interpreted block program |
| Encoded execution | Several admitted native/vector paths | No universal representation negotiation pass |
| Compiler backends | Interpreter, direct and optional Cranelift | Coverage and platform/feature admission |
| Strategy forcing | Registered compaction seam and separate rule controls | Not every aggregate/join path registered |
| Metrics | Phase, pipeline, operator and estimate reports | Counter coverage and automated cross-product sweeps |

Sources are linked from [the index](00-README.md) and the topic chapters. A crate name or setting catalog entry alone is not evidence that a proposed capability works.

## 13.2 Retained design principles

Make semantic rewrites named and independently testable. Keep class and provenance with facts. Place implementation choices at the earliest point with the required information. Declare state ownership and pipeline dependencies. Preserve a reference path and an observable fallback for every new specialization.

Separate query correctness from speed. Cost estimates can choose equivalent implementations; they cannot prove uniqueness, totality or a metadata answer. Exactness on one reduction edge does not prove complete reduction across a cyclic or incompletely scheduled query.

## 13.3 Incremental work and exit criteria

| Work | Concrete deliverable | Exit evidence |
| --- | --- | --- |
| Attribute vectorized physical choices | Named decisions with reasons and actual consumers | Before/after plans, results and no unexplained per-query regression |
| General transfer scheduling | Region admission, key normalization, valid tree and safe order policy | Result differential, per-edge work and worst-case intermediate sizes |
| Extend fact coverage | Producer, generation/scope contract and consuming decision | Class/provenance diagnostics and invalidation tests |
| Broaden plan/lowering captures | Stable dumps for implemented artifacts | Reviewed diffs and round trips where a parser exists |
| Representation negotiation | Bounded requirements/capabilities and decode fallback | Encoded/decoded results and bytes moved |
| Strategy comparison | Forceable real implementations | Correctness, memory and per-query timings across hardware |
| Spill coverage | Explicit state transitions and supported fallback | Memory pressure, bytes spilled and latency curve |

These are independent changes, not a new ten-phase engine rewrite. Reuse current compiler artifacts where their contracts fit; do not add a new IR because the September diagram had an empty slot.

## 13.4 Open questions

**Snapshot validity.** Catalog fact generations exist. For each additional persisted or observed statistic, what binds it to the statement snapshot and what happens after writes? A stale exact value must never license a rewrite.

**Link and reducer coverage.** How many edges in TPC-H, JOB, CEB and foreign-format queries use exact graph sets, ordinary exact key sets, Bloom filters or no reduction? Publish the counts beside timings.

**Physical and program separation.** Which vectorized decisions need a persistent artifact, and which can be recorded directly by construction? Compare concrete consumers before introducing another tree/parser pair.

**Shared versus partitioned aggregation.** What wins for the actual cardinality, skew, worker count and hardware? Keep this a measurement question rather than an architecture axiom.

**Unknown statistics.** How much does the default plan lose on external data with few usable facts? Measure before adding bind-time sampling or a new feedback mechanism.

**Kernel budget.** Which encoding/type/operation combinations justify generated fast paths, and how much verification do they require? Decode remains the fallback.

**Cost portability.** Which choices change under different cache, memory and storage ratios? A near-tie default does not establish that one fitted model travels.

**State and lowering coverage.** Can additional vectorized and compiled paths share tested primitives without forcing all operators into a speculative fixed block count? Window, recursion and null-sensitive joins are explicit stress cases.

## 13.5 Workload gates

Single-table ClickBench validates pruning, grouping, ordering and representation paths. Join workloads validate reduction and order separately. A suite mean cannot establish that no query regressed. Historical papers motivate experiments; they do not supply brewdb's before/after results. [Measurement and delivery](14-checklist.md)
