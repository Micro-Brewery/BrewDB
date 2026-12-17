# EXPLAIN and verification

## 12.1 Structural checks

The plan supports printing, parsing and validation. Round-trip and property tests verify references, outputs and serialization; named pass tests check transformed plans. The debug optimizer also checks root width and settling of the ordered sequence. [Round trips](../../../crates/brew-logical-planner/tests/plan_roundtrip.rs), [properties](../../../crates/brew-logical-planner/tests/plan_property.rs), [driver](../../../crates/brew-logical-planner/src/optimizer/mod.rs)

A structurally valid plan can still return a wrong answer. Result tests cover SQL semantics, errors and null behavior. Tests should exercise the proof boundary and a declined or fallback case, not merely duplicate the implementation's branch condition.

## 12.2 Differential axes

| Axis | Available mechanism | Limitation |
| --- | --- | --- |
| Optional pass | `disabled_optimizers` | Accepted names can have no local implementation; mandatory lowering remains |
| Statistics and special rules | Named rule controls | One setting may affect several consumers |
| Graph reduction | Graph/rule controls and result comparisons | Coverage requires eligible relationships |
| Registered strategy | Seam policy or pin | Only registered implementations are selectable |
| Engine and compiled tier | Engine and applicable tier controls | Record refusals and fallback |
| Threads | Same data and SQL at fixed worker counts | Respect declared floating-point determinism |
| Encoded versus decoded path | Applicable rule or lower-level vector tests | No universal switch proves every encoding was removed |

There is no completed automatic sweep over every executor strategy merely because these controls exist. A differential must confirm both intended paths ran. [Planning tests](../../../crates/brew/tests/planning.rs), [reduction tests](../../../crates/brew/tests/reduction.rs), [consistent tests](../../../crates/brew/tests/consistent.rs), [reproducibility](../../../crates/brew/tests/reproducible.rs)

## 12.3 EXPLAIN surfaces

Ordinary EXPLAIN prints the optimized relational plan. EXPLAIN ANALYZE runs it and adds recorded execution information. Compiler-specific EXPLAIN CODEGEN exposes supported compiled stages and generated representation. Consult the parser and database handling before documenting an additional option. [Plan rendering](../../../crates/brew-logical-planner/src/explain/mod.rs), [database routing](../../../crates/brew-engine/src/query.rs)

The former five proposed forms, including a generic annotated-plan and shared PROGRAM printer, are not five implemented universal interfaces. Additional physical or lowering dumps need their own stable format and coverage tests.

## 12.4 Metrics and estimates

The versioned metrics document records settings, outcome, phase timings, estimates, strategies, pipelines and operators. EXPLAIN ANALYZE and the Rust result API expose execution evidence. Q-error is computed separately from end-to-end query time. [Schema](../../../crates/brew-common/src/metrics/document.rs), [q-error](../../../crates/brew-common/src/metrics/qerror.rs), [metrics workflow](../engine/13-measurement.md)

A zero counter can mean missing instrumentation. Peak operator reservations differ from RSS; summed operator wall time differs from query wall time. Record their scopes.

## 12.5 Plan stability

A reproducible plan capture fixes revision, schema, data generation, statistics availability, SQL, settings and engine. Warm any statistic source whose availability would otherwise vary. Persist both plans and the facts that explain a change.

A reviewed plan diff is useful evidence; it does not mean the repository already has an exhaustive golden corpus for every logical, physical and program stage. Extend that coverage incrementally where formats and consumers exist.

## 12.6 Diagnosis and bisection

For a wrong result or regression, save a minimal SQL reproduction and the original settings. Change one applicable control at a time, inspect the resulting plan and verify the intended path changed. For interacting passes, a single-disable sweep may not isolate the cause; report the actual minimal combination found.

The earlier proposed universal automatic bisector is not an existing command. Named passes, rules and compiler dumps are the available building blocks.

## 12.7 Performance and planning time

Planning time is part of client latency. Compare release builds sequentially with the same querybrew configuration and keep per-query medians and IQRs. Search-budget changes need large-region cases as well as small-query overhead measurements.

For an investigation, use the benchmark runner to reproduce and measure, and the profiler to diagnose. Save raw output under target and a dated note under perf. [Repository checklist](14-checklist.md), [performance notes](../perf/README.md)

## 12.8 Coverage and compatibility

The sibling testing repository supplies the compatibility corpus. A complete full regression reaches its corpus stage and runs the workspace MSRV check. Local results are separate from remote CI for the latest pushed commit.

This documentation consolidation uses prose, link and diff checks. It does not claim a new engine regression run or benchmark result. Code or PR delivery must follow the stronger workflow in [the checklist](14-checklist.md).
