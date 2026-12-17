# Strategy registration and runtime decisions

## 12.1 Implemented choices

Runtime decisions occur at several levels. Vector kernels dispatch on types, validity and physical forms. Scans choose sparse or contiguous reads and whether to enumerate graph candidates. Aggregates select state and exchange representations. Pipeline width depends on available work and operator costs. Compiler tier selection applies when the compiled engine is enabled. These mechanisms have their own data and admission tests. [Scan decisions](../../../crates/brew-exec-vectorized/src/scan/source.rs), [aggregate choices](../../../crates/brew-physical-planner/src/operators/aggregate/sink.rs), [pipeline widths](../../../crates/brew-pipeline/src/pipeline.rs), [compiler tiers](../../../crates/brew-exec-compiled/src/driver/tier.rs)

## 12.2 Registry

`brew_common::seam` defines `SeamId`, `Strategy`, `Registry`, `Context` and settings. Registration is explicit and immutable after assembly. A registry records its reference and default implementation. Selection considers policy, pins and applicability and records the choice reason. [Registry](../../../crates/brew-common/src/seam/registry.rs), [strategy contract](../../../crates/brew-common/src/seam/strategy.rs), [context](../../../crates/brew-common/src/seam/context.rs)

`brew_physical_planner::registries` currently registers only `chunk.compaction`, with `never`, `fixed-threshold` and `learned-gain`. `brew_strategies()` reports these and the other named seams with null implementation columns. A named seam alone establishes no executable alternative. [Assembly](../../../crates/brew-physical-planner/src/register.rs), [SQL strategy table](../../../crates/brew-system-tables/src/strategies.rs), [compaction implementations](../../../crates/brew-pipeline/src/compact.rs)

## 12.3 Policies and controls

| Policy | Implemented behavior |
| --- | --- |
| `reference` | Select the registry's reference, taking precedence over pins |
| `default` | Use the registered default or applicable reference |
| Per-seam pin | Select the requested registered implementation, validating applicability |
| `adaptive-bandit` | Return an error because the adaptive registry policy is unimplemented |

Settings accept canonical seam names and supported underscore spellings. SQL hints are parsed and applied over a statement-local copy of the session seam settings. They can only select implementations that are actually registered. [Policy](../../../crates/brew-common/src/seam/policy.rs), [setting names and hints](../../../crates/brew-common/src/seam/settings.rs), [statement hint integration](../../../crates/brew-engine/src/query.rs)

The reference mode covers registered seams. Specialized executor paths controlled by optimizer rules, graph settings or the selected engine have their own controls. For a comparison, identify which concrete path each setting changes. [Rule controls](../../../crates/brew-common/src/rules.rs), [engine settings](../../../crates/brew-engine/src/settings.rs)

## 12.4 Kernel and scan selection

Prepared recipes can retain lookup and comparison setup. Kernels select loops from the current physical form and validity, and native scans can compare observed costs of alternative key reads. Graph restriction planning also checks density before committing to adjacency enumeration. These local decisions can change work without changing the logical query. [Prepared recipes](../../../crates/brew-expr/src/predicate/prepare.rs), [kernel dispatch](../../../crates/brew-expr/src/predicate/compare.rs), [scan cost choices](../../../crates/brew-exec-vectorized/src/scan/source.rs)

Recorded measurements must distinguish these decisions from SQL planning and from registry policy. For example, the Q7 investigation found that preparing an overly dense adjacency restriction increased wall time despite lowering later scan work. [Q7 evidence](../perf/186-q7-rejects-unusable-adjacency-estimates.md)

## 12.5 Planning and execution boundaries

The vectorized query builder fixes the pipeline graph before `Query::run`. Runtime filters, form choices and scan algorithms operate within that graph. General mid-query join reordering, bandit policies and replayable optimizer transitions from the earlier proposals remain capability gaps. Compiled tier switching is implemented separately at morsel boundaries and uses shared ABI state. [Query driver](../../../crates/brew-exec-vectorized/src/query.rs), [compiler tier switching](../../../crates/brew-exec-compiled/src/driver/tier.rs)

## 12.6 Verification and measurement

A comparison pins only supported settings and retains the selected strategies in the metrics. Registry tests check reference precedence, bad pins and applicability. Compaction tests compare the selected rows across all registered alternatives. Timing evidence uses the same binary, workload and settings except for the intended control. [Registry tests](../../../crates/brew-common/tests/seam.rs), [compaction tests](../../../crates/brew-pipeline/tests/compact.rs), [measurement](13-measurement.md)

The current querybrew runner compares explicitly configured systems. Automated seam sweeps, a Pareto command and an attribution ledger from the old roadmap remain unimplemented. [Runner integration](../bench/15-brewdb-bench.md#current-runner)
