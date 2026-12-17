# Runtime filters and adaptivity

## 09.1 Runtime filtering versus planned reduction

A hash join already building its key set can publish restrictions to the scan under its driving side. This uses completed runtime information within the existing pipeline graph. A general predicate-transfer phase instead schedules extra filtering work across relations before ordinary joins. The two compose but have different costs and coverage. [Sideways](../../../crates/brew-physical-planner/src/operators/join/sideways.rs), [RPT](08-predicate-transfer.md)

## 09.2 Representations and application

Ranges can reject entire stored parts using zone maps. Membership filters reject individual rows that a broad min/max range cannot distinguish. The current path can use exact sets or graph information as well as approximate membership, subject to its admission and memory limits.

A Bloom answer of absent is definitive only if all eligible producer keys were inserted with the same equality and hash convention used by the probe. A possible match remains for the real join to check. Exact bitmaps additionally require the correct domain or row-id generation.

Rows removed, parts skipped and bytes avoided are separate measures. A filter applied after decoding cannot claim the same scan saving as a zone-map rejection. [Source](../../../crates/brew-exec-vectorized/src/scan/source.rs)

## 09.3 Semantic admission

Ordinary equality on eligible inner and semi joins allows unmatched driving rows to be removed. A preserved outer, anti or single-join row may still contribute without a match, so the same filtering is invalid there. Null-safe equality needs its own treatment; a filter built without nulls cannot decide `IS NOT DISTINCT FROM`.

The descent from a join to its scan must preserve bindings and stop at barriers whose selected rows could change, such as LIMIT. Construction also controls which side of nested joins is reachable. [Wiring](../../../crates/brew-exec-vectorized/src/build/pipeline_builder.rs), [binding descent](../../../crates/brew-physical-planner/src/operators/join/sideways.rs), [additional reach](../../../crates/brew-logical-planner/src/optimizer/reach.rs)

Runtime filters are therefore not emitted unconditionally by every hash join. Join kind, null rules, key types, scan reachability, size and representation all matter.

## 09.4 Dependency and ownership contract

The build pipeline finishes before the probe pipeline consumes its restrictions. `Sideways` uses shared state populated once and read afterward. A consumer must not observe an incomplete producer set.

The optimizer names relational work without importing executor types. Existing runtime filter wiring is performed during vectorized construction; it does not wait for a new standalone physical-plan crate. [Context](../../../crates/brew-logical-planner/src/optimizer/pass.rs), [Sideways state](../../../crates/brew-physical-planner/src/operators/join/sideways.rs), [pipeline dependencies](16-pipeline-program.md)

## 09.5 Adaptivity and feedback

The vectorized builder fixes the pipeline graph before execution. Runtime can choose kernels, compaction, scan access, aggregate state or spill behavior using information it then knows. Compiled tier selection is a separate path with shared-state and morsel-boundary rules. The old statement that exactly three kinds of change are allowed is not a current implementation inventory.

A data fact is different from a timing-derived preference. Any persisted observation used as exact evidence must be tied to the data generation and statistic scope it measured. A plan must not silently acquire a history-dependent preference from prior timings. [Fact rules](06-cardinality-and-cost.md#067-three-uses), [feedback policy](../stats/06-the-reward.md)

General mid-query join reordering, dynamic whole-query reduction rescheduling and a universal replayable transition log remain unimplemented. Additional feedback mechanisms require explicit controls, invalidation and a reproduction contract.

## 09.6 Registry and forcing

The implemented strategy registry contains chunk compaction alternatives: never, fixed threshold and learned gain. Other seam names can appear in the catalog without registered implementations. `adaptive-bandit` returns an unimplemented-policy error. A registered seam is distinct from optimizer rules and specialized executor paths. [Registration](../../../crates/brew-physical-planner/src/register.rs), [policies](../../../crates/brew-common/src/seam/registry.rs)

For comparisons, identify the concrete path controlled by each setting. Reference policy does not disable every specialization in the engine. [Engine adaptivity](../engine/12-adaptivity.md)

## 09.7 Safe degradation

Memory pressure can trigger a supported spill path. The desired design is bounded incremental degradation, but continuous per-partition spilling across all operators is not established merely by the existence of memory tokens.

A reduction abort must preserve a superset of matching rows and keep the ordinary join. It cannot publish a prefix-built set or abandon an exact reducer whose rows directly answer the query. [Abort contract](08-predicate-transfer.md#087-gating-and-safe-abandonment)

## 09.8 Evidence

Retain settings, actual engine, filter consumption, representation and memory counters. Compare on/off results and exercise the fallback deliberately. A run that finishes with the same answer while never using its filter is not evidence of filter effectiveness. [Verification](12-explain-and-testing.md)
