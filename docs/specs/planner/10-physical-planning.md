# Physical planning and construction

## 10.1 Present boundary

[PhysicalPlanner](../../../crates/brew-physical-planner/src/planner/physical_planner.rs) visits logical operators and builds a [PhysicalPlan](../../../crates/brew-physical-planner/src/plan/plan.rs) in child-before-parent order. Operators carry input indices, logical identities, schemas and properties. The same contract covers scans, joins, aggregates and terminal writes.

The [vectorized builder](../../../crates/brew-exec-vectorized/src/build/pipeline_builder.rs) prepares state and connects pipelines. The [compiled translator](../../../crates/brew-exec-compiled/src/plan/mod.rs) lowers supported physical operators into its own relational tree and can decline before execution. [Operator admission](../operators/32-physical-operator-contract.md) describes these boundaries.

## 10.2 Decision ownership

| Decision | Current location |
| --- | --- |
| Build side | Optimizer `sides` and admitted specialized paths |
| Scan projection and late fetch | Plan rewrites plus source/fetch construction |
| Graph join | Optimizer `link` with executor link operators |
| Aggregate presizing, dense or closed groups | Optimizer annotations and builder/operator admission |
| Exact metadata answer | Applicable optimizer and builder recognizers |
| Parallel width and work division | Source and pipeline scheduling |
| Actual key membership, forms and spill moment | Runtime |
| Compiled supported path | `brew-exec-compiled` translation, pipeline lowering and driver |

Moving a choice should improve attribution and testability while preserving its working admission checks. It does not require moving every existing pass into a new crate before useful work can land. [Build sides](../../../crates/brew-logical-planner/src/optimizer/sides.rs), [dense](../../../crates/brew-logical-planner/src/optimizer/dense.rs), [cluster](../../../crates/brew-logical-planner/src/optimizer/cluster.rs), [link](../../../crates/brew-logical-planner/src/optimizer/link.rs)

## 10.3 Facts and proof

Implementation choices are Decide uses and may fall back from unknown estimates. Eliminating work or answering from a summary has stricter proof requirements. An exact unfiltered link count does not describe an arbitrary filtered many-to-many join.

Every specialized path must state the facts it requires, the representations it accepts, retained state, fallback and applicable order/null/error rules. A favorable cost estimate is never a replacement for these obligations. [Fact contract](06-cardinality-and-cost.md)

## 10.4 Layout requirements

Preserving dictionary codes, packed integers, runs and selections can avoid decoding and materialization. Current paths already execute some work over encoded forms; the September claim that every column is decoded before all interesting work is obsolete. [Data plane](../engine/03-data-plane.md), [scan](../engine/05-scan.md)

The retained extension design is a bounded capability negotiation: consumers state accepted representations, scans state available forms, and unsupported combinations decode safely. Materialization establishes a new representation boundary. An explicit plan-wide requirements/capabilities pass remains work, not a completed universal optimizer pass.

Code identity includes the dictionary domain. Codes from unrelated dictionaries are not comparable merely because both are integers. A comparison over compressed bytes needs a proof that the operation preserves SQL semantics; equality capability does not imply ordering or arbitrary LIKE capability. [Specialization](17-specialization.md)

## 10.5 Aggregation and join selection

Aggregation includes exact summary answers, direct addressing, dictionary-code paths, closed groups, radix-partitioned tables, shared state and distinct/mixed specializations. Selection is not one general strategy field with every alternative forceable through the seam registry. [Aggregation](../engine/07-aggregate.md), [construction](../../../crates/brew-exec-vectorized/src/build/pipeline_builder.rs)

A shared concurrent table versus per-instance partitioned state is a measured choice depending on cardinality, skew, synchronization, memory and merge work. No unconditional winner or universal fitted crossover is specified. Any new selector must retain a reference path and report the chosen implementation.

Distinct rewrites and fused physical paths can coexist. A logically equivalent two-aggregate plan is not automatically as fast as a specialized distinct operator; retiring the latter requires result and performance evidence.

Joins include hash, nested-loop and stored-link mechanisms with kind-specific streaming/buffering requirements. A verified link removes hash lookup work for eligible relationships but does not make random payload gather free. [Join implementations](../engine/08-join.md), [consistent reducer](08-predicate-transfer.md)

## 10.6 Memory, order and parallelism

Presizing uses estimates where appropriate; the shared memory budget accounts retained state. Reservation is not a guarantee that the actual cardinality fits, and accounted memory is not total RSS. Runtime keeps responsibility for supported overflow and spill behavior. [Memory and scheduler](../engine/10-scheduler.md)

Parallelism depends on eligible operators, available work and source morsels. A source's capabilities are distinct from a planner's chosen degree. Required order, preserved source order and incidental completion order must be distinguished before changing scheduling or removing a sort.

The old proposals for globally reserved physical states and continuous spilling remain design goals with explicit coverage gaps.

## 10.7 Attributable physical choices

A physical operator preserves its logical identity when the builder binds it to execution resources. For a fused scan, the [predicate](../../../crates/brew-physical-planner/src/operators/table_scan/predicate.rs) also retains the original logical filter for attribution.

When reviewing a shortcut, compare the accepted and declined plan shapes, the output rows and the counters for the original operator. Record which metadata or layout made the shortcut valid.

## 10.8 Pipeline lowering

[Vectorized pipelines](../../../crates/brew-pipeline/src/pipeline.rs) connect execution states, while [compiled stages](../../../crates/brew-exec-compiled/src/pipe/mod.rs) schedule generated work. Both lower from the shared physical contract.

See [pipeline representations](16-pipeline-program.md) and [compiler tiers](../engine/04-expressions.md#47-query-compilation) for the execution details.
