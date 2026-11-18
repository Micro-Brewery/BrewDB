# Physical planning and construction

## 10.1 Present boundary

The vectorized engine constructs executable operators directly from the optimized plan in `brew-exec::build`. It recognizes metadata answers, aggregate forms, graph joins, sideways restrictions and pipeline breakers. Physical choices are split between optimizer passes, this builder and runtime operators. [Builder](../../../crates/brew-exec/src/build.rs)

The compiled engine already has a separate `brew-qc-plan::Rel` tree, lowerings and refusal results. Its physical and pipeline representations cover a supported subset; they are not a shared physical plan for all vectorized execution. The earlier assertion that brewdb has no physical plan anywhere is obsolete. [Compiled plan](../../../crates/brew-qc-plan/src/lib.rs)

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
| Compiled supported path | `brew-qc-plan`, pipeline lowering and driver |

Moving a choice should improve attribution and testability while preserving its working admission checks. It does not require moving every existing pass into a new crate before useful work can land. [Build sides](../../../crates/brew-optimizer/src/sides.rs), [dense](../../../crates/brew-optimizer/src/dense.rs), [cluster](../../../crates/brew-optimizer/src/cluster.rs), [link](../../../crates/brew-optimizer/src/link.rs)

## 10.3 Facts and proof

Implementation choices are Decide uses and may fall back from unknown estimates. Eliminating work or answering from a summary has stricter proof requirements. An exact unfiltered link count does not describe an arbitrary filtered many-to-many join.

Every specialized path must state the facts it requires, the representations it accepts, retained state, fallback and applicable order/null/error rules. A favorable cost estimate is never a replacement for these obligations. [Fact contract](06-cardinality-and-cost.md)

## 10.4 Layout requirements

Preserving dictionary codes, packed integers, runs and selections can avoid decoding and materialization. Current paths already execute some work over encoded forms; the September claim that every column is decoded before all interesting work is obsolete. [Data plane](../engine/03-data-plane.md), [scan](../engine/05-scan.md)

The retained extension design is a bounded capability negotiation: consumers state accepted representations, scans state available forms, and unsupported combinations decode safely. Materialization establishes a new representation boundary. An explicit plan-wide requirements/capabilities pass remains work, not a completed universal optimizer pass.

Code identity includes the dictionary domain. Codes from unrelated dictionaries are not comparable merely because both are integers. A comparison over compressed bytes needs a proof that the operation preserves SQL semantics; equality capability does not imply ordering or arbitrary LIKE capability. [Specialization](17-specialization.md)

## 10.5 Aggregation and join selection

Aggregation includes exact summary answers, direct addressing, dictionary-code paths, closed groups, radix-partitioned tables, shared state and distinct/mixed specializations. Selection is not one general strategy field with every alternative forceable through the seam registry. [Aggregation](../engine/07-aggregate.md), [construction](../../../crates/brew-exec/src/build.rs)

A shared concurrent table versus per-instance partitioned state is a measured choice depending on cardinality, skew, synchronization, memory and merge work. No unconditional winner or universal fitted crossover is specified. Any new selector must retain a reference path and report the chosen implementation.

Distinct rewrites and fused physical paths can coexist. A logically equivalent two-aggregate plan is not automatically as fast as a specialized distinct operator; retiring the latter requires result and performance evidence.

Joins include hash, nested-loop and stored-link mechanisms with kind-specific streaming/buffering requirements. A verified link removes hash lookup work for eligible relationships but does not make random payload gather free. [Join implementations](../engine/08-join.md), [consistent reducer](08-predicate-transfer.md)

## 10.6 Memory, order and parallelism

Presizing uses estimates where appropriate; the shared memory budget accounts retained state. Reservation is not a guarantee that the actual cardinality fits, and accounted memory is not total RSS. Runtime keeps responsibility for supported overflow and spill behavior. [Memory and scheduler](../engine/10-scheduler.md)

Parallelism depends on eligible operators, available work and source morsels. A source's capabilities are distinct from a planner's chosen degree. Required order, preserved source order and incidental completion order must be distinguished before changing scheduling or removing a sort.

The old proposals for globally reserved physical states and continuous spilling remain design goals with explicit coverage gaps.

## 10.7 Attributable physical choices

A future explicit physical representation for more vectorized paths should first record the same decisions the existing builder makes. Each field should have a consumer, a reason and applicable fact/provenance. Initial lowering may wrap a current operator instead of replacing its implementation.

The first exit criterion is equivalent results and no unexplained regression, followed by observable coverage and fewer repeated recognizers. A second structure with unconsumed fields is not progress.

## 10.8 Pipeline lowering

Pipelines need explicit sources, breakers, state ownership and dependencies. The compiled engine has these artifacts today; the vectorized engine constructs them through its operator graph. [Pipeline program](16-pipeline-program.md)

Compiled admission, tier behavior, generated code and ABI are owned by [compiler](../compiler/00-README.md). Changes to the optimizer or common fact contract must account for both routes without claiming identical physical coverage.
