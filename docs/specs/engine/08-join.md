# Joins

## 8.1 Planning and construction

The optimizer selects build and probe sides for general joins and can rewrite eligible relationships to `LinkJoin`. The executor then selects streaming probes, marking, padding, sibling walks or the general materializing operator according to join kind, conditions and available storage facts. [Build-side planning](../../../crates/brew-logical-planner/src/optimizer/sides.rs), [link planning](../../../crates/brew-logical-planner/src/optimizer/link.rs), [operator construction](../../../crates/brew-exec-vectorized/src/build/pipeline_builder.rs)

## 8.2 Hash and nested-loop paths

An equality whose operands can be evaluated from opposite sides supplies a lookup key. Both bare columns and expressions can be evaluated in batches. Remaining conditions are checked on candidate pairs. `Lookup` maps a key to the rows of the gathered side using hash, direct or ordered representations. [Join matching](../../../crates/brew-physical-planner/src/operators/join/mod.rs), [lookup](../../../crates/brew-physical-planner/src/operators/join/lookup.rs)

A condition outside the equality path uses batch evaluation over candidate combinations. `Probe` streams matches for supported kinds. `Marking` and `Padding` retain the state needed to finish a gathered side's matches or unmatched output. The general `Join` sink materializes work for shapes that require it. [Join operators](../../../crates/brew-physical-planner/src/operators/join/mod.rs)

## 8.3 Join kinds and nulls

Inner, left, right, full, semi, anti, mark and single joins have different output rules for missing or multiple matches. Ordinary equality excludes null keys. `IS NOT DISTINCT FROM` can match null keys. Mark joins carry the three-valued result used by `IN` and `NOT IN`, and single joins enforce scalar-subquery cardinality. [Matching rules](../../../crates/brew-physical-planner/src/operators/join/mod.rs), [lookup null handling](../../../crates/brew-physical-planner/src/operators/join/lookup.rs)

A semi or anti join without a residual only needs to know whether one match exists. With a residual it may need to inspect several rows of a key. Those cases share the join semantics while using different probing work. [Semi and anti batch paths](../../../crates/brew-physical-planner/src/operators/join/mod.rs)

## 8.4 Build side

Build-side selection uses estimated input size and projected columns, subject to join-kind constraints. The gathered side retains chunks and key lookup state. Parallel preparation can construct its partitions using the pipeline's leased workers before probes begin. [Side selection](../../../crates/brew-logical-planner/src/optimizer/sides.rs), [retained side](../../../crates/brew-physical-planner/src/operators/join/side.rs), [parallel lookup build](../../../crates/brew-physical-planner/src/operators/join/lookup.rs)

## 8.5 Runtime filters

Once build keys are known, `Sideways` can expose their range, Bloom filter, exact key bitmap or graph-derived rows to the driving scan. Ranges compose with part zone maps. A Bloom filter can reject rows but leaves exact matching to the join. Exact restrictions can allow a probe whose output needs no build columns to pass its driving rows onward directly. [Runtime-filter state](../../../crates/brew-physical-planner/src/operators/join/sideways.rs), [probe integration](../../../crates/brew-physical-planner/src/operators/join/mod.rs)

Restrictions propagate through compatible filters and pass-through projections. A limit or computed key can stop that propagation because changing its input can change the result. The `reach` rewrites can introduce an additional reduction when an eligible key restriction cannot otherwise reach its scan. [Binding translation](../../../crates/brew-physical-planner/src/operators/join/sideways.rs), [key reach](../../../crates/brew-logical-planner/src/optimizer/reach.rs)

## 8.6 Graph links

A verified relationship can map child rows to parent row positions. `LinkJoin` reads parent columns at those positions or through a key map. It handles inner, left, semi and anti forms, including supported parent filters. Eligibility checks include the stored table view, generation certificates and row-position bounds. [Link execution](../../../crates/brew-physical-planner/src/operators/link_join/stream.rs), [stored-link checks](../../../crates/brew-storage-cask/src/graph.rs)

Backward adjacency supports `Siblings`. The executor starts from a parent row and tests its child rows, which can answer existence and anti-existence conditions without a complete child-table scan. It also supports relevant residual tests and child filters. [Sibling walks](../../../crates/brew-exec-vectorized/src/join/siblings.rs), [construction checks](../../../crates/brew-exec-vectorized/src/build/pipeline_builder.rs)

A graph restriction can cost more to prepare than it saves. Dense candidates can remain a key bitmap, while eligible sparse candidates become row positions. The scan and planner use density checks when deciding which reductions to construct. [Scan reduction](../../../crates/brew-exec-vectorized/src/scan/source.rs), [measured density fix](../perf/186-q7-rejects-unusable-adjacency-estimates.md)

## 8.7 Memory and other shapes

Join state is reserved against the shared memory budget. The general join and lookup implementations currently provide in-memory build and probe paths. External hash partitioning is a remaining capability gap. Sort merge and IEJoin from the former roadmaps are also outside the current general join implementation. [Join state](../../../crates/brew-physical-planner/src/operators/join/mod.rs), [lookup storage](../../../crates/brew-physical-planner/src/operators/join/lookup.rs)

Cross products, lateral expansion, recursive queries and set operations have separate implementations with their own buffering and row-order rules. [Streams](../../../crates/brew-pipeline/src/operator.rs), [lateral execution](../../../crates/brew-physical-planner/src/operators/lateral_function/mod.rs), [recursion](../../../crates/brew-physical-planner/src/operators/recursive_cte/state.rs), [set operations](../../../crates/brew-physical-planner/src/operators/set_op/sink.rs)

## 8.8 Verification

Join and lookup unit tests cover kinds, duplicates, nulls, residuals, partitions and direct lookup. Graph tests additionally validate stale or inapplicable relationship handling. SQL compatibility compares actual results and errors through the sibling harness. [Join tests](../../../crates/brew-physical-planner/src/operators/join/mod.rs), [lookup tests](../../../crates/brew-physical-planner/src/operators/join/lookup.rs), [compatibility](13-measurement.md#139-compatibility)
