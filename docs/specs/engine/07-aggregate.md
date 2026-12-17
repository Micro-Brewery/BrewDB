# Aggregation

## 7.1 Operator shape

`Aggregate` is a pipeline sink. Each instance evaluates group keys, aggregate arguments and filters over a chunk, updates its local representation, and hands state to the shared operator through `combine`. Finalization produces chunks read by downstream pipelines. [Aggregate](../../../crates/brew-physical-planner/src/operators/aggregate/sink.rs), [buffered output](../../../crates/brew-physical-planner/src/operators/common/buffer.rs)

## 7.2 General state

The general table maps a group key to a slot. Aggregate states are held in vectors indexed by that slot. `Call` records each function's arguments, filter, distinct flag and result type once at build time. Shared or derived calls can reuse an earlier state, such as repeated aggregates and eligible sums derived from a count and another sum. [Group state and calls](../../../crates/brew-physical-planner/src/operators/aggregate/sink.rs), [accumulators](../../../crates/brew-functions/src/aggregate/aggregate.rs)

## 7.3 Specialized representations

| Input shape | Implemented path |
| --- | --- |
| No group keys | A single collection of aggregate states |
| Bounded integer key | Directly addressed counts or sums |
| Ordered group key | Close groups when their runs end |
| Numeric keys and compatible calls | Compact records and partitioned aggregation |
| Stable string codes | Code-based grouping and counted records |
| Mixed fixed keys and sums | Mixed record exchange |
| Grouped distinct | Per-group or partitioned distinct representations |

Each specialized path checks its types, forms, null handling and call shape. Remaining cases use the general table and accumulator path. Selection can change after the input reveals its form or group density. [Selection and partitions](../../../crates/brew-physical-planner/src/operators/aggregate/sink.rs), [counts](../../../crates/brew-physical-planner/src/operators/aggregate/group_count.rs), [sums](../../../crates/brew-physical-planner/src/operators/aggregate/group_sum.rs), [ranged states](../../../crates/brew-physical-planner/src/operators/aggregate/group_ranged.rs), [mixed states](../../../crates/brew-physical-planner/src/operators/aggregate/group_mixed.rs)

## 7.4 Encoded and ordered input

Eligible kernels fold runs or dictionary-derived group maps in bulk. Multiple calls can share a walk over the same rows. Packed arguments can be decoded a block at a time into the scratch needed by the selected kernel. A physical order certificate allows a group to finish when the key changes. [Aggregate kernels](../../../crates/brew-functions/src/aggregate/aggregate.rs), [closed-group planning](../../../crates/brew-logical-planner/src/optimizer/cluster.rs), [run iteration](../../../crates/brew-physical-planner/src/operators/sort/runs.rs)

## 7.5 TopN and HAVING

An eligible TopN ordered by a count gives the aggregate a candidate bound that includes the offset. A partition can retain its leading candidates before the final global TopN, reducing output materialization. The input rows and necessary group states still have to be processed. Eligible `HAVING COUNT` conditions can also constrain grouped output. [Bound propagation](../../../crates/brew-exec-vectorized/src/build/pipeline_builder.rs), [TopN aggregate paths](../../../crates/brew-physical-planner/src/operators/aggregate/sink.rs)

## 7.6 Distinct

Exact distinct counts exclude null arguments and deduplicate with the relevant value semantics. Implementations include inline or contiguous small sets, hash-backed sets and specialized numeric or grouped partition paths. General distinct state remains available for calls outside the specialized shapes. [Distinct collections](../../../crates/brew-physical-planner/src/operators/common/key.rs), [grouped distinct](../../../crates/brew-physical-planner/src/operators/aggregate/group_distinct.rs), [partitioned distinct](../../../crates/brew-physical-planner/src/operators/aggregate/sink.rs)

## 7.7 Exact answers from native statistics

`stored_summary` can answer supported counts, totals, averages, extremes and distinct counts from exact table or column metadata. Certified value-frequency prefixes can answer an eligible one-column count TopN when their bounds establish the result. An unordered grouping limit can read the complete occurrences of selected anchor values until enough groups are known. [Summary and native-group construction](../../../crates/brew-exec-vectorized/src/build/pipeline_builder.rs), [native summaries](../../../crates/brew-storage-cask/src/lib.rs)

`stored_answers=false` turns off the stored host-group and pair-frequency answers. Exact per-column statistics, value-frequency paths and runtime reading of anchored groups remain available. The same setting therefore does not imply that every aggregate scans all table rows. [Stored-answer switch](../../../crates/brew-exec-vectorized/src/build/pipeline_builder.rs), [summary regression tests](../../../crates/brew/tests/summary.rs)

## 7.8 Combining and spilling

General aggregate spilling writes selected input rows to temporary files and replays them through the aggregate. This avoids requiring a serialized state format for every aggregate function. Partition merging and dense-state merging have separate implementations, including parallel work at finalization. The supported representation determines how it responds to its memory share. [Spill and merge paths](../../../crates/brew-physical-planner/src/operators/aggregate/sink.rs), [temporary row codec](../../../crates/brew-physical-planner/src/operators/aggregate/spill.rs)

Reservations stay with retained worker state until finalization releases or replaces it. Temporary files are removed when their owner is dropped, including on an error. A memory failure can still occur where the chosen path cannot spill or its replay state cannot fit the budget. [Reservations](../../../crates/brew-common/src/memory.rs), [spill lifetime](../../../crates/brew-physical-planner/src/operators/aggregate/spill.rs)

## 7.9 Planning and tests

Rewrites share aggregate calls, push narrow aggregates below joins, pregroup expensive string transformations and derive totals from reused groups. Native-summary plan reuse has its own invalidation tests. [Shared calls](../../../crates/brew-logical-planner/src/optimizer/shared.rs), [eager aggregation](../../../crates/brew-logical-planner/src/optimizer/eager.rs), [pregrouping](../../../crates/brew-logical-planner/src/optimizer/pregroup.rs), [cache tests](../../../crates/brew/tests/cask_aggregate_cache.rs)

Existing aggregate tests cover multiple instances, partition collisions, nulls, decimals, empty input and low-memory replay. Performance evidence is maintained in dated [investigations](../perf/README.md).
