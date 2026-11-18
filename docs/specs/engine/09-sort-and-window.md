# Sort, TopN and window

## 9.1 Retained rows

A sort retains input chunks and row positions. Key evaluation produces sortable records, and final assembly reads the retained columns in the chosen order. This keeps wide payloads out of key comparison and lets columns keep their typed representation until assembly. [Sort](../../../crates/brew-exec/src/sort.rs), [typed assembly](../../../crates/brew-vector/src/assemble.rs)

## 9.2 Normalized keys

`normal.rs` writes supported keys in a byte order that incorporates direction and null placement. String keys can be ranked after all relevant strings are known, including a code-based path when one shared dictionary supplies them. Types outside the supported layouts use value comparison. [Normalized layouts](../../../crates/brew-exec/src/normal.rs), [ranked keys](../../../crates/brew-exec/src/sort.rs)

The byte-key path chooses sorting work from its key layout and data, including skipping byte positions with no variation. Correctness depends on its order agreeing with the type's comparison, so the value comparator remains the test reference. [Sort algorithms](../../../crates/brew-exec/src/sort.rs)

## 9.3 Parallel order

Instances produce sorted runs that finalization merges. Arrival metadata records morsel and row position to resolve ties according to the active ordering semantics. PostgreSQL-specific tie rules are handled separately where the dialect requires them. [Parallel sort and arrival order](../../../crates/brew-exec/src/sort.rs), [tie handling](../../../crates/brew-exec/src/ties.rs)

## 9.4 External sort

When retained data exceeds the local share of memory, sort writes a sorted run to a temporary spill file and continues with an empty local run. Finalization merges the runs. The row codec uses the known schema, and file ownership removes the temporary runs on drop. [External sort](../../../crates/brew-exec/src/sort.rs), [spill codec](../../../crates/brew-exec/src/spill.rs)

## 9.5 TopN

The optimizer rewrites eligible sort-plus-limit plans to `TopN`. The bound includes the offset. The operator keeps candidates under that bound and finalizes the requested order. A threshold can also reach a compatible scan, reducing rows passed upward. Eligible aggregate count TopN paths push their candidate limit into partition output. [TopN rewrite](../../../crates/brew-optimizer/src/topn.rs), [TopN operator](../../../crates/brew-exec/src/topn.rs), [scan cutoff](../../../crates/brew-exec/src/cutoff.rs), [aggregate bounds](../../../crates/brew-exec/src/build.rs)

Late materialization adds a fetch above an eligible TopN so wide columns are read only at winning row positions. The row-id lineage and ordering checks are part of the rewrite. [Late materialization](../../../crates/brew-optimizer/src/late.rs), [fetch](../../../crates/brew-exec/src/fetch.rs)

## 9.6 Window partitions and frames

Window execution buffers input, orders by partition and order keys, identifies peer groups, and evaluates each partition. `ROWS`, `RANGE` and `GROUPS` frames use distinct boundary rules. Range distances follow bound expression types and session semantics. [Window execution](../../../crates/brew-exec/src/window.rs)

Prefix aggregate frames can retain a running accumulator as their end advances. More general frames may construct a fresh accumulator for each output row and revisit frame input, so some frame shapes can require quadratic work in a partition's size. The current operator buffers its input and has no dedicated external-window spill path. [Frame aggregation](../../../crates/brew-exec/src/window.rs)

Ranking, offsets, null treatment and aggregate filters use the window implementation's prepared expressions and ordering helpers. Tests cover peers, empty frames, bounded ranges, dialect-specific behavior and ordinary running aggregates. [Window tests](../../../crates/brew-exec/src/window.rs), [ordering helpers](../../../crates/brew-exec/src/ordering.rs)

## 9.7 Verification

Sort tests compare normalized and general ordering, including encoded strings, null placement and ties. TopN checks compare bounded output with the corresponding full order. Low-memory sort tests exercise the external merge and cleanup paths. [Sort tests](../../../crates/brew-exec/src/sort.rs), [TopN tests](../../../crates/brew-exec/src/topn.rs)
