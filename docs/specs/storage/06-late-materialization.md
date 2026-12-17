# Row positions and late materialization

## 06.1 Purpose

A selective filter or TopN can determine which rows survive using a few columns, then fetch wider output columns for only those rows. The goal is to avoid decoding and retaining payload for rows that are later discarded.

For R input rows and K selected rows, the useful target is roughly predicate/order work over R plus payload work over K, subject to page granularity and other required operators. It is not a promise that every query can read bytes exactly proportional to its result.

## 06.2 Planner rewrite

The optimizer's late-materialization pass narrows eligible scans to required early columns and an internal row position, then introduces a fetch after limiting work. It checks scan reachability, expression replay and selection limits. The implementation is the authority for thresholds, which have changed since the first 1,024-row/eight-column proposal. [Rewrite](../../../crates/brew-logical-planner/src/optimizer/late.rs)

A filter, join or projection must preserve the usable row identity for this transformation. An aggregate, arbitrary reordering or row-producing function cannot be treated as preserving it by default. [Row-identity analysis](../../../crates/brew-logical-planner/src/plan/rid.rs)

## 06.3 Identities

An execution row ordinal is internal plan data, not an extra user column. Native reader ordinals locate rows through recorded stripe and part boundaries.

The mutable/frozen storage layer also has an explicit `Rid` containing a stripe id and slot. This encoding is not interchangeable with a table-wide ordinal. A conversion must know the table and current mapping. [Storage rid](../../../crates/brew-storage/src/stripes.rs)

Positions have a lifetime and generation. A compaction that renumbers rows must invalidate or rebuild derived references. Holding an old reader can preserve its referenced extents without making its ordinal valid in a new snapshot.

## 06.4 Fetch behavior

Fetch accepts selected positions, including out-of-order requests and duplicates, and returns values in the requested order. Native selection can group reads by part while retaining the mapping back to result order. [Fetch operators](../../../crates/brew-physical-planner/src/operators/fetch/stream.rs), [native reader](../../../crates/brew-storage-cask/src/lib.rs)

Sparse fetch may need index and checksum work before reading a payload. When many rows or parts survive, a contiguous read can be cheaper. Any cost-based switch changes work, not row selection.

## 06.5 Payload ownership

Gathered text values may refer to shared pages or dictionaries. The result must keep those handles alive, including generation holds where required. Avoiding a copy is not permission to let a backing extent be reused while output still references it.

A gather of codes must preserve dictionary identity. A computed expression deferred past TopN must evaluate with the same semantics and required input values.

## 06.6 Scope

Projection pushdown, filter-first scan evaluation and late TopN fetch are related optimizations with different admission. A query can benefit from native codes or selective decoding even if the explicit late rewrite did not fire.

A native-versus-Parquet timing difference cannot be attributed to this rewrite without recording the plan and actual access path. A mirrored Parquet source can also be reading native data. [Mirrors](09-external-files-and-mirrors.md)

## 06.7 Validation

Exercise nonzero offsets, tied order keys, duplicates, nulls, computed projections, modified tables and result order. Verify the narrowed projection and fetch actually occur.

Record positions retained, parts read, payload decoded, temporary bytes and client time. Both sparse and dense selections are needed to assess the crossover. [Historical evidence](../perf/storage/early-format-evidence.md), [measurement](11-measurement-and-testing.md)
