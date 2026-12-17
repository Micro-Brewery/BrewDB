# Optional access structures and relationships

## 08.1 Section contract

Native table directories can name typed optional sections with id, generation and checked extents. Each consumer validates its supported payload, generation and coverage before using it. A missing or unusable optimization must retain ordinary execution where the structure is optional. [Section format](../../../crates/brew-storage-cask/src/section.rs)

This rule does not permit ignoring corrupt required table pages. A result shortcut also needs a proof about what the section says, not merely successful checksum validation.

## 08.2 Graph structures

`brew_storage::graph_model` defines key maps, links, adjacency and row sets; native graph builders read columns and persist those structures. Supported key forms and relationship validation determine coverage. The current key-column interface requires an admitted integer form and has explicit restrictions for strings and composite forms. [Graph primitives](../../../crates/brew-storage/src/graph_model/mod.rs), [native build/read](../../../crates/brew-storage-cask/src/graph.rs)

A link is valid for the table generations it describes. Row renumbering, updates or incompatible append coverage can require invalidation or rebuild. Physical clustering can make a link cheaper, but declaring a relationship does not prove that the matching encoded section exists.

Exact row membership on a verified relationship is useful for reduction. It does not by itself establish full reduction across an entire join query. [Planner reduction](../planner/08-predicate-transfer.md), [graph design](../graph/00-README.md)

## 08.3 Value postings and text sketches

Value-row postings map eligible dictionary values to row positions, avoiding a full code scan for selective predicates. Uncoded parts after dictionary demotion must remain a possible-match region. A predicate that admits nulls cannot use a postings structure that omitted them as an exhaustive answer. [Postings](../../../crates/brew-storage-cask/src/postings.rs)

Text-gram sketches and dictionary substring signatures can reject impossible text matches. They are candidate filters; exact string evaluation resolves remaining candidates. Build thresholds and byte budgets limit their coverage, so existence of a text column does not prove a sketch was stored. [Text grams](../../../crates/brew-storage-cask/src/grams.rs), [native dictionaries](../../../crates/brew-storage-cask/src/lib.rs)

## 08.4 Sorted and run projections

Explicit builders can attach supported two-column sorted or run projections. They retain base-row multiplicity and have type, null, dictionary-size and page-shape restrictions. An append can make a projection stale until rebuilt. [Sorted projection](../../../crates/brew-storage-cask/src/projection.rs), [run projection](../../../crates/brew-storage-cask/src/run_projection.rs)

These are additional structures with storage and build cost, not a free change in base-table order. Include explicit construction in indexed-load measurements. A projection of two supported columns does not establish a general materialized-view subsystem.

## 08.5 Key indexes and row validation

`brew_storage::index` supplies normalized keys, an in-memory level and immutable sorted runs with fences and Bloom filtering. Index entries identify rows that held a key; the caller validates the current row and visibility. A stale entry is not an authoritative SQL answer. [Index primitives](../../../crates/brew-storage/src/index/mod.rs)

Persistent index catalog entries, key encoding and transaction integration have separate admission rules. The existence of the low-level index crate does not prove every SQL constraint or index expression is supported.

## 08.6 Statistics and exact answers

Summary and sketch sections share the section mechanism. Certified frequency prefixes, exact numeric summaries and admitted expression summaries can avoid ordinary scans only under their stated proof obligations. [Statistics](05-statistics-and-certificates.md)

A section's contents can be exact over only part of a table. The remaining rows then need conservative bounds or ordinary execution. Reusing a narrow omitted-value bound for an uncovered append would be incorrect.

## 08.7 Build policy and measurement

Structures have independent construction and space budgets. They can be declined on a small table, an unsupported domain, poor selectivity or excessive size. A section catalog entry recording that construction was declined is not usable payload.

Record whether a structure was built, matched, admitted and consumed. Report its bytes, build/rebuild time, generation and fallback. Correct results alone cannot show that an optimization did useful work. [Verification](11-measurement-and-testing.md)
