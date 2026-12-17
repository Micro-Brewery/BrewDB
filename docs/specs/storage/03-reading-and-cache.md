# Native reading and cache ownership

## 03.1 Opening

Opening reads the fixed header and valid top-level catalog. Table directories are opened when their named table is requested. Fine-grained stripe indexes, dictionaries and optional structures have their own lazy access paths. [Catalog and reader](../../../crates/brew-storage-cask/src/lib.rs)

Lazy table metadata does not mean zero per-table setup or zero directory parsing. Record metadata bytes and opening time separately from data reads when investigating the small-query floor.

## 03.2 Projected scans

The executor supplies column positions for the scan's projection. Native reading visits those columns and eligible parts, retaining encoded forms where supported. A query that does not request an unrelated string column should not decode its payload simply because it exists in the schema. [Executor source](../../../crates/brew-exec-vectorized/src/scan/source.rs), [scan contract](../engine/05-scan.md)

Zone maps and part ranges can eliminate impossible row ranges. Dictionary predicate evaluation, value-row postings, text sketches and runtime join restrictions can reduce work further. Every path must preserve a superset of qualifying rows until the exact predicate runs.

Pruning metadata reads, part selection, page reads, checksums, decoding and row filtering are separate costs. Fewer output rows do not prove fewer bytes were read.

## 03.3 Sequential and sparse access

A scan can read a stripe's column page once and return its parts as vectors. Sparse fetching uses row ordinals, recorded part boundaries and the relevant index to locate needed payload. Unsorted requested ordinals and duplicates must retain the caller's requested order and multiplicity.

The implementation has multiple access paths and cost decisions. Sparse requests can lose to a contiguous scan at high density; graph adjacency traversal can also cost more than the work it avoids. [Fetch](06-late-materialization.md), [engine scan decisions](../engine/12-adaptivity.md)

## 03.4 Encoded vectors

Integer packing, dictionary domains, runs, selections and external text handles can survive a read. A consumer that cannot use a form decodes through its general path. Slice, gather and output retention must keep backing storage alive.

A stable dictionary flag is a semantic promise about code identity, not a hint that any two u32 vectors can be compared. A scalar expression returning strings can lose the input's code domain. [Encodings](04-encoding-and-dictionaries.md), [specialization](../planner/17-specialization.md)

## 03.5 PagePool

Native readers share a `PagePool` with a second-chance ring and per-reader shelves. Entries include raw pages, decoded parts and whole-column representations. Retained page ownership can outlive the immediate scan through vectors or dictionary handles.

The pool has per-column retention floors, so its configured ring budget is not a hard bound on all reader memory. Second-chance eviction can require later passes after use bits are cleared. Weak reader references avoid keeping dead readers alive solely through the ring. [Pool implementation](../../../crates/brew-storage-cask/src/lib.rs)

The shell can tell the pool that a statement is the last one. Retention then accounts for columns reread within that statement rather than retaining everything for a nonexistent later query. This is a concrete lifecycle hint, not a learned query preference.

## 03.6 Dictionary bytes

A dictionary index and its payload blocks have separate integrity and loading boundaries. Outputting a few codes can read only the payload blocks needed for those values. A predicate over all dictionary values has different work and caching behavior.

I/O and checksum failures from externally held bytes must reach the query boundary as errors. They must not become empty strings, nulls or false predicate results. [Vector string ownership](../../../crates/brew-vector/src/string.rs), [reader](../../../crates/brew-storage-cask/src/lib.rs)

## 03.7 Read modes and measurement

Distinguish a cold process from cold OS page cache and from a cold decoded dictionary. A repeated query in one process can use retained native data even when a fresh-process run cannot.

Native mirrors can make SQL mentioning a Parquet path read native storage after conversion. Record that state before calling a result a Parquet-decoder measurement. [External inputs](09-external-files-and-mirrors.md), [measurement](11-measurement-and-testing.md)
