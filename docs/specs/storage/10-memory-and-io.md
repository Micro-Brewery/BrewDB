# Memory, I/O and ownership

## 10.1 Separate memory scopes

Operator-retained state uses the shared `Memory` reservation mechanism where wired. Native pages and decoded representations use `PagePool`. Dictionaries, mappings, metadata, allocator overhead, OS page cache and result handles have their own lifetimes.

Configured memory, accounted reservations and peak RSS are not interchangeable. There is no single LeanStore-style swizzled buffer manager accounting every allocation merely because the old storage proposal specified one. [Memory accounting](../../../crates/brew-common/src/memory.rs), [native cache](../../../crates/brew-storage-cask/src/lib.rs), [engine scheduler](../engine/10-scheduler.md)

## 10.2 Native retention

The page pool uses second-chance eviction and reader-owned shelves. Per-column retention floors and live consumers can keep bytes beyond the ring's configured extra budget. Last-statement and reread hints affect whether decoded data is retained for reuse.

An Arc-backed vector can avoid copying payload while retaining its whole page or dictionary block. Report both bytes copied and bytes kept alive. A cache eviction cannot invalidate an outstanding result handle or permit its extent to be reused early.

## 10.3 Write working set

Stripe preparation bounds the rows processed per unit of work, but concurrent stripes, code remaps, global dictionaries, statistics and output buffers contribute additional memory. The dictionary cap bounds one source of growth, not the entire load's RSS.

After a stripe is prepared, releasing its original rows reduces queued memory. Moving encoded dictionary blocks to the file during loading avoids retaining a second complete payload. [Writer preparation](../../../crates/brew-storage-cask/src/prepare.rs), [write path](02-writing-and-checkpoint.md)

## 10.4 Local I/O interfaces

`brew-io` provides positional reads/writes, request/completion interfaces, real and simulated filesystems, mapping and writeback helpers. It also has a blocking I/O worker pool separate from execution workers. [I/O interface](../../../crates/brew-io/src/lib.rs), [pool](../../../crates/brew-io/src/pool.rs), [mapping](../../../crates/brew-io/src/map.rs)

Batched requests can sort and coalesce nearby ranges with configured gap and span limits. Reading more bytes to reduce requests is not always a win for a narrow projection. Record requested ranges, physical reads and copied bytes when comparing policies.

Native readers also have positional std-file and mapped access paths. The presence of a filesystem shim does not prove that every production read is routed through one universal asynchronous backend.

## 10.5 Backend limits

The local implementation uses standard-library file access and worker threads. Direct I/O, an io_uring backend and object-store ranged-read support are not implemented by the local pool merely because its interface or configuration can describe concurrency.

A pool tuned with an object-store-like concurrency is not an object-store connector. Future backends must establish their actual cancellation, error, durability and buffer-lifetime contracts before replacing the current path.

## 10.6 Checksums and reads

Metadata, part data, dictionary blocks and optional extents have distinct integrity boundaries. Batching cannot omit a required checksum, and a part marked with the new algorithm must not be interpreted with the old one.

A warm retained page can avoid repeated physical I/O while still incurring operator work. A memory mapping can incur page faults outside an explicit read counter. Zero requested bytes in one metric does not prove zero file traffic or zero memory cost.

## 10.7 Memory pressure and spill

Sort and aggregation have supported spill paths; their coverage and transitions are operator-specific. A reservation failure does not automatically imply every native cache and dictionary will be reclaimed or every operator will spill incrementally.

Measure memory-pressure behavior directly. Include retained reader holds and caches in the reproduction and keep peak accounted state separate from process RSS. [Aggregation spill](../engine/07-aggregate.md), [measurement](11-measurement-and-testing.md)
