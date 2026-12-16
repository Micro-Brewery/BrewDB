# Package layout

Document 00 says modular via crates so that modern research can be absorbed. That phrase is easy to write and it only means something if the boundaries are drawn where the research actually arrives. This document draws them, states the dependency rules, and sets the stability tiers.

The failure mode being avoided is a crate tree that looks modular and is not: forty crates that all depend on each other, where changing an encoding means touching nine of them. The test of a boundary is whether a new idea from a paper can be implemented behind it without changing anything above it.

## 18.1 The tree

Crate dependencies follow the ranks enforced by `xtask/layers.toml` and `cargo xtask layers`.

**Foundation (Ranks 0 to 1).**

`brew-common` (rank 0), the types, values, error types, metrics, seam machinery (`Strategy` trait, registries, provenance, session settings), arena utilities, hashing, and GUC parameters everything needs. Depends on nothing in the workspace.

`brew-io` (rank 1), files, direct I/O, io_uring, the thread pool backend, object storage, and the interception shim from document 16.5. Depends on `brew-common`.

`brew-vector` (rank 1), vectors, physical forms, validity, selection vectors, string representation, block compression codecs, and encodings (`encoding/`, `compress/`). This is the widest interface in the system per document 7.1 and the boundary behind which new encodings and codecs land without changing anything above it.

`brew-parser` (rank 1), dialect-neutral SQL AST with contiguous zero-HashMap typed `ParsedExprPool`, spans, `SqlDialect`, `SqlStatement` (`StatementVisitor`), and `ParsedExpression` (`ParsedExprVisitor`) traits, lexer primitives, and textual round trip. Depends only on `brew-common`.

`brew-pgwire` (rank 1), PostgreSQL wire protocol framing, startup negotiation, SCRAM authentication, and message codecs. Knows nothing about sockets or the query engine.

`brew-catalog` (rank 1) owns versioned schemas, tables, views, sequences, constraints, dependency tracking and catalog snapshots.

**Dialects, expressions, and runtime primitives (Ranks 2 to 3).**

`brew-parser-duckdb` (rank 2), DuckDB PEG grammar and dialect implementation producing `brew-parser` ASTs.

`brew-parser-pg` (rank 3), PostgreSQL LALR grammar and dialect implementation producing `brew-parser` ASTs.

`brew-pgtypes` (rank 2), PostgreSQL OID catalog, binary and text wire codecs, and type metadata.

`brew-expr` (rank 2), bound expression types, the `Expression` trait (12 concrete typed expression structs in `bound/expressions/`, `BoundExpr`, `BoundExprVisitor`, `ExprVisitor`, `ExprRewriter`, with no closed `Expr` or `ExpressionClass` enum), contiguous zero-HashMap `ExpressionPool` + lazy extension pools (`ExprArena`), read access (`ExprAccess`), function identities, descriptors, signatures, scalar, aggregate and window contracts, and bound implementation handles. It owns `BoundSchema`, `InputBindings`, vectorized predicate evaluation, `ExpressionExecutor` and per-worker `ExpressionState`. Depends only on `brew-common` and `brew-vector`.

`brew-functions` (rank 3) groups builtins under `scalar/`, `nested/`, `aggregate/`, `window/` and `table/`. The `common/` module owns shared computation, declarations, overload selection, factories and immutable `FunctionView` snapshots. The `regex/` module implements regular expression matching. The `table/` module owns relation contracts, system table metadata, series and lateral implementations, the typed `TableFunctionView` and the read-only `TableFunctionStorage` adapter.

`brew-pipeline` (rank 3) drives morsels through `Pipeline` and schedules dependencies with `Executor`. It owns worker pools, leases, progress, instrumentation and execution state contracts. Storage adapters live in the scan implementations.

`brew-storage` (rank 2), unified storage engine contracts (`StorageEngine`, `TableStorage`, `TableScanner`, `TableWriter`, `RowAccess`, `ColumnarSnapshot`), in-memory table storage, MVCC data structures, physical WAL segments and replay, key indexes, and column synopses.

`brew-txn` (rank 3) owns the transaction manager shared by an instance and the coordinator for each connection. It manages lazy snapshots, read and write sets, conflict detection, commit, rollback and logical journal records. `State` supplies copy-on-write access to metadata and table handles. The physical planner prepares serializable read scopes. The transaction crate replays their immutable `brew-expr` programs without depending on a planner or execution backend.

**Storage engines and formats.**

`brew-storage-cask` (rank 4), persistent columnar Cask storage engine (`CaskTable`, `CaskStore`, `CaskStorageEngine`), row-group stripes, graph links, and checkpointing implementing `brew-storage` contracts.

`brew-system-tables` (rank 4), catalog-backed virtual system metadata tables (`duckdb_*`, `pragma_*`, `brew_links`) implementing `brew-storage` system-table contracts.

`brew-arrow` (rank 2) owns Arrow arrays, schemas and record batches. It converts vectors without depending on file formats. The engine and `brew_formats::arrow` expose the same types.

`brew-formats` (rank 4) provides codecs, shared decoding work and standalone readers. It has no dependency on the execution engine or file storage.

`brew-storage-file` (rank 5) registers file functions and binds them to immutable read or write targets. It owns file discovery, SQL options, scan requests and output publication.

**Logical and physical planning (Ranks 5 to 12).**

`brew-logical-planner` (rank 5), logical query compilation organized into four explicit responsibility areas: `plan/` (immutable bound logical plan IR, `OperatorArena`, `PlanAnnotations` side tables, validation, `Shape`, and textual round-trip), `operators/` (`LogicalOperator` trait, `LogicalOperatorVisitor`, and all 26 concrete logical operators in dedicated modules), `bind/` (`BindContext`, `StatementContext`, `Binder`, visitor-driven statement/expression binding with `ScopedStatementDispatcher` and `ExprBinderDispatcher` extension registries, SQL name, type, overload, and subquery binding), and `optimizer/` (unified `Pass` / `OptimizerRule` trait, extensible `OptimizerPipeline`, cardinality estimation, join ordering, and predicate transfer). Language policy (`Dialect`, `Semantics`) is statically enforced by `cargo xtask layers` to stop at `bind/`.

`brew-physical-planner` (rank 12), single immutable `PhysicalPlan` IR, all 26 built-in `PhysicalOperator` implementations, preparation of serializable read sets, and visitor-driven `PhysicalPlanner` (`LogicalOperatorVisitor` dispatching into per-operator-family `plan_*.rs` builders, plus `PhysicalPlannerRule` extension/override hooks) shared by both execution backends with zero legacy fallback, organized into `plan/`, `planner/` and `operators/`.

**Execution backends (Rank 13 equal siblings).**

`brew-exec-vectorized` (rank 13) binds physical operators to query resources in `build/`, prepares scan cursors in `scan/` and connects the resulting pipelines to the executor. The [physical operator contract](32-physical-operator-contract.md) describes how operators provide execution state.

`brew-exec-compiled` (rank 13) translates a validated physical plan through `compile_physical` into a relational tree (`plan/`), splits it into pipelines (`pipe/`) and emits QIR (`codegen/`, `ir/`). The driver selects the interpreter, direct x86-64 emitter or optional Cranelift JIT and uses the shared `ScanDriver` interface for storage access.

**Engine, embedding, clients, and network protocols (Ranks 16 to 20).**

`brew-engine` (rank 16), database instance ownership, session state, SQL transaction statements, checkpoint scheduling, execution of bound storage operations, `CompiledHost` scan bridge, and execution backend routing.

`brew` (rank 17), the composition root for file functions and Cask and the stable Rust embedding facade (`Database`, `Connection`, `Prepared`, `Appender`, `QueryResult`).

`brew-ffi` (rank 19), C FFI surface (`libduckdb`-compatible and native C bindings).

`brew-cli` (rank 19), the interactive and batch `brew` CLI binary (the only crate permitted to configure an optional global allocator feature).

`brew-server` (rank 19), protocol-agnostic server host owning TCP and Unix listeners, session thread pooling, `poll(2)` wake pipes, TLS/X509 termination, HBA/role/database catalogs, cooperative cancellation, and pluggable `ProtocolHandler` dispatch.

`brew-protocol-pg` (rank 20), PostgreSQL wire protocol handler plugin implementing `brew-server::ProtocolHandler` and shipping the `brew-server` binary.

**Tools.**

`xtask`, the workspace build, conformance, architecture gate (`layers`, `rids`, `seams`, `style`, `pg-check`), and benchmark driver.

## 18.2 Dependency rules

**Dependencies point downward only, and it is checked in CI by a graph tool, not by convention.** A cycle is a build failure.

**Backend selection and query lifecycle belong in `brew-engine`.** Vectorized pipeline construction belongs in `brew-exec-vectorized`, compiled query execution belongs in `brew-exec-compiled`, and pipeline dependency driving belongs in `brew-pipeline`. Neither execution backend depends on the other. No format crate, encoding layer, or storage crate depends on an executor, keeping format readers and storage engines usable and testable standalone. The `brew` facade depends on `brew-engine` rather than directly on either backend.

**`brew-vector` is depended on by almost everything and depends on almost nothing.** Its interface is specified before the operators are written and changed only by RFC, per document 7.1.

**Feature flags are for optional functionality, never for correctness variants.** No feature flag changes a query's answer. A flag that turns off the JIT changes how the answer is computed and not what it is, and document 16.3 proves that.

**Outside crates are the exception and not the default**, on the terms section 18.5 sets out. One of them is the global allocator, which no library in this workspace may set and the shell does.

**Compile time is a tracked metric with a budget.** Ten minutes for a clean release build of the whole workspace, measured in CI, and a change that pushes past it is a change that needs to justify itself. The kernel generator in document 7.3 is the main risk here and its table is the throttle.

## 18.3 Stability tiers

Three tiers, because "we might change this" and "we will never change this" are both useless to a user without a boundary between them.

**Tier 1, stable and semantically versioned.** The `brew` crate's public API, the C API, the SQL surface, the storage format, and the four compatibility levels. Breaking changes require a major version and a migration path. The storage format additionally requires that an old file always opens in a new version, forever.

**Tier 2, public but versioned with the workspace.** `brew-parser`, `brew-logical-planner`, `brew-physical-planner`, `brew-formats`. Useful standalone, published to crates.io, may break at a minor version with a changelog entry. These are the crates someone builds a different tool on and they are worth publishing for that reason.

**Tier 3, internal.** Everything else. Published to crates.io so that the workspace builds from a registry, documented as internal, no stability promise at all. Anyone depending on `brew-exec-vectorized` or `brew-exec-compiled` internals has been told what they are doing.

## 18.4 How research gets absorbed

The claim in document 00 is that the crate structure lets modern work be adopted without a rewrite. Concretely, for the kinds of work document 01 surveys.

**A new encoding.** A module in `brew-encoding`, a row in the candidate table, kernels generated. Nothing above changes. This is the case the tree is most optimized for because it is the case that recurs most often.

**A new operator algorithm** belongs to a `PhysicalOperator` and its `PhysicalPlannerRule` inside `brew-physical-planner`. Every built-in logical operator lowers through the single `PhysicalPlan` consumed by both `brew-exec-vectorized` and `brew-exec-compiled`; extensions implement the common operator and execution roles. A separate vectorized operator tree is not introduced.

**A new optimizer rewrite.** A pass implementing `Pass` (`OptimizerRule`) in `brew-logical-planner/src/optimizer/` registered in `OptimizerPipeline`, automatically getting per-pass disabling and automatic bisection.

**A new execution model**, which is the hardest case and the one where a clean boundary is worth the most. A GPU backend, a different compilation strategy, a different vectorization width: this consumes a physical plan and produces results, which is why document 13.6 makes the physical plan serializable to Substrait. Sirius is the existence proof that this shape works.

**A new file format.** A crate alongside `brew-parquet`, depending only on `brew-vector`.

**What the tree does not make easy**, and it is worth being honest about it: changing the vector size, changing the physical form set, or changing the string representation. Those are in `brew-vector` and they touch everything. That is the price of having a wide fast interface at the bottom, it is the right price, and it is exactly why document 00 settles the vector size up front rather than leaving it to be discovered. #480 changed it anyway, from 1024 to 8192, and the blast radius was smaller than this paragraph expects: the constant itself, and eight tests across four crates that had written a length down instead of working it out from the constant. The tests were the whole of the cost, which says the thing to be careful about is not the size but whether the code that depends on it says so.

## 18.5 The zero dependency rule, and the one exception

The rule that the rest of this document keeps referring to, written down here because it was being cited before it was stated.

**The engine does not depend on outside crates for anything it could write.** That is why `brew-compress` contains a Snappy and a zstd rather than a line in a manifest, why [executor hashing](engine/06-hash.md#65-hash-function) uses workspace primitives and [batched I/O](engine/05-scan.md#53-batched-io) uses the existing file and worker-pool interfaces. What it buys is a build with a small attack surface, a compile time nobody else controls, and no day where a dependency's major version decides what the engine does next.

The rule is about the engine. It is not about the shell.

**A global allocator is an exception because it is not a library's to choose.** In Rust exactly one crate in a program may set `#[global_allocator]`, and a library that sets one has taken the choice away from every program that embeds it. For `brew` that is the Rust API, the C API, the Arrow bridge and anything linking any of them, and none of those asked. So the attribute belongs on a binary, the workspace has one binary that ships, and `crates/brew-cli/src/main.rs` is where it goes. Nothing the engine links picks up a line of it.

**What it is worth.** A bulk load is an allocator benchmark, because the chunks are produced on the worker threads and freed on the one thread draining the query, and glibc returns a block to the arena of the thread that allocated it. Measured on server2 with 20 million rows over two columns, best of five: glibc loads in 0.95 seconds, mimalloc in 0.44, jemalloc in 0.93. Peak resident memory is 336 MB, 336 MB and 344 MB. Scan queries over a table that is already in memory are a wash across all three on one thread and within noise on six, which is the shape to expect, since a scan takes and gives back a chunk's worth on the same thread and every allocator is good at that.

jemalloc is in that measurement because it is what DuckDB ships on Linux and it was the obvious other answer. It recovers two percent of the load and uses the most memory of the three, so it is not the one.

**An allocator has to be measured as configured and not as advertised.** The first build of this was two and a half times slower than the glibc it replaced, and finding out why took longer than wiring it up. Two settings decide it and both are in the workspace manifest. The crate defaults to mimalloc 3, which on this load is twice the time and 80 MB more than mimalloc 2, so the `v2` feature pins the series. mimalloc also asks the kernel for transparent huge pages on the memory it reserves, and on a long running machine whose free memory has fragmented, serving those faults means waiting for compaction: same fault count, four times the system time. The `no_thp` feature turns the request off. Neither of those is a thing the crate's README would have told us, and the general lesson is that a dependency taken for its performance is a dependency whose configuration is part of the engine.

**The same rule applies to the wrapper, so the wrapper is ours.** The `mimalloc` crate's `GlobalAlloc` answers every allocation with `mi_malloc_aligned(size, align)` whatever the alignment is, and mimalloc only has a fast path for that when the block is small enough to come off a thread's free list of small blocks, which is a kilobyte. A column of a chunk is two thousand values and never is, so every buffer a query took went down a path marked `noinline` that checked the alignment was a power of two, checked the size against the small limit, worked out that a plain allocation would have been aligned enough after all, made one, and checked the answer. Growing had the same shape with a worse ending. `mi_realloc_aligned` passes an alignment of eight or less straight through and takes the slow path at sixteen, and the slow path allocates and copies rather than growing a block where it is, so a `Vec` of anything as aligned as an `i128`, which for the engine means a decimal or an aggregate's accumulator, copied itself every time it grew. `crates/brew-cli/src/heap.rs` is the same four calls with the alignment decided at the call, where the `Layout` is a constant and the compiler folds the question away. It is worth about a third of a percent of TPC-H at SF1 measured on instructions retired, and it is the only `unsafe` in the shell, which is why the lint there is `deny` and not `forbid` and why the file carries the argument.

**The cost, stated plainly.** mimalloc is a C library behind `libmimalloc-sys`, so the default build of the shell now wants a C compiler. `cargo build --no-default-features` gives the old build back, and that is the build the numbers above are measured against, so the flag is not decoration.

Since then the default has gone back to the system allocator, and mimalloc is the `mimalloc` feature of `brew-cli`. Measured again on server3 over the 43 ClickBench queries, glibc took 12 percent less CPU and 21 percent less peak memory on the native table and 10 and 17 percent less on Parquet, almost all of it page faults mimalloc took and glibc did not, and the loads above no longer favour mimalloc. `crates/brew-cli/src/main.rs` has the numbers.

**This is not a substitute for the page pool.** `crates/brew-vector/src/buffer.rs` already describes the thing that would make the allocator matter less: a pool the vector sized runs are taken from and given back to, which is the buffer manager arriving from the other direction. An allocator that recycles well hides the cost of churning a few hundred thousand buffers. Not churning them is still better, and the measurement above is the reason to do it rather than a reason not to.
