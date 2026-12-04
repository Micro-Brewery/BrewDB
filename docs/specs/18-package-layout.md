# Package layout

Document 00 says modular via crates so that modern research can be absorbed. That phrase is easy to write and it only means something if the boundaries are drawn where the research actually arrives. This document draws them, states the dependency rules, and sets the stability tiers.

The failure mode being avoided is a crate tree that looks modular and is not: forty crates that all depend on each other, where changing an encoding means touching nine of them. The test of a boundary is whether a new idea from a paper can be implemented behind it without changing anything above it.

## 18.1 The tree

**Foundation.**

`brew-common`, the types, values, error types, arena allocator, hashing, and the small utilities everything needs. Depends on nothing in the workspace. Kept small on purpose, because a common crate is where a codebase's cyclic dependencies go to hide.

`brew-io`, files, direct I/O, io_uring, the thread pool backend, object storage, and the interception shim from document 16.5. Depends on `brew-common`.

`brew-compress`, the block compression codecs, written rather than depended on because the zero dependency rule in 18.4 leaves no alternative. Snappy first, since Snappy is what almost every Parquet writer emits. Depends on `brew-common`. Rank 1 and not higher because a codec turns bytes into bytes and knows nothing about a vector or a page, so everything between it and the format readers that use it is free to not know it exists.

`brew-metrics`, the document one execution reports about itself and the JSON it is written as: the timings, the resources it used, the strategy chosen at every seam, a row per pipeline, a row per operator, and a list of warnings generated from those numbers rather than written by hand. Rank 1 and not higher, because everything with a number to report is above it, including the instrumentation in `brew-execution-common`, and a crate that collects from the whole engine has to sit under all of it rather than beside the first part that reports into it. Depends on `brew-common`.

**Data representation.**

`brew-seam`, the seam machinery: the `Strategy` trait, the registries, the provenance a strategy cites, the session settings that pin one, and the policy that picks one when nobody has. It holds no implementation of anything. Rank 2, which is low enough that every crate with a swappable mechanism in it can reach the registry and high enough that the planning context can grow a vector form field without the rank moving. Depends on `brew-common`.

`brew-vector`, vectors, physical forms, validity, selection vectors, string representation, and the type-specific buffers. This is the widest interface in the system per document 7.1 and it is the crate with the strongest stability requirement inside the workspace.

`brew-encoding`, every encoding from document 06: the kernels, the cascade machinery, the cost model, the multi-column detection. **This is the most important boundary in the tree.** A new encoding from a paper is a new module here plus a row in the candidate table, and nothing above this crate changes. If adding ALP's successor requires editing the execution engine, this boundary was drawn wrong.

`brew-kernels` retains preparation, remaining function families and transitional forwarding at rank 5. Aggregate definitions, native state and batch/export computation are owned by brew-functions-aggregate at rank 4. Numeric and encoding adapters depend on the migrated scalar implementations at rank 4; remaining callers use temporary forwarding entry points. Shared conversions, comparisons, logic, selection, membership and sort bytes live in `brew-functions-common`; consumers use common directly. Remaining families use shared helpers through transitional aliases while their implementations move.

**Storage.**

`brew-storage`, blocks, row groups, column chunks, the buffer manager, statistics, the free list, the header. Depends on `brew-io`, `brew-vector`, `brew-encoding`.

`brew-txn`, MVCC, the WAL, checkpointing, versions.

`brew-catalog`, schemas, tables, views, sequences, constraints, dependency tracking, and the global dictionary and symbol table objects.

**Front end.**

`brew-parser`, lexer, parser, AST, textual round trip. Depends only on `brew-common`, which means it can be used standalone as a SQL parser and that is a genuinely useful artifact in its own right.

`brew-bind`, name resolution, type resolution, overload resolution, subquery binding, and the logical plan.

`brew-expr` owns bound expression types, arena storage and read access, together with function identities, descriptors, signatures, scalar/aggregate/window contracts and immutable registration views at rank 2. It depends only on `brew-common` and `brew-vector`; concrete function implementations and planning consumers depend on it.

`brew-functions-common` contains shared native batch computation at rank 3, below function implementations and above vector encoding and PostgreSQL type conversion. It has no SQL name registration or function-family dependency. `brew-functions-scalar` owns numeric, bitwise, encoding and digest signatures, implementations and registered factories at rank 4. Engine owns and assembles the instance registry. `brew-functions-nested` owns native collection/VARIANT and PostgreSQL array definitions at rank 4. `brew-functions-aggregate` owns aggregate signatures, inline states, sketches/quantiles, native batch loops and state export at rank 4. Engine supplies their shared capabilities and registry assembly; each family depends on expr/common and lower layers. `brew-functions-window` owns dedicated window signatures, ranking/value/offset computation and interpolation at rank 4; partition sorting and frame scheduling stay in exec. Table-function implementations retain their existing owners until their migration. [Function contracts and registration](22-function-registry.md) and [shared computation](23-common-computation.md) specify the implemented boundaries.

**Optimization and planning.**

`brew-plan` owns the bound logical relation tree, its textual form, relational validation and the existing Shape mapping for operator/pipeline identities. It embeds the common expression arena. Physical input slots are rejected at logical optimization entry points.

Physical planning lives in `brew-execution-common` alongside the operators it selects. Its `plan_physical` entry dispatches to separate `plan_get`, `plan_filter` and `plan_project` modules through a narrow source resolver. It reuses the existing optimizer predicate analysis without invoking logical optimization. That dependency still brings the optimizer's catalog/storage dependencies transitively; direct resource access remains in the upper adapters. [The physical operator contract](32-physical-operator-contract.md) specifies implemented state and remaining adapters.

`brew-optimizer`, the rewrite passes, cardinality estimation, join ordering, RPT, layout adaptation. Each pass is a module with a uniform interface, which is what makes document 9.1's per-pass disabling and document 14.2's automatic bisection possible.

**Execution.**

`brew-execution-common` owns physical planning, PhysicalPlan/PhysicalOperator, executable Scan/Filter/Project, Schema/Properties, input bindings, Prepared/Step and compaction at rank 12. It also owns OperatorState and shared source/operator/sink state, Pipeline/Morsel/Progress, serial/parallel drivers, instrumentation, result delivery, Executor and the existing Pool/Lease/resource views. These responsibilities have separate modules within one crate. The former physical-plan, physical-planner and pipeline packages are removed. Common has no dependency on engine or either backend. Executor validates ordered dependencies and drives them on the existing Pool/Lease; ready queues and Blocked wakeup scheduling remain later work. The database retains ownership of Memory, Pool and PagePool. Temporary typed Stream/Sink protocols for unmigrated families are isolated in `legacy`.

`brew-exec` builds vectorized pipelines from executable physical operators at rank 13. Stored Scan/Filter/Project subtrees retain those same operator Arcs and create fresh execution state. Query owns result delivery and delegates driving to brew_execution_common::Executor. Unmigrated families, sorting/spilling and native resource adapters retain their existing ownership until their migrations. Shape/Counters identities remain stable. Public brew_exec paths re-export the shared Schema and expression execution implementations.

`brew-qc-ir` and the other `brew-qc-*` crates, the compiled engine of `docs/specs/compiler/`. Their ranks and what each may depend on are in `docs/specs/compiler/19-crate-layout.md`. They replace `brew-ir` and `brew-jit`, which were nine line scaffolds for the four tier design of document 8.

Compiled consumers use common execution components at their existing fusion granularity. Common does not require generated code to pass through a vectorized driver once per physical node. Compiled planning still consumes its existing representation and uses the existing scan bridge; convergence on the common physical plan remains separate migration work.

**Formats.**

`brew-parquet`, `brew-arrow`, `brew-csv`, `brew-json`, `brew-iceberg`, `brew-delta`. Each independent, each depending only on `brew-vector` and the foundation crates. None of them depends on the execution engine, which means each can be used standalone and each can be tested standalone.

`brew-duckdb-format`, reading and writing DuckDB's storage format per document 12.1. Isolated deliberately, because it is the crate most likely to need a version-specific fork and because it is the one whose churn is driven entirely by someone else's release schedule.

**Top level.**

`brew-engine`, database instances, sessions and engine coordination at rank 16. `database::Inner` owns the existing Memory, Pool and PagePool; `session::Conn` owns connection state and cleanup. Transitional query, command, transaction and storage services have explicit replacement owners in [the adapter inventory](../../crates/brew-engine/src/adapters/README.md).

`brew`, the embedding API at rank 17. Database methods forward to brew-engine, Appender retains its row buffer and flush API, and connections, prepared statements, configuration and results retain their public brew paths through reexports. The engine has no dependency on this facade.

`brew-c-api`, the `libduckdb`-compatible C surface, plus a native C surface.

`brew-cli`, the shell.

`brew-extension`, the host side of DuckDB's extension ABI.

**Tools.**

`xtask`, the build and benchmark and codegen driver, in the workspace, not a shell script.

## 18.2 Dependency rules

**Dependencies point downward only, and it is checked in CI by a graph tool, not by convention.** A cycle is a build failure.

**Backend selection and query lifecycle belong in `brew-engine`.** Vectorized pipeline construction belongs in `brew-exec`, and dependency driving belongs in `brew-pipeline::Executor`. In particular no format crate depends on an executor, no encoding crate does, and no storage crate does. This keeps format readers usable standalone and keeps the encoding layer from acquiring an execution dependency. The brew facade depends on brew-engine rather than directly on brew-exec.

**`brew-vector` is depended on by almost everything and depends on almost nothing.** Its interface is specified before the operators are written and changed only by RFC, per document 7.1.

**Feature flags are for optional functionality, never for correctness variants.** No feature flag changes a query's answer. A flag that turns off the JIT changes how the answer is computed and not what it is, and document 16.3 proves that.

**Outside crates are the exception and not the default**, on the terms section 18.5 sets out. One of them is the global allocator, which no library in this workspace may set and the shell does.

**Compile time is a tracked metric with a budget.** Ten minutes for a clean release build of the whole workspace, measured in CI, and a change that pushes past it is a change that needs to justify itself. The kernel generator in document 7.3 is the main risk here and its table is the throttle.

## 18.3 Stability tiers

Three tiers, because "we might change this" and "we will never change this" are both useless to a user without a boundary between them.

**Tier 1, stable and semantically versioned.** The `brew` crate's public API, the C API, the SQL surface, the storage format, and the four compatibility levels. Breaking changes require a major version and a migration path. The storage format additionally requires that an old file always opens in a new version, forever.

**Tier 2, public but versioned with the workspace.** `brew-parser`, `brew-plan`, `brew-arrow`, `brew-parquet`. Useful standalone, published to crates.io, may break at a minor version with a changelog entry. These are the crates someone builds a different tool on and they are worth publishing for that reason.

**Tier 3, internal.** Everything else. Published to crates.io so that the workspace builds from a registry, documented as internal, no stability promise at all. Anyone depending on `brew-exec`'s internals has been told what they are doing.

## 18.4 How research gets absorbed

The claim in document 00 is that the crate structure lets modern work be adopted without a rewrite. Concretely, for the kinds of work document 01 surveys.

**A new encoding.** A module in `brew-encoding`, a row in the candidate table, kernels generated. Nothing above changes. This is the case the tree is most optimized for because it is the case that recurs most often.

**A new operator algorithm** belongs to the corresponding executable physical operator and its planner selection. Unmigrated families remain in brew-exec until their physical migration; extensions implement the common operator and execution roles. A separate vectorized operator tree is not introduced.

**A new optimizer rewrite.** A pass module in `brew-optimizer` with the uniform interface, automatically getting per-pass disabling and automatic bisection.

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
