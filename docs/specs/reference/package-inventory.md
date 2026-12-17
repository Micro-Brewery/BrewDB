# Package layout

[Cargo.toml](../../../Cargo.toml) defines the workspace and exact version pins. [xtask/layers.toml](../../../xtask/layers.toml) assigns ranks and roles to database packages. Use `cargo metadata --locked --format-version 1 --no-deps` to enumerate workspace members, including the separate `xtask` tool.

The graph separates logical semantics, physical operators, execution backends and storage providers. [Architecture](../04-architecture.md) follows a statement across those boundaries.

## 18.1 The tree

Crate dependencies follow the ranks enforced by `xtask/layers.toml` and `cargo xtask layers`.

**Foundation (Ranks 0 to 1).**

`brew-common` (rank 0), the types, values, error types, metrics, seam machinery (`Strategy` trait, registries, provenance, session settings), arena utilities, hashing, and GUC parameters everything needs. Depends on nothing in the workspace.

`brew-io` (rank 1) provides positional file access, request submission, a blocking worker pool, mapping support and simulated filesystems. See [I/O and memory](../storage/10-memory-and-io.md).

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

`brew-logical-planner` (rank 5) owns [binding](../../../crates/brew-logical-planner/src/bind/mod.rs), [logical operators](../operators/33-logical-operator-contract.md), the plan arena, annotations, validation, text round trips, [optimization](../planner/03-the-pass-pipeline.md) and EXPLAIN formatting. `Binder::bind` resolves a parsed statement. The optimizer rewrites the bound plan.

`brew-physical-planner` (rank 12) lowers logical nodes through `PhysicalPlanner` and its rules. It owns the [physical plan and operator contract](../operators/32-physical-operator-contract.md), input layouts, preparation of serializable read sets and the shared operator implementations used by the two backends.

**Execution backends (Rank 13 equal siblings).**

`brew-exec-vectorized` (rank 13) binds physical operators to query resources in `build/`, prepares scan cursors in `scan/` and connects the resulting pipelines to the executor. The [physical operator contract](../operators/32-physical-operator-contract.md) describes how operators provide execution state.

`brew-exec-compiled` (rank 13) translates a validated physical plan through `compile_physical` into a relational tree (`plan/`), splits it into pipelines (`pipe/`) and emits QIR (`codegen/`, `ir/`). The driver selects the interpreter, direct x86-64 emitter or optional Cranelift JIT and uses the shared `ScanDriver` interface for storage access.

**Engine, embedding, clients, and network protocols (Ranks 16 to 20).**

`brew-engine` (rank 16), database instance ownership, session state, SQL transaction statements, checkpoint scheduling, execution of bound storage operations, `CompiledHost` scan bridge, and execution backend routing.

`brew` (rank 17), the composition root for file functions and Cask and the stable Rust embedding facade (`Database`, `Connection`, `Prepared`, `Appender`, `QueryResult`).

`brew-ffi` (rank 19) exposes native C bindings and a [subset of the DuckDB C API](../../../crates/brew-ffi/src/lib.rs).

`brew-cli` (rank 19), the interactive and batch `brew` CLI binary (the only crate permitted to configure an optional global allocator feature).

`brew-server` (rank 19), protocol-agnostic server host owning TCP and Unix listeners, session thread pooling, `poll(2)` wake pipes, TLS/X509 termination, HBA/role/database catalogs, cooperative cancellation, and pluggable `ProtocolHandler` dispatch.

`brew-protocol-pg` (rank 20), PostgreSQL wire protocol handler plugin implementing `brew-server::ProtocolHandler` and shipping the `brew-server` binary.

**Tools.**

`xtask`, the workspace build, conformance, architecture gate (`layers`, `rids`, `seams`, `style`, `pg-check`), and benchmark driver.

## 18.2 Dependency rules

`cargo xtask layers` checks workspace dependency ranks, role and edge restrictions, usage of production dependencies and the boundary for dialect policy. See the [checker](../../../xtask/src/layers.rs) for the scope of each check.

`brew-engine` owns backend selection and the query lifecycle. Vectorized pipeline construction belongs in `brew-exec-vectorized`, compiled query execution belongs in `brew-exec-compiled`, and pipeline dependency driving belongs in `brew-pipeline`. Neither execution backend depends on the other. No format crate, encoding layer, or storage crate depends on an executor, keeping format readers and storage engines usable and testable standalone. The `brew` facade delegates execution to `brew-engine`.

`brew-vector` defines shared vector forms, selection and validity. Check the effects of a layout change on [storage encodings](../storage/04-encoding-and-dictionaries.md) and [execution](../engine/03-data-plane.md).

Feature flags select optional functionality. Check equivalent SQL results across supported execution modes and record any compiled refusal or fallback.

[External dependencies](#185-external-dependencies-and-allocator-selection) are declared in the workspace. The shell owns its allocator choice.

Clean release build time is a design budget. Record the machine, toolchain, build profile and cache state when evaluating it.

## 18.3 Stability tiers

Three tiers, because "we might change this" and "we will never change this" are both useless to a user without a boundary between them.

**Tier 1, stable and semantically versioned.** The `brew` crate's public API, the C API, the SQL surface, the storage format, and the four compatibility levels. Breaking changes require a major version and a migration path. The storage format additionally requires that an old file always opens in a new version, forever.

**Tier 2, public and versioned with the workspace.** `brew-parser`, `brew-logical-planner`, `brew-physical-planner` and `brew-formats` may change their interfaces at a minor version with a [changelog entry](../../../CHANGELOG.md).

**Tier 3, internal.** Other workspace crates can change with the engine. This includes the backend-specific lowering and execution APIs.

## 18.4 How research gets absorbed

The claim in document 00 is that the crate structure lets modern work be adopted without a rewrite. Concretely, for the kinds of work document 01 surveys.

**A new encoding.** Start with [vector encodings](../../../crates/brew-vector/src/encoding/mod.rs). A persistent encoding also needs reader and writer support, a compatibility decision and [storage tests](../storage/11-measurement-and-testing.md).

**A new operator algorithm** belongs to a `PhysicalOperator` and its `PhysicalPlannerRule` inside `brew-physical-planner`. Every built-in logical operator lowers through the single `PhysicalPlan` consumed by both `brew-exec-vectorized` and `brew-exec-compiled`; extensions implement the common operator and execution roles. A separate vectorized operator tree is not introduced.

**A new optimizer rewrite.** Implement the [pass contract](../../../crates/brew-logical-planner/src/optimizer/pass.rs) and test it in the required sequence. Add built-in passes to the [ordered list](../../../crates/brew-logical-planner/src/optimizer/mod.rs).

**A new execution model.** Consume the [physical plan](../operators/32-physical-operator-contract.md), define admission and refusal behavior, and integrate with engine selection, accounting and cancellation. See [the current backends](../engine/00-README.md).

**A new file format.** Add the reader or writer to [brew-formats](../../../crates/brew-formats/src/lib.rs). [brew-storage-file](../../../crates/brew-storage-file/src/lib.rs) binds SQL options, paths and storage targets. See [table functions and COPY](../functions/34-table-functions-and-scans.md).

**What the tree does not make easy**, and it is worth being honest about it: changing the vector size, changing the physical form set, or changing the string representation. Those are in `brew-vector` and they touch everything. That is the price of having a wide fast interface at the bottom, it is the right price, and it is exactly why document 00 settles the vector size up front rather than leaving it to be discovered. #480 changed it anyway, from 1024 to 8192, and the blast radius was smaller than this paragraph expects: the constant itself, and eight tests across four crates that had written a length down instead of working it out from the constant. The tests were the whole of the cost, which says the thing to be careful about is not the size but whether the code that depends on it says so.

## 18.5 External dependencies and allocator selection

The [workspace manifest](../../../Cargo.toml) lists shared external versions. Individual package manifests select dependencies and features. Examples include time zone and math support, the PostgreSQL server’s TLS providers and the optional Cranelift backend. To check a specific build, use `cargo tree -p brew-cli -e features` or `cargo tree -p brew-protocol-pg -e features`.

The [shell manifest](../../../crates/brew-cli/Cargo.toml) enables `mimalloc` by default. The [shell binary](../../../crates/brew-cli/src/main.rs) selects the global allocator and [heap.rs](../../../crates/brew-cli/src/heap.rs) implements the allocation calls. Embedding applications retain their own allocator choice. Build the shell with `cargo build --release -p brew-cli --no-default-features` to compare the system allocator. Record the feature set and machine with any comparison. The shell source preserves the earlier measurements and allocator settings.
