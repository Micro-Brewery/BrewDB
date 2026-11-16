# Code layout

Twenty-nine crates exist. This is what v2 needs them to become, and the lints that keep them that way.

## 1. What is there

```
16736  brew-parser      SQL text to AST. DuckDB's grammar.
 9658  brew-kernels    Scalar, aggregate, compare, cast.
 6714  brew-exec       Operators, expressions, keys, spill, sort, topn.
 6386  brew            Database, catalog wiring, 2109 lines of tests.
 5867  brew-parquet    Thrift, metadata, pages, values, hybrid encodings.
 4606  brew-optimizer        Filter, columns, fold, limit, nulls, topn, transitive.
 4587  brew-encoding   The M1 encoder laboratory, including sketch.rs.
 4277  brew-bind       AST to logical plan, name and type resolution.
 4192  brew-plan       The logical plan.
 3862  brew-vector     Vector, chunk, validity, selection, string, layout.
 3549  brew-io         File and Filesystem traits, pool, 945-line simulator.
 2877  brew-common     Types, errors, result.
 2723  brew-cli        Shell, args, formatting.
 2627  brew-compress   Snappy and friends.
 2483  brew-regex      Parser and matcher.
 2044  brew-functions  Signatures and overload resolution.
 1490  brew-csv
 1095  brew-catalog
  939  brew-arrow
  254  brew-storage    MemoryTable, and nothing else.
    9  brew-txn, brew-json, brew-jit, brew-ir, brew-iceberg,
       brew-duckdb-format, brew-delta, brew-c-api, brew-extension
```

Zero external dependencies, edition 2024, Rust 1.85, everything pinned at one version, workspace lints on.

## 2. What changes

**`brew-vector` becomes the data model.** `Vector` becomes `Column`, `Body` becomes `Form`, and the encoded forms from [`05-data-model.md`](05-data-model.md) land here. It gains `FormSet` and the `FormAware` trait. It does not gain any kernel.

**`brew-exec` splits.** It is 6,714 lines holding operators, expressions, key encoding, spilling, sort and top-N, and under [`04-modularity.md`](04-modularity.md) each of those is a different seam owner. It becomes:

``` brew-seam        Strategy, Registry, Provenance, Policy, Context.
                 Depends on brew-common only. Every seam trait that
                 is not tied to one crate lives here.
brew-buffer      BufferManager, Budget, MemoryOwner, eviction strategies. brew-pipeline    Source, Stream, Sink, Progress, Blocked, Chunk plumbing,
                 the serial driver, the instrumentation shim.
brew-sched       The parallel scheduler, morsel queue, Exchange, transports. brew-expr        Program, ExprCompiler and its strategies. brew-hash        Key encoding, hash functions, every hash table. brew-agg         AggregateFunction, the three grouping shapes, parallel merge. brew-join        Every join, including the nested-loop reference. brew-sort        Normalised keys, radix, merge, top-k, heavy hitters. brew-window brew-exec        What is left: the operator catalogue that wires the above
                 into pipelines. Should end up small.
```

**`brew-storage` becomes the storage engine.** 254 lines of `MemoryTable` becomes the block-page-tile format from [`06-storage.md`](06-storage.md), the write path, the block directory, and statistics. `MemoryTable` survives as a reference table implementation for tests.

**`brew-encoding` becomes a library rather than a laboratory.** Its chooser becomes `storage.encoder` strategies; its `sketch.rs` becomes the statistics source [`12-optimizer.md`](12-optimizer.md) depends on. This is the crate with the most existing value and the least existing integration.

**`brew-metrics` is new.** The document schema from [`14-metrics.md`](14-metrics.md), its serialisation, the `EXPLAIN ANALYZE` renderer, and the compatibility corpus of old documents.

**`brew-jit` stays nine lines** until somebody registers an `ExprCompiler` in it.

## 3. The dependency rules

Enforced by `xtask lint deps`, which fails the build.

**Seam traits live in the lowest crate that needs them.** `CompareKernel` in `brew-kernels`, `HashTable` in `brew-hash`, `MemoryOwner` in `brew-buffer`. `brew-seam` holds only the machinery.

**The planner depends on registries, never on implementations.** `brew-optimizer` may ask `brew-hash`'s registry which tables are applicable; it may not name `unchained`.

**No implementation of a seam depends on another implementation of the same seam.** Shared helpers move up one level.

**An implementation crate exports no plan types.** If `brew-hash` needs the planner to know something, it says it through `Context` and `applicable()`. This is the rule that stops the seam mechanism from growing into a parallel architecture.

**Nothing below `brew-pipeline` knows about threads.** `brew-kernels`, `brew-vector`, `brew-hash`, `brew-sort` are all single-threaded code that happens to be `Send`.

**Everything that holds query state depends on `brew-buffer`.** That is how the no-allocation-outside-`Budget` rule is checkable.

## 4. The lints

Six, all in `xtask`, all failing the build. Each exists because a specific mistake in this design is invisible without it.

`xtask lint rowloop`, no `Scalar` or `Value` constructed inside a loop over a column length. This is v1's finding, the one it called the single most valuable thing found in six months, and it is the cheapest lint in the set.

`xtask lint seams`, no `#[seam]` trait method takes only scalar parameters, and no `#[seam]` trait object is invoked from a function containing a row-count loop. [`04-modularity.md`](04-modularity.md) section 3.

`xtask lint memory`, no unbounded `Vec`, `HashMap`, `Box` or `String` field on a type implementing `Sink` or used as `Local`, unless annotated `#[bounded(N)]`. [`07-memory.md`](07-memory.md) section 3.

`xtask lint pointerfree`, no reference or raw pointer in any type reachable from a spillable page. [`07-memory.md`](07-memory.md) section 6, and it is what makes F11 cheap.

`xtask lint deps`, section 3 above.

`xtask lint flatten`, every `Column::flatten` call site is registered in a list with a reason, so that the list is reviewable and a new one requires a deliberate line. v1 had this for its one legitimate caller and it is worth keeping as the set grows.

## 5. What stays out

The historical dependency constraints remain design context. Current Rust microbenchmarks use xtask, including its timing module; Python querybrew supplies end-to-end measurements. The I/O interface and compiled-engine dependencies are governed by the actual workspace manifest and layer checks, not by a former runner's measure.rs module.

The cost is real and worth naming: the project cannot borrow anybody's kernels, anybody's Parquet reader, or anybody's SIMD library. The benefit is that every number in the ledger is attributable to code in this repository, which for a project whose entire claim is a performance claim is worth more than it costs.
