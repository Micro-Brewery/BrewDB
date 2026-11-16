# brewdb

The project is named **brewdb**. Rust crates and code identifiers use `brew` (for example, `brew-common` and `brew_common`), and the command-line executable is `brew`. Native file signatures use `BREW` and the persistent hash probe uses `brew`. Files written with the upstream signatures or hash probe require migration before use. Compatibility tests use the sibling `brewdb-testing` project and its `BREW_COMPAT_*` environment variables. Performance measurements use querybrew.

An embedded analytical database written in Rust, compatible with DuckDB.

Its own columnar format with global dictionaries and multi-column compression, and operators that run directly on the encoded data instead of decoding it first. The bar is ten times DuckDB on ClickBench at a tenth of the disk, and every part of that sentence is a number in [`docs/specs/02-the-goal.md`](docs/specs/02-the-goal.md) that can come out wrong.

The current workspace includes native storage, transactional state, an optimizer, encoded execution, statistics and graph links, PostgreSQL parsing, a query compiler and a DuckDB-style shell. See [project integration notes](docs/specs/00-README.md#current-project) for the implemented components and the actual compatibility and benchmark entry points. The specifications preserve design goals and dated experiments; they are not a blanket claim that every compatibility surface is complete. Local checks and remote CI status must be reported separately.

## Why another analytical database

DuckDB is very good and it is the thing to beat, not the thing to complain about. It made single node analytics normal, it is a pleasure to use, and its SQL dialect is the most productive one anybody ships. The gap this project is aiming at is not usability, it is two numbers.

The pinned public comparison in [the baseline document](docs/specs/03-baselines.md) records complete query tables, storage sizes, load times and provenance. Those published measurements motivate the layout experiments, but they are different from a local regression run. Reproduce the current engine comparison through querybrew on the same machine, data and settings before making a performance claim.

In March 2026 Wehrstein, Eckmann, Jasny and Binnig published [Bespoke OLAP](https://arxiv.org/abs/2603.02001), which synthesized a query engine specialized to a fixed workload and measured 11.17x over DuckDB on TPC-H. The headline is not the useful part. The ablation is: constrained to a flat columnar layout and allowed to specialize only its code, the same pipeline got 1.26x on TPC-H and 0.57x on the CEB join workload, meaning it lost. Allowed to specialize the storage layout too, it got 12.35x and 51.40x.

Compilation, fusion, unrolling and prefetch on top of a conventional layout bought about a quarter. Choosing a different physical representation for the data bought an order of magnitude. Every design decision here follows from that inversion, which is why the two longest documents in the specification are the storage and compression ones and why the execution document is written as "fast enough not to be the bottleneck" rather than as the source of the win.

brewdb is aiming at four things at once, stated as falsifiable claims rather than aspirations:

1. **Compatibility.** DuckDB v2.0 files read and written at full fidelity, the SQL dialect at a published weighted coverage, the C API such that a program built against `duckdb.h` links and runs, and extensions loading. Four named levels rather than one binary claim, each with a test suite that produces its own status table.
2. **Aggregate performance.** 10x on total ClickBench hot runtime and on the ClickBench Combined metric against DuckDB, same instance, untuned. 10x on TPC-H at SF100. 5x or better on TPC-DS, JOB and CEB, where the bound is planner robustness rather than scan throughput.
3. **Per-query floor.** No query slower than DuckDB, on any suite, ever. That clause is harder than the aggregate one and it is the one that keeps the design honest, because most ways of winning on average lose badly somewhere.
4. **Resource.** 10x smaller on disk, 10x lower peak resident set, 10x fewer CPU-seconds. This is the axis nobody publishes and it is the one that decides whether the engine is actually better or is merely trading memory for time.

[`docs/specs/15-brewdb-bench.md`](docs/specs/15-brewdb-bench.md) defines measurement and reporting requirements. [`docs/specs/03-baselines.md`](docs/specs/03-baselines.md) contains the maintained public baseline and local-measurement provenance; use it in preference to numbers copied into older design notes.

## Design in one page

**The physical layout is chosen at runtime and re-chosen over time.** Each column gets a representation from a small closed set, picked by a sampling encoder at write time and revised later by a background recompressor that has seen what the queries actually ask for. This is the project thesis and it is where the order of magnitude is supposed to come from.

**Execution runs on encoded data wherever the encoding permits it.** A dictionary encoded column is grouped on its codes, so the group key is four bytes instead of a string. A frame-of-reference column is filtered by transforming the predicate rather than the data. A run-length encoded column is aggregated by arithmetic over the runs. An FSST column is searched in the compressed domain. Decoding is the fallback path, not the default. The obvious risk is that a fast path and a slow path disagree, so [`docs/specs/16-testing.md`](docs/specs/16-testing.md) section 16.2 makes every encoded kernel run against its decoded twin on the same data as a test rather than as an audit.

**Compression is across columns, not only within them.** ClickBench `hits` has 105 columns and a great many of them are functions of each other. A format that compresses each column in isolation cannot see that, and single-column encoding is where the state of the art already is, so it is not where a 10x resource claim can come from. Global dictionaries shared across row groups, shared symbol tables, and recomputation rules are the mechanism. Whether the correlations are actually there in real data is open question one, and M1 measures it before anything is built on top of it.

**Vectors are 1024 values, not DuckDB's 2048.** 1024 is the [FastLanes](https://www.vldb.org/pvldb/vol18/p4629-afroozeh.pdf) unit, and matching it means the compression layer and the execution layer share a granularity. That is what makes compressed execution cheap instead of awkward. The compatibility layer converts at the boundary.

**Four execution tiers, chosen per pipeline.** Interpreted vectorized for short queries, a fused path for the common operator chains, Cranelift for long pipelines, and a hand-written single-pass emitter if and only if the M8 experiment shows Cranelift's compile latency is the binding constraint. Building tier 3 speculatively is how projects spend a year on a backend nothing needed.

**Engine selection.** `SET engine = 'vectorized'` selects the default vectorized executor. `SET engine = 'compiled'` selects the query compiler, which falls back to the vectorized executor for plans it does not support. `RESET engine` restores `vectorized`. Engine names are case insensitive.

**Robust Predicate Transfer in the planner from M4, not bolted on later.** An engine that gets join ordering right by being robust rather than by having a better cardinality estimator is a more defensible design, and it is the only credible path to the JOB and CEB numbers.

**A layer rule that is checked.** The database has 48 packages with assigned ranks, and a crate may depend only on strictly lower ranks. `cargo xtask layers` is a required CI job. This is what makes "the optimizer cannot see the parser" a fact about the build rather than a claim in a document.

**Every layer has a textual form and a round-trip parser.** Logical plan, physical plan, encoded chunk metadata, compiled pipeline IR. Every stage can be dumped, diffed, fuzzed and bisected on its own. That is what modular cashes out to, and it is the mechanism by which a new result from a paper can be dropped into one crate and measured without touching the others.

## Status

The workspace version is 0.10.16. The implementation has progressed beyond the original in-memory M0 shell. Current components and their evidence are described in [project integration notes](docs/specs/00-README.md#current-project), and the original milestone plan remains in [17-milestones.md](docs/specs/17-milestones.md).

Build the shell with `cargo build --release`, then inspect the actual build and machine settings with:

```sh
./target/release/brew --version
./target/release/brew --print-config
./target/release/brew :memory: -c 'SELECT 1;'
```

Run `cargo xtask ci --full` with the environment required by [AGENTS.md](AGENTS.md). The external corpus must link this checkout and use its shell; the MSRV toolchain must actually run. A list of planned compatibility levels, an old milestone issue or a configured workflow is not a current test result.

## Building

```
git clone ssh://git@code.fineres.com:7999/~wenlong/brewdb.git
cd brewdb
cargo build --release
```

**On x86 this needs a CPU from 2013 or later.** The engine is compiled for `x86-64-v3`, which means AVX2, BMI2 and FMA, so the floor is Haswell on Intel and Zen on AMD. Older hardware than that will build and then die with an illegal instruction rather than run slowly, so if you are on a pre-2013 Xeon this is the line to know about. It buys 12.8 percent of the instructions TPC-H retires and 25.2 percent of Q1's, on every query rather than a few, which is the whole reason the floor is there: `docs/specs/perf/66-the-registers-we-already-have.md` has the per query table and `docs/specs/19-open-questions.md` Q7 has the argument. There is no floor on arm, where the baseline is plain arm64 and NEON is part of it. If you need x86 without the floor, `RUSTFLAGS="-C target-cpu=x86-64" cargo build --release` gives you a portable build and gives back the 12.8 percent.

That is the whole of it, on Linux, macOS and Windows. No CMake, no Python in the build, no code generation step that is not a `build.rs` or an `xtask`. Everything else is a task:

```
cargo xtask layers    # check the dependency graph against xtask/layers.toml
cargo xtask style     # check the prose against the house rules
cargo xtask bench     # time the front end against a frozen workload, as a table
cargo xtask bench clickbench  # build brew and measure it through querybrew
cargo xtask smoke     # run a query end to end on this host and check the answers
cargo xtask ci        # run what CI runs, in the order CI runs it
```

`cargo xtask bench <suite>` builds the release `brew` binary and runs querybrew's `benchmark.py`. Querybrew is located at `../querybrew` by default; set `QUERYBREW_REPO` to use another checkout. Prepare its `.venv` and `uv` following querybrew's README. The task invokes the Python runner; it does not build a separate benchmark executable.

```sh
QUERYBREW_REPO=/path/to/querybrew cargo xtask bench clickbench
cargo xtask bench tpch  # uses conf/tpch-sf10.json (SF10)
cargo xtask bench --data /path/to/data --work-dir /path/to/work tpch --queries 1.sql 6.sql
cargo xtask bench --config /path/to/comparison.yaml default
```

Arguments follow querybrew's ordering: global options before the suite, suite options after it. `--config`, `-j` and `--json` select an optional JSON/YAML configuration; its path is relative to the calling directory. Other relative paths follow querybrew's own rules, relative to its checkout.

Default configurations come from the querybrew checkout:

| Command | Configuration | Benchmark |
| --- | --- | --- |
| `cargo xtask bench clickbench` | `conf/clickbench-local.json` | Configured ClickBench run |
| `cargo xtask bench tpch` | `conf/tpch-sf10.json` | Configured TPC-H SF10 run |

All configured engines, repetitions, warmup, threads, settings and database paths are retained. The enabled `dbms: brewdb` entries receive the current release binary; other engine entries keep their configured binaries. Each run gets a fresh output directory. The runner uses querybrew's `default` command so the suite settings in the file, including SF10, take effect. Explicit suite options such as `--queries` or `-s` override the selected benchmark entry using querybrew's own option definitions. Database paths remain as configured; use appropriate paths when changing scale or input data.

An explicit JSON/YAML configuration still uses `parameter.binary_path: "${BREW_BINARY}"` to mark the current-build slots. Other binaries and settings are preserved, and its CLI arguments pass through to querybrew unchanged. For example, the systems in a comparison configuration can be:

```yaml
systems:
  - title: brewdb baseline
    dbms: brewdb
    parameter:
      binary_path: /path/to/baseline/brew
  - title: brewdb current
    dbms: brewdb
    parameter:
      binary_path: "${BREW_BINARY}"
  - title: DuckDB
    dbms: duckdb
    parameter:
      binary_path: /path/to/duckdb
```

Retain the other required querybrew fields (`title`, `repetitions`, `warmup` and `benchmarks` when using `default`). Each invocation writes its resolved config, binary SHA-256, command and fresh results under `target/querybrew/run-*`. Current-build database paths are isolated there unless explicitly configured. The process runs with querybrew's working directory and propagates runner failure to xtask. Interpretation and regression policy remain with querybrew. `cargo xtask bench` without arguments retains the front-end microbenchmark.

## Repository layout

```
crates/         the database, interfaces and shell, 48 workspace packages
docs/specs/     the technical design, subsystem plans and dated experiments
xtask/          build automation, including the layer rule and the prose check
```

[`docs/specs/18-package-layout.md`](docs/specs/18-package-layout.md) explains the rank of each crate and why it is where it is. The two sibling repositories are [`brewdb-testing`](https://code.fineres.com/users/wenlong/repos/brewdb-testing/browse), which is the differential harness against a real DuckDB, and `querybrew`, which is the benchmark runner. They are separate so that a result can be reproduced by someone who does not trust us, without building the engine from a specific commit of the engine's own repository.

`cargo xtask conform` uses `../brewdb-testing` by default; set `BREW_TESTING_REPO` to use another checkout. Clone it with `git clone ssh://git@code.fineres.com:7999/~wenlong/brewdb-testing.git` beside this repository. The task points the harness's `brew` library dependency at this tree and sets `BREW_COMPAT_BREW` to the shell it builds here. It may update the harness's `Cargo.lock` to resolve the local library. CI also clones this internal repository, so its runner needs SSH access to `code.fineres.com:7999`.

## The specification

The original numbered design, subsystem specifications and dated performance notes live under `docs/specs/`. Start with [the project integration notes](docs/specs/00-README.md#current-project), then use the index below for the design. Historical measurements retain their dates and inputs; they do not replace a fresh comparison of the current build. The maintained baseline is [03-baselines.md](docs/specs/03-baselines.md).

| | |
|---|---|
| [00](docs/specs/00-README.md) | What this is, the settled decisions, what to read first |
| [01](docs/specs/01-research-2026.md) | The research the design draws on, with citations |
| [02](docs/specs/02-the-goal.md) | The four axes, stated as falsifiable claims |
| [03](docs/specs/03-baselines.md) | Measured baselines, and where DuckDB's time actually goes |
| [04](docs/specs/04-architecture.md) | Layers, dataflow, threading, errors and cancellation |
| [05](docs/specs/05-storage.md) | The file format, block layout, zone maps, the buffer manager |
| [06](docs/specs/06-compression.md) | Encodings, cascading, multi-column compression, encoded execution |
| [07](docs/specs/07-execution.md) | Vectors, operators, morsels, hash tables, strings, spilling |
| [08](docs/specs/08-codegen.md) | The four tiers, the expression IR, Cranelift, the fallback |
| [09](docs/specs/09-optimizer.md) | Rewrites, predicate transfer, cardinality, layout adaptation |
| [10](docs/specs/10-sql-and-types.md) | The type system, the DuckDB dialect surface, functions |
| [11](docs/specs/11-transactions.md) | MVCC, WAL, checkpointing, the single-writer model, DDL |
| [12](docs/specs/12-duckdb-compat.md) | Six compatibility surfaces and the four levels |
| [13](docs/specs/13-ecosystem.md) | Parquet, Arrow, Iceberg, extensions, language clients |
| [14](docs/specs/14-brewdb-compat.md) | The differential harness and how a compatibility claim is earned |
| [15](docs/specs/15-brewdb-bench.md) | What we measure, against whom, and the rules for reporting it |
| [16](docs/specs/16-testing.md) | Unit, property, fuzz, crash consistency, equivalence |
| [17](docs/specs/17-milestones.md) | M0 to M11, exit criteria, and the three places it is sane to stop |
| [18](docs/specs/18-package-layout.md) | The crate tree, dependency rules, stability tiers |
| [19](docs/specs/19-open-questions.md) | The ranked list that has to be answered, and by when |
| [20](docs/specs/20-the-grammar.md) | Vendored grammar, generated parser and regeneration checks |

Read 02 first, then 03, then 01. Document 02 decides whether the project is honest, document 03 is the measurement it rests on, and document 01 is the literature that says the measurement is reachable.

## Contributing

Read [CONTRIBUTING.md](CONTRIBUTING.md). The short version is that a change to behavior comes with a test that would fail without it, a new encoded fast path comes with the equivalence test that runs it against the decoded path, and a performance claim comes with the command that reproduces it.

## Not in scope

Distributed execution, permanently. A cluster is the wrong answer to a 2026 machine with 448 cores. Not a transactional database, though it has MVCC and ACID because compatibility requires them. Not a lakehouse catalog and not a streaming system. Not a general dataframe library before 1.0. No GPU in the core, because a GPU-first engine gives up the runs-on-a-laptop property that is most of the reason anybody uses an embedded database. Each of those is argued where it belongs in the specification rather than quietly unmentioned.

## License

Apache-2.0. See [LICENSE-APACHE](LICENSE-APACHE).

Not affiliated with, endorsed by or derived from DuckDB Labs. The compatibility surface is reimplemented against the published format and the generated C header.
