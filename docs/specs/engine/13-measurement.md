# Measurement and verification

## 13.1 Query metrics

`brew_common::metrics::Document` is the versioned query report. Schema 1 records SQL identity, engine and machine metadata, settings, outcome, phase timing, resource totals, estimates, strategy choices, pipelines and operators. Operators and pipelines are flat records with ids and dependencies. Warnings are derived from the recorded data. [Document schema](../../../crates/brew-common/src/metrics/document.rs), [report assembly](../../../crates/brew-common/src/metrics/report.rs), [warnings](../../../crates/brew-common/src/metrics/warn.rs)

Engine reports may include the numeric `query.query_id`, a process-local identity for one statement execution. It is separate from the SQL `query.hash` and the optional benchmark label (`Query::benchmark_id` in Rust, the existing `query.id` key in schema 1 JSON). Ordinary SQL, Prepared execution and named EXECUTE create a fresh identity; nested parameter/internal work and transaction retries retain it, so their diagnostic records can be related even when their SQL text differs. The scope, backend execution view, report and existing statement ring all call this identity `query_id`; the ring retains it internally, including unplanned point paths; its SQL table columns remain unchanged. Lower-level reports without an engine scope omit the optional field. [Scope and report construction](../../../crates/brew-engine/src/query.rs), [document fields](../../../crates/brew-common/src/metrics/document.rs), [statement ring](../../../crates/brew-common/src/metrics/statements.rs)

`Watched` wraps sources, streams and sinks. It records row counts, elapsed spans, optional CPU charges and slow-path counter deltas. `Driver` records the work of driving a pipeline and its parallel execution. Counter coverage depends on the producer, so a zero byte or CPU field needs its instrumentation context. [Operator wrapper](../../../crates/brew-pipeline/src/watch.rs), [counters](../../../crates/brew-common/src/metrics/counters.rs), [driver accounting](../../../crates/brew-common/src/metrics/driver.rs)

## 13.2 Shell and SQL interfaces

Run the shell from the repository root to record JSONL alongside results.

```sh
mkdir -p target/engine-observation
cargo run --release -p brew-cli --bin brew -- \
  -batch --metrics target/engine-observation/query.jsonl :memory: \
  "EXPLAIN ANALYZE SELECT sum(i) FROM range(100000) AS t(i)"
```

The shell appends one metrics document per measured execution. `EXPLAIN` prints the plan and `EXPLAIN ANALYZE` executes it with runtime information. `QueryResult::metrics()` exposes the execution document through the Rust API. `brew_statement_metrics()` and `brew_write_metrics()` expose the statement ring and bulk-write measurements through SQL. [Shell metrics](../../../crates/brew-cli/src/shell.rs), [result metrics](../../../crates/brew-engine/src/result.rs), [SQL metrics tables](../../../crates/brew-system-tables/src/metrics.rs)

## 13.3 End-to-end timing

Querybrew is the sibling Python repository used by `cargo xtask bench clickbench` and `cargo xtask bench tpch`. The wrapper builds the release shell and resolves its configured binary into a fresh run directory under `target/querybrew`. The defaults select all 43 ClickBench queries and all 22 TPC-H SF10 queries. [Runner wrapper](../../../xtask/src/benchmark.rs), [current runner contract](../bench/15-brewdb-bench.md#current-runner)

The adapters report client elapsed time and any supported engine timers. Querybrew does not automatically consume the per-operator metrics document, enforce historical cross-checks or generate the proposed attribution ledger. Preserve `--metrics` captures separately when investigating operators. [Integration limits](../bench/15-brewdb-bench.md#current-runner)

## 13.4 Resources

Operator reservation totals measure accounted retained state. Process RSS also includes native caches, mappings, allocation overhead and retained pages. Peak reservation and peak resident memory must be reported independently. Driver wall time, summed operator wall time, worker CPU and process CPU also have different scopes. [Reservation accounting](../../../crates/brew-common/src/memory.rs), [resource fields](../../../crates/brew-common/src/metrics/document.rs), [parallel timing](../../../crates/brew-pipeline/src/parallel.rs)

## 13.5 Bytes

Capture requested reads, bytes decoded and spill writes where the relevant path supplies those counters. OS page-cache reads and mapped faults can require external observation. A zero operator byte field is insufficient evidence that no memory or file data was accessed. Batched I/O cost also depends on whether a measurement counts queue submission or completion. [I/O counters](../../../crates/brew-io/src/pool.rs), [Parquet reads](../../../crates/brew-formats/src/parquet/reader.rs), [scan](05-scan.md#53-batched-io)

## 13.6 Local checks

Operator and representation tests are colocated with their implementations. The workspace provides checks for dependency ranks, row loops, flattening, row ids, seam boundaries, formatting and prose.

```sh
cargo xtask style
cargo xtask layers
cargo xtask rowloop
cargo xtask flatten
cargo xtask rids
cargo xtask seams
cargo fmt --all --check
```

Target tests at the changed crates and affected normal entry points. The exact full regression environment, MSRV and corpus requirements for PR delivery are maintained in [AGENTS.md](../../../AGENTS.md). [xtask commands](../../../xtask/src/main.rs)

## 13.7 Performance investigations

Use querybrew's `benchmark.py` for the workload and `perf.py doctor`, `perf.py record` and `perf.py report` to establish available events and inspect supported query profiles. Retain resolved settings, actual SQL variants, binary hashes, revisions and per-query samples under `target/querybrew`. Profiling repeats warm queries and can change the execution conditions from the original symptom. [Investigation requirements](../../../AGENTS.md), [benchmark integration](../bench/15-brewdb-bench.md)

A report includes the whole affected suite, per-query medians and IQRs, failures, slower queries and measured limitations. Existing dated evidence remains under [perf](../perf/README.md). Targets in an old milestone or a paper do not establish a current result.

## 13.8 PR regression

For a requested PR, run `cargo xtask ci --full` with the workflow environment and the sibling compatibility harness. The gate must reach corpus and MSRV. Run both required querybrew benchmark suites on the merge base and final candidate sequentially under the same data and settings. Follow the actual hosting provider's CI for the pushed candidate. The configured remote determines the service. [PR delivery rules](../../../AGENTS.md), [CI environment](../../../.github/workflows/ci.yml)

`cargo xtask bench` without a suite runs the front-end microbenchmark. Its use as a smoke check verifies that the apparatus executes, while end-to-end performance comes from the explicit suite commands. [Command dispatch](../../../xtask/src/main.rs)

## 13.9 Compatibility

`brewdb-testing` is a sibling checkout and supplies differential compatibility tests against the pinned official DuckDB. The full local gate must link this checkout's `brew` and run this checkout's shell through `BREW_COMPAT_BREW`. Engine settings and disabled rewrites used by a test are part of the input. [Harness integration](../testing/14-brewdb-compat.md), [gate requirements](../../../AGENTS.md)

Encoded/general, serial/parallel and compiler-tier comparisons also have in-repository tests. A run validates the combinations it actually executes. Results from other revisions or skipped configurations retain their recorded status. [Pipeline tests](../../../crates/brew-pipeline/tests/pipeline.rs), [compiler tests](../../../crates/brew-exec-compiled/tests/driver.rs), [summary tests](../../../crates/brew/tests/summary.rs)
