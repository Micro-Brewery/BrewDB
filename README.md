# brewdb

An embedded analytical database written in Rust, built around compressed columnar storage and execution on encoded data, with DuckDB SQL compatibility as a goal.

## Key Features

- **Compressed execution.** Filter and aggregate encoded columns without decoding them wherever the encoding permits.
- **Native columnar storage.** Global dictionaries, compressed columns, and exact statistics reduce storage and query work.
- **Stored join relationships.** Forward links and reverse adjacency let joins and existence checks access related rows directly.
- **Vectorized and compiled execution.** A parallel vectorized engine plus an opt-in query compiler with vectorized fallback.
- **Embedded and transactional.** A Rust library and the `brew` SQL shell, with MVCC, a write-ahead log, and checkpointing.

## Benchmarks

**5.32× faster on ClickBench and 3.06× faster on TPC-H SF10** than DuckDB 2.0.0, with smaller native database files in both suites.

![Total hot query time in seconds, lower is better: ClickBench, BrewDB 2.934 vs DuckDB 15.621; TPC-H SF10, BrewDB 0.762 vs DuckDB 2.328.](docs/assets/benchmark.svg)

| Workload | BrewDB | DuckDB 2.0.0 | Speedup | Faster queries | Database size, BrewDB / DuckDB |
| --- | ---: | ---: | ---: | ---: | ---: |
| ClickBench, 100M rows | 2.934 s | 15.621 s | **5.32×** | 40 / 43 | 16.32 / 24.10 GiB |
| TPC-H SF10 | 0.762 s | 2.328 s | **3.06×** | 22 / 22 | 4.40 / 11.06 GiB |

Totals sum per-query hot medians from the 2026-11-16 comparison. See the [full report](docs/specs/perf/187-brewdb-vs-duckdb-clickbench-tpch-sf10.md) for per-query results, methodology, and comparison limitations, including ClickBench Q28's differing SQL semantics.

## Inspiration

[Bespoke OLAP](https://arxiv.org/abs/2603.02001) showed how jointly specializing storage layouts and query execution can remove substantial analytical overhead. It inspired brewdb's focus on data representation: compact encodings, stored join relationships, and operators that work directly on encoded data to read fewer bytes and do less work. brewdb aims to bring these benefits to an embedded database with a broad SQL surface.

[Build and contribute](CONTRIBUTING.md) · [Architecture and compatibility status](docs/specs/00-README.md#current-project) · [Benchmark runner](docs/specs/15-brewdb-bench.md#current-runner) · [Apache-2.0](LICENSE-APACHE)
