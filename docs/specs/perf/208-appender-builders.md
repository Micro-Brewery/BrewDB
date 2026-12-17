# 208. Building Appender columns in place

## The problem

[The Insert comparison](206-appender-input.md) found a regression in both embedding APIs. [The isolated cast experiment](207-appender-value-moves.md) traced part of the time to moving an already suitable Value through a fallible function. The previous column buffers still held one Value per cell. Each seal walked them again to build vectors. The question was how much of that work the existing Builder could absorb.

## The change

[Appender](../../../crates/brew-engine/src/appender.rs) borrows each matching value and uses the shared conversion function only for a mismatch. [Builder](../../../crates/brew-vector/src/vector.rs) writes flat values to native buffers as they arrive. Up to 12 bytes of text fit in a view. Larger values use the column arena. New capacity, null words and nested payloads are charged to the connection. A full flat prefix shares its pages with the chunk until the reservation succeeds and the builder drops. Nested columns still materialize from values. A mid-row flush can copy a partial column's completed prefix and carry the final value into a fresh builder.

Rust and C use the same cursor, end_row, flush and [physical Insert](../operators/35-insert.md). The C ABI still constructs a scalar Value. The change removes the per-cell staging array for flat types. It keeps immediate cast errors, the ability to retry the same column, and the original transaction boundary.

## Measured effect

Times are medians in milliseconds with IQR in parentheses. Each sample appends 65,536 rows into a fresh in-memory table. The timer includes opening the handle, entering the rows and closing. The drivers check row counts and aggregates of both columns outside the timer. Column one is a growing INTEGER. Column two uses the next integer, a repeated string, a BIGINT that fits INTEGER, or the three bytes `123` parsed as INTEGER.

| Workload | Base | Before | Cast only | Builder | vs before | vs base |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Rust append_row, two integers | 10.286 (0.215) | 11.598 (0.312) | 10.115 (0.156) | 9.574 (0.171) | -17.5% | -6.9% |
| C, two integers | 10.129 (0.174) | 11.080 (0.224) | 9.793 (0.152) | 9.224 (0.187) | -16.7% | -8.9% |
| Rust, 8-byte text | 11.707 (0.361) | 13.024 (0.237) | 11.682 (0.283) | 8.615 (0.201) | -33.9% | -26.4% |
| C, 64-byte text | 13.085 (0.334) | 14.315 (0.355) | 13.056 (0.356) | 10.242 (0.277) | -28.4% | -21.7% |
| C, BIGINT to INTEGER | 12.468 (0.294) | 12.887 (0.202) | 12.070 (0.172) | 11.622 (0.179) | -9.8% | -6.8% |
| C, text to INTEGER | 24.006 (0.606) | 23.953 (0.547) | 23.650 (0.338) | 24.095 (0.424) | +0.6% | +0.4% |
| Rust, individual calls | 9.738 (0.153) | 10.599 (0.215) | 9.229 (0.152) | 8.710 (0.142) | -17.8% | -10.6% |
| C, individual calls | 10.087 (0.252) | 11.082 (0.203) | 9.806 (0.208) | 9.258 (0.163) | -16.5% | -8.2% |

The two integer APIs beat the original base and improved a further 5 to 6 percent over the isolated cast change. Text to INTEGER was slightly slower. Before and Builder were 23.878 and 23.927 ms in the first run, then 24.077 and 24.188 ms. The pooled difference is smaller than either IQR. These measurements do not establish a speedup for parsing.

## Where the time went

The individual-call runs time the eight end_row calls that each seal 8,192 rows. Rows includes every other end_row. Finish includes delivery and close. Each phase has its own median.

| Workload | Base | Before | Cast only | Builder | vs before | vs base |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Rust rows | 2.533 (0.087) | 3.291 (0.164) | 1.910 (0.109) | 2.711 (0.092) | -17.6% | +7.0% |
| Rust seal | 1.22233 (0.04839) | 1.27491 (0.03245) | 1.26726 (0.04279) | 0.00549 (0.00028) | -99.6% | -99.6% |
| Rust finish | 5.978 (0.077) | 6.019 (0.085) | 6.053 (0.066) | 6.009 (0.087) | -0.2% | +0.5% |
| C rows | 2.926 (0.135) | 3.907 (0.125) | 2.584 (0.158) | 3.290 (0.073) | -15.8% | +12.4% |
| C seal | 1.22737 (0.03553) | 1.22001 (0.04055) | 1.24249 (0.03741) | 0.00596 (0.00027) | -99.5% | -99.5% |
| C finish | 5.935 (0.074) | 5.962 (0.069) | 5.948 (0.093) | 5.982 (0.083) | +0.3% | +0.8% |

Building the native buffers during append costs more in the row loop than the cast-only prototype. It removes almost the entire seal pass. Closing the two-integer batch still takes about six milliseconds. These figures cover complete columns. They do not measure repeated mid-row flushes, nested input, disk writes or SQL workloads.

The host had perf_event_paranoid set to 4. Querybrew perf.py doctor exited 1, its record collector found no usable CPU sampler for either driver, and the report contains diagnostics only. Callgrind 3.22 measured the C integer loop separately, from after creation to before close. Simulated instruction counts fell from 42,122,137 to 38,177,058. The inclusive end_row count fell from 15,874,993 to 1,135,375. Vector::from_values accounted for 9,833,128 instructions before and disappeared from this loop. Builder::push_reserved accounted for 16,396,316 instructions after the change. These counts describe work distribution. Hardware cycles and cache misses remain unmeasured.

## Reproduction

* Base is `7266baf87a6da495a4307bc03e04fd33cc8944a8`, built from the identical tree at `7e59a9fdcfdc657e05543d2fb1a971b2b302da44`.
* Before is `1ce72be87cbbfc6dd903f17d586103ae585daca1` under the runner name `candidate`. The docs-only successor `a243b08529dc284482d9f1a781a5beb0ab153992` supplied the source for the cast-only experiment named `local`.
* Builder is `31eb54bab38340cbb44f8c229f7ab417e6a71e5a`. The build used the working changes on a243b08. The saved production diff matches the commit. Its SHA-256 is `4ec1931c627a9f6b59b2744ff3597394e607c74cf422ea82f95469ded81cfba4`. Other edits were tests and documentation.
* Rust 1.98.0 built release artifacts with thin LTO, one codegen unit, x86-64-v3 and the workspace branch alignment flags. The Builder Rust driver SHA-256 is `280c180f0b8119e8c6d140d148dc7bc6d09a425370742a4b6d330de672f67db2`. The shared library SHA-256 is `76a558f5efd6e18926b1e4f089073e0450a499909fa25a98a07cd41da9fe0994`.

Run `CARGO_INCREMENTAL=0 cargo build -p brew-ffi -p brew-cli -p brew --release --locked -j12`. The local scripts use querybrew `067d5d0d118c55ad1df0fd26a8cac583e390f1e5` and call benchmark.py through an embedding API adapter. Run from the querybrew checkout with D set to the absolute artifact directory and fresh output names.

```sh
taskset -c 10-13 .venv/bin/python "$D/runner.py" verify base candidate local builder
taskset -c 10-13 .venv/bin/python "$D/runner.py" repeat local builder base candidate
taskset -c 10-13 .venv/bin/python "$D/mixed.py" mixed1 base candidate local builder
taskset -c 10-13 .venv/bin/python "$D/mixed.py" mixed2 local builder base candidate
```

Each run uses four rounds on the same machine, four threads, three warmups and ten timed repetitions per round. Versions run sequentially, in reverse order in the middle two rounds. The two orders yield 80 samples per cell. All 2,560 measured samples matched the querybrew CSVs after rounding.

The local artifact directory is `target/querybrew/appender-builder/`. See `build.sh`, `hashes.txt`, `builder/change.diff`, `measure.sh`, `mixed.sh`, `summary.json`, `mixed-summary.json` and each run's settings.json and samples.csv. The cast-only patch is in `target/querybrew/appender-analysis/local/change.diff`. The profiling evidence is in `doctor.json`, `record.log`, `profiles/report/`, and the .cg, .inclusive and .exclusive files. The targeted test commands and results are in the tests, extra and final-tests scripts and logs.
