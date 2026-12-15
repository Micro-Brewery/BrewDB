# 206. Appender input and terminal Insert

## The problem

The first version of the shared write path charged the memory budget for each value, measured it again at end_row and moved each value from a row buffer to its column. The input phase of an integer load slowed down. To distinguish this work from storage, the drivers stop the first timer after the last end_row and the second after close. The C timer also includes handle destruction. Both phases include ordinary client call overhead.

## The change

[Appender](../../crates/brew-engine/src/appender.rs) writes each value directly into its column. It reserves fixed storage as each column grows and separately accounts for strings and nested allocations. A completed prefix in each column lets a flush keep the unfinished row. Directly bound rows and eligible typed slices can borrow the input through the common [write operation](../../crates/brew-physical-planner/src/operators/insert/write.rs). Prepared rows without bound expressions avoid constructing a session snapshot for the write.

## Results

The release builds use Rust 1.98.0 on the same Linux x86-64 host. The main merge base is `7266baf87a6da495a4307bc03e04fd33cc8944a8`. The baseline build uses `7e59a9fdcfdc657e05543d2fb1a971b2b302da44`, which has the identical Git tree `043a94d1442eff9db1297d4d0f659fb4fb0b40d1`. The intermediate version is `232c98d9c3d13a9d86bd9708e1feeabee7e657d4`. The final code is `1ce72be87cbbfc6dd903f17d586103ae585daca1`. All three builds used clean tracked sources.

The repeat experiment ran three sequential rounds in baseline, intermediate and candidate order. Each process warmed up twice and measured seven repetitions. Each row below shows the median and IQR in milliseconds over 21 samples for 65,536 pairs of integers. Each driver checks the row count and the sum outside the timer.

| Interface and phase | Baseline | Intermediate | Candidate | Change from baseline |
| --- | ---: | ---: | ---: | ---: |
| C input | 4.296 (1.311) | 9.389 (0.276) | 4.969 (0.097) | +15.7% |
| C finish | 5.931 (0.056) | 5.946 (0.090) | 5.939 (0.045) | +0.1% |
| C total | 10.241 (1.367) | 15.351 (0.325) | 10.922 (0.111) | +6.6% |
| Rust input | 4.606 (0.891) | 9.599 (0.960) | 5.984 (0.595) | +29.9% |
| Rust finish | 6.000 (0.188) | 6.031 (0.092) | 6.012 (0.069) | +0.2% |
| Rust total | 10.424 (0.721) | 15.759 (0.910) | 11.794 (0.544) | +13.1% |

The input change recovered most of the time lost in the intermediate build. Against the merge base, total median time still increased by 13.1% in Rust and 6.6% in C in the repeat experiment. The median finish phase changed by less than 0.02 ms for either interface. These timings isolate the extra work to input construction. They cannot distinguish the cost of each budget check from the other input changes.

The separate end-to-end comparison used two warmups and seven repetitions per build. The SQL and embedding drivers use four threads. The protocol driver uses the server defaults on a local Unix socket. Each run starts with a fresh target or restores the same prefix for updates and self-inserts. The PostgreSQL transaction timer includes commit.

| Workload | Rows | Baseline ms (IQR) | Candidate ms (IQR) | Change |
| --- | ---: | ---: | ---: | ---: |
| Rust Appender | 65,536 | 10.916 (1.075) | 11.464 (0.889) | +5.02% |
| C Appender | 65,536 | 10.012 (0.206) | 10.927 (0.083) | +9.14% |
| Database::append | 65,536 | 6.862 (0.244) | 6.149 (0.550) | -10.40% |
| Prepared single rows | 4,096 | 4.177 (0.040) | 4.340 (0.036) | +3.89% |
| VALUES | 1,024 | 6.811 (0.370) | 6.757 (0.433) | -0.79% |
| INSERT SELECT | 65,536 | 6.572 (0.026) | 6.586 (0.030) | +0.22% |
| Self-insert | 32,768 | 2.687 (0.090) | 2.386 (0.126) | -11.20% |
| CHECK | 65,536 | 14.593 (0.090) | 14.468 (0.131) | -0.86% |
| Foreign key | 65,536 | 36.364 (0.827) | 34.159 (0.280) | -6.06% |
| Primary key | 65,536 | 7.016 (0.146) | 7.054 (0.157) | +0.54% |
| ON CONFLICT DO NOTHING | 32,768 | 52.703 (1.915) | 49.823 (0.715) | -5.47% |
| RETURNING | 65,536 | 12.850 (0.100) | 12.913 (0.111) | +0.49% |
| Connection::load | 65,536 | 7.363 (0.108) | 7.562 (0.421) | +2.70% |
| PG COPY | 65,536 | 18.928 (1.809) | 17.674 (0.186) | -6.63% |
| PG COPY in BEGIN | 65,536 | 18.336 (2.459) | 17.620 (0.482) | -3.90% |
| CSV COPY | 65,536 | 74.227 (1.584) | 73.925 (0.514) | -0.41% |
| Rust Appender in BEGIN | 65,536 | 10.200 (0.152) | 11.286 (0.127) | +10.65% |
| File transaction after checkpoint | 65,535 | 34.583 (2.047) | 33.650 (0.478) | -2.70% |
| Empty file load | 65,536 | 12.779 (0.638) | 12.329 (0.932) | -3.52% |

The in-memory integer INSERT SELECT at 4,096, 65,536 and 524,288 rows with a 256 MB limit charged 33,120, 527,104, 4,216,832 bytes at peak respectively and returned the reservations after the write. The initial unkeyed file load retained no input through this reservation counter. That counter excludes private file writer allocations. The process RSS measurements cover the driver as a whole. The run did not isolate WAL bytes, lock waits or copy volume.

## Query regression

Querybrew `067d5d0d118c55ad1df0fd26a8cac583e390f1e5` used 40 workers, three warmups and ten timed repetitions. The default six-system runs stopped before BrewDB when PivotLake required 128,000 MiB with 116,390 to 116,828 MiB available. Both revisions ran separately with only BrewDB selected under the original settings and with graph_sections enabled and disabled. The table sums per-query median engine times in milliseconds. It lists all increases of at least 5% by query filename. The CSV includes every change and both IQRs.

| Suite and setting | Baseline | Candidate | Change | Slower queries |
| --- | ---: | ---: | ---: | --- |
| tpch-sf10-on | 634.72 | 629.32 | -0.9% | None |
| tpch-sf10-off | 591.82 | 575.49 | -2.8% | None |
| tpch-sf10-default | 604.83 | 623.55 | +3.1% | 3.sql (+7.4%), 5.sql (+8.3%), 8.sql (+5.1%), 14.sql (+5.7%) |
| clickbench-local-on | 2830.59 | 2793.42 | -1.3% | 4.sql (+5.7%), 7.sql (+13.1%) |
| clickbench-local-off | 2821.47 | 2809.86 | -0.4% | 0.sql (+8.3%), 7.sql (+9.6%), 15.sql (+27.6%), 23.sql (+6.0%), 33.sql (+14.9%), 39.sql (+6.0%) |
| clickbench-local-default | 2783.51 | 2785.06 | +0.1% | 33.sql (+40.0%), 34.sql (+5.4%), 38.sql (+8.1%), 42.sql (+6.6%) |

The default runs reported graph_sections enabled. Repeating the same setting explicitly gave a different direction on TPC-H. ClickBench 33 rose from 0.556 to 0.779 ms under the default and fell from 0.952 to 0.807 ms with the explicit setting. The two measurements do not establish a consistent query slowdown.

The host reports `perf_event_paranoid=4`. Querybrew's `perf.py doctor` found no usable CPU sampler. The attempt to record ClickBench 20 with graph_sections enabled failed at that check. Its offline report contains diagnostics only. A successful recording would have repeated a warm query separately from the benchmark. No hardware samples support a claim about the cause of individual query changes.

## Reproduction and evidence

The release shell SHA-256 values are `a8f3f45363ba2d4188f26da770652a45af3dac78c41bbd183cbed17e8bbfbf4b` for the baseline and `ae85f83dc606512851681403efad509075b308e08e924c5084aa65b5d0b74244` for the candidate. Use `cargo build --locked --release -p brew-cli` for the shell and `cargo build --release -p brew-ffi -p brew-cli -p brew --locked` for the embedding libraries. Run `cargo xtask bench clickbench` and `cargo xtask bench tpch`. The isolated runs use `cargo xtask bench --config <config> default` with the BrewDB system from each suite.

Local artifacts live under `target/querybrew/`. The drivers are `appender.c`, `writes.rs`, `extended.rs` and `copy.rs`. The `insert-base/` and `insert-candidate/` directories hold hashes, raw samples, process timings, resolved configurations and links to querybrew runs. See `write-summary.json`, `insert-repeat/summary.json` and `insert-candidate/per-query.csv`. The six-system failures are in `insert-default/`. The verification scripts and logs are in `target/insert-refactor/`.

The exact commands are in `target/insert-refactor/measure3.sh`, `default3.sh`, `repeat3.sh` and `sample3.sh`. See `target/querybrew/perf-doctor.json` and `target/querybrew/insert-perf/` for the counter diagnostics. The complete local regression at the measured code revision passed 8,024 workspace tests, 7 compatibility tests and 8 SQL logic tests. Three pre-existing manual measurements stayed ignored. Rust 1.88.0 and documentation checks passed. See `target/insert-refactor/gate3-summary.json` and `compat_evidence.log`.
