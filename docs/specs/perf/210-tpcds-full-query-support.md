# 210. Full TPC-DS answers and SF10 performance

The measurements below refer to the original implementation revisions listed in this report. Each PR in the split series records its own merge-base and candidate measurements in its review description.

## The problem

BrewDB at `9fe2174` could execute 92 of querybrew's 103 TPC-DS SQL files in release mode. Eleven used unsupported grouping sets. In a separate debug run, 20 more failed the optimizer's idempotence assertion. The workload includes all 99 templates and both variants of Q14, Q23, Q24 and Q39.

## The change

Commit `edf0c6a` fixes predicate deduplication, residual filter placement after join reordering, reachable-parent counting in semi-join rewrites and cleanup after aggregation rewrites. A second application of the existing pass sequence now leaves the plans stable. The debug assertion stays enabled. At this intermediate commit all 92 queries without grouping sets passed both EXPLAIN and empty-table execution.

Commit `f85c3bc` adds an independent logical and physical GroupingSets operator. The vectorized executor reads the input once, evaluates shared expressions once per batch and updates one aggregation state per grouping-set instance. An internal mask distinguishes a subtotal NULL from a NULL in a grouping key. Empty and repeated grouping sets preserve their SQL semantics. Complex ORDER BY aliases are evaluated once and stay available to the ordering expression. Commit `6eeecdb` adds the full-answer validation tool and recovery tests. [Grouping semantics, execution contract and reproduction commands](../engine/14-grouping-sets.md)

## Correctness

All 103 SF1 answers and all 103 SF10 answers matched DuckDB v2.0.0 (`d54cbbe3df`). For correctness, both systems executed the same SQL text. The comparator checked column names and types, every result row and duplicate multiplicity. It compared integers, decimals, dates, strings and NULLs exactly. Floating-point comparisons used an absolute tolerance of 1e-7 and a relative tolerance of 1e-9. Ordered answers permitted permutations within proven equal sort keys. All LIMIT boundaries were resolved. At SF10, 100 reference answers were nonempty, including all eleven queries newly supported by this change.

| Data | Vectorized, 40 workers | Vectorized, 1 worker | Compiled requested, 40 workers | Graph sections off, 40 workers |
| --- | ---: | ---: | ---: | ---: |
| SF1 | 103/103 | 103/103 | 103/103 | 103/103 |
| SF10 | 103/103 | 103/103 after Q72 retry | 103/103 | n/a |

SF10 single-worker Q72 hit the original 180 s correctness timeout. An independent retry with a 600 s limit completed in 179.27 s and returned the reference answer. The 40-worker performance run kept its 180 s timeout.

Debug and release EXPLAIN passed for all 103. With compiled execution requested, runtime metrics recorded 9 compiled and 94 vectorized executions at SF1, and 10 compiled and 93 vectorized at SF10. Q3 entered the compiled backend at SF10 only. An independent release CODEGEN probe agreed with every SF10 runtime classification. The first refusal for the eleven grouping queries named GroupingSets in six plans, Window in four and MaterializedCte in Q14a. Per-query answers, plans and execution backends (local artifact at `target/querybrew/tpcds-implementation-2026-12-10/query-matrix.csv`)

## Resources and diagnostic evidence

Q67's GroupingSets operator read 5,379,867 SF10 rows and produced 5,887,835 groups. From detail through grand total, both systems independently counted 4,838,752, 640,374, 254,617, 101,948, 50,974, 1,003, 155, 11 and 1 groups. BrewDB's peak reservation for the whole query was 3,608,617,979 bytes. The full-answer run recorded 7.63 s in GroupingSets and 56.20 s in Window. Operator timers can include concurrent worker time. Q67 cardinalities (local artifact at `target/querybrew/tpcds-implementation-2026-12-10/candidate-f85c3bc/resources/q67-prefix-counts.json`)

The largest gap to DuckDB was Q5, at 41.43 s versus 100.68 ms. In a separately instrumented run the grouping operator consumed 1,192 rows, produced 1,196 and took 0.61 ms. Upstream SetOp stages accounted for 86% of summed operator wall time in Q5 and 68% in Q14a. These figures refer to counters from full-answer runs. Operator evidence (local artifact at `target/querybrew/tpcds-implementation-2026-12-10/candidate-f85c3bc/resources/sf10-slow-grouping-operators.json`)

A separate 600,000-row CUBE produced the same 850,038 groups and aggregate checksums at 1 GB, 96 MB and 64 MB. At 64,000,000 bytes of budget the whole-query reservation peaked at 53,819,488 bytes. File tracing recorded creation and successful unlinking of 15 aggregate spill files. The generic spill writer leaves the byte counter at zero, so spill volume remains unmeasured. Hardware profiles were unavailable on this host. Querybrew's perf doctor found no usable events with `perf_event_paranoid=4`. Spill and cleanup evidence (local artifact at `target/querybrew/tpcds-implementation-2026-12-10/candidate-f85c3bc/resources/spill-proof.json`) · Profiler diagnostics (local artifact at `target/querybrew/tpcds-implementation-2026-12-10/perf-doctor.json`)

## Measurement

All three suites ran sequentially on `polars02` with Intel Xeon Platinum 8168 CPUs, Linux 6.8.0-147-generic and CPU affinity 0-39. Querybrew revision was `067d5d0d118c55ad1df0fd26a8cac583e390f1e5`. Both BrewDB builds used Rust 1.98.0 in release mode with the workspace x86-64-v3 and 32-byte branch-alignment flags.

| Build | Source revision | Release binary SHA-256 |
| --- | --- | --- |
| Merge base | `9fe217439f9a0d89d4347aeca295aebeaee9b0e6` | `1ab4ddb6fa0c46976c43fe867cce3cd2075e8412fa225b4545772d1982cf01c1` |
| Candidate | `6eeecdbfdea0eec32028c70566fe7e738eb82898` | `a34287844919e540543b9ca752d3d62c4bb47dc14f2b1899f26e248492bdbc75` |

The release binary tested for full-answer correctness was byte-identical to the final timed candidate. The two builds used the same private database copy per suite. Its SHA-256 matched before and after sampling in all three cases. Both timed builds used the default vectorized engine. Each query had three warmups and ten measured runs with 40 workers and a 180 s per-query timeout. The adapter's 80% host-memory setting resolved to 162,027,064,520 bytes and set a shell limit of 154,521 MiB after whole-MiB truncation. Build, configuration and database identities (local artifact at `target/querybrew/tpcds-implementation-2026-12-10/paired-performance/manifest.json`)

From the repository root, the paired runs used the following commands. Each configuration keeps the original suite and data settings and names the two distinct release binaries.

```sh
runs="$PWD/target/querybrew/tpcds-implementation-2026-12-10/paired-performance"
cargo xtask bench --config "$runs/tpcds-paired.json" default
cargo xtask bench --config "$runs/clickbench-paired.json" default
cargo xtask bench --config "$runs/tpch-paired.json" default
```

The independent reference run used the pinned DuckDB Docker image, the same effective memory limit and the same sampling settings. Querybrew loaded a separate foreign-key database from the 24 SF10 Parquet files. All table counts matched across Parquet, BrewDB and both DuckDB databases. The historical generator invocation for this existing SF10 fixture is unknown. The independent SF1 fixture used dsdgen 2.11.0. SF10 source hashes and counts (local artifact at `target/querybrew/tpcds-implementation-2026-12-10/data/manifest-sf10.json`) · Reference command and image identity (local artifact at `target/querybrew/tpcds-implementation-2026-12-10/reference-performance/manifest.json`)

Querybrew selected byte-identical performance SQL for 101 queries. Its DuckDB variants of Q58 and Q72 qualify the same projected ORDER BY column with a table name. Full answers for these two variants matched the original reference. BrewDB timing uses the shell statement timer in `total`. DuckDB uses the CLI timer in `client_total`, with exchange wall time as the adapter fallback. Both adapters discarded result output for timing. The p25 and p75 values use linear interpolation at (n−1)p. Reported RSS is the largest per-process kernel VmHWM observed by a 100 ms sampler over a suite, including warmups. The TPC-DS candidate ran eleven more queries successfully than the baseline. SQL variants and hashes (local artifact at `target/querybrew/tpcds-implementation-2026-12-10/reference-performance/sql-identities/identities.json`)

## Local regression checks

Rust 1.88.0 passed the all-features workspace check. The independent compatibility corpus passed all seven tests with this checkout's library and built shell. The existing shell gap covers 38 named-connection records in conflicts.test, which the library corpus executes. Ordinary workspace tests recorded 7,913 passes, zero failures and three ignored manual measurements. Documentation tests recorded five passes before the existing Prepared example failed because it omits default store registration.

The full local CI command stopped at six row-loop violations already present at the merge base. Independent formatting, strict Clippy and documentation checks also encountered pre-existing failures. The validation inputs include the test-only Accumulator import fix subsequently committed in `6eeecdb`. Regression counts (local artifact at `target/querybrew/tpcds-implementation-2026-12-10/candidate-f85c3bc/regression/test-summary.json`) · Baseline comparisons for failed gates (local artifact at `target/querybrew/tpcds-implementation-2026-12-10/candidate-f85c3bc/regression/preexisting-blockers.json`)

## Results

| Suite | Baseline success | Candidate success | Candidate/baseline geometric mean | Peak resident GiB, baseline / candidate |
| --- | ---: | ---: | ---: | ---: |
| TPC-DS SF10 | 92/103 | 103/103 | 1.019× | 10.60 / 16.95 |
| ClickBench | 43/43 | 43/43 | 1.029× | 15.89 / 16.03 |
| TPC-H SF10 | 22/22 | 22/22 | 1.006× | 6.61 / 6.62 |

DuckDB completed 103/103 queries. The geometric mean of candidate/DuckDB median latency across queries that succeeded on both systems was 1.920×.

Among the 92 TPC-DS pairs that succeeded on both builds, the candidate had lower median latency on 23 and higher latency on 69. The sum of those query medians went from 180.94 s to 187.40 s (+3.57%). Across all 103 queries the candidate sum was 297.06 s and DuckDB's was 13.07 s. BrewDB had the lower median on 49 of the 103. These sums describe one median execution of each query. All paired samples, distributions and raw CSV locations (local artifact at `target/querybrew/tpcds-implementation-2026-12-10/paired-performance/summary.json`)

### Newly executable queries

| TPC-DS query | Candidate ms [p25, p75] | DuckDB ms [p25, p75] | SF10 reference rows |
| --- | ---: | ---: | ---: |
| Q5 | 41,431.09 [41,370.55, 41,568.91] | 100.68 [98.37, 101.82] | 100 |
| Q14a | 30,210.31 [30,154.04, 30,282.04] | 327.20 [317.68, 329.85] | 100 |
| Q18 | 264.06 [263.09, 266.48] | 145.09 [142.42, 147.21] | 100 |
| Q22 | 1,190.92 [1,178.95, 1,203.52] | 394.36 [390.25, 402.78] | 100 |
| Q27 | 76.30 [75.61, 77.93] | 74.64 [72.67, 77.05] | 100 |
| Q36 | 57.41 [56.38, 58.76] | 518.42 [502.19, 545.27] | 100 |
| Q67 | 35,877.99 [35,726.14, 35,961.36] | 1,073.95 [1,050.64, 1,086.75] | 100 |
| Q70 | 64.48 [63.56, 65.36] | 41.75 [41.02, 43.01] | 8 |
| Q77 | 51.58 [47.38, 52.84] | 41.05 [40.11, 42.24] | 100 |
| Q80 | 360.77 [359.25, 361.52] | 59.70 [58.81, 60.65] | 100 |
| Q86 | 75.04 [74.11, 77.01] | 30.73 [29.91, 32.13] | 100 |

### Independent regression checks

The initial run flagged queries whose candidate median increased by more than 5% and whose candidate p25 exceeded the baseline p75. Each flagged query received three fresh warmups and ten measurements per build, with the candidate measured first. Both sets of samples are retained.

Of the 29 flagged TPC-DS queries and four flagged ClickBench queries, zero crossed the same threshold on the independent repeat. Q51 and Q75 had the largest initial absolute TPC-DS increases (+2.51 s and +2.43 s). On the repeat Q51 measured 22.69 s for the candidate and 23.54 s for the baseline. Q75 measured 21.88 s and 21.87 s respectively. The repeat ran the flagged subset and reversed build order, so its resident-process history also differed from the complete suite. Reverse-order samples and individual comparisons (local artifact at `target/querybrew/tpcds-implementation-2026-12-10/independent-regressions/queries.json`)

| Suite | Query | Initial change | Repeated change | Repeated disjoint-IQR regression |
| --- | --- | ---: | ---: | --- |
| TPC-DS SF10 | 7.sql | +8.3% | -2.6% | no |
| TPC-DS SF10 | 12.sql | +5.4% | -1.2% | no |
| TPC-DS SF10 | 19.sql | +12.8% | +2.8% | no |
| TPC-DS SF10 | 20.sql | +7.7% | +2.4% | no |
| TPC-DS SF10 | 25.sql | +9.5% | -4.4% | no |
| TPC-DS SF10 | 28.sql | +8.2% | -1.3% | no |
| TPC-DS SF10 | 37.sql | +15.8% | +0.2% | no |
| TPC-DS SF10 | 38.sql | +6.5% | -4.8% | no |
| TPC-DS SF10 | 47.sql | +7.9% | -2.3% | no |
| TPC-DS SF10 | 48.sql | +5.8% | +1.7% | no |
| TPC-DS SF10 | 50.sql | +8.0% | -0.1% | no |
| TPC-DS SF10 | 51.sql | +11.2% | -3.6% | no |
| TPC-DS SF10 | 54.sql | +10.5% | +1.7% | no |
| TPC-DS SF10 | 56.sql | +9.2% | +1.9% | no |
| TPC-DS SF10 | 57.sql | +6.0% | -1.2% | no |
| TPC-DS SF10 | 68.sql | +7.5% | +1.1% | no |
| TPC-DS SF10 | 71.sql | +12.4% | +0.2% | no |
| TPC-DS SF10 | 73.sql | +6.3% | -0.3% | no |
| TPC-DS SF10 | 74.sql | +14.3% | +1.0% | no |
| TPC-DS SF10 | 75.sql | +11.7% | +0.0% | no |
| TPC-DS SF10 | 76.sql | +20.6% | +2.2% | no |
| TPC-DS SF10 | 82.sql | +29.0% | -11.6% | no |
| TPC-DS SF10 | 83.sql | +9.9% | -1.7% | no |
| TPC-DS SF10 | 85.sql | +6.6% | +5.0% | no |
| TPC-DS SF10 | 87.sql | +10.0% | +3.8% | no |
| TPC-DS SF10 | 88.sql | +13.4% | -0.6% | no |
| TPC-DS SF10 | 89.sql | +9.6% | -0.5% | no |
| TPC-DS SF10 | 90.sql | +9.4% | +4.5% | no |
| TPC-DS SF10 | 99.sql | +5.0% | -0.1% | no |
| ClickBench | 15.sql | +12.9% | -0.7% | no |
| ClickBench | 17.sql | +7.3% | +3.0% | no |
| ClickBench | 23.sql | +11.0% | +1.2% | no |
| ClickBench | 33.sql | +40.1% | +1.2% | no |

### Per-query results

Each entry gives median milliseconds and [p25, p75] over ten measured runs. The change column compares candidate and merge-base medians.

<details><summary>TPC-DS SF10 · 103 queries</summary>

| Query | Baseline ms [p25, p75] | Candidate ms [p25, p75] | Change | DuckDB ms [p25, p75] |
| --- | ---: | ---: | ---: | ---: |
| 1.sql | 40.85 [40.13, 41.30] | 43.61 [39.99, 44.10] | +6.8% | 74.62 [68.17, 78.18] |
| 2.sql | 5,522.42 [5,470.35, 5,638.41] | 5,420.34 [5,309.74, 5,466.40] | -1.8% | 59.29 [57.79, 59.39] |
| 3.sql | 4.21 [3.98, 4.37] | 4.15 [3.94, 4.24] | -1.4% | 12.87 [11.76, 13.16] |
| 4.sql | 14,612.30 [14,568.17, 14,803.68] | 14,275.96 [14,179.27, 14,371.39] | -2.3% | 446.42 [436.28, 451.22] |
| 5.sql | error | 41,431.09 [41,370.55, 41,568.91] | n/a | 100.68 [98.37, 101.82] |
| 6.sql | 139.52 [133.90, 141.14] | 142.90 [142.14, 143.97] | +2.4% | 98.51 [92.58, 101.82] |
| 7.sql | 43.79 [41.30, 45.31] | 47.43 [46.90, 49.93] | +8.3% | 61.18 [60.19, 63.27] |
| 8.sql | 498.80 [495.00, 508.22] | 522.75 [511.67, 534.48] | +4.8% | 57.32 [55.88, 58.11] |
| 9.sql | 115.86 [115.73, 116.56] | 117.93 [117.60, 118.10] | +1.8% | 134.29 [132.84, 136.12] |
| 10.sql | 45.98 [41.08, 48.81] | 44.88 [42.97, 46.95] | -2.4% | 48.92 [47.98, 50.24] |
| 11.sql | 5,756.55 [5,661.54, 5,802.58] | 5,953.32 [5,949.61, 6,008.87] | +3.4% | 365.52 [362.51, 370.29] |
| 12.sql | 42.82 [41.57, 44.20] | 45.15 [44.44, 51.51] | +5.4% | 50.73 [49.18, 58.12] |
| 13.sql | 32.07 [31.76, 32.40] | 32.57 [32.22, 33.30] | +1.6% | 84.04 [80.77, 86.16] |
| 14a.sql | error | 30,210.31 [30,154.04, 30,282.04] | n/a | 327.20 [317.68, 329.85] |
| 14b.sql | 30,608.43 [30,557.50, 30,633.30] | 30,134.89 [30,131.11, 30,237.41] | -1.5% | 353.62 [346.33, 357.44] |
| 15.sql | 49.56 [45.80, 55.64] | 50.71 [49.12, 54.25] | +2.3% | 59.29 [57.90, 60.70] |
| 16.sql | 11.70 [11.35, 12.79] | 12.95 [11.56, 13.69] | +10.7% | 37.72 [36.88, 39.73] |
| 17.sql | 44.89 [44.63, 45.40] | 46.52 [46.20, 46.95] | +3.6% | 107.07 [105.31, 109.57] |
| 18.sql | error | 264.06 [263.09, 266.48] | n/a | 145.09 [142.42, 147.21] |
| 19.sql | 12.20 [11.66, 12.35] | 13.76 [13.35, 14.14] | +12.8% | 40.66 [38.35, 43.12] |
| 20.sql | 42.56 [42.03, 43.25] | 45.86 [45.31, 48.44] | +7.7% | 54.70 [54.51, 57.74] |
| 21.sql | 43.83 [42.42, 46.70] | 47.62 [44.85, 49.16] | +8.6% | 28.26 [27.12, 29.41] |
| 22.sql | error | 1,190.92 [1,178.95, 1,203.52] | n/a | 394.36 [390.25, 402.78] |
| 23a.sql | 1,513.42 [1,510.65, 1,519.16] | 1,543.82 [1,541.30, 1,559.74] | +2.0% | 639.33 [625.25, 701.06] |
| 23b.sql | 1,526.76 [1,522.23, 1,533.81] | 1,565.59 [1,553.78, 1,576.69] | +2.5% | 623.60 [620.90, 635.68] |
| 24a.sql | 52.23 [51.38, 53.12] | 23.22 [22.87, 24.55] | -55.5% | 64.83 [60.20, 71.79] |
| 24b.sql | 51.65 [51.19, 52.07] | 22.63 [21.65, 23.48] | -56.2% | 57.80 [56.08, 60.26] |
| 25.sql | 31.39 [31.25, 32.12] | 34.37 [33.32, 36.23] | +9.5% | 56.41 [53.78, 65.09] |
| 26.sql | 32.52 [30.59, 33.96] | 31.73 [30.91, 33.04] | -2.4% | 75.97 [68.99, 86.59] |
| 27.sql | error | 76.30 [75.61, 77.93] | n/a | 74.64 [72.67, 77.05] |
| 28.sql | 165.08 [163.81, 166.63] | 178.62 [177.12, 181.21] | +8.2% | 143.36 [142.86, 143.71] |
| 29.sql | 29.08 [28.48, 30.59] | 30.77 [28.61, 31.37] | +5.8% | 58.04 [56.19, 60.53] |
| 30.sql | 25,016.14 [24,891.55, 25,070.50] | 25,331.96 [25,177.87, 25,525.95] | +1.3% | 92.94 [89.32, 94.49] |
| 31.sql | 311.29 [306.74, 318.94] | 325.56 [319.83, 327.20] | +4.6% | 211.66 [196.21, 215.09] |
| 32.sql | 13.41 [12.42, 14.31] | 14.05 [12.99, 14.96] | +4.8% | 14.48 [13.64, 15.33] |
| 33.sql | 52.22 [51.55, 53.42] | 52.08 [51.69, 52.48] | -0.3% | 44.61 [42.01, 46.61] |
| 34.sql | 39.82 [39.40, 40.18] | 39.74 [39.28, 40.44] | -0.2% | 37.86 [37.09, 39.25] |
| 35.sql | 174.32 [166.30, 176.65] | 169.81 [158.88, 172.50] | -2.6% | 158.50 [154.17, 167.44] |
| 36.sql | error | 57.41 [56.38, 58.76] | n/a | 518.42 [502.19, 545.27] |
| 37.sql | 13.93 [13.73, 14.19] | 16.13 [15.54, 16.56] | +15.8% | 30.96 [29.01, 33.03] |
| 38.sql | 849.68 [841.98, 862.77] | 904.96 [898.91, 909.11] | +6.5% | 134.27 [125.00, 142.03] |
| 39a.sql | 697.03 [690.64, 710.17] | 719.80 [716.77, 722.65] | +3.3% | 98.67 [96.42, 100.34] |
| 39b.sql | 699.30 [693.46, 703.30] | 704.43 [700.86, 710.53] | +0.7% | 95.50 [94.24, 96.57] |
| 40.sql | 93.64 [92.29, 94.15] | 95.59 [94.14, 96.74] | +2.1% | 28.72 [28.03, 29.58] |
| 41.sql | 7.47 [6.92, 7.61] | 7.47 [6.43, 7.57] | -0.0% | 39.32 [38.97, 41.75] |
| 42.sql | 6.77 [6.66, 6.83] | 7.09 [6.91, 7.13] | +4.7% | 17.56 [16.99, 18.02] |
| 43.sql | 42.36 [41.18, 45.79] | 41.78 [41.57, 44.37] | -1.4% | 38.88 [38.40, 39.61] |
| 44.sql | 20.88 [20.46, 21.17] | 21.73 [21.39, 22.03] | +4.1% | 14.28 [13.21, 14.92] |
| 45.sql | 12.39 [12.05, 12.71] | 12.26 [11.79, 13.68] | -1.0% | 89.84 [86.41, 94.40] |
| 46.sql | 102.20 [97.99, 109.05] | 102.22 [101.21, 106.97] | +0.0% | 174.03 [167.96, 187.38] |
| 47.sql | 981.16 [966.51, 986.33] | 1,058.67 [1,048.02, 1,062.99] | +7.9% | 200.51 [194.28, 207.38] |
| 48.sql | 33.01 [32.33, 33.66] | 34.93 [34.63, 35.60] | +5.8% | 85.32 [82.27, 87.74] |
| 49.sql | 36.83 [36.45, 37.01] | 37.06 [36.82, 37.74] | +0.6% | 57.66 [56.24, 58.65] |
| 50.sql | 13.85 [13.60, 14.06] | 14.96 [14.71, 14.97] | +8.0% | 55.25 [54.65, 55.83] |
| 51.sql | 22,468.07 [22,298.18, 22,529.83] | 24,977.57 [24,801.81, 25,090.85] | +11.2% | 559.83 [557.42, 566.91] |
| 52.sql | 7.96 [7.66, 8.93] | 8.90 [7.88, 9.81] | +11.7% | 15.46 [15.31, 16.67] |
| 53.sql | 16.93 [16.27, 17.23] | 16.68 [16.44, 17.10] | -1.4% | 38.00 [37.27, 38.44] |
| 54.sql | 7,706.57 [7,606.47, 7,795.31] | 8,518.37 [8,465.20, 8,586.15] | +10.5% | 47.18 [45.80, 47.60] |
| 55.sql | 7.82 [7.67, 8.07] | 7.77 [7.63, 7.83] | -0.7% | 17.38 [15.88, 18.04] |
| 56.sql | 51.81 [51.30, 52.55] | 56.56 [54.70, 57.33] | +9.2% | 61.27 [60.68, 62.82] |
| 57.sql | 1,078.95 [1,068.22, 1,090.97] | 1,143.21 [1,131.01, 1,162.33] | +6.0% | 137.85 [133.46, 140.38] |
| 58.sql | 50.46 [49.62, 53.25] | 50.80 [49.13, 52.08] | +0.7% | 49.98 [49.09, 52.34] |
| 59.sql | 454.89 [453.14, 458.62] | 465.47 [462.65, 468.11] | +2.3% | 154.64 [152.77, 155.25] |
| 60.sql | 103.38 [103.15, 106.06] | 107.87 [107.07, 109.49] | +4.3% | 60.07 [58.91, 61.38] |
| 61.sql | 6.29 [6.03, 6.39] | 6.03 [5.90, 6.13] | -4.1% | 29.35 [29.24, 29.51] |
| 62.sql | 30.17 [30.03, 30.37] | 30.86 [30.67, 31.12] | +2.3% | 26.07 [25.62, 26.59] |
| 63.sql | 31.96 [28.65, 37.13] | 30.07 [28.63, 31.19] | -5.9% | 36.74 [36.28, 38.12] |
| 64.sql | 105.80 [103.44, 106.95] | 106.92 [104.10, 109.52] | +1.1% | 132.10 [131.54, 137.05] |
| 65.sql | 363.31 [361.34, 364.35] | 250.52 [249.91, 252.25] | -31.0% | 94.30 [92.92, 97.10] |
| 66.sql | 23.25 [21.66, 24.70] | 24.41 [23.75, 25.41] | +5.0% | 59.79 [58.97, 60.98] |
| 67.sql | error | 35,877.99 [35,726.14, 35,961.36] | n/a | 1,073.95 [1,050.64, 1,086.75] |
| 68.sql | 29.06 [28.89, 29.59] | 31.25 [30.16, 32.02] | +7.5% | 75.43 [72.71, 82.05] |
| 69.sql | 35.05 [34.99, 35.60] | 36.48 [36.01, 36.84] | +4.1% | 92.87 [89.89, 95.00] |
| 70.sql | error | 64.48 [63.56, 65.36] | n/a | 41.75 [41.02, 43.01] |
| 71.sql | 938.61 [933.05, 944.12] | 1,054.79 [1,047.17, 1,062.14] | +12.4% | 39.38 [39.03, 40.80] |
| 72.sql | 7,916.67 [7,872.76, 7,968.88] | 7,456.64 [7,323.69, 7,553.00] | -5.8% | 241.02 [233.56, 247.41] |
| 73.sql | 15.35 [14.90, 15.51] | 16.32 [16.08, 16.57] | +6.3% | 26.18 [24.83, 27.39] |
| 74.sql | 1,214.21 [1,206.49, 1,231.76] | 1,387.54 [1,379.55, 1,395.76] | +14.3% | 643.78 [601.74, 680.50] |
| 75.sql | 20,774.33 [20,720.89, 20,865.43] | 23,206.46 [23,124.92, 23,473.83] | +11.7% | 281.53 [279.23, 287.63] |
| 76.sql | 1,266.03 [1,260.72, 1,268.56] | 1,526.85 [1,523.76, 1,530.67] | +20.6% | 41.88 [38.87, 43.12] |
| 77.sql | error | 51.58 [47.38, 52.84] | n/a | 41.05 [40.11, 42.24] |
| 78.sql | 1,120.50 [1,110.21, 1,125.30] | 1,148.50 [1,137.89, 1,163.38] | +2.5% | 453.61 [452.60, 482.75] |
| 79.sql | 49.96 [48.85, 51.05] | 51.96 [51.40, 52.63] | +4.0% | 56.17 [54.79, 60.13] |
| 80.sql | error | 360.77 [359.25, 361.52] | n/a | 59.70 [58.81, 60.65] |
| 81.sql | 13,350.30 [13,256.17, 13,366.36] | 13,693.37 [13,635.30, 13,749.95] | +2.6% | 154.49 [151.08, 161.96] |
| 82.sql | 34.28 [33.71, 34.81] | 44.23 [43.59, 45.65] | +29.0% | 30.96 [29.50, 32.45] |
| 83.sql | 28.66 [28.15, 29.54] | 31.51 [30.68, 33.10] | +9.9% | 38.73 [37.76, 41.09] |
| 84.sql | 8.97 [8.71, 9.29] | 9.50 [9.20, 9.74] | +5.9% | 33.88 [33.10, 34.96] |
| 85.sql | 32.78 [32.23, 34.18] | 34.94 [34.33, 38.48] | +6.6% | 66.05 [63.50, 69.25] |
| 86.sql | error | 75.04 [74.11, 77.01] | n/a | 30.73 [29.91, 32.13] |
| 87.sql | 2,359.66 [2,337.70, 2,370.11] | 2,594.84 [2,562.64, 2,607.90] | +10.0% | 168.68 [159.41, 180.16] |
| 88.sql | 79.56 [79.19, 82.71] | 90.24 [89.70, 91.01] | +13.4% | 120.54 [118.93, 123.07] |
| 89.sql | 30.13 [29.69, 30.46] | 33.02 [32.03, 34.11] | +9.6% | 51.41 [48.28, 52.14] |
| 90.sql | 6.46 [6.44, 6.48] | 7.06 [6.75, 7.18] | +9.4% | 11.40 [11.04, 14.91] |
| 91.sql | 3.55 [3.50, 3.95] | 3.32 [3.21, 3.42] | -6.4% | 27.67 [27.33, 29.03] |
| 92.sql | 8.39 [7.26, 9.18] | 7.51 [7.33, 8.42] | -10.5% | 15.95 [14.91, 18.37] |
| 93.sql | 165.96 [163.85, 167.14] | 170.83 [169.20, 177.49] | +2.9% | 5.13 [4.95, 5.20] |
| 94.sql | 12.99 [12.72, 13.44] | 13.03 [12.41, 14.03] | +0.4% | 34.70 [33.69, 35.65] |
| 95.sql | 7,537.45 [7,491.79, 7,713.32] | 7,671.16 [7,655.26, 7,711.62] | +1.8% | 149.35 [148.82, 152.33] |
| 96.sql | 12.29 [12.03, 12.90] | 13.45 [12.63, 14.19] | +9.4% | 14.66 [13.48, 15.39] |
| 97.sql | 956.68 [941.14, 966.95] | 950.85 [921.37, 959.66] | -0.6% | 127.42 [126.09, 127.84] |
| 98.sql | 104.49 [102.66, 105.18] | 107.62 [105.80, 108.18] | +3.0% | 80.59 [77.28, 82.79] |
| 99.sql | 54.22 [53.38, 55.70] | 56.95 [56.35, 57.27] | +5.0% | 41.70 [39.20, 43.30] |

</details>

<details><summary>ClickBench · 43 queries</summary>

| Query | Baseline ms [p25, p75] | Candidate ms [p25, p75] | Change |
| --- | ---: | ---: | ---: |
| 0.sql | 0.03 [0.02, 0.03] | 0.03 [0.02, 0.03] | +0.0% |
| 1.sql | 0.12 [0.12, 0.12] | 0.12 [0.12, 0.13] | +2.1% |
| 2.sql | 0.10 [0.10, 0.11] | 0.10 [0.10, 0.11] | +1.5% |
| 3.sql | 0.08 [0.08, 0.08] | 0.08 [0.08, 0.08] | -3.1% |
| 4.sql | 0.15 [0.15, 0.16] | 0.15 [0.15, 0.16] | -1.3% |
| 5.sql | 0.29 [0.28, 0.30] | 0.29 [0.29, 0.30] | -0.5% |
| 6.sql | 0.30 [0.30, 0.31] | 0.30 [0.30, 0.32] | +1.2% |
| 7.sql | 7.65 [6.83, 9.05] | 7.22 [7.03, 8.50] | -5.6% |
| 8.sql | 110.21 [109.52, 111.94] | 109.95 [109.39, 110.10] | -0.2% |
| 9.sql | 136.31 [135.87, 136.63] | 137.31 [135.92, 138.89] | +0.7% |
| 10.sql | 40.77 [40.51, 41.26] | 40.77 [40.28, 41.59] | -0.0% |
| 11.sql | 44.02 [43.58, 44.74] | 43.77 [43.46, 44.86] | -0.6% |
| 12.sql | 26.36 [26.13, 26.56] | 26.84 [26.00, 27.12] | +1.8% |
| 13.sql | 69.41 [69.15, 69.58] | 69.61 [69.19, 70.57] | +0.3% |
| 14.sql | 57.52 [56.77, 57.79] | 57.84 [57.53, 58.59] | +0.5% |
| 15.sql | 0.73 [0.72, 0.74] | 0.82 [0.81, 0.84] | +12.9% |
| 16.sql | 138.51 [137.65, 140.02] | 140.60 [139.35, 141.72] | +1.5% |
| 17.sql | 8.18 [8.14, 8.23] | 8.78 [8.66, 9.31] | +7.3% |
| 18.sql | 322.55 [320.05, 327.05] | 330.92 [328.87, 335.07] | +2.6% |
| 19.sql | 1.75 [1.70, 1.87] | 2.18 [1.83, 2.59] | +24.2% |
| 20.sql | 150.49 [149.43, 154.62] | 156.03 [153.19, 157.43] | +3.7% |
| 21.sql | 153.63 [152.99, 154.70] | 158.25 [157.08, 160.43] | +3.0% |
| 22.sql | 57.80 [57.42, 58.73] | 58.20 [56.95, 58.63] | +0.7% |
| 23.sql | 32.27 [30.93, 34.10] | 35.82 [35.60, 37.23] | +11.0% |
| 24.sql | 11.13 [10.78, 11.42] | 11.13 [11.02, 11.29] | -0.0% |
| 25.sql | 45.16 [44.83, 45.54] | 44.51 [43.98, 45.29] | -1.5% |
| 26.sql | 11.52 [11.41, 11.84] | 12.05 [11.84, 12.25] | +4.6% |
| 27.sql | 26.57 [26.35, 26.75] | 27.56 [27.38, 27.74] | +3.7% |
| 28.sql | 723.82 [714.82, 735.07] | 745.63 [738.18, 747.98] | +3.0% |
| 29.sql | 3.86 [3.81, 4.20] | 3.72 [3.68, 3.77] | -3.6% |
| 30.sql | 69.17 [68.84, 69.61] | 72.00 [71.76, 72.50] | +4.1% |
| 31.sql | 72.66 [72.41, 72.93] | 75.38 [74.93, 76.20] | +3.7% |
| 32.sql | 372.42 [348.51, 377.11] | 402.53 [373.42, 414.53] | +8.1% |
| 33.sql | 0.66 [0.65, 0.76] | 0.93 [0.78, 0.95] | +40.1% |
| 34.sql | 0.68 [0.68, 0.69] | 0.70 [0.70, 0.70] | +3.7% |
| 35.sql | 0.77 [0.77, 0.78] | 0.80 [0.78, 0.81] | +3.2% |
| 36.sql | 13.91 [13.52, 15.12] | 14.67 [13.83, 17.25] | +5.5% |
| 37.sql | 14.33 [14.13, 14.48] | 14.58 [14.23, 14.72] | +1.7% |
| 38.sql | 5.42 [5.25, 5.51] | 5.04 [4.96, 5.14] | -7.1% |
| 39.sql | 31.89 [31.07, 32.72] | 32.25 [30.59, 33.63] | +1.1% |
| 40.sql | 19.61 [19.21, 19.89] | 19.49 [17.39, 20.79] | -0.6% |
| 41.sql | 14.55 [14.41, 14.89] | 14.42 [14.14, 14.58] | -0.9% |
| 42.sql | 6.49 [6.19, 6.68] | 6.75 [6.48, 7.08] | +4.1% |

</details>

<details><summary>TPC-H SF10 · 22 queries</summary>

| Query | Baseline ms [p25, p75] | Candidate ms [p25, p75] | Change |
| --- | ---: | ---: | ---: |
| 1.sql | 24.28 [24.23, 24.33] | 24.56 [24.45, 24.56] | +1.1% |
| 2.sql | 16.00 [15.62, 16.32] | 16.77 [16.44, 17.22] | +4.8% |
| 3.sql | 43.71 [43.35, 44.26] | 44.41 [43.99, 44.82] | +1.6% |
| 4.sql | 10.11 [9.90, 10.19] | 10.30 [10.13, 10.37] | +1.9% |
| 5.sql | 60.62 [60.33, 61.08] | 60.51 [60.05, 60.60] | -0.2% |
| 6.sql | 10.60 [10.50, 10.65] | 10.62 [10.55, 10.63] | +0.1% |
| 7.sql | 36.48 [35.80, 37.43] | 35.69 [35.42, 37.13] | -2.2% |
| 8.sql | 26.30 [26.16, 26.83] | 26.32 [26.17, 26.40] | +0.1% |
| 9.sql | 74.03 [73.25, 74.97] | 74.52 [74.28, 74.65] | +0.7% |
| 10.sql | 58.70 [58.38, 59.26] | 59.09 [58.79, 59.26] | +0.7% |
| 11.sql | 6.78 [6.72, 6.80] | 6.83 [6.80, 6.89] | +0.7% |
| 12.sql | 15.72 [15.65, 15.80] | 15.96 [15.90, 16.00] | +1.5% |
| 13.sql | 19.52 [19.30, 19.78] | 19.63 [19.56, 19.72] | +0.6% |
| 14.sql | 9.39 [9.27, 9.46] | 9.43 [9.32, 9.46] | +0.4% |
| 15.sql | 17.66 [17.50, 17.82] | 17.98 [17.80, 17.99] | +1.8% |
| 16.sql | 46.33 [45.97, 46.52] | 47.01 [46.29, 47.16] | +1.5% |
| 17.sql | 22.34 [22.25, 22.71] | 22.35 [22.25, 22.70] | +0.0% |
| 18.sql | 30.34 [29.78, 30.47] | 29.91 [29.67, 30.38] | -1.4% |
| 19.sql | 18.31 [17.83, 18.54] | 18.02 [17.59, 18.48] | -1.6% |
| 20.sql | 31.72 [31.27, 32.08] | 31.36 [31.02, 31.93] | -1.1% |
| 21.sql | 45.57 [45.54, 46.10] | 45.53 [45.41, 45.64] | -0.1% |
| 22.sql | 9.77 [9.39, 9.93] | 10.02 [9.21, 10.29] | +2.6% |

</details>
