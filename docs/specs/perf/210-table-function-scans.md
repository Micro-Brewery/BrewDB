# Table function scans on the unified planner

## Reproduction

Compare `origin/main` at `b116ee700a7dc4675528b890da563f6dce954861` with the uncommitted code snapshot `6514555f79fffa239eea519d2b88c821b32b95d5` on that base. The snapshot is a Git tree. The final documentation patch does not change the executable. The earlier TPC-DS branch has a different base and its timings are excluded.

Both builds used Rust 1.98.0 and `cargo build --offline --release -p brew-cli` on the same host. The SHA-256 digests are `109e69b2ba3c1629aa4e14614a196ad51ada96ed4dc9f63574f5928c32e861c9` for main and `6c06dfdbac4da867c517c340b5ea695603c1a34db69866049203090bdd03fda5` for the candidate.

Run querybrew `067d5d0d118c55ad1df0fd26a8cac583e390f1e5` with the BrewDB entry of `conf/clickbench-local.json` and `conf/tpch-sf10.json`. Use the same local databases, 40 threads, three warmups and ten timed executions. The driver in `target/querybrew/table-fn/measure.py` expands each configuration and invokes `uv run --python .venv/bin/python benchmark.py -j <config> default`. The run order is main1, candidate1, candidate2, main2. The two systems run sequentially. Querybrew discards answers in this configuration. Execution success alone does not check equality.

## Analysis and change

A correlated integer series previously built each expanded row as a list of values, cloned the parent values, and repacked those rows into columns. That cost grew with the number of output rows. The vectorized operator now records the parent positions for a batch and gathers each parent column once. It emits the generated values directly as 64-bit data using the same series implementation as an independent scan. An optional ordinal column resumes at a batch boundary. Tests cover empty and null input and a parent with 5,000 outputs.

A separate correctness check found that repeating the same SQL EXECUTE could return the argument query's cached result. The internal query was publishing a plan under the outer text. Cache insertion now checks the query scope. The regression test repeats identical SQL and redefines the statement. For the timing comparison, both binaries received distinct argument expressions with the same value to obtain the correct answer on the old engine as well.

The extra workloads in `micro.py` check that every invocation and both binaries return the same single value. They cover 100 million range values, 500,000 correlated inputs, a single-column Parquet aggregate, a selective Parquet path scan and a prepared range. The projected aggregate can use metadata. Its time does not measure full file decoding.

ClickBench 28 accounted for 14.24 ms of the pooled increase. In the second pair the two medians were within 0.4 ms. EXPLAIN for 12 and 28 matched after normalizing the scan keyword. A matching plan does not establish why elapsed times differ. Querybrew `perf.py doctor` and `perf.py record` for ClickBench 12 and 28 both exited 1 because this host denied CPU sampling with `perf_event_paranoid=4`. That first report contained no usable samples. A later privileged run collected cycles and counters as described below. The allocation analysis above comes from the operator implementation.

## Results

All 43 ClickBench and 22 TPC-H queries executed successfully in both pairs. Each query's median and interquartile range use its 20 timed samples with inclusive quartiles. Suite times sum the query medians. Geometric mean changes weight each query equally. Positive changes mean longer times. Both suites changed direction between the two pairs. The measurements show faster integer and correlated series, and do not establish zero regression for the complete workload.

The raw files are under `target/querybrew/table-fn/`. Each run directory contains the expanded configuration, command, binary identity and result CSV. `pair1.csv`, `pair2.csv` and `comparison.csv` record both pairs and the pooled result. `doctor.json`, `record.log`, `profiles/`, `report.log` and the plan dumps capture the diagnostic attempts. The source checksums and patch order are under `target/table-function-refactor/review-stack/`.

| Suite | Main ms | Candidate ms | Change | Geometric mean change | Slower queries | Pair 1 | Pair 2 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| ClickBench | 2848.203 | 2862.260 | +0.49% | +2.81% | 30 | +1.59% | -0.38% |
| TPC-H SF10 | 631.471 | 634.957 | +0.55% | +0.43% | 14 | -0.10% | +0.93% |

### Table functions

| Query | Main ms | Main IQR | Candidate ms | Candidate IQR | Change |
| --- | ---: | ---: | ---: | ---: | ---: |
| range | 8.7409 | 0.1198 | 7.3997 | 0.2955 | -15.34% |
| lateral | 480.1139 | 31.3986 | 370.9561 | 17.9835 | -22.74% |
| parquet_project | 0.2101 | 0.0115 | 0.2161 | 0.0228 | +2.83% |
| parquet_filter | 1.0951 | 0.2100 | 1.0502 | 0.0573 | -4.10% |
| prepared | 1.8999 | 0.4948 | 1.7765 | 0.7677 | -6.49% |

### ClickBench

| Query | Main ms | Main IQR | Candidate ms | Candidate IQR | Change |
| --- | ---: | ---: | ---: | ---: | ---: |
| 0.sql | 0.0260 | 0.0020 | 0.0325 | 0.0140 | +25.00% |
| 1.sql | 0.1205 | 0.0085 | 0.1505 | 0.1093 | +24.90% |
| 2.sql | 0.1040 | 0.0077 | 0.1270 | 0.0843 | +22.12% |
| 3.sql | 0.0810 | 0.0050 | 0.1060 | 0.0505 | +30.86% |
| 4.sql | 0.1605 | 0.0083 | 0.1805 | 0.0722 | +12.46% |
| 5.sql | 0.2965 | 0.0173 | 0.3030 | 0.0232 | +2.19% |
| 6.sql | 0.3150 | 0.0245 | 0.3150 | 0.0153 | +0.00% |
| 7.sql | 8.4375 | 1.7087 | 8.5130 | 1.5095 | +0.89% |
| 8.sql | 110.3925 | 2.2485 | 110.2180 | 1.2225 | -0.16% |
| 9.sql | 137.0395 | 1.3767 | 136.4815 | 1.6625 | -0.41% |
| 10.sql | 40.5820 | 0.7952 | 40.4360 | 0.7565 | -0.36% |
| 11.sql | 45.0675 | 1.7698 | 44.1340 | 1.7157 | -2.07% |
| 12.sql | 26.1235 | 0.9285 | 27.0720 | 1.1403 | +3.63% |
| 13.sql | 69.1745 | 1.3410 | 70.0350 | 0.8453 | +1.24% |
| 14.sql | 56.5780 | 1.9648 | 57.5380 | 0.7195 | +1.70% |
| 15.sql | 0.7260 | 0.0305 | 0.7225 | 0.0185 | -0.48% |
| 16.sql | 138.4270 | 2.4325 | 138.4325 | 1.4955 | +0.00% |
| 17.sql | 8.2505 | 0.2298 | 8.6625 | 1.2752 | +4.99% |
| 18.sql | 319.9650 | 9.7258 | 320.5175 | 4.6310 | +0.17% |
| 19.sql | 1.8435 | 0.1493 | 1.7600 | 0.3527 | -4.53% |
| 20.sql | 153.9305 | 7.0515 | 150.5210 | 6.8603 | -2.21% |
| 21.sql | 154.0010 | 2.4385 | 154.0170 | 3.3010 | +0.01% |
| 22.sql | 57.7565 | 1.2725 | 57.8285 | 1.4662 | +0.12% |
| 23.sql | 32.6990 | 3.8167 | 33.9230 | 4.6070 | +3.74% |
| 24.sql | 11.1715 | 0.4200 | 11.3000 | 0.3265 | +1.15% |
| 25.sql | 44.7745 | 2.5375 | 45.0745 | 1.8633 | +0.67% |
| 26.sql | 11.7275 | 0.5245 | 11.6680 | 0.3362 | -0.51% |
| 27.sql | 26.0255 | 0.7615 | 26.7855 | 0.3577 | +2.92% |
| 28.sql | 730.6465 | 25.3287 | 744.8830 | 30.5448 | +1.95% |
| 29.sql | 3.6765 | 0.0478 | 3.6600 | 0.0375 | -0.45% |
| 30.sql | 70.8425 | 0.9272 | 71.7115 | 0.8563 | +1.23% |
| 31.sql | 74.2775 | 1.4135 | 75.0830 | 0.8257 | +1.08% |
| 32.sql | 405.7865 | 15.2423 | 400.2450 | 15.1225 | -1.37% |
| 33.sql | 0.9475 | 0.3377 | 0.7680 | 0.2755 | -18.94% |
| 34.sql | 0.6955 | 0.0325 | 0.7090 | 0.0368 | +1.94% |
| 35.sql | 0.8000 | 0.0305 | 0.8035 | 0.0397 | +0.44% |
| 36.sql | 14.8085 | 2.1362 | 14.2655 | 2.3245 | -3.67% |
| 37.sql | 14.3535 | 0.6090 | 14.4500 | 1.4942 | +0.67% |
| 38.sql | 5.0860 | 0.4365 | 5.5000 | 0.2020 | +8.14% |
| 39.sql | 31.3075 | 1.8865 | 32.4595 | 2.9572 | +3.68% |
| 40.sql | 18.1805 | 3.0410 | 19.3870 | 2.1317 | +6.64% |
| 41.sql | 14.4405 | 0.9223 | 14.6770 | 0.7085 | +1.64% |
| 42.sql | 6.5575 | 0.9315 | 6.8035 | 0.6037 | +3.75% |

### TPC-H SF10

| Query | Main ms | Main IQR | Candidate ms | Candidate IQR | Change |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1.sql | 25.2195 | 1.3005 | 24.3705 | 0.5165 | -3.37% |
| 2.sql | 16.4135 | 1.8880 | 16.0030 | 0.9335 | -2.50% |
| 3.sql | 44.8350 | 2.2898 | 44.2590 | 0.9962 | -1.28% |
| 4.sql | 10.4100 | 0.6780 | 10.0500 | 0.2452 | -3.46% |
| 5.sql | 60.2640 | 0.8075 | 60.8145 | 0.8050 | +0.91% |
| 6.sql | 10.4705 | 0.3818 | 10.5125 | 0.2862 | +0.40% |
| 7.sql | 35.6135 | 1.8782 | 35.7095 | 0.9180 | +0.27% |
| 8.sql | 25.5350 | 0.6820 | 26.3320 | 0.5868 | +3.12% |
| 9.sql | 72.6305 | 1.7070 | 73.7665 | 0.6942 | +1.56% |
| 10.sql | 57.5995 | 1.6412 | 58.5605 | 0.8165 | +1.67% |
| 11.sql | 6.6010 | 0.1935 | 6.7075 | 0.1410 | +1.61% |
| 12.sql | 15.6520 | 0.1850 | 15.6105 | 0.0963 | -0.27% |
| 13.sql | 19.6150 | 0.6202 | 19.3890 | 0.6300 | -1.15% |
| 14.sql | 9.3380 | 0.2007 | 9.4470 | 0.3577 | +1.17% |
| 15.sql | 17.3550 | 0.3308 | 17.5775 | 0.2310 | +1.28% |
| 16.sql | 46.6525 | 1.5467 | 46.5465 | 1.5935 | -0.23% |
| 17.sql | 22.3765 | 0.6045 | 22.7080 | 0.9672 | +1.48% |
| 18.sql | 30.3490 | 1.1103 | 30.1250 | 0.5575 | -0.74% |
| 19.sql | 18.0675 | 0.4608 | 18.4540 | 0.3185 | +2.14% |
| 20.sql | 31.4210 | 0.7235 | 31.9070 | 0.8535 | +1.55% |
| 21.sql | 45.4315 | 0.4657 | 46.0770 | 0.6047 | +1.42% |
| 22.sql | 9.6205 | 0.6758 | 10.0300 | 0.9562 | +4.26% |

### Independent repeat on 17 queries

After the local regression suite exited, `measure-selected.py` ran main3, candidate3, candidate4 and main4 with the same binaries, data and settings. This subset includes short queries and queries that slowed in the full run. Selection biases the result, so these samples stay separate from the full suites. All runs completed successfully. The sum of query medians for the selected ClickBench queries rose from 910.814 to 924.881 ms (+1.54%). For the selected TPC-H queries it rose from 231.514 to 232.056 ms (+0.23%). The middle 50% of measurements overlapped for each query. ClickBench 28 was slower in three of the four pairs across the full and selected runs. In the repeat it contributed 12.644 ms of the 14.067 ms increase. The data leave a performance risk open.

The following values come from `selected.csv`. Each median and IQR uses 20 timed executions.

| Suite | Query | Main ms | Main IQR | Candidate ms | Candidate IQR | Change |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| ClickBench | 0.sql | 0.0250 | 0.0020 | 0.0245 | 0.0022 | -2.00% |
| ClickBench | 1.sql | 0.1185 | 0.0163 | 0.1230 | 0.0073 | +3.80% |
| ClickBench | 3.sql | 0.0915 | 0.0195 | 0.0795 | 0.0053 | -13.11% |
| ClickBench | 12.sql | 26.6505 | 6.4542 | 26.3865 | 1.8343 | -0.99% |
| ClickBench | 14.sql | 57.7125 | 0.7773 | 57.7015 | 0.6960 | -0.02% |
| ClickBench | 23.sql | 18.8205 | 3.8818 | 20.0620 | 1.8128 | +6.60% |
| ClickBench | 27.sql | 26.2615 | 0.4395 | 26.3325 | 0.4375 | +0.27% |
| ClickBench | 28.sql | 723.1370 | 11.7985 | 735.7805 | 11.6935 | +1.75% |
| ClickBench | 38.sql | 5.6630 | 1.3572 | 6.6755 | 1.8427 | +17.88% |
| ClickBench | 39.sql | 32.4905 | 2.3412 | 32.0240 | 2.1213 | -1.44% |
| ClickBench | 40.sql | 19.8435 | 1.4540 | 19.6915 | 1.8710 | -0.77% |
| TPC-H | 8.sql | 25.5810 | 0.8463 | 25.8165 | 1.0080 | +0.92% |
| TPC-H | 9.sql | 74.2150 | 0.6855 | 74.3715 | 1.2205 | +0.21% |
| TPC-H | 10.sql | 57.7655 | 0.6050 | 57.7850 | 0.8063 | +0.03% |
| TPC-H | 19.sql | 18.2245 | 1.1028 | 18.1545 | 0.8330 | -0.38% |
| TPC-H | 21.sql | 46.1470 | 0.3402 | 46.3160 | 0.4718 | +0.37% |
| TPC-H | 22.sql | 9.5810 | 0.8815 | 9.6130 | 0.9928 | +0.33% |

### Operator timing for ClickBench 28

Before privileged sampling was available, `analyze.py` ran `EXPLAIN ANALYZE` on query 28 with the same binaries and 40 threads in read-only mode. The order was main, candidate, candidate, main. Each process discarded its first three runs and retained ten. The plans and extracted times are under `target/querybrew/table-fn/analyze-*.plan` and `analyze.json`. The instrumented run used the shell directly and bypassed the benchmark driver. Its timings cannot replace the querybrew results.

| Median in ms | Main | Candidate |
| --- | ---: | ---: |
| Planning | 0.923 | 0.943 |
| Pipeline 3, scan, filter and first aggregation | 162.281 | 161.303 |
| Pipeline 2, string processing and second aggregation | 565.410 | 565.299 |
| Execution | 729.265 | 727.496 |

Most elapsed time went to the second aggregation pipeline in both plans. The instrumented run did not reproduce the elapsed time increase. Neither the query plans nor these measurements identify a specific scanner change responsible for the difference in the regular runs.

### CPU sampling for ClickBench 28

With permission to use sudo, the querybrew diagnostic, recording and reporting commands succeeded for both release binaries. The comparison uses the integrated snapshot above, including the separate EXECUTE fix. It predates splitting the work into individual pull requests. The query has no EXECUTE statement. Use the individual PR benchmarks for measurements of each intermediate revision.

From the querybrew checkout run the following with Q set to the absolute path to `target/querybrew/table-fn` in the integration worktree.

```sh
sudo -n .venv/bin/python perf.py doctor --output "$Q/sudo/doctor.json"
for name in main1 candidate1
do
    sudo -n .venv/bin/python perf.py record -j "$Q/$name-clickbench-local/config.json" --query 28.sql --no-scheduler --seconds 5 --min-samples 1000 --output "$Q/sudo/$name"
    sudo -n .venv/bin/python perf.py report --profiles "$Q/sudo/$name" --output "$Q/sudo/$name-report"
done
```

Each run used a warmup and repeated the query during separate sampling and counter windows. The sampling event was cycles at 99 Hz with DWARF call graphs. Main supplied 13,965 samples and the candidate 14,103. These are CPU cost measurements of warm executions. They do not measure cold start or reproduce the timing protocol of the main suites.

| Metric | Main | Candidate |
| --- | ---: | ---: |
| Compressed string decoding, sample share | 16.03% | 15.15% |
| Dropping accumulator vectors, sample share | 7.06% | 7.13% |
| Regular expression group lookup, sample share | 6.24% | 6.15% |
| Cycles per execution, billions | 57.135 | 56.767 |
| Instructions per execution, billions | 52.902 | 52.885 |
| Branch misses per execution, millions | 177.675 | 176.090 |
| Cache misses per execution, millions | 180.778 | 181.080 |

The same functions dominated both runs. The top two unresolved entries account for about 21% of samples on each side. PEBS and uncore bandwidth measurements were unavailable. The cycle count fell by 0.64% and instructions changed by less than 0.04%. These runs give no evidence for attributing the higher elapsed time to the scanner. They do not rule out a regression. No unrelated decoding or aggregation changes were made on the basis of this profile.
