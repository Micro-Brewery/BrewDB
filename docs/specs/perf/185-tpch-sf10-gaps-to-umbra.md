# 185. TPC-H SF10 gaps to Umbra

## The problem

The six-system run of 5 November 2026 left BrewDB behind Umbra on Q7, Q5, Q15, Q16, Q10, Q20 and Q3 by at least twelve milliseconds each. This investigation reproduces those queries on `polars02` at SF10 and forty threads, follows their profiles into the engine, and measures the resulting changes across all twenty-two queries and all forty-three ClickBench queries.

The starting revision is `04b2a6d384ae70c8cd9453e1798c5b476266b172`. Its release binary matches the SHA-256 recorded by `target/querybrew/run-9uyal3r1/manifest.json`. The candidate is that revision with the source patch in `target/querybrew/umbra-tpch-gap/final-v3/final.patch`. Querybrew is at `947e0fa` with the existing working-tree changes saved in `querybrew.patch` under the same artifact directory. Machine and data signatures, commands, binary hashes and resolved configurations are kept alongside the samples.

## The measurement

Timing uses querybrew's `benchmark.py`, with three warmups and ten measured repetitions per query. Baseline and candidate run sequentially against the same native database files at forty threads. TPC-H uses SF10 and all twenty-two queries. ClickBench runs all forty-three queries in baseline, candidate, candidate, baseline order and pools the twenty measured repetitions per query for each version. Both suites retain the configured output-discard protocol and execute the complete SQL.

The BrewDB adapter selects the `.sql.rudb` query variants. Those variants already expand the constant date-interval bounds to date literals. Initial execution plans captured from the generic `.sql` files exposed date casts. Checking the adapter's actual text established the expanded date bounds, and the corrected warm plans and metrics live in `actual-plans/`. An isolated vectorized-cast experiment produced overlapping timing distributions and was removed.

Diagnosis uses `perf.py doctor`, `perf.py record` and `perf.py report` from the same querybrew checkout. Captures repeat warm queries, with one-second counter rounds, up to three seconds of CPU sampling, and a sampling frequency of 499 Hz. The host requires privileged perf access, so these commands use its configured passwordless sudo access. Intel memory extensions are disabled for these captures. Kernel samples whose symbols remain unresolved are retained under their original labels.

## Analysis by query

### Q7

The fresh baseline was about 76 ms against Umbra's 30 ms. Disabling graph sections for a diagnostic run reduced BrewDB to about 47 ms. The graph plan reads fewer rows and spends less scan CPU, but preparing adjacency-derived row sets and gathering sparse values adds work along the critical path. The baseline profile puts about 9.4 percent of samples in packed integer gathers, 4.6 percent in row-offset extraction and 3.9 percent in adjacency bucket construction. Its filtered customer side contains 120,469 rows and reaches 1,205,808 orders.

A parallel scan now retains its existing exact key bitmap when an adjacency listing would enumerate at least one child row in sixty-four. This reuses the sparsity threshold already applied to consistent reductions. The scan also times stored-key reads and link-based reconstruction on its first parts and chooses the lower median cost per surviving row. In the candidate profile, the key-bitmap filter accounts for 3.0 percent of samples, and adjacency bucket construction falls out of the leading symbols. The remaining gap includes join materialization, packed gathers and preparation of monotone reductions.

### Q15

The fresh baseline was about 49 ms against Umbra's 19 ms. A thread sweep put the same baseline at 32.3 ms with sixteen threads and 53.4 ms with forty. The query groups 2,265,714 filtered lineitems into 100,000 suppliers. Each worker owns a dense array of counts and exact sums. Workers previously added those entire arrays under one mutex as they finished, extending the critical path with the number of workers.

Ranges of at least 65,536 places now retain their worker arrays until finalization. The finishing lease merges disjoint stripes of 16,384 places into the first array. Each stripe reads the incoming arrays in their original order and retains checked 128-bit addition. Null counts and keys outside the planned range are combined through the existing logic. The retained arrays keep their memory reservations until the output replaces them. The engine reported the same 127,358,400-byte peak reservation for Q15 on both builds. The isolated change reduced Q15 from 49.6 ms to 28.0 ms.

### Q5

The fresh baseline was about 71 ms against Umbra's 40 ms. The warm plan restricts customers and suppliers to Asia before reading orders and lineitem. Its lineitem reduction reaches 1,825,856 rows and the supplier bitmap leaves 366,425. Packed integer gathers account for about 7.2 percent of profile samples. Rank search, forward-link traversal and parent-key reconstruction account for another 9.3 percent.

The scan's measured choice between a stored key and a reconstructed key addresses that work without changing the join predicates. Reusing eligible aggregate plans removes repeated planning. In the candidate profile, rank search, forward-link traversal and parent-key reconstruction fall out of the leading symbols, while packed integer gathers rise to 9.2 percent of samples. The intermediate candidate fell within the baseline spread, and the final comparison reduced wall time by 2.0 ms. The graph-disabled diagnostic traded more scan CPU for lower latency, so both CPU work and wall time remain relevant to the next change.

### Q16

The fresh baseline was about 69 ms against Umbra's 44 ms. The join supplies 1,187,296 rows to 27,840 groups. At this scale a group averages about forty-three supplier values. The existing fifteen-value inline run therefore promotes many sets into separate hash tables. Hash-map operations account for about 9.1 percent of samples, and distinct-state merging accounts for about 5.8 percent.

Sets with sixteen through sixty-three values now use a contiguous vector before promoting to a hash table. The storage choices cover singleton values, aligned short runs, medium vectors and hash tables. A reversed-order experiment measured the earlier representation at 68.7 and 69.7 ms, and the vector representation at 67.5 and 66.5 ms. Rewriting the SQL as pair deduplication followed by a second grouping took 93.4 ms and was rejected.

### Q10

The fresh baseline was about 66 ms against Umbra's 46 ms. The optimizer already pushes a narrow customer-key revenue aggregation below the wide customer payload. The profile still spends about 13 percent of its samples reconstructing keys through links and parent maps, and about 6.2 percent in the shared-sum exchange's fold.

Adaptive key reads reduce reconstruction when the stored column is cheaper. An experiment buffering small chunks before taking the shared sum's partition locks left Q10 unchanged at about 64.5 ms and was removed. The remaining work is concentrated in sparse lineitem reads, the shared exact sum and fetching the customer payload after aggregation.

### Q20

The fresh baseline was about 33 ms against Umbra's 19 ms. Its two `forest%` part scans each return 21,551 keys, and the filtered lineitem scan returns 15,038 rows. The prefix-LIKE loop accounts for about 8.5 percent of samples. The selective-key propagation also repeats the part scan on a second branch of the plan.

The adjacency policy, key-read selection and aggregate plan reuse reduce the existing paths. The repeated prefix scan remains in the plan. Reusing that relation across branches requires a separately measured change to shared-subplan execution.

### Q3 and Q19

Q3's fresh baseline was about 46 ms against Umbra's 34 ms. The graph reduction leaves 603,378 lineitems before the ship-date test and 302,114 afterwards. The existing eager aggregation closes groups in order. Repeated planning and graph-key reconstruction are the paths changed here.

Q19's fresh baseline was about 20 ms against Umbra's 15.5 ms, a smaller gap than the seven queries above. Its branch evaluator accounts for about 8.2 percent of samples. Its eligible aggregate plan can now be reused between executions, while the execution and its result are produced afresh.

## Reusing aggregate plans

The connection's existing query-text cache accepts built-in `sum`, `count`, `count_star`, `min`, `max`, `avg`, `date_part` and `extract` calls for queries over multiple stored tables. Written arguments pass the volatility checks. Macro calls, PostgreSQL function resolution, views, table functions, parameters and session-dependent expressions require fresh planning. Cache entries validate catalog generation, settings revision and session identity before execution. An intermediate version admitted single-table aggregates and broke the native summary cache's eligibility rules. The multi-table requirement preserves those rules, including when a single-table query must be bound again.

The operator metrics in `final-v3/operator-metrics/` show that Q3, Q5, Q7, Q10, Q15, Q16, Q19 and Q20 each recorded zero parse, bind and optimize time on both repeated executions. The baseline replanned all eight. Regression tests exercise aggregate reuse, invalidation after an insert, macro shadowing and volatile aggregate arguments. Large-range tests cover disjoint merge stripes, null groups, keys outside the planned range, overflow propagation and reservation release.

## Results and validation

TPC-H's sum of per-query medians fell from 883.48 ms to 790.03 ms, a 10.6 percent reduction. Umbra measured 868.86 ms in the same run, so the BrewDB baseline took 1.7 percent longer and the candidate took 9.1 percent less time. Q15 accounts for 22.40 ms of the improvement. Q7 and Q5 still have the largest absolute gaps to Umbra.

| TPC-H SF10 | BrewDB baseline | BrewDB candidate | Umbra | BrewDB change |
| --- | ---: | ---: | ---: | ---: |
| Q1 | 24.16 (0.35) | 24.10 (0.32) | 69.11 (1.97) | -0.2% |
| Q2 | 17.10 (0.76) | 15.80 (1.01) | 15.57 (1.24) | -7.6% |
| Q3 | 47.82 (1.03) | 45.22 (1.67) | 34.44 (2.16) | -5.4% |
| Q4 | 10.28 (0.16) | 9.38 (0.16) | 24.65 (0.22) | -8.7% |
| Q5 | 72.66 (0.93) | 70.64 (0.95) | 38.31 (1.03) | -2.8% |
| Q6 | 9.84 (0.39) | 9.83 (0.10) | 11.37 (1.66) | -0.1% |
| Q7 | 80.55 (0.64) | 67.63 (1.59) | 30.46 (2.84) | -16.0% |
| Q8 | 27.63 (0.95) | 24.39 (0.49) | 35.40 (6.27) | -11.7% |
| Q9 | 123.52 (3.00) | 107.86 (3.47) | 113.30 (6.23) | -12.7% |
| Q10 | 67.79 (2.07) | 63.65 (0.74) | 46.95 (2.45) | -6.1% |
| Q11 | 9.56 (0.38) | 8.13 (0.28) | 9.37 (0.06) | -14.9% |
| Q12 | 16.21 (0.24) | 15.09 (0.26) | 22.54 (0.58) | -6.9% |
| Q13 | 58.75 (2.12) | 58.55 (0.69) | 81.34 (1.15) | -0.3% |
| Q14 | 9.71 (0.11) | 8.71 (0.09) | 16.52 (0.30) | -10.3% |
| Q15 | 50.18 (2.69) | 27.78 (1.81) | 18.94 (1.12) | -44.6% |
| Q16 | 70.61 (1.19) | 67.54 (1.99) | 44.93 (1.38) | -4.4% |
| Q17 | 23.18 (0.52) | 22.35 (0.82) | 23.44 (2.77) | -3.6% |
| Q18 | 43.76 (0.85) | 41.00 (0.92) | 113.16 (0.77) | -6.3% |
| Q19 | 19.67 (1.32) | 17.74 (0.69) | 14.63 (3.36) | -9.8% |
| Q20 | 34.27 (0.32) | 31.65 (0.93) | 14.57 (0.53) | -7.6% |
| Q21 | 56.24 (1.13) | 43.19 (0.44) | 71.49 (4.32) | -23.2% |
| Q22 | 10.00 (0.83) | 9.79 (0.53) | 18.36 (0.92) | -2.0% |

Values are the median and interquartile range in milliseconds. ClickBench's sum of medians fell from 2,949.32 ms to 2,929.25 ms, a 0.7 percent reduction. Four queries had slower medians with non-overlapping interquartile ranges.

| ClickBench | BrewDB baseline | BrewDB candidate | BrewDB change |
| --- | ---: | ---: | ---: |
| 16 | 141.68 (2.11) | 144.99 (2.46) | +2.3% |
| 21 | 169.94 (4.10) | 176.25 (6.97) | +3.7% |
| 22 | 60.04 (0.71) | 60.68 (0.55) | +1.1% |
| 29 | 2.85 (0.05) | 2.92 (0.05) | +2.3% |

All samples and per-query medians and interquartile ranges are in the run directory. Both suites completed without failed queries.

In a separate ten-query run of the intermediate candidate, both queries showed part of the slowdown in the ranged-merge-only build. Varying the query text on every execution to bypass exact-text plan reuse narrowed the differences to 1.8 ms for query 16 and 1.1 ms for query 21. These timings leave the cause of the residual slowdown open. The first baseline execution of query 0 in this diagnostic run returned a runner error. The five remaining runs of query 0 and the full ClickBench comparison succeeded. The diagnostic samples are in `click-regression-diagnostic/clickbench.csv`.

All twenty-two TPC-H results matched the baseline at one and forty threads. The comparison checks returned rows and accepts rounding differences in floating-point fields. The executor's 618 unit tests and all eleven cache regression tests passed.

The full local gate used the Linux x86-64 environment in `AGENTS.md` and exited zero. The workspace passed 7,690 tests and retained three existing ignored measurements. Formatting, Clippy, rustdoc and the Rust 1.88.0 build passed. The exact command and environment are in `final-v3/run-ci.sh`, with the source diff and output in `final-v3/ci.patch` and `final-v3/ci.log`.

The seven `brewdb-testing` tests passed against the library from this checkout and the shell passed through `BREW_COMPAT_BREW`. The library covered all 57 committed corpus files. The single-connection shell comparison retained its existing exclusion of 38 named-connection records in `conflicts.test`, which the library test covers. The harness revision, resolved lock and shell identity are in `final-v3/corpus-harness.commit`, `final-v3/corpus-Cargo.lock` and `final-v3/corpus-shell.txt`.

## Reproduction and artifacts

Run the benchmark and profiling commands from the querybrew checkout. The resolved configurations contain absolute binary and database paths for this machine.

```sh
artifacts=/home/wenlong/dev/brewdb/target/querybrew/umbra-tpch-gap
run="$artifacts/final-v3"
.venv/bin/python benchmark.py -j "$run/final-tpch.json" --data data --work-dir "$run/work" default
.venv/bin/python benchmark.py -j "$run/final-clickbench.json" --data data --work-dir "$run/work" default
sudo -n .venv/bin/python perf.py record -j "$run/final-tpch.json" --system 'BrewDB candidate' \
  --query 7.sql 15.sql 5.sql 10.sql 16.sql 20.sql 3.sql 19.sql --data "$PWD/data" \
  --work-dir "$run/work" --output "$artifacts/profiles" --seconds 1 --max-seconds 3 \
  --frequency 499 --min-samples 1000 --no-intel-memory
sudo -n .venv/bin/python perf.py report --profiles "$artifacts/profiles" \
  --csv "$run/final-tpch/tpchSf10Parquet.csv" --output "$run/perf-report"
```

The artifact directory contains the runner scripts for each experiment, their PID and exit-status files, exact SQL variants, baseline and candidate profiles, operator plans and source patches. The final run contains raw CSV samples, `summary.json` with per-query statistics and binary hashes, `tpch-comparison.csv` for the three-system comparison, and the HTML `perf-report`. Its `verify-tpch.py` checks all twenty-two query results against the baseline at one and forty threads.
