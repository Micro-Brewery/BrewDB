# Bound expression ownership

## Scope and reproduction

R10a moves the existing bound expression representation, arena storage and read/traversal contract from brew-plan into brew-expr. Plan embeds the same pools and delegates its public expression methods. SQL function evaluation callbacks, native vector computation and compiler lowering are unchanged in source. The release binaries differ, so this is measured as a runtime change.

The baseline is main at 877dc40e3f2a97213a4f43b4aa44f9768507c676. Its retained release build is runtime 54f0746e0c6edfc92edf45a6d1bf3555b25cf55e; only three maintained Markdown files differ between that build revision and main. The measured candidate is 304e3924e98db2c19cfead4fbb19cad8548683aa. Both binary identities and the exact archive manifest are retained under target/querybrew/r10a-bound-expressions/binaries.json and target/r10a-bound-expressions/candidate-source.json.

Baseline SHA256: `b20173fe13963109c20e4c5cb7358121e76187a368132ffca4633fb7f2d12446`.

Candidate SHA256: `ce79c67fc2931b0bdbb726bec9b58cb13b497b75effe314ece35b61b51d3f7e8`.

Use cargo xtask bench with the existing querybrew conf/clickbench-local.json and conf/tpch-sf10.json workloads. Derived configurations select BrewDB alone and supply binary/output paths; compiled comparisons additionally request engine=compiled and qc_tier=direct. Workload, native data, 40 threads, 3 warmups and 10 repetitions stay fixed. Candidate default runs use cargo xtask bench --config <configuration> default; baseline and compiled runs invoke the same benchmark.py runner directly. All configurations, commands, raw CSVs and before/after database hashes are retained in the artifact directory. Compiled labels describe the requested mode and retain existing admission fallback.

## Complete suite results

All 43 ClickBench and 22 TPC-H SF10 queries succeed on both sides in both modes. The values below sum per-query server-reported median milliseconds; they are not suite wall times. Per-query medians, inclusive-quartile IQRs and every positive delta remain in per-query-comparison.csv and summary.json. Client samples remain in the raw CSVs.

| Requested mode | Suite | Baseline sum ms | Candidate sum ms | Change |
| --- | --- | ---: | ---: | ---: |
| default | clickbench | 2840.8245 | 2876.6970 | +1.263% |
| default | tpch | 781.6900 | 801.3075 | +2.510% |
| compiled | clickbench | 26747.6365 | 26813.5000 | +0.246% |
| compiled | tpch | 1877.6820 | 1927.3550 | +2.645% |

## Original-prefix controls

Main results warrant checking default TPC-H15 (+18.4500 ms/+56.67%), compiled TPC-H7 (+36.4860 ms/+12.87%) and ClickBench slow queries. After the complete suite measurements, unchanged binaries run candidate/baseline/candidate controls sequentially. Each uses the original query prefix through the last selected query, with the same native data, 40 threads, 3 warmups and 10 repetitions. Prefixes are default ClickBench0-32 and TPC-H1-15, then compiled TPC-H1-15 and ClickBench0-32. Later selected queries do not alter an earlier query's repetitions: querybrew finishes one query's warmups and timed repetitions before proceeding to the next.

| Mode/suite/query | Baseline ms [IQR] | Candidate 1 ms [IQR] | Candidate 2 ms [IQR] | Changes |
| --- | ---: | ---: | ---: | ---: |
| default/clickbench/7.sql | 7.8690 [2.1000] | 9.3370 [2.8658] | 7.8565 [2.2395] | +18.655% / -0.159% |
| default/clickbench/20.sql | 153.4810 [3.8312] | 150.2665 [6.3857] | 155.4085 [7.1898] | -2.094% / +1.256% |
| default/clickbench/28.sql | 767.4795 [10.9410] | 772.3155 [11.4087] | 775.0745 [16.2230] | +0.630% / +0.990% |
| default/clickbench/32.sql | 391.6180 [12.1418] | 375.8035 [30.5835] | 389.3180 [11.4470] | -4.038% / -0.587% |
| default/tpch/15.sql | 28.9550 [1.8270] | 28.9935 [6.0750] | 28.7490 [2.0535] | +0.133% / -0.711% |
| compiled/tpch/5.sql | 586.9830 [9.2317] | 605.8005 [15.7065] | 604.6975 [30.3750] | +3.206% / +3.018% |
| compiled/tpch/7.sql | 288.3250 [2.3102] | 286.9345 [2.3272] | 285.6290 [2.8420] | -0.482% / -0.935% |
| compiled/tpch/15.sql | 28.2600 [1.9525] | 29.1515 [2.7490] | 29.5675 [1.8225] | +3.155% / +4.627% |
| compiled/clickbench/18.sql | 971.1255 [9.2577] | 976.4640 [7.0098] | 974.6515 [5.7975] | +0.550% / +0.363% |
| compiled/clickbench/20.sql | 540.7215 [6.4390] | 553.9805 [4.7635] | 552.6460 [2.4117] | +2.452% / +2.205% |
| compiled/clickbench/21.sql | 749.9175 [5.6672] | 760.5365 [4.7310] | 761.2215 [5.5450] | +1.416% / +1.507% |
| compiled/clickbench/32.sql | 873.7700 [27.8405] | 863.2490 [68.6223] | 889.7640 [69.3288] | -1.204% / +1.830% |

The large default TPC-H15 and compiled TPC-H7 changes do not recur in both controls. Compiled ClickBench32 changes sign. Positive residuals remain in default ClickBench28, compiled ClickBench18/20/21 and compiled TPC-H5/15; they are not erased by suite totals or IQR overlap. No runtime code was changed between the main comparison and controls.

## q5 diagnostics and identical-binary control

The existing perf.py doctor confirms counters are available. perf.py record captures q5 for baseline and candidate sequentially, followed by perf.py report. Commands, event availability, raw data, execution counts and HTML reports are under q5-profile/. The diagnostic uses privileged isolated warm q5 rather than the ordinary original-prefix run; its wall times are not an acceptance benchmark. Each cycles/instructions round completes five executions, and the table normalizes counts per execution.

| Event | Baseline per execution | Candidate per execution | Change |
| --- | ---: | ---: | ---: |
| instructions | 2155149948.4 | 2151047325.2 | -0.1904% |
| cycles | 2692426217.8 | 2759702688.4 | +2.4987% |
| branches | 343549653.2 | 340961957.8 | -0.7532% |
| branch-misses | 5992466.6 | 6006758.6 | +0.2385% |

Resolved hotspots remain compiled JoinTable::finish/append, packed vector reads and sideways-domain filtering. No additional retired-instruction work is identified by this diagnostic. Both samples meet the configured 200-sample minimum, but roughly half the samples remain unresolved, and engine counts include gaps between repeated queries. These limits prevent a claim that the precise cause of the cycle difference has been established.

An independent ordinary-user A/A run uses exactly the baseline binary in all three roles, with the original q1-q5 prefix and unchanged sampling settings. All config paths and binary hashes are verified. Its q5 median/IQR values are:

| Identical baseline process | Median ms | IQR ms |
| --- | ---: | ---: |
| 1 | 605.8695 | 46.5733 |
| 2 | 717.4895 | 64.1430 |
| 3 | 620.5085 | 13.3463 |

This demonstrates material process-to-process variation on the machine, larger than the observed q5 candidate residual. It does not prove zero regression or eliminate the positive controls. The available evidence does not establish additional expression-evaluation work or a specific bottleneck to fix. The extraction remains unchanged, and performance acceptance is left for review with the residuals and measurement limits visible.

## Validation and artifacts

The full local gate passes 7,772 tests, with zero failures and 3 original ignored measurements, including actual Rust1.88 and corpus7/7. The corpus links the candidate brew library at opt-level2 with debug assertions; the generated parser retains debug1. Candidate shell identity, Cargo artifact inventory and source hashes are recorded under target/r10a-bound-expressions/. The initial workspace attempt stopped on ignored development-draft prose; the complete successful gate uses a committed Git archive and excludes unrelated user edits, with no checks disabled.

Main results and all controls are under target/querybrew/r10a-bound-expressions/. summary.json, per-query-comparison.csv, controls/summary.json, compiled-controls/summary.json, compiled-cb-controls/summary.json, q5-profile/counter-comparison.json and aa-controls/summary.json retain the evidence above. Existing runner inputs and benchmark data are preserved. Remote CI has no configured environment and remains user-waived and unverified.
