# Shared function contracts

## Scope and reproduction

R11 unifies function declarations, arity/alias registration, result-field inference and borrowed execution arguments. It moves reusable expression evaluation/property traversal below Plan and removes optimizer's production dependency on binder. Native computation loops, inline aggregate state, Vector representations and compiled helper ABI remain unchanged. The richer callbacks change release code, so both modes receive full measurements.

The target merge base is `55ded06dfa784f5b475c89acd20d3a4294b9738a`. Its retained release build is runtime `304e3924e98db2c19cfead4fbb19cad8548683aa`; the only differences to that target are the maintained ownership/performance Markdown files. The measured candidate is `f852c517807604accb3fe0f682d58a157130007b`, frozen from Git with no uncommitted inputs. Exact file, binary and runner identities are recorded in target/r11-function-contracts/candidate-source.json and target/querybrew/r11-function-contracts/binaries.json.

Baseline SHA256: `ce79c67fc2931b0bdbb726bec9b58cb13b497b75effe314ece35b61b51d3f7e8`.

Candidate SHA256: `9364f6ca708ecae168c5a46218cfb2c4d9978b47a8d9d6a3eae6f62e749edaed`.

Use the existing querybrew conf/clickbench-local.json and conf/tpch-sf10.json workloads: ClickBench43, TPC-H SF10 22, native data, 40 threads, 3 warmups and 10 repetitions. Derived configs select BrewDB and explicit binary/output paths; compiled configs request engine=compiled and qc_tier=direct with existing admission fallback. Candidate default measurements run cargo xtask bench --config <configuration> default. The baseline and compiled measurements invoke the same benchmark.py runner directly. Builds and measurements are sequential on the same machine. Configs, commands, samples and before/after database hashes are retained under target/querybrew/r11-function-contracts/.

## Complete comparison

All 260 query records succeed: 43+22 queries on both sides in both requested modes. Values sum per-query server median milliseconds, rather than suite wall time. Every per-query median, inclusive-quartile IQR, positive delta and client sample remains in summary.json, per-query-comparison.csv and the raw CSVs.

| Requested mode | Suite | Baseline sum ms | Candidate sum ms | Change |
| --- | --- | ---: | ---: | ---: |
| default | clickbench | 2779.3550 | 2807.0245 | +0.996% |
| default | tpch | 760.3230 | 760.6810 | +0.047% |
| compiled | clickbench | 25514.8210 | 25856.3380 | +1.339% |
| compiled | tpch | 1840.6430 | 1870.8850 | +1.643% |

## Reverse controls

Main measurements show default TPC-H22 +8.38%, compiled TPC-H7 +7.59%, small compiled ClickBench changes, and a positive default ClickBench40 residual. After all main measurements, unchanged binaries run candidate/baseline/candidate controls. Default controls retain the original prefixes ClickBench0-40 and TPC-H1-22. Compiled controls select TPC-H7 and ClickBench2/3/4/13/27 in isolation, each with the same per-query 3 warmups and 10 samples. The slow compiled ClickBench28 then runs candidate/baseline in reverse main order with those same warmups/samples. Isolated compiled controls differ from the main preceding-query context; they do not erase the main results.

| Mode/suite/query | Baseline ms [IQR] | Candidate ms [IQR] | Changes |
| --- | ---: | ---: | ---: |
| default/clickbench/40.sql | 17.1100 [2.0390] | 19.9725 [1.1415] / 18.7205 [1.2637] | +16.730% / +9.413% |
| default/tpch/22.sql | 9.1825 [0.7792] | 8.9610 [0.4067] / 8.9420 [0.8178] | -2.412% / -2.619% |
| compiled/tpch/7.sql | 295.3285 [6.6912] | 280.0235 [3.5365] / 290.9980 [1.8245] | -5.182% / -1.466% |
| compiled/clickbench/2.sql | 0.0970 [0.0115] | 0.0905 [0.0120] / 0.0870 [0.0107] | -6.701% / -10.309% |
| compiled/clickbench/3.sql | 0.0670 [0.0035] | 0.0660 [0.0038] / 0.0645 [0.0025] | -1.493% / -3.731% |
| compiled/clickbench/4.sql | 0.1145 [0.0155] | 0.1175 [0.0163] / 0.1240 [0.0147] | +2.620% / +8.297% |
| compiled/clickbench/13.sql | 648.7415 [10.5492] | 655.4810 [3.8743] / 647.6790 [3.0587] | +1.039% / -0.164% |
| compiled/clickbench/27.sql | 479.9060 [4.4325] | 464.0150 [3.4090] / 477.2070 [4.6283] | -3.311% / -0.562% |
| compiled/clickbench-q28/28.sql | 17413.9425 [98.1872] | 17469.5445 [68.9205] | +0.319% |

The large TPC-H7/22 increases and compiled ClickBench2/3/27 increases do not recur in the reverse controls. Compiled ClickBench28 narrows from +1.60% to +0.32%. Positive residuals remain, especially default ClickBench40; neither suite totals nor overlapping IQRs establish zero regression.

## ClickBench40 diagnosis and identical-binary control

The existing perf.py doctor, record and report commands run sequentially after ordinary controls. Both profiles exceed the configured 200-sample minimum. The diagnostic uses privileged isolated warm ClickBench40 in vectorized/default mode, rather than the ordinary original-prefix condition. It includes engine work between repeated query requests, so its wall times are not acceptance benchmarks. Counter totals are normalized by each round's actual successful execution count.

| Event | Baseline per execution | Candidate per execution | Change |
| --- | ---: | ---: | ---: |
| instructions | 155958789.569 | 155994637.266 | +0.0230% |
| cycles | 82792993.308 | 81716025.656 | -1.3008% |
| branches | 26669911.470 | 26599594.106 | -0.2637% |
| branch-misses | 517268.136 | 523772.833 | +1.2575% |

Resolved hotspots on both sides remain native Table::probe_at/insert, Aggregate::fold/fold_slots and signed vector reads. The available diagnostic identifies no additional retired-instruction work or new function-evaluation hotspot. The baseline has 406 samples with 31 unresolved; candidate has 432 with 52 unresolved. Client gaps exceed half of the profile interval. These limits prevent a precise causal claim about the ordinary timing residual.

The first direct candidate perf attempt retained xtask's unresolved BREW_BINARY placeholder and did not execute a candidate recording. The explicit verified candidate binary fixes that diagnostic config; failed artifacts are retained under target/r11-function-contracts/attempts/profile-placeholder/. Successful profiles and the comparison report are under cb40-profile/. No engine or system settings change between measurements.

A separate ordinary-user A/A control uses exactly the baseline binary in all three process roles, preserving the original ClickBench0-40 prefix and configured sampling. Each run's config and binary identity are verified. Its selected ClickBench40 values are:

| Identical baseline process | Median ms | IQR ms |
| --- | ---: | ---: |
| 1 | 19.8000 | 1.0705 |
| 2 | 19.5270 | 1.6615 |
| 3 | 17.6285 | 2.8295 |

This establishes process-to-process variation of the same order as the observed residual. It does not prove zero regression or eliminate the positive candidate controls. No runtime patch is made to unrelated native loops without an identified bottleneck. The final implementation keeps borrowed stack metadata and the existing native/compiled computation, and leaves the remaining performance acceptance to review with all residuals visible.

## Validation and artifacts

The full local gate passes 7,777 tests with zero failures and 3 existing ignored measurements, including actual Rust1.88 and corpus7/7. The external harness links this candidate's brew library at opt-level2 with debug assertions and the generated parser at debug1, and uses this candidate's shell. Source hashes, exact environments, exit codes, test counts and fresh Cargo linkage evidence are under target/r11-function-contracts/. Unrelated user documentation and the harness lock remain unchanged.

Main and reverse results, all positive per-query differences, identical-binary controls and PMU/hotspot evidence remain under target/querybrew/r11-function-contracts/. Important files are summary.json, per-query-comparison.csv, controls/summary.json, aa-controls/summary.json and cb40-profile/{counter-comparison.json,hotspot-comparison.json,report}. Remote CI remains user-waived and unverified; local validation does not replace it.
