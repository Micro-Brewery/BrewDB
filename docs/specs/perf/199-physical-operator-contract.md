# 199. Common physical operator contract

## The problem

R20A stores physical Scan/Filter/Project in a closed enum, with central validation, EXPLAIN and lowering matches. New nodes require editing these dispatchers, and there is no common input/expression replacement contract. R20A1 introduces that contract while retaining existing execution algorithms. Its risks are extra planning allocation, preparation dispatch cost and release code-layout changes.

## The change

PhysicalOperator supplies inputs, schema, provided properties, expression roots, validation and replacements. Scan, Filter and Project implement it separately. PhysicalPlan retains topology indices and Arc-shared immutable descriptions. Input replacements rebind slots; changed pushed predicates invalidate old pruning proofs. ExpressionBinder is a narrow coarse-stage adapter over the original ExprAccess owner, not another expression arena or evaluator.

The vectorized backend checks the entire fragment against concrete-type preparation registrations before creating runtime scans, then prepares the original operators. New trait and registry calls occur per node during planning/preparation, not per row. Tests register a new TakeFirst node using the existing Limit stream and prepare the same plan twice with independent state. Missing registration is rejected before scan preparation. Public extension assembly remains R21; common compiled consumption remains R22.

## Reproduction and identities

Baseline merge base: `73fecdd40944a4ebaf484e688d60216daf8f22ea`. Its release bytes were built from `b166f2bdb32a6df24911e46bb47408863aa557ef`; the recorded diff to the merge base contains only maintained Markdown. Measured candidate runtime: `a275163e0f42ea35e22c48f599c0d35d63976145`. The Git archive and per-file hashes are recorded in target/r20a1-physical-operator/candidate-source.json. User edits and ignored development drafts are excluded.

| Binary | SHA256 | Bytes |
| --- | --- | ---: |
| baseline | `f28679e373dd5d6dbb044c990e37ee26e1434df7eaf2b1becd4bf4f811eceac1` | 39018680 |
| candidate | `221536d700cb4f14a0d13ca8ebc475a2aa2ad863da4393dec366ab05d1fcf09c` | 39198288 |

Both sides run sequentially on the same machine and native data, with release x86-64-v3 and branch alignment retained. Existing configurations include all 43 ClickBench and 22 TPC-H SF10 queries, 40 workers, 3 warmups and 10 repetitions. Compiled requests use engine=compiled and qc_tier=direct with existing fallback.

Candidate vectorized suites use cargo xtask bench --config <configuration> default. Explicit configurations preserve the clickbench-local.json and tpch-sf10.json workloads, including SF10. Baseline and compiled suites invoke the same benchmark.py runner directly. Exact commands, environments, resolved configurations, binary hashes and before/after database identities are retained; no slow query is excluded.

## Main results

These sums use per-query server-time medians in milliseconds, not sums of means. All 260 side/mode/query records succeed, with ten samples and IQRs for every paired query.

| Requested mode | Suite | Baseline ms | Candidate ms | Change |
| --- | --- | ---: | ---: | ---: |
| default | clickbench | 2828.0910 | 2853.6445 | +0.904% |
| default | tpch | 777.7235 | 777.3250 | -0.051% |
| compiled | clickbench | 26075.0020 | 25986.9210 | -0.338% |
| compiled | tpch | 1899.3790 | 1872.2720 | -1.427% |

Positive rows remain reported: vectorized ClickBench q36 rises 13.8335 to 17.4420 ms (+26.09%), q20 adds 7.6035 ms, and TPC-H q15 adds 1.7760 ms. Compiled-request ClickBench q13 adds 11.9185 ms, and TPC-H q15 adds 1.7090 ms. These are investigation signals, not cancelled out by suite totals.

## Ordinary-user timing controls

After all main measurements and the separate metrics pass, C/B/C runs retain the full original vectorized suites and the original compiled prefixes through ClickBench 13 and TPC-H 15. Worker count, warmups and repetitions remain unchanged. No runtime source changes during controls or profiles.

| Requested mode / query | Baseline median / IQR ms | First candidate median / IQR ms | Second candidate median / IQR ms |
| --- | ---: | ---: | ---: |
| default clickbench / 14.sql | 63.7050 / 1.4227 | 62.9990 / 1.8678 | 64.2235 / 2.1175 |
| default clickbench / 18.sql | 329.6145 / 7.4185 | 323.0225 / 2.7643 | 326.4465 / 9.6977 |
| default clickbench / 20.sql | 158.6670 / 4.0012 | 152.6075 / 4.2285 | 153.7305 / 3.4895 |
| default clickbench / 36.sql | 14.6065 / 2.5860 | 13.4250 / 1.2005 | 16.2510 / 5.1732 |
| default tpch / 15.sql | 28.9095 / 2.6323 | 28.5465 / 1.6375 | 28.5245 / 1.6173 |
| default tpch / 22.sql | 9.2240 / 1.2537 | 9.9375 / 1.0663 | 8.7595 / 0.7162 |
| compiled clickbench-prefix-through-13 / 13.sql | 679.5910 / 11.4580 | 683.3785 / 6.9328 | 685.1360 / 6.2463 |
| compiled tpch-prefix-through-15 / 15.sql | 27.2870 / 1.2868 | 28.6470 / 1.7613 | 28.4250 / 1.8090 |

Vectorized q14/q18/q20/q15 increases do not consistently reproduce, and q22 changes direction. Compiled-request q13 remains +0.557%/+0.816% against wider IQRs. Compiled-request q15 remains +4.984%/+4.170% in prefix controls; metrics identify this query as vectorized fallback on both sides. q36 changes direction in full-suite controls, but both candidates in the first isolated check are about 2.4 ms slower than their adjacent baseline. This signal requires the additional evidence below.

## Profiling and independent checks

The existing perf.py doctor, record and report commands profile the exact release binaries sequentially after ordinary controls. Profiles use isolated warm queries, 40 workers, 3-second windows, a 200-sample minimum and 99 Hz sampling. q36 is vectorized; TPC-H q15 requests compiled/direct and retains its vectorized fallback. Privileged isolated profiles differ from ordinary full-suite conditions and include engine work during client gaps. Profile wall times are not latency acceptance samples. No kernel settings change.

### Vectorized ClickBench q36

| Counter per successful execution | Baseline | Candidate | Change |
| --- | ---: | ---: | ---: |
| instructions | 195513559.857 | 195598905.589 | +0.044% |
| cycles | 88572528.986 | 92672915.137 | +4.629% |
| task-clock | 62.658 | 60.656 | -3.195% |
| cache-misses | 413437.338 | 375578.521 | -9.157% |
| page-faults | 127.987 | 195.711 | +52.915% |

Sample counts are 515/476; both exceed the minimum and complete without profile errors. Unresolved sample counts are 63/70, limiting attribution.

| Side | Leading sampled functions |
| --- | --- |
| baseline | core::slice::sort::unstable::quicksort (brew_storage) (23.11%); brew_functions_common::compare::narrowed (10.87%); brew_exec::group::Aggregate::finalize (9.13%); brew_exec::blocks::Blocks::push (6.99%) |
| candidate | core::slice::sort::unstable::quicksort (brew_storage) (26.26%); brew_functions_common::compare::narrowed (9.45%); brew_exec::group::Aggregate::finalize (6.51%); brew_exec::blocks::Blocks::push (6.09%) |

### Compiled-request TPC-H q15, actual vectorized

| Counter per successful execution | Baseline | Candidate | Change |
| --- | ---: | ---: | ---: |
| instructions | 770562852.300 | 765475150.077 | -0.660% |
| cycles | 1312659412.180 | 1312841237.288 | +0.014% |
| task-clock | 678.975 | 671.122 | -1.157% |
| cache-misses | 12865365.192 | 12880520.315 | +0.118% |
| page-faults | 6484.264 | 5016.865 | -22.630% |

Sample counts are 3,968/4,015; both exceed the minimum and complete without profile errors. Unresolved sample counts are 800/850, limiting attribution.

| Side | Leading sampled functions |
| --- | --- |
| baseline | brew_exec::group::Aggregate::sink (25.68%); brew_vector::vector::Packed::values_at / Vector::unpacked_at (17.41%); brew_vector::lanes::within_words (6.20%); brew_exec::pairs::in_parallel / group_ranged::Exchange::merge (4.18%) |
| candidate | brew_exec::group::Aggregate::sink (25.31%); brew_vector::vector::Packed::values_at / Vector::unpacked_at (16.91%); brew_vector::lanes::within_words (6.82%); brew_exec::pairs::in_parallel / group_ranged::Exchange::merge (3.99%) |

q36 instructions change +0.044%, cycles +4.629%, and task-clock -3.195%; the main hotspots remain sorting, prepared comparison and aggregation. q15 instructions change -0.660%, cycles +0.014%, and task-clock -1.157%. The new planning/registry layer is not a leading sampled hotspot. These profiles do not identify extra execution work or establish the cause of the wall-time signals. The q36 increase in page faults is retained as evidence, without asserting causation.

A separate ordinary-user isolated C/B/C runs after both profiles, retaining the same binaries, workers, warmups and repetitions. It is an independent latency check under conditions closer to profiling, not a replacement for full suites.

| Requested mode / isolated query | Baseline median / IQR ms | First candidate median / IQR ms | Second candidate median / IQR ms |
| --- | ---: | ---: | ---: |
| default clickbench / 36.sql | 9.2305 / 2.4168 | 11.6235 / 0.3432 | 11.6105 / 2.5483 |
| compiled tpch / 15.sql | 27.5200 / 0.3055 | 27.3995 / 1.5190 | 26.1240 / 1.3565 |

The isolated q36 C/B/C still shows +25.925%/+25.784%, so three additional identical-baseline processes and three identical-candidate processes measure process variability. All retain original per-query sampling and use unchanged binaries.

| Same-binary condition | Process | q36 median ms | IQR ms |
| --- | ---: | ---: | ---: |
| baseline | 1 | 10.4280 | 2.9320 |
| baseline | 2 | 11.2945 | 2.7052 |
| baseline | 3 | 10.8775 | 2.6490 |
| candidate | 1 | 11.6765 | 0.4262 |
| candidate | 2 | 11.0380 | 1.4775 |
| candidate | 3 | 10.8120 | 2.3688 |

Identical-baseline medians span 10.4280-11.2945 ms, and identical-candidate medians 10.8120-11.6765 ms, with overlapping IQRs. The independent q15 candidates are -0.438%/-5.073% against their adjacent baseline. Thus the original 26% q36 and q15 increases are not stable across all conditions. Their causes remain unproven; all original positive differences, including the first isolated q36 increase, remain part of the record. No performance-specific runtime tweak, exclusion or arbitrary tolerance was used. Performance acceptance is pending user review.

A separate single-pass metrics capture also reports the same q36 plan, 18 scan-pipeline instances, 671,505 input rows, 283 parts read and 26,974 pruned parts on both sides. Cold/single-pass timing differs from repeated warm benchmarks and does not establish latency equivalence.

## Actual paths and resources

The independent readonly CLI --metrics capture produces 260 documents with the same worker and memory settings. There are zero per-query backend/tier changes: compiled requests use direct on the same 32/43 ClickBench and 6/22 TPC-H queries, with identical fallback sets. Single-pass CPU, RSS and preparation totals are diagnostics, not repeated latency results; zero I/O counters do not prove absence of I/O.

| Requested mode / suite | Side | Peak RSS MiB | Max reported accounted MiB | CPU sum s | Physical/build wall sum ms |
| --- | --- | ---: | ---: | ---: | ---: |
| vectorized / clickbench | baseline | 15821.02 | 2602.70 | 91.0748 | 36.6717 |
| vectorized / tpch | baseline | 6553.61 | 366.33 | 25.0241 | 6.8932 |
| compiled / clickbench | baseline | 26919.76 | 0.02 | 28.7644 | 33.7628 |
| compiled / tpch | baseline | 6613.82 | 366.50 | 17.2458 | 14.3081 |
| vectorized / clickbench | candidate | 15833.53 | 2597.59 | 90.2390 | 35.5112 |
| vectorized / tpch | candidate | 6593.74 | 366.48 | 25.4182 | 7.1250 |
| compiled / clickbench | candidate | 26924.14 | 0.02 | 28.6712 | 34.7379 |
| compiled / tpch | candidate | 6629.78 | 372.42 | 17.0108 | 14.1486 |

## Validation and artifacts

The complete cargo xtask ci --full gate passes with 7,793 passed / 0 failed / 3 existing ignored tests. It includes strict Clippy, documentation, Rust 1.88 and compatibility corpus 7/7. Artifact provenance verifies this candidate's library, physical crates and shell, retaining engine opt-level=2/debug assertions and parser debug=1. Final maintained documentation is validated separately and must preserve the measured release bytes.

Remote CI remains user-waived and unverified. Complete local correctness and measurements do not replace user performance acceptance.

- target/r20a1-physical-operator/: focused/full-gate logs, immutable source archive/hashes, library/shell provenance, protected inputs and final documentation validation.
- target/querybrew/r20a1-physical-operator/: raw results, binary/data/configuration identities and the complete 130-pair median/IQR table.
- timing-controls/ and compiled-controls/: ordinary full-suite and original-prefix C/B/C samples and process resources.
- q36-profile/ and q15-compiled-profile/: doctor, record, report, PMU counters, call stacks and normalized evidence.
- isolated-controls/ and same-binary-controls/: independent post-profile checks and same-binary fresh-process controls.
- execution-metrics/: actual backends, operator counts, concurrency, memory, CPU and preparation phases.

## Per-query medians and IQRs

### default: clickbench

| Query | Baseline median ms | IQR ms | Candidate median ms | IQR ms | Change |
| --- | ---: | ---: | ---: | ---: | ---: |
| 0.sql | 0.0190 | 0.0018 | 0.0175 | 0.0017 | -7.89% |
| 1.sql | 0.1005 | 0.0065 | 0.1100 | 0.0068 | +9.45% |
| 2.sql | 0.0915 | 0.0073 | 0.0865 | 0.0047 | -5.46% |
| 3.sql | 0.0690 | 0.0100 | 0.0670 | 0.0092 | -2.90% |
| 4.sql | 0.1145 | 0.0047 | 0.1060 | 0.0018 | -7.42% |
| 5.sql | 0.2465 | 0.0112 | 0.2290 | 0.0092 | -7.10% |
| 6.sql | 0.2725 | 0.0103 | 0.2575 | 0.0130 | -5.50% |
| 7.sql | 7.8395 | 2.1358 | 8.2820 | 2.8525 | +5.64% |
| 8.sql | 108.2630 | 1.3392 | 107.7810 | 1.4127 | -0.45% |
| 9.sql | 134.1130 | 0.7298 | 135.1910 | 0.8577 | +0.80% |
| 10.sql | 40.4755 | 0.3135 | 40.3555 | 1.1005 | -0.30% |
| 11.sql | 42.1760 | 0.8158 | 43.6730 | 1.8885 | +3.55% |
| 12.sql | 25.9430 | 1.6378 | 26.7615 | 5.3835 | +3.15% |
| 13.sql | 69.2055 | 2.3820 | 69.0015 | 0.4167 | -0.29% |
| 14.sql | 62.4410 | 1.1523 | 64.3285 | 1.5152 | +3.02% |
| 15.sql | 0.5515 | 0.0077 | 0.5670 | 0.5865 | +2.81% |
| 16.sql | 136.1620 | 1.4335 | 135.7375 | 1.1345 | -0.31% |
| 17.sql | 8.5125 | 0.6475 | 8.0745 | 0.2983 | -5.15% |
| 18.sql | 317.7815 | 4.1697 | 321.6625 | 5.5205 | +1.22% |
| 19.sql | 1.6270 | 0.2337 | 1.9965 | 0.4517 | +22.71% |
| 20.sql | 146.0450 | 5.0258 | 153.6485 | 6.5312 | +5.21% |
| 21.sql | 151.5695 | 2.3877 | 152.1210 | 4.2227 | +0.36% |
| 22.sql | 56.3240 | 1.6277 | 57.1390 | 0.6998 | +1.45% |
| 23.sql | 30.7855 | 4.6130 | 32.6390 | 0.8768 | +6.02% |
| 24.sql | 10.6965 | 0.2405 | 11.0525 | 0.5787 | +3.33% |
| 25.sql | 45.4805 | 2.6515 | 44.0025 | 1.3197 | -3.25% |
| 26.sql | 11.6330 | 0.3740 | 12.0280 | 0.8087 | +3.40% |
| 27.sql | 26.6110 | 0.3742 | 26.8320 | 0.1748 | +0.83% |
| 28.sql | 761.8685 | 24.9597 | 760.4285 | 14.1928 | -0.19% |
| 29.sql | 3.1275 | 0.1025 | 3.0580 | 0.1070 | -2.22% |
| 30.sql | 68.7070 | 0.4283 | 68.8385 | 0.9180 | +0.19% |
| 31.sql | 71.9800 | 0.4707 | 72.5620 | 0.7020 | +0.81% |
| 32.sql | 381.4715 | 22.6305 | 383.5600 | 14.0717 | +0.55% |
| 33.sql | 0.7470 | 0.2027 | 0.7675 | 0.3253 | +2.74% |
| 34.sql | 0.5080 | 0.0258 | 0.5285 | 0.0065 | +4.04% |
| 35.sql | 0.6235 | 0.0080 | 0.6370 | 0.0128 | +2.17% |
| 36.sql | 13.8335 | 0.9802 | 17.4420 | 3.6035 | +26.09% |
| 37.sql | 14.2135 | 0.1895 | 14.3200 | 0.4133 | +0.75% |
| 38.sql | 4.7810 | 0.1340 | 4.8255 | 0.1520 | +0.93% |
| 39.sql | 32.8800 | 4.9225 | 32.0635 | 2.7162 | -2.48% |
| 40.sql | 18.3260 | 2.8015 | 19.8505 | 0.8663 | +8.32% |
| 41.sql | 13.4905 | 0.7700 | 14.4400 | 1.0367 | +7.04% |
| 42.sql | 6.3840 | 0.8870 | 6.5750 | 0.5497 | +2.99% |

### default: tpch

| Query | Baseline median ms | IQR ms | Candidate median ms | IQR ms | Change |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1.sql | 24.4005 | 0.5158 | 24.0525 | 0.4227 | -1.43% |
| 2.sql | 15.8925 | 1.0505 | 15.6965 | 0.9728 | -1.23% |
| 3.sql | 45.4940 | 0.6348 | 45.3910 | 1.4758 | -0.23% |
| 4.sql | 9.8360 | 0.1013 | 9.8860 | 0.0978 | +0.51% |
| 5.sql | 71.0090 | 0.9912 | 70.5460 | 1.2752 | -0.65% |
| 6.sql | 10.3010 | 0.3058 | 10.1685 | 0.2390 | -1.29% |
| 7.sql | 43.1165 | 2.9730 | 42.9280 | 4.0910 | -0.44% |
| 8.sql | 25.7320 | 0.8305 | 25.1670 | 0.5350 | -2.20% |
| 9.sql | 109.3450 | 1.8990 | 107.5465 | 1.0975 | -1.64% |
| 10.sql | 65.2985 | 1.3112 | 64.7600 | 0.4343 | -0.82% |
| 11.sql | 8.3325 | 0.2290 | 8.2240 | 0.2338 | -1.30% |
| 12.sql | 15.5635 | 0.1568 | 15.5550 | 0.2488 | -0.05% |
| 13.sql | 60.4275 | 1.4305 | 60.7050 | 1.0728 | +0.46% |
| 14.sql | 9.1405 | 0.2308 | 9.1015 | 0.2467 | -0.43% |
| 15.sql | 28.3135 | 1.0775 | 30.0895 | 1.6537 | +6.27% |
| 16.sql | 67.8890 | 0.9843 | 67.7125 | 1.6490 | -0.26% |
| 17.sql | 22.1965 | 0.6872 | 22.3865 | 1.4955 | +0.86% |
| 18.sql | 42.1915 | 1.2542 | 42.5555 | 0.9180 | +0.86% |
| 19.sql | 18.2945 | 0.6398 | 18.4260 | 0.4670 | +0.72% |
| 20.sql | 32.1815 | 0.8438 | 32.8640 | 0.8660 | +2.12% |
| 21.sql | 44.3925 | 0.6475 | 44.2465 | 0.4288 | -0.33% |
| 22.sql | 8.3755 | 0.3853 | 9.3170 | 1.3450 | +11.24% |

### compiled: clickbench

| Query | Baseline median ms | IQR ms | Candidate median ms | IQR ms | Change |
| --- | ---: | ---: | ---: | ---: | ---: |
| 0.sql | 0.0190 | 0.0010 | 0.0185 | 0.0010 | -2.63% |
| 1.sql | 0.1065 | 0.0072 | 0.0985 | 0.0025 | -7.51% |
| 2.sql | 0.0875 | 0.0060 | 0.0920 | 0.0118 | +5.14% |
| 3.sql | 0.0670 | 0.0045 | 0.0665 | 0.0043 | -0.75% |
| 4.sql | 0.1160 | 0.0090 | 0.1070 | 0.0078 | -7.76% |
| 5.sql | 0.2370 | 0.0095 | 0.2370 | 0.0125 | +0.00% |
| 6.sql | 0.3190 | 0.0153 | 0.3115 | 0.0185 | -2.35% |
| 7.sql | 12.8635 | 0.0457 | 13.1795 | 0.0782 | +2.46% |
| 8.sql | 206.5385 | 6.7998 | 205.2995 | 2.9790 | -0.60% |
| 9.sql | 215.1165 | 1.7250 | 212.7205 | 8.2692 | -1.11% |
| 10.sql | 30.2870 | 0.2380 | 30.0645 | 0.5550 | -0.73% |
| 11.sql | 32.7520 | 0.6635 | 32.2990 | 0.8215 | -1.38% |
| 12.sql | 435.9350 | 4.6643 | 432.8720 | 4.4847 | -0.70% |
| 13.sql | 676.2980 | 5.0462 | 688.2165 | 7.2505 | +1.76% |
| 14.sql | 451.8410 | 8.2375 | 445.9860 | 6.2903 | -1.30% |
| 15.sql | 0.5630 | 0.3800 | 0.5510 | 0.0113 | -2.13% |
| 16.sql | 625.3210 | 7.5790 | 610.0220 | 5.7980 | -2.45% |
| 17.sql | 8.1735 | 0.4905 | 7.7365 | 0.1007 | -5.35% |
| 18.sql | 963.2590 | 6.8765 | 953.5435 | 4.5597 | -1.01% |
| 19.sql | 1.7915 | 0.2905 | 1.3730 | 0.0877 | -23.36% |
| 20.sql | 525.8715 | 4.3652 | 527.0560 | 2.2330 | +0.23% |
| 21.sql | 732.7965 | 3.3820 | 728.4335 | 6.6352 | -0.60% |
| 22.sql | 1369.5220 | 9.9190 | 1359.3705 | 5.1490 | -0.74% |
| 23.sql | 49.7540 | 1.7897 | 49.0660 | 1.2507 | -1.38% |
| 24.sql | 17.9690 | 0.7855 | 18.1680 | 1.6717 | +1.11% |
| 25.sql | 217.3310 | 2.8105 | 215.0155 | 7.0312 | -1.07% |
| 26.sql | 18.2570 | 0.3962 | 18.8475 | 0.9845 | +3.23% |
| 27.sql | 515.4830 | 3.0005 | 511.8380 | 4.2900 | -0.71% |
| 28.sql | 17428.5115 | 45.4200 | 17423.7040 | 68.5065 | -0.03% |
| 29.sql | 3.0855 | 0.0575 | 3.0560 | 0.0325 | -0.96% |
| 30.sql | 261.1935 | 3.1900 | 260.4455 | 2.2423 | -0.29% |
| 31.sql | 276.1600 | 1.0518 | 275.6750 | 1.6287 | -0.18% |
| 32.sql | 871.6625 | 50.4900 | 837.9200 | 95.1858 | -3.87% |
| 33.sql | 0.4925 | 0.0358 | 0.5145 | 0.0248 | +4.47% |
| 34.sql | 0.5140 | 0.0290 | 0.5300 | 0.0120 | +3.11% |
| 35.sql | 0.6180 | 0.0210 | 0.6195 | 0.0083 | +0.24% |
| 36.sql | 21.5595 | 3.4075 | 19.7710 | 2.6622 | -8.30% |
| 37.sql | 13.5280 | 0.8563 | 14.1490 | 4.5575 | +4.59% |
| 38.sql | 15.0040 | 2.1730 | 13.5880 | 1.7722 | -9.44% |
| 39.sql | 50.6140 | 3.1627 | 51.2890 | 2.8315 | +1.33% |
| 40.sql | 7.4590 | 0.9588 | 7.1655 | 0.8215 | -3.93% |
| 41.sql | 8.0530 | 0.1865 | 8.1475 | 0.5382 | +1.17% |
| 42.sql | 7.8715 | 0.6748 | 7.7570 | 0.4790 | -1.45% |

### compiled: tpch

| Query | Baseline median ms | IQR ms | Candidate median ms | IQR ms | Change |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1.sql | 120.8375 | 1.0815 | 120.8345 | 1.8320 | -0.00% |
| 2.sql | 15.8795 | 0.3770 | 15.7245 | 0.2488 | -0.98% |
| 3.sql | 267.6625 | 3.1350 | 263.1860 | 3.4940 | -1.67% |
| 4.sql | 9.2590 | 0.1617 | 9.4230 | 0.1620 | +1.77% |
| 5.sql | 594.5120 | 4.6255 | 575.7105 | 3.0130 | -3.16% |
| 6.sql | 24.3265 | 0.2798 | 24.3660 | 0.1167 | +0.16% |
| 7.sql | 288.3070 | 3.0562 | 284.4750 | 6.4928 | -1.33% |
| 8.sql | 25.0355 | 0.5455 | 24.8260 | 0.5980 | -0.84% |
| 9.sql | 108.8910 | 2.7778 | 107.7760 | 4.7553 | -1.02% |
| 10.sql | 64.7635 | 1.7525 | 64.6265 | 1.1457 | -0.21% |
| 11.sql | 8.1650 | 0.1598 | 8.1870 | 0.2233 | +0.27% |
| 12.sql | 15.2535 | 0.1918 | 15.3900 | 0.0528 | +0.89% |
| 13.sql | 60.8305 | 0.4565 | 60.9390 | 1.7545 | +0.18% |
| 14.sql | 8.9880 | 0.2220 | 8.9080 | 0.2365 | -0.89% |
| 15.sql | 26.5405 | 0.6178 | 28.2495 | 1.2432 | +6.44% |
| 16.sql | 68.5055 | 1.2445 | 67.8235 | 1.1852 | -1.00% |
| 17.sql | 22.0635 | 0.2502 | 22.0965 | 0.3828 | +0.15% |
| 18.sql | 43.0565 | 1.6992 | 42.5980 | 0.8025 | -1.06% |
| 19.sql | 40.2660 | 0.3833 | 41.1570 | 1.2410 | +2.21% |
| 20.sql | 33.0075 | 0.9970 | 32.7385 | 0.8948 | -0.81% |
| 21.sql | 44.2630 | 0.4808 | 43.7135 | 0.5225 | -1.24% |
| 22.sql | 8.9655 | 0.4947 | 9.5235 | 0.8217 | +6.22% |

