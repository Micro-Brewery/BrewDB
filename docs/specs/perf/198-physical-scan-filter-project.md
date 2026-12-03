# 198. Physical scan/filter/project framework

## The problem

The first R20A candidate, cd1fca5, placed physical_fragment dispatch inside Building::join while matching Get, Filter and Project. Only Join nodes call that method, so normal execution never reached the new planner. EXPLAIN and SQL result parity did not detect the missing integration. Its previous regression and performance measurements describe the legacy execution path and cannot validate the new physical path. They remain historical artifacts under target/r20a-physical-framework/ and target/querybrew/r20a-physical-framework/.

## Analysis and correction

The execution call chain identified the unreachable dispatch. A test-only observer records successful physical fragment lowering, separately from EXPLAIN. The regression fails on the previous dispatch with an empty list of prepared fragments for a stored Get root. It passes after moving the dispatch to Building::node. It covers Get, Filter and Project roots and the two stored scan inputs below an unmigrated join, checking both the selected preparation path and executed row counts. The observer is absent from production builds.

The correction lets the common physical planner select stored Scan/Filter/Project fragments before brew-exec prepares the existing operators and expression steps. Remaining relation and lambda scopes retain their named adapters. Compiled lowering still consumes the logical plan until R22; its pruning-only scan handoff remains separate. No runtime scan algorithm or benchmark setting was changed to obtain these measurements.

## Reproduction and identities

Baseline merge base: `d028fd32cc171cc40c9cfb73d644a1afc78e6f43`. Baseline release bytes were built from `f852c517807604accb3fe0f682d58a157130007b`; the recorded diff to the merge base contains only maintained Markdown. Measured candidate runtime: `b166f2bdb32a6df24911e46bb47408863aa557ef`. The Git archive and every source-file hash are recorded in target/r20a-dispatch-fix/candidate-source.json. User documentation edits and ignored development drafts are excluded.

| Binary | SHA256 | Bytes |
| --- | --- | ---: |
| baseline | `9364f6ca708ecae168c5a46218cfb2c4d9978b47a8d9d6a3eae6f62e749edaed` | 38908288 |
| candidate | `f28679e373dd5d6dbb044c990e37ee26e1434df7eaf2b1becd4bf4f811eceac1` | 39018680 |

The full ClickBench 43-query and TPC-H SF10 22-query workloads use the existing querybrew configurations, 40 worker threads, 3 warmups and 10 repetitions. Baseline and candidate processes run sequentially on the same machine and data. Release flags retain x86-64-v3 and branch alignment. Compiled requests use engine=compiled and qc_tier=direct with existing fallback.

Candidate vectorized suites use cargo xtask bench --config <configuration> default. The explicit configurations preserve the clickbench-local.json and tpch-sf10.json workloads; default preserves their configured SF10 rather than replacing it with a subcommand default. Baseline and compiled comparisons use the same benchmark.py runner directly. Exact commands, configurations, binary hashes and before/after database identities are retained in the artifact directory.

## Results

These are sums of per-query server-time medians in milliseconds, not sums of means. All 260 side/mode/query records complete successfully; all 130 paired rows retain ten samples and IQRs.

| Requested mode | Suite | Baseline ms | Candidate ms | Change |
| --- | --- | ---: | ---: | ---: |
| default | clickbench | 2834.0055 | 2862.7070 | +1.013% |
| default | tpch | 777.4870 | 775.1990 | -0.294% |
| compiled | clickbench | 26348.3395 | 26192.1770 | -0.593% |
| compiled | tpch | 1878.6835 | 1864.2330 | -0.769% |

Per-query differences are retained below. Performance acceptance remains pending review; suite totals alone do not establish that each query is unchanged.

### Reverse-order timing controls

All main comparison rows remain unchanged. A subsequent candidate/baseline/candidate control retains all 43 original ClickBench queries for vectorized requests and the original 22-query prefix, 0-21, for compiled requests. Each process retains 40 threads, 3 warmups and 10 repetitions. These diagnostics run after the separate metrics capture, with no runtime changes.

| Requested mode / query | Baseline median / IQR ms | First candidate median / IQR ms | Second candidate median / IQR ms |
| --- | ---: | ---: | ---: |
| default / 11.sql | 44.4115 / 1.4815 | 43.9855 / 1.5895 | 43.8560 / 1.3550 |
| default / 18.sql | 323.9025 / 6.6075 | 319.1470 / 2.6148 | 324.7575 / 4.4215 |
| default / 21.sql | 153.3060 / 2.7593 | 155.6310 / 5.7860 | 158.4240 / 4.6713 |
| default / 28.sql | 762.6870 / 9.8982 | 754.3620 / 9.4312 | 755.8525 / 18.6018 |
| default / 32.sql | 383.3295 / 16.7448 | 377.6120 / 12.5835 | 382.4460 / 26.0980 |
| compiled / 20.sql | 523.2465 / 3.9790 | 523.5440 / 3.1158 | 522.5255 / 3.6487 |
| compiled / 21.sql | 729.7635 / 5.0805 | 728.5300 / 9.4775 | 733.2040 / 5.4665 |

The original vectorized q11 increase, 42.2685 to 44.5850 ms, does not reproduce: the two later candidates are 0.96% and 1.25% below their adjacent baseline. The original compiled q20 increase, 19.1065 ms, also does not reproduce: the reverse-order differences are +0.057% and -0.138%. Several other positive rows reverse direction. These observations do not erase the original measurements.

Vectorized q21 retains a same-direction full-suite signal: +2.3250/+5.1180 ms, or +1.517%/+3.338%, in the controls, following +3.7060 ms in the main comparison. The IQRs and all samples are retained; no arbitrary tolerance is used to declare this signal passed.

### q21 profile and independent latency check

The existing perf.py doctor, record and report commands profile the exact release binaries sequentially. They use isolated warm vectorized ClickBench 21, 40 workers, 3-second windows, a 200-sample minimum and 99 Hz sampling. Privileged isolated profiles differ from ordinary full-suite conditions and include engine work during client gaps; their wall times are not benchmark acceptance measurements. No kernel settings changed.

| Counter per successful profile execution | Baseline | Candidate | Change |
| --- | ---: | ---: | ---: |
| instructions | 16603708566.812 | 16602213179.562 | -0.009% |
| cycles | 12963633434.938 | 13041415521.812 | +0.600% |
| task-clock | 4217.730 | 4235.005 | +0.410% |
| branch-misses | 93759688.529 | 93940440.059 | +0.193% |
| cache-misses | 43569865.706 | 43494189.118 | -0.174% |
| L1-dcache-load-misses | 355798003.353 | 355835860.412 | +0.011% |
| iTLB-load-misses | 690420.118 | 702555.471 | +1.758% |
| page-faults | 259.118 | 253.941 | -1.998% |

Both recordings complete without profile errors and contain 8,536/8,873 samples. String replay_literals accounts for 42.43%/42.20%, like_stable for 13.32%/13.69%, and the AVX2 substring searcher for 5.45%/4.91%. Physical planning is not a leading sampled hotspot. Per-execution instructions are nearly equal; cycles rise 0.60% and task-clock 0.41%. Unresolved libc/kernel frames account for 1,936/1,957 samples, limiting attribution. These measurements do not identify additional execution work or establish the cause of the full-suite wall-time residual.

A separate ordinary-user isolated q21 candidate/baseline/candidate benchmark runs after profiling, retaining the same warmups, repetitions, workers and release binaries. It checks the profiling interpretation under a condition closer to the isolated profile; it does not replace the full-suite comparison.

| Isolated q21 | Median ms | IQR ms |
| --- | ---: | ---: |
| First candidate | 148.6015 | 1.9417 |
| Baseline | 147.7195 | 3.0412 |
| Second candidate | 146.8515 | 2.6222 |

The isolated differences, +0.597%/-0.588%, change direction. The full-suite q21 positive signal remains reported and its cause remains unproven. No performance-specific runtime tweak or exclusion was introduced. Performance acceptance remains pending user review.

### Actual execution and resource diagnostics

A separate single-pass CLI --metrics capture runs all queries at 40 threads with the same memory setting. It records actual backend/tier, CPU, peak accounted memory and preparation phases. It is not a repeated latency measurement. I/O fields that report zero do not prove absence of I/O.

Backend/tier changes between baseline and candidate: 0.

| Requested mode / suite | Side | Actual backends | Peak RSS MiB | Max accounted MiB | CPU sum s | Physical/build wall sum ms |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| vectorized / clickbench | baseline | {'vectorized': 43} | 15827.94 | 2601.86 | 90.9697 | 35.9541 |
| vectorized / tpch | baseline | {'vectorized': 22} | 6580.16 | 372.41 | 25.4014 | 6.5266 |
| compiled / clickbench | baseline | {'vectorized': 11, 'compiled': 32} | 26915.77 | 0.02 | 28.9776 | 32.8378 |
| compiled / tpch | baseline | {'compiled': 6, 'vectorized': 16} | 6618.47 | 367.06 | 17.0549 | 13.1202 |
| vectorized / clickbench | candidate | {'vectorized': 43} | 15835.60 | 2612.16 | 91.5881 | 42.8708 |
| vectorized / tpch | candidate | {'vectorized': 22} | 6544.52 | 372.29 | 24.9729 | 7.0563 |
| compiled / clickbench | candidate | {'vectorized': 11, 'compiled': 32} | 26935.44 | 0.02 | 28.7996 | 58.7556 |
| compiled / tpch | candidate | {'compiled': 6, 'vectorized': 16} | 6618.14 | 372.45 | 17.2868 | 13.8033 |

## Regression and artifacts

The corrected runtime candidate completes cargo xtask ci --full with 7,788 passed, 0 failed and 3 existing ignored tests. The full gate includes strict Clippy, documentation, Rust 1.88 and the external compatibility corpus. Artifact provenance verifies that the corpus links this candidate and invokes its shell, with opt-level=2 and debug assertions retained. The final maintained documentation is checked separately if added after the measured runtime commit.

Remote CI remains user-waived and unverified. Local validation does not substitute for remote CI or user performance acceptance.

- target/r20a-dispatch-fix/: red/focused regression logs, full gate, Git source archive and per-file manifest, shell/library provenance and protected-input hashes.
- target/querybrew/r20a-dispatch-fix/: sequential comparison logs, executed configurations, binary/data identities, raw CSV samples and the complete 130-pair summary.
- execution-metrics/: 260 raw documents, commands, actual backend/tier choices and resource/phase summaries.
- vectorized-controls/: full vectorized ClickBench and compiled original-prefix C/B/C runs, retaining raw samples and process resources.
- q21-profile/: doctor, record, report, raw PMU data, normalized counters and hotspot evidence.
- q21-isolated-controls/: independent ordinary-user isolated warm q21 C/B/C benchmark after profiling.

## Per-query medians and IQRs

### default: clickbench

| Query | Baseline median ms | IQR ms | Candidate median ms | IQR ms | Change |
| --- | ---: | ---: | ---: | ---: | ---: |
| 0.sql | 0.0180 | 0.0007 | 0.0190 | 0.0018 | +5.56% |
| 1.sql | 0.0995 | 0.0107 | 0.1045 | 0.0090 | +5.03% |
| 2.sql | 0.0845 | 0.0075 | 0.0880 | 0.0097 | +4.14% |
| 3.sql | 0.0650 | 0.0030 | 0.0675 | 0.0035 | +3.85% |
| 4.sql | 0.1085 | 0.0030 | 0.1130 | 0.0055 | +4.15% |
| 5.sql | 0.2210 | 0.0157 | 0.2860 | 0.0018 | +29.41% |
| 6.sql | 0.2455 | 0.0170 | 0.3775 | 0.0673 | +53.77% |
| 7.sql | 9.2775 | 2.7860 | 7.9105 | 0.4158 | -14.73% |
| 8.sql | 108.4990 | 0.7197 | 108.8745 | 0.6605 | +0.35% |
| 9.sql | 135.2565 | 0.6760 | 135.5675 | 1.3115 | +0.23% |
| 10.sql | 40.3710 | 0.2380 | 40.4325 | 0.4093 | +0.15% |
| 11.sql | 42.2685 | 1.8218 | 44.5850 | 1.3885 | +5.48% |
| 12.sql | 26.4270 | 0.6178 | 26.1225 | 0.6235 | -1.15% |
| 13.sql | 70.4000 | 1.2653 | 69.5365 | 0.8410 | -1.23% |
| 14.sql | 64.7380 | 2.4748 | 63.6425 | 2.6875 | -1.69% |
| 15.sql | 0.5455 | 0.0108 | 0.7000 | 0.8288 | +28.32% |
| 16.sql | 138.3255 | 2.2230 | 136.3700 | 1.3540 | -1.41% |
| 17.sql | 8.1500 | 0.5377 | 7.9485 | 0.1615 | -2.47% |
| 18.sql | 318.2330 | 6.8225 | 323.0765 | 4.6555 | +1.52% |
| 19.sql | 1.7820 | 0.0470 | 1.7655 | 0.1972 | -0.93% |
| 20.sql | 147.1625 | 7.0433 | 149.0485 | 4.1575 | +1.28% |
| 21.sql | 151.4640 | 1.8170 | 155.1700 | 4.5988 | +2.45% |
| 22.sql | 56.7750 | 0.6440 | 57.0265 | 0.8750 | +0.44% |
| 23.sql | 33.0330 | 3.1270 | 31.4735 | 2.7515 | -4.72% |
| 24.sql | 10.7840 | 0.4602 | 11.1250 | 0.3070 | +3.16% |
| 25.sql | 44.3370 | 2.0215 | 45.0135 | 2.0860 | +1.53% |
| 26.sql | 11.5535 | 0.6757 | 11.5545 | 0.1557 | +0.01% |
| 27.sql | 26.5210 | 0.3000 | 26.3990 | 0.4045 | -0.46% |
| 28.sql | 756.9825 | 18.6050 | 763.7615 | 11.3003 | +0.90% |
| 29.sql | 3.0270 | 0.0193 | 3.0765 | 0.0253 | +1.64% |
| 30.sql | 68.5535 | 0.7855 | 69.2365 | 0.9868 | +1.00% |
| 31.sql | 72.7165 | 1.0020 | 73.2235 | 0.6290 | +0.70% |
| 32.sql | 381.6810 | 9.7247 | 395.7430 | 26.9800 | +3.68% |
| 33.sql | 0.4915 | 0.0220 | 0.6980 | 0.0165 | +42.01% |
| 34.sql | 0.5200 | 0.0363 | 0.5160 | 0.0155 | -0.77% |
| 35.sql | 0.6020 | 0.0208 | 0.6085 | 0.0188 | +1.08% |
| 36.sql | 13.1990 | 0.5038 | 13.8915 | 1.3585 | +5.25% |
| 37.sql | 13.9820 | 0.3062 | 14.1740 | 0.7140 | +1.37% |
| 38.sql | 5.0460 | 0.4738 | 4.8250 | 0.2108 | -4.38% |
| 39.sql | 31.5915 | 0.9793 | 30.1905 | 2.1388 | -4.43% |
| 40.sql | 18.9370 | 2.4485 | 18.4525 | 1.8417 | -2.56% |
| 41.sql | 14.0625 | 0.5237 | 13.5460 | 0.9058 | -3.67% |
| 42.sql | 5.8680 | 0.2305 | 6.3660 | 0.7105 | +8.49% |

### default: tpch

| Query | Baseline median ms | IQR ms | Candidate median ms | IQR ms | Change |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1.sql | 24.3850 | 0.7200 | 23.9505 | 0.2335 | -1.78% |
| 2.sql | 15.6340 | 0.6163 | 15.3765 | 0.7133 | -1.65% |
| 3.sql | 44.9855 | 0.6365 | 45.1835 | 0.7995 | +0.44% |
| 4.sql | 9.8715 | 0.2150 | 9.7860 | 0.3428 | -0.87% |
| 5.sql | 70.3410 | 1.1355 | 70.8450 | 0.6825 | +0.72% |
| 6.sql | 10.1580 | 0.3535 | 10.1600 | 0.3323 | +0.02% |
| 7.sql | 42.7400 | 2.0573 | 43.0465 | 1.1655 | +0.72% |
| 8.sql | 25.3170 | 0.3472 | 25.3465 | 0.4325 | +0.12% |
| 9.sql | 108.3900 | 1.7643 | 107.2675 | 1.6997 | -1.04% |
| 10.sql | 65.4170 | 0.6040 | 64.3555 | 0.9313 | -1.62% |
| 11.sql | 8.2415 | 0.1635 | 8.2645 | 0.1520 | +0.28% |
| 12.sql | 15.7285 | 0.1753 | 15.5485 | 0.1158 | -1.14% |
| 13.sql | 60.8430 | 0.5245 | 60.4270 | 0.9457 | -0.68% |
| 14.sql | 9.3575 | 0.3188 | 9.0810 | 0.1378 | -2.95% |
| 15.sql | 28.1610 | 1.3890 | 29.4665 | 5.2335 | +4.64% |
| 16.sql | 68.1380 | 1.4737 | 67.8685 | 0.6900 | -0.40% |
| 17.sql | 22.2480 | 0.5468 | 22.4795 | 0.4067 | +1.04% |
| 18.sql | 42.5030 | 1.6435 | 42.0045 | 1.6335 | -1.17% |
| 19.sql | 17.9145 | 0.7150 | 18.2875 | 0.6983 | +2.08% |
| 20.sql | 32.8435 | 0.8002 | 32.8200 | 0.5568 | -0.07% |
| 21.sql | 44.5265 | 0.4000 | 44.2060 | 0.4835 | -0.72% |
| 22.sql | 9.7430 | 0.7552 | 9.4280 | 0.7548 | -3.23% |

### compiled: clickbench

| Query | Baseline median ms | IQR ms | Candidate median ms | IQR ms | Change |
| --- | ---: | ---: | ---: | ---: | ---: |
| 0.sql | 0.0175 | 0.0010 | 0.0180 | 0.0008 | +2.86% |
| 1.sql | 0.0990 | 0.0020 | 0.1000 | 0.0035 | +1.01% |
| 2.sql | 0.0870 | 0.0108 | 0.0905 | 0.0138 | +4.02% |
| 3.sql | 0.0655 | 0.0053 | 0.0680 | 0.0055 | +3.82% |
| 4.sql | 0.1075 | 0.0073 | 0.1080 | 0.0050 | +0.47% |
| 5.sql | 0.2285 | 0.0125 | 0.2280 | 0.0210 | -0.22% |
| 6.sql | 0.3065 | 0.0115 | 0.3085 | 0.0200 | +0.65% |
| 7.sql | 12.8460 | 0.0905 | 12.8115 | 0.1345 | -0.27% |
| 8.sql | 208.1600 | 5.0953 | 211.7050 | 5.2853 | +1.70% |
| 9.sql | 216.8525 | 6.1338 | 219.9805 | 4.1960 | +1.44% |
| 10.sql | 30.6540 | 0.6818 | 30.2630 | 0.2865 | -1.28% |
| 11.sql | 32.6550 | 0.3855 | 32.2440 | 0.2545 | -1.26% |
| 12.sql | 447.1230 | 2.3255 | 442.8290 | 4.3260 | -0.96% |
| 13.sql | 699.4505 | 4.5905 | 691.9270 | 8.3920 | -1.08% |
| 14.sql | 467.6080 | 8.4330 | 452.7370 | 8.6380 | -3.18% |
| 15.sql | 0.5610 | 0.0485 | 0.5535 | 0.0265 | -1.34% |
| 16.sql | 619.7140 | 8.6700 | 610.1745 | 8.4692 | -1.54% |
| 17.sql | 8.1555 | 0.3030 | 7.8315 | 0.2330 | -3.97% |
| 18.sql | 979.8430 | 13.1915 | 953.9815 | 8.2908 | -2.64% |
| 19.sql | 1.3970 | 0.3075 | 1.7740 | 0.2058 | +26.99% |
| 20.sql | 530.2740 | 6.3670 | 549.3805 | 1.5970 | +3.60% |
| 21.sql | 744.5185 | 4.4065 | 752.6755 | 5.7887 | +1.10% |
| 22.sql | 1394.8060 | 6.9790 | 1388.1930 | 11.6823 | -0.47% |
| 23.sql | 50.0450 | 1.6602 | 49.5555 | 1.5920 | -0.98% |
| 24.sql | 18.1580 | 0.8607 | 18.3025 | 0.8635 | +0.80% |
| 25.sql | 220.2770 | 2.0642 | 221.3490 | 2.1758 | +0.49% |
| 26.sql | 18.8360 | 1.2745 | 18.5500 | 0.9078 | -1.52% |
| 27.sql | 524.8345 | 4.6730 | 519.9845 | 4.1892 | -0.92% |
| 28.sql | 17608.6140 | 82.0958 | 17476.7125 | 66.2313 | -0.75% |
| 29.sql | 3.0480 | 0.0292 | 3.0955 | 0.0205 | +1.56% |
| 30.sql | 261.1040 | 4.0600 | 260.8375 | 1.9920 | -0.10% |
| 31.sql | 278.3145 | 2.3448 | 276.1355 | 2.3085 | -0.78% |
| 32.sql | 843.8035 | 28.5168 | 862.6415 | 10.8742 | +2.23% |
| 33.sql | 0.4825 | 0.0125 | 0.5105 | 0.0375 | +5.80% |
| 34.sql | 0.4995 | 0.0110 | 0.5235 | 0.0097 | +4.80% |
| 35.sql | 0.5930 | 0.0085 | 0.6150 | 0.0212 | +3.71% |
| 36.sql | 20.9420 | 2.5625 | 22.1865 | 3.7510 | +5.94% |
| 37.sql | 15.1545 | 3.6950 | 13.7010 | 0.9785 | -9.59% |
| 38.sql | 13.9820 | 0.7310 | 14.5590 | 1.0117 | +4.13% |
| 39.sql | 50.5600 | 3.1440 | 49.6520 | 4.5785 | -1.80% |
| 40.sql | 7.6930 | 0.7385 | 7.5435 | 0.7210 | -1.94% |
| 41.sql | 8.0670 | 0.1125 | 8.3430 | 0.2683 | +3.42% |
| 42.sql | 7.8020 | 0.4405 | 7.3970 | 0.0857 | -5.19% |

### compiled: tpch

| Query | Baseline median ms | IQR ms | Candidate median ms | IQR ms | Change |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1.sql | 120.1360 | 1.1415 | 120.3435 | 1.2608 | +0.17% |
| 2.sql | 15.4085 | 1.1242 | 15.9765 | 0.9310 | +3.69% |
| 3.sql | 256.8915 | 1.3628 | 253.8405 | 3.6105 | -1.19% |
| 4.sql | 9.2620 | 0.1420 | 9.3330 | 0.1625 | +0.77% |
| 5.sql | 586.8010 | 15.0168 | 590.5280 | 24.4513 | +0.64% |
| 6.sql | 24.0820 | 0.2005 | 24.1635 | 0.3490 | +0.34% |
| 7.sql | 288.6800 | 4.9343 | 275.9480 | 4.3183 | -4.41% |
| 8.sql | 24.9965 | 0.1850 | 24.9355 | 0.3492 | -0.24% |
| 9.sql | 106.6225 | 1.3245 | 105.0775 | 2.2560 | -1.45% |
| 10.sql | 64.9070 | 0.5052 | 63.4470 | 2.6773 | -2.25% |
| 11.sql | 8.2110 | 0.3740 | 8.0790 | 0.3345 | -1.61% |
| 12.sql | 15.2900 | 0.1683 | 15.3285 | 0.1960 | +0.25% |
| 13.sql | 61.6185 | 1.1037 | 60.7815 | 1.0093 | -1.36% |
| 14.sql | 8.8255 | 0.0780 | 8.8995 | 0.0898 | +0.84% |
| 15.sql | 26.9900 | 1.5285 | 27.0260 | 1.5003 | +0.13% |
| 16.sql | 68.7005 | 0.7477 | 68.5810 | 1.7755 | -0.17% |
| 17.sql | 22.4955 | 0.8522 | 22.3740 | 0.4660 | -0.54% |
| 18.sql | 42.5615 | 1.4043 | 41.6075 | 1.6090 | -2.24% |
| 19.sql | 40.3255 | 0.9062 | 41.2690 | 0.6850 | +2.34% |
| 20.sql | 32.7365 | 0.6435 | 32.8130 | 0.9602 | +0.23% |
| 21.sql | 44.5340 | 0.8105 | 44.1840 | 0.5673 | -0.79% |
| 22.sql | 8.6080 | 0.9298 | 9.6970 | 0.3043 | +12.65% |

