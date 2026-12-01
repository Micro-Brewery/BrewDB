# Nested-type function migration

Date: 2026-12-01.

## Scope and reproduction

R08 moves nested function signatures, definitions and batch computation from legacy kernels/signatures into brew-functions-nested. Shared textual overloads compose explicitly at engine assembly. Collection aggregation takes the existing aggregate provider; higher-order calls separate collection batching from prepared body evaluation. PostgreSQL array random functions capture the existing connection resource. JSON document functions retain the scalar JSON owner.

Target: 31d9179c1eb011e09b297e7c341f3b61622b0180. Measured runtime: a8d2f84c054a6c8ff87291f22578c02945772f92. Baseline release is the accepted R07 runtime f333b472a01a97b14ea9f88f0803d1458e69e996. The audited diff to the target contains four Markdown files and no source, manifest or build configuration change. Its binary hash was verified before copying. All timing samples are fresh.

## Functional verification

The complete strict cargo xtask ci --full gate passed 7,754 tests, zero failures and 3 original ignored cases, including actual Rust 1.88 and external corpus 7/7. The source manifest records 1,932 tracked files; the compiler/process audit verifies candidate library and shell linkage and corpus opt-level=2, debug assertions and parser debug=1. The original harness Cargo.lock and unrelated user edits were preserved.

Exact commands, environment, stage durations and ignored case names are in target/r08-nested-functions/g1-summary.json. g1-provenance.json records compilation and linkage evidence. The strict environment retains CARGO_INCREMENTAL=0, CARGO_PROFILE_DEV_DEBUG=line-tables-only, RUSTDOCFLAGS=-D warnings and RUSTFLAGS="-D warnings -C target-cpu=x86-64-v3 -C llvm-args=--x86-branches-within-32B-boundaries". The separate harness revision is 96bc2b8b67a48af56d351b4dff6e56ee09175ded.

An earlier gate attempt ran out of filesystem space while linking test binaries; ENOSPC and lld Bus errors are retained under target/r08-nested-functions/attempts/652096a-disk-full/. Inactive R05 debug and old incremental caches were removed, preserving source exports, logs, raw measurements and release binaries. The final gate retains the original optimization, assertions and complete test scope. Superseded candidates and user-requested namespace corrections are not treated as final validation.

## Measurement and identities

The stock Querybrew runner and data are recorded in runner.json and data-identities-before.json under target/querybrew/r08-nested-functions-final/. Sequential runs use the same machine and native data, 40 threads, 3 warmups and 10 repetitions for every query. Derived conf/clickbench-local.json and conf/tpch-sf10.json configurations select BrewDB and binary/output paths; workload fields and query lists are unchanged. Candidate default suites use cargo xtask bench --config <derived-config> default. Baseline and compiled/direct runs use stock benchmark.py -j <config> default. Exact commands, environments, PIDs, statuses and resources are retained for each run.

| Binary | SHA-256 |
| --- | --- |
| Baseline | `973ee24ceac3e0abf41f5d8143304530aaa9860110422307af5c38ef27a5d731` |
| Candidate | `a39ee4cddf96a5b7232c4ff58dbec5ec5a7b6905ffc72f49622f835e121ec3a5` |

Server-timer results below are sums of per-query medians in milliseconds, not benchmark wall time. IQR uses inclusive linear quartiles. Client elapsed samples and IQRs are also retained in performance-summary.json and per-query-comparison.csv. Command resource files can include compilation and do not provide per-query CPU/RSS. Compiled/direct labels describe the requested mode and do not prove every query avoided existing backend fallback. A lower total does not establish a per-query pass.

## Main comparison

All eight side/suite runs succeeded: 260 query results, zero query errors or timeouts.

| Requested mode | Suite | Queries | Baseline sum ms | Candidate sum ms | Difference |
| --- | --- | ---: | ---: | ---: | ---: |
| default | clickbench | 43 | 2843.3595 | 2857.0395 | +0.481% |
| default | tpch | 22 | 776.3050 | 782.5725 | +0.807% |
| compiled | clickbench | 43 | 26042.9065 | 25996.0080 | -0.180% |
| compiled | tpch | 22 | 1892.7135 | 1833.0490 | -3.152% |

## Targeted final controls

After the full comparison, selected raw slow queries use the original prefix with candidate/baseline/candidate, the same immutable binaries and data, 40 threads, 3 warmups and 10 repetitions. Default ClickBench keeps 0..21; compiled/direct ClickBench keeps 0..25; default TPC-H keeps 1..22. Every prefix query remains in controls/summary.json. Selection is diagnostic, not a new project acceptance threshold. A change in sign does not exclude every small effect; positive residual differences remain explicit below.

| Mode / suite / query | Baseline ms / IQR | Candidate 1 ms / IQR | Candidate 2 ms / IQR | Delta ms | Delta |
| --- | ---: | ---: | ---: | --- | --- |
| default / clickbench / 7.sql | 8.2090 / 2.7535 | 7.9805 / 0.5343 | 7.8420 / 0.5330 | -0.2285, -0.3670 | -2.784%, -4.471% |
| default / clickbench / 20.sql | 151.5910 / 7.5205 | 150.9115 / 9.7825 | 148.4625 / 10.5128 | -0.6795, -3.1285 | -0.448%, -2.064% |
| default / clickbench / 21.sql | 151.0875 / 2.0770 | 149.5595 / 3.7375 | 151.3020 / 2.1538 | -1.5280, +0.2145 | -1.011%, +0.142% |
| compiled / clickbench / 20.sql | 516.2125 / 2.2290 | 514.3320 / 2.6967 | 511.0745 / 2.6302 | -1.8805, -5.1380 | -0.364%, -0.995% |
| compiled / clickbench / 21.sql | 718.7505 / 4.8868 | 715.8370 / 6.4893 | 713.9365 / 3.3165 | -2.9135, -4.8140 | -0.405%, -0.670% |
| compiled / clickbench / 25.sql | 218.1135 / 4.5615 | 215.6575 / 2.8758 | 214.3980 / 3.2705 | -2.4560, -3.7155 | -1.126%, -1.703% |
| default / tpch / 22.sql | 10.1865 / 1.8297 | 9.5290 / 0.9763 | 9.2910 / 0.7492 | -0.6575, -0.8955 | -6.455%, -8.791% |

No selected query retained a positive difference in both final controls. Main-comparison positive samples remain recorded, and the controls do not prove every smaller effect is zero.

## Initial differences and diagnosis

The initial default comparison found ClickBench q32 at 390.9345 ms baseline (IQR 21.3798) and 419.2165 ms candidate (IQR 20.5663), +28.2820 ms/+7.234%. TPC-H q15 was 28.6390 ms (IQR 5.0085) and 48.6560 ms (IQR 0.8065), +20.0170 ms/+69.894%. The incomplete initial main comparison was stopped for investigation; it is not a passed eight-run gate. Its completed default totals were 2841.8535 to 2842.8370 ms (+0.035%) for ClickBench and 775.7000 to 797.6480 ms (+2.829%) for TPC-H.

Ordinary-UID original-prefix controls retain all earlier queries, 40 threads, 3 warmups and 10 repetitions. TPC-H 1..15 candidate/baseline/candidate q15 medians were 50.3910/31.2100/30.0840 ms: the identical candidate exhibited both slow and fast processes. ClickBench 0..32 q32 medians were 374.9275/381.8670/400.2065 ms, with differences -1.817% and +4.803%. q9/q23 selected differences also changed direction. A separate baseline/candidate/baseline TPC-H prefix gave q15 medians 28.0390/30.6000/28.0515 ms. These controls do not establish the cause of the initial slow state or erase it.

Read-only EXPLAIN output is identical between the binaries for q15 and q32. Querybrew perf.py doctor found ordinary-UID PMU unavailable; the existing read-only sudo perf capability collected record captures and report output without changing sysctls or permissions. Profiling repeats one warm query in separate UID-0 windows (warmup 3, 2-second rounds, up to 5 seconds, 199 Hz); this differs from the original ordinary-UID prefix. q15 instructions per execution changed -0.213% and cycles +0.614%; q32 instructions +0.035% and cycles -0.010%. Sampling unresolved fractions were 22.25%/20.81% for q15 baseline/candidate and 28.19%/29.71% for q32. The sampled state does not capture the original slow q15 state and cannot rule out every layout or scheduling effect.

No runtime source or binary changed during this investigation. The independent full comparison above uses the same candidate bytes after the diagnostic work. The complete initial measurements, controls, all samples, doctor outputs, captures, report, plans and relocation mapping are retained under target/querybrew/r08-nested-functions-initial/. Its raw records retain their original executed absolute paths; archive-relocation.json maps them to their preserved location. Final results do not replace the initial evidence, and the cause of the fast/slow process variation remains unresolved.

## Positive per-query differences

Every raw positive server-median difference is listed, including submillisecond cases. These are measurements, not causal attributions or an acceptance threshold. IQR overlap alone cannot prove absence of a regression. The CSV and JSON retain all queries, client elapsed data and individual samples.

| Mode / suite / query | Baseline ms | Baseline IQR | Candidate ms | Candidate IQR | Delta ms | Delta |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| default / clickbench / 0.sql | 0.0175 | 0.0010 | 0.0185 | 0.0020 | +0.0010 | +5.714% |
| default / clickbench / 2.sql | 0.0835 | 0.0100 | 0.0960 | 0.0085 | +0.0125 | +14.970% |
| default / clickbench / 4.sql | 0.1060 | 0.0088 | 0.1065 | 0.0065 | +0.0005 | +0.472% |
| default / clickbench / 5.sql | 0.2275 | 0.0083 | 0.2325 | 0.0205 | +0.0050 | +2.198% |
| default / clickbench / 7.sql | 7.8515 | 2.7730 | 10.7280 | 3.1598 | +2.8765 | +36.636% |
| default / clickbench / 9.sql | 135.4215 | 0.8225 | 135.6490 | 0.9505 | +0.2275 | +0.168% |
| default / clickbench / 10.sql | 40.0735 | 0.7855 | 40.2940 | 0.2975 | +0.2205 | +0.550% |
| default / clickbench / 11.sql | 43.3470 | 1.6092 | 44.0565 | 1.5927 | +0.7095 | +1.637% |
| default / clickbench / 12.sql | 26.2170 | 0.3870 | 27.2445 | 5.3575 | +1.0275 | +3.919% |
| default / clickbench / 14.sql | 62.2755 | 2.9552 | 64.2840 | 1.6673 | +2.0085 | +3.225% |
| default / clickbench / 16.sql | 136.8465 | 1.6632 | 136.8630 | 4.0145 | +0.0165 | +0.012% |
| default / clickbench / 17.sql | 7.9340 | 0.2022 | 7.9410 | 0.2353 | +0.0070 | +0.088% |
| default / clickbench / 18.sql | 318.4545 | 6.3383 | 322.7330 | 2.5380 | +4.2785 | +1.344% |
| default / clickbench / 19.sql | 1.7490 | 0.1145 | 1.7805 | 0.1075 | +0.0315 | +1.801% |
| default / clickbench / 20.sql | 146.4940 | 7.2987 | 154.1990 | 6.5702 | +7.7050 | +5.260% |
| default / clickbench / 21.sql | 149.2530 | 3.6720 | 153.5890 | 5.5457 | +4.3360 | +2.905% |
| default / clickbench / 22.sql | 56.6180 | 1.3463 | 57.3605 | 1.1633 | +0.7425 | +1.311% |
| default / clickbench / 23.sql | 31.9595 | 1.2940 | 32.7340 | 1.5505 | +0.7745 | +2.423% |
| default / clickbench / 26.sql | 11.7150 | 0.7125 | 11.7830 | 0.4642 | +0.0680 | +0.580% |
| default / clickbench / 31.sql | 72.3725 | 0.7162 | 72.6665 | 0.5633 | +0.2940 | +0.406% |
| default / clickbench / 37.sql | 14.0180 | 0.4960 | 14.0500 | 0.3565 | +0.0320 | +0.228% |
| default / clickbench / 38.sql | 4.8455 | 0.1695 | 5.2175 | 0.1955 | +0.3720 | +7.677% |
| default / clickbench / 39.sql | 30.8900 | 1.6517 | 32.3210 | 2.6070 | +1.4310 | +4.633% |
| default / clickbench / 40.sql | 17.0160 | 1.5165 | 17.2250 | 2.0942 | +0.2090 | +1.228% |
| default / clickbench / 41.sql | 13.5290 | 1.0005 | 13.7150 | 0.4548 | +0.1860 | +1.375% |
| default / tpch / 2.sql | 15.9450 | 0.9077 | 16.2045 | 0.4538 | +0.2595 | +1.627% |
| default / tpch / 3.sql | 45.0565 | 1.0390 | 46.0265 | 0.7165 | +0.9700 | +2.153% |
| default / tpch / 4.sql | 9.6785 | 0.1245 | 9.7380 | 0.1170 | +0.0595 | +0.615% |
| default / tpch / 5.sql | 70.5205 | 0.7317 | 70.5640 | 0.4428 | +0.0435 | +0.062% |
| default / tpch / 7.sql | 42.8720 | 2.0685 | 43.4120 | 1.0995 | +0.5400 | +1.260% |
| default / tpch / 8.sql | 25.4220 | 0.8885 | 25.8245 | 0.7168 | +0.4025 | +1.583% |
| default / tpch / 9.sql | 108.3600 | 1.8605 | 110.2705 | 5.8935 | +1.9105 | +1.763% |
| default / tpch / 10.sql | 65.1645 | 0.6033 | 65.6305 | 1.4573 | +0.4660 | +0.715% |
| default / tpch / 11.sql | 8.1800 | 0.1250 | 8.2325 | 0.0875 | +0.0525 | +0.642% |
| default / tpch / 13.sql | 60.2760 | 0.7477 | 61.2765 | 1.8003 | +1.0005 | +1.660% |
| default / tpch / 15.sql | 28.6645 | 1.9120 | 28.8310 | 0.9830 | +0.1665 | +0.581% |
| default / tpch / 17.sql | 21.9065 | 0.3732 | 22.2205 | 0.4237 | +0.3140 | +1.433% |
| default / tpch / 19.sql | 17.8575 | 0.5788 | 18.2525 | 0.6795 | +0.3950 | +2.212% |
| default / tpch / 20.sql | 32.2445 | 1.0727 | 32.4765 | 0.2875 | +0.2320 | +0.720% |
| default / tpch / 21.sql | 44.3610 | 3.3093 | 44.5235 | 0.4962 | +0.1625 | +0.366% |
| default / tpch / 22.sql | 9.1985 | 0.4462 | 10.2790 | 0.6810 | +1.0805 | +11.746% |
| compiled / clickbench / 0.sql | 0.0170 | 0.0010 | 0.0180 | 0.0010 | +0.0010 | +5.882% |
| compiled / clickbench / 3.sql | 0.0650 | 0.0038 | 0.0690 | 0.0052 | +0.0040 | +6.154% |
| compiled / clickbench / 5.sql | 0.2210 | 0.0100 | 0.2340 | 0.0145 | +0.0130 | +5.882% |
| compiled / clickbench / 6.sql | 0.3040 | 0.0247 | 0.3145 | 0.0108 | +0.0105 | +3.454% |
| compiled / clickbench / 7.sql | 12.7860 | 0.1015 | 12.8530 | 0.0935 | +0.0670 | +0.524% |
| compiled / clickbench / 9.sql | 216.9540 | 4.3633 | 218.1140 | 4.9322 | +1.1600 | +0.535% |
| compiled / clickbench / 10.sql | 30.3375 | 0.3525 | 30.6215 | 0.4635 | +0.2840 | +0.936% |
| compiled / clickbench / 12.sql | 445.9275 | 3.1613 | 450.0160 | 4.5560 | +4.0885 | +0.917% |
| compiled / clickbench / 13.sql | 702.8910 | 4.6822 | 706.0710 | 2.1075 | +3.1800 | +0.452% |
| compiled / clickbench / 14.sql | 454.1545 | 4.2890 | 461.2480 | 4.5655 | +7.0935 | +1.562% |
| compiled / clickbench / 16.sql | 622.0735 | 8.0797 | 626.5875 | 5.8345 | +4.5140 | +0.726% |
| compiled / clickbench / 17.sql | 7.7270 | 0.1302 | 8.0115 | 0.4170 | +0.2845 | +3.682% |
| compiled / clickbench / 18.sql | 968.8980 | 9.3648 | 978.8445 | 17.0973 | +9.9465 | +1.027% |
| compiled / clickbench / 20.sql | 515.6105 | 5.2280 | 537.3270 | 2.9400 | +21.7165 | +4.212% |
| compiled / clickbench / 21.sql | 728.9495 | 8.4272 | 750.3420 | 3.9327 | +21.3925 | +2.935% |
| compiled / clickbench / 22.sql | 1376.1415 | 8.3725 | 1381.2180 | 8.1780 | +5.0765 | +0.369% |
| compiled / clickbench / 25.sql | 215.8415 | 3.6630 | 222.5155 | 4.9098 | +6.6740 | +3.092% |
| compiled / clickbench / 26.sql | 18.0900 | 0.5552 | 18.1505 | 1.0418 | +0.0605 | +0.334% |
| compiled / clickbench / 27.sql | 522.0295 | 2.9535 | 522.7545 | 5.0518 | +0.7250 | +0.139% |
| compiled / clickbench / 30.sql | 262.9140 | 1.9185 | 263.6665 | 1.1727 | +0.7525 | +0.286% |
| compiled / clickbench / 33.sql | 0.4785 | 0.0105 | 0.4835 | 0.0343 | +0.0050 | +1.045% |
| compiled / clickbench / 34.sql | 0.4950 | 0.0108 | 0.5000 | 0.0120 | +0.0050 | +1.010% |
| compiled / clickbench / 36.sql | 19.4490 | 3.4005 | 23.7935 | 8.1277 | +4.3445 | +22.338% |
| compiled / clickbench / 38.sql | 14.0240 | 1.4440 | 14.3250 | 0.8247 | +0.3010 | +2.146% |
| compiled / tpch / 1.sql | 121.0860 | 1.9920 | 123.6655 | 1.5775 | +2.5795 | +2.130% |
| compiled / tpch / 2.sql | 15.8445 | 0.5358 | 16.1255 | 0.8310 | +0.2810 | +1.773% |
| compiled / tpch / 8.sql | 24.9500 | 0.5840 | 25.2510 | 0.7153 | +0.3010 | +1.206% |
| compiled / tpch / 9.sql | 106.7245 | 2.5318 | 106.7785 | 2.2410 | +0.0540 | +0.051% |
| compiled / tpch / 12.sql | 15.2195 | 0.2258 | 15.6220 | 0.3603 | +0.4025 | +2.645% |
| compiled / tpch / 14.sql | 8.8825 | 0.1448 | 8.9170 | 0.1775 | +0.0345 | +0.388% |
| compiled / tpch / 22.sql | 9.5215 | 1.5580 | 9.8310 | 1.1245 | +0.3095 | +3.251% |

## Delivery and limits

The measured runtime includes the function-only brew-expr namespace. Final maintained-document changes are validated separately; final-candidate-validation.json requires an actual release rebuild to match the measured binary bytes and confirms release dependencies do not enable test-counters. Documentation-only changes do not repeat query measurements.

Raw logs, source and binary identities, resolved configuration, samples and per-query comparisons stay under target/ and are not committed. Remote PR CI is user-waived; it is unexecuted/unverified. Functional passage and the raw main performance comparison do not erase slower queries or establish user performance acceptance.

The full confirmation q15 default median was 28.6645 to 28.8310 ms (+0.1665 ms); default ClickBench q32 was 386.1700 to 385.1240 ms (-1.0460 ms). same-runtime-confirmation.json verifies identical initial and confirmation candidate bytes.
