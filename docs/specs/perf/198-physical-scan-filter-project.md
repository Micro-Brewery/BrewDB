# 198. Physical scan/filter/project framework

## The problem

R20A introduces physical planning and executable input-slot views on the stored Scan/Filter/Project path. The risk is additional query preparation work, different predicate placement or loss of a runtime specialization. This note compares the existing algorithms through the old and new planning boundaries; it is not a claim that the remaining relation families have migrated.

The initial TPC-H q15 result also needs investigation: its median rose from 28.7155 to 36.1000 ms. An original-prefix candidate/baseline/candidate control produced one candidate process at 48.8515 ms and another at 30.0275 ms, so the timing difference is not a stable value even for the same binary. All original samples remain part of the reported result.

## The change

Shared physical descriptors, layouts and column-slot views live in brew-physical-plan; brew-physical-planner selects source/projection, zone predicates and filter placement. The vectorized backend prepares the existing operators and expression steps. It retains dictionary evaluation, decimal fusion, runtime filters, cutoff and native scan loops. Function leases, constants and parameter-read tracking still use the original expression owner. No performance-specific runtime change was made during the subsequent controls or profiles.

## Reproduction and identities

Baseline merge base: `d028fd32cc171cc40c9cfb73d644a1afc78e6f43`. Its release bytes were built from `f852c517807604accb3fe0f682d58a157130007b`; the verified differences to the merge base are nine maintained Markdown files. Candidate runtime: `d8508a6e7359ed696171d5570a8ab7f5d7ddc4fe`. Source is the immutable Git snapshot recorded in target/r20a-physical-framework/candidate-source.json, excluding user documentation edits and ignored development drafts.

| Binary | SHA256 | Bytes |
| --- | --- | ---: |
| baseline | `9364f6ca708ecae168c5a46218cfb2c4d9978b47a8d9d6a3eae6f62e749edaed` | 38908288 |
| candidate | `a0be56435d238770978aed0842ab53076bbbe6cece807285d6d5e5720b1c39ea` | 39013048 |

Both builds use the same machine, data and release settings, including configured x86-64-v3 and branch alignment. The existing querybrew conf/clickbench-local.json and conf/tpch-sf10.json workloads retain all 43 ClickBench and 22 SF10 TPC-H queries, 40 worker threads, 3 warmups and 10 repetitions. Derived configurations select BrewDB and explicit binary/output paths. Compiled requests set engine=compiled and qc_tier=direct with existing admission fallback. Builds and benchmark processes run sequentially.

Candidate default suites run cargo xtask bench --config <configuration> default; baseline and compiled suites invoke the same benchmark.py runner directly. Exact commands, environments, resolved configs and the candidate wrapper manifest are retained alongside each suite. No source, configuration or query excludes a slow case. Database SHA256 identities were recorded before and after the main comparison.

## Results

Values below sum the per-query server-time medians in milliseconds; they are not the runner display's sum of means. All 260 side/mode/query rows succeed, with ten samples each.

| Requested mode | Suite | Baseline ms | Candidate ms | Change |
| --- | --- | ---: | ---: | ---: |
| default | clickbench | 2830.0265 | 2831.1840 | +0.041% |
| default | tpch | 776.0475 | 782.6035 | +0.845% |
| compiled | clickbench | 25989.6155 | 26074.6255 | +0.327% |
| compiled | tpch | 1865.8800 | 1897.1990 | +1.679% |

Positive differences are retained. For example, compiled ClickBench q28 adds 44.5515 ms against IQRs of 113.1635/228.6948 ms, and q32 adds 43.9795 ms against 26.8563/77.9077 ms. These distributions and the q15 process variability require review; aggregate near-equality does not prove every query unchanged.

### q15 original-prefix controls

The controls retain TPC-H queries 1-15, in their original order and with the same per-query warmups, repetitions and worker count. Each row is a fresh resident process. A/A uses the identical baseline binary in all roles; C/C uses the identical candidate binary in all roles. These are diagnostic controls, not replacements for the full suite.

| Condition | Actual binary | q15 median ms | IQR ms |
| --- | --- | ---: | ---: |
| Original-prefix C/B/C, process 1 | candidate | 48.8515 | 1.6827 |
| Original-prefix C/B/C, process 2 | baseline | 28.3985 | 2.5490 |
| Original-prefix C/B/C, process 3 | candidate | 30.0275 | 2.2165 |
| Baseline A/A, process 1 | baseline | 28.0175 | 1.4883 |
| Baseline A/A, process 2 | baseline | 27.7270 | 2.1108 |
| Baseline A/A, process 3 | baseline | 28.4480 | 0.3277 |
| Candidate C/C, process 1 | candidate | 28.6330 | 0.8615 |
| Candidate C/C, process 2 | candidate | 28.5585 | 1.3870 |
| Candidate C/C, process 3 | candidate | 27.6225 | 1.3695 |

The final candidate C/C medians, 28.6330/28.5585/27.6225 ms, overlap the baseline A/A medians, 28.0175/27.7270/28.4480 ms. No runtime code changed between these runs. The earlier slow candidate process has 18.45 s system time and 2,131,468 minor faults over the prefix, versus 14.08 s and 1,724,375 in its adjacent baseline and 14.27 s and 1,781,937 in the later candidate. This supports a process-state contribution; it does not establish why that state arose or exclude a candidate interaction.

### q15 profiling evidence

The existing perf.py doctor, record and report commands run after ordinary controls and the separate metrics pass. They use the exact release binaries, isolated warm q15, privileged PMU access, 3-second counter windows, a 200-sample minimum and 99 Hz sampling. The profile differs from the ordinary original-prefix benchmark and includes engine work during client gaps. Its wall times are not acceptance measurements. No kernel setting was changed.

| Metric per successful profile execution | Baseline | Candidate | Change |
| --- | ---: | ---: | ---: |
| instructions | 769466128.981 | 781572066.962 | +1.57% |
| cycles | 1309421440.759 | 1322087009.288 | +0.97% |
| task-clock | 672.662 | 678.458 | +0.86% |
| cache-misses | 12864733.796 | 12831510.365 | -0.26% |
| page-faults | 4963.036 | 7383.887 | +48.78% |

Profiles contain 4,086/3,935 CPU samples, both above the minimum. Aggregate::sink and packed-column unpacking remain the leading hotspots; the new planning layer is not a leading sampled hotspot. Normalized instructions rise about 1.57%, cycles 0.97% and task-clock 0.86% in this diagnostic. Cache misses are similar; page faults increase. Kernel/libc unresolved frames and different profile conditions limit attribution. The measurements do not establish a stable 72% increase in execution work, and the slow-process cause remains unproven.

### Actual paths and resources

The reused CLI --metrics collector runs a separate single-pass, readonly, output-trash traversal of all queries at 40 threads and the runner's memory limit. Its 260 documents are evidence for actual execution choices and resources, not repeated latency samples. There are zero per-query backend/tier changes: compiled requests use direct on 32/43 ClickBench and 6/22 TPC-H queries, with the same fallback queries on both sides. All explicitly vectorized queries remain vectorized.

| Requested mode / suite | Side | Peak process RSS MiB | Maximum reported accounted MiB | CPU sum s | Physical/build wall sum ms |
| --- | --- | ---: | ---: | ---: | ---: |
| vectorized / clickbench | baseline | 15816.33 | 2589.32 | 90.296 | 33.063 |
| vectorized / tpch | baseline | 6543.24 | 372.30 | 25.367 | 6.066 |
| compiled / clickbench | baseline | 26908.89 | 0.02 | 28.738 | 33.883 |
| compiled / tpch | baseline | 6641.43 | 366.40 | 17.147 | 13.102 |
| vectorized / clickbench | candidate | 15815.44 | 2588.54 | 91.112 | 43.005 |
| vectorized / tpch | candidate | 6575.45 | 372.42 | 25.296 | 6.200 |
| compiled / clickbench | candidate | 26923.46 | 0.02 | 28.544 | 32.150 |
| compiled / tpch | candidate | 6617.01 | 366.39 | 17.363 | 13.157 |

These resource and phase totals have one sample per query and include process/cache-state effects. In particular, vectorized ClickBench physical/build wall sum rises from 33.063 to 43.005 ms in this pass; it is not a repeated estimate of preparation overhead. q15 has identical operator kinds and row counts, reported accounted peak 111,202,176 bytes, and single-pass physical wall 0.1904/0.2124 ms. Read/decode counters are zero in this capture and are not proof of absent I/O or decoding.

## Correctness and delivery status

Complete local cargo xtask ci --full passes 7,787 tests, zero failures and 3 existing ignored measurements, including actual Rust1.88 and corpus7/7. Corpus fresh-artifact inventory identifies this candidate's brew, both physical crates and shell. Engine dependencies use opt-level2 with debug assertions and the generated parser uses debug1. An earlier attempt stopped at missing Panics documentation; it was corrected and the full gate rerun. No check was suppressed.

Performance measurements and diagnostics are complete. Performance acceptance is pending review of the retained positive results and q15 origin uncertainty; this note does not turn unresolved noise into a passed gate or authorize merging. Remote Bitbucket CI remains user-waived and unverified. Development task R20A remains awaiting review, and R20B is not started.

## Artifacts

- target/r20a-physical-framework/: frozen source hashes, G1 environments/logs/exit codes, corpus library/shell inventory and physical-crate provenance. Completed successful test executables were removed to reclaim 44.84 GiB after recording identities; logs, libraries, shell, corpus and historical benchmark data remain.
- target/querybrew/r20a-physical-framework/summary.json: all 130 paired per-query medians/IQRs and raw samples; runs.json/configs/results preserve all 260 side/mode/query rows.
- q15-controls/, q15-baseline-aa/, q15-candidate-cc/: original-prefix ordinary-user controls and process resources.
- q15-profile/: doctor, raw PMU samples/counters, manifests, per-execution normalization, call stacks and existing HTML report.
- execution-metrics/: all 260 raw documents, commands, resources, backend/tier comparison and phase summaries.

## Per-query medians and IQRs

### default: clickbench

| Query | Baseline median ms | IQR ms | Candidate median ms | IQR ms | Change |
| --- | ---: | ---: | ---: | ---: | ---: |
| 0.sql | 0.0185 | 0.0018 | 0.0180 | 0.0008 | -2.70% |
| 1.sql | 0.1020 | 0.0045 | 0.1055 | 0.0125 | +3.43% |
| 2.sql | 0.0915 | 0.0065 | 0.0880 | 0.0067 | -3.83% |
| 3.sql | 0.0660 | 0.0020 | 0.0650 | 0.0020 | -1.52% |
| 4.sql | 0.1095 | 0.0053 | 0.1065 | 0.0068 | -2.74% |
| 5.sql | 0.2265 | 0.0068 | 0.2325 | 0.0090 | +2.65% |
| 6.sql | 0.2585 | 0.0075 | 0.2515 | 0.0160 | -2.71% |
| 7.sql | 7.7815 | 2.8755 | 7.8295 | 2.8982 | +0.62% |
| 8.sql | 109.5620 | 0.6600 | 109.5065 | 0.7755 | -0.05% |
| 9.sql | 136.5280 | 1.1823 | 135.5185 | 1.6160 | -0.74% |
| 10.sql | 40.0970 | 0.4780 | 40.5210 | 1.5340 | +1.06% |
| 11.sql | 43.8055 | 1.1835 | 43.7555 | 1.6658 | -0.11% |
| 12.sql | 26.0870 | 0.6800 | 26.5480 | 5.4850 | +1.77% |
| 13.sql | 69.6995 | 1.1497 | 69.4535 | 1.1225 | -0.35% |
| 14.sql | 65.4680 | 2.4967 | 64.0135 | 1.9670 | -2.22% |
| 15.sql | 1.3115 | 0.6420 | 0.5550 | 0.5368 | -57.68% |
| 16.sql | 137.6210 | 1.1230 | 136.2175 | 0.8200 | -1.02% |
| 17.sql | 7.8355 | 0.1813 | 7.9435 | 0.3845 | +1.38% |
| 18.sql | 320.4430 | 2.3463 | 318.5030 | 4.3478 | -0.61% |
| 19.sql | 1.6750 | 0.1800 | 1.7325 | 0.0850 | +3.43% |
| 20.sql | 146.6930 | 5.5410 | 152.3255 | 9.7237 | +3.84% |
| 21.sql | 151.2690 | 4.6280 | 148.0305 | 1.5422 | -2.14% |
| 22.sql | 56.9165 | 0.5245 | 57.0525 | 1.1803 | +0.24% |
| 23.sql | 32.2240 | 2.2520 | 32.0930 | 2.5645 | -0.41% |
| 24.sql | 10.9435 | 0.8410 | 10.6005 | 0.4780 | -3.13% |
| 25.sql | 43.9010 | 1.3283 | 44.5760 | 2.4127 | +1.54% |
| 26.sql | 11.5335 | 0.8808 | 11.6340 | 0.4458 | +0.87% |
| 27.sql | 26.6575 | 0.0563 | 26.6295 | 0.1408 | -0.11% |
| 28.sql | 751.9550 | 14.0982 | 751.8000 | 6.0125 | -0.02% |
| 29.sql | 3.0715 | 0.0558 | 3.0230 | 0.0580 | -1.58% |
| 30.sql | 69.0615 | 0.8307 | 68.8235 | 0.5800 | -0.34% |
| 31.sql | 72.0820 | 0.4855 | 72.1165 | 0.6743 | +0.05% |
| 32.sql | 384.0680 | 17.5108 | 385.0330 | 8.4825 | +0.25% |
| 33.sql | 0.4945 | 0.0305 | 0.4980 | 0.0272 | +0.71% |
| 34.sql | 0.5005 | 0.0200 | 0.5105 | 0.0225 | +2.00% |
| 35.sql | 0.6025 | 0.0208 | 0.6285 | 0.0325 | +4.32% |
| 36.sql | 13.6520 | 3.2385 | 14.2100 | 4.2350 | +4.09% |
| 37.sql | 13.9850 | 0.8987 | 14.3100 | 0.7620 | +2.32% |
| 38.sql | 4.7830 | 0.1612 | 5.1830 | 1.7868 | +8.36% |
| 39.sql | 29.9320 | 1.3130 | 31.0790 | 2.7080 | +3.83% |
| 40.sql | 16.8250 | 4.2402 | 18.0935 | 1.9360 | +7.54% |
| 41.sql | 13.9180 | 0.6145 | 13.6620 | 0.4570 | -1.84% |
| 42.sql | 6.1710 | 0.4150 | 6.3075 | 0.5262 | +2.21% |

### default: tpch

| Query | Baseline median ms | IQR ms | Candidate median ms | IQR ms | Change |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1.sql | 23.9400 | 0.3418 | 23.6995 | 0.4955 | -1.00% |
| 2.sql | 15.4530 | 0.4650 | 15.6740 | 0.7227 | +1.43% |
| 3.sql | 45.4115 | 1.5798 | 45.5655 | 0.9495 | +0.34% |
| 4.sql | 10.0075 | 0.1512 | 9.8375 | 0.0858 | -1.70% |
| 5.sql | 69.8205 | 1.2317 | 70.3075 | 1.1105 | +0.70% |
| 6.sql | 9.9680 | 0.1153 | 10.0620 | 0.3620 | +0.94% |
| 7.sql | 42.5415 | 2.1342 | 41.7990 | 2.2330 | -1.75% |
| 8.sql | 25.0550 | 0.6170 | 25.6860 | 0.5788 | +2.52% |
| 9.sql | 108.0650 | 2.5665 | 107.8615 | 5.1453 | -0.19% |
| 10.sql | 65.6045 | 1.6565 | 65.6825 | 2.0480 | +0.12% |
| 11.sql | 8.3150 | 0.2790 | 8.2760 | 0.3103 | -0.47% |
| 12.sql | 15.6180 | 0.1290 | 15.6065 | 0.1417 | -0.07% |
| 13.sql | 60.0215 | 1.1430 | 60.3610 | 0.9973 | +0.57% |
| 14.sql | 8.9790 | 0.0665 | 9.1305 | 0.2210 | +1.69% |
| 15.sql | 28.7155 | 1.8302 | 36.1000 | 9.6260 | +25.72% |
| 16.sql | 68.4710 | 0.9823 | 67.8850 | 1.9202 | -0.86% |
| 17.sql | 22.3240 | 0.5595 | 22.0485 | 0.5797 | -1.23% |
| 18.sql | 42.5130 | 2.3520 | 43.4320 | 1.8300 | +2.16% |
| 19.sql | 18.4805 | 0.7310 | 17.9390 | 0.4475 | -2.93% |
| 20.sql | 32.7720 | 0.3953 | 32.3325 | 1.5420 | -1.34% |
| 21.sql | 44.6655 | 0.5710 | 44.6185 | 0.5635 | -0.11% |
| 22.sql | 9.3060 | 0.9412 | 8.6990 | 0.5223 | -6.52% |

### compiled: clickbench

| Query | Baseline median ms | IQR ms | Candidate median ms | IQR ms | Change |
| --- | ---: | ---: | ---: | ---: | ---: |
| 0.sql | 0.0185 | 0.0027 | 0.0185 | 0.0010 | +0.00% |
| 1.sql | 0.0995 | 0.0045 | 0.1135 | 0.0122 | +14.07% |
| 2.sql | 0.0930 | 0.0110 | 0.1105 | 0.0105 | +18.82% |
| 3.sql | 0.0675 | 0.0055 | 0.0860 | 0.0112 | +27.41% |
| 4.sql | 0.1105 | 0.0205 | 0.1690 | 0.0130 | +52.94% |
| 5.sql | 0.2300 | 0.0185 | 0.2925 | 0.0310 | +27.17% |
| 6.sql | 0.3175 | 0.0305 | 0.3810 | 0.0755 | +20.00% |
| 7.sql | 12.8340 | 0.1837 | 13.0410 | 0.2018 | +1.61% |
| 8.sql | 208.7545 | 0.3148 | 210.1280 | 8.2837 | +0.66% |
| 9.sql | 219.8015 | 7.5112 | 217.8105 | 6.4520 | -0.91% |
| 10.sql | 30.1825 | 0.2288 | 30.3650 | 0.3903 | +0.60% |
| 11.sql | 32.0785 | 0.2533 | 32.1585 | 0.2337 | +0.25% |
| 12.sql | 436.1275 | 1.7578 | 436.3960 | 4.7845 | +0.06% |
| 13.sql | 685.1340 | 5.0915 | 682.7895 | 5.1750 | -0.34% |
| 14.sql | 450.4540 | 5.5045 | 447.9800 | 6.1173 | -0.55% |
| 15.sql | 0.5275 | 0.0213 | 0.5635 | 0.0107 | +6.82% |
| 16.sql | 612.3665 | 6.4555 | 618.7605 | 12.4275 | +1.04% |
| 17.sql | 8.8205 | 1.8060 | 8.0880 | 0.3258 | -8.30% |
| 18.sql | 968.2460 | 5.7440 | 967.4730 | 15.1877 | -0.08% |
| 19.sql | 1.4180 | 0.2157 | 1.7255 | 0.2745 | +21.69% |
| 20.sql | 524.2485 | 3.4832 | 519.6010 | 3.5312 | -0.89% |
| 21.sql | 738.3960 | 7.3255 | 730.9525 | 8.5177 | -1.01% |
| 22.sql | 1364.6290 | 8.4768 | 1367.9965 | 6.5188 | +0.25% |
| 23.sql | 50.8195 | 3.8760 | 49.8100 | 1.9682 | -1.99% |
| 24.sql | 19.1485 | 0.6527 | 17.4610 | 0.8528 | -8.81% |
| 25.sql | 217.2065 | 4.8268 | 219.9055 | 2.2703 | +1.24% |
| 26.sql | 18.5110 | 0.7537 | 17.9415 | 0.5243 | -3.08% |
| 27.sql | 515.7790 | 3.5308 | 519.1955 | 2.7670 | +0.66% |
| 28.sql | 17388.4425 | 113.1635 | 17432.9940 | 228.6948 | +0.26% |
| 29.sql | 3.0675 | 0.0817 | 3.0300 | 0.1010 | -1.22% |
| 30.sql | 260.5855 | 2.0845 | 261.8935 | 2.0258 | +0.50% |
| 31.sql | 275.0705 | 2.0435 | 275.6270 | 1.6550 | +0.20% |
| 32.sql | 819.4680 | 26.8563 | 863.4475 | 77.9077 | +5.37% |
| 33.sql | 0.4835 | 0.0242 | 0.4825 | 0.0145 | -0.21% |
| 34.sql | 0.4845 | 0.0132 | 0.5075 | 0.0178 | +4.75% |
| 35.sql | 0.5855 | 0.0100 | 0.6195 | 0.0145 | +5.81% |
| 36.sql | 21.7045 | 3.5658 | 20.5820 | 10.4000 | -5.17% |
| 37.sql | 12.8870 | 1.4407 | 15.2110 | 1.8347 | +18.03% |
| 38.sql | 14.4310 | 0.8365 | 14.0760 | 0.2745 | -2.46% |
| 39.sql | 52.8540 | 6.5873 | 51.6515 | 3.8695 | -2.28% |
| 40.sql | 7.7265 | 0.4372 | 7.3620 | 0.3600 | -4.72% |
| 41.sql | 7.9540 | 0.4057 | 8.0310 | 0.4178 | +0.97% |
| 42.sql | 7.4515 | 0.4495 | 7.7970 | 0.8143 | +4.64% |

### compiled: tpch

| Query | Baseline median ms | IQR ms | Candidate median ms | IQR ms | Change |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1.sql | 120.3930 | 1.6157 | 121.4625 | 1.5902 | +0.89% |
| 2.sql | 15.1825 | 0.6275 | 15.3440 | 0.5713 | +1.06% |
| 3.sql | 257.0825 | 3.3773 | 257.7480 | 6.0587 | +0.26% |
| 4.sql | 9.2650 | 0.2155 | 9.3345 | 0.1617 | +0.75% |
| 5.sql | 576.1230 | 6.3500 | 603.0045 | 35.6305 | +4.67% |
| 6.sql | 24.1335 | 0.1695 | 24.0945 | 0.1820 | -0.16% |
| 7.sql | 284.9650 | 2.1760 | 287.8210 | 1.6435 | +1.00% |
| 8.sql | 24.8135 | 0.5240 | 24.7640 | 0.5885 | -0.20% |
| 9.sql | 107.3070 | 2.1820 | 105.9330 | 1.2338 | -1.28% |
| 10.sql | 64.7405 | 2.6465 | 64.0265 | 0.2660 | -1.10% |
| 11.sql | 8.1425 | 0.2200 | 8.1760 | 0.1478 | +0.41% |
| 12.sql | 15.5195 | 0.0872 | 15.2730 | 0.0467 | -1.59% |
| 13.sql | 61.2565 | 1.1803 | 61.2695 | 0.5697 | +0.02% |
| 14.sql | 8.8730 | 0.1015 | 8.8105 | 0.1685 | -0.70% |
| 15.sql | 27.0185 | 0.5538 | 28.5310 | 1.9238 | +5.60% |
| 16.sql | 68.7305 | 1.1822 | 68.2260 | 1.7952 | -0.73% |
| 17.sql | 22.6880 | 0.4287 | 22.1685 | 0.5405 | -2.29% |
| 18.sql | 42.5070 | 1.4085 | 43.0940 | 1.7812 | +1.38% |
| 19.sql | 41.1635 | 0.4710 | 41.6365 | 0.6905 | +1.15% |
| 20.sql | 32.7370 | 1.0217 | 32.6170 | 0.9060 | -0.37% |
| 21.sql | 44.2680 | 0.4975 | 44.5345 | 2.2878 | +0.60% |
| 22.sql | 8.9705 | 0.4883 | 9.3300 | 1.3722 | +4.01% |

