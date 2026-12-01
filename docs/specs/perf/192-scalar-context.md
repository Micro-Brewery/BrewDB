# Text, temporal, JSON and scoped scalar migration

Date: 2026-12-01.

## Observed symptom and reproduction

R07 moves scalar signatures, text/regex, temporal/time-zone, JSON and relevant PostgreSQL computations, literal preparation, and explicitly captured function services into their owners. Engine and server retain existing resource ownership. The target is 23ad28af71e937fa4bd1ddc32b5800473a2c9612; the initial runtime candidate was 66f90baadd574fd80fa05b21b4ff56e8b93320e5.

The initial complete default comparison found ClickBench q22 at 55.8520 ms baseline and 100.8735 ms candidate (+45.0215 ms, +80.609%). Its WHERE clause combines Title LIKE '%Google%', URL NOT LIKE '%.google.%' and SearchPhrase <> ''. The aggregate and ordering are unchanged. Candidate/baseline/candidate controls kept the original query prefix 0.sql through 22.sql, native data, 40 threads, 3 warmups and 10 repetitions. Baseline was 56.5695 ms (IQR 0.8480); candidate runs were 98.7930 ms (IQR 5.4800) and 101.4270 ms (IQR 2.9178), differences +74.640% and +79.296%. The remaining initial main comparison was cancelled before completion to investigate and repair this confirmed regression; it is not a passed full performance gate.

## Analysis and solution

The existing vector evaluator threads the survivors of earlier predicates into later LIKE calls. At most one quarter of a chunk survives, so gathering only those arguments retains the stable string dictionary while avoiding a full batch scan. That branch recognized Step::Function only; migrated scalar calls arrive as Step::Registered and fell through to full-batch evaluation.

The repair uses the selected implementation's trusted builtin_lowering capability to admit the same survivor optimization, then invokes that implementation with the gathered operands and explicit narrowed row count. The old path retains its Recipe. A same-named extension without the capability remains opaque. No trait downcast, runtime registry lookup or function-name replacement was added. A focused regression test counts the actual rows presented to both trusted and untagged callbacks: one survivor versus the original batch of four, with the same selected output.

Querybrew perf.py doctor found ordinary-UID hardware counters unavailable (perf_event_paranoid=4). The existing read-only sudo perf capability provided paired record captures without changing kernel settings or permissions. Each profile repeats the one warm query in separate windows with warmup 3, 2-second rounds, maximum 5-second sampling and 199 Hz; this differs from ordinary-UID original-prefix timings. perf.py report produced the comparison report.

| Diagnostic per execution | Baseline | Initial candidate | Difference |
|---|---:|---:|---:|
| instructions | 5452207992 | 9573805809 | +75.595% |
| cycles | 5009826954 | 7545941889 | +50.623% |
| branches | 1039054320 | 1814409810 | +74.621% |
| branch-misses | 30726611 | 44956879 | +46.313% |
| cache-misses | 21994049 | 33111014 | +50.545% |

The like_stable hotspot occupied 877/11,224 baseline samples (7.814%) and 2,607/10,937 candidate samples (23.837%). This and the extra retired instructions support the additional LIKE work identified in source. Unresolved samples were 15.235% and 13.267%, respectively; the profiles do not attribute every cycle. Their raw counters include query/client gaps and do not replace the ordinary-UID measurements.

## Final verification and identities

The repaired runtime is f333b472a01a97b14ea9f88f0803d1458e69e996. It passed the complete cargo xtask ci --full gate in 17.8 minutes: 7,746 tests, zero failures, the original three ignored cases and 334 result groups. The actual Rust 1.88 MSRV and external corpus 7/7 ran. All 1,914 exported tracked source files, the actual candidate library/shell linkage, opt-level=2, debug assertions and parser debug=1 were verified. Unchanged optimized dependencies retained their recorded compiler invocations only after transitive package/workspace input and library-hash checks. The engine compiled during the final gate. The separate harness revision is 96bc2b8b67a48af56d351b4dff6e56ee09175ded; its original Cargo.lock and unrelated user inputs were preserved.

The exact strict environment, command, stage results, ignored case names and source manifest are in target/r07-scalar-context/g1-summary.json and g1-provenance.json. The environment retains CARGO_INCREMENTAL=0, CARGO_PROFILE_DEV_DEBUG=line-tables-only, RUSTDOCFLAGS=-D warnings and RUSTFLAGS="-D warnings -C target-cpu=x86-64-v3 -C llvm-args=--x86-branches-within-32B-boundaries".

The final comparison uses the same native data and settings, sequentially on one machine: 40 threads, 3 warmups and 10 measured repetitions for every query. The existing clean Querybrew runner is 067d5d0d118c55ad1df0fd26a8cac583e390f1e5. Derived configurations select BrewDB and its binary/output paths from conf/clickbench-local.json and conf/tpch-sf10.json; workload fields and all 43/22 queries remain unchanged. Candidate release builds and default suite execution use cargo xtask bench --config <derived-config> default. Baseline, compiled/direct and control runs use the stock benchmark.py -j <config> default from the Querybrew checkout. Every exact command, environment, PID, elapsed time and exit code is recorded in its status JSON and log.

The baseline is the accepted R06 release built from runtime 7cd55ce92a6bae4a4203ce6394ccd82099159789. The tracked input audit against target 23ad28af71e937fa4bd1ddc32b5800473a2c9612 finds only two Markdown differences; source/build configuration is unchanged. The binary hash is checked before copying. All baseline timing samples are fresh. Data hashes and unchanged file identities are retained before/after measurement.

| Binary | SHA-256 |
|---|---|
| baseline | `52ac761d490853badd01ddce717a75f7bcd691aaf0546670505a19c31ae4f73c` |
| initial candidate 66f90ba | `d2fb33463308a678e9274dbe72d215654a23f3dfd3b00f95fedecdfd7cd4b1e2` |
| final runtime f333b47 | `973ee24ceac3e0abf41f5d8143304530aaa9860110422307af5c38ef27a5d731` |

The delivered documentation updates do not change runtime code. final-candidate-validation.json records static checks, the final documentation overlay and a release rebuild required to match the measured CLI byte for byte, with test-counters absent from the release dependency features. Generated logs, binaries, data and profiles stay under target/ and are not committed. Remote PR CI is waived by the user; it is not executed or verified.

## Main comparison

All eight side/suite runs succeeded: 260 query rows, zero errors or timeouts. Requested compiled/direct mode does not establish that every query avoided the existing backend admission fallback. Values are server-timer sums of individual query medians in milliseconds; they are not total benchmark wall time or a causal optimization claim. Client elapsed medians/IQRs and command-level time-v resources are retained separately; cargo resource files include compilation.

| Requested mode | Suite | Queries | Baseline sum ms | Candidate sum ms | Difference |
|---|---|---:|---:|---:|---:|
| default | clickbench | 43 | 2840.1700 | 2836.8430 | -0.117% |
| default | tpch | 22 | 772.9160 | 777.7345 | +0.623% |
| compiled | clickbench | 43 | 26056.4720 | 25899.8340 | -0.601% |
| compiled | tpch | 22 | 1937.5490 | 1825.0750 | -5.805% |
| Combined | both modes | 130 comparisons | 31607.1070 | 31339.4865 | -0.847% |

The repaired default q22 is 55.8280 ms baseline (IQR 0.7408) and 56.1735 ms candidate (IQR 0.5178), +0.3455 ms/+0.619%. This separate final comparison confirms removal of the large initial regression. Each positive per-query difference remains visible below.

## Original-prefix controls

After the complete main comparison, selected default/compiled ClickBench prefixes run candidate, baseline, candidate, with the same native data, threads, warmups and repetitions. The default prefix is 0.sql through 25.sql and the compiled prefix is 0.sql through 23.sql. Keeping earlier queries preserves their process/allocator history. The selected targets are diagnostic, not a new acceptance threshold. Every prefix query is retained in controls/summary.json.

| Request / query | Control baseline ms / IQR | Candidate 1 ms / IQR | Candidate 2 ms / IQR | Differences ms | Differences |
|---|---:|---:|---:|---|---|
| default / 18.sql | 325.9285 / 3.4900 | 318.3175 / 2.5903 | 322.3855 / 4.7620 | -7.6110, -3.5430 | -2.335%, -1.087% |
| default / 23.sql | 33.2980 / 2.6442 | 30.3420 / 1.8175 | 33.1345 / 2.0832 | -2.9560, -0.1635 | -8.877%, -0.491% |
| default / 25.sql | 43.7850 / 1.9875 | 45.6015 / 2.6950 | 44.9890 / 1.5460 | +1.8165, +1.2040 | +4.149%, +2.750% |
| compiled / 8.sql | 209.2890 / 5.8300 | 208.8825 / 4.0780 | 209.8875 / 4.4945 | -0.4065, +0.5985 | -0.194%, +0.286% |
| compiled / 18.sql | 945.9955 / 9.4807 | 947.0370 / 8.7903 | 940.2775 / 11.4563 | +1.0415, -5.7180 | +0.110%, -0.604% |
| compiled / 20.sql | 519.5505 / 2.8557 | 523.1725 / 4.2850 | 515.4355 / 3.3840 | +3.6220, -4.1150 | +0.697%, -0.792% |
| compiled / 21.sql | 717.8550 / 5.7493 | 726.0470 / 4.9457 | 722.0605 / 3.5290 | +8.1920, +4.2055 | +1.141%, +0.586% |
| compiled / 22.sql | 1349.4600 / 8.3515 | 1356.6070 / 7.5918 | 1345.5790 / 4.5710 | +7.1470, -3.8810 | +0.530%, -0.288% |
| compiled / 23.sql | 49.8490 / 3.5625 | 50.6495 / 0.9097 | 50.4685 / 4.0827 | +0.8005, +0.6195 | +1.606%, +1.243% |

Default q18/q23 and compiled q8/q18/q20/q22 do not retain a positive sign in both controls. Positive selected differences remain for default q25 (+1.2040 to +1.8165 ms), compiled q21 (+4.2055 to +8.1920 ms) and compiled q23 (+0.6195 to +0.8005 ms). These results are retained for performance acceptance; a lower aggregate does not establish a per-query pass.

Additional compiled diagnostics run only 30.sql and 39.sql in that order, candidate/baseline/candidate, after the prefix controls. They omit the original prefix and cannot replace or disprove main-sample differences. q39's isolated absolute latency differs substantially from its main-prefix latency, demonstrating why this condition must be kept distinct.

| Isolated query | Baseline ms / IQR | Candidate 1 ms / IQR | Candidate 2 ms / IQR | Differences ms |
|---|---:|---:|---:|---|
| 30.sql | 260.1440 / 3.7922 | 262.3425 / 1.7015 | 261.6655 / 2.3300 | +2.1985, +1.5215 |
| 39.sql | 95.9850 / 3.7742 | 93.6135 / 2.0175 | 95.0100 / 3.0535 | -2.3715, -0.9750 |

## Profiles of residual differences

The same perf.py doctor/record/report workflow captured paired final-binary profiles for default q25 and compiled q20/q21 after every ordinary-UID timing run completed. It uses the existing sudo perf capability and the separate repeated-query conditions described above; no system settings or permissions were changed. Counters are normalized by recorded executions.

| Request / query | Instructions change | Cycles change | Unresolved samples baseline / candidate |
|---|---:|---:|---:|
| compiled / 20.sql | +0.032% | -0.202% | 53.22% / 53.43% |
| compiled / 21.sql | +0.043% | +0.049% | 50.69% / 51.36% |
| default / 25.sql | +0.043% | -0.133% | 12.35% / 12.40% |

q25's resolved hotspots remain select_against_rank, against_code and picked_flat. The compiled profiles retain native string construction/read hotspots and about half of samples remain unresolved. The independent diagnostic windows show no instruction increase comparable to initial q22; they do not establish the cause of the remaining timing differences or rule out a real latency difference. No specific code-placement, cache or scheduling cause is claimed. Performance measurements and diagnostic work are complete; the recorded positive differences remain subject to acceptance before merge.

## Per-query server medians and IQRs

Quartiles use inclusive linear interpolation over ten measured samples. Display values are rounded; per-query-comparison.csv and performance-summary.json retain full precision, original samples and client-elapsed counterparts. Positive values are not clipped.

### default clickbench

| Query | Baseline ms | Baseline IQR ms | Candidate ms | Candidate IQR ms | Difference ms | Difference |
|---|---:|---:|---:|---:|---:|---:|
| 0.sql | 0.0180 | 0.0010 | 0.0175 | 0.0010 | -0.0005 | -2.778% |
| 1.sql | 0.1020 | 0.0085 | 0.1005 | 0.0082 | -0.0015 | -1.471% |
| 2.sql | 0.0850 | 0.0075 | 0.0890 | 0.0075 | +0.0040 | +4.706% |
| 3.sql | 0.0675 | 0.0050 | 0.0870 | 0.0077 | +0.0195 | +28.889% |
| 4.sql | 0.1065 | 0.0117 | 0.1455 | 0.0117 | +0.0390 | +36.620% |
| 5.sql | 0.2245 | 0.0130 | 0.2510 | 0.0090 | +0.0265 | +11.804% |
| 6.sql | 0.2455 | 0.0100 | 0.2765 | 0.0217 | +0.0310 | +12.627% |
| 7.sql | 10.6125 | 2.6322 | 8.4575 | 2.7460 | -2.1550 | -20.306% |
| 8.sql | 109.5855 | 0.8918 | 109.5190 | 0.9182 | -0.0665 | -0.061% |
| 9.sql | 136.3415 | 0.7492 | 136.1525 | 1.2010 | -0.1890 | -0.139% |
| 10.sql | 41.5815 | 1.4970 | 40.4830 | 1.3203 | -1.0985 | -2.642% |
| 11.sql | 44.1630 | 1.2630 | 43.0490 | 1.2948 | -1.1140 | -2.522% |
| 12.sql | 25.7110 | 0.7767 | 26.4130 | 0.7543 | +0.7020 | +2.730% |
| 13.sql | 69.1050 | 0.3593 | 69.7220 | 2.7462 | +0.6170 | +0.893% |
| 14.sql | 63.8615 | 0.9462 | 62.3965 | 1.7570 | -1.4650 | -2.294% |
| 15.sql | 0.5345 | 0.2765 | 0.6210 | 0.1577 | +0.0865 | +16.183% |
| 16.sql | 136.0770 | 1.1608 | 136.5990 | 0.7597 | +0.5220 | +0.384% |
| 17.sql | 9.0980 | 1.8217 | 7.8960 | 0.1508 | -1.2020 | -13.212% |
| 18.sql | 318.1860 | 4.1963 | 320.9215 | 5.4370 | +2.7355 | +0.860% |
| 19.sql | 1.7475 | 0.1238 | 1.7765 | 0.1505 | +0.0290 | +1.660% |
| 20.sql | 145.8880 | 8.0530 | 145.8075 | 5.8955 | -0.0805 | -0.055% |
| 21.sql | 148.7815 | 2.9965 | 149.3575 | 1.5788 | +0.5760 | +0.387% |
| 22.sql | 55.8280 | 0.7408 | 56.1735 | 0.5177 | +0.3455 | +0.619% |
| 23.sql | 33.4610 | 3.0977 | 34.5905 | 3.2220 | +1.1295 | +3.376% |
| 24.sql | 10.5700 | 0.3052 | 10.7820 | 0.3282 | +0.2120 | +2.006% |
| 25.sql | 43.8690 | 2.0412 | 44.8765 | 1.6873 | +1.0075 | +2.297% |
| 26.sql | 11.5395 | 0.8382 | 11.4155 | 0.4102 | -0.1240 | -1.075% |
| 27.sql | 26.5935 | 0.2458 | 26.5305 | 0.4068 | -0.0630 | -0.237% |
| 28.sql | 761.6580 | 13.0490 | 760.0955 | 11.4760 | -1.5625 | -0.205% |
| 29.sql | 2.9660 | 0.1018 | 2.9630 | 0.0535 | -0.0030 | -0.101% |
| 30.sql | 68.6205 | 0.5260 | 68.5020 | 0.8742 | -0.1185 | -0.173% |
| 31.sql | 71.9130 | 0.4563 | 72.0185 | 0.7230 | +0.1055 | +0.147% |
| 32.sql | 383.6960 | 10.4480 | 380.7735 | 6.1492 | -2.9225 | -0.762% |
| 33.sql | 0.6665 | 0.3872 | 0.6140 | 0.2722 | -0.0525 | -7.877% |
| 34.sql | 0.4915 | 0.0113 | 0.4945 | 0.0138 | +0.0030 | +0.610% |
| 35.sql | 0.5930 | 0.0250 | 0.5915 | 0.0257 | -0.0015 | -0.253% |
| 36.sql | 14.8760 | 6.6860 | 15.7875 | 4.7453 | +0.9115 | +6.127% |
| 37.sql | 14.2710 | 0.9098 | 14.1520 | 0.6810 | -0.1190 | -0.834% |
| 38.sql | 4.7660 | 0.2268 | 5.1185 | 0.3900 | +0.3525 | +7.396% |
| 39.sql | 32.2205 | 2.6940 | 32.9175 | 2.5563 | +0.6970 | +2.163% |
| 40.sql | 19.2845 | 1.3197 | 18.4490 | 4.1407 | -0.8355 | -4.332% |
| 41.sql | 13.8685 | 0.8805 | 13.4110 | 0.7270 | -0.4575 | -3.299% |
| 42.sql | 6.2950 | 1.0110 | 6.4480 | 1.0215 | +0.1530 | +2.431% |

### default tpch

| Query | Baseline ms | Baseline IQR ms | Candidate ms | Candidate IQR ms | Difference ms | Difference |
|---|---:|---:|---:|---:|---:|---:|
| 1.sql | 23.6805 | 0.1240 | 24.0630 | 0.5960 | +0.3825 | +1.615% |
| 2.sql | 15.5140 | 0.2300 | 15.7905 | 0.4410 | +0.2765 | +1.782% |
| 3.sql | 45.2045 | 0.4518 | 45.1050 | 1.5055 | -0.0995 | -0.220% |
| 4.sql | 9.7050 | 0.0777 | 9.6375 | 0.1830 | -0.0675 | -0.696% |
| 5.sql | 70.5680 | 0.7867 | 70.7290 | 0.4170 | +0.1610 | +0.228% |
| 6.sql | 10.1125 | 0.3682 | 10.0835 | 0.2278 | -0.0290 | -0.287% |
| 7.sql | 43.1210 | 0.5888 | 42.6125 | 1.6130 | -0.5085 | -1.179% |
| 8.sql | 25.3705 | 0.5182 | 25.4860 | 0.3322 | +0.1155 | +0.455% |
| 9.sql | 107.7875 | 0.6115 | 108.4985 | 3.0730 | +0.7110 | +0.660% |
| 10.sql | 64.5730 | 2.0208 | 64.7285 | 1.1498 | +0.1555 | +0.241% |
| 11.sql | 8.1595 | 0.2715 | 8.1350 | 0.2363 | -0.0245 | -0.300% |
| 12.sql | 15.7265 | 0.2007 | 15.3345 | 0.1453 | -0.3920 | -2.493% |
| 13.sql | 60.0665 | 0.5415 | 60.5500 | 1.0335 | +0.4835 | +0.805% |
| 14.sql | 9.0355 | 0.0958 | 9.1355 | 0.3085 | +0.1000 | +1.107% |
| 15.sql | 30.1590 | 4.8720 | 30.7825 | 4.1660 | +0.6235 | +2.067% |
| 16.sql | 67.1415 | 1.0808 | 67.8210 | 1.0447 | +0.6795 | +1.012% |
| 17.sql | 21.7575 | 0.6555 | 22.2065 | 0.4842 | +0.4490 | +2.064% |
| 18.sql | 41.7800 | 1.7200 | 42.5580 | 0.5115 | +0.7780 | +1.862% |
| 19.sql | 17.8015 | 0.1365 | 18.0845 | 0.3080 | +0.2830 | +1.590% |
| 20.sql | 32.5975 | 0.6405 | 32.5945 | 1.5318 | -0.0030 | -0.009% |
| 21.sql | 44.2160 | 0.2468 | 44.4150 | 0.6872 | +0.1990 | +0.450% |
| 22.sql | 8.8385 | 1.0465 | 9.3835 | 0.7888 | +0.5450 | +6.166% |

### compiled clickbench

| Query | Baseline ms | Baseline IQR ms | Candidate ms | Candidate IQR ms | Difference ms | Difference |
|---|---:|---:|---:|---:|---:|---:|
| 0.sql | 0.0180 | 0.0015 | 0.0180 | 0.0015 | +0.0000 | +0.000% |
| 1.sql | 0.0975 | 0.0043 | 0.0995 | 0.0095 | +0.0020 | +2.051% |
| 2.sql | 0.0835 | 0.0120 | 0.0895 | 0.0200 | +0.0060 | +7.186% |
| 3.sql | 0.0640 | 0.0025 | 0.0670 | 0.0043 | +0.0030 | +4.688% |
| 4.sql | 0.1025 | 0.0077 | 0.1070 | 0.0050 | +0.0045 | +4.390% |
| 5.sql | 0.2220 | 0.0100 | 0.2250 | 0.0038 | +0.0030 | +1.351% |
| 6.sql | 0.2960 | 0.0135 | 0.3065 | 0.0273 | +0.0105 | +3.547% |
| 7.sql | 12.7915 | 0.0758 | 12.9505 | 0.1980 | +0.1590 | +1.243% |
| 8.sql | 209.3815 | 3.2558 | 212.5545 | 3.0325 | +3.1730 | +1.515% |
| 9.sql | 215.8110 | 3.6650 | 215.1320 | 6.0143 | -0.6790 | -0.315% |
| 10.sql | 30.4145 | 0.6438 | 30.0145 | 0.0963 | -0.4000 | -1.315% |
| 11.sql | 32.5645 | 0.4597 | 32.5000 | 0.5087 | -0.0645 | -0.198% |
| 12.sql | 446.9885 | 4.7550 | 441.1450 | 5.1825 | -5.8435 | -1.307% |
| 13.sql | 705.7745 | 5.8517 | 688.0660 | 8.2500 | -17.7085 | -2.509% |
| 14.sql | 456.8390 | 7.4617 | 454.0875 | 6.3213 | -2.7515 | -0.602% |
| 15.sql | 0.5375 | 0.0205 | 0.5350 | 0.0138 | -0.0025 | -0.465% |
| 16.sql | 614.8350 | 6.7748 | 615.9065 | 2.9000 | +1.0715 | +0.174% |
| 17.sql | 8.1650 | 0.2455 | 7.9785 | 0.4170 | -0.1865 | -2.284% |
| 18.sql | 967.9830 | 10.4560 | 975.3650 | 9.5312 | +7.3820 | +0.763% |
| 19.sql | 1.3890 | 0.2977 | 1.7405 | 0.8988 | +0.3515 | +25.306% |
| 20.sql | 516.0865 | 3.7613 | 528.1885 | 3.8192 | +12.1020 | +2.345% |
| 21.sql | 729.4070 | 5.9335 | 742.2185 | 4.9260 | +12.8115 | +1.756% |
| 22.sql | 1359.7900 | 3.1640 | 1366.9370 | 9.7462 | +7.1470 | +0.526% |
| 23.sql | 49.6885 | 1.7883 | 52.0895 | 2.2015 | +2.4010 | +4.832% |
| 24.sql | 18.1985 | 0.6202 | 18.2675 | 0.6238 | +0.0690 | +0.379% |
| 25.sql | 218.8825 | 4.0373 | 220.3935 | 2.8398 | +1.5110 | +0.690% |
| 26.sql | 18.0555 | 0.7933 | 18.3605 | 1.1525 | +0.3050 | +1.689% |
| 27.sql | 522.1980 | 3.9533 | 525.2640 | 2.6418 | +3.0660 | +0.587% |
| 28.sql | 17345.7695 | 49.0330 | 17205.6685 | 209.9580 | -140.1010 | -0.808% |
| 29.sql | 3.0270 | 0.0515 | 2.9815 | 0.0455 | -0.0455 | -1.503% |
| 30.sql | 257.5290 | 2.3885 | 262.5100 | 2.4463 | +4.9810 | +1.934% |
| 31.sql | 289.1665 | 9.3935 | 274.9130 | 2.7175 | -14.2535 | -4.929% |
| 32.sql | 900.9660 | 45.6827 | 859.5385 | 50.8237 | -41.4275 | -4.598% |
| 33.sql | 0.4735 | 0.0122 | 0.7290 | 0.1600 | +0.2555 | +53.960% |
| 34.sql | 0.4980 | 0.0170 | 0.7670 | 0.0730 | +0.2690 | +54.016% |
| 35.sql | 0.5890 | 0.0063 | 0.7550 | 0.0190 | +0.1660 | +28.183% |
| 36.sql | 20.9695 | 2.6468 | 22.3515 | 6.1568 | +1.3820 | +6.591% |
| 37.sql | 13.0915 | 1.0433 | 15.0240 | 3.0095 | +1.9325 | +14.761% |
| 38.sql | 14.3570 | 2.2935 | 15.3545 | 1.5137 | +0.9975 | +6.948% |
| 39.sql | 50.3100 | 4.6963 | 53.7720 | 2.6970 | +3.4620 | +6.881% |
| 40.sql | 7.6215 | 0.3195 | 8.1615 | 0.5525 | +0.5400 | +7.085% |
| 41.sql | 7.9195 | 0.2490 | 8.5180 | 0.2405 | +0.5985 | +7.557% |
| 42.sql | 7.5200 | 0.3353 | 8.1830 | 0.5730 | +0.6630 | +8.816% |

### compiled tpch

| Query | Baseline ms | Baseline IQR ms | Candidate ms | Candidate IQR ms | Difference ms | Difference |
|---|---:|---:|---:|---:|---:|---:|
| 1.sql | 121.0125 | 1.6885 | 120.9685 | 0.6752 | -0.0440 | -0.036% |
| 2.sql | 15.2620 | 0.9700 | 14.9500 | 0.5277 | -0.3120 | -2.044% |
| 3.sql | 253.7505 | 1.6403 | 243.1285 | 3.1630 | -10.6220 | -4.186% |
| 4.sql | 9.2585 | 0.1067 | 9.0905 | 0.0442 | -0.1680 | -1.815% |
| 5.sql | 641.7060 | 4.3485 | 562.2795 | 7.8320 | -79.4265 | -12.377% |
| 6.sql | 24.1365 | 0.2300 | 24.2160 | 0.1728 | +0.0795 | +0.329% |
| 7.sql | 289.1910 | 8.7875 | 278.7685 | 5.0615 | -10.4225 | -3.604% |
| 8.sql | 26.3800 | 0.7282 | 24.9060 | 0.5137 | -1.4740 | -5.588% |
| 9.sql | 111.2525 | 4.1063 | 105.3495 | 0.8810 | -5.9030 | -5.306% |
| 10.sql | 64.9340 | 1.7438 | 63.2825 | 1.2707 | -1.6515 | -2.543% |
| 11.sql | 8.3475 | 0.4345 | 8.0330 | 0.1045 | -0.3145 | -3.768% |
| 12.sql | 15.4785 | 0.3728 | 15.0475 | 0.2472 | -0.4310 | -2.785% |
| 13.sql | 60.7225 | 0.9612 | 60.3005 | 1.2100 | -0.4220 | -0.695% |
| 14.sql | 8.9840 | 0.2438 | 8.8025 | 0.0772 | -0.1815 | -2.020% |
| 15.sql | 27.4235 | 1.0170 | 27.7670 | 0.5560 | +0.3435 | +1.253% |
| 16.sql | 68.2070 | 0.9680 | 67.8125 | 1.2395 | -0.3945 | -0.578% |
| 17.sql | 22.1085 | 0.4567 | 22.0695 | 0.6915 | -0.0390 | -0.176% |
| 18.sql | 43.1255 | 1.3365 | 42.7070 | 1.1010 | -0.4185 | -0.970% |
| 19.sql | 40.2680 | 0.7173 | 39.9420 | 0.7105 | -0.3260 | -0.810% |
| 20.sql | 32.6010 | 0.3810 | 32.7275 | 0.8047 | +0.1265 | +0.388% |
| 21.sql | 44.0625 | 0.3982 | 43.4950 | 0.3017 | -0.5675 | -1.288% |
| 22.sql | 9.3370 | 0.8400 | 9.4315 | 0.7985 | +0.0945 | +1.012% |

## Artifacts

- Final main comparison: target/querybrew/r07-scalar-context-final/performance-summary.json, per-query-comparison.csv, runs.json, *-binary.json, configuration/provenance files, raw results and resources.
- Original-prefix controls: target/querybrew/r07-scalar-context-final/controls/summary.json, configs, status/logs and raw results.
- Isolated diagnostics: target/querybrew/r07-scalar-context-final/isolated-controls/summary.json, configs and raw results.
- Final profiles: target/querybrew/r07-scalar-context-final/profiles/profile-summary.json, report.html, plan.json, doctor results and captures/.
- Initial regression, cancellation reason and immutable binaries: target/querybrew/r07-scalar-context/. Its investigation/controls/summary.json and investigation/profiles/ contain the reproduced q22 regression and paired initial evidence.
- Full gate and delivery identity: target/r07-scalar-context/g1.log, g1-summary.json, g1-provenance.json, candidate-source.json, compiler-observations.json, corpus-process-observation.json and final-candidate-validation.json. Initial successful gate evidence is in attempts/66f90baadd57/.
