# Numeric scalar definitions and execution

Date: 2026-11-30.

## Observed symptom and scope

R06 moves numeric, bitwise, encoding and digest definitions and computation into brew-functions-scalar. The former split between legacy signatures, scalar dispatch and PostgreSQL prosrc implementations made type rules and batch implementations separate owners. The migrated set has 81 canonical scalar definitions and 98 PostgreSQL prosrc implementations. ScalarFunctionFactory selects the final typed implementation after existing dialect, unknown-type and literal-dependent precision handling. Shared physical loops remain outside the registry; no row performs a registry lookup.

The complete comparison retains every positive per-query difference. Selected positive differences motivated the candidate/baseline/candidate controls below. The selection is diagnostic and does not define an acceptance threshold; a lower sum does not cancel a slower query.

## Reproduction and identities

The comparison target is `b4ca77a4f870d194663a1d0e400f8148fe874f41`. The measured runtime and full regression source are `7cd55ce92a6bae4a4203ce6394ccd82099159789`. Both sides use the same machine, native datasets and settings: 40 threads, 3 warmups and 10 repetitions. The runner is the existing Querybrew checkout, with BrewDB-only derived configurations that preserve all other workload fields. This system selection is an execution choice, not an additional user waiver.

The baseline reuses the accepted R05 release build from runtime 09f341468f119c44926531be334a6f39b255e963. Its tracked inputs differ from the target only in Markdown; the binary hash and input audit are in baseline-build-provenance.json. All baseline timing samples were collected again for this comparison. Candidate release construction and default suite execution use the existing cargo xtask bench --config entry point. Compiled/direct measurements and controls use the same stock benchmark.py runner. No benchmark implementation or compatibility assertion was weakened.

| Side | Measured binary SHA-256 |
|---|---|
| baseline | `01a19fecf80979d2a13299ad1a1e857860735ddfd1e79f67c29f85bbb4c14c18` |
| candidate | `52ac761d490853badd01ddce717a75f7bcd691aaf0546670505a19c31ae4f73c` |

The measured candidate includes the minimal rank changes: kernels 4 to 5 and CSV 5 to 6. Other existing ranks remain unchanged. Final validation overlays the completed performance documentation, runs the existing layers/prose checks and rebuilds brew-cli, requiring byte identity with the measured candidate before delivery.

The candidate source is exported from Git without uncommitted BrewDB inputs. The separate target directory prevents the old shared-target rustdoc metadata issue. All 1,895 tracked source files and actual external-corpus library/shell linkage were verified. The final CLI is built without the test-counters feature.

## Main comparison

All eight side/suite runs succeeded: 260 query rows, with no query error or timeout. Backend labels record the requested mode; compiled/direct does not claim every query bypassed the existing admission fallback. The small numeric integration case explicitly verifies compiled admission.

Values below are server-timer sums of individual query medians in milliseconds. They are not total benchmark wall time and are not a causal optimization claim.

| Requested mode | Suite | Queries | Baseline sum | Candidate sum | Difference |
|---|---|---:|---:|---:|---:|
| default | clickbench | 43 | 2829.1030 | 2829.0970 | -0.000% |
| default | tpch | 22 | 775.1680 | 769.3585 | -0.749% |
| compiled | clickbench | 43 | 25879.3610 | 25784.7125 | -0.366% |
| compiled | tpch | 22 | 1896.0205 | 1842.0630 | -2.846% |
| Combined | both modes | 130 comparisons | 31379.6525 | 31225.2310 | -0.492% |

Client-elapsed measurements, command-level time-v resources, original samples and full-precision server/client medians and IQRs are retained in the artifacts. Resource files for cargo commands include compilation and are not per-query CPU or RSS measurements.

## Original-prefix controls

Each selected mode/suite runs candidate, baseline, candidate sequentially after the full main measurement. The workload retains every original query up to its last selected target, with the same warmups, repetitions, native data and settings. Keeping that prefix also keeps the earlier queries that can affect process and allocator state; the controls are not a new full-suite acceptance run. The selection and exact configurations are recorded in control-selection.json.

| Request / suite / query | Main difference ms | Control baseline ms / IQR | Candidate 1 ms / IQR | Candidate 2 ms / IQR | Control differences ms |
|---|---:|---:|---:|---:|---|
| default / clickbench / 18.sql | +2.9020 | 322.1760 / 5.1890 | 317.3005 / 2.3173 | 324.5595 / 3.2912 | -4.8755, +2.3835 |
| default / clickbench / 21.sql | +3.2005 | 153.7765 / 2.6980 | 149.7090 / 2.7275 | 155.1810 / 7.1402 | -4.0675, +1.4045 |
| default / clickbench / 23.sql | +2.0525 | 32.3980 / 3.4627 | 31.9290 / 3.4425 | 31.2995 / 5.0655 | -0.4690, -1.0985 |
| default / clickbench / 36.sql | +3.5360 | 13.7595 / 0.7835 | 13.9715 / 1.6725 | 12.8780 / 0.2745 | +0.2120, -0.8815 |
| default / clickbench / 37.sql | +1.1585 | 14.1095 / 0.4392 | 14.2465 / 0.2755 | 14.0255 / 0.2585 | +0.1370, -0.0840 |
| compiled / clickbench / 20.sql | +12.1555 | 500.9840 / 1.7992 | 513.1835 / 3.8625 | 517.6890 / 4.9210 | +12.1995, +16.7050 |
| compiled / clickbench / 21.sql | +8.1240 | 710.9535 / 2.5880 | 718.0570 / 2.2703 | 713.9000 / 4.9668 | +7.1035, +2.9465 |
| compiled / clickbench / 23.sql | +2.1475 | 55.8315 / 2.5292 | 48.6570 / 1.0348 | 49.1175 / 1.7957 | -7.1745, -6.7140 |
| compiled / clickbench / 27.sql | +6.1350 | 512.6750 / 3.9330 | 506.1105 / 2.5240 | 507.1410 / 3.0328 | -6.5645, -5.5340 |

The controls do not replace the main measurements, establish a root cause, or define a future regression allowance. A sign change only shows that the original gap was not stable in these runs. All control-prefix comparisons, including queries not selected as targets, are kept in controls/summary.json.

Positive differences remained in both controls for these selected targets:

- compiled clickbench 20.sql: +12.1995 / +16.7050 ms (+2.435% / +3.334%).
- compiled clickbench 21.sql: +7.1035 / +2.9465 ms (+0.999% / +0.414%).

## Per-query server medians and IQRs

Quartiles use inclusive linear interpolation over the 10 measured samples. Table values are rounded for display; full precision and client-elapsed counterparts remain in per-query-comparison.csv and performance-summary.json. Positive values are kept without clipping.

### default clickbench

| Query | Baseline median ms | Baseline IQR ms | Candidate median ms | Candidate IQR ms | Difference ms | Difference |
|---|---:|---:|---:|---:|---:|---:|
| 0.sql | 0.0180 | 0.0015 | 0.0180 | 0.0025 | +0.0000 | +0.000% |
| 1.sql | 0.1010 | 0.0070 | 0.2165 | 0.0030 | +0.1155 | +114.356% |
| 2.sql | 0.0845 | 0.0067 | 0.1850 | 0.0103 | +0.1005 | +118.935% |
| 3.sql | 0.0650 | 0.0025 | 0.1290 | 0.0058 | +0.0640 | +98.462% |
| 4.sql | 0.1045 | 0.0070 | 0.1730 | 0.0275 | +0.0685 | +65.550% |
| 5.sql | 0.2130 | 0.0030 | 0.3705 | 0.0130 | +0.1575 | +73.944% |
| 6.sql | 0.2390 | 0.0167 | 0.4315 | 0.0430 | +0.1925 | +80.544% |
| 7.sql | 10.6260 | 2.1602 | 8.1320 | 2.8310 | -2.4940 | -23.471% |
| 8.sql | 109.8380 | 0.9892 | 109.5055 | 0.8105 | -0.3325 | -0.303% |
| 9.sql | 135.7940 | 1.9207 | 136.5465 | 2.0477 | +0.7525 | +0.554% |
| 10.sql | 40.0390 | 1.0830 | 40.2465 | 0.8000 | +0.2075 | +0.518% |
| 11.sql | 42.9085 | 1.0500 | 43.7080 | 1.5003 | +0.7995 | +1.863% |
| 12.sql | 26.6665 | 1.2830 | 26.2030 | 0.5862 | -0.4635 | -1.738% |
| 13.sql | 69.7265 | 2.4627 | 69.5960 | 0.7180 | -0.1305 | -0.187% |
| 14.sql | 64.4115 | 0.5125 | 62.2535 | 1.2897 | -2.1580 | -3.350% |
| 15.sql | 0.6380 | 0.0345 | 0.5445 | 0.0155 | -0.0935 | -14.655% |
| 16.sql | 136.7025 | 2.4747 | 135.6100 | 1.3805 | -1.0925 | -0.799% |
| 17.sql | 7.9165 | 0.2118 | 7.8985 | 0.1658 | -0.0180 | -0.227% |
| 18.sql | 316.6380 | 5.2760 | 319.5400 | 2.4695 | +2.9020 | +0.917% |
| 19.sql | 1.7795 | 0.0920 | 1.7850 | 0.3290 | +0.0055 | +0.309% |
| 20.sql | 147.0860 | 13.8757 | 146.6345 | 7.5652 | -0.4515 | -0.307% |
| 21.sql | 148.3885 | 1.1697 | 151.5890 | 4.1315 | +3.2005 | +2.157% |
| 22.sql | 56.3525 | 0.5747 | 56.6625 | 0.5095 | +0.3100 | +0.550% |
| 23.sql | 30.3075 | 1.2407 | 32.3600 | 3.0647 | +2.0525 | +6.772% |
| 24.sql | 10.7810 | 0.6070 | 10.9140 | 0.4315 | +0.1330 | +1.234% |
| 25.sql | 44.8515 | 2.6515 | 43.4020 | 1.8490 | -1.4495 | -3.232% |
| 26.sql | 11.5465 | 0.5548 | 11.3450 | 0.5830 | -0.2015 | -1.745% |
| 27.sql | 25.8505 | 0.3122 | 26.4770 | 0.4142 | +0.6265 | +2.424% |
| 28.sql | 757.3285 | 21.9693 | 757.7575 | 16.2317 | +0.4290 | +0.057% |
| 29.sql | 2.7740 | 0.1520 | 2.9990 | 0.0697 | +0.2250 | +8.111% |
| 30.sql | 68.6545 | 0.9027 | 68.4525 | 0.5440 | -0.2020 | -0.294% |
| 31.sql | 71.7090 | 0.9172 | 71.9715 | 0.3697 | +0.2625 | +0.366% |
| 32.sql | 385.9570 | 10.5882 | 378.1975 | 15.9435 | -7.7595 | -2.010% |
| 33.sql | 0.8260 | 0.2785 | 0.6015 | 0.0127 | -0.2245 | -27.179% |
| 34.sql | 0.5060 | 0.0225 | 0.5125 | 0.0223 | +0.0065 | +1.285% |
| 35.sql | 0.5925 | 0.0160 | 0.6065 | 0.0223 | +0.0140 | +2.363% |
| 36.sql | 13.3100 | 1.2665 | 16.8460 | 3.4305 | +3.5360 | +26.566% |
| 37.sql | 12.6555 | 2.6825 | 13.8140 | 1.7528 | +1.1585 | +9.154% |
| 38.sql | 5.1320 | 0.5835 | 5.0930 | 0.4083 | -0.0390 | -0.760% |
| 39.sql | 30.8895 | 1.2358 | 30.1810 | 2.0515 | -0.7085 | -2.294% |
| 40.sql | 19.2025 | 1.8827 | 19.4315 | 1.0360 | +0.2290 | +1.193% |
| 41.sql | 13.7460 | 0.4982 | 13.8395 | 0.4088 | +0.0935 | +0.680% |
| 42.sql | 6.1465 | 0.2683 | 6.3170 | 0.3783 | +0.1705 | +2.774% |

### default tpch

| Query | Baseline median ms | Baseline IQR ms | Candidate median ms | Candidate IQR ms | Difference ms | Difference |
|---|---:|---:|---:|---:|---:|---:|
| 1.sql | 23.5960 | 0.1432 | 23.6310 | 0.1903 | +0.0350 | +0.148% |
| 2.sql | 15.7625 | 0.4110 | 15.7230 | 1.3395 | -0.0395 | -0.251% |
| 3.sql | 45.3160 | 0.6730 | 45.3295 | 0.6202 | +0.0135 | +0.030% |
| 4.sql | 9.7365 | 0.0885 | 9.7720 | 0.1520 | +0.0355 | +0.365% |
| 5.sql | 70.3840 | 0.6938 | 70.7180 | 0.7003 | +0.3340 | +0.475% |
| 6.sql | 10.0435 | 0.2568 | 10.0400 | 0.2302 | -0.0035 | -0.035% |
| 7.sql | 42.3385 | 1.7728 | 41.0060 | 2.2432 | -1.3325 | -3.147% |
| 8.sql | 25.1060 | 0.7495 | 25.4595 | 0.4795 | +0.3535 | +1.408% |
| 9.sql | 107.7100 | 1.2945 | 106.8110 | 1.4978 | -0.8990 | -0.835% |
| 10.sql | 64.3935 | 0.9128 | 64.5480 | 1.0452 | +0.1545 | +0.240% |
| 11.sql | 8.1855 | 0.0600 | 8.2275 | 0.0538 | +0.0420 | +0.513% |
| 12.sql | 15.4960 | 0.0880 | 15.4125 | 0.1782 | -0.0835 | -0.539% |
| 13.sql | 60.1760 | 1.5232 | 60.0795 | 0.9892 | -0.0965 | -0.160% |
| 14.sql | 9.0655 | 0.1647 | 9.0055 | 0.0900 | -0.0600 | -0.662% |
| 15.sql | 31.4480 | 4.4647 | 28.4810 | 1.6480 | -2.9670 | -9.435% |
| 16.sql | 67.7295 | 0.9380 | 67.4935 | 2.0495 | -0.2360 | -0.348% |
| 17.sql | 22.4010 | 0.5680 | 21.8945 | 0.5780 | -0.5065 | -2.261% |
| 18.sql | 43.3740 | 1.9930 | 41.9600 | 1.2435 | -1.4140 | -3.260% |
| 19.sql | 17.5680 | 0.3958 | 17.7045 | 0.4238 | +0.1365 | +0.777% |
| 20.sql | 31.9740 | 0.4353 | 32.1695 | 0.6970 | +0.1955 | +0.611% |
| 21.sql | 44.5470 | 0.3792 | 44.5455 | 0.5785 | -0.0015 | -0.003% |
| 22.sql | 8.8170 | 0.7462 | 9.3470 | 0.7730 | +0.5300 | +6.011% |

### compiled clickbench

| Query | Baseline median ms | Baseline IQR ms | Candidate median ms | Candidate IQR ms | Difference ms | Difference |
|---|---:|---:|---:|---:|---:|---:|
| 0.sql | 0.0180 | 0.0010 | 0.0190 | 0.0018 | +0.0010 | +5.556% |
| 1.sql | 0.0990 | 0.0065 | 0.1015 | 0.0042 | +0.0025 | +2.525% |
| 2.sql | 0.0895 | 0.0053 | 0.0855 | 0.0037 | -0.0040 | -4.469% |
| 3.sql | 0.0685 | 0.0082 | 0.0665 | 0.0040 | -0.0020 | -2.920% |
| 4.sql | 0.1100 | 0.0078 | 0.1050 | 0.0053 | -0.0050 | -4.545% |
| 5.sql | 0.2355 | 0.0190 | 0.2265 | 0.0095 | -0.0090 | -3.822% |
| 6.sql | 0.3075 | 0.0173 | 0.3130 | 0.0208 | +0.0055 | +1.789% |
| 7.sql | 12.9085 | 0.1973 | 12.8455 | 0.1985 | -0.0630 | -0.488% |
| 8.sql | 209.2905 | 4.1005 | 208.2700 | 4.7670 | -1.0205 | -0.488% |
| 9.sql | 215.8690 | 3.0790 | 215.1980 | 1.6980 | -0.6710 | -0.311% |
| 10.sql | 30.4385 | 0.1933 | 30.2190 | 0.3313 | -0.2195 | -0.721% |
| 11.sql | 32.1875 | 0.3125 | 32.1445 | 0.8925 | -0.0430 | -0.134% |
| 12.sql | 433.5840 | 4.0675 | 434.2495 | 2.0688 | +0.6655 | +0.153% |
| 13.sql | 679.9470 | 7.7535 | 679.0090 | 4.5915 | -0.9380 | -0.138% |
| 14.sql | 455.2720 | 6.0145 | 444.7745 | 2.3953 | -10.4975 | -2.306% |
| 15.sql | 0.5445 | 0.0270 | 0.5385 | 0.0208 | -0.0060 | -1.102% |
| 16.sql | 616.2390 | 3.1403 | 603.1205 | 6.8025 | -13.1185 | -2.129% |
| 17.sql | 7.8905 | 0.3960 | 7.8805 | 0.2032 | -0.0100 | -0.127% |
| 18.sql | 955.6215 | 7.2220 | 951.6850 | 11.3587 | -3.9365 | -0.412% |
| 19.sql | 1.5830 | 0.3927 | 1.8190 | 0.3505 | +0.2360 | +14.908% |
| 20.sql | 516.2175 | 2.7918 | 528.3730 | 2.7255 | +12.1555 | +2.355% |
| 21.sql | 720.5780 | 5.3462 | 728.7020 | 6.1472 | +8.1240 | +1.127% |
| 22.sql | 1361.2245 | 8.7315 | 1350.5765 | 6.6445 | -10.6480 | -0.782% |
| 23.sql | 48.9900 | 2.2380 | 51.1375 | 5.0138 | +2.1475 | +4.384% |
| 24.sql | 18.2275 | 0.9977 | 17.6995 | 1.3237 | -0.5280 | -2.897% |
| 25.sql | 221.7770 | 3.9628 | 216.4500 | 3.8592 | -5.3270 | -2.402% |
| 26.sql | 18.4915 | 1.2020 | 18.9555 | 1.5085 | +0.4640 | +2.509% |
| 27.sql | 511.4080 | 4.4725 | 517.5430 | 3.6390 | +6.1350 | +1.200% |
| 28.sql | 17239.4995 | 106.6807 | 17245.1200 | 194.1790 | +5.6205 | +0.033% |
| 29.sql | 2.7590 | 0.0462 | 3.0045 | 0.0317 | +0.2455 | +8.898% |
| 30.sql | 259.0440 | 4.8420 | 257.9760 | 1.7335 | -1.0680 | -0.412% |
| 31.sql | 276.2140 | 2.5290 | 271.7015 | 1.8815 | -4.5125 | -1.634% |
| 32.sql | 907.6745 | 93.3142 | 824.5355 | 42.4835 | -83.1390 | -9.160% |
| 33.sql | 0.4945 | 0.0235 | 0.9795 | 0.1905 | +0.4850 | +98.079% |
| 34.sql | 0.4965 | 0.0170 | 0.5815 | 0.0225 | +0.0850 | +17.120% |
| 35.sql | 0.5795 | 0.0160 | 0.5705 | 0.0252 | -0.0090 | -1.553% |
| 36.sql | 21.0575 | 8.5600 | 23.2185 | 3.3738 | +2.1610 | +10.262% |
| 37.sql | 14.2795 | 1.9000 | 14.4550 | 2.2517 | +0.1755 | +1.229% |
| 38.sql | 14.1620 | 0.9823 | 14.4485 | 1.2088 | +0.2865 | +2.023% |
| 39.sql | 50.4445 | 3.8468 | 51.1730 | 5.6500 | +0.7285 | +1.444% |
| 40.sql | 7.9035 | 0.5535 | 7.9685 | 1.0013 | +0.0650 | +0.822% |
| 41.sql | 8.0225 | 0.3573 | 8.6460 | 0.2885 | +0.6235 | +7.772% |
| 42.sql | 7.5125 | 0.2437 | 8.2265 | 0.3403 | +0.7140 | +9.504% |

### compiled tpch

| Query | Baseline median ms | Baseline IQR ms | Candidate median ms | Candidate IQR ms | Difference ms | Difference |
|---|---:|---:|---:|---:|---:|---:|
| 1.sql | 120.3205 | 0.8275 | 120.4290 | 0.4797 | +0.1085 | +0.090% |
| 2.sql | 15.6115 | 0.4245 | 14.9590 | 0.6687 | -0.6525 | -4.180% |
| 3.sql | 263.0805 | 2.4345 | 251.1320 | 5.3438 | -11.9485 | -4.542% |
| 4.sql | 9.4005 | 0.1312 | 9.3540 | 0.1670 | -0.0465 | -0.495% |
| 5.sql | 592.9140 | 9.2588 | 569.7505 | 15.3262 | -23.1635 | -3.907% |
| 6.sql | 24.1650 | 0.1815 | 24.1360 | 0.2115 | -0.0290 | -0.120% |
| 7.sql | 283.6575 | 2.7152 | 275.7240 | 1.2872 | -7.9335 | -2.797% |
| 8.sql | 25.0735 | 0.4732 | 24.3405 | 1.0023 | -0.7330 | -2.923% |
| 9.sql | 107.7850 | 1.6940 | 106.9235 | 2.6970 | -0.8615 | -0.799% |
| 10.sql | 64.8355 | 0.7590 | 63.9290 | 0.5840 | -0.9065 | -1.398% |
| 11.sql | 8.1315 | 0.0862 | 8.1150 | 0.1863 | -0.0165 | -0.203% |
| 12.sql | 15.3455 | 0.1683 | 15.5500 | 0.1265 | +0.2045 | +1.333% |
| 13.sql | 62.2200 | 0.3347 | 60.8720 | 1.0648 | -1.3480 | -2.167% |
| 14.sql | 8.9230 | 0.1222 | 9.1040 | 0.4295 | +0.1810 | +2.028% |
| 15.sql | 28.3185 | 1.2038 | 27.1570 | 1.4700 | -1.1615 | -4.102% |
| 16.sql | 68.7335 | 1.9333 | 68.0930 | 1.8027 | -0.6405 | -0.932% |
| 17.sql | 22.3165 | 0.6647 | 22.3305 | 0.3322 | +0.0140 | +0.063% |
| 18.sql | 44.5580 | 1.6355 | 43.6055 | 1.6230 | -0.9525 | -2.138% |
| 19.sql | 40.9935 | 1.5352 | 40.4510 | 0.8328 | -0.5425 | -1.323% |
| 20.sql | 32.6780 | 2.0383 | 32.9095 | 1.1455 | +0.2315 | +0.708% |
| 21.sql | 46.9200 | 0.7853 | 44.2990 | 0.5965 | -2.6210 | -5.586% |
| 22.sql | 10.0390 | 0.8435 | 8.8990 | 1.0485 | -1.1400 | -11.356% |

## Preserving compiled decimal specialization

A code review of the earlier 9b31 candidate found that the guarded nonnull decimal range analysis recognized Kind::Function but stopped at Kind::Registered. That omitted the existing overflow-check elimination even though builtin translation and execution remained available. The final runtime teaches the same range analysis to follow the selected trusted builtin lowering tag. It retains the original bounds, arithmetic, overflow fallback and source-column guards. Opaque extensions receive no arithmetic assumptions from their SQL name.

A compiler regression test compares the complete generated QIR and Body metadata, including range guards, for identical legacy and registered decimal arithmetic. Removing Registered support reproduces the failing assertion; restoring the fix passes all 8 generator tests. Another test ensures a same-named opaque extension is not analyzed as arithmetic. This is independent correctness evidence for preserving an optimization, not a claimed cause of any observed benchmark difference. The earlier full-gate and performance outputs are archived under before-registered-range-compat and are not the final results above.

## Validation and limitations

The complete cargo xtask ci --full gate passed at runtime `7cd55ce92a6bae4a4203ce6394ccd82099159789`: 7,728 passed, 0 failed and 3 existing ignored cases. It includes actual Rust 1.88.0 and 7/7 external corpus tests. The corpus linked the exported candidate library, used its shell through BREW_COMPAT_BREW, retained opt-level=2 and runtime assertions, and kept brew-pgparser debug=1. The three ignored cases match R05. Actual compiler arguments, library hashes, dependency files and shell identity are in g1-provenance.json.

A migration audit found 132 computation bodies unchanged apart from whitespace, moved common-module qualification and one updated documentation link. SQL dispatch, registration and final-signature adapters were reviewed and exercised separately. The original type/coercion behavior, including BIGNUM, PostgreSQL Numeric and VARIANT eligibility, is covered by the existing tests and the added boundary cases. PostgreSQL codec assertions moved with the implementation and retained their result and error checks.

Earlier failed or interrupted snapshots are retained under attempts. The first full gate at the final runtime failed in the server advisory-lock timeout test because the expected error message was absent. The isolated test passed, and the unchanged baseline and candidate test binaries each passed all 140 server tests in three subsequent full invocations. The failure was not stably reproduced and no cause is asserted; advisory-diagnosis.json retains identities and all six results. The unchanged complete gate was then rerun with its original parallelism and flags; its successful final result is the one reported above. An extra ordinary-dev diagnostic failed while linking with cc Bus error; its root cause was not asserted and it is not counted as a regression pass. No check or test was disabled.

Current paired q20/q21 profiles are described below. Historical R05 profiles are not evidence for this new binary. Measurements and controls do not prove a general absence of regressions. The positive compiled q20/q21 controls remain unexplained and performance acceptance is pending; no production remedy is claimed for those differences. Remote PR CI remains explicitly waived by the user, unexecuted and unverified.

## Paired profiles for the remaining compiled differences

After all ordinary-UID timings, the existing Querybrew perf.py doctor/record/report entry points captured baseline and candidate q20/q21 sequentially. Normal UID 1001 has no event access at perf_event_paranoid=4. The existing sudo -n perf capability was used for these read-only diagnostics without changing sysctls, kernel settings or file permissions. Each capture repeated a single warm query on an existing connection, with 3 warmups, 2-second counter windows and 199-Hz CPU sampling with a 5-second budget. These UID-0 repeated-query conditions differ from the normal-UID original-prefix timings and cannot replace them.

| Query | Instructions / execution change | Cycles / execution change | Branches change | Baseline peak observed resident MiB | Candidate MiB |
|---|---:|---:|---:|---:|---:|
| 20.sql | -0.0237% | -7.455% | -0.0139% | 4484.16 | 4477.83 |
| 21.sql | +0.0748% | +1.211% | +0.0653% | 5804.54 | 5803.72 |

All four captures report no lost records. Each CPU capture has more than 16,000 samples, but 50.7 to 52.9% are unresolved. The identifiable hot paths on both sides include StringColumn::push_bytes, NativeText::span_within, Vector::copied/resolve, memchr AVX2 search and the compiler feed. q20 is a count over URL LIKE and q21 combines the same predicate with grouping; this migration does not move those string computations. The profiles do not show materially increased instruction work or resident storage. They do not isolate a cause: q20 cycles decrease in the diagnostic even while its ordinary-prefix controls remain positive, and unresolved generated/native samples limit attribution. No code-placement, scheduler or noise diagnosis is asserted, and no unrelated LIKE implementation change was made.

The remaining compiled q20 controls are +12.1995/+16.7050 ms (+2.435/+3.334%); q21 remains +7.1035/+2.9465 ms (+0.999/+0.414%). These are open performance acceptance items, not cancelled by the lower suite sums. Compiled q28 (+5.6205 ms, +0.0326%) and q36 (+2.1610 ms, +10.262%) retain their main measurements and IQRs without new compiled-prefix controls. The two TPC-H suites have no positive main difference of 1 ms or more and were not replayed for controls; this is a diagnostic selection, not a general regression allowance.

Profile commands, binary identities, capabilities, per-round executed queries/counters, raw samples, unresolved fractions and the offline report are under target/querybrew/r06-scalar-numeric/profiles/. The selected control configurations and their rationale are retained in control-selection.json.

## Artifacts

- `target/r06-scalar-numeric/g1-summary.json`, `g1-provenance.json`, `candidate-source.json` and `body-equivalence.json`.
- `target/r06-scalar-numeric/final-candidate-validation.json` records final metadata checks, byte-identical release reconstruction and preservation of the user inputs.
- `target/querybrew/r06-scalar-numeric/performance-summary.json` and `per-query-comparison.csv` contain every server/client comparison.
- `target/querybrew/r06-scalar-numeric/` retains raw outputs, executed/copied configurations, manifests, binary identities, commands, statuses, resources, runner revision and dataset identities.
- `target/querybrew/r06-scalar-numeric/controls/summary.json` and each control run directory retain the original-prefix comparisons and samples.
- `target/querybrew/r06-scalar-numeric/profiles/profile-summary.json`, `report.html` and `captures/` contain the current paired diagnostics and their limitations.
