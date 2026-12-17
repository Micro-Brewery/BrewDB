# Executable physical operators and the common pipeline executor

## Problem and implementation

PhysicalOperator previously described Scan/Filter/Project, while concrete-type preparation handlers constructed separate runtime operators. Query also owned the pipeline execution and worker-lease loop. R20A3 makes the existing physical types executable and moves the original dependency/driver loop into brew-pipeline::Executor. SourceBinding/StreamBinding pair the same operator Arc with fresh per-execution state, without another relation tree. Scan state uses a narrow provider cursor; native/catalog decoding, stripe selection and fused storage fast paths stay in the temporary native adapter. Filter/Project batch algorithms and the single Prepared/Step implementation move into brew-physical-plan. The preparation registry and separate runtime Filter/Project classes are removed. Legacy families use named adapters until R20B-R20E; compiled consumption of the common plan remains R22.

The risks are preparation overhead, worker-state isolation, lost scan fast paths, instrumentation/state erasure, lease behavior and release code placement. Tests and measurements cover those boundaries. No new harness, thread pool, resource root or public PhysicalExpr hierarchy is introduced. [The maintained contract](../operators/32-physical-operator-contract.md) describes the implemented scope.

## Reproduction and identities

The measured runtime candidate is `05e80e3129135556d64a766dbff02f0b1f172c13`, from an immutable archive of 2047 tracked files. The merge base is `53c7f5f33e2b36cc7a62f833581f3bf9f5ea0a21`. User document edits and ignored development drafts are excluded. The final documentation-only candidate is recorded separately in delivery metadata.

| Side | Revision | Release SHA-256 |
| --- | --- | --- |
| baseline | `53c7f5f33e2b36cc7a62f833581f3bf9f5ea0a21` | `ebc3569662a0ee83699dcd876042e014f5b70e5390936493f5ea2c28099731f9` |
| candidate | `05e80e3129135556d64a766dbff02f0b1f172c13` | `7d9ff3ebac4c46cbbaf59ea3899ad176e429aedb752643bb1467646ce7fc698a` |

The baseline reuses the verified binary built at `d6e888fd1303ce6e1f7f26c91a8d442b9ac533c1`. Only maintained Markdown files differ between that runtime and the merge base; binaries.json records the exact paths and verified binary hash. Baseline and candidate run sequentially on the same host and native data, with 40 workers, 3 warmups and 10 repetitions. Before/after SHA-256 checks verify unchanged data. Querybrew revision and environment are in runner.json. All 43 ClickBench queries and all 22 TPC-H SF10 queries remain included.

Default requests the existing vectorized path. The second comparison requests engine=compiled and qc_tier=direct, including existing fallback behavior. A compiled request does not prove that every query ran as JIT code. Separate phase documents confirm direct compilation for ClickBench q27 and TPC-H q1/q6, and vectorized fallback for compiled-request ClickBench q33.

The successful commands, in execution order, are:

```sh
uv run --no-project --python /home/wenlong/dev/querybrew/.venv/bin/python benchmark.py -j /home/wenlong/dev/brewdb/target/querybrew/r20a3-executable-operators/default-baseline-clickbench/config.json default
uv run --no-project --python /home/wenlong/dev/querybrew/.venv/bin/python benchmark.py -j /home/wenlong/dev/brewdb/target/querybrew/r20a3-executable-operators/default-baseline-tpch/config.json default
cargo xtask bench --config /home/wenlong/dev/brewdb/target/querybrew/r20a3-executable-operators/default-candidate-clickbench/config.json clickbench
cargo xtask bench --config /home/wenlong/dev/brewdb/target/querybrew/r20a3-executable-operators/default-candidate-tpch/config.json default
uv run --no-project --python /home/wenlong/dev/querybrew/.venv/bin/python benchmark.py -j /home/wenlong/dev/brewdb/target/querybrew/r20a3-executable-operators/compiled-baseline-clickbench/config.json default
uv run --no-project --python /home/wenlong/dev/querybrew/.venv/bin/python benchmark.py -j /home/wenlong/dev/brewdb/target/querybrew/r20a3-executable-operators/compiled-baseline-tpch/config.json default
uv run --no-project --python /home/wenlong/dev/querybrew/.venv/bin/python benchmark.py -j /home/wenlong/dev/brewdb/target/querybrew/r20a3-executable-operators/compiled-candidate-clickbench/config.json default
uv run --no-project --python /home/wenlong/dev/querybrew/.venv/bin/python benchmark.py -j /home/wenlong/dev/brewdb/target/querybrew/r20a3-executable-operators/compiled-candidate-tpch/config.json default
```

One candidate TPC-H startup incorrectly appended the tpch CLI suite to an explicit configuration, causing the runner to select its default SF1. The native load-signature guard rejected it before any query execution. The invocation was corrected to configured default, preserving SF10; the 108 already successful records were retained and only unfinished runs resumed. The failed preflight, resolved configuration and original logs remain under attempts/1-tpch-cli-preflight/. No engine query timing from that preflight enters the comparison.

## Main results

These are sums of per-query server-time medians in milliseconds, not a single combined execution. All 260 valid paired timing records succeed. Original positive differences remain visible; diagnostic controls supplement this pair.

| Request | Suite | Baseline sum | Candidate sum | Change |
| --- | --- | ---: | ---: | ---: |
| default | clickbench | 2833.1100 | 2844.4635 | +0.401% |
| default | tpch | 778.2110 | 774.7545 | -0.444% |
| compiled | clickbench | 26063.4530 | 26118.3055 | +0.210% |
| compiled | tpch | 1874.0235 | 1884.4755 | +0.558% |

The largest positive median differences in each main comparison are:

| Request | Suite | Query | Baseline median / IQR | Candidate median / IQR | Difference ms | Change |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| default | clickbench | 32.sql | 370.2970 / 2.3832 | 384.2910 / 9.7675 | +13.9940 | +3.779% |
| default | clickbench | 20.sql | 146.2255 / 6.0920 | 150.8105 / 1.8585 | +4.5850 | +3.136% |
| default | clickbench | 21.sql | 149.3765 / 2.9525 | 151.5515 / 2.7028 | +2.1750 | +1.456% |
| default | tpch | 22.sql | 8.7405 / 1.0728 | 9.5725 / 1.2257 | +0.8320 | +9.519% |
| default | tpch | 16.sql | 67.4420 / 1.6347 | 68.0610 / 0.8820 | +0.6190 | +0.918% |
| default | tpch | 8.sql | 25.1015 / 0.4113 | 25.6680 / 0.6373 | +0.5665 | +2.257% |
| compiled | clickbench | 20.sql | 515.8530 / 1.3522 | 535.4645 / 3.7615 | +19.6115 | +3.802% |
| compiled | clickbench | 21.sql | 722.0620 / 3.6403 | 739.3300 / 4.3462 | +17.2680 | +2.391% |
| compiled | clickbench | 18.sql | 948.6360 / 12.0645 | 964.6855 / 7.7017 | +16.0495 | +1.692% |
| compiled | tpch | 5.sql | 578.3640 / 9.4420 | 588.1510 / 7.0607 | +9.7870 | +1.692% |
| compiled | tpch | 7.sql | 281.8965 / 2.9683 | 283.2430 / 3.1748 | +1.3465 | +0.478% |
| compiled | tpch | 19.sql | 40.1760 / 1.0437 | 41.4860 / 1.5958 | +1.3100 | +3.261% |

## Independent timing and profiling

Default q32 and the text-filter differences prompted follow-up with the existing querybrew perf.py doctor, record and report commands, followed by independent ordinary-user timing. Machine configuration is unchanged. The profiler uses existing sudo permission for PMU access. Each capture repeats one warm query in a separate 2-second round, 3 warmups, 99 Hz and up to 4 seconds of sampling. Counter values are normalized by completed executions in each independent round; task-clock is summed engine CPU milliseconds, not wall time. These conditions differ from the original full-suite query prefix.

No runtime source or binary is changed between the main pair, profiles and controls. The following tables retain results without claiming a causal performance fix or assuming that isolated sampling proves the absence of a regression.

### Default q32

Original ClickBench prefix0..32, candidate/baseline/candidate, 99 successful records. All retain 40 workers, 3 warmups and 10 repetitions.

| Counter per execution | Baseline | Candidate | Change |
| --- | ---: | ---: | ---: |
| instructions | 37504188999.6000 | 37470373134.6000 | -0.090% |
| cycles | 39243891667.0000 | 38884368300.0000 | -0.916% |
| task-clock | 12058.0700 | 11838.2380 | -1.823% |

| Query | Baseline median / IQR | Candidate first median / IQR | Candidate last median / IQR | Candidate changes |
| --- | ---: | ---: | ---: | ---: |
| 20.sql | 150.3175 / 7.1555 | 152.9455 / 13.6397 | 150.2920 / 2.1045 | +1.748% / -0.017% |
| 32.sql | 391.8605 / 14.3712 | 375.0895 / 14.0698 | 416.2800 / 10.6128 | -4.280% / +6.232% |

| Side | Function | CPU sample share |
| --- | --- | ---: |
| baseline | `<brew_exec[cd68b3919909bd8]::group::Aggregate as brew_pipeline[80957816e56f8ebe]::traits::Sink>::finalize::{closure#8}` | 40.074% |
| baseline | `<brew_exec[cd68b3919909bd8]::group::Aggregate>::buffer_fixed` | 22.307% |
| baseline | `<brew_exec[cd68b3919909bd8]::group::CompactNumeric>::add` | 5.169% |
| baseline | `<brew_vector[b560857a6006ad52]::vector::Data>::signed_block` | 1.502% |
| baseline | `<brew_native[3678e0f5f4d0d32e]::Reader>::read_impl` | 0.291% |
| candidate | `<brew_exec[70cf4b2d7c320f58]::group::Aggregate as brew_pipeline[80957816e56f8ebe]::traits::Sink>::finalize::{closure#8}` | 40.186% |
| candidate | `<brew_exec[70cf4b2d7c320f58]::group::Aggregate>::buffer_fixed` | 21.298% |
| candidate | `<brew_exec[70cf4b2d7c320f58]::group::CompactNumeric>::add` | 5.043% |
| candidate | `<brew_vector[b560857a6006ad52]::vector::Data>::signed_block` | 1.638% |
| candidate | `<brew_native[3678e0f5f4d0d32e]::Reader>::read_impl` | 0.385% |

Baseline has 6,191 samples, 28.348% unresolved. Lost-record observations: `[]`. Candidate has 6,226 samples, 29.088% unresolved. Lost-record observations: `[]`. Full counter rounds, quality metadata, raw samples and offline profile-report.html are under `/home/wenlong/dev/brewdb/target/querybrew/r20a3-executable-operators/residual-check`.

### Compiled-request q20

Original ClickBench prefix0..21, candidate/baseline/candidate, 66 successful records. All retain 40 workers, 3 warmups and 10 repetitions.

| Counter per execution | Baseline | Candidate | Change |
| --- | ---: | ---: | ---: |
| instructions | 34767234920.2500 | 34778211980.0000 | +0.032% |
| cycles | 63917160171.5000 | 65533922263.7500 | +2.529% |
| task-clock | 19678.1250 | 19831.1125 | +0.777% |

| Query | Baseline median / IQR | Candidate first median / IQR | Candidate last median / IQR | Candidate changes |
| --- | ---: | ---: | ---: | ---: |
| 20.sql | 511.2895 / 1.5680 | 515.2885 / 2.7428 | 516.9795 / 5.9148 | +0.782% / +1.113% |
| 21.sql | 719.5310 / 1.8795 | 722.7350 / 5.4888 | 722.7630 / 4.3882 | +0.445% / +0.449% |

| Side | Function | CPU sample share |
| --- | --- | ---: |
| baseline | `<brew_vector[b560857a6006ad52]::string::StringColumn>::push_bytes` | 16.610% |
| baseline | `<brew_native[3678e0f5f4d0d32e]::NativeText>::span_within` | 7.245% |
| baseline | `memchr[3aa598a042292a3b]::memmem::searcher::searcher_kind_avx2` | 6.070% |
| baseline | `<brew_vector[b560857a6006ad52]::vector::Vector>::copied` | 3.937% |
| baseline | `brew_qc[4062b803d7de5556]::feed::answer_flat` | 3.114% |
| candidate | `<brew_vector[b560857a6006ad52]::string::StringColumn>::push_bytes` | 15.525% |
| candidate | `<brew_native[3678e0f5f4d0d32e]::NativeText>::span_within` | 7.446% |
| candidate | `memchr[3aa598a042292a3b]::memmem::searcher::searcher_kind_avx2` | 6.237% |
| candidate | `<brew_vector[b560857a6006ad52]::vector::Vector>::copied` | 4.501% |
| candidate | `<brew_native[3678e0f5f4d0d32e]::NativeText as brew_vector[b560857a6006ad52]::vector::TextSource>::bytes_at` | 2.813% |

Baseline has 8,254 samples, 52.847% unresolved. Lost-record observations: `[]`. Candidate has 8,354 samples, 53.914% unresolved. Lost-record observations: `[]`. Full counter rounds, quality metadata, raw samples and offline profile-report.html are under `/home/wenlong/dev/brewdb/target/querybrew/r20a3-executable-operators/compiled-residual-check`.

Default q32 crosses its baseline in the two prefix controls (-4.280% / +6.232%); its original +13.9940 ms remains a measured positive difference. Default q20 gives +1.748% / -0.017%. Compiled-request q20 retains a smaller positive residual in both controls (+0.782% / +1.113%), and q21 gives +0.445% / +0.449%. Compiled 20.sql has baseline 511.2895 ms, with candidate differences +3.9990 / +5.6900 ms. Compiled 21.sql has baseline 719.5310 ms, with candidate differences +3.2040 / +3.2320 ms. The compiled q20 profile has nearly unchanged instructions (+0.032%), cycles +2.529% and task-clock +0.777%; it does not establish a causal explanation for the remaining timing difference. No performance fix or reviewer acceptance is claimed.

The main aggregate differences and all single-query positives remain part of the findings. Controls with candidate observations on both sides of their intervening baseline do not establish a stable directional increase. Profiling identifies the observed work, but does not establish a cause for timing variation under the original suite conditions. No new tolerance threshold or blanket zero-regression claim is introduced. Performance acceptance remains a reviewer decision; these measurements do not authorize a merge.

## Preparation phases and resources

A separate diagnostic follows the full paired measurement, using the existing shell --metrics and process rusage. Each CLI process runs the selected two queries with 3 warmups and 10 repetitions, on the same native data and 40 workers. Profiling settings are unchanged. These observations supplement querybrew and do not replace its timings. physical_ns includes physical planning and execution preparation, rather than isolating just the new interface. Compiled build_cpu_ns reports zero in the existing metric and is not interpreted as zero CPU work.

| Request | Suite/query | Baseline physical median / IQR us | Candidate physical median / IQR us | Baseline build CPU median us | Candidate build CPU median us |
| --- | --- | ---: | ---: | ---: | ---: |
| default | clickbench/27.sql | 219.423 / 2.627 | 217.916 / 3.208 | 218.978 | 216.979 |
| default | clickbench/33.sql | 149.215 / 15.327 | 148.512 / 2.959 | 148.320 | 148.041 |
| default | tpch/1.sql | 204.238 / 24.148 | 220.292 / 14.852 | 203.835 | 219.277 |
| default | tpch/6.sql | 146.888 / 12.177 | 144.463 / 12.335 | 146.190 | 143.543 |
| compiled | clickbench/27.sql | 350.623 / 30.937 | 321.655 / 66.676 | 0.000 | 0.000 |
| compiled | clickbench/33.sql | 151.422 / 10.029 | 155.978 / 5.356 | 150.692 | 155.053 |
| compiled | tpch/1.sql | 822.309 / 13.729 | 825.375 / 14.242 | 0.000 | 0.000 |
| compiled | tpch/6.sql | 308.005 / 14.903 | 309.513 / 17.562 | 0.000 | 0.000 |

| Request | Diagnostic subset | Baseline peak RSS MiB | Candidate peak RSS MiB |
| --- | --- | ---: | ---: |
| default | clickbench | 1512.812 | 1511.562 |
| default | tpch | 1725.000 | 1724.352 |
| compiled | clickbench | 4945.367 | 4945.180 |
| compiled | tpch | 1716.102 | 1715.758 |

RSS covers these diagnostic subsets and process lifetimes, not the whole primary suite or only preparation. The raw documents also retain peak_bytes, which counts memory registered by operators and is a lower bound, not process memory. Allocation counts and a preparation-only allocation profile are unmeasured. Structural tests prove state separation and operator sharing; the end-to-end benchmark includes preparation costs without isolating every allocation.

## Correctness and artifact provenance

The exact candidate passes `cargo xtask ci --full`: **7,805 passed, 0 failed, 3 existing ignored**, including strict Clippy/rustdoc, actual Rust 1.88 and corpus 7/7. The invocation is:

```sh
CARGO_INCREMENTAL=0 \
CARGO_PROFILE_DEV_DEBUG=line-tables-only \
RUSTFLAGS="-D warnings -C target-cpu=x86-64-v3 -C llvm-args=--x86-branches-within-32B-boundaries" \
RUSTDOCFLAGS="-D warnings" \
cargo xtask ci --full
```

Existing ignored cases:

- test reader::tests::reads_lineitem_faster_a_chunk_at_a_time ... ignored, a measurement, run by hand
- test lz::tests::measure_on_real_text ... ignored, a measurement over real text, run by hand in release with LZ_DATA set
- test string::tests::measure_shapes_on_real_text ... ignored, a measurement over real text, run by hand in release with SHAPE_DATA set

The corpus artifact inventory and process environment verify this candidate's brew library and built BREW_COMPAT_BREW shell. Engine dependencies retain opt-level=2 and debug assertions; generated parser debug info remains 1. Source hashes, exact commands, environment, test counts and exits are under target/r20a3-executable-operators/. Successful test binaries were removed only after completed runs and an active-process check to free build disk; cleanup records retain their hashes and results. No test exclusion or optimization downgrade is introduced. The sibling harness revision and original lock hash are recorded, and its lock file is restored.

Raw paired results, resolved configurations, binary/data identities, failed preflight, diagnostic documents and all profiles are under target/querybrew/r20a3-executable-operators/. The measured runtime remains unchanged by the final maintained-document updates. Remote PR CI is user-waived and unverified; local validation does not establish remote CI success.

## Per-query medians and IQRs

### default: clickbench

| Query | Baseline median / IQR ms | Candidate median / IQR ms | Difference ms | Change |
| --- | ---: | ---: | ---: | ---: |
| 0.sql | 0.0200 / 0.0015 | 0.0215 / 0.0025 | +0.0015 | +7.500% |
| 1.sql | 0.1045 / 0.0038 | 0.1115 / 0.0082 | +0.0070 | +6.699% |
| 2.sql | 0.0900 / 0.0100 | 0.0935 / 0.0053 | +0.0035 | +3.889% |
| 3.sql | 0.0680 / 0.0052 | 0.0720 / 0.0083 | +0.0040 | +5.882% |
| 4.sql | 0.1255 / 0.0113 | 0.1385 / 0.0115 | +0.0130 | +10.359% |
| 5.sql | 0.2470 / 0.0128 | 0.2750 / 0.0130 | +0.0280 | +11.336% |
| 6.sql | 0.2760 / 0.0175 | 0.2950 / 0.0358 | +0.0190 | +6.884% |
| 7.sql | 7.8385 / 0.1120 | 6.8805 / 1.5002 | -0.9580 | -12.222% |
| 8.sql | 109.6585 / 1.5607 | 109.3150 / 0.4510 | -0.3435 | -0.313% |
| 9.sql | 135.5285 / 1.3838 | 135.9925 / 1.5023 | +0.4640 | +0.342% |
| 10.sql | 40.4025 / 1.1200 | 40.3750 / 0.1195 | -0.0275 | -0.068% |
| 11.sql | 43.6030 / 1.4335 | 44.8245 / 1.0868 | +1.2215 | +2.801% |
| 12.sql | 27.0045 / 7.2242 | 25.9825 / 1.2380 | -1.0220 | -3.785% |
| 13.sql | 71.3520 / 2.8610 | 69.5975 / 1.1352 | -1.7545 | -2.459% |
| 14.sql | 63.7070 / 1.2280 | 63.7440 / 2.7670 | +0.0370 | +0.058% |
| 15.sql | 0.5930 / 0.0440 | 1.0050 / 0.8382 | +0.4120 | +69.477% |
| 16.sql | 136.0305 / 1.1183 | 136.3795 / 0.6660 | +0.3490 | +0.257% |
| 17.sql | 7.9180 / 0.1095 | 8.0665 / 0.2490 | +0.1485 | +1.875% |
| 18.sql | 317.4015 / 2.0870 | 319.2970 / 3.6240 | +1.8955 | +0.597% |
| 19.sql | 1.6425 / 0.1498 | 1.7975 / 0.0787 | +0.1550 | +9.437% |
| 20.sql | 146.2255 / 6.0920 | 150.8105 / 1.8585 | +4.5850 | +3.136% |
| 21.sql | 149.3765 / 2.9525 | 151.5515 / 2.7028 | +2.1750 | +1.456% |
| 22.sql | 56.6510 / 1.0845 | 57.0175 / 0.8120 | +0.3665 | +0.647% |
| 23.sql | 32.6325 / 2.5515 | 33.1135 / 3.0475 | +0.4810 | +1.474% |
| 24.sql | 10.7290 / 0.7210 | 11.1760 / 0.3432 | +0.4470 | +4.166% |
| 25.sql | 45.5990 / 1.0560 | 44.7380 / 1.6320 | -0.8610 | -1.888% |
| 26.sql | 11.3880 / 0.5672 | 11.4465 / 0.6985 | +0.0585 | +0.514% |
| 27.sql | 26.3175 / 0.2875 | 26.6715 / 0.2035 | +0.3540 | +1.345% |
| 28.sql | 764.7555 / 9.8352 | 756.0865 / 11.8345 | -8.6690 | -1.134% |
| 29.sql | 3.0735 / 0.0838 | 3.0800 / 0.0995 | +0.0065 | +0.211% |
| 30.sql | 69.1230 / 0.2090 | 68.5450 / 0.6168 | -0.5780 | -0.836% |
| 31.sql | 72.8820 / 0.7245 | 71.9670 / 0.5015 | -0.9150 | -1.255% |
| 32.sql | 370.2970 / 2.3832 | 384.2910 / 9.7675 | +13.9940 | +3.779% |
| 33.sql | 0.5445 / 0.1278 | 0.9350 / 0.4113 | +0.3905 | +71.717% |
| 34.sql | 0.5495 / 0.0062 | 0.5735 / 0.0262 | +0.0240 | +4.368% |
| 35.sql | 0.6490 / 0.0182 | 0.6580 / 0.0135 | +0.0090 | +1.387% |
| 36.sql | 15.8045 / 3.9685 | 16.9340 / 4.9142 | +1.1295 | +7.147% |
| 37.sql | 13.9065 / 0.4330 | 14.3615 / 0.5488 | +0.4550 | +3.272% |
| 38.sql | 4.8870 / 0.3813 | 5.2265 / 0.5228 | +0.3395 | +6.947% |
| 39.sql | 34.3220 / 3.7235 | 31.5505 / 1.1198 | -2.7715 | -8.075% |
| 40.sql | 19.2665 / 0.9295 | 19.0975 / 2.9045 | -0.1690 | -0.877% |
| 41.sql | 13.9145 / 0.5868 | 14.0150 / 0.6950 | +0.1005 | +0.722% |
| 42.sql | 6.6050 / 0.6655 | 6.3535 / 0.1405 | -0.2515 | -3.808% |

### default: tpch

| Query | Baseline median / IQR ms | Candidate median / IQR ms | Difference ms | Change |
| --- | ---: | ---: | ---: | ---: |
| 1.sql | 23.8915 / 0.2888 | 23.9540 / 0.3953 | +0.0625 | +0.262% |
| 2.sql | 16.0600 / 0.9675 | 15.5830 / 0.6723 | -0.4770 | -2.970% |
| 3.sql | 45.5515 / 1.9487 | 45.3315 / 0.5453 | -0.2200 | -0.483% |
| 4.sql | 9.9145 / 0.1835 | 9.8855 / 0.0930 | -0.0290 | -0.293% |
| 5.sql | 70.7600 / 0.6262 | 70.3445 / 0.5788 | -0.4155 | -0.587% |
| 6.sql | 10.1705 / 0.2765 | 10.2220 / 0.2697 | +0.0515 | +0.506% |
| 7.sql | 43.4490 / 1.5670 | 41.7680 / 2.5307 | -1.6810 | -3.869% |
| 8.sql | 25.1015 / 0.4113 | 25.6680 / 0.6373 | +0.5665 | +2.257% |
| 9.sql | 110.2335 / 1.7648 | 107.3420 / 1.4257 | -2.8915 | -2.623% |
| 10.sql | 64.6985 / 0.5885 | 64.6390 / 0.8750 | -0.0595 | -0.092% |
| 11.sql | 8.3515 / 0.1860 | 8.3070 / 0.1580 | -0.0445 | -0.533% |
| 12.sql | 15.4980 / 0.1413 | 15.3880 / 0.1370 | -0.1100 | -0.710% |
| 13.sql | 59.8325 / 0.8413 | 59.9120 / 0.9030 | +0.0795 | +0.133% |
| 14.sql | 9.0895 / 0.0925 | 9.0320 / 0.1710 | -0.0575 | -0.633% |
| 15.sql | 28.6670 / 2.2350 | 28.0605 / 1.0832 | -0.6065 | -2.116% |
| 16.sql | 67.4420 / 1.6347 | 68.0610 / 0.8820 | +0.6190 | +0.918% |
| 17.sql | 22.1535 / 0.4230 | 22.6570 / 0.6620 | +0.5035 | +2.273% |
| 18.sql | 42.6100 / 1.1637 | 43.1235 / 1.3167 | +0.5135 | +1.205% |
| 19.sql | 18.3385 / 0.5990 | 18.2820 / 0.6522 | -0.0565 | -0.308% |
| 20.sql | 33.1605 / 0.7523 | 32.9350 / 0.6200 | -0.2255 | -0.680% |
| 21.sql | 44.4970 / 0.0998 | 44.6865 / 0.8693 | +0.1895 | +0.426% |
| 22.sql | 8.7405 / 1.0728 | 9.5725 / 1.2257 | +0.8320 | +9.519% |

### compiled: clickbench

| Query | Baseline median / IQR ms | Candidate median / IQR ms | Difference ms | Change |
| --- | ---: | ---: | ---: | ---: |
| 0.sql | 0.0200 / 0.0000 | 0.0200 / 0.0008 | +0.0000 | +0.000% |
| 1.sql | 0.1040 / 0.0088 | 0.2955 / 0.0763 | +0.1915 | +184.135% |
| 2.sql | 0.0915 / 0.0125 | 0.1135 / 0.0067 | +0.0220 | +24.044% |
| 3.sql | 0.0690 / 0.0050 | 0.0910 / 0.0075 | +0.0220 | +31.884% |
| 4.sql | 0.1255 / 0.0100 | 0.1415 / 0.0085 | +0.0160 | +12.749% |
| 5.sql | 0.2530 / 0.0110 | 0.2810 / 0.0077 | +0.0280 | +11.067% |
| 6.sql | 0.3320 / 0.0175 | 0.3225 / 0.0157 | -0.0095 | -2.861% |
| 7.sql | 12.7720 / 0.0852 | 12.9020 / 0.1210 | +0.1300 | +1.018% |
| 8.sql | 207.7980 / 6.2025 | 208.2360 / 4.7040 | +0.4380 | +0.211% |
| 9.sql | 217.2920 / 6.3998 | 213.3850 / 5.5985 | -3.9070 | -1.798% |
| 10.sql | 29.8965 / 0.3403 | 30.1725 / 0.3033 | +0.2760 | +0.923% |
| 11.sql | 31.9780 / 0.2647 | 32.2605 / 0.4235 | +0.2825 | +0.883% |
| 12.sql | 434.8115 / 7.4275 | 432.1795 / 3.8695 | -2.6320 | -0.605% |
| 13.sql | 681.9895 / 3.9265 | 682.0375 / 5.5215 | +0.0480 | +0.007% |
| 14.sql | 443.3270 / 5.7410 | 449.9700 / 4.9810 | +6.6430 | +1.498% |
| 15.sql | 0.5790 / 0.0100 | 0.6035 / 0.0303 | +0.0245 | +4.231% |
| 16.sql | 596.9890 / 5.3195 | 609.0195 / 7.0687 | +12.0305 | +2.015% |
| 17.sql | 7.8610 / 0.2620 | 7.9375 / 0.0762 | +0.0765 | +0.973% |
| 18.sql | 948.6360 / 12.0645 | 964.6855 / 7.7017 | +16.0495 | +1.692% |
| 19.sql | 1.4970 / 0.4503 | 1.3785 / 0.0585 | -0.1185 | -7.916% |
| 20.sql | 515.8530 / 1.3522 | 535.4645 / 3.7615 | +19.6115 | +3.802% |
| 21.sql | 722.0620 / 3.6403 | 739.3300 / 4.3462 | +17.2680 | +2.391% |
| 22.sql | 1374.4340 / 7.4298 | 1382.0810 / 8.9405 | +7.6470 | +0.556% |
| 23.sql | 49.7430 / 2.0023 | 51.5415 / 3.1145 | +1.7985 | +3.616% |
| 24.sql | 18.5570 / 1.1618 | 18.5550 / 0.6980 | -0.0020 | -0.011% |
| 25.sql | 218.3205 / 2.1707 | 217.9915 / 4.8388 | -0.3290 | -0.151% |
| 26.sql | 18.8980 / 0.8973 | 18.5565 / 1.0980 | -0.3415 | -1.807% |
| 27.sql | 512.0360 / 2.0870 | 521.7040 / 6.7685 | +9.6680 | +1.888% |
| 28.sql | 17498.7715 / 62.3407 | 17469.2660 / 76.8308 | -29.5055 | -0.169% |
| 29.sql | 3.0645 / 0.0548 | 3.1585 / 0.0845 | +0.0940 | +3.067% |
| 30.sql | 263.3050 / 1.9667 | 261.2945 / 2.2088 | -2.0105 | -0.764% |
| 31.sql | 279.0210 / 3.9745 | 274.9710 / 2.2922 | -4.0500 | -1.452% |
| 32.sql | 847.8160 / 75.1675 | 855.0970 / 65.2493 | +7.2810 | +0.859% |
| 33.sql | 0.8065 / 0.0222 | 0.6610 / 0.1500 | -0.1455 | -18.041% |
| 34.sql | 0.7635 / 0.1048 | 0.5440 / 0.0182 | -0.2195 | -28.749% |
| 35.sql | 0.7690 / 0.0158 | 0.6435 / 0.0045 | -0.1255 | -16.320% |
| 36.sql | 21.2495 / 3.3290 | 22.3500 / 2.0605 | +1.1005 | +5.179% |
| 37.sql | 14.0010 / 0.7498 | 12.8410 / 2.5373 | -1.1600 | -8.285% |
| 38.sql | 14.1275 / 1.6838 | 14.3120 / 0.7767 | +0.1845 | +1.306% |
| 39.sql | 49.8085 / 2.3795 | 48.9435 / 2.1192 | -0.8650 | -1.737% |
| 40.sql | 7.7455 / 0.4967 | 7.4335 / 0.7490 | -0.3120 | -4.028% |
| 41.sql | 7.8075 / 0.1208 | 7.8440 / 0.2452 | +0.0365 | +0.467% |
| 42.sql | 8.0715 / 0.7335 | 7.6895 / 0.1130 | -0.3820 | -4.733% |

### compiled: tpch

| Query | Baseline median / IQR ms | Candidate median / IQR ms | Difference ms | Change |
| --- | ---: | ---: | ---: | ---: |
| 1.sql | 120.2010 / 0.5038 | 120.1085 / 1.2688 | -0.0925 | -0.077% |
| 2.sql | 15.9680 / 1.1728 | 15.8450 / 1.1178 | -0.1230 | -0.770% |
| 3.sql | 266.1360 / 1.9870 | 262.5320 / 1.7683 | -3.6040 | -1.354% |
| 4.sql | 9.3530 / 0.1493 | 9.3935 / 0.1030 | +0.0405 | +0.433% |
| 5.sql | 578.3640 / 9.4420 | 588.1510 / 7.0607 | +9.7870 | +1.692% |
| 6.sql | 24.1020 / 0.1737 | 24.1870 / 0.1105 | +0.0850 | +0.353% |
| 7.sql | 281.8965 / 2.9683 | 283.2430 / 3.1748 | +1.3465 | +0.478% |
| 8.sql | 24.8620 / 0.3980 | 25.1605 / 0.3105 | +0.2985 | +1.201% |
| 9.sql | 106.8025 / 1.8967 | 107.0240 / 1.0612 | +0.2215 | +0.207% |
| 10.sql | 64.0890 / 0.2802 | 65.2130 / 1.6013 | +1.1240 | +1.754% |
| 11.sql | 8.1990 / 0.1140 | 8.1790 / 0.0763 | -0.0200 | -0.244% |
| 12.sql | 15.3250 / 0.1160 | 15.2410 / 0.0987 | -0.0840 | -0.548% |
| 13.sql | 60.9030 / 2.5050 | 60.4755 / 1.3897 | -0.4275 | -0.702% |
| 14.sql | 8.9135 / 0.1620 | 8.8710 / 0.0470 | -0.0425 | -0.477% |
| 15.sql | 27.5295 / 1.6783 | 28.2600 / 1.6178 | +0.7305 | +2.654% |
| 16.sql | 69.0705 / 0.8760 | 68.2980 / 1.2168 | -0.7725 | -1.118% |
| 17.sql | 22.1650 / 0.1328 | 22.4605 / 0.5198 | +0.2955 | +1.333% |
| 18.sql | 43.1300 / 1.7755 | 42.9740 / 1.5358 | -0.1560 | -0.362% |
| 19.sql | 40.1760 / 1.0437 | 41.4860 / 1.5958 | +1.3100 | +3.261% |
| 20.sql | 32.7750 / 0.7805 | 33.0050 / 0.6915 | +0.2300 | +0.702% |
| 21.sql | 44.2620 / 0.5027 | 44.2980 / 0.5108 | +0.0360 | +0.081% |
| 22.sql | 9.8010 / 0.9968 | 10.0700 / 0.8340 | +0.2690 | +2.745% |
