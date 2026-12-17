# Concrete logical operator ownership and flat modules

## The change

The former 26-variant logical Node enum is replaced by concrete types implementing LogicalOperator. Shared input and expression traversal, replacement, validation, output bindings and EXPLAIN consume that contract. All 26 logical and 3 physical operator source files now live directly under their crate src/ directories, with root type re-exports and no operators wrapper. Concrete LogicalOperator implementations contain their own validation and argument formatting; plan/validate.rs and print/operators.rs are removed. Shared pool/reference checks and expression/identifier formatting remain common. Consistent supplies diagnostic child references through visit_explain_inputs, so the common printer does not inspect its concrete type. Binder construction, semantic optimizer rules and backend handlers inspect concrete types. Typed contiguous pools retain u32 identities and source spans; replacement reuses freed slots. A plan clone copies pools, and temporary owned snapshots move their values back into pools. There is no permanent Box or Arc allocation for each stored node.

An external test relation passes through the full optimizer and both ordinary and PostgreSQL-format EXPLAIN. Unknown relations retain opaque input layouts and filter boundaries; unproved cardinality, uniqueness and row identity do not become optimization evidence. Execution still requires a physical-planning/backend implementation. The maintained interface is documented in [the logical contract](../operators/33-logical-operator-contract.md).

## Reproduction and identities

The measured runtime candidate is `d6e888fd1303ce6e1f7f26c91a8d442b9ac533c1`. An immutable Git archive contains 2042 tracked files; user document edits and ignored development drafts are excluded. The final documentation-only commit is identified separately in PR delivery metadata.

| Side | Revision | Release SHA-256 |
| --- | --- | --- |
| baseline | `f3b052528293c47f1b28eec3c9f3b7791331caed` | `0393be6326b37e7aea6e759dbccbcb26dfc9f345aa0bbf15390fdf652166c164` |
| candidate | `d6e888fd1303ce6e1f7f26c91a8d442b9ac533c1` | `ebc3569662a0ee83699dcd876042e014f5b70e5390936493f5ea2c28099731f9` |

The baseline binary reuses verified R20A1 runtime `4d03b3f6e3708916ba565e669666068295a59144`. Only three maintained Markdown documents differ between that runtime and the merge base. The baseline and candidate are both measured again sequentially on the same Intel Xeon Platinum 8168 host (40 visible CPUs), with the same two native database files totaling 20.72 GiB, 40 workers, 3 warmups and 10 repetitions. Before/after SHA-256 checks verify unchanged data. Querybrew revision is `067d5d0d118c55ad1df0fd26a8cac583e390f1e5` with a clean checkout. ClickBench contains all 43 queries and TPC-H uses SF10 with all 22 queries. No workload, warmup or repetition is removed.

Default selects the existing vectorized path. The second comparison requests engine=compiled and qc_tier=direct; it measures that existing request path, including any existing admission/fallback behavior, rather than proving every query is JIT compiled. The candidate default runs go through the existing cargo xtask bench bridge, which records resolved configuration and binary identities. Other runs use the same querybrew benchmark.py runner directly. The commands, in execution order, are:

```sh
uv run --no-project --python /home/wenlong/dev/querybrew/.venv/bin/python benchmark.py -j /home/wenlong/dev/brewdb/target/querybrew/r20a2-flat-modules/default-baseline-clickbench/config.json default
uv run --no-project --python /home/wenlong/dev/querybrew/.venv/bin/python benchmark.py -j /home/wenlong/dev/brewdb/target/querybrew/r20a2-flat-modules/default-baseline-tpch/config.json default
cargo xtask bench --config /home/wenlong/dev/brewdb/target/querybrew/r20a2-flat-modules/default-candidate-clickbench/config.json default
cargo xtask bench --config /home/wenlong/dev/brewdb/target/querybrew/r20a2-flat-modules/default-candidate-tpch/config.json default
uv run --no-project --python /home/wenlong/dev/querybrew/.venv/bin/python benchmark.py -j /home/wenlong/dev/brewdb/target/querybrew/r20a2-flat-modules/compiled-baseline-clickbench/config.json default
uv run --no-project --python /home/wenlong/dev/querybrew/.venv/bin/python benchmark.py -j /home/wenlong/dev/brewdb/target/querybrew/r20a2-flat-modules/compiled-baseline-tpch/config.json default
uv run --no-project --python /home/wenlong/dev/querybrew/.venv/bin/python benchmark.py -j /home/wenlong/dev/brewdb/target/querybrew/r20a2-flat-modules/compiled-candidate-clickbench/config.json default
uv run --no-project --python /home/wenlong/dev/querybrew/.venv/bin/python benchmark.py -j /home/wenlong/dev/brewdb/target/querybrew/r20a2-flat-modules/compiled-candidate-tpch/config.json default
```

Candidate release build: cargo build --release --package brew-cli, with the repository CPU and branch-alignment configuration and no replacing RUSTFLAGS. Exact commands, working directories, machine.json, configuration changes, runner identity, binary hashes and resolved manifests are under target/querybrew/r20a2-flat-modules/.

## Correctness validation

The complete cargo xtask ci --full passes: 7,800 passed, 0 failed, 3 existing ignored cases. Stages include layer checks, strict Clippy, workspace tests, strict rustdoc, actual Rust 1.88 and external compatibility corpus 7/7. The corpus artifact inventory verifies this candidate's brew library, logical/physical crates and actual BREW_COMPAT_BREW shell. Engine dependencies use opt-level=2 with debug assertions; the generated parser uses debug=1. The harness revision is `96bc2b8b67a48af56d351b4dff6e56ee09175ded`. Its original Cargo.lock and the separately recorded user documents are preserved.

```sh
CARGO_INCREMENTAL=0 \
CARGO_PROFILE_DEV_DEBUG=line-tables-only \
RUSTFLAGS="-D warnings -C target-cpu=x86-64-v3 -C llvm-args=--x86-branches-within-32B-boundaries" \
RUSTDOCFLAGS="-D warnings" \
cargo xtask ci --full
```

The immutable source/build directory is target/r20a-physical-framework/candidate-source/, with BREW_TESTING_REPO=/home/wenlong/dev/brewdb-testing. Source manifests, logs, process evidence, artifact profiles and summary are under target/r20a2-flat-modules/. Earlier incomplete candidates remain under its attempts/ directory and do not validate this revision. No ignored case or exclusion was added. Completed test executables are hashed and removed after successful execution to recover disk space; their identities remain recorded, while the actual corpus executable and libraries are retained.

## Paired performance

Times are server milliseconds, including parsing, planning, execution and result formatting as timed by the existing shell adapter. Suite totals sum per-query medians; they are not whole-benchmark elapsed time. All 260 side/query records succeed. IQR uses the inclusive quartiles of the 10 samples. A positive change means slower.

| Request path | Suite | Baseline total ms | Candidate total ms | Change |
| --- | --- | ---: | ---: | ---: |
| default | clickbench | 2843.5350 | 2846.0415 | +0.088% |
| default | tpch | 775.1240 | 779.0425 | +0.506% |
| compiled | clickbench | 26093.7745 | 26287.7035 | +0.743% |
| compiled | tpch | 1887.3690 | 2163.4600 | +14.628% |

The following table retains the three largest positive absolute differences for each request path and suite. The full table also retains smaller queries with larger relative differences. These are measurements from one sequential pair; their IQRs do not establish the cause of a difference or prove the absence of a regression. No new tolerance threshold is imposed. Performance acceptance remains pending user review.

| Request path | Suite | Query | Baseline median / IQR | Candidate median / IQR | Delta ms | Change |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| default | clickbench | 28.sql | 753.5430 / 12.3977 | 759.3510 / 29.2418 | +5.8080 | +0.771% |
| default | clickbench | 21.sql | 150.0275 / 0.6858 | 153.8580 / 4.1880 | +3.8305 | +2.553% |
| default | clickbench | 25.sql | 43.7545 / 1.9012 | 46.5795 / 2.3245 | +2.8250 | +6.456% |
| default | tpch | 7.sql | 42.3485 / 1.7853 | 43.1135 / 2.1442 | +0.7650 | +1.806% |
| default | tpch | 3.sql | 45.0320 / 1.2353 | 45.7640 / 1.4680 | +0.7320 | +1.626% |
| default | tpch | 8.sql | 25.0800 / 0.4620 | 25.6835 / 0.4100 | +0.6035 | +2.406% |
| compiled | clickbench | 28.sql | 17433.1035 / 62.9527 | 17499.0895 / 73.4305 | +65.9860 | +0.379% |
| compiled | clickbench | 30.sql | 260.2805 / 5.4932 | 291.7375 / 5.2355 | +31.4570 | +12.086% |
| compiled | clickbench | 31.sql | 274.6200 / 1.4603 | 303.9125 / 8.8850 | +29.2925 | +10.667% |
| compiled | tpch | 5.sql | 585.7200 / 7.6072 | 687.7795 / 34.5978 | +102.0595 | +17.425% |
| compiled | tpch | 7.sql | 288.4405 / 4.3675 | 364.0065 / 153.0833 | +75.5660 | +26.198% |
| compiled | tpch | 3.sql | 262.5130 / 4.3575 | 316.8240 / 23.8270 | +54.3110 | +20.689% |

### Default q27 and neighboring queries

The full-suite default q27 difference is +1.8105 ms (+7.041%), with baseline/candidate IQRs 0.3217/1.0363 ms. The q25 difference is +2.8250 ms (+6.456%) and q21 is +3.8305 ms (+2.553%). These observations prompted a diagnostic follow-up using the existing querybrew tools. No runtime source or binary is changed after the complete gate or main measurement.

querybrew perf.py doctor, record and report run with existing sudo permission because perf_event_paranoid=4 prevents ordinary-user event access. Machine configuration is unchanged. The isolated default q27 captures repeat the warm query in separate 2-second rounds, 3 warmups, 99 Hz and up to 4 seconds of CPU sampling. These are different conditions from 13 executions of q27 after the original query prefix. Counters are normalized by completed executions in each independent round; task-clock is summed engine CPU milliseconds, not wall time.

| Metric per execution | Baseline | Candidate | Change |
| --- | ---: | ---: | ---: |
| instructions | 2287159863.5429 | 2288776192.2000 | +0.071% |
| cycles | 2560500634.2857 | 2645889554.4000 | +3.335% |
| task-clock | 962.5326 | 961.5111 | -0.106% |

CPU samples total 3,866/3,985; unresolved symbols account for 8.41%/7.80%. Lost-record observations are retained in evidence-summary.json and the raw analysis. The leading resolved hotspots are:

| Side | Function | CPU sample share |
| --- | --- | ---: |
| baseline | <brew_native[3678e0f5f4d0d32e]::Lengths>::extend_at | 28.013% |
| baseline | <brew_vector[b560857a6006ad52]::vector::Data>::signed_block | 9.105% |
| baseline | brew_functions_aggregate[a00155645f705390]::aggregate::many_runs::<i64> | 9.105% |
| candidate | <brew_native[3678e0f5f4d0d32e]::Lengths>::extend_at | 27.478% |
| candidate | brew_functions_aggregate[a00155645f705390]::aggregate::many_runs::<i64> | 13.325% |
| candidate | brew_functions_common[6048c2721ae73b18]::compare::against_code::<brew_functions_common[6048c2721ae73b18]::shape::identity> | 8.281% |

After profiling, independent ordinary-user timing retains the original ClickBench prefix0..27 and candidate/baseline/candidate order, with the original 3 warmups/10 repetitions/40 workers and identical native data. All 84 query records succeed. The following table gives medians and IQRs in server milliseconds:

| Query | Baseline median / IQR | Candidate first median / IQR | Candidate last median / IQR | Candidate changes |
| --- | ---: | ---: | ---: | ---: |
| 21.sql | 154.9935 / 3.9562 | 154.6200 / 2.6273 | 155.5835 / 6.1277 | -0.241% / +0.381% |
| 25.sql | 45.0710 / 1.9262 | 45.4100 / 1.6215 | 44.8235 / 2.3827 | +0.752% / -0.549% |
| 27.sql | 25.8525 / 0.2920 | 26.7790 / 0.1718 | 26.6010 / 0.3143 | +3.584% / +2.895% |

These controls supplement the full-suite pair; they do not replace it or establish a causal performance fix. The original and remaining positive differences stay visible, without a new tolerance threshold or a claim that performance acceptance is complete. The sampling window and repeated-query conditions limit comparisons with the prefix timings. No separate allocation counter or planning-only CPU profile is claimed. Slot-reuse and clone-isolation tests establish structural behavior; end-to-end timings include planning without isolating its cost.

Raw configurations, exact commands, capability probes, profiles, counter rounds and all samples are under target/querybrew/r20a2-flat-modules/residual-check/. evidence-summary.json indexes the observations; profile-report.html is the offline report. This revision does not reuse earlier R20A2 PMU observations as evidence for its own binary.

 Historical R20A1 measurements in [report 200](200-physical-generation-modules.md) and original R20A2 measurements/diagnostics in [report 201](201-logical-operator-contract.md) belong to their own candidates and are not substituted for this pair. The earlier compiled q20/q21 residual and PMU observations do not validate this changed runtime.

### Compiled TPC-H and ClickBench follow-up

The first complete compiled TPC-H pair rises 14.628%, primarily q1 (+19.821%), q3 (+20.689%), q5 (+17.425%) and q7 (+26.198%). Candidate q7 IQR is 153.0833 ms versus 4.3675 ms for the baseline. These results are retained above and below; no other suite's improvement offsets them for acceptance.

After the default investigation, separate querybrew perf.py doctor/record/report runs capture isolated warm compiled/direct q1 for both binaries using existing sudo permission, the same 2-second rounds, 3 warmups, 99 Hz and up to 4 seconds of CPU sampling. These conditions differ from the original full-suite timing. Counters are normalized by completed query calls in their own rounds.

| Metric per execution | Baseline | Candidate | Change |
| --- | ---: | ---: | ---: |
| instructions | 22609021851.0769 | 22609392464.3846 | +0.0016% |
| cycles | 14465092977.4615 | 14413036420.4615 | -0.3599% |
| task-clock | 4517.1900 | 4556.3992 | +0.8680% |

CPU samples total 6,156/6,147, with unresolved symbols 92.15%/91.10%. Sampling and counter evidence do not establish the cause of the original timing increase. Exact symbols, counter rounds, sample quality and capability limits remain in compiled-check/evidence-summary.json and profile-report.html.

Independent ordinary-user timing after profiling reruns the complete TPC-H SF10 suite in candidate/baseline/candidate order, all 22 queries with the original 3 warmups/10 repetitions/40 workers. All 66 query records succeed; no source or binary changes intervene.

| Run | Sum of query medians ms | Change from middle baseline |
| --- | ---: | ---: |
| candidate first | 1887.4265 | -0.967% |
| baseline | 1905.8505 | reference |
| candidate last | 1903.8280 | -0.106% |

The original +14.628% suite increase does not recur in either complete-suite control. This is evidence against treating that first pair as a stable increase of the same size; it does not identify the cause or prove that every query has no regression. Per-query controls remain explicit:

| Query | Baseline median / IQR | Candidate first median / IQR | Candidate last median / IQR | Candidate changes |
| --- | ---: | ---: | ---: | ---: |
| 1.sql | 120.9890 / 1.5000 | 121.7770 / 1.4227 | 120.5175 / 1.6260 | +0.651% / -0.390% |
| 2.sql | 15.8895 / 0.8857 | 16.1135 / 0.5447 | 15.9945 / 0.9160 | +1.410% / +0.661% |
| 3.sql | 265.5840 / 1.3208 | 261.7105 / 2.4375 | 267.2375 / 3.1290 | -1.458% / +0.623% |
| 4.sql | 9.4825 / 0.1525 | 9.4125 / 0.0768 | 9.5285 / 0.2565 | -0.738% / +0.485% |
| 5.sql | 592.1890 / 19.2413 | 583.7175 / 8.5635 | 591.7155 / 4.1527 | -1.431% / -0.080% |
| 6.sql | 24.2575 / 0.1822 | 24.3200 / 0.1168 | 24.5250 / 0.0980 | +0.258% / +1.103% |
| 7.sql | 293.4030 / 3.5285 | 287.1785 / 2.6778 | 293.0975 / 1.5890 | -2.121% / -0.104% |
| 8.sql | 25.1720 / 0.3760 | 25.5035 / 0.8350 | 25.4675 / 0.2278 | +1.317% / +1.174% |
| 9.sql | 108.3610 / 2.3773 | 106.6275 / 2.2973 | 107.9325 / 2.0637 | -1.600% / -0.395% |
| 10.sql | 65.5980 / 1.4215 | 65.5265 / 2.1825 | 64.7020 / 0.5367 | -0.109% / -1.366% |
| 11.sql | 8.2195 / 0.3405 | 8.2860 / 0.2758 | 8.2530 / 0.1760 | +0.809% / +0.408% |
| 12.sql | 15.3955 / 0.1725 | 15.5120 / 0.0623 | 15.4920 / 0.0545 | +0.757% / +0.627% |
| 13.sql | 61.1935 / 0.7660 | 62.1540 / 0.9415 | 60.5505 / 1.0413 | +1.570% / -1.051% |
| 14.sql | 8.9625 / 0.3550 | 9.0210 / 0.1557 | 8.9940 / 0.0435 | +0.653% / +0.351% |
| 15.sql | 29.3930 / 2.1245 | 28.4445 / 1.2422 | 27.3495 / 1.8467 | -3.227% / -6.952% |
| 16.sql | 68.0245 / 1.4425 | 68.6850 / 1.7620 | 68.4045 / 1.6030 | +0.971% / +0.559% |
| 17.sql | 22.8185 / 1.2707 | 22.8640 / 0.5235 | 22.4240 / 0.1978 | +0.199% / -1.729% |
| 18.sql | 43.1155 / 1.1017 | 42.6060 / 0.8330 | 43.3555 / 1.8575 | -1.182% / +0.557% |
| 19.sql | 41.7575 / 1.2493 | 40.5045 / 0.4648 | 40.9060 / 0.7530 | -3.001% / -2.039% |
| 20.sql | 32.5530 / 0.6690 | 32.8975 / 1.1007 | 32.8045 / 0.5925 | +1.058% / +0.773% |
| 21.sql | 44.3970 / 0.3335 | 44.4955 / 0.1875 | 44.4640 / 0.2660 | +0.222% / +0.151% |
| 22.sql | 9.0950 / 0.9015 | 10.0695 / 0.8558 | 10.1125 / 1.0465 | +10.715% / +11.187% |

The original compiled ClickBench q30/q31 differences (+12.086%/+10.667%) also receive a separate ordinary-user isolated C/B/C check, with unchanged 3 warmups/10 repetitions/40 workers. All six records succeed. These checks omit the original prefix, including the long q28, so they do not validate absence of a prefix-dependent effect.

| Query | Baseline median / IQR | Candidate first median / IQR | Candidate last median / IQR | Candidate changes |
| --- | ---: | ---: | ---: | ---: |
| 30.sql | 259.5535 / 5.3447 | 258.1175 / 1.6635 | 263.5705 / 2.4973 | -0.553% / +1.548% |
| 31.sql | 283.4900 / 2.1885 | 282.0380 / 4.9597 | 286.8935 / 3.6012 | -0.512% / +1.201% |

A read-only EXPLAIN comparison of default q27 after all timings produces identical baseline/candidate output (q27-plans/comparison.json). This supports preservation of the displayed optimized plan; it does not prove generated code or runtime state identity. The default q27 prefix residual of +2.895%/+3.584%, about 0.75 to 0.93 ms, remains unresolved and pending user acceptance. No runtime performance fix or general absence of regression is claimed. Both the initial full-suite positives and all independent controls remain available for review.

Commands, configurations, samples, profiles and identities are under target/querybrew/r20a2-flat-modules/compiled-check/. Together with residual-check/, these add 156 successful side/query timing records after the 260 primary records. Main native data hashes are unchanged; binary hashes are rechecked and subsequent operations are read-only. Remote CI remains user-waived and unverified.

### Complete per-query medians and IQRs

| Request path | Suite | Query | Baseline median | Baseline IQR | Candidate median | Candidate IQR | Delta ms | Change |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| default | clickbench | 0.sql | 0.0180 | 0.0010 | 0.0200 | 0.0023 | +0.0020 | +11.111% |
| default | clickbench | 1.sql | 0.1060 | 0.0107 | 0.1045 | 0.0065 | -0.0015 | -1.415% |
| default | clickbench | 2.sql | 0.0885 | 0.0120 | 0.0910 | 0.0058 | +0.0025 | +2.825% |
| default | clickbench | 3.sql | 0.0665 | 0.0035 | 0.0695 | 0.0045 | +0.0030 | +4.511% |
| default | clickbench | 4.sql | 0.1145 | 0.0092 | 0.1320 | 0.0090 | +0.0175 | +15.284% |
| default | clickbench | 5.sql | 0.2390 | 0.0132 | 0.2515 | 0.0108 | +0.0125 | +5.230% |
| default | clickbench | 6.sql | 0.2645 | 0.0112 | 0.2825 | 0.0205 | +0.0180 | +6.805% |
| default | clickbench | 7.sql | 10.5755 | 2.6555 | 10.7805 | 2.0655 | +0.2050 | +1.938% |
| default | clickbench | 8.sql | 108.7265 | 0.9890 | 108.4145 | 0.1480 | -0.3120 | -0.287% |
| default | clickbench | 9.sql | 136.2055 | 0.9775 | 134.5040 | 1.0010 | -1.7015 | -1.249% |
| default | clickbench | 10.sql | 40.3165 | 0.1178 | 40.4850 | 1.3627 | +0.1685 | +0.418% |
| default | clickbench | 11.sql | 44.4560 | 1.3903 | 43.6145 | 1.3287 | -0.8415 | -1.893% |
| default | clickbench | 12.sql | 27.5380 | 5.8960 | 26.2280 | 0.5158 | -1.3100 | -4.757% |
| default | clickbench | 13.sql | 69.7800 | 2.7280 | 69.8565 | 0.7318 | +0.0765 | +0.110% |
| default | clickbench | 14.sql | 64.4665 | 1.9853 | 64.1345 | 2.4575 | -0.3320 | -0.515% |
| default | clickbench | 15.sql | 0.5660 | 0.6397 | 0.5940 | 0.1418 | +0.0280 | +4.947% |
| default | clickbench | 16.sql | 136.1345 | 1.3980 | 136.5645 | 0.9070 | +0.4300 | +0.316% |
| default | clickbench | 17.sql | 8.0505 | 0.6010 | 8.0115 | 0.2180 | -0.0390 | -0.484% |
| default | clickbench | 18.sql | 317.4295 | 4.7653 | 320.2365 | 3.4812 | +2.8070 | +0.884% |
| default | clickbench | 19.sql | 1.7840 | 0.3410 | 1.8080 | 0.0590 | +0.0240 | +1.345% |
| default | clickbench | 20.sql | 152.2110 | 12.1742 | 149.2285 | 6.5430 | -2.9825 | -1.959% |
| default | clickbench | 21.sql | 150.0275 | 0.6858 | 153.8580 | 4.1880 | +3.8305 | +2.553% |
| default | clickbench | 22.sql | 56.4910 | 1.3158 | 57.5510 | 0.6127 | +1.0600 | +1.876% |
| default | clickbench | 23.sql | 32.1135 | 2.1098 | 31.6495 | 1.3265 | -0.4640 | -1.445% |
| default | clickbench | 24.sql | 11.0780 | 0.5598 | 10.9255 | 0.3660 | -0.1525 | -1.377% |
| default | clickbench | 25.sql | 43.7545 | 1.9012 | 46.5795 | 2.3245 | +2.8250 | +6.456% |
| default | clickbench | 26.sql | 11.4550 | 0.3368 | 11.6455 | 0.6120 | +0.1905 | +1.663% |
| default | clickbench | 27.sql | 25.7150 | 0.3217 | 27.5255 | 1.0363 | +1.8105 | +7.041% |
| default | clickbench | 28.sql | 753.5430 | 12.3977 | 759.3510 | 29.2418 | +5.8080 | +0.771% |
| default | clickbench | 29.sql | 3.0865 | 0.0463 | 3.0665 | 0.1150 | -0.0200 | -0.648% |
| default | clickbench | 30.sql | 68.7450 | 0.4480 | 68.9190 | 0.5468 | +0.1740 | +0.253% |
| default | clickbench | 31.sql | 72.1870 | 0.6797 | 72.0705 | 0.7182 | -0.1165 | -0.161% |
| default | clickbench | 32.sql | 386.2120 | 20.0797 | 382.0765 | 22.3890 | -4.1355 | -1.071% |
| default | clickbench | 33.sql | 0.6385 | 0.4483 | 0.5395 | 0.0252 | -0.0990 | -15.505% |
| default | clickbench | 34.sql | 0.5270 | 0.0345 | 0.5520 | 0.0202 | +0.0250 | +4.744% |
| default | clickbench | 35.sql | 0.6260 | 0.0335 | 0.6390 | 0.0218 | +0.0130 | +2.077% |
| default | clickbench | 36.sql | 16.6520 | 3.9123 | 13.9100 | 1.4957 | -2.7420 | -16.466% |
| default | clickbench | 37.sql | 13.9760 | 1.3633 | 13.8465 | 1.4105 | -0.1295 | -0.927% |
| default | clickbench | 38.sql | 5.2285 | 0.1295 | 4.8310 | 0.1500 | -0.3975 | -7.603% |
| default | clickbench | 39.sql | 32.5365 | 2.7605 | 31.3820 | 2.0232 | -1.1545 | -3.548% |
| default | clickbench | 40.sql | 19.6640 | 1.5113 | 19.3310 | 1.6250 | -0.3330 | -1.693% |
| default | clickbench | 41.sql | 13.8160 | 0.5663 | 13.6060 | 0.6470 | -0.2100 | -1.520% |
| default | clickbench | 42.sql | 6.3255 | 0.4245 | 6.7750 | 0.3987 | +0.4495 | +7.106% |
| default | tpch | 1.sql | 23.9800 | 0.8692 | 23.8530 | 0.2298 | -0.1270 | -0.530% |
| default | tpch | 2.sql | 15.9690 | 0.5240 | 15.9775 | 0.6350 | +0.0085 | +0.053% |
| default | tpch | 3.sql | 45.0320 | 1.2353 | 45.7640 | 1.4680 | +0.7320 | +1.626% |
| default | tpch | 4.sql | 9.7360 | 0.0963 | 9.9165 | 0.2298 | +0.1805 | +1.854% |
| default | tpch | 5.sql | 70.6285 | 0.5187 | 70.6300 | 0.3000 | +0.0015 | +0.002% |
| default | tpch | 6.sql | 10.0690 | 0.3140 | 10.2160 | 0.2640 | +0.1470 | +1.460% |
| default | tpch | 7.sql | 42.3485 | 1.7853 | 43.1135 | 2.1442 | +0.7650 | +1.806% |
| default | tpch | 8.sql | 25.0800 | 0.4620 | 25.6835 | 0.4100 | +0.6035 | +2.406% |
| default | tpch | 9.sql | 107.8320 | 1.9447 | 107.7125 | 1.6425 | -0.1195 | -0.111% |
| default | tpch | 10.sql | 64.4290 | 1.1285 | 64.5925 | 1.1792 | +0.1635 | +0.254% |
| default | tpch | 11.sql | 8.1555 | 0.1438 | 8.3650 | 0.2668 | +0.2095 | +2.569% |
| default | tpch | 12.sql | 15.3890 | 0.1355 | 15.7040 | 0.1885 | +0.3150 | +2.047% |
| default | tpch | 13.sql | 60.3125 | 0.8365 | 60.4165 | 1.5592 | +0.1040 | +0.172% |
| default | tpch | 14.sql | 9.0990 | 0.2233 | 8.9780 | 0.1318 | -0.1210 | -1.330% |
| default | tpch | 15.sql | 27.9425 | 1.6448 | 28.0450 | 1.5083 | +0.1025 | +0.367% |
| default | tpch | 16.sql | 68.5995 | 0.7895 | 68.7080 | 0.8107 | +0.1085 | +0.158% |
| default | tpch | 17.sql | 22.3280 | 0.8855 | 22.4975 | 0.5225 | +0.1695 | +0.759% |
| default | tpch | 18.sql | 42.8365 | 2.0292 | 42.8080 | 1.0067 | -0.0285 | -0.067% |
| default | tpch | 19.sql | 18.1240 | 0.4262 | 18.4470 | 0.4835 | +0.3230 | +1.782% |
| default | tpch | 20.sql | 33.4345 | 0.5790 | 33.3795 | 0.4967 | -0.0550 | -0.165% |
| default | tpch | 21.sql | 44.5805 | 0.7585 | 44.4915 | 0.3655 | -0.0890 | -0.200% |
| default | tpch | 22.sql | 9.2185 | 0.1835 | 9.7435 | 0.6822 | +0.5250 | +5.695% |
| compiled | clickbench | 0.sql | 0.0180 | 0.0008 | 0.0200 | 0.0030 | +0.0020 | +11.111% |
| compiled | clickbench | 1.sql | 0.1005 | 0.0100 | 0.1095 | 0.0090 | +0.0090 | +8.955% |
| compiled | clickbench | 2.sql | 0.0870 | 0.0125 | 0.0960 | 0.0130 | +0.0090 | +10.345% |
| compiled | clickbench | 3.sql | 0.0680 | 0.0037 | 0.0765 | 0.0068 | +0.0085 | +12.500% |
| compiled | clickbench | 4.sql | 0.1115 | 0.0050 | 0.1315 | 0.0060 | +0.0200 | +17.937% |
| compiled | clickbench | 5.sql | 0.2330 | 0.0072 | 0.2635 | 0.0068 | +0.0305 | +13.090% |
| compiled | clickbench | 6.sql | 0.3145 | 0.0183 | 0.3395 | 0.0038 | +0.0250 | +7.949% |
| compiled | clickbench | 7.sql | 12.9015 | 0.0700 | 12.8445 | 0.1988 | -0.0570 | -0.442% |
| compiled | clickbench | 8.sql | 207.7860 | 7.3960 | 206.2115 | 4.4345 | -1.5745 | -0.758% |
| compiled | clickbench | 9.sql | 214.4770 | 3.8325 | 213.9345 | 3.6783 | -0.5425 | -0.253% |
| compiled | clickbench | 10.sql | 30.2630 | 0.6890 | 30.4355 | 0.3855 | +0.1725 | +0.570% |
| compiled | clickbench | 11.sql | 32.4545 | 0.4937 | 32.0220 | 0.3468 | -0.4325 | -1.333% |
| compiled | clickbench | 12.sql | 436.8365 | 5.5575 | 433.3335 | 2.5135 | -3.5030 | -0.802% |
| compiled | clickbench | 13.sql | 683.9125 | 11.9497 | 679.5245 | 2.3085 | -4.3880 | -0.642% |
| compiled | clickbench | 14.sql | 452.5785 | 2.5315 | 455.2370 | 5.4575 | +2.6585 | +0.587% |
| compiled | clickbench | 15.sql | 0.5490 | 0.0375 | 0.5990 | 0.0415 | +0.0500 | +9.107% |
| compiled | clickbench | 16.sql | 615.9010 | 5.1245 | 622.2295 | 2.8853 | +6.3285 | +1.028% |
| compiled | clickbench | 17.sql | 7.9970 | 0.3032 | 7.8060 | 0.1898 | -0.1910 | -2.388% |
| compiled | clickbench | 18.sql | 957.5415 | 9.7412 | 972.7405 | 7.3797 | +15.1990 | +1.587% |
| compiled | clickbench | 19.sql | 1.3700 | 0.2302 | 1.6965 | 0.4842 | +0.3265 | +23.832% |
| compiled | clickbench | 20.sql | 522.5940 | 3.0737 | 523.5365 | 1.8825 | +0.9425 | +0.180% |
| compiled | clickbench | 21.sql | 731.3850 | 6.1658 | 731.3665 | 1.9395 | -0.0185 | -0.003% |
| compiled | clickbench | 22.sql | 1373.1120 | 6.2413 | 1389.0410 | 6.5200 | +15.9290 | +1.160% |
| compiled | clickbench | 23.sql | 51.1595 | 1.0815 | 50.6975 | 3.5380 | -0.4620 | -0.903% |
| compiled | clickbench | 24.sql | 18.4915 | 0.8947 | 18.1350 | 0.8700 | -0.3565 | -1.928% |
| compiled | clickbench | 25.sql | 218.7205 | 3.4963 | 220.3405 | 3.1192 | +1.6200 | +0.741% |
| compiled | clickbench | 26.sql | 18.3720 | 1.2075 | 18.6025 | 1.1135 | +0.2305 | +1.255% |
| compiled | clickbench | 27.sql | 517.4535 | 2.3913 | 525.1195 | 3.9665 | +7.6660 | +1.481% |
| compiled | clickbench | 28.sql | 17433.1035 | 62.9527 | 17499.0895 | 73.4305 | +65.9860 | +0.379% |
| compiled | clickbench | 29.sql | 3.1005 | 0.0755 | 3.2000 | 0.0640 | +0.0995 | +3.209% |
| compiled | clickbench | 30.sql | 260.2805 | 5.4932 | 291.7375 | 5.2355 | +31.4570 | +12.086% |
| compiled | clickbench | 31.sql | 274.6200 | 1.4603 | 303.9125 | 8.8850 | +29.2925 | +10.667% |
| compiled | clickbench | 32.sql | 888.0070 | 23.8680 | 900.1370 | 75.9080 | +12.1300 | +1.366% |
| compiled | clickbench | 33.sql | 0.4850 | 0.0220 | 1.3390 | 0.0280 | +0.8540 | +176.082% |
| compiled | clickbench | 34.sql | 0.5250 | 0.0208 | 0.5745 | 0.0058 | +0.0495 | +9.429% |
| compiled | clickbench | 35.sql | 0.6260 | 0.0245 | 0.6745 | 0.0065 | +0.0485 | +7.748% |
| compiled | clickbench | 36.sql | 24.5855 | 4.5538 | 21.7750 | 1.9630 | -2.8105 | -11.432% |
| compiled | clickbench | 37.sql | 14.4325 | 1.3150 | 18.4565 | 8.9833 | +4.0240 | +27.882% |
| compiled | clickbench | 38.sql | 13.8350 | 0.3872 | 16.4170 | 0.5098 | +2.5820 | +18.663% |
| compiled | clickbench | 39.sql | 50.4350 | 2.7085 | 60.2355 | 6.7680 | +9.8005 | +19.432% |
| compiled | clickbench | 40.sql | 7.4705 | 0.8820 | 7.2920 | 0.3385 | -0.1785 | -2.389% |
| compiled | clickbench | 41.sql | 8.1275 | 0.4420 | 8.5585 | 0.2213 | +0.4310 | +5.303% |
| compiled | clickbench | 42.sql | 7.3525 | 0.2450 | 7.8145 | 0.3897 | +0.4620 | +6.284% |
| compiled | tpch | 1.sql | 120.3850 | 0.9753 | 144.2465 | 3.2393 | +23.8615 | +19.821% |
| compiled | tpch | 2.sql | 16.2750 | 1.0083 | 15.8555 | 0.4992 | -0.4195 | -2.578% |
| compiled | tpch | 3.sql | 262.5130 | 4.3575 | 316.8240 | 23.8270 | +54.3110 | +20.689% |
| compiled | tpch | 4.sql | 9.4115 | 0.0875 | 10.3550 | 0.2543 | +0.9435 | +10.025% |
| compiled | tpch | 5.sql | 585.7200 | 7.6072 | 687.7795 | 34.5978 | +102.0595 | +17.425% |
| compiled | tpch | 6.sql | 24.1120 | 0.1530 | 26.0860 | 0.5505 | +1.9740 | +8.187% |
| compiled | tpch | 7.sql | 288.4405 | 4.3675 | 364.0065 | 153.0833 | +75.5660 | +26.198% |
| compiled | tpch | 8.sql | 25.1255 | 0.3875 | 26.8005 | 0.5485 | +1.6750 | +6.667% |
| compiled | tpch | 9.sql | 108.3225 | 1.4795 | 114.9675 | 2.0610 | +6.6450 | +6.134% |
| compiled | tpch | 10.sql | 64.4250 | 0.6910 | 67.6175 | 0.3317 | +3.1925 | +4.955% |
| compiled | tpch | 11.sql | 8.1490 | 0.1100 | 8.5930 | 0.1893 | +0.4440 | +5.449% |
| compiled | tpch | 12.sql | 15.3215 | 0.0768 | 15.9305 | 0.3453 | +0.6090 | +3.975% |
| compiled | tpch | 13.sql | 61.5570 | 1.8087 | 62.8635 | 2.1450 | +1.3065 | +2.122% |
| compiled | tpch | 14.sql | 8.9465 | 0.1037 | 9.1025 | 0.1560 | +0.1560 | +1.744% |
| compiled | tpch | 15.sql | 27.0805 | 0.6360 | 27.0810 | 1.5593 | +0.0005 | +0.002% |
| compiled | tpch | 16.sql | 69.0005 | 2.0230 | 69.0300 | 1.7230 | +0.0295 | +0.043% |
| compiled | tpch | 17.sql | 22.5400 | 0.7590 | 22.2625 | 0.5652 | -0.2775 | -1.231% |
| compiled | tpch | 18.sql | 42.7570 | 1.3510 | 44.4645 | 1.3180 | +1.7075 | +3.993% |
| compiled | tpch | 19.sql | 40.9340 | 0.6192 | 42.2560 | 1.4060 | +1.3220 | +3.230% |
| compiled | tpch | 20.sql | 32.4720 | 1.2965 | 33.5520 | 1.2342 | +1.0800 | +3.326% |
| compiled | tpch | 21.sql | 44.2405 | 0.2853 | 44.6010 | 0.6660 | +0.3605 | +0.815% |
| compiled | tpch | 22.sql | 9.6405 | 0.7070 | 9.1850 | 0.5255 | -0.4555 | -4.725% |

## Artifacts and remaining boundaries

Raw samples, configurations and hashes are under target/querybrew/r20a2-flat-modules/. summary.json contains all per-query samples, medians, IQRs and client timing summaries; runs.json identifies commands and result CSVs; binaries.json and data-before.json/data-after.json identify executables and data. Gate evidence is under target/r20a2-flat-modules/. Logs and generated artifacts are ignored build outputs.

R20A3 is the next independent task after acceptance and merge: executable PhysicalOperator, Scan/Filter/Project execution consolidation, pipeline construction and common executor ownership. Other physical families, common compiled consumption and public extension assembly remain in their planned tasks. Remote PR CI is user-waived and unverified; local validation does not establish remote CI success. This report does not authorize merging.
