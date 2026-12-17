# Logical operator contracts and typed plan pools

## The change

The former 26-variant logical Node enum is replaced by concrete types implementing LogicalOperator. Shared input and expression traversal, replacement, validation, output bindings and EXPLAIN consume that contract. Binder construction, semantic optimizer rules and backend handlers inspect concrete types. Typed contiguous pools retain u32 identities and source spans; replacement reuses freed slots. A plan clone copies pools, and temporary owned snapshots move their values back into pools. There is no permanent Box or Arc allocation for each stored node.

An external test relation passes through the full optimizer and both ordinary and PostgreSQL-format EXPLAIN. Unknown relations retain opaque input layouts and filter boundaries; unproved cardinality, uniqueness and row identity do not become optimization evidence. Execution still requires a physical-planning/backend implementation. The maintained interface is documented in [the logical contract](../operators/33-logical-operator-contract.md).

## Reproduction and identities

The measured runtime candidate is `bdb2951c1b994d4733557d2bd4e7fa02dad201a9`. An immutable Git archive contains 2044 tracked files; user document edits and ignored development drafts are excluded. The final documentation-only commit is identified separately in PR delivery metadata.

| Side | Revision | Release SHA-256 |
| --- | --- | --- |
| baseline | `f3b052528293c47f1b28eec3c9f3b7791331caed` | `0393be6326b37e7aea6e759dbccbcb26dfc9f345aa0bbf15390fdf652166c164` |
| candidate | `bdb2951c1b994d4733557d2bd4e7fa02dad201a9` | `3d5be24d534305637bbee98e1f37c1fe5ef754c010f54bb30cc2aedd9d65f9ba` |

The baseline binary reuses verified R20A1 runtime `4d03b3f6e3708916ba565e669666068295a59144`. Only three maintained Markdown documents differ between that runtime and the merge base. The baseline and candidate are both measured again sequentially on the same Intel Xeon Platinum 8168 host (40 visible CPUs), with the same two native database files totaling 20.72 GiB, 40 workers, 3 warmups and 10 repetitions. Before/after SHA-256 checks verify unchanged data. Querybrew revision is `067d5d0d118c55ad1df0fd26a8cac583e390f1e5` with a clean checkout. ClickBench contains all 43 queries and TPC-H uses SF10 with all 22 queries. No workload, warmup or repetition is removed.

Default selects the existing vectorized path. The second comparison requests engine=compiled and qc_tier=direct; it measures that existing request path, including any existing admission/fallback behavior, rather than proving every query is JIT compiled. The candidate default runs go through the existing cargo xtask bench bridge, which records resolved configuration and binary identities. Other runs use the same querybrew benchmark.py runner directly. The commands, in execution order, are:

```sh
uv run --no-project --python /home/wenlong/dev/querybrew/.venv/bin/python benchmark.py -j /home/wenlong/dev/brewdb/target/querybrew/r20a2-logical-operator/default-baseline-clickbench/config.json default
uv run --no-project --python /home/wenlong/dev/querybrew/.venv/bin/python benchmark.py -j /home/wenlong/dev/brewdb/target/querybrew/r20a2-logical-operator/default-baseline-tpch/config.json default
cargo xtask bench --config /home/wenlong/dev/brewdb/target/querybrew/r20a2-logical-operator/default-candidate-clickbench/config.json default
cargo xtask bench --config /home/wenlong/dev/brewdb/target/querybrew/r20a2-logical-operator/default-candidate-tpch/config.json default
uv run --no-project --python /home/wenlong/dev/querybrew/.venv/bin/python benchmark.py -j /home/wenlong/dev/brewdb/target/querybrew/r20a2-logical-operator/compiled-baseline-clickbench/config.json default
uv run --no-project --python /home/wenlong/dev/querybrew/.venv/bin/python benchmark.py -j /home/wenlong/dev/brewdb/target/querybrew/r20a2-logical-operator/compiled-baseline-tpch/config.json default
uv run --no-project --python /home/wenlong/dev/querybrew/.venv/bin/python benchmark.py -j /home/wenlong/dev/brewdb/target/querybrew/r20a2-logical-operator/compiled-candidate-clickbench/config.json default
uv run --no-project --python /home/wenlong/dev/querybrew/.venv/bin/python benchmark.py -j /home/wenlong/dev/brewdb/target/querybrew/r20a2-logical-operator/compiled-candidate-tpch/config.json default
```

Candidate release build: cargo build --release --package brew-cli, with the repository CPU and branch-alignment configuration and no replacing RUSTFLAGS. Exact commands, working directories, machine.json, configuration changes, runner identity, binary hashes and resolved manifests are under target/querybrew/r20a2-logical-operator/.

## Correctness validation

The complete cargo xtask ci --full passes: 7,800 passed, 0 failed, 3 existing ignored cases. Stages include layer checks, strict Clippy, workspace tests, strict rustdoc, actual Rust 1.88 and external compatibility corpus 7/7. The corpus artifact inventory verifies this candidate's brew library, logical/physical crates and actual BREW_COMPAT_BREW shell. Engine dependencies use opt-level=2 with debug assertions; the generated parser uses debug=1. The harness revision is `96bc2b8b67a48af56d351b4dff6e56ee09175ded`. Its original Cargo.lock and the separately recorded user documents are preserved.

```sh
CARGO_INCREMENTAL=0 \
CARGO_PROFILE_DEV_DEBUG=line-tables-only \
RUSTFLAGS="-D warnings -C target-cpu=x86-64-v3 -C llvm-args=--x86-branches-within-32B-boundaries" \
RUSTDOCFLAGS="-D warnings" \
cargo xtask ci --full
```

The immutable source/build directory is target/r20a-physical-framework/candidate-source/, with BREW_TESTING_REPO=/home/wenlong/dev/brewdb-testing. Source manifests, logs, process evidence, artifact profiles and summary are under target/r20a2-logical-operator/. Earlier incomplete candidates remain under its attempts/ directory and do not validate this revision. No ignored case or exclusion was added. Completed test executables are hashed and removed after successful execution to recover disk space; their identities remain recorded, while the actual corpus executable and libraries are retained.

## Paired performance

Times are server milliseconds, including parsing, planning, execution and result formatting as timed by the existing shell adapter. Suite totals sum per-query medians; they are not whole-benchmark elapsed time. All 260 side/query records succeed. IQR uses the inclusive quartiles of the 10 samples. A positive change means slower.

| Request path | Suite | Baseline total ms | Candidate total ms | Change |
| --- | --- | ---: | ---: | ---: |
| default | clickbench | 2823.8370 | 2834.7275 | +0.386% |
| default | tpch | 777.7160 | 782.3450 | +0.595% |
| compiled | clickbench | 25994.5515 | 26166.1095 | +0.660% |
| compiled | tpch | 1885.4540 | 1877.9480 | -0.398% |

The following table retains the three largest positive absolute differences for each request path and suite. The full table also retains smaller queries with larger relative differences. These are measurements from one sequential pair; their IQRs do not establish the cause of a difference or prove the absence of a regression. No new tolerance threshold is imposed. Performance acceptance remains pending user review.

| Request path | Suite | Query | Baseline median / IQR | Candidate median / IQR | Delta ms | Change |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| default | clickbench | 32.sql | 377.2515 / 16.2320 | 381.5960 / 17.6200 | +4.3445 | +1.152% |
| default | clickbench | 18.sql | 318.5810 / 1.8467 | 321.0945 / 2.7102 | +2.5135 | +0.789% |
| default | clickbench | 39.sql | 30.6930 / 2.8062 | 32.6780 / 0.8507 | +1.9850 | +6.467% |
| default | tpch | 9.sql | 108.0130 / 1.8213 | 109.7325 / 2.3160 | +1.7195 | +1.592% |
| default | tpch | 10.sql | 64.7835 / 0.6268 | 65.8810 / 0.7280 | +1.0975 | +1.694% |
| default | tpch | 16.sql | 68.1510 / 1.9450 | 69.2425 / 0.5407 | +1.0915 | +1.602% |
| compiled | clickbench | 28.sql | 17434.6535 / 110.3480 | 17539.6855 / 116.9012 | +105.0320 | +0.602% |
| compiled | clickbench | 21.sql | 724.8520 / 6.0030 | 746.1175 / 7.7740 | +21.2655 | +2.934% |
| compiled | clickbench | 20.sql | 514.0275 / 4.3578 | 529.8305 / 3.7735 | +15.8030 | +3.074% |
| compiled | tpch | 7.sql | 284.7155 / 4.8313 | 287.7230 / 4.0755 | +3.0075 | +1.056% |
| compiled | tpch | 3.sql | 260.5595 / 4.3567 | 263.1115 / 3.0253 | +2.5520 | +0.979% |
| compiled | tpch | 13.sql | 61.0820 / 0.8875 | 61.6555 / 1.3330 | +0.5735 | +0.939% |

### Compiled q20 and q21 follow-up

The full-suite q20/q21 differences (+3.074%/+2.934%) exceed their individual IQRs, so both queries were rechecked with the original ClickBench prefix 0 through 21. Three sequential ordinary-user runs use candidate/baseline/candidate order, the same binaries and native data, 40 workers and the original 3 warmups/10 repetitions. All 66 query records succeed. No runtime change is made.

| Query | Baseline median / IQR | Candidate first median / IQR | Candidate last median / IQR | Candidate changes |
| --- | ---: | ---: | ---: | ---: |
| 20.sql | 510.2210 / 3.8335 | 519.8175 / 2.3040 | 512.8115 / 3.8383 | +1.881% / +0.508% |
| 21.sql | 710.7090 / 3.8132 | 721.5970 / 3.2627 | 719.1710 / 3.4625 | +1.532% / +1.191% |

The q21 prefix residual remains positive and is not declared resolved. querybrew perf.py doctor finds perf_event_paranoid=4 and no ordinary-user events. Existing sudo permission is used only for the separate profiling processes, with no machine configuration change. Privileged doctor, record and report complete successfully for both binaries. Each capture repeats isolated warm q21 in separate 2-second rounds (3 warmups, 99 Hz, up to 4 seconds for CPU sampling); this differs from the original prefix timing conditions. Every metric below is normalized by completed executions in its own round.

| Metric per execution | Baseline | Candidate | Change |
| --- | ---: | ---: | ---: |
| instructions | 54470915886.0000 | 54493014091.3333 | +0.041% |
| cycles | 88672084145.3333 | 88491435350.3333 | -0.204% |
| task-clock | 26677.7467 | 25745.1867 | -3.496% |

CPU samples total 8,341/8,391, with no lost records. The leading resolved hotspots remain StringColumn::push_bytes and NativeText::span_within in both captures. However, 49.97%/50.09% of samples have unresolved symbols, mostly in libc. These captures do not identify a causal hotspot for the prefix residual. The comparable isolated instruction/cycle counts cannot establish the absence of a full-suite regression.

After profiling, a separate ordinary-user baseline/candidate pair measures isolated q20 and q21 with the original 3 warmups/10 repetitions/40 workers. All four records succeed. This check also omits the original prefix and is retained alongside, rather than substituted for, the full-suite and prefix results.

| Query | Baseline median / IQR | Candidate median / IQR | Delta ms | Change |
| --- | ---: | ---: | ---: | ---: |
| 20.sql | 507.1735 / 1.3650 | 514.4085 / 2.1790 | +7.2350 | +1.427% |
| 21.sql | 706.6995 / 5.3478 | 712.7920 / 2.7172 | +6.0925 | +0.862% |

The positive timing differences remain disclosed; their cause is unproved and performance acceptance stays pending user review. No separate allocation counter or planning-only CPU profile is claimed. Slot-reuse and clone-isolation tests establish structural behavior; end-to-end timings include planning but do not isolate its cost. Original configurations, all raw samples, exact perf/benchmark commands, root and ordinary-user capability probes, counter rounds, CPU stacks and HTML comparison are under target/querybrew/r20a2-logical-operator/residual-check/. evidence-summary.json indexes the observations; profile-report.html is the offline report.

Historical R20A1 measurements in [report 200](200-physical-generation-modules.md) belong to their own candidate and are not substituted for this pair.

### Complete per-query medians and IQRs

| Request path | Suite | Query | Baseline median | Baseline IQR | Candidate median | Candidate IQR | Delta ms | Change |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| default | clickbench | 0.sql | 0.0190 | 0.0018 | 0.0210 | 0.0033 | +0.0020 | +10.526% |
| default | clickbench | 1.sql | 0.1065 | 0.0080 | 0.1050 | 0.0030 | -0.0015 | -1.408% |
| default | clickbench | 2.sql | 0.0875 | 0.0160 | 0.0890 | 0.0078 | +0.0015 | +1.714% |
| default | clickbench | 3.sql | 0.0680 | 0.0087 | 0.0705 | 0.0060 | +0.0025 | +3.676% |
| default | clickbench | 4.sql | 0.1145 | 0.0135 | 0.1290 | 0.0085 | +0.0145 | +12.664% |
| default | clickbench | 5.sql | 0.2420 | 0.0172 | 0.2650 | 0.0100 | +0.0230 | +9.504% |
| default | clickbench | 6.sql | 0.2625 | 0.0187 | 0.2850 | 0.0145 | +0.0225 | +8.571% |
| default | clickbench | 7.sql | 10.5050 | 2.8148 | 10.6115 | 0.2445 | +0.1065 | +1.014% |
| default | clickbench | 8.sql | 107.4515 | 1.1292 | 109.2380 | 0.9513 | +1.7865 | +1.663% |
| default | clickbench | 9.sql | 134.9380 | 1.0718 | 134.5990 | 1.0393 | -0.3390 | -0.251% |
| default | clickbench | 10.sql | 40.4515 | 1.3167 | 39.7170 | 0.4068 | -0.7345 | -1.816% |
| default | clickbench | 11.sql | 42.8880 | 1.9010 | 43.8655 | 2.0078 | +0.9775 | +2.279% |
| default | clickbench | 12.sql | 25.8270 | 2.3752 | 26.2820 | 0.7865 | +0.4550 | +1.762% |
| default | clickbench | 13.sql | 69.1680 | 1.8100 | 69.7115 | 1.0005 | +0.5435 | +0.786% |
| default | clickbench | 14.sql | 64.5525 | 1.1785 | 63.9020 | 1.3217 | -0.6505 | -1.008% |
| default | clickbench | 15.sql | 0.5715 | 0.0538 | 0.6025 | 0.0252 | +0.0310 | +5.424% |
| default | clickbench | 16.sql | 136.4525 | 1.1252 | 136.6525 | 1.4595 | +0.2000 | +0.147% |
| default | clickbench | 17.sql | 8.1235 | 0.5643 | 7.9285 | 0.1258 | -0.1950 | -2.400% |
| default | clickbench | 18.sql | 318.5810 | 1.8467 | 321.0945 | 2.7102 | +2.5135 | +0.789% |
| default | clickbench | 19.sql | 1.7100 | 0.1440 | 1.8215 | 0.0897 | +0.1115 | +6.520% |
| default | clickbench | 20.sql | 150.6790 | 11.8012 | 149.8475 | 7.1267 | -0.8315 | -0.552% |
| default | clickbench | 21.sql | 153.1770 | 4.5955 | 151.9000 | 2.7208 | -1.2770 | -0.834% |
| default | clickbench | 22.sql | 56.7255 | 0.9263 | 56.8225 | 0.7970 | +0.0970 | +0.171% |
| default | clickbench | 23.sql | 31.6640 | 2.7160 | 32.1870 | 2.7443 | +0.5230 | +1.652% |
| default | clickbench | 24.sql | 10.7710 | 0.2118 | 11.2890 | 0.6302 | +0.5180 | +4.809% |
| default | clickbench | 25.sql | 44.3255 | 2.4075 | 44.5565 | 1.5325 | +0.2310 | +0.521% |
| default | clickbench | 26.sql | 11.6290 | 0.2423 | 11.7200 | 0.2462 | +0.0910 | +0.783% |
| default | clickbench | 27.sql | 25.6005 | 0.1710 | 26.3730 | 0.0845 | +0.7725 | +3.018% |
| default | clickbench | 28.sql | 752.6120 | 13.3188 | 751.7795 | 12.4217 | -0.8325 | -0.111% |
| default | clickbench | 29.sql | 3.0355 | 0.0228 | 3.0460 | 0.0440 | +0.0105 | +0.346% |
| default | clickbench | 30.sql | 69.1925 | 0.4855 | 68.6695 | 0.3868 | -0.5230 | -0.756% |
| default | clickbench | 31.sql | 71.9785 | 0.6547 | 72.6455 | 0.5545 | +0.6670 | +0.927% |
| default | clickbench | 32.sql | 377.2515 | 16.2320 | 381.5960 | 17.6200 | +4.3445 | +1.152% |
| default | clickbench | 33.sql | 0.7405 | 0.0358 | 0.6990 | 0.0292 | -0.0415 | -5.604% |
| default | clickbench | 34.sql | 0.5175 | 0.0122 | 0.5505 | 0.0180 | +0.0330 | +6.377% |
| default | clickbench | 35.sql | 0.6105 | 0.0172 | 0.6500 | 0.0188 | +0.0395 | +6.470% |
| default | clickbench | 36.sql | 13.0255 | 1.1855 | 13.1815 | 1.2127 | +0.1560 | +1.198% |
| default | clickbench | 37.sql | 14.2240 | 0.4530 | 14.0675 | 1.0035 | -0.1565 | -1.100% |
| default | clickbench | 38.sql | 4.9610 | 0.3317 | 5.2515 | 0.0905 | +0.2905 | +5.856% |
| default | clickbench | 39.sql | 30.6930 | 2.8062 | 32.6780 | 0.8507 | +1.9850 | +6.467% |
| default | clickbench | 40.sql | 18.1665 | 2.0710 | 17.9690 | 2.4102 | -0.1975 | -1.087% |
| default | clickbench | 41.sql | 13.8235 | 0.6102 | 13.7515 | 0.5047 | -0.0720 | -0.521% |
| default | clickbench | 42.sql | 6.3135 | 0.4355 | 6.5065 | 0.4520 | +0.1930 | +3.057% |
| default | tpch | 1.sql | 23.7565 | 0.3093 | 23.7245 | 0.3020 | -0.0320 | -0.135% |
| default | tpch | 2.sql | 15.7050 | 0.6880 | 15.9655 | 0.6730 | +0.2605 | +1.659% |
| default | tpch | 3.sql | 45.6150 | 1.3167 | 46.3880 | 1.5235 | +0.7730 | +1.695% |
| default | tpch | 4.sql | 9.8250 | 0.2188 | 9.8960 | 0.0608 | +0.0710 | +0.723% |
| default | tpch | 5.sql | 70.5555 | 0.2990 | 70.6550 | 0.3408 | +0.0995 | +0.141% |
| default | tpch | 6.sql | 10.1125 | 0.3180 | 10.1160 | 0.2105 | +0.0035 | +0.035% |
| default | tpch | 7.sql | 42.8245 | 0.8415 | 42.4190 | 2.2055 | -0.4055 | -0.947% |
| default | tpch | 8.sql | 25.1550 | 0.3080 | 25.9000 | 0.5953 | +0.7450 | +2.962% |
| default | tpch | 9.sql | 108.0130 | 1.8213 | 109.7325 | 2.3160 | +1.7195 | +1.592% |
| default | tpch | 10.sql | 64.7835 | 0.6268 | 65.8810 | 0.7280 | +1.0975 | +1.694% |
| default | tpch | 11.sql | 8.2815 | 0.1548 | 8.3165 | 0.1552 | +0.0350 | +0.423% |
| default | tpch | 12.sql | 15.3035 | 0.2500 | 15.5625 | 0.1613 | +0.2590 | +1.692% |
| default | tpch | 13.sql | 59.9680 | 1.1760 | 60.6145 | 1.0673 | +0.6465 | +1.078% |
| default | tpch | 14.sql | 9.3535 | 0.3920 | 8.9810 | 0.1147 | -0.3725 | -3.982% |
| default | tpch | 15.sql | 28.8730 | 1.4660 | 28.5190 | 1.6540 | -0.3540 | -1.226% |
| default | tpch | 16.sql | 68.1510 | 1.9450 | 69.2425 | 0.5407 | +1.0915 | +1.602% |
| default | tpch | 17.sql | 22.2065 | 0.2910 | 22.5625 | 0.5735 | +0.3560 | +1.603% |
| default | tpch | 18.sql | 43.4610 | 1.3968 | 43.4775 | 1.5255 | +0.0165 | +0.038% |
| default | tpch | 19.sql | 18.4155 | 0.5427 | 17.9915 | 0.8057 | -0.4240 | -2.302% |
| default | tpch | 20.sql | 33.1315 | 1.1468 | 32.8795 | 0.8128 | -0.2520 | -0.761% |
| default | tpch | 21.sql | 44.2665 | 0.3375 | 44.4155 | 0.4408 | +0.1490 | +0.337% |
| default | tpch | 22.sql | 9.9590 | 1.0062 | 9.1050 | 0.9140 | -0.8540 | -8.575% |
| compiled | clickbench | 0.sql | 0.0195 | 0.0018 | 0.0200 | 0.0043 | +0.0005 | +2.564% |
| compiled | clickbench | 1.sql | 0.1040 | 0.0055 | 0.1045 | 0.0028 | +0.0005 | +0.481% |
| compiled | clickbench | 2.sql | 0.0895 | 0.0093 | 0.0925 | 0.0078 | +0.0030 | +3.352% |
| compiled | clickbench | 3.sql | 0.0695 | 0.0052 | 0.0710 | 0.0040 | +0.0015 | +2.158% |
| compiled | clickbench | 4.sql | 0.1105 | 0.0070 | 0.1325 | 0.0103 | +0.0220 | +19.910% |
| compiled | clickbench | 5.sql | 0.2345 | 0.0237 | 0.2550 | 0.0110 | +0.0205 | +8.742% |
| compiled | clickbench | 6.sql | 0.3160 | 0.0210 | 0.3370 | 0.0165 | +0.0210 | +6.646% |
| compiled | clickbench | 7.sql | 12.8615 | 0.0858 | 12.8965 | 0.1535 | +0.0350 | +0.272% |
| compiled | clickbench | 8.sql | 206.6790 | 2.8687 | 206.7370 | 2.5900 | +0.0580 | +0.028% |
| compiled | clickbench | 9.sql | 213.2800 | 2.0055 | 211.9925 | 6.3750 | -1.2875 | -0.604% |
| compiled | clickbench | 10.sql | 30.8240 | 0.2872 | 30.2710 | 0.6268 | -0.5530 | -1.794% |
| compiled | clickbench | 11.sql | 32.2150 | 0.4492 | 32.0445 | 0.4482 | -0.1705 | -0.529% |
| compiled | clickbench | 12.sql | 437.6610 | 2.4987 | 432.3790 | 6.7835 | -5.2820 | -1.207% |
| compiled | clickbench | 13.sql | 680.0495 | 6.6862 | 684.3570 | 6.4805 | +4.3075 | +0.633% |
| compiled | clickbench | 14.sql | 444.7905 | 2.1330 | 449.1835 | 6.8052 | +4.3930 | +0.988% |
| compiled | clickbench | 15.sql | 0.5560 | 0.0268 | 0.5895 | 0.0165 | +0.0335 | +6.025% |
| compiled | clickbench | 16.sql | 604.7665 | 6.4910 | 606.9565 | 8.9935 | +2.1900 | +0.362% |
| compiled | clickbench | 17.sql | 7.7815 | 0.3335 | 7.7220 | 0.1890 | -0.0595 | -0.765% |
| compiled | clickbench | 18.sql | 955.3205 | 7.5598 | 963.7610 | 10.7475 | +8.4405 | +0.884% |
| compiled | clickbench | 19.sql | 1.5840 | 0.6432 | 1.3810 | 0.1607 | -0.2030 | -12.816% |
| compiled | clickbench | 20.sql | 514.0275 | 4.3578 | 529.8305 | 3.7735 | +15.8030 | +3.074% |
| compiled | clickbench | 21.sql | 724.8520 | 6.0030 | 746.1175 | 7.7740 | +21.2655 | +2.934% |
| compiled | clickbench | 22.sql | 1356.6570 | 3.8950 | 1368.3660 | 8.4330 | +11.7090 | +0.863% |
| compiled | clickbench | 23.sql | 49.7235 | 1.4840 | 50.6990 | 6.1190 | +0.9755 | +1.962% |
| compiled | clickbench | 24.sql | 18.0985 | 0.7293 | 17.9575 | 1.0718 | -0.1410 | -0.779% |
| compiled | clickbench | 25.sql | 216.0875 | 3.6548 | 221.1055 | 2.5045 | +5.0180 | +2.322% |
| compiled | clickbench | 26.sql | 17.9865 | 0.5860 | 18.0590 | 1.2013 | +0.0725 | +0.403% |
| compiled | clickbench | 27.sql | 521.3745 | 2.1245 | 515.5035 | 3.4135 | -5.8710 | -1.126% |
| compiled | clickbench | 28.sql | 17434.6535 | 110.3480 | 17539.6855 | 116.9012 | +105.0320 | +0.602% |
| compiled | clickbench | 29.sql | 3.0390 | 0.1045 | 3.0715 | 0.0367 | +0.0325 | +1.069% |
| compiled | clickbench | 30.sql | 260.5605 | 3.1763 | 261.5885 | 3.0235 | +1.0280 | +0.395% |
| compiled | clickbench | 31.sql | 273.8405 | 3.7260 | 275.4035 | 2.8502 | +1.5630 | +0.571% |
| compiled | clickbench | 32.sql | 851.4585 | 39.1653 | 850.2555 | 28.0795 | -1.2030 | -0.141% |
| compiled | clickbench | 33.sql | 0.4860 | 0.0152 | 0.5180 | 0.0150 | +0.0320 | +6.584% |
| compiled | clickbench | 34.sql | 0.5105 | 0.0223 | 0.5290 | 0.0050 | +0.0185 | +3.624% |
| compiled | clickbench | 35.sql | 0.6135 | 0.0130 | 0.6385 | 0.0262 | +0.0250 | +4.075% |
| compiled | clickbench | 36.sql | 20.6375 | 3.8710 | 21.5545 | 6.6290 | +0.9170 | +4.443% |
| compiled | clickbench | 37.sql | 14.1025 | 1.6315 | 14.9265 | 1.4962 | +0.8240 | +5.843% |
| compiled | clickbench | 38.sql | 14.0470 | 1.0698 | 14.4380 | 1.2067 | +0.3910 | +2.784% |
| compiled | clickbench | 39.sql | 49.2610 | 4.0887 | 51.2990 | 3.4493 | +2.0380 | +4.137% |
| compiled | clickbench | 40.sql | 7.4715 | 0.6910 | 7.6455 | 0.3585 | +0.1740 | +2.329% |
| compiled | clickbench | 41.sql | 7.8640 | 0.2730 | 8.0385 | 0.1285 | +0.1745 | +2.219% |
| compiled | clickbench | 42.sql | 7.8865 | 0.3995 | 7.5955 | 0.4665 | -0.2910 | -3.690% |
| compiled | tpch | 1.sql | 121.1755 | 1.8778 | 120.6105 | 1.3007 | -0.5650 | -0.466% |
| compiled | tpch | 2.sql | 15.4020 | 0.4932 | 15.8895 | 1.3890 | +0.4875 | +3.165% |
| compiled | tpch | 3.sql | 260.5595 | 4.3567 | 263.1115 | 3.0253 | +2.5520 | +0.979% |
| compiled | tpch | 4.sql | 9.3015 | 0.1650 | 9.3415 | 0.1200 | +0.0400 | +0.430% |
| compiled | tpch | 5.sql | 586.8015 | 9.6890 | 576.5185 | 8.9368 | -10.2830 | -1.752% |
| compiled | tpch | 6.sql | 24.3835 | 0.2595 | 24.2615 | 0.2815 | -0.1220 | -0.500% |
| compiled | tpch | 7.sql | 284.7155 | 4.8313 | 287.7230 | 4.0755 | +3.0075 | +1.056% |
| compiled | tpch | 8.sql | 24.7525 | 0.5220 | 25.1495 | 0.5673 | +0.3970 | +1.604% |
| compiled | tpch | 9.sql | 107.1445 | 1.0383 | 106.0070 | 1.2572 | -1.1375 | -1.062% |
| compiled | tpch | 10.sql | 65.5855 | 1.0585 | 64.3600 | 0.3667 | -1.2255 | -1.869% |
| compiled | tpch | 11.sql | 8.2950 | 0.1765 | 8.2825 | 0.1837 | -0.0125 | -0.151% |
| compiled | tpch | 12.sql | 15.3100 | 0.1893 | 15.2905 | 0.0922 | -0.0195 | -0.127% |
| compiled | tpch | 13.sql | 61.0820 | 0.8875 | 61.6555 | 1.3330 | +0.5735 | +0.939% |
| compiled | tpch | 14.sql | 8.9070 | 0.1870 | 8.8345 | 0.0843 | -0.0725 | -0.814% |
| compiled | tpch | 15.sql | 28.4155 | 1.0828 | 28.4630 | 1.6083 | +0.0475 | +0.167% |
| compiled | tpch | 16.sql | 68.3495 | 1.3350 | 67.9510 | 0.9458 | -0.3985 | -0.583% |
| compiled | tpch | 17.sql | 22.6230 | 0.9782 | 22.0620 | 0.8350 | -0.5610 | -2.480% |
| compiled | tpch | 18.sql | 43.4875 | 0.7667 | 43.4190 | 1.4875 | -0.0685 | -0.158% |
| compiled | tpch | 19.sql | 42.0145 | 1.4353 | 41.2935 | 0.8542 | -0.7210 | -1.716% |
| compiled | tpch | 20.sql | 33.0725 | 1.1512 | 33.5645 | 1.3387 | +0.4920 | +1.488% |
| compiled | tpch | 21.sql | 44.0735 | 0.5650 | 44.0070 | 0.4983 | -0.0665 | -0.151% |
| compiled | tpch | 22.sql | 10.0025 | 0.6440 | 10.1525 | 1.2407 | +0.1500 | +1.500% |

## Artifacts and remaining boundaries

Raw samples, configurations and hashes are under target/querybrew/r20a2-logical-operator/. summary.json contains all per-query samples, medians, IQRs and client timing summaries; runs.json identifies commands and result CSVs; binaries.json and data-before.json/data-after.json identify executables and data. Gate evidence is under target/r20a2-logical-operator/. Logs and generated artifacts are ignored build outputs.

R20A3 is the next independent task after acceptance and merge: executable PhysicalOperator, Scan/Filter/Project execution consolidation, pipeline construction and common executor ownership. Other physical families, common compiled consumption and public extension assembly remain in their planned tasks. Remote PR CI is user-waived and unverified; local validation does not establish remote CI success. This report does not authorize merging.
