# 189. Function registry performance evidence

## The problem

R04 introduces versioned function contracts, instance registration and selected implementation leases across binding and execution. The required comparison completed every default ClickBench query and every TPC-H SF10 query successfully on both builds. The initial default TPC-H result nevertheless has 20 of 22 candidate medians slower. Query success and a suite sum do not establish performance acceptance. The user accepted R03 performance; that acceptance is not an R04 waiver.

Measurements use baseline main merge base `583de2c06065a73f65fb010d4e9ebc11d7afaabb` and candidate runtime `068f21d20a0f3c913ad8135c776b2ed92133c40e`, sequential release binaries on polars02, 40 threads, the same native databases, three warmups and ten timed repetitions per query. Every median and IQR below is the runner's server timer in milliseconds. IQR uses inclusive linear quartiles over the ten original samples; client elapsed measurements are retained separately. The baseline release was built from an R03 export whose non-Markdown inputs are audited against the merge base.

The benchmark runner was querybrew `2ce5411f888275bfe727b6a6aeff8dd23b06d780`. The required runs entered through `cargo xtask bench clickbench` and `cargo xtask bench tpch`; remaining runs used derived configurations through `cargo xtask bench --config <derived-config> default` with BrewDB-only copies of `conf/clickbench-local.json` and `conf/tpch-sf10.json`. System selection and binary/output paths changed; SF10, all 43/22 query definitions, data, warmup/repetition/thread counts and BrewDB settings did not. The completed six-product baseline ClickBench BrewDB measurements were retained. The interrupted six-product TPC-H attempt is separate evidence, not a successful comparison. Supplemental compiled runs request `engine=compiled,qc_tier=direct`; configuration alone does not prove each query avoided admission fallback.

Baseline binary SHA-256 is `06de1a9aafc24b5309a0c90c343f86c7ed0cfd083bfed9f649566685d1ac1caf`; candidate is `d20c011c7015015b3a26a4b131bfefdccb93f6dac82466c254f934de2264310d`. Binary/source manifests and matching identities for all eleven data files are under `target/querybrew/r04-function-registry/`. No runtime source or build flag changed after this candidate's full G1 validation.

These initial slow rows remain part of the record regardless of the controls:

| workload | baseline median | candidate median | baseline / candidate IQR | delta ms | delta |
|---|---:|---:|---:|---:|---:|
| vectorized clickbench Q7 | 7.9 | 9.475 | 2.6875 / 2.82425 | +1.575 | +19.94% |
| vectorized clickbench Q40 | 17.498 | 19.6735 | 2.7635 / 0.919 | +2.1755 | +12.43% |
| vectorized tpch Q3 | 40.377 | 45.2265 | 0.66575 / 0.796 | +4.8495 | +12.01% |
| vectorized tpch Q5 | 66.102 | 70.204 | 2.1155 / 0.8065 | +4.102 | +6.21% |
| vectorized tpch Q9 | 100.8555 | 105.824 | 1.3385 / 1.02875 | +4.9685 | +4.93% |
| vectorized tpch Q10 | 60.204 | 63.8755 | 0.48925 / 1.22625 | +3.6715 | +6.10% |
| vectorized tpch Q21 | 42.423 | 43.9185 | 0.136 / 0.22625 | +1.4955 | +3.53% |
| compiled clickbench Q16 | 586.706 | 600.509 | 8.421 / 14.891 | +13.803 | +2.35% |
| compiled clickbench Q20 | 503.006 | 513.702 | 5.469 / 2.8435 | +10.696 | +2.13% |
| compiled clickbench Q21 | 708.4485 | 718.794 | 4.44 / 2.32125 | +10.3455 | +1.46% |
| compiled clickbench Q22 | 1327.8545 | 1340.916 | 12.747 / 3.64625 | +13.0615 | +0.98% |

## Directed reproduction

Directed controls retained the original query prefixes, resident-process warm state and warm3/reps10 conditions. Each C/B/C side starts a fresh resident process on the same native database, executes every original prefix query with the original settings, then ends normally. OS/data caches are neither flushed nor reconfigured. This controls ordering while preserving the preceding workload; it does not recreate identical physical cache contents. Runs were sequential, without concurrent cleanup or compilation.

The first default TPC-H control retained Q1 through Q10. The remaining controls retained TPC-H Q1 through Q21, default ClickBench Q0 through Q40, and compiled/direct ClickBench Q0 through Q22. ClickBench filenames are zero based, so retaining the real prefix includes Q0. Each of these latter C/B/C controls ran once. No completed full suite or expensive compiled Q28 was rerun for these checks.

| query | C1 / B / C2 median | C1 / B / C2 IQR | C1-B / C2-B ms | C1-B / C2-B |
|---|---:|---:|---:|---:|
| TPC-H Q3 | 43.5275 / 44.479 / 43.245 | 1.13525 / 0.93 / 0.56075 | -0.9515 / -1.2340 | -2.14% / -2.77% |
| TPC-H Q5 | 66.7235 / 67.771 / 67.5255 | 0.92075 / 1.03275 / 1.57375 | -1.0475 / -0.2455 | -1.55% / -0.36% |
| TPC-H Q9 | 103.5875 / 104.4425 / 104.393 | 2.81225 / 2.89825 / 3.861 | -0.8550 / -0.0495 | -0.82% / -0.05% |
| TPC-H Q10 | 61.18 / 61.007 / 61.6175 | 0.85275 / 0.884 / 1.72075 | +0.1730 / +0.6105 | +0.28% / +1.00% |
| TPC-H Q21 | 43.066 / 42.505 / 43.3775 | 0.575 / 0.363 / 0.25 | +0.5610 / +0.8725 | +1.32% / +2.05% |
| CB Q7 | 7.787 / 7.9075 / 9.455 | 0.46625 / 0.72875 / 2.771 | -0.1205 / +1.5475 | -1.52% / +19.57% |
| CB Q40 | 19.3345 / 18.8545 / 17.422 | 3.78875 / 2.201 / 2.37 | +0.4800 / -1.4325 | +2.55% / -7.60% |
| compiled CB Q16 | 594.419 / 586.3565 / 578.178 | 3.77975 / 8.04625 / 4.539 | +8.0625 / -8.1785 | +1.38% / -1.39% |
| compiled CB Q20 | 509.527 / 504.6835 / 508.447 | 5.78725 / 3.51425 / 4.49325 | +4.8435 / +3.7635 | +0.96% / +0.75% |
| compiled CB Q21 | 710.651 / 704.4905 / 707.4095 | 8.45025 / 6.482 / 5.4165 | +6.1605 / +2.9190 | +0.87% / +0.41% |
| compiled CB Q22 | 1340.373 / 1316.9185 / 1331.965 | 10.40075 / 6.74825 / 4.564 | +23.4545 / +15.0465 | +1.78% / +1.14% |

Q3, Q5 and Q9 are faster in both candidate sides of the first control, so their initial large losses did not reproduce under this protocol. Q10 retains its first C/B/C positives of +0.173 and +0.6105 ms. A separate bounded B/C/B with the same Q1-Q10 prefix measured B1 61.9175 (IQR 1.97125), C 61.49 (0.8605), B2 61.746 (0.705), giving candidate deltas -0.4275 and -0.256 ms. This does not erase either the original Q10 loss or the positive C/B/C residual.

Default CB7 and CB40, and compiled CB16, each have one faster and one slower candidate side. Their original losses are not consistently repeated by this control. TPC-H Q21 and compiled CB20/Q21/Q22 retain positive deltas on both candidate sides. The first two compiled residuals are smaller than their original losses; CB22 remains 15.0465 to 23.4545 ms slower. These observations are not attributed to noise from an IQR comparison. Other full-suite median shifts remain recorded, without a claim that each has been individually resolved.

## Diagnosis and decision

The ordinary-user `perf.py doctor` initially aborted on an optional debugfs glob in `profiling/numa.py::topology`, outside its per-file OSError handler. The necessary querybrew fix is separately reviewable in [querybrew PR 8](https://code.fineres.com/users/wenlong/repos/querybrew/pull-requests/8), revision `067d5d0d118c55ad1df0fd26a8cac583e390f1e5`. It materializes that optional glob inside a controlled OSError handler, preserves the real error in NUMA metadata `errors`, and continues collecting actual available metadata and events. The new regression test fails on the original runner; nine NUMA and fourteen profiling tests pass, with seven existing opt-in real-perf integration tests skipped. Original runner `2ce5411` and target merge `66a04f9` have identical trees. The entire difference to diagnostic `067d5d0` is this handler and its regression test; exact patch and audit are retained. No benchmark definitions or measured configurations were rewritten, and no other session changes were included.

After that fix, ordinary-user doctor produces capability JSON with uid 1001, the actual debugfs PermissionError, and no available tested events at `perf_event_paranoid=4`. Its actual record attempt fails at CPU sampler probing; its failed-capture report is retained. Bounded read-only diagnostics reused available `sudo -n` privileges; the kernel/security settings were not changed. No system permission, sysctl or global kernel setting was changed. Root doctor and per-record trials expose cycles, instructions and other recorded events; LLC-load events and stalled-cycle events remain unavailable. No unavailable value is invented.

The completed diagnostic set contains matched baseline/candidate pairs for default TPC-H Q21 and compiled/direct CB20/Q21/Q22, using the immutable binaries and native data above. Both Q21 captures completed on the original runner and are reused as one matched pair; the six compiled captures use the audited repaired runner. The interrupted original compiled Q22 capture is excluded. The profiler warms the selected SELECT three times, then repeats that SELECT in separate two-second CPU and counter windows, with a five-second CPU sampling budget, 199 Hz and a minimum of 1,000 samples. Its counter cycle/instruction windows contain 26 executions per side for Q21, four for CB20, three for CB21 and two for CB22. The profiler does not replay the benchmark prefix or use ten timed repetitions, and its engine runs as root. These conditions differ from the ordinary-user benchmark and do not prove equivalence to it. Scheduler and optional Intel memory capture were disabled for this bounded CPU diagnosis; native NUMA metadata and any actual tracing gaps remain in each manifest.

All eight captures completed, met the sample target and reported zero lost records. Existing `perf.py report` generated `profiles/authorized-report.html`. Values below are normalized per query execution from actual perf counters; billions of cycles/instructions are shown to keep the table readable.

| query | B / C cycles, billions | cycles delta | B / C instructions, billions | instructions delta | B / C unresolved samples |
|---|---:|---:|---:|---:|---:|
| TPC-H Q21 | 4.0362 / 4.0601 | +0.592% | 2.9114 / 2.9505 | +1.342% | 19.19% / 19.75% |
| compiled CB Q20 | 61.1989 / 62.8062 | +2.626% | 34.7711 / 34.7749 | +0.011% | 52.51% / 53.02% |
| compiled CB Q21 | 84.9766 / 84.9640 | -0.015% | 54.4487 / 54.4799 | +0.057% | 50.35% / 49.62% |
| compiled CB Q22 | 163.5740 / 163.3617 | -0.130% | 80.8963 / 80.8919 | -0.006% | 53.45% / 53.79% |

Q21's resolved samples concentrate in vector run unpacking, packed-set filtering, sibling/domain operations and allocation. The compiled queries' resolved samples concentrate in StringColumn::push_bytes, NativeText::span_within/bytes_at, vector copying/resolution and the existing text search. The paired profiles identify the main observed work but do not establish a registry-specific cause for the positive prefix-control deltas. About 19-20% of Q21 samples and 50-54% of compiled samples are unresolved, including unknown engine/library/kernel addresses, which limits attribution. Similar compiled CB21/22 counters under repeated-query conditions do not cancel the slower C/B/C wall medians under the retained prefix. No causal bottleneck or verified engine remedy is asserted.


No production algorithm or flags were changed in response to an unproved hypothesis. The implementation's native abs path evaluates signed native buffers, validity, dictionary/selection inputs and constants without per-row dynamic calls on supported representations. A supplemental native BIGINT sum over 59,986,052 rows measured 27.1025 ms (IQR 0.4775) before and 9.3975 ms (0.13425) after, a 65.33% reduction. The SQL has two output expressions, but EXPLAIN shows both become one BIGINT abs aggregate. That original query does not provide independent INTEGER performance coverage, and it does not offset the unrelated query losses.

A separate two-run supplement closes the INTEGER path gap using `SELECT sum(abs(CAST(l_orderkey AS INTEGER))) FROM lineitem;`. An untimed range check on the same native data returned min 1, max 60,000,000 and 59,986,052 rows, so all inputs and their absolute values fit INTEGER. Both actual EXPLAIN plans retain `sum(abs(CAST(#0.0::BIGINT)::INTEGER)::INTEGER)::HUGEINT`; the wider sum output does not change the abs overload. With the unchanged binaries, data, warm3/reps10/40threads and vectorized settings, baseline measured 31.299 ms (IQR 0.42175) and candidate 28.2475 ms (0.20575), a 3.0515 ms or 9.75% reduction. This measurement includes the same BIGINT-to-INTEGER conversion on both sides. It used the audited runner `067d5d0`, ran after the heavy G1 and single-case diagnostic ended, and adds only these baseline/candidate runs, without a full suite or another numeric cohort. Raw samples, range check and plans are under `abs-integer/`.

## Results and limits

For completeness, the sums of server query medians are 2818.614 to 2802.1775 ms for default ClickBench, 741.27 to 765.183 ms for default TPC-H, 25630.224 to 25786.8925 ms for compiled/direct ClickBench, and 1854.18 to 1865.937 ms for compiled/direct TPC-H. These sums describe the run; they are not elapsed suite time or evidence of per-query equivalence. Both sides completed 43/43 and 22/22 default queries, and the same counts in the compiled supplements.

R04 performance is not declared free of regressions. The original losses, positive controlled residuals, diagnostic limits and queries without individual follow-up remain review inputs. No user performance waiver is inferred. Remote PR CI was explicitly waived and is not run or verified. Full G1 for the unchanged runtime passed 7,722 tests, actual Rust 1.88.0 MSRV and all seven compatibility corpus tests; three existing measurement tests remain ignored. A later full run against documentation commit `a0f1e4154ca160620567d3b0039c70a9c40d4bb0` stopped at `brew-server::a_long_query_keeps_no_query_of_another_session_waiting`: expected TDCZ, actual TEZ, SQLSTATE 57014, with the user-request cancellation message and elapsed 23.801289 ms. Its exact single-case diagnostic passed; that does not clear the full-run failure or prove its cause. Earlier R03 baseline/candidate collision diagnostics under `target/r03/collision-diagnostic-results.json` are relevant existing evidence, but matching symptoms alone do not establish the cause of this event. Both the original successful gate and this failed run are retained; final gate status is recorded separately, without claiming a defect was fixed.

Artifacts are local, under `target/`, and are not committed:

- `target/r04-function-registry/g1-summary.json`, `g1-provenance.json`, `isolated-source.json` and `baseline-audit.json` record commands, environment, source identity, test counts and corpus linkage.
- `target/querybrew/r04-function-registry/performance-summary.json` and `per-query-comparison.csv` retain every default/compiled per-query sample, median and inclusive IQR, including all regressions and failures. Their CSV paths resolve the unchanged original raw results.
- `configuration-selection.json`, `comparison-configs/`, per-stage `config.json`/manifests, `runner-provenance.json` and `data-identities-before.json`/`data-identities-after.json` record resolved settings and inputs.
- `targeted-tpch/`, `targeted-tpch-q10-bcb/`, `controls-tpch-q21/`, `controls-clickbench-q7-q40/` and `controls-compiled-clickbench-q16-q20-q21-q22/` retain plans, actual query order, per-side commands/statuses and raw samples. `targeted-controls/controls.exit` is zero.
- `abs-baseline/`, `abs-candidate/` and `abs-integer/` contain the supplemental SQL, raw results and actual optimized EXPLAIN plans; `abs-integer/range.json` verifies the INTEGER range.
- `profiles/` retains original and repaired doctor results, the ordinary-user failure, sudo captures/reports, exact querybrew patch and runner audit. `profiles/authorized-plan.json` defines the diagnostic pairs; the interrupted original compiled CB22 capture is excluded.

## Acceptance on 30 November 2026

The user reviewed the aggregate comparison and explicitly accepted the measured R04 variation, then authorized merging BrewDB PR 6: “可接受的浮动，推进合入吧”. This acceptance applies to runtime `068f21d20a0f3c913ad8135c776b2ed92133c40e`, release SHA256 `d20c011c7015015b3a26a4b131bfefdccb93f6dac82466c254f934de2264310d`, and the measurements and residual losses recorded above. It does not establish a numerical threshold for future changes or assert that the unexplained differences were fixed.

This acceptance record changes Markdown only. Runtime, compiler settings, datasets and both measured binary identities remain unchanged, so the accepted results are reused without another performance run. The complete G1 on `641c627fd6c83ed96067d45ac2061f5f767794e0` and the subsequent prose validation remain the local evidence. The earlier cancellation failure stays recorded without a claim of repair. Remote CI remains explicitly waived and unverified.
