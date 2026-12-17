# 190. Shared function computation

The latest namespace revision is recorded in the final follow-up section. Earlier controls and profiles apply only to the earlier runtime explicitly named there.

## The problem

Casting, comparison, Boolean logic, selection, membership and sort-byte computation shared a crate with named scalar functions and aggregate state. Moving the actual shared algorithms into functions-common changes crate and code-generation boundaries on hot query paths, so unchanged SQL results alone do not establish unchanged performance.

## The change

The existing loops and tests move into brew-functions-common. Vectorized expressions, prepared filters, ordering, binder conversion, CSV and engine access/export use common directly. Held comparison literals and dictionary memos belong to common; Recipe and LIKE/regular-expression preparation stay with their scalar implementations. Shared JSON/VARIANT conversion and map key validation move without moving the named JSON/VARIANT/map dispatchers. Sort-byte encoding is shared with top-k, whose aggregate state and column readers remain in their family.

No row loop adds a registry lookup, trait object, column flatten or new instance state. The private JSON extension trait uses static dispatch over the existing document representation. The unchanged-token audit covers nine migrated modules and 170 existing tests; the JSON/VARIANT audit retains all 129 function bodies. Default release builds do not enable test-counters; that feature preserves the existing thread-local counters for dependent unit tests.

The implemented ownership and dependency boundary is specified in [shared function computation](../functions/23-common-computation.md).

## Measurement

Baseline: `440bf8d0862d5ac90627415ac330bd51e1d29666` (the merged R04). Candidate runtime: `d991a64207dcd1e67f14019d3e9b735c9c15b501`. Both exact Git archives exclude the unrelated working-tree documents. Builds and runs are sequential on the same 40-core machine. Cargo target cache is shared, and each binary is copied before the next side overwrites the shared release path. The baseline rebuild reproduces the previously audited R04 binary exactly; all non-Markdown inputs match that runtime. Candidate build logs show the migrated crate and its consumers rebuilt from the candidate export.

Baseline release SHA-256: `d20c011c7015015b3a26a4b131bfefdccb93f6dac82466c254f934de2264310d`. Candidate release SHA-256: `878557454cda6f9c34b74b386bbb767fe197df2af436b8d6a92ccba42d9e4541`. Immutable copies: `target/querybrew/r05-functions-common/bin/`.

The existing querybrew runner runs all 43 ClickBench and 22 TPC-H SF10 queries, warmup 3, repetitions 10, 40 threads. The derived configurations only select BrewDB and substitute its binary path; every other workload field matches conf/clickbench-local.json and conf/tpch-sf10.json. This selection is an execution choice for the two-build comparison, not an extra user waiver. The compiled supplement requests engine=compiled and qc_tier=direct; existing admission fallback is allowed, so its label does not establish that every query compiled.

The command for each side is `cargo xtask bench --config <derived-suite-config> default`, followed by the existing runner directly for the compiled configurations. Each command, resolved config, native database SHA and before/after identity, binary identity, per-query samples and IQR, and process resource file is retained under target/querybrew/r05-functions-common. The two measured native files total 22,253,141,754 bytes and remain unchanged.

The runner revision is 067d5d0d118c55ad1df0fd26a8cac583e390f1e5. Its existing optional-NUMA-read fix is separately reviewable in [Querybrew PR #8](https://code.fineres.com/users/wenlong/repos/querybrew/pull-requests/8); no new harness or runner patch is part of this change.

## Results

These are sums of per-query server-timer medians in milliseconds, rather than the wall time of the benchmark process. All 260 main measurement rows succeed, with no errors, timeouts or skipped queries. All raw positive differences remain in per-query-comparison.csv. IQR uses inclusive linear quartiles of all 10 timed samples.

| Requested mode | Suite | Baseline ms | Candidate ms | Difference |
| --- | --- | ---: | ---: | ---: |
| vectorized | clickbench | 2798.8270 | 2807.7255 | +0.318% |
| vectorized | tpch | 758.8300 | 756.2990 | -0.334% |
| compiled | clickbench | 25692.5630 | 25790.7425 | +0.382% |
| compiled | tpch | 1826.8460 | 1846.8565 | +1.095% |
| Total | All four | 31077.0660 | 31201.6235 | +0.401% |

Total absolute difference: +124.5575 ms. The total does not cancel individual slower queries. Client elapsed samples are reported separately in performance-summary.json; the benchmark console totals use that client metric, which differs from the server timer in this table.

### Original-prefix controls

After the main measurement, C/B/C runs retain the original query order, warmups and repetitions. Default ClickBench uses the prefix through q36 and TPC-H through q18; compiled ClickBench uses the prefix through q27 and TPC-H through q18. These are targeted prefix controls, not repeated full suites. Each entry below is the two candidate median differences against the intervening baseline.

| Mode | Suite/query | First candidate delta ms | Second candidate delta ms | First / second delta % |
| --- | --- | ---: | ---: | ---: |
| default | clickbench q11 | -0.1840 | +0.4220 | -0.43% / +0.99% |
| default | clickbench q12 | -0.6565 | +1.2055 | -2.53% / +4.65% |
| default | clickbench q14 | -0.2155 | +0.8720 | -0.35% / +1.41% |
| default | clickbench q28 | -1.8970 | +0.3950 | -0.25% / +0.05% |
| default | clickbench q36 | +0.0280 | +4.0050 | +0.21% / +30.41% |
| default | tpch q5 | +4.0165 | +0.4020 | +6.02% / +0.60% |
| default | tpch q10 | +1.7675 | -1.0495 | +2.85% / -1.69% |
| default | tpch q17 | +0.6325 | +0.1595 | +2.96% / +0.75% |
| default | tpch q18 | +1.2060 | +0.3685 | +2.92% / +0.89% |
| compiled/direct | clickbench q9 | -7.6305 | -5.0765 | -3.66% / -2.43% |
| compiled/direct | clickbench q20 | +10.5460 | +23.7510 | +2.10% / +4.73% |
| compiled/direct | clickbench q21 | +15.3945 | +12.3325 | +2.20% / +1.76% |
| compiled/direct | clickbench q27 | +10.8080 | -0.1225 | +2.15% / -0.02% |
| compiled/direct | tpch q5 | -44.0105 | -47.3910 | -7.51% / -8.09% |
| compiled/direct | tpch q7 | +4.3265 | +1.4055 | +1.67% / +0.54% |
| compiled/direct | tpch q9 | +0.2175 | +0.0160 | +0.21% / +0.02% |
| compiled/direct | tpch q15 | +4.7965 | -2.7500 | +17.18% / -9.85% |
| compiled/direct | tpch q18 | -0.2205 | -0.3385 | -0.53% / -0.81% |

Default q12 originally rises from 25.2670 to 27.9445 ms (+10.60%), with IQR 1.2423/4.5288 ms. Its prefix controls change sign, so that original difference is not stable across these runs. Default q36 has one near-even candidate and one burst of slower samples; both are retained. Default TPC-H q5/q17/q18 and compiled q7 retain positive controls. Compiled q27 changes sign, while q20 and q21 remain slower in both candidate controls. Compiled q28 originally increases by 91.9320 ms (+0.531%), with IQR 29.2323/89.2383 ms; it is outside the compiled prefix control and has not been remeasured in those controls.

### Paired profiles

perf.py doctor confirms that the ordinary UID has no usable PMU events. Existing sudo perf access enables the paired captures without changing sysctls, kernel settings or permissions. Six captures cover compiled ClickBench q20/q27 and default TPC-H q17, followed by perf.py report. Each capture meets the 1,000-sample requirement and records no lost samples.

| Query | Cycles per execution delta | Instructions per execution delta | Observed peak RSS baseline / candidate bytes |
| --- | ---: | ---: | ---: |
| clickbench q20 | +3.732% | -0.0029% | 4697604096 / 4698775552 |
| clickbench q27 | +1.972% | +0.0006% | 5187760128 / 5193060352 |
| tpchSf10Parquet q17 | +1.004% | -0.0162% | 1358647296 / 1361080320 |

The resolved compiled hotspots remain string copying, StringColumn::push_bytes, NativeText::span_within and substring search. They do not identify a new registry or boxing hotspot. q20 cycles rise despite almost identical instructions; its cache misses and front-end counters also rise. This is consistent with a microarchitectural difference but does not establish a cause or a verified remedy. Compiled captures leave about 52 to 57% of samples unresolved; default q17 leaves about 11 to 12%. The profiler repeats one warm query in separate windows under UID 0 and includes engine work during client gaps, unlike the ordinary-UID original-prefix timings. The RSS values are observations from those profile windows, not per-query allocation or budget measurements. Process time-v resources for the main cargo commands include builds and cannot prove per-query CPU/RSS equivalence.

The positive residuals remain unaccepted. This record does not label performance as non-regressing, assign a general allowed percentage, or claim that the code fixes a performance problem. The measured total and individual differences are supplied for review before merge.

## Correctness and artifacts

The exact runtime candidate passes the full strict cargo xtask ci --full gate: 7,722 passed, 0 failed, 3 existing ignored measurements. It reaches Rust 1.88.0 and all 7 external corpus tests. Actual corpus compiler commands, linked candidate library and dep-info hashes, shell hash, opt-level=2 with debug assertions for engine dependencies, and pgparser debug=1 are captured. The harness original dirty Cargo.lock is restored byte for byte. An earlier gate stopped at two Clippy layout/documentation errors; the fixes and failed logs remain available, with no disabled checks or excluded cases.

Full-gate artifacts: target/r05-functions-common/g1-summary.json, g1-provenance.json, candidate-source.json, baseline-cache-provenance.json and g1-attempt-1/. Performance artifacts: target/querybrew/r05-functions-common/performance-summary.json, per-query-comparison.csv, default-controls/summary.json, compiled-controls/summary.json, profiles/profile-summary.json and profiles/report.html. The untouched user document hashes are in target/r05-functions-common/initial-state.json.

Remote PR CI is explicitly waived by the user because the corresponding environment is unavailable. It is unexecuted/unverified, rather than passed.

## Function namespace follow-up

This section supersedes the earlier candidate for the current PR. Runtime revision: `09f341468f119c44926531be334a6f39b255e963`. Function contracts now live in brew-expr/src/function/ (descriptor, scalar, aggregate, window and registry). The crate root declares that namespace and reexports the existing root API. No bound-expression tree or placeholder implementation is introduced; the existing Plan arena remains in place. The other function crate roots also contain only modules/reexports: unary helpers live in unary.rs, and scalar implementation/assembly in abs.rs and registration.rs.

SQL sort-key modifier parsing and binder-supplied hidden argument lists now stay in brew-kernels/src/sortkey.rs until their function-family migration. Common owns Order, typed encode/payload and shared sort bytes. The existing wrapper and encoder function bodies are retained; shared algorithms are not forced to implement ScalarFunction. The local body audit verifies 29 expression/registry function bodies, 3 shared unary bodies, 6 scalar/registration bodies and 14 sorting bodies.

Full strict CI in an isolated target passes 7,722 tests, with 0 failures and 3 existing ignored measurements, including Rust 1.88 and 7 external corpus tests. A previous test invocation against the old shared target read stale common metadata during doc-tests; it is retained as a failed invocation, and the complete isolated run resolves that mismatch. The superseded flat-module snapshot was cancelled on user steering, not passed. Unreferenced flat source files left by rename detection were removed from the export; final static checks were repeated, every Git blob was reverified and the actual expr dependency file contains function/ paths rather than the old flat modules.

The baseline reuses the audited main release binary but all timings are fresh. The candidate is built and measured through cargo xtask bench in its isolated target. Both use the unchanged source workload, warmup 3, repetitions 10 and 40 threads. Compiled/direct request modes retain their existing admission fallback. All 260 main rows succeed without errors or timeouts.

Baseline SHA-256: `d20c011c7015015b3a26a4b131bfefdccb93f6dac82466c254f934de2264310d`. Candidate SHA-256: `01a19fecf80979d2a13299ad1a1e857860735ddfd1e79f67c29f85bbb4c14c18`.

| Requested mode | Suite | Baseline server median sum ms | Candidate ms | Difference |
| --- | --- | ---: | ---: | ---: |
| default | clickbench | 2888.7965 | 2808.6615 | -2.774% |
| default | tpch | 775.3085 | 786.2000 | +1.405% |
| compiled | clickbench | 26252.8335 | 25690.1775 | -2.143% |
| compiled | tpch | 1874.8885 | 1850.8585 | -1.282% |
| Total | All four | 31791.8270 | 31135.8975 | -2.063% |

The absolute total difference is -655.9295 ms. These are sums of query medians, not whole-run elapsed time and not a causal speedup claim. Every individual positive difference and its IQR remain in the raw comparisons.

A separate default-mode C/B/C control preserves the original ClickBench prefix through q36 and TPC-H prefix through q18. The selected query deltas against the middle baseline are:

| Suite/query | First candidate delta ms | Second candidate delta ms | First / second delta % |
| --- | ---: | ---: | ---: |
| clickbench q8 | -0.7520 | +0.4405 | -0.692% / +0.406% |
| clickbench q9 | -1.4945 | +1.4345 | -1.103% / +1.059% |
| clickbench q21 | -5.5710 | +1.8455 | -3.545% / +1.174% |
| clickbench q32 | -3.0845 | -7.6125 | -0.795% / -1.961% |
| clickbench q36 | +0.9420 | -0.1145 | +7.177% / -0.872% |
| tpch q5 | -0.0495 | -1.1555 | -0.071% / -1.648% |
| tpch q7 | +0.0910 | -2.2750 | +0.215% / -5.366% |
| tpch q15 | +0.0845 | +0.6070 | +0.298% / +2.142% |

The main default q15 increase of 18.3030 ms (+63.656%, IQR 1.8495/1.4618 ms) is not reproduced at that magnitude: its prefix candidate deltas are +0.0845/+0.6070 ms. Default q36 originally rises by 3.3340 ms (+25.841%, IQR 0.8707/3.2075 ms), and its controls change sign (+0.9420/-0.1145 ms). Those facts do not erase either original measurement or the remaining positive controls.

The current compiled main q20/q21 differences are +6.3775/+5.5390 ms (+1.250%/+0.774%). They have no new compiled-prefix control or paired profile in this follow-up. The earlier six profiles and compiled controls in this note belong to runtime d991a64 and its earlier binary, not this namespace revision. They are historical context, not validation of the new binary. No production performance fix or allowed regression threshold is claimed. Performance acceptance and merge remain pending.

Current artifacts: target/r05-module-layout/{candidate-source.json,g1-summary.json,g1-provenance.json,function-module-provenance.json,body-equivalence.json,final-source-checks.json}; target/querybrew/r05-module-layout/{performance-summary.json,per-query-comparison.csv,default-controls/summary.json}. All commands, native identities, binary copies, samples, resource files, failed/cancelled attempts and earlier evidence are retained. No new runner, test platform or dataset is introduced. Remote CI remains user-waived and unverified.

### User acceptance of the namespace candidate

On 2026-11-30, after receiving the latest PR performance summary, the user explicitly instructed: “OK，推进合并吧”. This accepts the disclosed measurements for candidate 1ae3e4e13c8af24a4a68587c7b4eecd1c4f11f57 (runtime 09f341468f119c44926531be334a6f39b255e963, release SHA-256 01a19fecf80979d2a13299ad1a1e857860735ddfd1e79f67c29f85bbb4c14c18) and authorizes merging this PR. It supersedes the pending-acceptance status above for this candidate only.

All original positive differences, including compiled q20/q21, and profiling limits remain part of the record. Acceptance establishes no general regression allowance, confirms no noise diagnosis and claims no performance fix. This follow-up only adds Markdown; it reuses the verified runtime, full gate and performance results, with the affected prose checked separately. Remote CI remains user-waived and unexecuted/unverified.
