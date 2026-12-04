# Shared execution ownership and operator state

## Change and reproduction

R20A4 consolidates physical planning, physical operators, execution state and pipeline machinery into brew-execution-common. The former physical-plan, physical-planner and pipeline packages are removed. Filter/Project state retains the original operator Arc, Scan state retains its borrowing cursor, and generic preparation no longer accepts ScanProvider. Existing aggregate, join, scan decoding and compiled algorithms are unchanged.

The measured runtime candidate is 3290599e6e5fd233dcb0b1e7029f8a0cd33a62df against merge base 73ff16c3c65f24d50dda7c58fd46f19374d3274a. Baseline release code is identical to 05e80e3129135556d64a766dbff02f0b1f172c13; changes through the merge base were documentation only. Baseline binary SHA-256 is 7d9ff3ebac4c46cbbaf59ea3899ad176e429aedb752643bb1467646ce7fc698a. Candidate binary SHA-256 is 36b906aed9ddea87ad4b43d82241705441a7379f7e353f22a164378cc439a16c.

Artifacts are under target/r20a4-operator-state/ and target/querybrew/r20a4-operator-state/. binaries.json records binary identities; candidate-source.json records all 2,046 tested source files. Isolated archives exclude the two pre-existing user documentation edits and ignored development drafts. Querybrew revision is 067d5d0d118c55ad1df0fd26a8cac583e390f1e5; the correctness harness revision is 96bc2b8b67a48af56d351b4dff6e56ee09175ded.

The main comparison uses the existing querybrew runner and cargo xtask bench entry, with complete ClickBench 43 and TPC-H SF10 22 query suites, 40 workers, three warmups and ten repetitions. Builds and measurements run sequentially on the same host and unchanged native data. run-performance.py, runs.json, runner.json, resolved config.json files and data-before/data-after.json record exact commands, environment and data identities. Explicit configuration uses the xtask default suite selector to preserve SF10. Compiled requests specify engine=compiled and qc_tier=direct; existing vectorized fallbacks remain enabled.

## Full regression

The complete cargo xtask ci --full gate passed: 7,806 tests passed, zero failed and three pre-existing measurement tests ignored. Layers, Clippy, documentation, actual Rust 1.88 MSRV and all seven compatibility corpus groups passed. The harness linked the archived candidate brew library and used its built shell. The required Linux x86-64 environment was:

```sh
CARGO_INCREMENTAL=0 \
CARGO_PROFILE_DEV_DEBUG=line-tables-only \
RUSTFLAGS="-D warnings -C target-cpu=x86-64-v3 -C llvm-args=--x86-branches-within-32B-boundaries" \
RUSTDOCFLAGS="-D warnings" \
cargo xtask ci --full
```

g1-summary.json records stage durations, ignored case names, harness identity and exact inputs; g1-process-evidence.json and g1-artifact-provenance.json retain linkage and artifact checks. Earlier disk-exhausted and superseded three-crate attempts remain under attempts/ and are not evidence for this final architecture.

## Main performance result

All 260 timing records succeeded, giving 130 baseline/candidate comparisons. These totals sum server-time query medians; they are not elapsed suite time. summary.json retains every query's median, IQR and ten samples.

| Request mode | Suite | Baseline, ms | Candidate, ms | Change |
| --- | --- | ---: | ---: | ---: |
| Default | ClickBench | 2828.1875 | 2843.3775 | +0.54% |
| Default | TPC-H SF10 | 779.5870 | 802.2620 | +2.91% |
| Compiled | ClickBench | 26157.3430 | 26059.8780 | -0.37% |
| Compiled | TPC-H SF10 | 1862.4530 | 1868.9900 | +0.35% |

Default q15 accounts for almost all of the TPC-H increase: 27.7495 ms, IQR 1.64225, versus 49.3965 ms, IQR 2.0325, a 21.647 ms increase (+78.01%). Compiled-request q15 is 29.185 versus 26.591 ms. Both execute q15 through the existing vectorized fallback, with no generated functions. The initial increase remains part of the result; successful runner exit does not establish performance acceptance.

## q15 investigation and limits

The original query sequence matters. A separate original-prefix C/B/C control produced q15 medians 48.882 / 27.1975 / 41.2895 ms. The last candidate sample was bimodal. Executing isolated warm q15 did not reproduce this gap. Existing shell metrics showed identical pipeline widths, output counts and accounted peak memory; differences concentrated in aggregate completion. Prefix phase measurements also retained this variability. Diagnostic timings do not replace the main querybrew results.

Existing querybrew perf.py doctor, record and report were used for isolated and prefix-warmed profiles. Separate sampling through the existing PerfSession/analyze components also preserved the original benchmark runner's query sequence and cadence, enabling capture only around q15. Commands, raw data, symbols, stacks and reports remain in q15-investigation/. These are profiling runs, not acceptance timings. Isolated normalized counters were nearly equal: about 1.333 billion cycles per execution in both binaries and 761.19 versus 761.98 million instructions. Profiles are dominated by aggregate folding and packed-vector reads, rather than state dispatch. Prefix captures showed additional kernel samples at aggregate allocation in a slow baseline run too. They do not establish a particular allocator or scheduler defect.

A final unprofiled control retained the original runner, prefix 1..15, data, worker count, warmups and repetitions, in B/C/C/B/B/C order:

| Run | Binary | q15 median, ms | IQR, ms |
| --- | --- | ---: | ---: |
| 1 | Baseline | 28.4310 | 1.1500 |
| 2 | Candidate | 28.8990 | 1.0260 |
| 3 | Candidate | 28.2095 | 0.4590 |
| 4 | Baseline | 47.2695 | 1.57175 |
| 5 | Baseline | 27.5920 | 1.5995 |
| 6 | Candidate | 29.9345 | 3.1125 |

The unchanged baseline reproduces the roughly 20 ms slow state without a profiler. The median of these three process medians is 28.431 versus 28.899 ms (+1.65%). This bounds the interpretation of the initial result: the slow state is not exclusive to the refactor, and the controls do not show a consistent candidate-only gap. It does not prove that q15 variability is solved. The cause remains unproven; no speculative aggregate, allocator, thread-count or workload changes were made to obtain passing numbers. Original measurements and all controls are retained in q15-investigation/evidence-summary.json and its referenced raw CSVs. Performance acceptance remains an explicit review item.

## Resulting boundary

The implementation changes ownership and preparation state while preserving batch algorithms, code-generation granularity, pool ownership and driver policy. It adds no per-row dispatch, per-batch state allocation or second runtime. The new unsupported-combined-capability test checks rejection before opening native resources; existing repeated/concurrent execution, original Arc retention and resume tests remain.

Remaining work includes unmigrated physical families, common compiled-plan consumption, provider snapshot ownership and ready/Blocked scheduling. The inherited optimizer predicate-analysis dependency still reaches catalog/native transitively. Remote PR CI has no corresponding environment and was waived by the user; local full regression is the validation reported here.

## Test directory follow-up before merging

Candidate 9a305aced477c42ec2d2a38594c6fa724d29bfea moves all 168 execution-common tests and their inspection helpers into ten files directly under tests/. cfg(test) module paths preserve private access, and autotests=false prevents treating these files as independent integration crates. Test names and assertions are retained. The source checks now see two deliberate scalar-reference comparison loops in the moved file; their existing purpose is documented with the required row-loop annotations. No source-check exclusion is added.

The final candidate again passed the complete gate: 7,806 passed, zero failed, three existing ignored, actual Rust 1.88 MSRV and corpus 7/7. Its release SHA-256 is 6fe7de3267f57e5ff2795d659d4ab59d1e08e830f6fe56d04ff786a49df1455f. The archived source has 2,054 tracked files and no uncommitted inputs. Exact commands, artifact/linkage checks and the earlier row-loop failures are retained under target/r20a4-operator-state/final-tests/.

The final default-path comparison reran both complete suites sequentially against the same merge base, data and settings. All 130 records succeeded. Per-query medians, IQRs, samples and identities are under target/querybrew/r20a4-operator-state/final-tests/.

| Suite | Baseline, ms | Final candidate, ms | Change |
| --- | ---: | ---: | ---: |
| ClickBench | 2834.9195 | 2845.8885 | +0.39% |
| TPC-H SF10 | 773.4940 | 781.0730 | +0.98% |

q15 measured 27.234 versus 29.880 ms in this pair. The earlier approximately 20 ms process-sensitive slow state remains documented above. Compiled-mode numbers above belong to runtime 3290599 and were not repeated for this test-layout-only follow-up. The user authorized merging after the disclosed performance findings on 2026-12-04; that authorization is not a claim that q15 variability has been fixed.
