# 187. Branch placement after the engine split

## The problem

R02 moves database-instance and connection ownership from brew into brew-engine. The query algorithms stay in named transitional adapters, and existing callers keep the public API. Moving execution code across crate boundaries nevertheless changed the release executable's instruction placement. The first ordinary comparisons showed repeatable slowdowns in ClickBench queries 29 and 37.

A complete comparison before mitigation, on runtime revision e6d1a7d3b18a24559804f6aa843da656852eab85, measured query 29 at 2.864/3.116 ms and query 37 at 13.735/15.0925 ms for baseline/candidate. These are medians from three warmups and ten measurements, using forty workers. They are retained in final-e6d1a7; they are not the final candidate's results.

## Analysis and evidence

Existing Querybrew perf.py doctor, record and report runs located the query 37 difference in Aggregate::finalize. In the original production executable, the function starts at 0x117bcc0 and the examined conditional branch ends at 0x117dd70. In the unmitigated split executable, the corresponding function starts at 0x117bd50 and that branch ends at 0x117de00, a 32-byte boundary. The normalized 21-instruction window around it retains the same operations. Source and instruction-window audits do not establish equivalence of the complete generated function.

The guest identifies an Intel Xeon Platinum 8168 under KVM. That identifies neither the physical host's microcode nor whether a particular hardware erratum is active. The evidence supports sensitivity to instruction layout; it does not prove the physical cause. Disassembly and the normalized window are under target/r02/root-37-hot-loop-normalization.json, target/r02/root-jcc-boundary-evidence.json and target/querybrew/r02-20261128/instruction-layout-e6.json. Raw profiles, counters and reports remain under the same R02 artifact directory.

Two-sided compiler-option experiments first assessed the layout hypothesis. Those experiments rebuilt the baseline too, so they cannot serve as production acceptance. Final measurements instead use the original, unmodified production baseline and the actual candidate built with its new defaults.

## The change

The x86-64 workspace default now passes LLVM's --x86-branches-within-32B-boundaries option while retaining target-cpu=x86-64-v3. Explicit CI and nightly flags retain the same option when they override Cargo defaults. ARM flags, optimization levels, algorithms, assertions and warning checks are unchanged.

The option keeps the selected branches within the specified boundary by changing padding and instruction layout. This addresses the observed placement sensitivity without changing aggregate algorithms or adding a query dispatch layer. It has a code-size cost, recorded below. The adopted implementation is runtime revision fc38893ace8468f7df0f14565fab1109d042dd10. Later documentation changes leave its runtime inputs unchanged.

## Results

Measurements on polars02 use Querybrew revision 2ce5411f888275bfe727b6a6aeff8dd23b06d780 and Rust 1.98.0 with LLVM 22.1.8. The merge base is a793b852e484bb51a9f9b159a218191615df547c. Eleven dataset hashes match. Baseline and candidate runs are sequential, using the original configurations, all six configured systems, three warmups, ten measured repetitions and forty workers. All queries complete successfully on both sides.

The values below are sums of individual BrewDB query medians, not elapsed times of an entire benchmark invocation.

| suite | baseline, ms | candidate, ms | change | raw slower server/client medians |
| --- | ---: | ---: | ---: | ---: |
| ClickBench, 43 queries | 2911.0855 | 2805.5135 | -3.6266% | 8/10 |
| TPC-H SF10, 22 queries | 755.7045 | 738.9060 | -2.2229% | 4/4 |

In this final comparison, ClickBench query 29 is 2.8665/2.6895 ms and query 37 is 14.223/13.949 ms. Each comparison has its own fresh measurement of the same production baseline; do not subtract results from different comparison pairs as if the baseline timings were identical.

All 65 queries' server and client medians, inclusive interquartile ranges and raw ten-sample arrays are in final-fc38893/performance-summary.json and per-query-comparison.csv. Raw slower queries are retained, including ClickBench 7 at 7.8145/10.702 ms, 36 at 14.0515/15.879 ms, and TPC-H 13 at 57.8785/58.981 ms. Aggregate improvements do not explain those individual observations.

Four additional complete-suite rounds place the candidate in the middle twice, first and last, with two executions of the exact same production baseline as controls. All 24 processes succeed. No query is above both controls in every round. That observation alone is not an acceptance rule.

### Query 33 and the limits of the diagnosis

The formal query 33 server median is 0.484/0.5835 ms, with IQR 0.00925/0.020 ms. The absolute difference is 0.0995 ms. Candidate-first and candidate-last complete-suite controls also show a difference. Later diagnosis retains those observations rather than explaining them away with a suite total.

A separately predeclared 48-process ordinary query-33-only cohort uses 32 baseline and 16 candidate processes. Every process succeeds; no sample or slow process is removed. Medians of process medians are 0.45375/0.4465 ms; their means are 0.498671875/0.503 ms. Maximum process medians are 0.8035/1.0065 ms. Both exact binaries have faster and slower states. This cohort omits the original 0..32 prefix, so it is a different condition from the complete-suite comparison.

The isolated repeated-query perf capture reports per-execution instructions +2.27%, cycles -2.14% and task-clock -0.93%. Its roughly 90% client gaps differ from ordinary continuous timing. A second capture retains the original 0..33 prefix before repeated recording; its ordinary prefix medians are 0.5325285/0.763353 ms, while subsequent gapped counter rounds report instructions +2.31%, cycles -1.72% and task-clock -10.43%. Counters from separate rounds cannot be combined as one causal measurement. Sample sufficiency establishes quantity, not representativeness.

Existing CLI metrics under an original/candidate/original prefix sequence give equal query 33 operator and resource descriptors, while multiple phase timings change even between the identical baseline executions. Separate enabled-window and main-thread counter captures retain the same ambiguity. Pinning the main thread to one guest vCPU does not stabilize the guest cycles/reference-cycle ratios. These results do not identify physical CPU frequency or prove a candidate-specific tail effect. Unsupported memory events and unresolved samples remain in the reports.

On 29 November 2026 the user accepted the overall performance after reviewing the relative and absolute differences. This is the engineering acceptance of this candidate; it does not establish the unexplained modes' cause or a numerical exemption for future changes. All residual measurements remain available for later investigations.

### Resource cost and coverage

The original production executable is 36,591,216 bytes and the candidate is 37,416,032 bytes, an increase of 824,816 bytes or 2.25%. In the isolated query 33 profile, peak process-resident snapshots are 17,137,664/18,157,568 bytes. Those snapshots describe that diagnostic process, not formal per-query RSS or accounted query memory.

The formal configuration measures the default vectorized path. It does not separately measure compiled-mode performance or establish per-query fallback, CPU, RSS, I/O or decode costs. The instrumented query 33 descriptors and separate profile counters are narrower observations. They are not substitutes for those missing formal measurements.

The runtime candidate's complete strict local gate passes 7,701 tests, including all seven external corpus checks and actual Rust 1.88 MSRV checking, with zero failures and three existing manual measurements ignored. Failed and stopped earlier runs remain recorded. The user explicitly waived remote CI on 29 November 2026 because no corresponding environment exists; remote checks are not reported as passed.

## Reproduction and artifacts

Run the existing entrypoints with unchanged Querybrew configurations:

    cargo xtask bench clickbench
    cargo xtask bench tpch

They resolve conf/clickbench-local.json and conf/tpch-sf10.json. The strict local regression command retains the explicit x86 flags:

    CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=line-tables-only RUSTFLAGS="-D warnings -C target-cpu=x86-64-v3 -C llvm-args=--x86-branches-within-32B-boundaries" RUSTDOCFLAGS="-D warnings" cargo xtask ci --full

The original comparison artifacts are under target/querybrew/r02-20261128/final-fc38893/. formal-runs.json identifies baseline and candidate run directories and their resolved configurations. source-audit.json, baseline-audit.json, data-identities.json, g1-provenance.json and candidate-binary.json record source, library, shell, runner, data and executable identities.

The baseline SHA256 is 81d01f85a35b7061c6a9332e2fdacd49c4c3e2a493fc51a047bd0031ce5cc225. The candidate SHA256 is 877779f21033ab0e49c2ad5641cd2cba60e275283711dd3ec8bb637b48a89bb1. The candidate was built by the actual default benchmark entrypoint; the changed-option diagnostic baseline is excluded from production acceptance.

production-controls/ retains all complete-suite order controls. query33-profile/, query33-context-profile/, query33-continuous-controls/, query33-continuous-cohort/, query33-phase-metrics/, query33-window-counters/, query33-main-thread-counters/, query33-measured-main-counters/ and query33-pinned-main-counters/ retain the separate conditions and their limitations. Artifact manifests contain exact commands, durations, sample counts, state, binary hashes and reports. Generated results, profiles, datasets and binaries are not committed.

The documentation candidate's final pre-merge validation is recorded separately under target/querybrew/r02-20261129/. Its receipt identifies the final commit and verifies runtime inputs against fc38893, so it can be distinguished from this dated investigation.
