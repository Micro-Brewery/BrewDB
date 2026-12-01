# Aggregate function migration performance

Date: 2026-12-01.

R09 moves aggregate definitions, overload rules and native state computation into brew-functions-aggregate. Engine installs the family into the brew-expr registry. Bound group/OVER calls retain implementation leases, while native backends keep the original inline state and encoded/run/scattered loops. Scalar/nested implementation packages are not dependencies of the aggregate family. Shared interval arithmetic, float rendering and overflow diagnostics belong to common.

## Revisions and functional verification

Target: ad12fd70d5b9f2c545748b260fdbc3717e7b2cd9. Measured runtime candidate: 6dcff1807e2ca817bf0906947384a359b38986bb. The accepted R08 runtime a8d2f84c054a6c8ff87291f22578c02945772f92 supplies the baseline release; its audited diff to the target contains maintained Markdown only. The baseline SHA-256 is a39ee4cddf96a5b7232c4ff58dbec5ec5a7b6905ffc72f49622f835e121ec3a5. Candidate SHA-256 is a7bb326ce99621bf35273c3af480f849b293b3d4c4e7c793ca29977b888b4f03.

The complete strict cargo xtask ci --full passed 7,762 tests with zero failures and 3 original ignored cases. Actual Rust 1.88 and external corpus 7/7 passed. The source manifest covers 1,946 tracked files. Compiler/process evidence verifies the candidate library and shell, opt-level=2 and debug assertions for harness dependencies, parser debug=1, and preserved original harness lock/user edits. Reused compilation evidence includes exact artifacts and transitive workspace source hashes; it is distinguished from commands observed during the final gate.

Commands, environment, stage durations and ignored names: target/r09-aggregate-functions/g1-summary.json. Linkage/profile/source evidence: g1-provenance.json. Harness revision: 96bc2b8b67a48af56d351b4dff6e56ee09175ded.

Earlier attempts caught a missed temporal avg overload and three moved rustdoc links. The temporal overload now belongs to aggregate; the existing time/timestamp/interval regression passes. A standalone partial registry keeps builtin aggregates through the owning family's immutable view, with a regression test using the real public FunctionView. The final candidate includes those corrections and its own complete gate. Failed and superseded attempts remain under target/r09-aggregate-functions/attempts/; no check was disabled. Inactive R06 debug cache was removed while preserving immutable binaries and raw results.

## Measurement

The existing Querybrew runner measures native ClickBench 43 queries and TPC-H SF10 22 queries, three warmups, ten measured repetitions, 40 threads. Baseline and candidate run sequentially on the same machine, data and settings. Both default/vectorized and requested compiled/direct modes are measured; the latter label does not assert every query avoided existing admission fallback. The accepted baseline binary is reused after a source/build audit; all timing samples are fresh.

The candidate runs through cargo xtask bench with BrewDB-only configurations derived from conf/clickbench-local.json and conf/tpch-sf10.json. Only system selection and binary/output paths change. The integration invokes the runner's default command for these supplied configs. Exact command arrays, resolved configs, runner revision/status, data hashes and immutable binary identities are retained under target/querybrew/r09-aggregate-functions-final/.

| Mode | Suite | Baseline sum of query medians (ms) | Candidate (ms) | Change |
| --- | --- | ---: | ---: | ---: |
| Vectorized | ClickBench | 2857.1705 | 2809.5190 | -1.67% |
| Vectorized | TPC-H SF10 | 776.9655 | 775.2620 | -0.22% |
| Compiled/direct requested | ClickBench | 26309.2095 | 25833.2450 | -1.81% |
| Compiled/direct requested | TPC-H SF10 | 1871.0740 | 1864.4540 | -0.35% |

Client elapsed sums also decrease: 2872.4960 to 2825.2705 ms (-1.64%), 786.3425 to 784.5035 ms (-0.23%), 26351.9400 to 25863.2910 ms (-1.85%) and 1880.8335 to 1873.7450 ms (-0.38%), in the same row order. Raw slower medians remain: 20/43, 10/22, 20/43 and 9/22. Suite totals do not establish that every query improved.

Per-query medians, inclusive-quartile IQRs, all ten samples, failures and client timers are preserved in performance-summary.json, per-query-comparison.csv and the raw result directories. time-v resource logs include build/runner overhead and are not per-query CPU or RSS measurements.

## Slower queries and confirmation

For follow-up selection, the observed main comparison targets above 3% and 0.5 ms are: vectorized ClickBench q38, compiled ClickBench q20/q24, compiled TPC-H q2. Existing Querybrew original-prefix candidate/baseline/candidate controls keep query order, warmups, repetitions, threads and immutable binaries unchanged. They run only after the complete sequential comparison. These controls investigate the same measured implementation; they do not replace slower original samples.

Vectorized q38's original 4.7970 to 5.3060 ms (+0.5090 ms) does not recur in the two control candidates: baseline 5.1010 ms, candidates 4.7145 and 4.6735 ms. Compiled q24 changes from +3.26% initially to +0.48% and -0.37% in the two control candidates. Compiled TPC-H q2 changes from +5.01% initially to -3.58% and -3.05%.

Compiled q20 retains a small positive residual: the main 509.3415 to 531.2275 ms (+21.8860 ms, +4.30%) becomes control baseline 517.1990 ms (IQR 2.4903), candidates 520.7350 ms (IQR 2.4480) and 521.8330 ms (IQR 3.9005), or +0.68%/+0.90%. The original magnitude does not recur; the positive residual is not described as zero or attributed to a proven cause. No PMU profile was collected and no runtime change was made after measurement.

Controls and their raw samples/configs/statuses are retained under controls/. The complete comparison succeeds for every 43/22-query run in both modes. Suite totals decline in each mode; that conclusion does not erase raw slower queries or the q20 residual.

## Limits

The earlier cross-stage vectorized TPC-H signal remains unresolved; its historical comparison is under target/r08-nested-functions/history-vectorized/. This adjacent R08/R09 comparison does not establish that the entire refactor has no cumulative degradation, or identify the cause of historical same-binary timing states. PMU profiling is reserved for a reproduced slowdown rather than used to infer a cause from unchanged code.

Remote CI is waived by the user because the environment has no corresponding integration. Local validation and remote PR build statuses remain separate claims. Maintained-document-only delivery changes will receive static checks and an actual final release identity check; identical runtime bytes do not require rerunning timings.
