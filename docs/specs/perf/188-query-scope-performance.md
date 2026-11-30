# 188. Query scope and remaining performance differences

The first investigation below records the 29 November 2026 runtime. A separate naming follow-up on 30 November records its own source identity and measurements. The final section records the user's subsequent performance acceptance and merge authorization; earlier acceptance states are historical checkpoints.

## The problem

R03 gives ordinary SQL, Prepared shortcuts, named EXECUTE and both execution backends one explicit query scope. It retains execution identity, the original cancellation deadline, statement and transaction time, diagnostics and output permission through nested work and transaction retries. Memory and workers remain borrowed from their existing owners; serializable reads remain in engine coordination. The synchronous public APIs, borrowed positional shortcut parameters and result reservations keep their existing ownership.

The first complete performance comparison reports slower medians for several queries. Some large differences do not repeat under reversed process ordering. ClickBench query 27 remains slower across the complete comparisons and needs explicit attention. This note records the completed measurements and diagnosis. Performance has not been accepted, and no performance fix is claimed.

## Inputs and reproduction

Measurements run sequentially on polars02 with Querybrew revision 2ce5411f888275bfe727b6a6aeff8dd23b06d780, Rust 1.98.0 and LLVM 22.1.8. The target merge base is main 35804504dd8669fe7f9694ca9af7b6967cf28d14, after R02 PR #4. Runtime and test revision 3aff2c6fb906f6006ff14ebcde8427295d516a9d is frozen in an independent 1,858-file source tree. Subsequent maintained documentation changes do not change those runtime inputs. The delivery receipt records their exact mapping. Four pre-existing user documentation entries are excluded from the candidate and left intact.

The mandatory commands run both baseline suites, then both candidate suites:

    cargo xtask bench clickbench
    cargo xtask bench tpch

They resolve conf/clickbench-local.json and conf/tpch-sf10.json, including every one of the 43 ClickBench and 22 TPC-H SF10 queries, three warmups, ten measured repetitions and forty workers. All six configured systems remain enabled. All 390 system/query rows on each side succeed. Eleven native and Parquet dataset hashes match, and their file identities remain stable after measurement. The recorded compiler invocations retain the same target-cpu=x86-64-v3 and branch-boundary settings on both sides. No compiler or linker setting is changed by R03.

The original production baseline SHA256 is 877779f21033ab0e49c2ad5641cd2cba60e275283711dd3ec8bb637b48a89bb1. The measured candidate SHA256 is 5302a5df5114886305d9c68075f0f5b6f05e4f9ab314b9602797565e6ad36135. Executable sizes are 37,416,032 and 37,424,416 bytes, an increase of 8,384 bytes. Both timings are newly measured; previous accepted timings are not substituted.

## Results and order controls

These values sum individual BrewDB server medians. They are not whole invocation elapsed times and do not define acceptance or offset individual losses.

| requested mode | suite | baseline ms | candidate ms | change | raw slower queries |
| --- | --- | ---: | ---: | ---: | ---: |
| vectorized | clickbench | 2825.8975 | 2867.0585 | +1.4566% | 19/43 |
| vectorized | tpch | 732.8520 | 756.7240 | +3.2574% | 15/22 |
| compiled/direct requested | clickbench | 25513.3895 | 25512.9680 | -0.0017% | 30/43 |
| compiled/direct requested | tpch | 1875.6590 | 1849.3690 | -1.4016% | 6/22 |

The compiled/direct comparison uses the existing Querybrew runner with BrewDB selected, retaining every query and the original sampling settings. It supplements the default vectorized formal comparison. All 65 queries on both sides succeed. Every query's server and client median, inclusive IQR and ten samples remain in performance-summary.json and per-query-comparison.csv, with compiled counterparts under compiled/.

Two additional vectorized complete-suite pairs reverse baseline/candidate process order. Initial ClickBench Q7 deltas are +2.185/-0.2355/+0.0265 ms across formal and both controls; Q28 +39.8875/-10.3755/-7.4555 ms; TPC-H Q15 +20.384/-0.121/+0.054 ms. Their first large increases do not repeat consistently. Positive differences remain across all three comparisons for CB9/13/16/20/27/32/38 and TP17/20. IQR overlap does not establish equivalence.

A complete reversed compiled/direct pair also succeeds. Queries positive in both compiled comparisons are CB8/10/11/12/13/15/17/19/22/30/31 and TP4/10/15. Examples are CB13 +5.3225/+6.5225 ms, CB19 +0.1805/+0.1415 ms, CB22 +7.6525/+5.3575 ms and CB30 +3.377/+2.751 ms. CB19 medians are 1.5185/1.699 ms in the first comparison and 1.3605/1.502 ms in the reverse comparison, so its relative changes exceed ten percent. The improving Q28 must not conceal those observations.

The final predeclared vectorized controls retain the complete original query prefix and execute baseline/candidate/baseline, then candidate/baseline/candidate. All twelve processes succeed. CB20/27/29 and TP7 are above both other-side controls in both brackets. Only CB20/27 also stay positive in the preceding formal and both opposite-order comparisons. Query 27's final cohort has baseline process medians 25.553/25.2365/25.8285 ms and candidate medians 26.1055/26.1305/26.264 ms. Their medians are 25.553/26.1305 ms, +0.5775 ms or about 2.26 percent. This consistent difference is not dismissed as noise or permitted by a fixed percentage.

## Analysis and evidence

The existing perf.py doctor, record and report tools produce eighteen successful captures with sufficient samples: vectorized CB20/27/32/38 and TP20, and compiled/direct CB13/19/22/30, on both binaries. The ordinary doctor invocation fails enumerating restricted debugfs. Existing sudo -n access runs the original tool without changing kernel policy or permissions; the abandoned artifact-only glob fallback is never used for measurements. Diagnostic root-run repeated warm queries use three warmups, two-second counter rounds, at most six seconds of sampling and 199 Hz. These conditions differ from ordinary timing. LLC load and stalled-cycle events are unavailable and retained as such.

The following counter changes are normalized by each round's actual completed execution count. Different counter groups are separate windows and cannot be combined into one causal observation.

| requested mode | query | instructions | cycles | task-clock |
| --- | --- | ---: | ---: | ---: |
| vectorized | clickbench/20.sql | -0.005% | -0.015% | +0.680% |
| vectorized | clickbench/27.sql | -0.029% | +4.643% | +2.480% |
| vectorized | clickbench/32.sql | +0.072% | +0.425% | +0.412% |
| vectorized | clickbench/38.sql | +0.000% | +1.238% | +3.392% |
| vectorized | tpchSf10Parquet/20.sql | +0.058% | +0.053% | -1.059% |
| compiled/direct requested | clickbench/13.sql | -0.018% | -0.642% | -0.138% |
| compiled/direct requested | clickbench/19.sql | +0.841% | +0.802% | -0.859% |
| compiled/direct requested | clickbench/22.sql | -0.002% | +0.079% | +0.173% |
| compiled/direct requested | clickbench/30.sql | -0.111% | -1.198% | -0.514% |

Vectorized Q27's old Lengths::extend_at is a major hotspot. Its normalized full disassembly matches across binaries at 844 bytes, while its start moves from 0xa25d60 to 0xa25d80. The first persistent downstream address shift follows metrics::statements::remember growing from 1,111 to 1,140 bytes when execution identity is copied. Q27's per-execution frontend-fetch bubbles rise 28.63 percent while instructions change -0.029 percent. This supports a placement hypothesis. It does not prove a specific physical CPU mechanism. Other examined functions retain their sizes but have RIP-relative address and metadata differences; complete machine-code equivalence is not established for them.

Compiled Q13 hotspots remain string copying, Distinct::gather and feed merging. Its sampled calls occupy about 96 percent of the enabled window. Q19 remains in existing Scan::read and native range reads, with calls occupying about 15 percent of the window. Its +177 percent page-fault difference compares only 1.38/3.83 faults per execution. Work during the large client gaps limits extrapolation to continuous benchmark timing. These profiles do not explain away the positive full-suite observations.

### Rejected compact identity experiment

An independent candidate uses the existing nonzero execution-id invariant to represent optional diagnostic identity in one word rather than two. Only three source files change; common pipeline identity and numeric JSON semantics remain unchanged. It changes no compiler/linker option, code padding, query algorithm or workload. Its isolated release build and complete baseline/experiment/baseline 65-query bracket all succeed.

Query 27 remains 25.4375/25.931/25.682 ms across those three processes, and the examined hot function remains at 0xa25d80. This does not demonstrate a fix. The experiment is rejected, and all three working-tree files are restored byte-for-byte to the measured candidate. Its source manifest, patch, binary SHA256 32a6034c929c67e1c1ebd9dee4f7fd709a11ce42501dbaa33086619c48ca54a6 and all query samples remain under target/r03/compact/ and target/querybrew/r03-compact-20261129/. It is not included in the PR and its build is not claimed as full G1 validation.

## Resource observations and coverage

Separate existing CLI metrics capture 260 executions. Default mode uses vectorized execution for all 65 queries. Compiled/direct mode uses compiled execution for 32 ClickBench and six TPC-H queries, and vectorized execution for eleven and sixteen respectively, identically on both sides. Function/native/QIR/code-size descriptors match for every query. These descriptors do not prove generated instruction-byte identity.

Each table row below covers an entire fresh CLI pass executing all queries once, including process startup. These are diagnostic process observations, not formal per-query RSS or acceptance timings.

| requested mode | suite | baseline RSS MiB | candidate RSS MiB | baseline CPU s | candidate CPU s |
| --- | --- | ---: | ---: | ---: | ---: |
| vectorized | clickbench | 15829.05 | 15829.00 | 114.25 | 114.64 |
| vectorized | tpch | 6555.91 | 6584.42 | 27.11 | 27.37 |
| compiled | clickbench | 26920.82 | 26897.07 | 493.14 | 495.08 |
| compiled | tpch | 6645.17 | 6642.71 | 31.08 | 30.84 |

Accounted query peaks vary, including vectorized CB13 at 288,998,716/300,483,252 bytes and TP13 at 377,948,180/384,171,440 bytes. Scheduling can change concurrent reservations. Low compiled accounted-memory fields and zero I/O/decode counters expose instrumentation limits; they do not establish low RSS or no I/O. Existing correctness tests cover real 60,000-row streaming, nested registration/unwind, Prepared and named output, EXPLAIN isolation, identity, cancellation, time and both backends' read sets. Compiled results retain materialization. Formal per-query RSS/I/O/decode, dedicated Prepared latency and first-output latency remain unmeasured.

## Validation and remaining decision

The measured runtime passes the complete strict cargo xtask ci --full command with the Linux x86 flags: 7,704 workspace tests plus seven external corpus checks, 7,711 passed, zero failed and three unchanged manual-measurement ignores. Actual Rust 1.88 checking and the corpus's candidate library and shell linkage are verified. Previous failed server rounds and the reproduced baseline multi-server cancellation collision remain separate evidence, assigned to R07; a passing rerun is not a fix for that defect.

All required performance commands and supplemental measurements complete, but performance acceptance remains open. Query 27 is consistently slower, other positive observations remain recorded, and no sound source-level performance fix has been demonstrated. No runtime tuning or query exclusion is adopted to hide those results. R03 is not marked accepted, R04 does not start, and merging is not authorized. Remote CI is explicitly waived by the user because no environment exists; it is not reported as passed.

## Artifacts

All generated artifacts stay outside Git. target/r03/ holds the exact source manifest, delivery mapping and full G1 logs, counts, ignored cases and corpus provenance. target/querybrew/r03-20261129/ holds formal binary and data identities, resolved configurations, commands, PIDs, logs, exits, raw samples and per-query comparisons. order-controls/, compiled/, compiled-reverse/ and bracket-controls/ retain the distinct ordering conditions. profiles/ and profiles-compiled/ retain raw perf.data, manifests, calls, counters, disassembly-related evidence and native HTML reports. execution-metrics/ retains per-query route, codegen, timing and resource fields and whole-pass time(1) observations. The rejected alternative is recorded separately under target/querybrew/r03-compact-20261129/.

## Query identity naming follow-up, 30 November 2026

Runtime revision 99730cee7707b8f2f7e09a2b6ea5ccda5421519e unifies the execution identifier as `query_id` in the engine scope, pipeline execution view, output routing, report and statement ring. The report writes numeric `query.query_id`; this replaces the optional `execution_id` introduced by the unmerged R03 implementation. The benchmark label is `Query::benchmark_id` in Rust and retains the existing string `query.id` key in schema 1 JSON. Identifier generation, value types, resource ownership and execution behavior retain their existing implementation. The report test exercises a numeric identity together with the string benchmark label, while existing nested and both-backend identity tests use the same name. [Measurement contract](../engine/13-measurement.md)

The independent 1,859-file candidate snapshot passes the complete strict G1 in 21.1 minutes: 7,711 passed including all seven corpus checks, zero failed and three unchanged manual-measurement ignores. Actual Rust 1.88 checking passes. The observed corpus library and shell belong to this source; shell SHA256 is 8be116dc17941cdb92700ff46f9d3a1ff6c7c36b8a0a1e76c156fc668022d988. The harness keeps dependency opt-level=2, debug assertions and parser debug=1. Original user documentation and the harness's pre-existing diff remain intact.

All four mandatory formal commands and the supplementary compiled/direct full suites complete successfully, with the original 43/22 queries, 3/10 warmup/measurement counts and forty workers. Every one of the formal 390 system/query rows on each side succeeds. The eleven data identities match and remain stable. Actual candidate compiler options match those of the immutable production baseline. The new candidate SHA256 is 06de1a9aafc24b5309a0c90c343f86c7ed0cfd083bfed9f649566685d1ac1caf; baseline remains 877779f21033ab0e49c2ad5641cd2cba60e275283711dd3ec8bb637b48a89bb1. Candidate size is 37,424,480 bytes, 8,448 bytes larger than baseline.

These are new measurements, separate from the earlier investigation. Sums of individual server medians do not offset any single-query loss.

| requested mode | suite | baseline ms | candidate ms | change | raw slower queries |
| --- | --- | ---: | ---: | ---: | ---: |
| vectorized | clickbench | 2811.6440 | 2810.1715 | -0.0524% | 21/43 |
| vectorized | tpch | 734.2055 | 748.1825 | +1.9037% | 11/22 |
| compiled/direct requested | clickbench | 25561.7300 | 25697.8270 | +0.5324% | 33/43 |
| compiled/direct requested | tpch | 1881.8155 | 1837.1585 | -2.3731% | 12/22 |

Vectorized CB27 is 25.169/26.073 ms (+0.904 ms, +3.59%); CB20 is 147.576/149.017 ms. TPC-H Q15 is 27.079/45.1715 ms (+66.81%) in this formal pair. Compiled CB32 is 819.7115/865.941 ms (+46.2295 ms, +5.64%), CB22 is 1315.971/1349.5105 ms and CB27 is 497.6755/515.539 ms. Every query's server/client median, inclusive IQR and ten samples are retained. The earlier ordering controls and profiles describe the earlier runtime and do not validate these observations. Naming is not a claimed performance fix, and the performance gate remains unaccepted.

Fresh CLI diagnostics complete 260 executions. All 130 candidate documents contain a positive numeric `query_id`, unique within each process, with the superseded `execution_id` absent. Actual routes and all codegen descriptors match baseline: vectorized mode uses that path for every query; compiled/direct mode uses compiled for 32 ClickBench and six TPC-H queries, with vectorized for eleven and sixteen respectively. This does not assert native instruction-byte identity or make every query native. The following CPU/RSS values cover complete cold single-pass CLI processes, not formal per-query timing.

| requested mode | suite | baseline RSS MiB | candidate RSS MiB | baseline CPU s | candidate CPU s |
| --- | --- | ---: | ---: | ---: | ---: |
| vectorized | clickbench | 15812.83 | 15814.65 | 114.31 | 114.81 |
| vectorized | tpch | 6530.79 | 6555.63 | 26.77 | 27.24 |
| compiled | clickbench | 26925.56 | 26909.02 | 492.78 | 489.86 |
| compiled | tpch | 6633.76 | 6639.86 | 30.75 | 31.17 |

Per-query accounted memory and I/O/decode fields retain the instrumentation limits described above. No new per-query RSS, Prepared-latency or first-output-latency measurements are claimed.

This follow-up's artifacts are under target/r03-query-id-20261130/ and target/querybrew/r03-query-id-20261130/. They include source manifests, full G1 logs and actual corpus linkage, compiler/binary/data identities, commands/configurations, PIDs/logs/exits, all formal and compiled raw samples, per-query comparisons, and actual query-id/route/resource captures. The later documentation-only delivery commit maps back to this measured runtime and does not repeat its benchmarks. Remote CI remains explicitly waived, not passed. No merge or R04 work is authorized by these results.

## User acceptance, 30 November 2026

The user accepted the overall measured performance variation and explicitly requested merging R03 on 30 November 2026. This is engineering acceptance of runtime revision 99730cee7707b8f2f7e09a2b6ea5ccda5421519e and its documented delivery, including the individual increases, diagnostic limits and unresolved causes recorded above. Acceptance is specific to this candidate; future tasks retain their existing regression requirements without a numerical allowance derived from this decision.

The release identity remains 06de1a9aafc24b5309a0c90c343f86c7ed0cfd083bfed9f649566685d1ac1caf. The acceptance update changes this Markdown record only. Full G1, actual Rust 1.88 and external corpus provenance, complete formal and compiled measurements, and actual route/resource captures remain the validation evidence for the identical runtime. The user's existing instruction for Markdown follow-ups applies, so no duplicate performance run is started. Remote CI remains recorded as explicitly waived and unexecuted.
