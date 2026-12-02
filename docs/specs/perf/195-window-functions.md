# Dedicated window function migration performance

Date: 2026-12-02.

## Problem and boundary

R10 moves dedicated window definitions, signatures and reusable computation into brew-functions-window. Engine installs the family in the expr registry; bound/prepared calls retain the selected implementation. Sorting, partition and peer discovery, frame scheduling, exclusions, buffering and resource accounting remain with exec. Ordinary aggregates under OVER continue through aggregate. Existing compiled window refusal/fallback remains.

ClickBench and TPC-H contain no dedicated window calls, so their totals cannot establish the cost of this migration alone. Five 100,000-row SQL inputs additionally use Querybrew's existing query_dir option: ranking, first/last/nth and lag with IGNORE NULLS, independent internal ordering, prefix-order shortcuts, and integer/double fill. SQL, hashes and the task-owned temporary query-directory link are recorded under window-cases/. No runner implementation or new harness was added.

## Revisions and verification

Target/merge base: 4d02809f1260277e12ff4c4863d36a068ae3824e. Frozen runtime: 54f0746e0c6edfc92edf45a6d1bf3555b25cf55e. Baseline SHA-256 31a5c83afce3d299ea393d50b3505c2462fe3e3ea34f7275a56e662a46b63bf1; candidate SHA-256 b20173fe13963109c20e4c5cb7358121e76187a368132ffca4633fb7f2d12446. The baseline was freshly built from the actual merged target before the initial comparison, then kept immutable. Final timings use that exact binary. Both builds use the same machine and workspace release settings.

Complete strict `cargo xtask ci --full` passed 7,769 tests, zero failures and 3 original ignored measurements, including actual Rust 1.88 and external corpus 7/7. The gate completed in 20.5m. Its 1,962-file Git archive excludes unrelated user edits. Exact environment, commands, stages, ignored names and results: target/r10-window-functions/inline/g1-summary.json. Actual candidate library/shell linkage and opt-level=2/debug assertions/parser debug=1 evidence: g1-provenance.json. Reused expr/nested cache evidence is explicitly distinguished from current compiler observations. Original harness lock and protected user inputs are preserved. Harness revision 96bc2b8b67a48af56d351b4dff6e56ee09175ded.

## Analysis and repair

Initial dedicated-window PMU recordings showed ranking/value instructions about +2.14%/+3.91% despite lower standard-suite totals. Native machine code contained new cross-crate calls. Inlining alone left about +1.80%/+4.00% instructions; it was not accepted as a complete repair. The two affected queries' baseline/candidate explain outputs were identical.

The final implementation exposes small arithmetic helpers for cross-crate inlining, traverses native value rows with the original explicit loops, keeps ordering lazy until nth-value count validation completes, and reads ntile arguments only for ntile. Backend callbacks supply row order, exclusions and borrowed values. Last-value traversal remains backward; fill retains borrowed native values and its arithmetic/overflow rules. Final native auditing resolves both direct and GOT calls. Original ntile calls and cold overflow-error construction may remain outlined.

Final diagnostic counters are whole repeated warm engine queries, not isolated per-row window costs:

| Window case | Instruction change | Cycle change |
| --- | ---: | ---: |
| 1.sql | +0.343% | -1.162% |
| 2.sql | +1.529% | -0.904% |

The remaining instruction differences are retained. The normal user's perf doctor reports perf_event_paranoid=4; existing noninteractive sudo supplies scoped diagnostic captures without changing sysctl/security settings. perf.py record uses isolated warm cases 1/2 under root and requested compiled/direct, three warmups, three-second rounds, maximum six sampling seconds, 99 Hz and minimum 200 samples. Counter enable/disable boundaries encompass completed synchronous queries. Diagnostic conditions differ from ordinary-user prefix timing, so profile timings do not replace benchmark samples. Unsupported events remain unmeasured. Offline perf.py reports and exact commands/identities are under window-profile/.

## Final measurement

The existing Querybrew runner measures all 43 ClickBench and 22 TPC-H SF10 queries, three warmups, ten repetitions, 40 threads. Baseline and candidate run sequentially on the same machine, native data and settings. Derived configs select BrewDB and replace binary/output paths; workload fields retain conf/clickbench-local.json and conf/tpch-sf10.json. Actual candidate commands use `cargo xtask bench --config <derived-config> default` so supplied SF10 remains authoritative. The initial rejected SF1 setup produced no accepted samples. Requested compiled/direct labels do not establish that every query avoided admission fallback.

Runner revision 067d5d0d118c55ad1df0fd26a8cac583e390f1e5 has no runtime source edits. Its only transient worktree entry is the task-owned query-directory link. Exact command arrays, resolved configs, immutable binaries and identities are retained with each run. Final full native data byte hashes match the premeasurement identities; data-identities-final.json records this after all ordinary timing.

| Mode | Suite | Baseline sum of server medians (ms) | Candidate (ms) | Change | Raw slower medians |
| --- | --- | ---: | ---: | ---: | ---: |
| Vectorized | clickbench | 2852.5060 | 2864.3805 | +0.416% | 25/43 |
| Vectorized | tpch | 779.3785 | 773.7475 | -0.722% | 5/22 |
| Compiled/direct requested | clickbench | 25901.7005 | 25898.7010 | -0.012% | 30/43 |
| Compiled/direct requested | tpch | 1879.4340 | 1910.2675 | +1.641% | 12/22 |

All 260 standard-suite result rows succeeded with zero query failures or timeouts. Client elapsed sums, in the same row order: 2867.9710 to 2879.9650 ms (+0.418%); 788.6720 to 782.6350 ms (-0.765%); 25941.3680 to 25927.2805 ms (-0.054%); 1889.0445 to 1920.2340 ms (+1.651%).

All ten samples, per-query medians, inclusive-quartile IQRs and state fields remain in raw CSVs, per-query-comparison.csv and performance-summary.json. time-v resources include runner/build overhead and are not per-query CPU/RSS. Sums and IQR overlap alone do not establish acceptance.

## Material standard-query confirmations

Main slower medians above 3% and 1 ms select diagnostic original-prefix candidate/baseline/candidate controls with unchanged binaries, warmups, repetitions and threads. This selection is not a pass/fail threshold; every other slower main/control query remains in the full artifacts. The prefix retains the long compiled ClickBench query rather than omitting it. The table uses milliseconds and median[IQR].

| Mode/suite/query | Main baseline | Main candidate | Main change | Control baseline | Control candidate 1 | Control candidate 2 | Control changes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Vectorized/clickbench/20.sql | 148.517 [6.762] | 155.795 [13.028] | +7.279 ms / +4.90% | 148.799 [5.379] | 146.046 [3.651] | 152.685 [7.735] | -1.85% / +2.61% |
| Compiled/direct requested/clickbench/25.sql | 218.663 [4.072] | 226.478 [6.489] | +7.815 ms / +3.57% | 217.840 [2.382] | 213.082 [4.981] | 221.766 [2.266] | -2.18% / +1.80% |
| Compiled/direct requested/clickbench/26.sql | 18.396 [1.359] | 19.485 [0.457] | +1.088 ms / +5.91% | 18.184 [1.364] | 18.410 [0.736] | 19.082 [0.775] | +1.24% / +4.94% |
| Compiled/direct requested/clickbench/37.sql | 13.602 [0.784] | 15.397 [5.678] | +1.795 ms / +13.20% | 13.152 [0.766] | 15.966 [5.042] | 13.654 [1.703] | +21.40% / +3.81% |
| Compiled/direct requested/clickbench/38.sql | 13.805 [0.564] | 14.994 [1.037] | +1.189 ms / +8.62% | 13.689 [0.869] | 14.393 [1.462] | 14.159 [0.984] | +5.15% / +3.43% |
| Compiled/direct requested/tpch/1.sql | 120.931 [1.245] | 127.486 [1.098] | +6.554 ms / +5.42% | 121.202 [1.110] | 120.184 [1.034] | 120.926 [1.880] | -0.84% / -0.23% |
| Compiled/direct requested/tpch/3.sql | 258.055 [0.527] | 291.904 [30.349] | +33.850 ms / +13.12% | 266.765 [2.254] | 256.020 [4.601] | 261.187 [1.655] | -4.03% / -2.09% |
| Compiled/direct requested/tpch/15.sql | 28.468 [1.531] | 31.952 [2.166] | +3.483 ms / +12.24% | 28.200 [1.715] | 29.101 [1.795] | 27.703 [1.693] | +3.19% / -1.76% |

Compiled TPC-H 3.sql's main +13.12% becomes -4.03%/-2.09%; 1.sql's+5.42% becomes -0.84%/-0.23%. The large original magnitudes do not repeat in both candidates. Positive residuals remain: compiled ClickBench38.sql is +0.7045/+0.4700 ms;26.sql is +0.2260/+0.8980 ms. ClickBench37.sql still varies from +2.8140 to +0.5015 ms between the two unchanged candidate processes. Vectorized20.sql and compiled25.sql change sign between control candidates. These samples are retained without assigning an unproven cause. No unselected control query exceeds both 3% and 1 ms in both control candidates.

## Dedicated-window confirmations

Cases 1 through 5 are the exact supplemental SQL described above. Original-prefix controls follow the standard comparison. The main pairs were collected from the same frozen release before the complete gate; all controls use the identical immutable binaries after it. All 50 supplemental main/control result rows succeed. The table reports milliseconds and median[IQR]; the full input SQL and samples remain under window-cases/ and window-controls/.

| Mode/case | Main change | Control baseline | Control candidate 1 | Control candidate 2 | Control changes |
| --- | ---: | ---: | ---: | ---: | --- |
| Vectorized/1.sql | -1.47% | 174.571 [3.422] | 174.554 [4.424] | 176.467 [1.761] | -0.01% / +1.09% |
| Vectorized/2.sql | +0.43% | 94.570 [15.746] | 93.117 [1.947] | 94.912 [15.629] | -1.54% / +0.36% |
| Vectorized/3.sql | -0.91% | 391.225 [6.760] | 388.171 [5.643] | 396.730 [58.233] | -0.78% / +1.41% |
| Vectorized/4.sql | -0.62% | 459.613 [3.500] | 470.334 [9.539] | 466.369 [5.420] | +2.33% / +1.47% |
| Vectorized/5.sql | -0.41% | 66.020 [3.774] | 66.432 [1.258] | 65.953 [1.892] | +0.62% / -0.10% |
| Compiled/direct requested/1.sql | +3.36% | 171.147 [0.654] | 179.286 [1.301] | 171.663 [1.042] | +4.76% / +0.30% |
| Compiled/direct requested/2.sql | +0.94% | 92.588 [10.936] | 95.656 [13.863] | 93.214 [0.868] | +3.31% / +0.68% |
| Compiled/direct requested/3.sql | +0.90% | 388.614 [6.268] | 390.798 [3.392] | 384.528 [2.757] | +0.56% / -1.05% |
| Compiled/direct requested/4.sql | -7.72% | 459.382 [4.436] | 472.589 [7.582] | 460.214 [2.342] | +2.87% / +0.18% |
| Compiled/direct requested/5.sql | +2.38% | 63.820 [0.342] | 66.965 [1.552] | 64.608 [0.377] | +4.93% / +1.24% |

Vectorized case 4 retains +2.33%/+1.47% (+10.7210/+6.7555 ms) against control baseline 459.6135 ms. Its main pair was 465.1245 to462.2620 ms. Requested compiled/direct case 4 has baseline 506.6170 ms in the main pair and 459.3825 ms in controls, with the same baseline executable and settings; its control candidates are 472.5890 and460.2140 ms. Same-binary process timing changes are substantial; this does not prove that every positive residual is noise.

A separate perf.py recording investigates default/vectorized case 4 after all ordinary timing and final dataset hashing. Its final baseline/candidate explain outputs are identical, as are cases 1/2 in both requested modes. This diagnostic uses an isolated warm query under root, differing from original-prefix ordinary-user timing.

| Prefix-case counter | Baseline per execution | Candidate | Change |
| --- | ---: | ---: | ---: |
| instructions | 3241400134.167 | 3247144910.667 | +0.177% |
| cycles | 1920307651.000 | 2010950581.500 | +4.720% |
| branches | 501950068.000 | 505301956.000 | +0.668% |
| branch-misses | 626342.167 | 940920.833 | +50.225% |
| L1-dcache-load-misses | 41776299.833 | 42119477.000 | +0.821% |

The instruction difference is small while cycles and cache/branch counters rise. Their exact cause remains unresolved. Counters from different event rounds are not subtracted as if one explained all cycle changes. The same cycle/instruction round has client medians 476.4544 to 504.1708 ms, retained as diagnostic timing rather than acceptance samples. Prefix profiles, offline reports and matched-round context are under ordered-prefix-profile/. The positive ordinary timing and cycle residual are not described as eliminated, and performance acceptance is left for review before merge.

## Limits and artifacts

Current evidence: target/r10-window-functions/inline/ and target/querybrew/r10-window-functions-verified/. Earlier unsuccessful/partial candidate bundles remain indexed by revision in target/r10-window-functions/artifact-index.json. Superseded artifact directories were moved intact; embedded historical absolute paths are resolved within their recorded candidate bundle. Initial d2 timings under r10-window-functions-final are not the final candidate's results.

The earlier cumulative vectorized TPC-H signal under target/r08-nested-functions/history-vectorized remains unresolved. An adjacent main/R10 comparison does not establish that the entire refactor has no cumulative degradation. Remote CI is waived by the user and is not described as passed. The final maintained-document-only delivery receives prose/diff checks and an actual release binary identity check; target/r10-window-functions/inline/delivery.json records the final commit, Markdown-only overlay and measured binary equality.
