# Physical generation modules and direct operator interfaces

## Observed change

R20A1 now generates each supported logical node in its own module: plan_get.rs resolves the scan, plan_filter.rs selects predicate placement and pruning, and plan_project.rs binds projection slots. planner.rs owns support checks, traversal, dispatch and plan assembly. The public entry is brew_physical_planner::plan; execution uses try_prepare_physical and prepare_plan. EXPLAIN reports the originating logical_root.

The PhysicalNode alias is removed. Plans, generation and replacement methods use Arc<dyn PhysicalOperator> directly. Each built-in operator still implements the same contract. The existing Scan/Filter/Project algorithms, allocation ownership and mutable execution state are retained. The supported generation path currently walks a single-input chain; general tree generation remains part of the later multi-input migration.

## Reproduction and provenance

Measured runtime candidate: `4d03b3f6e3708916ba565e669666068295a59144`. Source is an immutable Git archive with 2008 tracked files. User document edits and ignored development plans are excluded. The final documentation-only commit is identified separately in PR delivery metadata.

| Side | Revision | Release SHA-256 |
| --- | --- | --- |
| baseline | `73fecdd40944a4ebaf484e688d60216daf8f22ea` | `f28679e373dd5d6dbb044c990e37ee26e1434df7eaf2b1becd4bf4f811eceac1` |
| candidate | `4d03b3f6e3708916ba565e669666068295a59144` | `0393be6326b37e7aea6e759dbccbcb26dfc9f345aa0bbf15390fdf652166c164` |

The baseline binary reuses verified R20A runtime b166f2b; only maintained Markdown differs from merge base 73fecdd. Both sides are measured again sequentially on this machine with the same native data, 40 workers, 3 warmups and 10 repetitions. ClickBench contains all 43 queries; TPC-H uses SF10 and all 22 queries. The resolved configurations retain these workloads. The default selector with an explicit configuration preserves SF10 rather than substituting another scale factor.

Commands, in execution order:

```sh
uv run --no-project --python /home/wenlong/dev/querybrew/.venv/bin/python benchmark.py -j /home/wenlong/dev/brewdb/target/querybrew/r20a1-review-revision/default-baseline-clickbench/config.json default
uv run --no-project --python /home/wenlong/dev/querybrew/.venv/bin/python benchmark.py -j /home/wenlong/dev/brewdb/target/querybrew/r20a1-review-revision/default-baseline-tpch/config.json default
cargo xtask bench --config /home/wenlong/dev/brewdb/target/querybrew/r20a1-review-revision/default-candidate-clickbench/config.json default
cargo xtask bench --config /home/wenlong/dev/brewdb/target/querybrew/r20a1-review-revision/default-candidate-tpch/config.json default
```

Binary/configuration/runner provenance and complete samples are under target/querybrew/r20a1-review-revision/. Data-before and data-after records verify the same two native database files, totaling 20.72 GiB. Performance starts after the complete correctness gate and provenance checks finish.

## Validation

Full cargo xtask ci --full: 7,793 passed, 0 failed and 3 existing ignored cases. This includes strict Clippy, documentation, actual Rust 1.88 and external compatibility corpus 7/7. Artifact inventory verifies the candidate brew library and both physical crates, opt-level=2 with debug assertions, parser debug=1, and the actual BREW_COMPAT_BREW shell. The harness lock and protected user documents are preserved. Focused existing tests also pass: 634/0.

The earlier 165a671 validation was stopped when the user requested removal of PhysicalNode. Its incomplete results are superseded by this complete candidate run. No existing ignored case or test exclusion was added. Gate logs, source manifest, process/artifact evidence and cleanup records are under target/r20a1-review-revision/.

## Paired timings

Times are server milliseconds. Suite totals sum per-query medians; positive change means slower. All 130 side/query records succeed. This revision measures the vectorized/default path. Compiled-request timings and resource/profiling results in [the original contract report](199-physical-operator-contract.md) belong to a275163 and remain historical evidence; they are not measurements of this revision.

| Suite | Baseline total ms | Candidate total ms | Change |
| --- | ---: | ---: | ---: |
| clickbench | 2825.0450 | 2848.5830 | +0.833% |
| tpch | 779.1580 | 781.4630 | +0.296% |

The largest absolute positive difference is ClickBench q32: 365.4775 to 388.4900 ms (+23.0125 ms, +6.30%), with baseline/candidate IQRs 31.1538/21.1547 ms. ClickBench q7 rises 8.1290 to 10.6215 ms (+2.4925 ms, +30.66%), with IQRs 2.2868/2.7083 ms. TPC-H q10 rises 1.1700 ms and q2 rises 0.8765 ms. These differences remain visible for review; one sequential pair and its IQRs do not establish the cause or prove the absence of a regression.

The previous q36 signal is not reproduced by this pair: 13.8870 to 13.8930 ms (+0.0060 ms, +0.043%), with IQRs 4.1935/4.7090 ms. The earlier +26% result and controls remain in report 199. This measurement does not establish that the layout or alias changes fixed its unknown cause. Performance acceptance remains pending user review.

### Per-query medians and IQRs

| Suite | Query | Baseline median | Baseline IQR | Candidate median | Candidate IQR | Delta ms | Change |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| clickbench | 0.sql | 0.0190 | 0.0010 | 0.0185 | 0.0010 | -0.0005 | -2.632% |
| clickbench | 1.sql | 0.1010 | 0.0100 | 0.1010 | 0.0065 | +0.0000 | +0.000% |
| clickbench | 2.sql | 0.0885 | 0.0055 | 0.0915 | 0.0105 | +0.0030 | +3.390% |
| clickbench | 3.sql | 0.0675 | 0.0018 | 0.0685 | 0.0030 | +0.0010 | +1.481% |
| clickbench | 4.sql | 0.1125 | 0.0040 | 0.1130 | 0.0102 | +0.0005 | +0.444% |
| clickbench | 5.sql | 0.2400 | 0.0125 | 0.2355 | 0.0102 | -0.0045 | -1.875% |
| clickbench | 6.sql | 0.2640 | 0.0145 | 0.2580 | 0.0123 | -0.0060 | -2.273% |
| clickbench | 7.sql | 8.1290 | 2.2867 | 10.6215 | 2.7083 | +2.4925 | +30.662% |
| clickbench | 8.sql | 109.2245 | 0.7615 | 108.3105 | 1.3660 | -0.9140 | -0.837% |
| clickbench | 9.sql | 135.5025 | 2.3615 | 135.2670 | 0.7560 | -0.2355 | -0.174% |
| clickbench | 10.sql | 40.3415 | 0.7000 | 40.8850 | 1.9442 | +0.5435 | +1.347% |
| clickbench | 11.sql | 42.8085 | 1.6760 | 43.7240 | 1.1288 | +0.9155 | +2.139% |
| clickbench | 12.sql | 26.3465 | 0.7690 | 25.8010 | 0.6065 | -0.5455 | -2.070% |
| clickbench | 13.sql | 69.6355 | 1.4892 | 68.9915 | 0.2378 | -0.6440 | -0.925% |
| clickbench | 14.sql | 64.2555 | 1.2397 | 63.1950 | 1.6403 | -1.0605 | -1.650% |
| clickbench | 15.sql | 0.5585 | 0.3257 | 0.7265 | 0.0078 | +0.1680 | +30.081% |
| clickbench | 16.sql | 136.1410 | 1.0157 | 135.7910 | 1.8293 | -0.3500 | -0.257% |
| clickbench | 17.sql | 8.0110 | 0.3213 | 8.0370 | 0.4480 | +0.0260 | +0.325% |
| clickbench | 18.sql | 321.1750 | 3.2360 | 321.9255 | 3.4630 | +0.7505 | +0.234% |
| clickbench | 19.sql | 1.8135 | 0.1745 | 1.7240 | 0.0868 | -0.0895 | -4.935% |
| clickbench | 20.sql | 147.0670 | 3.6337 | 148.8530 | 6.5813 | +1.7860 | +1.214% |
| clickbench | 21.sql | 151.0920 | 1.5520 | 150.5000 | 2.5433 | -0.5920 | -0.392% |
| clickbench | 22.sql | 56.3325 | 0.8640 | 56.9615 | 1.0040 | +0.6290 | +1.117% |
| clickbench | 23.sql | 33.2060 | 2.8343 | 35.9980 | 2.8478 | +2.7920 | +8.408% |
| clickbench | 24.sql | 10.9210 | 0.3922 | 11.3150 | 0.6545 | +0.3940 | +3.608% |
| clickbench | 25.sql | 45.0430 | 2.4165 | 44.8785 | 0.9490 | -0.1645 | -0.365% |
| clickbench | 26.sql | 11.6280 | 0.5280 | 11.5860 | 0.8592 | -0.0420 | -0.361% |
| clickbench | 27.sql | 26.5625 | 0.1662 | 25.8170 | 0.2372 | -0.7455 | -2.807% |
| clickbench | 28.sql | 763.2975 | 31.9020 | 758.1970 | 16.6747 | -5.1005 | -0.668% |
| clickbench | 29.sql | 3.0380 | 0.0450 | 3.1530 | 0.1218 | +0.1150 | +3.785% |
| clickbench | 30.sql | 68.3500 | 0.5470 | 68.6245 | 0.2907 | +0.2745 | +0.402% |
| clickbench | 31.sql | 72.5395 | 0.6048 | 72.2520 | 0.3207 | -0.2875 | -0.396% |
| clickbench | 32.sql | 365.4775 | 31.1538 | 388.4900 | 21.1547 | +23.0125 | +6.297% |
| clickbench | 33.sql | 0.5810 | 0.1525 | 0.7185 | 0.0280 | +0.1375 | +23.666% |
| clickbench | 34.sql | 0.5125 | 0.0080 | 0.5240 | 0.0255 | +0.0115 | +2.244% |
| clickbench | 35.sql | 0.6150 | 0.0105 | 0.6095 | 0.0120 | -0.0055 | -0.894% |
| clickbench | 36.sql | 13.8870 | 4.1935 | 13.8930 | 4.7090 | +0.0060 | +0.043% |
| clickbench | 37.sql | 14.3095 | 2.3360 | 14.0650 | 0.1867 | -0.2445 | -1.709% |
| clickbench | 38.sql | 4.8990 | 0.2390 | 5.1405 | 0.4772 | +0.2415 | +4.930% |
| clickbench | 39.sql | 33.4120 | 3.3155 | 31.2075 | 1.5880 | -2.2045 | -6.598% |
| clickbench | 40.sql | 17.1705 | 2.6717 | 19.2630 | 3.5545 | +2.0925 | +12.187% |
| clickbench | 41.sql | 13.7625 | 0.7147 | 14.0795 | 0.7625 | +0.3170 | +2.303% |
| clickbench | 42.sql | 6.5065 | 0.5388 | 6.5715 | 0.6000 | +0.0650 | +0.999% |
| tpch | 1.sql | 23.8580 | 0.2760 | 23.9980 | 0.5480 | +0.1400 | +0.587% |
| tpch | 2.sql | 15.2495 | 1.0053 | 16.1260 | 0.8138 | +0.8765 | +5.748% |
| tpch | 3.sql | 45.0690 | 1.1623 | 45.5205 | 0.6652 | +0.4515 | +1.002% |
| tpch | 4.sql | 9.8210 | 0.2558 | 9.8725 | 0.1402 | +0.0515 | +0.524% |
| tpch | 5.sql | 70.6140 | 0.9133 | 70.7450 | 0.8243 | +0.1310 | +0.186% |
| tpch | 6.sql | 10.2175 | 0.3258 | 10.2140 | 0.2710 | -0.0035 | -0.034% |
| tpch | 7.sql | 42.6785 | 1.9713 | 42.9455 | 1.8420 | +0.2670 | +0.626% |
| tpch | 8.sql | 25.5245 | 0.2110 | 25.4040 | 0.3840 | -0.1205 | -0.472% |
| tpch | 9.sql | 110.2390 | 2.7952 | 107.5990 | 1.1900 | -2.6400 | -2.395% |
| tpch | 10.sql | 64.4255 | 0.3155 | 65.5955 | 2.2535 | +1.1700 | +1.816% |
| tpch | 11.sql | 8.2620 | 0.1358 | 8.2500 | 0.0678 | -0.0120 | -0.145% |
| tpch | 12.sql | 15.4060 | 0.1455 | 15.5820 | 0.1797 | +0.1760 | +1.142% |
| tpch | 13.sql | 60.3090 | 0.4093 | 60.4165 | 1.1605 | +0.1075 | +0.178% |
| tpch | 14.sql | 9.0340 | 0.1402 | 9.0535 | 0.0930 | +0.0195 | +0.216% |
| tpch | 15.sql | 30.2700 | 2.0905 | 30.8315 | 4.6323 | +0.5615 | +1.855% |
| tpch | 16.sql | 68.4795 | 0.8367 | 68.8450 | 2.2632 | +0.3655 | +0.534% |
| tpch | 17.sql | 22.1515 | 0.4433 | 22.7260 | 0.6892 | +0.5745 | +2.594% |
| tpch | 18.sql | 42.5860 | 1.7830 | 43.2535 | 1.7035 | +0.6675 | +1.567% |
| tpch | 19.sql | 18.2735 | 0.6380 | 18.0800 | 0.6535 | -0.1935 | -1.059% |
| tpch | 20.sql | 32.7560 | 0.5970 | 32.5955 | 1.0805 | -0.1605 | -0.490% |
| tpch | 21.sql | 44.4815 | 0.1905 | 44.4130 | 0.1435 | -0.0685 | -0.154% |
| tpch | 22.sql | 9.4525 | 0.4353 | 9.3965 | 1.1122 | -0.0560 | -0.592% |

## Remaining boundaries

R20A2 migrates logical nodes to LogicalOperator before R20B. Multi-input physical generation, richer properties, public extension assembly and common compiled consumption remain with their respective tasks. Remote CI is user-waived and unverified. This report records completed local measurements and does not authorize merging.
