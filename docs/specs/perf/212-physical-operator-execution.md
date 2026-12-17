# 212. Physical operators with graph sections on and off

## The problem

Moving execution preparation into the [physical operators](../operators/32-physical-operator-contract.md) changes code shared by many plans. TPC-H can use graph sections for some joins and reductions. A single measurement with one setting could miss a change to the other path. In the first full comparison, ClickBench `7.sql` with graph sections off took 7.9645 ms versus 7.053 ms on main. The second comparison reversed that result.

## Reproduction

Both inputs were clean release builds of `brew-cli` on the same Linux x86-64 host. The querybrew revision was `067d5d0d118c55ad1df0fd26a8cac583e390f1e5`.

| Build | Commit | SHA-256 of brew |
| --- | --- | --- |
| main | `fa197fba8f0ac2d5f00ea497f7845bde794e9cbb` | `c99cc9496716dd11f49ca3175547e84a017023bd36be1ff372651dcdcec0e906` |
| Candidate | `7198d1b5f7da803d90bf167b3542494790aff498` | `5256ed8b8b53e379bfc8ec9064b4ccd3f92cb82400380a37be5581d1034bb956` |

Build each revision with `cargo build --locked --release --package brew-cli`. In querybrew, take the BrewDB entry from each of `conf/tpch-sf10.json` and `conf/clickbench-local.json`. Set its binary path to `${BREW_BINARY}` and set `settings.graph_sections` to `on` or `off`. Read back `current_setting('graph.sections')` for each binary. Use the same databases for all runs. Each query uses 40 threads, three warmups and ten measured repetitions. Run both suites sequentially for main and then the candidate. Repeat the pair. The first main run preceded implementation, the second pair ran back to back.

```sh
.venv/bin/python "$BREW_ROOT/xtask/src/querybrew.py" "$BINARY" "$OUTPUT" "$BREW_ROOT" --config "$CONFIG" default
```

## What changed

A stored scan owns the full predicate and the separate range proofs. Both execution engines receive the selected physical occurrence. The compiled body evaluates the predicate on rows surviving block pruning. The vectorized scanner can use complete or conjunct proofs to skip comparisons. The unified Fetch reads unique ordinals and restores the requested order. The new compiled sink interface delivers the final stream in order with a single output worker. These suite timings exercise the query runner. They do not measure ingestion throughput or isolate the cost of the new sink API.

## Results

All 520 full-suite query runs succeeded. Each time below is the sum of per-query medians in milliseconds. For the pooled columns, first combine the two sets of ten samples for each query and build, then take that query's median. Lower is faster. The percent change compares pooled values within the same mode.

| Suite | Graph sections | Main 1 | Candidate 1 | Main 2 | Candidate 2 | Main pooled | Candidate pooled | Change |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H SF10 | on | 635.293 | 605.529 | 631.762 | 631.045 | 633.813 | 618.021 | -2.49% |
| TPC-H SF10 | off | 593.280 | 571.912 | 588.378 | 586.855 | 591.327 | 581.069 | -1.73% |
| ClickBench | on | 2873.351 | 2793.139 | 2790.054 | 2826.137 | 2845.070 | 2808.855 | -1.27% |
| ClickBench | off | 2883.919 | 2824.474 | 2853.851 | 2815.840 | 2866.376 | 2821.409 | -1.57% |

ClickBench with graph sections on was 1.29% slower in the second pair. No individual query in a given mode was at least 5% slower in both full comparisons. The pooled samples still showed six such increases. The 5% cutoff selects rows to inspect. It is not a test of statistical significance.

## Checking the slower queries

Four additional pairs ran ClickBench files 7, 16, 23, 33, 34, 38 and 39 in each mode. Reverse the build order each round, starting with the candidate. These 112 query runs all succeeded. The smaller workload changes cache conditions. Keep the forty measured samples per build and query separate from the full suites.

| File | Mode | Full main median (IQR), ms | Full candidate median (IQR), ms | Full change | Subset change |
| --- | --- | ---: | ---: | ---: | ---: |
| 23.sql | on | 31.598 (2.330) | 33.5605 (4.166) | +6.21% | +2.94% |
| 39.sql | on | 31.0285 (1.7063) | 32.596 (2.3633) | +5.05% | +1.46% |
| 38.sql | on | 5.114 (0.4445) | 5.382 (0.9218) | +5.24% | +0.52% |
| 33.sql | on | 0.684 (0.6665) | 0.8265 (0.0825) | +20.83% | -0.71% |
| 33.sql | off | 0.7035 (0.2242) | 0.8215 (0.287) | +16.77% | 0.00% |
| 34.sql | off | 0.599 (0.0115) | 0.6465 (0.0568) | +7.93% | -2.97% |
| 7.sql | off | 7.1755 (2.0573) | 7.0905 (0.4918) | -1.18% | +8.61% |

For `7.sql` with graph sections off, subset medians were 7.228 and 7.8505 ms, with IQRs of 2.0355 and 1.7525 ms. The four changes were +15.53%, +3.69%, -1.03% and +13.05%. This remains variable. The observations do not establish a consistent cause for these differences, so no query-specific tuning was applied.

## Evidence and limits

Querybrew's `perf.py doctor` found no usable events with `perf_event_paranoid=4`. For both builds, `perf.py record` on `23.sql` with graph sections on exited 1 without a usable CPU sampler. This query combines a LIKE predicate, ordering and late column reads. Profiling would repeat a warm query in isolation. The offline report contains no CPU samples or counters, so attributing timing changes to a hotspot would be speculative.

The local evidence is under `target/querybrew/`. The four run directories are `f0-main`, `f6-candidate`, `f0-main-repeat` and `f6-candidate-repeat`. Each contains settings readbacks, manifests, resolved configurations and raw CSV results. See `operator-comparison.csv` for all medians and inclusive IQRs, `focus/medians.csv` for the subset, and `perf-doctor.json`, `focus/profiles/` and `focus/report` for the permission diagnostics. The commands and exit codes are under `target/physical-operator-refactor/` for `final-bench`, `final-repeat`, `focus` and `profile`. Each recording has its own exit code under `target/querybrew/focus/`.
