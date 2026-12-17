# 213. Statement scans and pipeline completion on ClickBench and TPC-H

## The problem

After the first execution refactor, the sum of the per-query client medians on TPC-H SF10 rose from 626.712 to 642.702 ms. Q3 took 7.99% longer and Q22 took 9.10% longer. The same comparison on ClickBench fell from 2863.926 to 2827.059 ms. The question was whether the largest increases persisted across processes and changes in run order.

## Reproduction

The comparison used only BrewDB, as requested for this run. QueryBrew was at `067d5d0d118c55ad1df0fd26a8cac583e390f1e5` on a Linux x86-64 guest with 40 logical CPUs. Both binaries report version 0.12.17. Build each with `cargo build --release -p brew-cli` using Rust 1.98.0, x86-64-v3 and 32-byte branch alignment.

| Build | Revision | SHA-256 of brew |
| --- | --- | --- |
| main | `499f34cfabed3b420a1d19c9035ab015e3ed44d8` | `f9002790efb580359c5a2d9e03f584ec1e3020f35ef773fc0baebe6ad76361fb` |
| Candidate | `a1b479f57d2c50f3639897a872bc5761af185c25` | `c3ffa0a8abb794d23b3a3579fe562ae23ebcc5aa2c50d776abe39f195e1a5258` |

The initial measurements used the main revision with the candidate changes still in the working tree. The saved binary diff has SHA-256 `6c4bdd5dfec945ca7308ded14a1e8f76b1283b5ad3d270f7e5cf393c1b5effc2` and matches the committed difference exactly.

Copy the BrewDB entry from each of `conf/clickbench-local.json` and `conf/tpch-sf10.json` into a copy of the corresponding configuration with no other systems enabled. Use `${BREW_BINARY}` as the binary path and a fresh database path per suite. Reuse each database for both builds. The older shared database had a different load marker. Keep all other settings, including the source Parquet data, 40 threads, three warmups, ten repetitions and a timeout of 180 seconds. Run `cargo xtask bench --config <config> default` for all 43 ClickBench queries and all 22 TPC-H queries in sequence, first on main and then on the candidate. Alternate which build runs first on each additional TPC-H pair.

## Results

Each cell in the first two timing columns sums the query medians of client_total in milliseconds. The last column compares Q22 alone. The interquartile ranges in the saved tables use linear interpolation over the ten sorted samples, including the endpoints.

| Suite and first build | Main | Candidate | Change | Q22 change on TPC-H |
| --- | ---: | ---: | ---: | ---: |
| ClickBench, main | 2863.926 | 2827.059 | -1.29% | |
| TPC-H, main | 626.712 | 642.702 | +2.55% | +9.10% |
| TPC-H, candidate | 639.629 | 651.638 | +1.88% | -3.22% |
| TPC-H, main | 638.178 | 643.563 | +0.84% | +9.84% |
| TPC-H, candidate | 635.295 | 639.434 | +0.65% | +7.45% |
| TPC-H, main | 639.904 | 641.163 | +0.20% | +13.00% |
| TPC-H, candidate | 640.231 | 643.125 | +0.45% | -2.39% |

The TPC-H total increased in all six pairs. The median paired increase was 0.75%. Q3's median paired increase was 1.19%. Q22 ranged from a 3.22% reduction to a 13.00% increase. In the first pair Q22 took 9.563 ms with an IQR of 1.513 ms on main and 10.434 ms with an IQR of 0.567 ms on the candidate.

## Checks and limits

Both builds returned the same seven Q22 rows and identical EXPLAIN output on the same database. QueryBrew's `perf.py doctor` reported that the guest's perf_event_paranoid value of 4 denied access to cycles and instructions. Running `perf.py record -j <resolved-config> --query 22.sql` for both builds stopped before warm sampling. The resulting `perf.py report` pages contain no CPU samples or counters.

As a separate check, replace `default` with `tpch -s 10 --data-format parquet --generator-path tpchgen-cli --queries 3.sql 14.sql 15.sql 22.sql`. In this shorter sequence Q22 took 0.74% less time with main first and 5.24% less with the candidate first. The four-query sums changed by -0.48% and +0.06%. This sequence omits the other queries and cannot replace the full suite. The measurements show a small suite-wide cost without identifying a particular operator as the cause. No execution strategy was changed on the strength of this comparison.

The local directory `target/querybrew/delivery/` holds `runs.csv` with paths to the resolved configurations, manifests and raw samples, `medians.csv` and `*-medians.csv` with both timing metrics, `analysis.log`, `comparison-probe*.log` for the shorter sequences, `doctor.log`, `profiles-base/`, `profiles-candidate/`, and the paired `*-plan-22.txt` and `*-rows-22.txt` files.
