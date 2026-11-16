# 186. Q7 rejects unusable adjacency estimates

## The problem

At SF10 and forty threads, TPC-H Q7 still took 69.00 ms after the changes in [185. TPC-H SF10 gaps to Umbra](185-tpch-sf10-gaps-to-umbra.md). In the same run, turning off `graph_sections` took 46.30 ms. Turning off just `graph_reduction` took 46.05 ms. Disabling only `link_spans` took 108.42 ms, so the date range inferred for `orders` was worth keeping. That range cuts the join's build input from 1,205,808 orders to 426,027.

## The decision before the scan

Querybrew's CPU profiles show packed integer gathers and row-offset extraction in the graph path. Warm operator metrics show that it spends less total CPU than the graph-disabled control despite taking longer on the clock. An instrumented build put about 29 ms before the `lineitem` scan's workers started. The workers were still waiting for the scan to prepare its row sets.

The suppliers of France and Germany name about 4.8 million lineitems through backward adjacency. The parallel scan already declines to build a row set for a list that dense. The planning code still counted those rows when it asked which join would make the scan sparse. That count let it ask the orders join to push its keys through a monotone link. The push built a row set before the scan discovered that the supplier lists would stay a key bitmap. The instrumented build ran Q7 in 41.49 ms with monotone pushes disabled and 70.95 ms with sparse reads disabled. The time was in preparing the row set, with the selective reads still paying for themselves.

## The change

The scan now uses the same density check when asking how many rows a listing could supply and when gathering the listing. A declined adjacency contributes no row count to the second pass of the scan's choice. Its exact key bitmap still filters the scan on the workers. Eligible adjacency lists and already formed row sets still participate in the choice. The one-thread path retains its original cutoff. The decision uses the actual list density and the scan's parallelism for any join.

## Results

| Q7 at SF10 and forty threads | Median, ms | IQR, ms |
| --- | ---: | ---: |
| Previous default | 69.78 | 2.04 |
| Previous build with `graph_sections=off` | 46.19 | 0.90 |
| Candidate default | 42.68 | 2.82 |

The candidate default took 38.8 percent less time than the previous default and 7.6 percent less than the graph-disabled control. The complete SF10 run put Q7 at 41.76 ms and Umbra at 30.10 ms. The sum of the twenty-two per-query medians fell from 780.19 ms to 760.47 ms in that run.

The same candidate binary ran Q7 with the graph on and off in reversed order. Its default was 43.36 ms with a 1.07 ms IQR. `graph_sections=off` was 47.32 ms with a 1.01 ms IQR. The default kept the date-span reduction and took 8.4 percent less time.

The full ClickBench sum fell from 2,946.02 ms to 2,940.79 ms. All queries completed in both suites. In the full runs, TPC-H Q5, Q10 and Q16 had slower medians by 4.1, 3.7 and 1.3 percent with non-overlapping interquartile ranges. Their ranges overlapped in the focused comparison. ClickBench queries 30 and 31 had slower medians by 1.4 and 2.1 percent with non-overlapping ranges. `summary.json` records all measured queries and intervals.

All twenty-two TPC-H query results matched the previous build at one and forty threads. The 618 executor tests, executor Clippy and workspace formatting checks passed.

## Reproduction and artifacts

The base revision is `945938f5295e7cd8c494978a4fd4119b0f0a8871`. The candidate source diff, executable hash, resolved configurations, commands and raw results are under `target/querybrew/q7-graph-gap/`. The configurations use the same native SF10 database and querybrew's `.sql.rudb` variants. Each round uses three warmups and ten measured repetitions. Reversed rounds are combined before taking medians and interquartile ranges.

`isolation.json` runs the existing default and three ablations. `lab.json` uses the instrumented binary. `candidate.json` compares the candidate's default path against the previous release's default and graph-disabled paths. `same-binary.json` runs the candidate with both settings. `profiles/index.html` includes the original controls and the final candidate capture. `lab-trace.log` records the setup time for each join and scan.

From the querybrew checkout, run the focused comparison with its resolved configuration. Use a fresh `output` directory in a copy of the configuration for each repeat.

```sh
artifacts=/home/wenlong/dev/brewdb/target/querybrew/q7-graph-gap
.venv/bin/python benchmark.py -j "$artifacts/candidate.json" --data "$PWD/data" --work-dir "$artifacts/work" default
```
