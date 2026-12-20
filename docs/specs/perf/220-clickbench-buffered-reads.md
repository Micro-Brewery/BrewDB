# 220. Buffered reads on ClickBench Q10 and Q39

## The observation

The two full ClickBench runs in `target/querybrew/joint91` put both queries behind on #92. Q10 counts distinct users per phone model and takes the first ten groups. Q39 groups page views and takes ten groups after skipping 1,000. Both send the aggregate result through a projection and a TopN.

The archived release builds are #91 at `0dc6305e429df8fe12d3e7f6d25e3037ebcbb792` and #92 at `8e6aa3904f4909d30df2aadd3870b36e93767d02`. QueryBrew at `067d5d0d118c55ad1df0fd26a8cac583e390f1e5` ran the vectorized engine with 40 threads, stored answers disabled, three warmups per query and ten measurements. With result fetching off, the resident shell discards CSV output. The client times the exchange including decoding. The engine column uses the sum of statement timers returned by the shell. No execution-only series was recorded.

## Paired results

For each query and metric, take the median of the ten readings per build in each round. Subtract #91 from #92 within the round, then take the median of these differences in milliseconds. Percentages use the median of the within-round ratios minus one. The two builds ran in alternating order. The preceding query is the last *different* query before this query's own warmups.

| Query | Series | Preceding query | Slower pairs, client and engine | Client Δ ms | Engine Δ ms | Engine Δ % |
|---|---|---|---:|---:|---:|---:|
| Q10 | full | Q9 | 2/2 | +0.58700 | +0.57325 | +1.434 |
| Q10 | confirm | Q4 | 3/4 | +0.30525 | +0.30150 | +0.745 |
| Q10 | combined | mixed | 5/6 | +0.44450 | +0.42525 | +1.055 |
| Q39 | full | Q38 | 2/2 | +1.26200 | +1.24725 | +4.036 |
| Q39 | watch | Q19 | 3/6 | −0.44900 | −0.34450 | −1.091 |
| Q39 | retest | Q36 | 1/2 | +0.69700 | +0.67675 | +2.162 |
| Q39 | combined | mixed | 6/10 | +0.21700 | +0.30325 | +0.990 |

Q10's engine delta was +0.5915 ms when #91 ran first and +0.0115 ms when #92 ran first, with just three pairs each. For Q39 the corresponding values were −0.6125 and +1.1500 ms over five pairs each. The retest selected outliers from the full runs. Neither these order splits nor the preceding queries isolate a cause. Pooling the series masks a change in direction on Q39.

## What the queries read

The two vectorized physical plans matched across releases, including the scan predicates. A separate read-only run of the original SQL reproduced the archived row and part counts. LLDB breakpoints on the release binaries counted calls to `Buffered` with the same settings. Call stacks identify the two publications as `AggregateSink::finalize` followed by `TopNSink::finalize`.

| Query | Scan parts read / pruned | Scan output | Aggregate output | Buffered reads after Aggregate / TopN, each build |
|---|---:|---:|---:|---:|
| Q10 | 26,539 / 718 | 5,563,212 | 165 | 57 / 1 |
| Q39 | 283 / 26,974 | 722,688 | 64,640 | 8 / 1 |

Both breakers publish to the shared cursor created by `Buffered::new`. A morsel reserves a position and `read` takes its chunk once. On #92 this exercises the new publication and drain checks in [`common/buffer.rs`](../../../crates/brew-physical-planner/src/operators/common/buffer.rs). There were zero calls to `reader`, `at` or whole-buffer `take` on #92. Q10's DISTINCT belongs to the aggregate. Neither plan has a standalone Distinct, HashExchange, SetOp, percent limit, window or recursive CTE.

Neither vectorized run reported operator fallbacks or spills. A separate compiled direct run of each query on each build reported two native functions out of two and hit none of the instrumented Buffered methods. Its operator metrics were empty. The vectorized observations do not establish a cost for the compiled execution path.

Q10's tenth count was 1,492 with nine higher groups and a unique boundary group. On Q39, 908 groups exceeded 15 and 114 tied at 15. All ten rows in each archived page belong to that tie, with nine rows in common. Ordering equal counts by all grouping keys gave identical pages. Using different rows from that tie can change the strings returned by a legal execution.

## Decision and reproduction

Keep the existing implementation. The shared cursor is reached, but its call counts match and the measurements do not attribute the small timing differences to it. Concurrent diagnostic runs establish work and answers only. No isolated profile or performance fix was tested.

Read `joint91/raw/*-clickbench/run/results/clickbench.csv` with the corresponding `config.json` and `manifest.json`. The round order is in `formal.log` and `confirm.log`. The independent audit under `target/querybrew/d92-review` in the D workspace contains `samples.csv`, `rounds.csv`, `summary.log` and `checked/*-trace.log`. The original database hashes are in `joint91/abc-db.sha256`. For a follow-up, alternate builds with the same query sequence in each pair, separately repeat Q10 and Q39 alone and after each observed predecessor, and keep the corrected tie ordering confined to answer checks. If a slowdown persists under exclusive load, profile both builds with QueryBrew and verify any change on fresh uninstrumented runs.
