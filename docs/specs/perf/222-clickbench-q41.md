# 222. ClickBench Q41, ties at a deep offset and the selected queries

## The observation

In the comparison of #96 and #97, ClickBench Q41 took longer on #97 in four of six pairs run alone, twice in separate blocks. Both original full runs went the other way. A separate selection of 17 queries took longer in all four pairs. That selection excludes Q41. There is no stable estimate of a regression across these workloads and no profile that attributes the differences to a function.

The archive at `target/querybrew/joint96-b1a1aab-jWk2eLAC` compares #96 at `22983d102cb38f08f83140d3ce36d1577436bacd` and #97 at `b1a1aab178d7b7a0cdbbddbdcf559eeae05736c1`. Main at `33e0dc55ccccb607b8a3408926bd7973ca8e486e` predates both. The earlier [Q18 comparison](221-clickbench-q18.md) covers #95 and #96. Keep those series separate.

## Reproduction

QueryBrew `067d5d0d118c55ad1df0fd26a8cac583e390f1e5` ran the release CLI on Linux x86-64, Intel Xeon Platinum 8168, with 40 threads. The CLI SHA-256 values in order were `c9795176f656f7462f2f7570590b7621e1d7e90438d5c720243baf94f9c3497d` and `c500f6313f94d3663ce62db7ebfe0dda62520b959d58a4a41143a9c85e9ffe3c`. The 17,164,043,648 byte ClickBench database had SHA-256 `b6a90c8ec239b207e1f93e1b95ed0483b11fa3f602121ea7f938f268fd45d2aa`. The runs reused that database. Load time and cold performance are unmeasured.

Use `cargo xtask bench clickbench` and `cargo xtask bench tpch` in each checkout with the archived runner and configurations redirected to private copies of the databases. Alternate which binary goes first. For the selection and single queries use `cargo xtask bench --config <input.json> default`, taking the query lists from `raw/retest1-base-clickbench/input.json` and `raw/cb41x1-base-clickbench/input.json` respectively. The vectorized CLI disables stored answers and discards CSV output. Each run has three warmups and ten measured repetitions. Validate answers in separate runs. The zero-based Q41 from `runner/benchmarks/clickbench/queries/41.sql.rudb` is

```sql
SELECT WindowClientWidth, WindowClientHeight, COUNT(*) AS PageViews
FROM hits
WHERE CounterID = 62 AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31'
  AND IsRefresh = 0 AND DontCountHits = 0 AND URLHash = 2868770270353813622
GROUP BY WindowClientWidth, WindowClientHeight
ORDER BY PageViews DESC LIMIT 10 OFFSET 10000;
```

Recompute medians and inclusive interquartile ranges (IQR) from `raw/*/run/results/*.csv`. Take #97 minus #96 within each pair, then the median and IQR of the differences. Client time includes exchange and decoding. Engine time is the shell statement total. The execution-only arrays are empty. The independent review in `target/querybrew/d98-joint-review` checked 724 main and 178 additional metric rows against `queries.csv` and `queries-extra.csv`, including the order, configuration, raw sources and interference windows. The original samples, per-query medians and IQRs remain in the archive.

## Result and work checks

Drop the ordering and pagination and compare by both group keys. Each version at four threads returned the same 10,948 unique groups. Their counts sum to 102,676, with 6,672 counts above one and 4,276 equal to one. The page skips 3,328 groups tied at one before returning ten more. Each original page at 1, 4 and 40 threads has ten distinct valid rows. The two versions share 10, 0 and 0 rows respectively. Ordering by `PageViews DESC, WindowClientWidth, WindowClientHeight` produces the same ten rows at 4 and 40 threads as sorting the full group set independently. Adding keys changes the query and is only a result check.

The physical plans match. In the 40-thread Q41 samples the scan pipeline has twelve instances. It reads 186 parts, prunes 27,071 and emits 102,676 rows. The aggregate emits 10,010 candidates, the projection forwards them and TopN returns ten. The aggregate bound in `operators/aggregate/statistics/bounds.rs` follows a single descending count key through a projection and includes the offset. `AggregateSink::top_counts` can retain a local prefix before the final TopN. The 10,010 candidates cannot serve as a count of all groups. Both peaks were 5,650,032 charged bytes. The scan cutoff in `operators/top_n/cutoff.rs` cannot trace the count through the aggregate to a driving table column. There is no join on this path.

In the same 40-thread checks Q32 and Q18 each read 27,257 parts, emitted 99,997,497 scan rows and passed 640 aggregate rows to projection. Q12 read 27,257 parts, emitted 13,172,392 and passed 40. Q32 had four common rows, with the same four counts of two and six counts of one. Each emitted row was checked by key and the fully ordered pages agreed. Q12 and Q18 matched byte for byte. Each Q18 aggregate reported one scalar fallback. None of the four queries spilled or used native compiled functions. See `answers/` and `D/probes/`. These independent work samples do not describe every measured execution.

## Paired results

Each cell gives the median difference and its IQR in ms. A single pair has no between-pair IQR. Slower counts refer to the client.

| ClickBench series | Slower | Client | Engine |
|---|---:|---:|---:|
| Q41 full | 0/2 | −0.3445 / 0.0315 | −0.3488 / 0.0288 |
| Q41 first block alone | 4/6 | +0.1235 / 0.2408 | +0.1325 / 0.1696 |
| Q41 second block alone | 4/6 | +0.1585 / 0.4711 | +0.1355 / 0.2614 |
| Q41 repeat of full #97 first | 1/1 | +0.0070 | +0.0190 |
| Q32 selection | 4/4 | +4.5213 / 2.4306 | +4.5395 / 2.4114 |
| Q32 alone | 1/6 | −5.8548 / 4.2933 | −5.7668 / 4.3319 |
| Q12 selection | 4/4 | +0.3698 / 0.2456 | +0.3948 / 0.1995 |
| Q12 alone | 4/6 | +0.0835 / 0.6733 | +0.0485 / 0.6423 |
| Q18 full | 1/2 | −0.2428 / 1.7513 | −0.2395 / 1.6775 |
| Q18 selection | 1/4 | −1.6583 / 3.1905 | −1.7058 / 3.0840 |
| Q18 alone, #96 first | 3/6 | +0.1170 / 0.7029 | −0.0180 / 0.6471 |
| Q18 alone, #97 first | 0/6 | −4.4008 / 2.1520 | −4.4865 / 2.3003 |
| Q18 after diagnostics | 1/2 | −0.9033 / 3.5128 | −0.9050 / 3.4855 |

The 17 queries were 0, 1, 2, 3, 7, 12, 15, 17, 18, 19, 23, 26, 28, 32, 33, 36 and 40. The sums of client medians rose by 0.683%, 0.420%, 0.335% and 0.127%. Subtracting Q32 and Q12 from both sums leaves differences of −1.0465, +2.2190, +0.4390 and −2.7255 ms. This is arithmetic on the same runs. Removing queries from the schedule could change the behavior of the rest.

The monitor flagged the second full ClickBench pair and first full SF10 pair. Using one second before each run and four after it, external activity peaked at 0.8 cores. No external process exceeded the monitor threshold in the 86 additional samples. The same-order ClickBench repeat changed the sum from −0.258% to −1.676% and Q18 from −1.994 to −7.843 ms. SF10 changed from −0.068% to −0.562%. Those repeats stay separate. Neither Q18 alone nor either Q41 block alone had a flagged window.

## Decision

Keep the engine unchanged. The Q41 client differences alone are smaller than the median within-run IQR on either build in each block. Q32 reverses direction across workloads and Q18 depends on launch order. The archived QueryBrew `perf.py doctor` and both `record` attempts for Q18 and Q28 returned 1 with `perf_event_paranoid=4`. The report contains no usable samples. Q41 has no hotspot profile. Repeat both orders under the machine lock and profile Q41, Q32, Q12 and Q18 separately if sampling is available.

A separate allocation question concerns the compiled driver. The integer key in `finish::sort` changed from a cloned flat vector to a borrow. `Body::flat` already puts fixed-width data in shared pages. In `joint_native4.rs` a streaming warmup checked shared Int32 storage and equal clone pointers in both versions for one and five batches. Recomputing all 400 measured observations from the two `alloc4-*.log` files reproduces `alloc4.csv`. For 40,000 rows both Direct and Clif have 270 Sort allocation requests, with requested bytes rising from 5,033,876 to 5,033,948. Charged peak rises from 1,160,000 to 1,321,120 bytes. The estimate of 160,000 bytes saved by avoiding an integer copy is unsupported. Requested bytes, charged peak and resident memory are different measurements. This single-thread development probe supplies no timing evidence for vectorized ClickBench.
