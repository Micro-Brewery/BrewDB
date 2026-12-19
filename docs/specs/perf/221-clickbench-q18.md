# 221. ClickBench Q18 alone and in a suite

## The observation

On the same ClickBench input, #96 took 2.105 ms longer at the median of twelve paired client differences for Q18 alone. The increase was visible in the shell statement timer as well. Both orders of the two builds showed it. Two further pairs after profiling attempts went in opposite directions. The data warrant another isolated comparison. They do not identify a cause.

The archive in `target/querybrew/joint95` compares #95 at `e6adc22231cb2ad2333b7efe7591b3b3149e9f2f` with #96 at `22983d102cb38f08f83140d3ce36d1577436bacd`. The main branch at `33e0dc55ccccb607b8a3408926bd7973ca8e486e` predates both. Use the difference between these two PRs to assess the effect of #96. The release CLI SHA-256 values in order are `1728a524850ca6108ad84c96ae9bb214e5715f32068cf60dcde45c8f02294504` and `c9795176f656f7462f2f7570590b7621e1d7e90438d5c720243baf94f9c3497d`. QueryBrew at `067d5d0d118c55ad1df0fd26a8cac583e390f1e5` ran the vectorized engine at 40 threads with stored answers off, three warmups and ten measurements per query, discarding CSV output. The ClickBench database SHA-256 was `b6a90c8ec239b207e1f93e1b95ed0483b11fa3f602121ea7f938f268fd45d2aa`.

## Paired measurements

For each build and round, take the median and inclusive interquartile range (IQR) of ten readings from the original CSV. Subtract #95 from #96 within each pair. Report the median and IQR of those differences in ms. The client timer covers the exchange and decoding. The engine timer sums the statement timers returned by the shell. The archive has no separate execution-only series. Each pair counts once, even when the same process ran other queries.

| Q18 series | Slower pairs, both timers | Client Δ | Client Δ IQR | Engine Δ | Engine Δ IQR |
|---|---:|---:|---:|---:|---:|
| Full 43 queries | 2/2 | +2.6493 | 1.0588 | +2.5338 | 1.0273 |
| Selected 17 queries | 2/4 | +0.4488 | 6.7194 | +0.4437 | 6.7514 |
| Alone, #95 first | 4/6 | +4.2750 | 4.3219 | +4.1192 | 4.3774 |
| Alone, #96 first | 5/6 | +1.7167 | 0.9462 | +1.7260 | 0.8420 |
| Alone, both orders | 9/12 | +2.1050 | 3.9680 | +2.1090 | 3.7503 |
| After diagnostics, #95 first | 1/1 | +6.1250 | one pair | +6.1310 | one pair |
| After diagnostics, #96 first | 0/1 | −2.9695 | one pair | −2.9695 | one pair |

For the twelve pairs alone, the medians of client medians were 331.003 and 332.795 ms. Median within-run IQRs were 5.741 and 6.174 ms. The corresponding engine medians were 330.490 and 332.291 ms with IQRs of 5.711 and 6.220 ms. The median paired relative changes were +0.638% and +0.640%. Dropping any one pair left the client difference between +2.059 and +2.151 ms. Taking client minus engine on each reading and then pairing the medians gave −0.017 ms. This leaves little evidence of increased exchange overhead. The wider range of individual differences (−2.867 to +9.464 ms for the client) and the two extra pairs limit what can be inferred.

Other queries show why the series matter. Each cell gives the median client and engine differences in ms, followed by the number of slower **client** pairs.

| Query | Full, two pairs | Selected, four pairs | Alone, six pairs |
|---|---:|---:|---:|
| Q23 | −0.146 / −0.163 (1) | +1.012 / +1.043 (4) | −0.214 / −0.239 (3) |
| Q28 | +8.113 / +8.079 (2) | +5.715 / +5.639 (4) | −1.669 / −1.643 (3) |
| Q7 | +0.652 / +0.658 (1) | +0.487 / +0.478 (3) | unmeasured |
| Q12 | −2.072 / −2.066 (0) | +1.614 / +1.595 (3) | unmeasured |
| Q36 | +0.390 / +0.429 (1) | +0.715 / +0.771 (3) | unmeasured |

Q23 alone had only two slower engine pairs. Client difference IQRs alone were 1.614 ms for Q23 and 11.809 ms for Q28. Q28 after diagnostics gave +6.784 ms with #95 first and −5.993 ms with #96 first on the client. The archive flags an external process during the #95 half of Q28 pair nine. That pair remains in the table. Q7's selected series split by first build gave +1.175 and −0.532 ms. Q12 reversed direction between series. The selected series was chosen after seeing the full results. The previous query for Q18 was Q17 in both series. For Q23 the previous query changed from Q22 to Q19, and for Q28 it changed from Q27 to Q26. Each query still had its own warmups. The difference between series alone cannot establish an effect of the predecessor.

## Execution evidence

QueryBrew selects `benchmarks/clickbench/queries/18.sql.rudb` using zero-based filenames.

```sql
SELECT UserID, extract(minute FROM EventTime) AS m, SearchPhrase, COUNT(*)
FROM hits GROUP BY UserID, m, SearchPhrase ORDER BY COUNT(*) DESC LIMIT 10;
```

Read-only probes on both archived releases at one and four threads matched the original 40-thread answer checks. The two versions printed identical physical plans at each probed thread count for all six queries. Answers matched byte for byte across versions and thread counts, with no reported spills. These probes ran alongside other work and supply no comparative timings.

Q18 read 27,257 parts without pruning and delivered 99,997,497 rows to the aggregate. The scan reads EventTime, UserID and SearchPhrase. In [AggregateSink](../../../crates/brew-physical-planner/src/operators/aggregate/sink.rs), `encoded_top_count` admits the signed leading keys and final text key for bounded counts. A stable dictionary allows `buffer_encoded_count` to use codes. One-shot release breakpoints on each version reached `Tucking::put`, `EncodedCountRun<Tucked>::compact` and `finalize_encoded<Tucked>`. Each partition can retain the ten highest counts. The observed 640 rows match 64 partitions times ten. The ordinary projection passed all 640 rows to the final TopN. The archived LIMIT 11 check gave a count of 539 at rank ten and 537 at rank eleven. The single scalar fallback in Aggregate on both versions was reported for a constant against bit-packed input. This counts kernel calls, separate from any refusal by the query compiler.

The [projection](../../../crates/brew-physical-planner/src/operators/project.rs) runs in batch mode in this CLI session. The PostgreSQL path that preserves a prefix before an error can reuse literal arguments for a volatile call, while still executing each effect in order. Q18 reached neither `project_repeated_call` nor `BoundSequence::evaluate`. A separate one-row nextval control hit the sequence breakpoint. The optimizer catalog grew from 44 to 46 names. The [pipeline](../../../crates/brew-logical-planner/src/optimizer/pass.rs) checks disabled names during planning. Both sessions had the optimizer enabled and an empty disabled list.

One change **does** execute while reading the grouping keys. A breakpoint on #96 showed `AggregateSink::read → ExpressionExecutor::evaluate → run → run_step → compute_step`. In the archived x86-64 binaries, #95 calls `step` directly from `run_step`. The [extracted helper](../../../crates/brew-expr/src/executor/program.rs) on #96 has its own call instruction despite the inline hint. It retains timing and error span handling, and `run_step` still retires operands. A breakpoint establishes reachability. It gives no frequency or cycle cost per input row.

Q23 scans with a URL predicate, projects time and row number, and fetches 105 columns for ten rows after TopN. At one thread both builds read 3,179 parts and emitted 714 rows. At four threads they read 3,192 and 3,197 parts and emitted 710 each. In the 40-thread checks the corresponding values were 1,968 and 2,113 parts, 365 and 400 rows, and 391 and 491 TopN comparison fallbacks. The amount of work can vary with the cutoff reaching the scan. These checks do not recover the work in each timed repetition. Q28 emitted 81,032,736 scan rows, 19,720,796 first groups, 77 second groups and 25 results on both versions at all three thread counts. Its intermediate projection evaluates string length on the first groups. The second aggregate groups by the regular expression result. There were no reported operator fallbacks on Q28.

## Decision and reproduction

Keep the production code unchanged. The perf event policy was 4. QueryBrew doctor and both archived recordings of Q18 and Q28 failed with no usable sampler. The report only describes that failure. A fresh doctor check also failed. There is no profile attributing the timing shift to the helper, scan or aggregation. On a 5,050-row fixture with distinct group counts the same Q18 SQL executed two native functions on both direct releases and agreed with vectorized output. A nextval projection was refused and actually ran with vectorized Project, Limit and Scan operators, returning 1 through 3 and leaving 4 as the next value. Compiled controls are outside the timed series.

Recompute using `joint95/order`, each `raw/*/run/{manifest.json,config.json,results/*.csv}` and the formula above. The independent local artifacts under `target/querybrew/d96-q18` include `recount.py`, `pairs.csv`, `summary.csv`, `work.csv`, `probes/`, `*.trace`, `*.asm` and `bound-*`. The 40-thread work records come from `joint95/answers`. The measured CSV files discard rows.

For the next joint run, preserve these files and verify the rebuilt #96 release hash. Complete CI and builds before acquiring the shared machine lock for measurements. On the same private, hash-checked data run `cargo xtask bench clickbench` and `cargo xtask bench tpch` at SF10 in both version orders with the same 40 threads, three warmups and ten readings. Keep the full suite, selected queries and isolated queries separate. Run twelve isolated pairs for Q18, six in each order, and at least six pairs for each other suspect. Collect profiles separately where supported and repeat both orders without sampling. If Q18 stays slower in both orders, compare builds differing only in the helper extraction before changing expression execution.
