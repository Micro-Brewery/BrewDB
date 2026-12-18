# 217. Fewer first chunk replacements for grouped DISTINCT

## The problem

On polars02 the median of eight paired changes for the 99,997,497-row ClickBench input was +3.46% for Q8, +2.46% for Q9 and +4.16% for Q13 from `c69eb42` to `161fdb1`. The earlier warm profiles placed samples in `Run::turn` on all three queries and in `Memory::take_local` on Q10 and Q11. Inlining moved scatter samples between symbols. The measurements below count operations on fixed inputs to separate these effects. They give no estimate of elapsed time.

The narrow exchange calls `scatter` after removing adjacent repeats. The mixed exchange uses the group seed it already computed for the numeric side and calls `scatter_seeded`. Both write the same 12-byte record. On the earlier version the narrow path reconciled each run after a batch, and mixed charged the increase across the batch together with numeric storage. Those charges missed transient storage. The joint version reserves before each replacement, keeps the old buffer charged through the copy and releases it afterwards. Every grow on a child budget reaches both child and parent.

## The change

Start at four records as before. Grow to 16, 64 and 256, then double to 512 and 1,024. Each skipped replacement saves one allocation, copy, deallocation, grow and shrink. Subsequent chunks, directory growth, compaction, validity and ownership stay the same. The hot fields remain first in the 112-byte run. Like DuckDB's partitioned tuple storage, each active partition owns its buffers. Here the number of pairs in an input batch is only known as the scatter runs, so the initial chunk grows on demand.

A denied larger step retries ordinary doubling with both allocations still covered. The two attempts can both fail. The old rows survive either failure. On a short run that stops at 5 to 8, 17 to 32 or 65 to 128 rows, the larger capacity can cost an extra 96, 384 or 1,536 bytes respectively. This can leave less room for other runs under a tight limit. Growing fourfold all the way to 1,024 saved more copies but increased the retained capacity in the Q11 replay by 497,664 bytes. The half chunk avoids that increase. Stopping fourfold growth at 64 saved only 1,044,480 copy bytes on Q8 compared with 4,386,816 at 256.

The mixed numeric table and the pairs already have separate reservations. While the local table is active there are no partitioned numeric rows to charge. Once it starts writing numeric partitions, the capacity survives each drain. Compare that capacity once with the existing numeric reservation and grow only by a positive difference. The change leaves the timing of charges for nonempty numeric growth intact.

## Results

A separate diagnostic build of `161fdb1` saved pairs by batch and local run array after adjacent repeats. All group keys were valid. A single thread replayed each trace with the same worker assignment and order on all versions. The controlled change here is the first chunk growth policy. Counts exclude the mixed numeric side, descriptor array of runs, input generation and final drop. Bytes are capacities requested through the shell allocator, excluding any internal size class rounding or retained mappings. Copies count occupied data moved for growth, including directories. Compaction writes are separate.

| Query | Pairs pushed | Calls to turn before / after | Allocations before / after | Allocated bytes before / after | Copies before / after | Bytes copied before / after | Live bytes at handoff in both |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 22,146,809 | 42,104 / 35,576 | 48,263 / 41,735 | 377,101,952 / 372,715,136 | 21,391 / 14,863 | 27,190,080 / 22,803,264 | 277,232,448 |
| 9 | 22,146,809 | 42,178 / 35,650 | 48,527 / 41,999 | 378,669,952 / 374,283,136 | 21,581 / 15,053 | 27,226,560 / 22,839,744 | 278,043,072 |
| 10 | 1,429,583 | 17,288 / 11,528 | 17,298 / 11,538 | 47,193,024 / 43,322,304 | 15,358 / 9,598 | 23,488,512 / 19,617,792 | 23,704,512 |
| 11 | 1,429,613 | 18,404 / 12,260 | 18,457 / 12,313 | 49,894,368 / 45,765,600 | 16,303 / 10,159 | 24,569,856 / 20,441,088 | 25,324,512 |
| 13 | 10,948,602 | 28,826 / 23,066 | 32,254 / 26,494 | 228,766,464 / 224,895,744 | 16,868 / 11,108 | 23,645,568 / 19,774,848 | 142,206,336 |

For these successful writes the joint and candidate runs made one grow per allocation for the allocated bytes. Each partial release matched one deallocation in these traces. The allocator moved every earlier-version reallocation, so `c69eb42` had the same allocation and copy counts and bytes as the joint version. The reservation counts differ. Q9 models the earlier batch delta for pairs in isolation. Its earlier grow count includes zero deltas. The last column is the observed number of calls to `take_local` with a parent and one bounded child.

| Query | Earlier grows | Joint / candidate partial releases | Bytes released before handoff | Earlier / joint / candidate budget calls |
| --- | ---: | ---: | ---: | ---: |
| 8 | 35,421 | 23,588 / 17,060 | 99,869,504 / 95,482,688 | 70,842 / 96,526 / 83,470 |
| 9 | 27,257 | 23,789 / 17,261 | 100,626,880 / 96,240,064 | 54,514 / 97,054 / 83,998 |
| 10 | 12,609 | 15,358 / 9,598 | 23,488,512 / 19,617,792 | 25,218 / 34,596 / 23,076 |
| 11 | 13,483 | 16,303 / 10,159 | 24,569,856 / 20,441,088 | 26,966 / 36,914 / 24,626 |
| 13 | 20,123 | 18,788 / 13,028 | 86,560,128 / 82,689,408 | 40,246 / 64,508 / 52,988 |

A second control held joint run growth fixed and included the mixed numeric `grow(0)` for batches that started in local mode. Tracking group cardinality per worker found 27,228 such batches out of 27,257 in Q9. Removing only those calls reduced parent and child calls from 151,510 to 97,054 with the same 378,669,952 bytes reserved on each account. This excludes numeric table charges and the 29 batches that started in partitioned mode. The worker split can vary between executions.

Replaying the [scatter probe from note 215](215-grouped-distinct-scatter.md) under Callgrind gave 7,733,384 instructions on both builds with room already available. Growing from empty went from 10,815,448 to 9,565,270 and the nullable case from 16,165,903 to 14,842,619. The peaks on those specific inputs were unchanged. A shorter input exposes the cost of the larger steps. One worker scattering 6,144 different users with group ID modulo 9,040 across 64 runs retained 99,840 bytes before and 196,608 after. The respective peaks were 101,376 and 197,376 bytes. With 16,384 pairs both versions retained 285,696 bytes. See `cg/` and `short.log` for the separate instruction and capacity probes.

## Q13 peak coverage

The earlier diagnostics recorded 189,393,872 and 220,826,976 peak bytes. At the end of the pair probe, before dropping the input, each of the 64 partitions had identical live vector capacities across all three replays. Summing the first 40 probes in fixed reverse partition order models 40 concurrent owners. The pair buckets occupied 41,943,040 bytes. Split vectors including their headers held another 30,684,748 bytes, run ends 9,600 and the tally 102,400. The earlier code charged only the buckets at this point and charged split payloads after clearing the runs. The joint version and candidate charged all 72,739,788 bytes while retaining the input. The extra 30,796,748 bytes of coverage are close to the historical peak difference. This sum does not measure simultaneous execution, other operators, allocator overhead or RSS. No probe charge was removed.

## Checks

The planner library passed 523 tests including the one-byte-short growth failure, fallback at the exact limit, nullable pairs, cancellation with grown buffers, concurrent overlapping claims and the mixed transition through flush and reuse. In a single-codegen-unit optimized planner object the narrow and mixed buffers and the mixed fold still inline the scatter. Linked ThinLTO code can differ.

The debug shell reproduced the earlier Top 10 for all five queries. Increasing the limit returned identical complete results for Q8 through Q11. For Q13 the three pair replays agreed byte for byte on 6,019,102 group codes and their counts. The count histogram matched the earlier SQL export. Only the Top 10 strings were verified in the candidate shell. A separate 524,289-row input with nullable keys, users and numeric values matched independently calculated results on both paths at one and four threads.

## Reproduction

The original joint evidence is under `physical-expression-binding/target/querybrew/abcd/` in the sibling workspace. See `REPORT.md`, `client_total.md`, `validation/median.csv`, `instrument.log` and the perf.py profiles. The new local artifacts are in `partition-buffer-lifecycle/target/querybrew/b-segments/`. See `capture.py`, `link.log`, `prep.sh`, `replay.rs`, `run.sh`, `summary.log`, `trace2.py`, `noops.log` and `candidate.patch`. The probes use rustc 1.98.0 with the shell allocator, x86-64-v3 and a single optimized code generation unit. The controlled traces hold worker placement fixed and cannot measure contention.

For wall time, compare sequential release builds against both revisions in an exclusive window with QueryBrew `067d5d0` and the earlier read-only database. Use `cargo xtask bench --config <clickbench.json> default` with 40 threads, three warmups, ten samples, alternating order and per-query medians and IQRs. Repeat the warm perf.py profiles for Q8 through Q11 and Q13, inspect the linked scatter, check small inputs and budgets separately and compare full answers. Formal timing remains open.
