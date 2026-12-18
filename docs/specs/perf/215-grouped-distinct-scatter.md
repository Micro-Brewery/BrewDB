# 215. Grouped DISTINCT scatter and validity growth

## The problem

ClickBench Q8 and Q9 both regressed in all eight paired comparisons of
`c69eb427956b182e1f72e501b5a0692b0221b322` and
`f83322948b91489bec1614a60353bc099815f38a`. The medians of the paired
changes were +8.97% and +5.76%. These are the earlier joint measurements
on polars02. The input has 99,997,497 rows. Both queries group by RegionID
and count distinct users. Q9 adds three numeric aggregates.

The earlier warm cycles profiles showed `scatter_seeded` and `Run::turn`.
A sample share can move when the compiler changes which function contains
the code. In the earlier release disassembly, the base inlined the common
scatter into the caller. The joint binary called a function containing
fallible validity allocation even for a valid group. Both layouts put
`tail` and `validity` first in a 112-byte run. See also [the earlier field
order experiment](214-distinct-pair-run-layout.md).

## Separating row work from growth

One diagnostic execution of each original TopN query with 40 threads on
`f833229` counted 27,257 batches. Q8 used the narrow exchange. Q9 used
the mixed exchange, including 27,194 batches in `fold_runs`. Both pushed
22,146,809 pairs after dropping adjacent repeats. Neither wrote a validity
flag. Over 99.8% of pushes already had space.

| Work inside the runs | Q8 | Q9 |
| --- | ---: | ---: |
| Valid pushes with room | 22,103,490 | 22,103,350 |
| First chunk allocations including replacements | 20,736 | 20,736 |
| Bytes copied growing the first chunk | 28,200,960 | 28,200,960 |
| Further chunk allocations | 20,275 | 20,418 |
| Directory allocations including replacements | 5,814 | 6,010 |
| Compactions with temporary buckets | 2,308 | 2,305 |
| Reservation grows | 49,133 | 49,469 |
| Partial releases before handoff | 24,250 | 24,443 |
| Bytes held by 2,304 runs at probe | 278,124,672 | 279,919,488 |

For these successful, all-valid inputs each allocation requires one grow.
Each replacement with an old allocation and each compaction gives bytes
back once. Subtracting the bytes returned from the allocated capacity
gave the sum of reservations measured at the 64 probes. This excludes
other operator state and the eventual release on drop. Worker assignment
can change the per-run sizes between executions.

## The change

Keep `Run::push` small by moving validity writes to a separate
`#[inline(never)]` method. The check still looks at the run as well as
the current row. A previous batch may have introduced a null. A turn can
compact before the first null, so materialization uses the surviving row
count. A failed validity reservation still returns before publishing the
record. Capacity, charging before allocation, temporary overlap, ownership
and release all stay unchanged.

In an optimized single codegen unit build of the physical planner, the
narrow buffer, mixed buffer and mixed fold called `scatter_seeded` before
the change. Afterwards the compiler inlined the scatter and left calls
to `turn` and `push_validity` on their respective branches. The layout
remained 112 bytes with alignment 8. The larger caller bodies may affect
instruction cache behavior. The linked ThinLTO build can make different
inlining decisions.

## Results

Callgrind counted user instructions inside eight scatter loops of 16,384
pairs each. Each loop used 64 new runs, user IDs 0 through 16,383 and
group IDs modulo 9,040. The first case filled each run with 513 records
before collection, leaving room for all pushes. The second started empty.
The third started empty and set every hundredth group to NULL. The first
two use the adjacent repeat check. The third calls scatter directly.

| Input | Instructions before | After | Tracked peak bytes in both builds |
| --- | ---: | ---: | ---: |
| Capacity available | 11,927,688 | 7,733,384 | 792,576 |
| Grow from empty | 15,009,744 | 10,815,448 | 288,768 |
| Nullable | 17,436,799 | 16,165,903 | 320,544 |

Growth added 3,082,056 and 3,082,064 instructions respectively. In the
growth case the self counts for `turn` (280,800), `Memory::take_local`
(286,200), `Reservation::grow` (49,608), `Reservation::shrink` (59,472)
and the copy routine (279,656) were unchanged. This isolates a saving
in the scatter loop with no change to the growth policy. The nullable
case executed more conditional branches (1,852,703 to 1,895,311).
The single-thread probe uses the system allocator and excludes input
generation and final drop. It cannot measure allocator or budget
contention in the parallel shell.

Both original TopN results matched the ten rows from the earlier base.
Raising the limit to 10,000 kept the same exchanges in all 27,257 batches
and matched all 9,040 groups in each reference result, including averages.
The candidate still pushed 22,146,809 pairs without writing validity in
each query. Q8 used 2,368 runs and Q9 used 2,240, with 49,956 and 48,549
grows and 25,023 and 23,790 partial releases respectively. All 27,257
mixed batches used the local fold this time. The differing distribution
of work is why the controlled probe fixes the input to each run.

A separate 524,289-row case checked both paths with NULL and zero keys,
NULL users and nullable numeric inputs against independently calculated
answers at one and four threads. Each single-thread query compacted 116
times. The unit test for a first null after compaction denies validity
growth one byte below the required temporary peak and retries at the
exact limit.

## Reproduction and remaining checks

The original joint run in the physical-expression-binding workspace
under `target/querybrew/abc/` has `REPORT.md`, `binaries`, `clickbench.json`,
`client_total.md` with per-run medians and IQRs, and the perf.py reports.
Use QueryBrew `067d5d0d118c55ad1df0fd26a8cac583e390f1e5` and the same
read-only database. Local diagnostic artifacts in the
partition-buffer-lifecycle workspace are in
`target/querybrew/distinct-b/`. The counter builds use `instrument.py`
and `count.sh`. See `counts.log`, `groups.log` and `answers-after.log`.
The standalone probe uses `probe.sh` and `probe.rs` with
rustc 1.98.0, opt-level 3, x86-64-v3 and Valgrind 3.22.0. The optimized
planner objects and disassembly come from `asm.py`.

Wall time remains unmeasured for this change. In the exclusive window,
compare sequential release builds against both prior revisions with
`cargo xtask bench --config <clickbench.json> default`, alternating order
with 40 threads, three warmups and ten measured samples. Check Q8, Q9,
Q10, Q11 and Q13, repeat the warm perf.py profiles, inspect the linked
scatter and compare answers and memory peaks. The instruction counts
alone cannot establish recovery of the reported elapsed time.
