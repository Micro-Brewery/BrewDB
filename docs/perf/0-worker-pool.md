# 0. Overflow costs for bursts of small WorkerPool tasks

Moving the oldest 32 tasks when a local queue fills reduced elapsed time by 14.4% for four workers and 1024 children per parent in the extended benchmark, relative to per-item overflow. One worker with the same burst size still took longer than Crossbeam. The tables below keep the original measurements for each stage and driver separate.

## Reproduction

The measurements below predate the module move. [PR #6](https://github.com/Micro-Brewery/BrewDB/pull/6) reports the separate rerun of `8fc37887` against Crossbeam (`3e4f424c`) and the previous batch implementation (`e660b7d8`). Save `build.sh`, `compare.rs`, `pool.rs` and `run.py` from the PR under `target/querybrew/ownership/`. The build script prepares `target/querybrew/compare.rs` in a separate snapshot of each revision. It loads the moved private module with `#[path = "../../crates/brew-runtime/src/deque.rs"]` and resolves older paths in their respective snapshots. The pool driver uses the public `WorkerPool` API.

To reproduce the module move comparison, run these commands from the root of a checkout containing all three commits.

```bash
d=target/querybrew/ownership
bash "$d/build.sh" 3e4f424c old
bash "$d/build.sh" e660b7d8 current
bash "$d/build.sh" 8fc37887 final
python3 "$d/run.py" primary exact-old exact-current exact-final
python3 "$d/run.py" extended old current final
```

To compare per-item and batched overflow, save the previous binaries and samples separately, then use `d90713f6` for `current` and `decb670c` for `final`. The documentation commit `e660b7d8` produced the same hashes as `decb670c` for both drivers and the release library in the original builds.

## Initial comparison with Crossbeam

Use Rust 1.98.1 release builds on the same Xeon Platinum 8168 VM. Restrict the process to CPUs 12–16 without pinning individual threads. Run the two versions sequentially, alternating their order, with three warmups and 15 samples each in fresh processes. In the pool tests the main thread continuously submits analytical parents. Each parent uses `spawn_local` to create a burst of nearly empty children, totaling 131,072 children. Timing includes parent work, notifications and shutdown. The suffix gives worker count × children per parent. Zero means direct global submission.

Relative to the original merge base `3e4f424c`, revision `23ef0218` took 26.2%, 12.4% and 18.8% longer for 1×128, 1×1024 and 4×128. A rerun of the same binaries measured 29.1%, 21.5% and 19.0% regressions.

## Diagnosis

A separate counting build recorded 120,027 local overflows and 113,583 bulk transfers back from the global queue for 1×128. After 16 local tasks a forced global poll could refill up to 32 slots. With a steady stream of parents, this consumed space the next burst could have used. Raising capacity to 131,072 for diagnosis eliminated overflow. Uninstrumented builds in this experiment went from 206.3 to 158.0 ns. Preallocating global storage alone still took 205.0 ns. A ring that large would raise resident memory per worker substantially.

Each profile repeated one pool workload 30 times with the same release libraries. We ran `sudo perf stat` and `sudo perf record -F 1499 -e cycles:u --call-graph dwarf,4096` and inspected self costs with `perf report --no-children`. Global push and pop accounted for 9.86% and 4.37% of user cycle samples at 1×128. With four workers, push and the contended mutex path accounted for 11.64% and 4.94%. Even a single worker paid for enqueueing, refilling and popping again. Multiple workers also contended for the lock.

## Change and results

Revision `f88af952` keeps the 256 slots and polls every 16 local tasks. A forced poll takes only the head. A regular empty local pop still allows a bulk refill. A 1×128 counting run recorded 96,880 overflows and 87,554 bulk transfers. Each lease returns the worker's Arc at completion, retaining Drop as a cleanup fallback. Computing analytical queue depth from foreground depth minus interactive depth saves two shared atomic updates per analytical task. Concurrent changes can skew the two snapshot reads, so the difference saturates at zero.

Separately collected 1×128 user cycles fell from 2.208 billion to 1.900 billion against 1.823 billion on the base. Instructions rose from 1.680 billion to 1.880 billion. Independent uninstrumented measurements below show median ns/item [Q1, Q3]. Pair measures batched push/pop pairs. Steal measures one producer feeding the indicated number of thieves.

| Scenario | Base | Updated | Time change |
|---|---:|---:|---:|
| pair1 | 21.7 [21.4, 22.0] | 18.8 [18.7, 18.9] | -13.4% |
| pair128 | 18.9 [18.5, 19.2] | 14.8 [14.7, 14.8] | -21.6% |
| steal1 | 152.7 [140.8, 159.3] | 123.8 [117.9, 129.6] | -18.9% |
| steal4 | 295.0 [273.9, 307.4] | 202.9 [188.9, 211.3] | -31.2% |
| pool1x128 | 163.7 [162.3, 165.1] | 177.0 [176.5, 178.7] | +8.1% |
| pool1x1024 | 171.9 [157.9, 175.3] | 188.7 [166.5, 192.7] | +9.8% |
| pool4x128 | 402.3 [393.0, 411.7] | 345.3 [342.0, 354.2] | -14.2% |
| pool4x0 | 678.5 [674.7, 714.1] | 401.5 [376.3, 408.4] | -40.8% |

1×128 still regresses clearly. The quartile ranges overlap at 1×1024 and the magnitude varies. A 1×1024 sample still recorded 121,632 overflows because one burst exceeds ring capacity. We retained bounded local storage and immediate publication. These measurements do not cover SQL performance.

Local artifacts under `target/querybrew/` include `samples.tsv`, `retest/samples.tsv` and `final/samples.tsv` for the original run, repeat and updated code. The `diagnostic/` directory contains counting builds, variants, commands, raw perf data and reports.

## Publishing 32 tasks on overflow

At `decb670c` the owner moves the oldest 32 tasks only when all 256 slots are full. It locks the global analytical input buffer, reserves space and advances top with one CAS. Only the owner can change bottom, so a successful CAS grants the entire range exclusively. The owner moves the tasks in FIFO order, frees their slots and keeps the new task local. Unlocking publishes the batch. If a thief wins, a slot is still pinned or the logical index is exhausted, the new task goes directly to the global queue. Transfers remain inside the submission gate and do not increment task counts. After 16 consecutive local tasks the worker still polls globally, taking older work first, then resumes local LIFO. This changes the order of individual tasks within the same priority.

We rotated `3e4f424c`, `d90713f6` and the batched build with three warmups and 15 fresh-process samples per version. Tables give median ns/item [Q1, Q3]. The original driver reused both existing baseline binaries. A separate pool-only driver added bursts of 1, 8 and 1024. Compare versions within each driver. Prototypes moving 32, 64 and 128 items reduced 4×128 time by 7.4%, 6.9% and 7.4% relative to per-item overflow. The smallest batch achieved comparable gains with the fewest moves under the lock.

| Scenario | Crossbeam | Per item | Batched | vs per item | vs Crossbeam |
|---|---:|---:|---:|---:|---:|
| pair1 | 21.4 [21.3, 21.6] | 18.7 [18.6, 18.8] | 19.0 [18.7, 19.1] | +1.5% | -11.4% |
| pair128 | 18.6 [18.5, 18.8] | 14.8 [14.7, 15.0] | 15.0 [14.8, 15.1] | +0.9% | -19.4% |
| steal1 | 158.0 [153.3, 167.4] | 123.9 [116.3, 127.6] | 118.4 [115.7, 125.9] | -4.5% | -25.1% |
| steal4 | 298.8 [294.1, 308.7] | 204.8 [199.5, 210.0] | 202.9 [198.3, 207.5] | -1.0% | -32.1% |
| pool1x128 | 162.5 [161.3, 163.5] | 178.7 [177.5, 179.4] | 161.2 [160.5, 161.9] | -9.8% | -0.8% |
| pool1x1024 | 160.9 [152.9, 172.1] | 192.0 [172.8, 195.6] | 172.9 [164.8, 184.8] | -10.0% | +7.4% |
| pool4x128 | 400.4 [394.6, 408.9] | 348.2 [340.0, 356.7] | 321.5 [313.4, 324.6] | -7.7% | -19.7% |
| pool4x0 | 682.5 [668.4, 692.3] | 405.4 [395.7, 409.9] | 411.4 [392.1, 419.8] | +1.5% | -39.7% |

Separate pool-only results follow.

| Scenario | Crossbeam | Per item | Batched | vs per item | vs Crossbeam |
|---|---:|---:|---:|---:|---:|
| pool1x128 | 163.7 [162.5, 165.8] | 179.2 [178.0, 181.4] | 165.1 [163.8, 166.1] | -7.9% | +0.8% |
| pool1x1024 | 178.7 [164.0, 194.8] | 194.3 [183.1, 211.9] | 182.4 [169.7, 191.9] | -6.1% | +2.1% |
| pool4x128 | 417.1 [410.8, 423.8] | 409.8 [403.0, 411.8] | 371.8 [364.7, 379.4] | -9.3% | -10.9% |
| pool4x0 | 666.3 [655.9, 679.9] | 436.5 [433.3, 458.0] | 458.0 [453.6, 461.8] | +4.9% | -31.3% |
| pool1x1 | 1136.1 [1114.0, 1170.0] | 900.5 [867.5, 946.6] | 916.7 [906.5, 937.6] | +1.8% | -19.3% |
| pool1x8 | 329.1 [317.0, 344.3] | 276.6 [261.9, 292.1] | 283.9 [267.4, 289.9] | +2.7% | -13.7% |
| pool4x1 | 1154.2 [1139.2, 1184.9] | 1058.2 [1047.5, 1064.2] | 1058.5 [1048.2, 1073.7] | +0.0% | -8.3% |
| pool4x8 | 469.7 [466.4, 473.1] | 426.4 [423.2, 430.0] | 427.6 [425.1, 430.4] | +0.3% | -8.9% |
| pool4x1024 | 384.5 [380.1, 391.0] | 410.2 [405.1, 414.8] | 351.3 [346.7, 353.3] | -14.4% | -8.6% |

Large bursts benefit consistently, though 1×1024 still regresses against Crossbeam. Low-fanout quartile ranges overlap. Direct global submissions took 1.5% and 4.9% longer despite never using the overflow path. The measurements do not attribute these differences directly to migration.

Separate perf runs repeated each scenario 15 times with the same release libraries. At 4×1024, the contended mutex path fell from 5.76% to 0.13% of self cycle samples. Context switches fell from 8651 to 2233. Aggregate user cycles rose from 7.310 to 8.987 billion as instructions fell from 989 to 923 million. Lower elapsed time still cost more CPU cycles.

There is no additional resident ring or staging array. Global storage can grow under the lock, and each transfer holds it for 32 moves. GNU time measured median peak process RSS over five separate processes per scenario. In Crossbeam, per-item and batched order, 1×1024 used 2560/5120/5440 KiB, 4×1024 used 2240/4480/4800 KiB and 4×128 used 2240/3840/3200 KiB. These totals include the allocator and the rest of the process.

Local `target/querybrew/batch/` contains `all.tsv`, `exact.tsv`, `primary.tsv`, `extended.tsv`, `memory-final.tsv`, `profile-*.stat`, `profile-*.data`, `profile-*.report`, build scripts and binary digests.
