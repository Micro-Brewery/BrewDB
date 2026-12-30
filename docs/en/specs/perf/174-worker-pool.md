# 174. Overflow costs for bursts of small WorkerPool tasks

[中文](../../../zh/specs/perf/174-worker-pool.md) · English

## Reproduction

Use the [PR #6 driver](https://github.com/Micro-Brewery/BrewDB/pull/6) with Rust 1.98.1 release builds on the same Xeon Platinum 8168 VM. Restrict the process to CPUs 12–16 without pinning individual threads. Run the two versions sequentially, alternating their order, with three warmups and 15 samples each in fresh processes. In the pool tests the main thread continuously submits analytical parents. Each parent uses `spawn_local` to create a burst of nearly empty children, totaling 131,072 children. Timing includes parent work, notifications and shutdown. The suffix gives worker count × children per parent. Zero means direct global submission.

Relative to merge base `3e4f424c`, revision `23ef0218` took 26.2%, 12.4% and 18.8% longer for 1×128, 1×1024 and 4×128. A rerun of the same binaries measured 29.1%, 21.5% and 19.0% regressions.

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
