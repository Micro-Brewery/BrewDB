# 6. Ledger observability, durability and request cost

## Native fencing update

Keep OWNER on the connection and release paths. SlateDB's writer epoch, WAL fencing and durability acknowledgement protect publication. The adapter checks the local native close notification during ordinary operations. A former writer may still answer reads until it observes the fence. Redirect traffic before serving requests from the successor. The [handoff contract](../en/design/ledger-txn.md) covers this interval.

### Results

- Matched serial MinIO get latency fell from 2,013 to 10.64 µs at p50. Across the three measured windows, HTTP attempts fell from 900 to zero. Snapshot-plus-get fell from 4,036 to 20.56 µs. An additional 30,000 warm gets used zero HTTP attempts. These tiny, cached workloads do not measure cold SST access.
- Serial conditional put dropped from four attempts to one per operation. Median latency stayed near 101 ms with the same 100 ms WAL flush interval. Startup, explicit takeover, release and background maintenance still use storage. The delayed snapshot run included one HTTP attempt and no filesystem HEAD. Counters are window totals and do not identify the initiator. The controlled publication test counts accesses to the OWNER key directly.
- SIGKILL recovery including first read took a median 27.09 ms locally and 96.79 ms on MinIO. The old reader's eventual rejection is verified outside the timed takeover window. Detection has no fixed deadline. The benchmark's 15-second timeout is a test guard.

### Follow-up method

The same host, release settings, affinity, datasets and [driver](../../crates/brew-ledger-slate/examples/ledger_bench.rs) protocol as the original study were used for 103 additional windows. Artifacts are under `target/querybrew/ledger/fence/`. The new binary SHA-256 is `757bd128f1767d793db0bac990538bf04829679367755de0b7c3fa387604db54`. The two prior binaries were reused. Base denotes the merge base, before denotes the instrumented PR at `c09f00cf` with admission checks, on and off denote the revised implementation with metrics enabled and disabled. The revised driver drops the obsolete verification column. It waits for native invalidation only after measuring the takeover. Compare identical modes across implementations.

Matched runs rotate the order over three rounds. Get uses the original matched settings below. Scan and snapshot use 40 iterations with two warmups. Put uses five iterations with one warmup. Delay trials use 40 iterations with two warmups through the same relay. Matrix tests use 100 warmups for get, one for conflict and lifecycle checks, zero for recovery. Each cell shows median [Q1, Q3] when repeated. The final column sums all measured HTTP attempts and filesystem HEAD calls across rounds. A dash indicates an unregistered counter.

| Workload | Variant | Runs × operations | Ops/s | p50 µs | Median p99 µs | HTTP / HEAD |
|---|---|---:|---:|---:|---:|---:|
| matched local get ×1 | base | 3 × 30000 | 262,467.16 [258,646.20, 264,543.16] | 3.33 [3.27, 3.34] | 9.90 | 0 / – |
| matched local get ×1 | before | 3 × 30000 | 250,242.57 [243,730.50, 250,456.77] | 3.49 [3.46, 3.60] | 10.66 | 0 / 0 |
| matched local get ×1 | on | 3 × 30000 | 246,224.02 [246,094.20, 249,979.27] | 3.54 [3.49, 3.57] | 10.65 | 0 / 0 |
| matched local get ×1 | off | 3 × 30000 | 250,158.37 [248,789.50, 252,275.53] | 3.40 [3.37, 3.45] | 10.28 | 0 / – |
| matched local get ×8 | base | 3 × 40000 | 189,619.17 [183,527.80, 191,540.21] | 36.41 [36.40, 36.85] | 127.57 | 0 / – |
| matched local get ×8 | before | 3 × 40000 | 172,318.43 [171,554.05, 174,235.86] | 40.07 [40.06, 40.35] | 128.34 | 0 / 0 |
| matched local get ×8 | on | 3 × 40000 | 176,597.65 [175,940.14, 179,689.70] | 38.61 [38.25, 39.06] | 127.39 | 0 / 0 |
| matched local get ×8 | off | 3 × 40000 | 182,119.99 [176,049.70, 182,397.40] | 38.77 [38.41, 38.93] | 120.70 | 0 / – |
| matched s3 get ×1 | base | 3 × 300 | 527.32 [498.26, 537.19] | 1,974.18 [1,876.99, 2,058.75] | 2,423.62 | 900 / – |
| matched s3 get ×1 | before | 3 × 300 | 499.59 [486.80, 513.81] | 2,013.15 [2,000.56, 2,063.98] | 2,220.65 | 900 / 900 |
| matched s3 get ×1 | on | 3 × 300 | 79,130.87 [76,701.29, 79,366.98] | 10.64 [10.60, 10.72] | 33.41 | 0 / 0 |
| matched s3 get ×1 | off | 3 × 300 | 82,670.71 [82,430.73, 84,113.66] | 10.26 [10.16, 10.28] | 28.88 | 0 / – |
| matched s3 get ×8 | base | 3 × 800 | 7,998.70 [7,914.60, 8,429.63] | 906.54 [873.88, 916.21] | 1,733.42 | 2400 / – |
| matched s3 get ×8 | before | 3 × 800 | 7,933.40 [7,551.41, 8,096.79] | 912.90 [889.06, 941.98] | 3,291.83 | 2400 / 2400 |
| matched s3 get ×8 | on | 3 × 800 | 68,435.03 [67,000.36, 70,754.36] | 108.11 [102.63, 108.75] | 233.67 | 0 / 0 |
| matched s3 get ×8 | off | 3 × 800 | 73,580.78 [73,423.09, 73,706.26] | 107.78 [107.25, 109.45] | 195.27 | 0 / – |
| matched s3 scan ×1 | before | 3 × 40 | 279.22 [264.52, 301.51] | 3,800.11 [3,383.20, 3,903.12] | 4,356.81 | 240 / 240 |
| matched s3 scan ×1 | on | 3 × 40 | 7,565.11 [6,905.91, 7,678.81] | 119.41 [116.71, 126.09] | 219.46 | 0 / 0 |
| matched s3 snapshot ×1 | before | 3 × 40 | 244.74 [242.03, 260.04] | 4,035.60 [3,866.73, 4,080.45] | 4,728.14 | 240 / 240 |
| matched s3 snapshot ×1 | on | 3 × 40 | 33,289.22 [33,115.20, 36,203.31] | 20.56 [20.25, 20.57] | 92.25 | 0 / 0 |
| matched s3 put ×1 | before | 3 × 5 | 9.91 [9.90, 9.93] | 101,097.15 [100,843.14, 101,216.46] | 101,593.20 | 60 / 45 |
| matched s3 put ×1 | on | 3 × 5 | 9.89 [9.89, 9.90] | 101,067.45 [100,975.45, 101,085.11] | 102,042.27 | 15 / 0 |
| matrix local get ×1 | on | 1 × 30000 | 243,846.82 | 3.54 | 10.97 | 0 / 0 |
| matrix local conflict ×8 | on | 1 × 32 | 63.24 | 101,875.44 | 200,172.26 | 0 / 0 |
| matrix local reopen ×1 | on | 1 × 3 | 35.74 | 27,440.25 | 29,812.76 | 0 / 148 |
| matrix local recover ×1 | on | 3 × 1 | 36.92 [36.71, 36.94] | 27,085.93 [27,069.45, 27,244.29] | 27,085.93 | 0 / 77 |
| matrix s3 get ×1 | on | 1 × 30000 | 245,108.52 | 3.49 | 10.82 | 0 / 0 |
| matrix s3 conflict ×8 | on | 1 × 32 | 28.81 | 302,975.60 | 304,207.03 | 13 / 0 |
| matrix s3 reopen ×1 | on | 1 × 3 | 9.57 | 105,263.82 | 107,765.11 | 184 / 38 |
| matrix s3 takeover ×1 | on | 1 × 3 | 9.81 | 105,792.21 | 107,607.86 | 179 / 34 |
| matrix s3 recover ×1 | on | 3 × 1 | 10.33 [10.20, 10.61] | 96,785.78 [94,316.32, 98,085.17] | 96,785.78 | 171 / 42 |
| delay0 s3 get ×1 | before | 3 × 40 | 355.41 [350.24, 386.43] | 2,802.23 [2,588.45, 2,879.81] | 3,100.80 | 120 / 120 |
| delay0 s3 get ×1 | on | 3 × 40 | 53,883.01 [53,825.94, 54,135.00] | 10.74 [10.58, 10.79] | 71.62 | 0 / 0 |
| delay0 s3 snapshot ×1 | before | 3 × 40 | 184.64 [179.27, 213.62] | 5,523.36 [4,743.35, 5,615.28] | 6,340.87 | 240 / 240 |
| delay0 s3 snapshot ×1 | on | 3 × 40 | 33,719.79 [32,693.67, 34,853.61] | 20.69 [20.53, 20.89] | 91.67 | 0 / 0 |
| delay0.005 s3 get ×1 | before | 3 × 40 | 121.31 [120.69, 121.61] | 8,098.04 [8,086.01, 8,191.88] | 9,186.54 | 130 / 120 |
| delay0.005 s3 get ×1 | on | 3 × 40 | 53,536.99 [52,907.88, 75,168.28] | 10.41 [8.20, 10.45] | 69.06 | 0 / 0 |
| delay0.005 s3 snapshot ×1 | before | 3 × 40 | 60.61 [60.61, 61.28] | 16,445.90 [16,265.41, 16,497.55] | 16,885.83 | 243 / 240 |
| delay0.005 s3 snapshot ×1 | on | 3 × 40 | 33,611.75 [33,601.10, 33,677.75] | 20.25 [20.06, 20.27] | 94.30 | 1 / 0 |

## Original measurements before the fencing change

The remaining sections preserve the initial PR comparison at [c09f00cf](https://github.com/Micro-Brewery/BrewDB/tree/c09f00cffcc43cf664fe2fa4885c6e13363c7ac1). They describe the earlier per-operation ownership check and its timing column. Use the driver at that revision to reproduce these historical results.

The initial study used opt-in per-backend measurement. A cached point lookup on the dedicated MinIO mount still issued one OWNER HEAD per operation. A fresh snapshot followed by one read required two. This motivated the follow-up above.

- With a loopback relay, adding 5 ms per response read moved the median serial point lookup from 2.18 to 8.28 ms and snapshot-plus-get from 5.44 to 16.64 ms. Background work also appeared in the window. A relay can split a response across reads, so this is a sensitivity experiment.
- A serial conditional put (begin, read, compare, commit) took about 101 ms on both ext4 and MinIO. The default SlateDB flush interval was 100 ms. On MinIO the mean per operation included 6.13 ms verifying ownership and 94.53 ms awaiting durability. The workload sent four HTTP attempts per put including three HEAD operations. At eight clients it sent 100 attempts for 32 puts in each observed run, consistent with sharing WAL writes. These ratios include maintenance.
- For one 128-byte value, serial puts published 583 payload bytes (4.55×). A batch of 1,000 new values on MinIO averaged 312,952 bytes (2.44×). This measures the short-window filesystem payload, excluding protocol framing, storage replication and later compaction. The two transactions also have different read sets.
- After killing the seeding writer, the median time to open and read the first record was 24.95 ms locally and 96.99 ms with explicit MinIO takeover. Every recovery verified the revision against the durable decision. These are small databases with one acknowledged batch. The test excludes process startup, filesystem construction, remote capability probes and decision lookup. It covers neither power loss nor a production cloud.
- Longer single-client point reads lost 19.4% on MemoryLedger and 4.0% on local Slate when enabling metrics. Local Slate already lost about 4% from base to disabled. The eight-client MemoryLedger result varied with contention. Preserve the shared atomic histogram and quantify end-to-end cost on real catalog workloads before introducing sharding.

## Setup and reproduction

Linux x86-64, Xeon Platinum 8168, Rust 1.98.1, default release profile, Tokio eight workers pinned as a process to logical CPUs 8–15. Local temporary storage was ext4. The MinIO container used image ID `c99324820712` on the same host with a disposable bucket. Each child created a dedicated prefix. No other benchmark child ran concurrently. The machine was shared. All 283 measurement windows completed. Raw CSV, driver scripts, process counters, binaries and profiles are under the local ignored directory `target/querybrew/ledger/`.

The merge base was `c5e28075`. The candidate used the production sources of `fc19efb0` and the [original driver](https://github.com/Micro-Brewery/BrewDB/blob/c09f00cffcc43cf664fe2fa4885c6e13363c7ac1/crates/brew-ledger-slate/examples/ledger_bench.rs) with Git blob `6a1dbdd20e7c0aea463a956af628f0d641709cb9`. The subsequent extra checks on GC counters and registry composition are test-only. Binary SHA-256 values follow.

```text
base       e8c8b923d3b5091f39a49dc88d545fceb700459549bfb45e9553927932678cc6
candidate  687f81c5ef3d0eacb30096732f0898b4613b006b8fcc035b52437773a8a72415
```

Use a fresh worktree at the merge base. Copy the driver to the same relative path with the initialization blocks stripped. Use the candidate driver unchanged for both candidate modes. Set the S3 test environment as for the [roadmap](../en/roadmap.md). The driver writes persistent test objects. Use only disposable storage.

```sh
ex=crates/brew-ledger-slate/examples/ledger_bench.rs
git worktree add --detach target/ledger-base c5e28075
mkdir -p target/ledger-base/crates/brew-ledger-slate/examples
sed '/BEGIN METRICS/,/END METRICS/d' "$ex" > "target/ledger-base/$ex"
(cd target/ledger-base && cargo build --release --locked -p brew-ledger-slate --features s3 --example ledger_bench)
cargo build --release --locked -p brew-ledger-slate --features s3 --example ledger_bench
# backend workload concurrency iterations-per-client warmups-per-client mode
/usr/bin/time -f '%U,%S,%M' taskset -c 8-15 target/release/examples/ledger_bench s3 get 8 100 20 on
```

Each database starts with 64 keys holding 128 bytes each. Point reads cycle through the keys. Scans request the first 32 rows. Writes update one key per client. Conflict workers target one key. Batches insert fresh keys. Mixed traffic has one put per 20 operations per client. The RAM Slate mount uses the ownership protocol of a remote mount. MemoryLedger is the in-memory contract reference. Every timed run excludes seeding and warmup. Operation throughput includes task launch and joins. Individual latencies use nearest ranks. Reopen and takeover measure only open through first successful get. The driver subsequently checks the prior decision and rejects reads by the previous active writer on takeover.

For crash recovery, set `LEDGER_BENCH_ROOT` to an empty temporary directory or unique object prefix. Start `prepare 1 1 0 on`, wait for READY, issue SIGKILL and wait for process exit. Invoke `recover 1 1 0 on` with the same backend and root. Use three fresh roots per backend. For delay trials proxy the endpoint through a loopback TCP relay. Copy client data immediately and sleep 0 or 5 ms before forwarding each server read of up to 65,536 bytes. Run three trials each, 2 warmups, 40 iterations for reads and 5 for puts.

## Matched runs

Each cell is median ops/s [Q1, Q3] across independent processes, with inclusive linear interpolation. Delta compares enabled to disabled. Rotate the three variants in each round. Keep short and longer trials separate. WAL scheduling made local concurrent puts bimodal even in the longer run. In all three variants some runs took roughly one flush interval per operation and others about three. The longer enabled runs had roughly 100 ms of durability wait per operation in both modes. The remaining delay can include publication barriers and scheduling. The measurements do not isolate a cause or support a stable speedup.

Three rounds. For get at concurrency 1 and 8 use 30,000/50 and 5,000/20 iterations/warmups per worker respectively. S3 uses 300/50 and 100/20. Put uses 4/1 on Slate and 100/1 on MemoryLedger.

| Workload | Base | Disabled | Enabled | Delta |
|---|---:|---:|---:|---:|
| memory get ×1 | 2,051,545.5 [1,980,274.6, 2,432,380.2] | 1,932,197.8 [1,891,690.5, 1,943,522.5] | 1,617,288.4 [1,592,058.8, 1,847,088.9] | -16.3% |
| memory get ×8 | 1,879,779.6 [1,735,312.9, 2,032,547.5] | 1,925,545.3 [1,799,664.9, 2,011,934.1] | 2,124,578.6 [1,787,540.5, 2,253,532.6] | +10.3% |
| memory put ×8 | 57,690.1 [55,827.4, 95,592.1] | 83,446.4 [66,825.6, 94,109.7] | 51,055.1 [50,671.4, 65,102.6] | -38.8% |
| ram get ×1 | 216,961.3 [216,854.3, 219,112.5] | 205,687.4 [190,536.4, 206,182.3] | 202,148.0 [201,810.5, 202,833.7] | -1.7% |
| ram get ×8 | 157,694.8 [156,474.9, 157,947.3] | 152,527.6 [151,929.9, 152,665.4] | 139,083.8 [137,003.6, 141,006.8] | -8.8% |
| ram put ×8 | 26.4 [26.3, 44.7] | 28.7 [22.7, 45.9] | 26.4 [26.4, 27.6] | -8.1% |
| local get ×1 | 262,814.9 [262,061.6, 268,353.7] | 252,155.6 [248,139.8, 253,655.5] | 236,579.8 [233,864.5, 242,121.9] | -6.2% |
| local get ×8 | 201,360.2 [183,485.7, 201,958.3] | 190,896.5 [186,821.3, 194,221.8] | 183,810.9 [173,812.4, 185,164.5] | -3.7% |
| local put ×8 | 63.0 [44.7, 63.2] | 28.8 [28.8, 28.8] | 63.4 [63.4, 63.5] | +120.5% |
| s3 get ×1 | 498.2 [495.6, 568.8] | 485.4 [481.9, 490.6] | 490.6 [481.8, 495.8] | +1.1% |
| s3 get ×8 | 8,192.7 [8,015.1, 8,344.2] | 8,742.0 [8,567.7, 9,021.3] | 8,590.6 [8,150.5, 9,277.8] | -1.7% |
| s3 put ×8 | 79.2 [79.1, 79.2] | 78.9 [78.9, 79.1] | 79.5 [79.4, 79.6] | +0.7% |

Six rounds in all permutations. Use 300,000/5,000 and 40,000/1,000 for MemoryLedger get, 500/10 for MemoryLedger put, 50,000/2,000 for local get and 6/2 for local put.

| Workload | Base | Disabled | Enabled | Delta |
|---|---:|---:|---:|---:|
| memory get ×1 | 3,813,296.5 [3,800,338.7, 3,840,077.7] | 3,765,522.2 [3,720,569.8, 3,854,124.3] | 3,034,668.6 [2,976,987.4, 3,081,347.2] | -19.4% |
| memory get ×8 | 2,706,407.2 [2,666,602.5, 2,716,174.3] | 2,680,998.3 [2,650,746.7, 2,692,538.7] | 2,889,241.7 [2,825,687.8, 2,925,810.5] | +7.8% |
| memory put ×8 | 52,598.5 [51,161.7, 57,428.4] | 52,407.0 [51,914.8, 60,966.1] | 47,266.9 [45,444.1, 51,655.0] | -9.8% |
| local get ×1 | 285,620.7 [284,089.8, 286,926.5] | 274,063.6 [270,688.3, 274,980.0] | 263,225.5 [261,640.5, 265,315.1] | -4.0% |
| local put ×8 | 67.7 [29.6, 67.8] | 67.8 [67.7, 67.9] | 47.9 [27.9, 67.8] | -29.4% |

Three additional local put rounds at 24/3 per client.

| Workload | Base | Disabled | Enabled | Delta |
|---|---:|---:|---:|---:|
| local put ×8 | 26.7 [26.5, 51.3] | 75.7 [51.0, 75.7] | 75.9 [51.3, 75.9] | +0.2% |

## CPU profile

On a separate MemoryLedger get run (8 clients, 120,000 operations and 3,000 warmups per client), process-wide perf stat measured 1.70 / 1.72 / 2.56 billion user cycles and 1.72 / 1.79 / 2.17 billion user instructions for base / disabled / enabled. Unprivileged perf was denied. Host perf with elevated counter access launched the driver as the original user. A separate 999 Hz cycles:u sample attributed 19.83% of enabled samples to Histogram::record_n and 14.11% to the contended mutex path. Shared accounting consumes CPU even when lock scheduling masks the wall-clock cost. These profiles include startup and teardown.

## Enabled results

Rows give the median of each run statistic, without pooling distributions. Times are microseconds. The matrix adds one enabled process per case, except three independent crash recoveries. Matrix get uses four warmups per client and other non-recovery cases use one. Divide N by concurrency for measured iterations per worker. Recovery has one sample per run. Small N makes extreme quantiles maxima or near maxima. CPU seconds (sum of median user and system time) and peak RSS in MiB include setup and teardown of the client process. MinIO resources are excluded.

The seven per-operation columns are HTTP attempts, filesystem primitives, HEAD primitives, read bytes, written bytes, writer verification µs and durable wait µs. Scope is the measured window. Verification includes multiple ownership checks per logical workload. Zero read bytes can mean a cache hit with a metadata request. The counters cover successful payloads while attempts include retries. Failed conditional operations and background traffic can make HTTP and filesystem counts differ. Stage measurements truncate individual intervals to whole microseconds. Lost acknowledgements, physical power loss, SQL and full storage-lifecycle amplification are outside this benchmark.

| Backend, workload ×clients, phase | N | Ops/s | p50 / p95 / p99 / p99.9 | HTTP / FS / HEAD / read / write / verify / durable | Conflicts | CPU / RSS |
|---|---:|---:|---|---|---:|---:|
| memory get ×1 pairs | 30000 | 1617288.4 | 0.3 / 0.8 / 0.8 / 3.0 | 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 | 0 | 0.03 / 6.9 |
| memory get ×8 pairs | 40000 | 2124578.6 | 1.2 / 14.4 / 25.0 / 39.9 | 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 | 0 | 0.14 / 6.6 |
| memory put ×8 pairs | 800 | 51055.1 | 15.0 / 607.9 / 1055.5 / 1791.1 | 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 | 0 | 0.03 / 6.6 |
| ram get ×1 pairs | 30000 | 202148.0 | 4.4 / 6.1 / 13.5 / 24.9 | 0.00 / 1.00 / 1.00 / 0.00 / 0.00 / 0.14 / 0.00 | 0 | 0.17 / 12.8 |
| ram get ×8 pairs | 40000 | 139083.8 | 49.6 / 112.9 / 161.0 / 249.8 | 0.00 / 1.00 / 1.00 / 0.00 / 0.00 / 0.61 / 0.00 | 0 | 0.38 / 13.1 |
| ram put ×8 pairs | 32 | 26.4 | 303179.7 / 303925.1 / 401988.8 / 401988.8 | 0.00 / 3.44 / 3.00 / 0.00 / 471.81 / 28.47 / 100635.75 | 0 | 0.05 / 12.2 |
| local get ×1 pairs | 30000 | 236579.8 | 3.7 / 9.1 / 11.0 / 23.4 | 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 | 0 | 0.18 / 13.0 |
| local get ×8 pairs | 40000 | 183810.9 | 39.0 / 62.3 / 122.7 / 174.9 | 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 | 0 | 0.32 / 12.5 |
| local put ×8 pairs | 32 | 63.4 | 101240.1 / 200038.5 / 200042.8 / 200042.8 | 0.00 / 0.16 / 0.00 / 0.00 / 433.06 / 0.00 / 100335.84 | 0 | 0.07 / 12.2 |
| s3 get ×1 pairs | 300 | 490.6 | 2030.7 / 2224.5 / 2370.5 / 2501.6 | 1.00 / 1.00 / 1.00 / 0.00 / 0.00 / 1978.87 / 0.00 | 0 | 0.25 / 15.0 |
| s3 get ×8 pairs | 800 | 8590.6 | 860.0 / 1199.5 / 1529.6 / 1966.3 | 1.00 / 1.00 / 1.00 / 0.00 / 0.00 / 874.20 / 0.00 | 0 | 0.29 / 16.2 |
| s3 put ×8 pairs | 32 | 79.5 | 100736.0 / 101587.1 / 101683.0 / 101683.0 | 3.12 / 3.12 / 3.00 / 0.00 / 427.50 / 6192.31 / 93680.75 | 0 | 0.16 / 15.9 |
| memory get ×4 matrix | 40000 | 1673059.6 | 1.3 / 7.3 / 12.8 / 26.7 | 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 | 0 | 0.10 / 6.6 |
| memory get ×16 matrix | 40000 | 1676631.0 | 1.4 / 18.4 / 33.0 / 58.8 | 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 | 0 | 0.17 / 6.9 |
| memory get ×32 matrix | 40000 | 2038572.8 | 1.2 / 15.2 / 25.9 / 44.0 | 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 | 0 | 0.14 / 6.6 |
| memory get ×64 matrix | 40000 | 2166442.1 | 1.1 / 14.3 / 24.3 / 45.7 | 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 | 0 | 0.13 / 5.9 |
| memory scan ×8 matrix | 240 | 56953.0 | 22.8 / 723.3 / 1698.2 / 2009.2 | 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 | 0 | 0.00 / 6.2 |
| memory snapshot ×8 matrix | 320 | 814272.2 | 2.2 / 15.7 / 36.9 / 70.8 | 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 | 0 | 0.00 / 5.9 |
| memory mixed ×8 matrix | 480 | 378188.9 | 1.4 / 80.0 / 174.7 / 505.9 | 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 | 0 | 0.01 / 6.2 |
| memory conflict ×8 matrix | 32 | 37383.7 | 24.4 / 454.3 / 609.9 / 609.9 | 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 | 8 | 0.01 / 6.2 |
| memory batch10 ×8 matrix | 16 | 12768.2 | 67.4 / 1019.0 / 1019.0 / 1019.0 | 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 | 0 | 0.01 / 5.9 |
| memory batch100 ×8 matrix | 16 | 1322.3 | 4290.1 / 8390.2 / 8390.2 / 8390.2 | 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 | 0 | 0.02 / 8.1 |
| memory batch1000 ×8 matrix | 16 | 164.4 | 44267.6 / 77096.8 / 77096.8 / 77096.8 | 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 | 0 | 0.19 / 32.8 |
| memory put ×1 matrix | 5 | 35557.3 | 10.6 / 20.4 / 20.4 / 20.4 | 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 | 0 | 0.01 / 5.9 |
| ram get ×4 matrix | 40000 | 135546.5 | 24.1 / 64.8 / 90.9 / 164.1 | 0.00 / 1.00 / 1.00 / 0.00 / 0.00 / 0.50 / 0.00 | 0 | 0.39 / 12.2 |
| ram get ×16 matrix | 40000 | 140847.9 | 96.3 / 193.5 / 297.9 / 406.3 | 0.00 / 1.00 / 1.00 / 0.00 / 0.00 / 0.35 / 0.00 | 0 | 0.37 / 13.1 |
| ram get ×32 matrix | 40000 | 140749.4 | 193.7 / 375.8 / 657.2 / 845.1 | 0.00 / 1.00 / 1.00 / 0.00 / 0.00 / 0.39 / 0.00 | 0 | 0.38 / 13.8 |
| ram get ×64 matrix | 40000 | 127940.3 | 479.3 / 724.2 / 1228.1 / 1602.6 | 0.00 / 1.00 / 1.00 / 0.00 / 0.00 / 0.47 / 0.00 | 0 | 0.41 / 14.0 |
| ram scan ×8 matrix | 240 | 11140.1 | 714.3 / 951.4 / 1028.9 / 1094.8 | 0.00 / 2.00 / 2.00 / 0.00 / 0.00 / 6.46 / 0.00 | 0 | 0.05 / 12.5 |
| ram snapshot ×8 matrix | 320 | 25681.2 | 292.9 / 347.1 / 542.1 / 563.4 | 0.00 / 2.00 / 2.00 / 0.00 / 0.00 / 5.67 / 0.00 | 0 | 0.04 / 12.5 |
| ram mixed ×8 matrix | 480 | 237.2 | 162.6 / 102054.8 / 303943.9 / 304214.5 | 0.00 / 1.15 / 1.10 / 0.00 / 27.67 / 4.68 / 5020.34 | 0 | 0.05 / 12.5 |
| ram conflict ×8 matrix | 32 | 63.7 | 100885.8 / 199392.5 / 199445.1 / 199445.1 | 0.00 / 3.16 / 3.00 / 0.00 / 264.88 / 25.72 / 99652.06 | 27 | 0.04 / 12.2 |
| ram batch10 ×8 matrix | 16 | 53.1 | 101038.8 / 200001.3 / 200001.3 / 200001.3 | 0.00 / 2.19 / 2.00 / 0.00 / 3233.69 / 27.69 / 99735.62 | 0 | 0.04 / 12.8 |
| ram batch100 ×8 matrix | 16 | 31.6 | 203357.0 / 307090.0 / 307090.0 / 307090.0 | 0.00 / 2.31 / 2.00 / 0.00 / 31406.44 / 35.75 / 99767.31 | 0 | 0.10 / 18.4 |
| ram batch1000 ×8 matrix | 16 | 82.9 | 95138.4 / 97714.9 / 97714.9 / 97714.9 | 0.00 / 2.12 / 2.00 / 0.00 / 312915.25 / 29.88 / 73260.38 | 0 | 0.54 / 72.5 |
| ram put ×1 matrix | 5 | 9.9 | 100944.7 / 101914.5 / 101914.5 / 101914.5 | 0.00 / 4.00 / 3.00 / 0.00 / 583.00 / 29.20 / 100481.00 | 0 | 0.02 / 12.5 |
| ram reopen ×1 matrix | 5 | 503.1 | 1674.0 / 3298.3 / 3298.3 / 3298.3 | 0.00 / 81.20 / 52.20 / 5586.00 / 1026.00 / 3.40 / 0.00 | 0 | 0.05 / 13.1 |
| local get ×4 matrix | 40000 | 182610.4 | 19.6 / 33.7 / 57.8 / 125.9 | 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 | 0 | 0.32 / 12.5 |
| local get ×16 matrix | 40000 | 171429.0 | 81.5 / 161.4 / 228.0 / 292.8 | 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 | 0 | 0.34 / 12.8 |
| local get ×32 matrix | 40000 | 175651.8 | 160.9 / 263.5 / 567.0 / 685.0 | 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 | 0 | 0.33 / 13.4 |
| local get ×64 matrix | 40000 | 168676.8 | 326.0 / 595.0 / 1111.7 / 1626.8 | 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 | 0 | 0.34 / 13.6 |
| local scan ×8 matrix | 240 | 11019.3 | 555.6 / 1127.9 / 1270.2 / 1297.6 | 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.04 / 0.00 | 0 | 0.07 / 12.5 |
| local snapshot ×8 matrix | 320 | 29941.2 | 247.8 / 314.1 / 413.4 / 462.1 | 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.07 / 0.00 | 0 | 0.07 / 12.5 |
| local mixed ×8 matrix | 480 | 197.8 | 130.5 / 201650.7 / 302886.6 / 304173.0 | 0.00 / 0.06 / 0.00 / 0.00 / 29.15 / 0.00 / 5023.68 | 0 | 0.10 / 11.9 |
| local conflict ×8 matrix | 32 | 28.8 | 303195.7 / 304458.5 / 304506.1 / 304506.1 | 0.00 / 0.41 / 0.00 / 0.00 / 306.06 / 0.84 / 100276.56 | 26 | 0.08 / 12.5 |
| local batch10 ×8 matrix | 16 | 52.7 | 102162.1 / 201150.8 / 201150.8 / 201150.8 | 0.00 / 0.19 / 0.00 / 0.00 / 3233.62 / 0.00 / 100716.88 | 0 | 0.07 / 12.8 |
| local batch100 ×8 matrix | 16 | 31.6 | 203630.9 / 306491.7 / 306491.7 / 306491.7 | 0.00 / 0.31 / 0.00 / 0.00 / 31406.38 / 0.00 / 99362.50 | 0 | 0.14 / 16.9 |
| local batch1000 ×8 matrix | 16 | 82.4 | 95647.0 / 98315.0 / 98315.0 / 98315.0 | 0.00 / 0.12 / 0.00 / 0.00 / 312915.25 / 0.00 / 72202.00 | 0 | 0.60 / 49.8 |
| local put ×1 matrix | 5 | 9.9 | 100952.1 / 101018.7 / 101018.7 / 101018.7 | 0.00 / 1.00 / 0.00 / 0.00 / 583.00 / 4.60 / 100284.20 | 0 | 0.06 / 11.9 |
| local reopen ×1 matrix | 5 | 35.7 | 27942.6 / 29956.3 / 29956.3 / 29956.3 | 0.00 / 98.60 / 58.60 / 5560.00 / 1000.00 / 0.00 / 0.00 | 0 | 0.21 / 13.4 |
| local recover ×1 matrix | 1 | 40.1 | 24949.3 / 24949.3 / 24949.3 / 24949.3 | 0.00 / 62.00 / 27.00 / 20856.00 / 376.00 / 0.00 / 0.00 | 0 | 0.04 / 11.9 |
| s3 get ×4 matrix | 800 | 4177.4 | 870.5 / 1633.8 / 2481.4 / 3499.2 | 1.00 / 1.00 / 1.00 / 0.00 / 0.00 / 919.41 / 0.00 | 0 | 0.27 / 15.9 |
| s3 get ×16 matrix | 800 | 8311.6 | 1859.9 / 2429.9 / 3175.4 / 3691.2 | 1.00 / 1.00 / 1.00 / 0.00 / 0.00 / 794.88 / 0.00 | 0 | 0.28 / 16.2 |
| s3 get ×32 matrix | 800 | 10253.8 | 3088.1 / 3856.9 / 4732.6 / 5334.2 | 1.00 / 1.00 / 1.00 / 0.00 / 0.00 / 722.50 / 0.00 | 0 | 0.27 / 17.2 |
| s3 get ×64 matrix | 768 | 8878.7 | 7171.4 / 8655.2 / 9193.4 / 10375.9 | 1.00 / 1.00 / 1.00 / 0.00 / 0.00 / 1121.95 / 0.00 | 0 | 0.35 / 18.4 |
| s3 scan ×8 matrix | 240 | 3304.1 | 2070.3 / 4058.8 / 4855.5 / 4975.1 | 2.00 / 2.00 / 2.00 / 0.00 / 0.00 / 2158.03 / 0.00 | 0 | 0.24 / 15.9 |
| s3 snapshot ×8 matrix | 320 | 3555.4 | 2017.0 / 3777.7 / 5154.0 / 5256.0 | 2.00 / 2.00 / 2.00 / 0.00 / 0.00 / 2134.36 / 0.00 | 0 | 0.26 / 15.9 |
| s3 mixed ×8 matrix | 480 | 264.0 | 1797.6 / 199269.8 / 282025.1 / 381976.6 | 1.15 / 1.15 / 1.10 / 0.00 / 26.93 / 1718.33 / 4548.27 | 0 | 0.34 / 16.6 |
| s3 conflict ×8 matrix | 32 | 79.4 | 100988.8 / 102924.9 / 103043.6 / 103043.6 | 3.12 / 3.12 / 3.00 / 0.00 / 252.50 / 5690.91 / 94545.31 | 28 | 0.15 / 15.6 |
| s3 batch10 ×8 matrix | 16 | 39.8 | 201032.1 / 202089.2 / 202089.2 / 202089.2 | 2.25 / 2.25 / 2.00 / 0.00 / 3244.81 / 4286.31 / 98102.06 | 0 | 0.11 / 15.6 |
| s3 batch100 ×8 matrix | 16 | 26.5 | 293393.2 / 405582.9 / 405582.9 / 405582.9 | 2.50 / 2.50 / 2.00 / 0.00 / 31415.12 / 4896.06 / 97495.44 | 0 | 0.21 / 19.6 |
| s3 batch1000 ×8 matrix | 16 | 32.4 | 196790.3 / 297495.3 / 297495.3 / 297495.3 | 2.31 / 2.31 / 2.00 / 0.00 / 312951.62 / 5461.81 / 99357.69 | 0 | 0.72 / 63.5 |
| s3 put ×1 matrix | 5 | 9.9 | 101451.8 / 101656.9 / 101656.9 / 101656.9 | 4.00 / 4.00 / 3.00 / 0.00 / 583.00 / 6132.40 / 94527.40 | 0 | 0.10 / 15.3 |
| s3 reopen ×1 matrix | 5 | 9.2 | 107781.6 / 115134.9 / 115134.9 / 115134.9 | 64.80 / 63.80 / 15.20 / 6044.00 / 1026.00 / 2085.80 / 0.00 | 0 | 0.40 / 16.2 |
| s3 takeover ×1 matrix | 5 | 9.7 | 102876.1 / 105562.7 / 105562.7 / 105562.7 | 64.20 / 63.20 / 13.80 / 5996.00 / 994.00 / 1722.80 / 0.00 | 0 | 0.39 / 16.2 |
| s3 recover ×1 matrix | 1 | 10.3 | 96993.4 / 96993.4 / 96993.4 / 96993.4 | 60.00 / 58.00 / 15.00 / 21028.00 / 402.00 / 1528.00 / 0.00 | 0 | 0.09 / 14.7 |
| s3 get ×1 delay0 | 40 | 459.7 | 2181.9 / 2479.5 / 2667.4 / 2667.4 | 1.00 / 1.00 / 1.00 / 0.00 / 0.00 / 2118.70 / 0.00 | 0 | 0.10 / 15.3 |
| s3 snapshot ×1 delay0 | 40 | 180.3 | 5442.2 / 6135.0 / 6179.0 / 6179.0 | 2.00 / 2.00 / 2.00 / 0.00 / 0.00 / 5418.52 / 0.00 | 0 | 0.12 / 15.0 |
| s3 put ×1 delay0 | 5 | 9.9 | 101139.4 / 101983.4 / 101983.4 / 101983.4 | 4.00 / 4.00 / 3.00 / 0.00 / 583.00 / 8367.40 / 92065.40 | 0 | 0.10 / 15.0 |
| s3 get ×1 delay0.005 | 40 | 119.2 | 8284.2 / 8922.1 / 9264.9 / 9264.9 | 1.05 / 1.07 / 1.00 / 0.00 / 0.00 / 8314.10 / 0.00 | 0 | 0.11 / 15.3 |
| s3 snapshot ×1 delay0.005 | 40 | 60.0 | 16639.1 / 16985.2 / 17868.9 / 17868.9 | 2.02 / 2.05 / 2.00 / 0.00 / 0.00 / 16546.58 / 0.00 | 0 | 0.13 / 15.3 |
| s3 put ×1 delay0.005 | 5 | 9.9 | 101005.4 / 101872.8 / 101872.8 / 101872.8 | 4.00 / 4.00 / 3.00 / 0.00 / 583.00 / 23911.00 / 76490.20 | 0 | 0.10 / 15.0 |
| memory get ×1 repeat | 300000 | 3034668.6 | 0.2 / 0.3 / 0.6 / 0.8 | 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 | 0 | 0.11 / 15.0 |
| memory get ×8 repeat | 320000 | 2889241.7 | 0.8 / 10.9 / 17.9 / 29.5 | 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 | 0 | 0.82 / 11.4 |
| memory put ×8 repeat | 4000 | 47266.9 | 16.7 / 662.3 / 1076.4 / 2214.0 | 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 | 0 | 0.13 / 14.4 |
| local get ×1 repeat | 50000 | 263225.5 | 3.5 / 3.8 / 9.2 / 19.4 | 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 / 0.00 | 0 | 0.26 / 13.4 |
| local put ×8 repeat | 48 | 47.9 | 202208.9 / 251988.4 / 252070.3 / 252070.3 | 0.00 / 0.31 / 0.00 / 0.00 / 449.65 / 0.02 / 100562.27 | 0 | 0.09 / 12.8 |
| local put ×8 long | 192 | 75.9 | 101333.8 / 102073.2 / 200246.4 / 200256.6 | 0.00 / 0.15 / 0.00 / 0.00 / 428.43 / 0.03 / 100476.70 | 0 | 0.16 / 13.7 |
