# 211. File scan sampling and partitioned COPY memory

## The problem

The first file storage integration ran the same 14 file workloads as main and returned the same answers. On a 131,072-row file the CSV checksum took 310.3 ms against 291.4 ms. Peak RSS increased from 48.4 to 59.5 MiB. Partitioned COPY rose from 44.7 to 50.9 MiB. Independent executions of the same binary can reach different peaks, so compare each candidate with its paired baseline.

The tables below label main as base, the FS5 integration as final and the FS6 fix as perf. All inputs were committed. The CI gate started on a042c3e before the test-only import cleanup in 0e7862e. Both changes were present when Clippy and the test targets ran. The release binary hash stayed identical after the test change.

| Build | Commit | Release SHA-256 |
| --- | --- | --- |
| base | f8e7c523691e3d9d6c7f87afe415621002795192 | 5f8b256aba25570aaf5a6d6e179309ddf9b141e01413e9ac6177e53709e364da |
| final | 98fe4f28c6b595399d6fc2bf5523172d278da3be | 964e559543349cb97614f265c9f63522d36e35cb3fb79d3309d2b4f983e2ae24 |
| perf | 0e7862e328bfe11653f2c6bfd85c15d299b696fe | 20dca79716ff31ac6a30e99190555fcc71ec7e76aa6c66c76e6cda125ab58d0c |

Use querybrew at `067d5d0d118c55ad1df0fd26a8cac583e390f1e5`. Run the filesystem workload with 4 threads, 131072 rows, 1 warmup and 3 repetitions in each ABBA block. Compare the CSV checksum and partitioned Parquet export separately through querybrew's `benchmark.py -j <config> default` with 3 warmups and 10 measurements. The diagnostic runner uses a private query directory with `1.sql` for the CSV checksum and `2.sql` for COPY. Repeated exports permit overwriting the diagnostic directory.

## The change

The CSV sniffer used to copy the first block, then parse the whole growing prefix each time another block arrived. Previously parsed rows remained allocated until their replacement was ready. The reader now borrows the initial buffer and keeps the start offset of the next record. After a refill it retries the unfinished record and keeps completed rows. Tests compare whole-file inference and sampling across block boundaries inside quotes and CRLF.

A directory writer needs all batches until it can group and publish files. Borrowing a chunk and cloning it duplicated owned vector buffers while the query result still held them. The engine transfers unique batches to `TableWriter::append_owned` and keeps the original memory reservation through finish. Shared results retain the borrowed path. A test checks that the directory writer retains the original column allocation.

## Profiles

Querybrew `perf.py doctor`, `record` and `report` ran on warm read-only CSV checksums with four threads. Sampling used 99 Hz, a two-second window and up to six seconds for samples. File trials start a fresh CLI process. The profiler accepts only read-only queries, so the COPY evidence comes from RSS measurements, source inspection and the ownership test.

CPU profiles put CSV reading on 96.4%, 97.2% and 94.5% of sampled stacks on main, FS5 and FS6 respectively. The CSV record splitter appeared on 31.0%, 28.0% and 27.7%. The warm counters averaged 3.019, 3.012 and 2.833 billion instructions per execution. Cycles averaged 1.000, 1.024 and 0.973 billion. These profiles locate the cost in parsing and inference. They cannot attribute the initial RSS change to a particular allocator decision. The initial sampling implementation predated FS5. The comparable instruction counts on main and FS5 also argue against an extra full scan.

## Results

The independent querybrew measurements report milliseconds.

| Build | SQL | Median | IQR |
| --- | --- | ---: | ---: |
| base | 1.sql | 268.44 | 3.29 |
| base | 2.sql | 305.52 | 2.06 |
| final | 1.sql | 278.28 | 4.35 |
| final | 2.sql | 293.02 | 2.70 |
| perf | 1.sql | 262.90 | 1.59 |
| perf | 2.sql | 294.21 | 1.16 |

The second full file comparison kept the same results, observable plans and reported counters across 224 runs including warmups. Parquet pruning skipped 15 of 16 groups and late fetch read 10 rows. For COPY the plan comparison covers the input query because the baseline cannot explain COPY. Read latencies use engine time. COPY uses process wall time including startup. Export readback is outside that interval.

| File case | Main ms | IQR | FS6 ms | IQR | Change |
| --- | ---: | ---: | ---: | ---: | ---: |
| projection | 3.65 | 0.48 | 4.37 | 0.47 | +19.83% |
| pruning | 2.95 | 0.48 | 3.02 | 0.68 | +2.47% |
| late | 12.49 | 1.44 | 12.22 | 1.06 | -2.16% |
| path | 20.11 | 1.76 | 18.51 | 0.52 | -7.93% |
| read_csv | 299.11 | 2.39 | 280.55 | 2.67 | -6.20% |
| read_json | 446.52 | 6.62 | 447.39 | 5.74 | +0.19% |
| read_partitioned | 18.99 | 2.07 | 17.91 | 4.10 | -5.69% |
| from_csv | 419.05 | 6.89 | 400.30 | 3.82 | -4.47% |
| from_json | 481.79 | 5.49 | 480.69 | 5.94 | -0.23% |
| from_parquet | 90.58 | 2.16 | 92.10 | 8.56 | +1.67% |
| to_parquet | 315.23 | 26.00 | 315.70 | 5.16 | +0.15% |
| to_csv | 560.78 | 197.04 | 476.71 | 179.16 | -14.99% |
| to_json | 249.31 | 5.57 | 253.15 | 4.02 | +1.54% |
| to_partitioned | 334.10 | 10.43 | 324.88 | 4.76 | -2.76% |

The second CSV baseline peaked at 59.4 MiB and the fixed reader at 39.4 MiB. Partitioned COPY used 45.0 MiB against 44.7 MiB. The 0.72 ms projection increase is within the small timing variations tracked separately. CSV write timings have wide IQRs. The table records all increases, including JSON export and Parquet import.

Both full suites ran sequentially in forward and reverse order with 40 workers, three warmups and ten measurements per direction. All 43 ClickBench and 22 TPC-H queries succeeded. The comparison against main uses the sum of per-query medians.

- ClickBench moved from 2822.29 to 2841.41 ms (+0.68%). The geometric mean changed by -1.20%. 21 queries had a higher median. Largest increases were 28.sql +13.95 ms (+1.94%), 18.sql +8.89 ms (+2.78%), 32.sql +1.02 ms (+0.25%), 16.sql +0.87 ms (+0.64%).
- TPC-H SF10 moved from 628.51 to 626.56 ms (-0.31%). The geometric mean changed by -0.67%. 5 queries had a higher median. Largest increases were 9.sql +0.53 ms (+0.73%), 8.sql +0.27 ms (+1.04%), 15.sql +0.12 ms (+0.71%), 2.sql +0.09 ms (+0.54%).

## ClickBench follow-up

Run the local scripts `query18` and `query28` from `target/file-storage-copy/` using the same querybrew checkout and the 40-thread ClickBench configuration. Each calls `benchmark.py -j <config> default` for one query at a time in the order main, FS6, FS6, main, FS6, main, main, FS6. Each process warms up three times and measures ten times, giving 40 measurements per build. The following times are in milliseconds.

| Query | Main | IQR | FS6 | IQR | Change |
| --- | ---: | ---: | ---: | ---: | ---: |
| 18.sql | 328.55 | 5.65 | 339.04 | 6.33 | +3.19% |
| 28.sql | 731.22 | 19.88 | 736.55 | 33.36 | +0.73% |

Both queries read the Cask table `hits`. The `profile-click` script runs querybrew `perf.py record` and `perf.py report` on repeated warm queries. Separately, `qop.py` collects EXPLAIN ANALYZE in ABBA order with 20 measured executions per binary. Pipeline wall time measures elapsed time. Work by kind accumulates across threads.

On 18.sql, each FS6 round was slower than every main round. Median pipeline 2 wall time rose from 324.86 to 335.66 ms. Aggregate work grew from 6446.5 to 6789.5 ms while scan work fell from 90.13 to 87.63 ms. Group aggregation appeared on 98.7% and 99.1% of sampled stacks. The share of leaf samples in `Aggregate::sink_rows` grew from 18.8% to 21.1%, while `finalize_encoded` stayed at 24.8%. Cycles per execution went from 38.41 to 39.71 billion with instructions nearly flat at 34.14 and 34.19 billion. This localizes the repeatable slowdown to aggregation. The series leaves that implementation unchanged and these queries do not use the file scanner or COPY writer. The cause of the increased cycles remains open.

On 28.sql the rounds overlapped. Median execution time under EXPLAIN ANALYZE was 729.20 and 730.44 ms. Regex appeared on 60.5% and 60.6% of sampled stacks and cycles per execution were 56.82 and 56.51 billion. The smaller timing difference was inconsistent across rounds. Raw profiles, SQL configurations and operator timings are in `target/querybrew/fs6-diagnostics/` under `click-profiles/`, `q18-*` and `q28-*`.

## Local artifacts

- `target/file-storage-copy/` contains `ci-env`, `perf-ci.log`, `file_bench.py`, `fs-verified`, `drill`, `profiles`, `perf-matrix` and the exact benchmark configurations.
- `target/querybrew/fs6/` and `target/querybrew/fs6-verified/` contain the initial and fixed workloads, command manifests, SQL, plans, checksums, latencies, RSS and throughput.
- `target/querybrew/fs6-diagnostics/` contains the isolated querybrew runner, configs, result CSVs and profiles.
- `target/querybrew/fs6-full/` contains `runs.csv`, the per-query median and IQR comparisons, binary hashes and the two benchmark rounds. The artifacts are local to the file-storage-copy checkout.
