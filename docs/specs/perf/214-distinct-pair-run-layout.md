# 214. Field order in a run of distinct pairs

## The problem

On the 99,997,497-row ClickBench data, queries 8 and 9 each took longer in all eight paired comparisons of `670e60c` with `89791df`. The median paired increases were 2.15% and 2.17%. Both plans still read the same columns and ran scan, aggregate, projection and TopN. Both group by region and count distinct users. Query 9 also computes a sum, a count and an average.

## Separating reservation work from row layout

A separate instrumented build saw 27,257 input batches per query. Query 8 used the narrow grouped distinct scatter. Reconciling each run's retained capacity grew a reservation 38,287 times. Reconciling once per batch would have grown it 6,420 times. Query 9 used the mixed scatter for every batch and never took this narrow path. Both called the pair deduplication pass 64 times. Warm cycles profiles also showed these paths. The share of samples in the memory budget alone cannot explain either change in elapsed time.

In an eight-round crossover, batching charges and splitting them at handoff while retaining the existing layout moved query 8 by −0.26%, the same change as repeating the control binary. Keeping individual charges but moving them outside the run improved queries 8 and 9 by 1.79% and 1.34%. That changed both the stride and the field offsets. With the same batched accounting and hot field offsets, removing 32 bytes of padding to change the stride from 112 to 80 bytes moved the two queries by only −0.39% and −0.32%.

## The change

Keep the tail and its validity vector first in `pairs::Run`. Every push consults both. Completed chunks, the compaction threshold and the reservation follow them. Rust's `repr(C)` preserves the declared order. On this x86-64 build the mixed scatter still advances 112 bytes per run. The disassembly loads tail capacity, tail length and validity length at offsets 0, 16 and 40, previously 56, 72 and 96. These offsets describe this build. The code makes no assumptions about the internal order of a Rust vector.

The reservation still belongs to its run through combine, seal and claim. Compaction returns unused capacity as before. The mixed aggregate continues to own its combined budget. No batching, split operation or auxiliary reservation array is needed.

## Results

An independent four-way crossover compared the merge base, a rebuild of `670e60c`, separate reservations and the field order change. Each build ran in every position twice. Entries are medians of the eight per-run client medians in milliseconds, with the median within-run IQR in parentheses. Percentages use paired ratios within each round.

| Query | Merge base | Rebuild | Separate reservations | Field order | vs rebuild | vs base |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 110.48 (1.33) | 112.28 (1.99) | 110.62 (1.76) | 109.78 (1.36) | −2.44% | −0.64% |
| 9 | 137.09 (1.71) | 138.85 (2.16) | 137.45 (1.27) | 136.46 (1.26) | −2.04% | −0.45% |

Both improved against the rebuild in eight of eight rounds. Against the merge base, query 8 was slower twice and query 9 once. The measurements support the field order on this host. They do not isolate a particular CPU counter or establish a speedup on other machines. The top ten rows and the full 9,040 groups agreed across builds.

## Reproduction

Use release builds and QueryBrew `067d5d0` with the BrewDB system from `conf/clickbench-local.json`, queries `8.sql` and `9.sql`, the same 0.12.17 database, 40 threads, three warmups and ten measured runs. Use the xtask QueryBrew bridge to run `benchmark.py` in fresh output directories. Separate `perf.py` recordings repeated warm queries for 9 to 11 executions at 199 Hz. No records were reported lost. Some samples had unresolved symbols.

Local evidence under `target/querybrew/pr82-distinct/` includes the experimental patches, `check.log`, `trials.csv`, `profiles/` and `order/{binaries,trials.csv,summary.log}`. Each CSV links to the manifests, resolved configuration and raw samples. The original measurements remain under `target/querybrew/execution-integration/`.
