# 218. Reusing the PostgreSQL regular expression workspace

## Where the time went

On polars02 a single PostgreSQL client reading 200,000 rows from the ordered projection spent 166 to 173 ms on one thread for the simple protocol. The projection computes `length(regexp_replace(t, '[0-9]+', 'x'))` on a string made from a prefix and the row number. A second case uses a Chinese character in its prefix and makes every third row null. Earlier warm samples and allocation traces under `physical-expression-binding/target/querybrew/why115` showed repeated allocations during matching. A compiled pattern already survives between rows. Each call still built capture slots, instruction lists, owned scalar arguments and a fresh replacement string.

## Lifetime and semantics

The prepared replacement writes a string column directly, including a placeholder for each null. A search holds the capture slots and the PostgreSQL instruction lists. Only the machine for a single search borrows the input text. A new scan clears the lists and advances the visit generation. Each successful match resets the slots for all groups before dissection. A pattern without capturing groups needs only the whole match. The scalar and vector paths share the loop for empty matches and the rules for expansion, including global replacement. Varying arguments stay on the row path.

The prepared call may be shared. Each vector evaluation owns its search and string buffer, which drop on success or error. A long match or large replacement can retain its capacity for the rest of that vector. These temporary allocations are outside the engine's query reservation counters.

## Paired runs

The control was the four-way merge `8e2296f`. The experiment changed only the regular expression implementation. Both used Rust 1.98.0 release builds, the same Unix socket client, three warmups and ten measured requests per cell. The client checked ordered row numbers, a hash of every DataRow payload and the completion messages. In the second round the experiment ran first. Times are medians in milliseconds. Each cell shows control and experiment.

| Threads | Protocol | Text | Round 1 | Round 2 |
| --- | --- | --- | --- | --- |
| 1 | Simple | Plain | 165.91 / 76.87 | 172.84 / 71.43 |
| 1 | Extended | Plain | 171.19 / 76.71 | 170.71 / 68.85 |
| 1 | Simple | Nullable | 139.56 / 54.06 | 125.11 / 52.58 |
| 1 | Extended | Nullable | 130.32 / 54.86 | 124.49 / 52.02 |
| 40 | Simple | Plain | 83.50 / 14.45 | 87.13 / 18.35 |
| 40 | Extended | Plain | 85.32 / 15.06 | 89.45 / 12.43 |
| 40 | Simple | Nullable | 57.72 / 14.38 | 59.79 / 14.31 |
| 40 | Extended | Nullable | 53.93 / 14.11 | 62.70 / 13.12 |

The local evidence is under `target/querybrew/integration`. See `pilot.py`, `pg.py`, `pilotpg.csv` for the IQRs, `pg-p*/raw.jsonl` for individual samples, `batch2.diff` for the experimental change and `binaries` for identities. The comparison measures the whole vector replacement path. It does not isolate the contribution of each avoided allocation.

A separate experiment added only `#[cold]` to the grouped COUNT run reservation. Across eight alternating pairs on the same merge, the median change in QueryBrew client time was −0.44% for 115 and +0.05% for 116. The direction varied between rounds. The annotation was left out. See `pilot.csv` and `raw/countP*` for the 40-thread samples.
