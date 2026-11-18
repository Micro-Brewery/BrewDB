# Early native-format evidence

These excerpts retain measurements and corrections from the early storage design chapters. Their format versions, row counts and configurations are historical. Some original sections did not pin an exact revision or full command, so these are not complete reproducible baselines. No numbers were rerun for this consolidation. [Current storage](../../storage/00-README.md)

## 01 Storage v3: goals and evidence

The associated current contract is [here](../../storage/00-README.md).

The current 10m audit is 5.765 seconds of summed brewdb Parquet query timers against 4.108 seconds for DuckDB Parquet and 2.974 seconds for DuckDB native. Peak child RSS is 1,350 MiB for brewdb Parquet, 2,724 MiB for DuckDB Parquet, and 1,655 MiB for DuckDB native. These sums hide different query shapes. Query 29 spends most of its work in grouping and Parquet scan, while query 33's near-unique groups set brewdb's peak RSS. The existing loader also assembles all insert output chunks before appending them. The native format must remove Parquet decoding from repeated queries without replacing it with a full-table memory copy.

## 03 Historical benchmark contract

These are the original investigation conditions. New baseline/candidate comparisons follow [the current workflow](../../storage/11-measurement-and-testing.md).

The four query engines are DuckDB native, DuckDB Parquet, brewdb native, and brewdb Parquet. The Parquet engines create a view over the same source file for each fresh query process. The native engines open their own previously loaded database files. All four execute the same unmodified query SQL. The load engines execute the same SQL text: `CREATE TABLE hits (<ClickBench schema>); INSERT INTO hits SELECT <projection> FROM read_parquet('<same file>', binary_as_string=True); CHECKPOINT;`. Any compatibility gap must be fixed in brewdb rather than hidden by a benchmark-only SQL rewrite.

For each size, measure the load in a fresh child process, then close and reopen the file before correctness checks or timed queries. Record total child wall time, user and system CPU, peak RSS, source read bytes, output write bytes, file size, source hash, native file hash, row count, schema, version, and the exact SQL. Record insertion and checkpoint phases separately when the CLI provides a timer, but keep the whole child counters as the primary load cost. Report native load cost as a cost paid once and query decoding cost as repeated work.

Query timing uses one first run and at least five hot repetitions, with a new child process for every repetition. Engine order rotates by query to limit thermal or background-load bias. Query timer, process wall time, child CPU, peak child RSS, I/O, and answer are retained per repetition. An incomplete run is not averaged into a result. The report shows sums of complete query medians and the largest child RSS; it also includes q23, q24, q29, and q33 individually because they stress distinct storage paths. A deterministic tie retest is a correctness diagnostic, never a timed replacement for the original SQL.

Sizes start at 1k and 10k, then 100k, 1m, and 10m, and end at the full published `hits.parquet`. The 10m sample has 9,999,750 rows, and report text must use its actual count rather than silently calling it exactly ten million. Compare both query-only and load-plus-N-query break-even cost. For example, native is worthwhile after N runs only when its measured one-time load time is recovered by the measured per-query savings. The suite should later expand to TPC-H without changing metric definitions.

The small sizes are a development ladder and nothing more. **No design decision in this series is settled by a measurement below the full size.** A query at one million rows is mostly process startup, the group counts are cache resident, and the string dictionaries fit where they will not fit later; a mechanism can look like a tenfold win there and be a loss at the size the project is judged on. Document 13 is the measurement of that gap and names three decisions in this series that were closed on evidence the last two decades reverse. A document may report a small-scale number, and the number may be encouraging, but it closes nothing. Where a full-scale run is genuinely impractical the document must say so, state the size it did reach, and name the quantity it is assuming stays flat as the table grows.

Prefer a scaling claim to a ratio. A ratio against DuckDB at one size is a scoreboard entry; the growth factor between two sizes at least thirty times apart is a diagnosis, and unlike the ratio it can be checked against brewdb alone. Document 14 states the four quantities a query's cost is allowed to depend on and turns each into a growth factor that can be predicted from the file's own metadata before the query runs.

The benchmark must pin binary and input hashes before running. DuckDB and brewdb must use the same source Parquet file and matching SQL options. Native file size must be reported alongside peak RSS so a fast query that simply expands data on disk is visible. Ratios are shown against both DuckDB native and DuckDB Parquet; the requested 10 times speed and memory target is assessed against the apples-to-apples native row, with load cost reported separately.

## 04 Streaming native load

The associated current contract is [here](../../storage/02-writing-and-checkpoint.md).

A file-backed initial insert sends the producing pipeline directly to a native storage sink. The sink owns the temporary snapshot and publishes it when the pipeline finalizes. The catalog switches from its empty mutable table to the committed native reader only after publication succeeds.

The root sink records `(morsel, chunk)` for every stripe. The writer may place page bytes in completion order, but it sorts directory entries by that key before commit. Physical placement and logical scan order are separate decisions.

The first implementation uses one pipeline instance because page encoding and file writes currently share one writer lock. On one million ClickBench rows this uses 33.6 MiB peak RSS versus DuckDB's 1,953.1 MiB, while loading in 2.620 seconds versus 3.529 seconds. A parallel source reduced wall time to 2.068 seconds but raised peak RSS to 209.4 MiB and did not parallelize encoding behind the writer lock.

## 05 Persisted zone maps

The associated current contract is [here](../../storage/05-statistics-and-certificates.md).

On 1 million ClickBench rows, native Query 40 fell from 22.2 ms to 7.3 ms. Queries 37 through 39 fell from 12.1 to 13.4 ms into a 2.9 to 3.4 ms range. Loading the v4 native file took 2.762 seconds and 45.3 MiB peak RSS, compared with DuckDB native at 3.578 seconds and 2008 MiB. The brewdb file was
561,062,577 bytes and the DuckDB file was 281,817,088 bytes.

The result supports persisted pruning metadata. It also shows that the format still needs better compression and larger physical pages before it meets the size and overall performance goals.

## 06 Native late materialization

The associated current contract is [here](../../storage/06-late-materialization.md).

On 1 million ClickBench rows, native Query 24 fell from 76.3 ms to 20.5 ms. DuckDB native took 43.0 ms. brewdb CPU time fell from 1.03 seconds to 169 ms and peak RSS fell from 79.3 MiB to 33.3 MiB.

An earlier revision of this section called that win a 2.26x loss at benchmark scale, on the strength of document 13. Document 13 measures brewdb reading Parquet, where there are no native stripes to defer and this rewrite cannot fire, so it could not have tested the mechanism and the claim was wrong.

At 100,000,000 rows in the native format, document 15 measures Q24 at 1.38 seconds against 14.15 in Parquet, Q25 at 0.21 against 7.85, Q26 at 0.70 against 5.63 and Q27 at 0.58 against 4.91. The rewrite fires and it holds its advantage at scale.

The eligibility rule is still worth revisiting on its own terms rather than on a refutation. It requires at least eight deferred columns, which was written for `SELECT *` and excludes every top-N query in the suite except Q24, so Q25 through Q27 reach those timings without it. The quantity that should be bounded is the number of values materialized, `|F| * R + |P| * K`, and for a query that projects one string column and orders by another that is `R` keys and `K` strings regardless of how few columns were deferred. That is a widening, not a fix.

## 07 Fast native page checksums

The associated current contract is [here](../../storage/01-file-layout.md).

On the complete 1 million row ClickBench audit, brewdb native query time fell from 0.679 seconds to
0.615 seconds and process wall time fell from 1.213 seconds to 0.965 seconds. DuckDB native took
0.542 seconds of query time and 1.458 seconds of process wall time. Query 18 fell from 42.6 ms to
29.7 ms, while DuckDB took 16.0 ms. Native load wall time fell from 2.670 seconds to 2.341 seconds;
DuckDB took 3.438 seconds and used 1693.3 MiB peak RSS compared with brewdb's 44.8 MiB.

The checksum is not the controlling cost for high-cardinality string grouping. Queries 34 and 35 improved by only 2.9 and 5.3 percent, so their aggregate architecture remains the next target.

## 08 Shared query buffers

The associated current contract is [here](../../storage/03-reading-and-cache.md).

On the complete 1 million row ClickBench audit, Query 34 fell from 60.5 ms to 47.8 ms in native mode and from 57.6 ms to 47.6 ms in Parquet mode. Query 35 fell from 58.2 ms to 49.3 ms in native mode and from 56.5 ms to 48.1 ms in Parquet mode. DuckDB native took 26.0 ms for both queries.

The native suite fell from 0.615 seconds to 0.590 seconds. DuckDB native took 0.542 seconds. Native load took 2.358 seconds and 45.7 MiB peak RSS, while DuckDB took 3.505 seconds and 1932.7 MiB.

This document is honest that Q34 remained a loss after the change. An earlier revision added that the loss widens to 2.72x at 100,000,000 rows, taken from document 13, which measures brewdb reading Parquet rather than its own format and so measures the arena transition without the stable codes that feed it. In native at 100,000,000 rows Q34 is 0.51 seconds, and document 15 has the measurement.

Avoiding a copy of the result arena is still worth exactly what it says it is worth and no more. The 1,000,000-row gap to DuckDB that this section records was not closed by it, and whether it is closed at benchmark scale is a question for the native-versus-native comparison rather than for this document.

## 09 Global string codes

The associated current contract is [here](../../storage/04-encoding-and-dictionaries.md).

Hashing and copying the same URL bytes during every aggregate loses information storage already knows. A stable integer code makes equality, grouping, radix exchange, and repeated predicates work in code space. String bytes are needed for byte predicates, ordering, and final output.

The ClickBench evidence at 100k rows is:

| Query | DuckDB native | brewdb native with stable codes |
| --- | ---: | ---: |
| Q34 | 16.00 ms | 1.56 ms |
| Q35 | 19.00 ms | 1.52 ms |

An earlier revision of this section claimed that the evidence above does not hold at benchmark scale, citing Q34 losing by 2.72x and Q35 by 3.85x at 100,000,000 rows. That citation was from document 13, which measures both engines reading Parquet. Reading Parquet, brewdb has no dictionary of its own and this document's mechanism is not running at all, so the number tested something else and the claim was wrong.

The mechanism does hold at benchmark scale. Document 15 measures 100,000,000 rows in the native format: Q34 falls from 37.71 seconds to 0.51 and Q35 from 45.84 to 0.45, factors of 73.9x and 101.9x over the same engine reading the same data out of Parquet. The 100,000-row evidence quoted above still should not be cited as a full-scale result, but the full-scale result exists and agrees with it.

Document 18 measures the mechanism directly rather than through a query that benefits from it. Grouping 8,682,923 rows of `Referer` into 2,719,020 distinct groups costs 0.28 seconds of aggregate CPU, because the group key never leaves the code space this document defines and the hash table is one of integers. That is the strongest single result this specification has. It also comes with the boundary: document 18 finds the same grouping costs 4.5 seconds when one scalar function stands between the column and the aggregate, since the function returns a plain string column and the codes are gone. The codes are global and stable in storage, and they do not currently survive evaluation.

## 10 Compact dictionary construction

The associated current contract is [here](../../storage/02-writing-and-checkpoint.md).

At one million ClickBench rows:

| Writer | Wall | Peak RSS |
| --- | ---: | ---: |
| String keys in `HashMap<String, u32>` | 2.83 s | 431 MiB |
| Compact hash index and arena | 2.50 s | 339 MiB |
| Compact index with streamed finalization | 2.51 s | 295 MiB |
| DuckDB load | 3.51 s | 1,933 MiB |

The target requires a peak below 193 MiB on this measurement.

## 11 Certified frequency synopses

The associated current contract is [here](../../storage/05-statistics-and-certificates.md).

The writer has information that a later query should not reconstruct. It sees stable string codes, validity, and every encoded numeric page. Rebuilding a high cardinality hash table for each query throws that information away.

At one million ClickBench rows, `UserID` has 898,913 distinct values. Only a few values are frequent:

| Rank | Count |
| ---: | ---: |
| 1 | 291 |
| 2 | 255 |
| 3 | 106 |
| 10 | 51 |

Persisting the complete histogram would be larger than the source column. Persisting only leaders without a proof would give approximate SQL results. A bounded leader list plus an omitted-value bound avoids both problems.

## 12 Many tables in one native file

The associated current contract is [here](../../storage/01-file-layout.md).

Measured on this machine over the 22 TPC-H SF1 queries, best of three per query, one process per engine, process startup subtracted. The machine was busy, so read the ratios and not the absolute times.

| engine | total | peak RSS |
| --- | --- | --- |
| brewdb native | 14824 ms | |
| brewdb parquet | 6412 ms | |
| duckdb native | 1056 ms | 1617 MiB |
| duckdb parquet | 2557 ms | 663 MiB |

The native pair is 14.04x against us and the parquet pair is 2.51x against us. The direction is the part that matters. DuckDB gets about 2.4x faster moving from parquet to its own format. brewdb gets about 2.3x slower. Owning the format is currently a net loss, and the goal of 10x faster and 10x less resource has to start by making our own format at least as good as reading somebody else's.

The native tables in that run were built with `CREATE TABLE t AS SELECT * FROM 't.parquet'` and left in memory, because a native file cannot hold eight tables. So the run measures the in-memory path and not the native file path, which is the second reason this work has to land before the benchmark means anything.

q05 shows what blind planning costs. Over native tables it takes 10.41 s, 12.15 s, and 12.44 s. The same query over parquet views of the same data takes 0.166 s, 0.234 s, and 0.271 s, and duckdb native takes 37 ms. The plans differ: the parquet plan estimates the `o_orderdate` range filter at 227,556 rows from the zone map, close to the true 227,597, while the native plan estimates 60,000 from a constant. Join ordering then builds customer against supplier on `n_nationkey`, a 12 million row intermediate that neither better plan produces. The only `Zones` implementor in the tree is the Parquet footer in `crates/brew-parquet/src/prune.rs:87`, so a native table is planned with no bounds at all even though the native stripe already carries `zone` and `part_ranges`. `docs/specs/storage/05-statistics-and-certificates.md` covers exposing them and is a dependency of this work, not part of it.

## 13 Order as a committed fact

The associated current contract is [here](../../storage/05-statistics-and-certificates.md).

Not implemented. The numbers above are what it would remove, measured on what the engine spends today.

TPC-H SF1 by instructions retired, brewdb 52.98 G against DuckDB 23.89 G. The grouped aggregate carries all of the gap. q18's inner aggregate is 4.16 G of it and a run scan would make it 0.2 G. Five of the eight joins in the suite are to a dense sorted unique key and would have no hash table in them at all.
