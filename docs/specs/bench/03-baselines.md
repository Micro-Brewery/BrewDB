# Baselines: measured results and what they establish

Updated **2026-11-04** from the public ClickBench artifacts, a recorded querybrew experiment and the current brewdb source.

The public tables below are a frozen reference, not a measurement of the current brewdb checkout. They use ClickBench commit [`d7d6ddea8c60`](https://github.com/ClickHouse/ClickBench/commit/d7d6ddea8c6026f981f3c2bb4655697e888e655e), committed at 2026-11-04 04:30:04 UTC. The official generated dataset keeps the latest dated result for each system-directory/result-filename pair; separately named variants remain separate entries. The submission dates differ, and a shared instance label does not establish identical software, storage, settings, or cache treatment.

The public reference and the recorded local querybrew experiment are reported separately. This edit recomputes saved readings; it does not rerun the benchmarks or assign the recorded binary's results to the current source revision.

## 3.1 Measurement and comparison rules

The [official result format](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/README.md#how-to-add-a-new-result) stores 43 queries, with three timings per query. For a timing triple `[t0, t1, t2]`, this document reports:

- **Hot total:** the sum of `min(t1, t2)` over all 43 queries. This is a sum of per-query best hot timings, not the duration of one complete suite run.
- **First-run total:** the sum of `t0`. The raw number is retained without asserting that all systems had a genuinely cold engine and storage cache. Confirm the selected submission's scripts and the website's `no-cold` / `in-memory` handling before making a cold-performance claim.
- **Complete:** all 43 triples contain finite, nonnegative numbers. Zero is retained as a timer-resolution observation. Missing timings are not replaced with zero or silently dropped.
- **Load and size:** the submitted `load_time` in seconds and `data_size` in bytes. **GB means 10^9 bytes** throughout. Direct-file query engines do not necessarily perform the same load operation as a persistent native database.

These totals are **not the official Combined score**. The [website implementation](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/index.html) normalizes query timings against the filtered systems, adds a 10 ms constant, takes geometric means, and penalizes missing results. Combined has nominal load/size/first-run/hot weights of 10%/10%/20%/60%, with exclusions and weight adjustments for metrics that do not apply. It cannot be reconstructed by taking a weighted mean of this document's four raw totals. The scores in section 3.2 use the full eligible selection and the pinned website implementation. Reproducing a score requires both.

**Engine versions.** Treat an engine version as unverified unless the selected submission explicitly identifies the measured executable. A version implied by a current install script is unverified for an older submission. Record the binaries and versions explicitly when rerunning a comparison.

**Dataset.** The official workload has 99,997,497 rows and 105 columns; the [DuckDB schema](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/duckdb/create.sql) and [43 SQL statements](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/duckdb/queries.sql) are pinned with the results. The repository's `crates/brew/testdata/hits.parquet` is a **10,000-row synthetic test fixture**, not this dataset. Passing tests or timing that fixture does not establish full ClickBench performance.

## 3.2 Current leaders on c6a.4xlarge

The comparison scope follows the [live board](https://benchmark.clickhouse.com/) defaults, restricted to **machine `c6a.4xlarge`, cluster size 1, CPU hardware, `tuned: no`, all systems and types, both open-source and proprietary products, all storage classes, all 43 queries, and metric Combined**. The pinned generated dataset has **143 eligible entries**, of which **116 have all 43 timing triples complete**. In-memory-tagged entries are excluded by the website's Combined rule. Incomplete entries remain in the Combined calculation with the website's penalty.

The ranks and scores below were recomputed over that entire filtered set, using the official website's scoring functions. An independent Python calculation agrees with the original JavaScript for every rank. The [official dataset generator](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/generate-results.sh) defines which latest submissions enter the snapshot. The displayed rows contain **the complete top ten**, followed by selected comparison systems. Rank gaps below ten reflect omitted rows, not a second ranking. Combined is a dimensionless relative cost score: lower is better, and it is not a speedup over DuckDB.

### 3.2.1 Combined leaders and reference systems

A submission date links to the exact result JSON. First-run, load and size retain the source's measurement meaning from section 3.1. Every top-ten entry completes 43/43 queries. Storage categories come from the website; the `web` category reads a native format over HTTP or object storage.

| Rank / 143 | Combined | System | Submission | Storage | Hot (s) | First run (s) | Load (s) | GB |
| ---: | ---: | --- | --- | --- | ---: | ---: | ---: | ---: |
| 1 | 1.461 | pgrust | [2026-10-25](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/pgrust/results/20261025/c6a.4xlarge.json) | native | 2.729 | 32.019 | 115 | 7.405 |
| 2 | 1.824 | elosdb | [2026-10-25](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/elosdb/results/20261025/c6a.4xlarge.json) | native | 3.885 | 31.351 | 89 | 6.692 |
| 3 | 2.123 | Umbra | [2026-10-16](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/umbra/results/20261016/c6a.4xlarge.json) | native | 5.432 | 35.349 | 137 | 6.708 |
| 4 | 2.852 | CtrlB (Parquet, single) | [2026-10-25](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/ctrlb/results/20261025/c6a.4xlarge.json) | parquet | 11.663 | 96.423 | 0 | 14.780 |
| 5 | 3.127 | Pivotlake (Parquet, partitioned) | [2026-10-01](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/pivot-parquet-partitioned/results/20261001/c6a.4xlarge.json) | parquet | 10.595 | 102.219 | 0 | 14.738 |
| 6 | 3.221 | Pivotlake (Parquet) | [2026-10-01](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/pivot-parquet/results/20261001/c6a.4xlarge.json) | parquet | 10.640 | 101.553 | 0 | 14.780 |
| 7 | 3.366 | Rayforce | [2026-10-25](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/rayforce/results/20261025/c6a.4xlarge.json) | native | 9.645 | 37.131 | 699 | 20.944 |
| 8 | 3.996 | Salesforce Hyper | [2026-10-25](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/hyper/results/20261025/c6a.4xlarge.json) | native | 20.071 | 128.903 | 103 | 8.819 |
| 9 | 4.059 | CedarDB | [2026-08-15](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/cedardb/results/20260815/c6a.4xlarge.json) | native | 28.991 | 200.710 | 187 | 8.456 |
| 10 | 4.097 | ClickHouse (web) | [2026-11-04](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/clickhouse-web/results/20261104/c6a.4xlarge.json) | web | 15.258 | 70.341 | 0 | 14.557 |
| 11 | 4.793 | ClickHouse | [2026-11-04](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/clickhouse/results/20261104/c6a.4xlarge.json) | native | 16.344 | 101.605 | 193 | 9.420 |
| 16 | 5.218 | chDB | [2026-10-11](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/chdb/results/20261011/c6a.4xlarge.json) | native | 18.608 | 86.619 | 932 | 43.608 |
| 19 | 5.764 | Ursa | [2026-05-09](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/ursa/results/20260509/c6a.4xlarge.json) | native | 26.153 | 118.564 | 336 | 15.431 |
| 20 | 6.267 | Firebolt | [2026-08-29](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/firebolt/results/20260829/c6a.4xlarge.json) | native | 15.569 | 139.407 | 173 | 15.820 |
| 21 | 6.321 | Arc | [2026-05-11](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/arc/results/20260511/c6a.4xlarge.json) | native | 24.897 | 117.068 | 58 | 14.780 |
| 23 | 6.922 | DuckDB | [2026-05-11](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/duckdb/results/20260511/c6a.4xlarge.json) | native | 26.252 | 115.195 | 126 | 20.457 |
| 35 | 8.144 | Polars (Parquet) | [2026-10-12](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/polars/results/20261012/c6a.4xlarge.json) | parquet | 37.372 | 188.494 | 0 | 14.780 |
| 40 | 8.841 | DuckDB (Vortex, single) | [2026-05-11](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/duckdb-vortex/results/20260511/c6a.4xlarge.json) | native | 40.988 | 208.388 | 141 | 15.732 |
| 42 | 9.167 | Databend | [2026-09-26](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/databend/results/20260926/c6a.4xlarge.json) | native | 41.928 | 182.708 | 383 | 20.917 |
| 46 | 10.068 | DataFusion (Parquet, single) | [2026-08-20](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/datafusion/results/20260820/c6a.4xlarge.json) | parquet | 45.572 | 182.914 | 10 | 14.780 |
| 58 | 12.660 | StarRocks | [2026-09-07](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/starrocks/results/20260907/c6a.4xlarge.json) | native | 44.467 | 278.033 | 489 | 17.945 |
| 60 | 13.074 | Doris | [2026-05-10](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/doris/results/20260510/c6a.4xlarge.json) | native | 48.430 | 208.430 | 205 | 13.782 |
| 62 | 13.146 | DataFusion (Vortex, single) | [2026-08-20](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/datafusion-vortex/results/20260820/c6a.4xlarge.json) | native | 91.305 | 232.423 | 81 | 15.270 |
| 78 | 23.724 | Velox (Axiom) | [2026-08-30](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/velox/results/20260830/c6a.4xlarge.json) | parquet | 81.514 | 182.486 | 11 | 14.780 |
| 122 | 270.903 | HeavyAI | [2026-05-17](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/heavyai/results/20260517/c6a.4xlarge.json) | native | N/A | N/A | 1132 | 50.870 |

**Hot total has a different ordering.** Among complete entries in the same filtered set, the ten lowest hot totals are pgrust, elosdb, Umbra, Rayforce, Pivotlake partitioned, Pivotlake single-file, CtrlB, ClickHouse web, Firebolt and ClickHouse. All ten appear above. Firebolt is ninth by raw hot total but twentieth by Combined; load cost, size and first-run performance contribute to the latter. A ranking under one metric should not be presented as the other.

**The leading reference set is broader than the old document's.** elosdb, CtrlB, both Pivotlake variants and Rayforce belong in the comparison. pgrust and elosdb now lead this Combined selection. The original claim that the Rust comparison floor is around 45 seconds is obsolete. Direct-Parquet engines and native-format engines both appear near the top; the table does not isolate which format or implementation technique caused a difference.

**HeavyAI is incomplete.** Its selected submission completes only 20/43 queries. The old 9.481 s hot and 253.712 s first-run figures sum those 20 queries and are not full-suite totals. Its Combined rank includes missing-result penalties; its raw totals remain N/A.

**Integration costs remain measurable.** In the pinned submissions DuckDB/Vortex has 1.56 times DuckDB native's hot total, and DataFusion/Vortex has 2.00 times DataFusion/Parquet's. Those comparisons describe particular integrations and dates, rather than a universal format penalty.

### 3.2.2 Concurrent throughput and errors

These fields are a separate concurrent workload measurement, not the reciprocal of the sum of 43 sequential queries. The website accepts QPS only when the reported error ratio is zero and the query results are complete. A high attempted throughput with errors is retained here as an observation and excluded from the valid-throughput column. An absent value means the submission does not supply that measurement.

| System | Reported QPS | Error ratio | Valid QPS |
| --- | ---: | ---: | ---: |
| pgrust | 11.795 | 0.0% | 11.795 |
| elosdb | 5.928 | 0.0% | 5.928 |
| Umbra | 12.165 | 47.0% | N/A |
| Rayforce | 3.455 | 0.0% | 3.455 |
| Salesforce Hyper | 1.043 | 0.0% | 1.043 |
| ClickHouse | 2.123 | 0.0% | 2.123 |
| CedarDB | 0.180 | 10.7% | N/A |
| ClickHouse (web) | 1.237 | 0.4% | N/A |
| Firebolt | 0.315 | 30.3% | N/A |
| DuckDB | N/A | N/A | N/A |

Umbra's 12.165 reported QPS accompanies a 47.0% error ratio. It therefore does not outrank pgrust's 11.795 error-free QPS on this measure. CedarDB, Firebolt and ClickHouse web also have nonzero error ratios in these submissions. Sequential query completion and concurrent reliability are different properties.

### 3.2.3 A tuned reference

The rupg reference also includes intent-gizmosql. Its latest selected run is tagged `tuned: yes`, so it is reported separately rather than inserted into the untuned ranks above. Enabling tuned results changes the website's normalization set and requires recalculating all Combined scores.

| System | Submission | Hot (s) | First run (s) | Load (s) | GB | Valid QPS |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| intent-gizmosql (tuned) | [2026-10-12](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/intent-gizmosql/results/20261012/c6a.4xlarge.json) | 3.719 | 33.080 | 85 | 8.514 | 5.088 |

### 3.2.4 The c6a.metal reference

The same selection on `c6a.metal` has **122 eligible entries**, 108 complete. The following table contains its top ten Combined entries plus ClickHouse and DuckDB. Scores are normalized within this machine's selection. They must not be compared numerically with the `c6a.4xlarge` scores. These are separate public submissions, not a controlled core-scaling experiment.

| Rank / 122 | Combined | System | Submission | Hot (s) | First run (s) | Load (s) | GB |
| ---: | ---: | --- | --- | ---: | ---: | ---: | ---: |
| 1 | 1.488 | pgrust | [2026-10-25](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/pgrust/results/20261025/c6a.metal.json) | 1.771 | 31.285 | 63 | 7.405 |
| 2 | 1.569 | elosdb | [2026-10-25](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/elosdb/results/20261025/c6a.metal.json) | 2.285 | 27.814 | 35 | 6.692 |
| 3 | 1.654 | Umbra | [2026-10-16](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/umbra/results/20261016/c6a.metal.json) | 2.231 | 34.906 | 44 | 6.708 |
| 4 | 2.119 | Salesforce Hyper (web) | [2026-10-25](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/hyper-web/results/20261025/c6a.metal.json) | 3.740 | 20.770 | 0 | 8.273 |
| 5 | 2.126 | Pivotlake (Parquet, partitioned) | [2026-10-01](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/pivot-parquet-partitioned/results/20261001/c6a.metal.json) | 2.490 | 98.415 | 0 | 14.738 |
| 6 | 2.137 | Pivotlake (Parquet) | [2026-10-01](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/pivot-parquet/results/20261001/c6a.metal.json) | 2.540 | 99.690 | 0 | 14.780 |
| 7 | 2.729 | Rayforce | [2026-10-25](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/rayforce/results/20261025/c6a.metal.json) | 4.137 | 27.098 | 220 | 20.974 |
| 8 | 2.741 | Salesforce Hyper | [2026-10-25](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/hyper/results/20261025/c6a.metal.json) | 3.933 | 91.433 | 73 | 9.288 |
| 9 | 2.789 | CedarDB | [2026-08-15](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/cedardb/results/20260815/c6a.metal.json) | 4.523 | 85.915 | 40 | 8.474 |
| 10 | 2.935 | ClickHouse (web) | [2026-11-04](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/clickhouse-web/results/20261104/c6a.metal.json) | 4.999 | 27.914 | 0 | 14.557 |
| 12 | 3.393 | ClickHouse | [2026-11-04](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/clickhouse/results/20261104/c6a.metal.json) | 4.020 | 76.771 | 122 | 9.465 |
| 44 | 8.249 | DuckDB | [2026-05-11](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/duckdb/results/20260511/c6a.metal.json) | 17.322 | 162.901 | 102 | 20.636 |

## 3.3 Per-query hot times

All times are seconds. **Q is zero-based**: Q0 here is the first SQL statement, commonly called Q1 in one-based reports. `D/U` is DuckDB time divided by Umbra time; a value above one means Umbra reported the lower time. The five engine columns come from the same pinned submissions as section 3.2, including the three leading native-format entries pgrust, elosdb and Umbra.

| Q | DuckDB | Umbra | ClickHouse | elosdb | pgrust | D/U | Shape |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 0 | 0.018 | 0.001 | 0.001 | 0.001 | 0.001 | 18.00 | `COUNT(*)` |
| 1 | 0.041 | 0.004 | 0.001 | 0.004 | 0.002 | 10.25 | `COUNT(*) WHERE AdvEngineID <> 0` |
| 2 | 0.074 | 0.008 | 0.032 | 0.008 | 0.001 | 9.25 | three scalar aggregates |
| 3 | 0.086 | 0.014 | 0.038 | 0.020 | 0.001 | 6.14 | `AVG(UserID)` |
| 4 | 0.348 | 0.056 | 0.227 | 0.050 | 0.051 | 6.21 | `COUNT(DISTINCT UserID)` |
| 5 | 0.338 | 0.077 | 0.415 | 0.019 | 0.014 | 4.39 | `COUNT(DISTINCT SearchPhrase)` |
| 6 | 0.030 | 0.001 | 0.024 | 0.006 | 0.001 | 30.00 | `MIN/MAX(EventDate)` |
| 7 | 0.038 | 0.004 | 0.009 | 0.005 | 0.003 | 9.50 | tiny group-by with selective filter |
| 8 | 0.443 | 0.146 | 0.471 | 0.093 | 0.102 | 3.03 | `COUNT(DISTINCT UserID) GROUP BY RegionID` |
| 9 | 0.612 | 0.217 | 0.525 | 0.130 | 0.201 | 2.82 | five aggregates `GROUP BY RegionID` |
| 10 | 0.150 | 0.021 | 0.142 | 0.033 | 0.025 | 7.14 | distinct-count group-by, selective |
| 11 | 0.170 | 0.024 | 0.131 | 0.035 | 0.030 | 7.08 | two-key version of Q10 |
| 12 | 0.408 | 0.149 | 0.345 | 0.053 | 0.043 | 2.74 | `GROUP BY SearchPhrase` |
| 13 | 0.781 | 0.299 | 0.553 | 0.166 | 0.128 | 2.61 | `COUNT(DISTINCT UserID) GROUP BY SearchPhrase` |
| 14 | 0.473 | 0.164 | 0.404 | 0.056 | 0.067 | 2.88 | two-key group-by |
| 15 | 0.389 | 0.145 | 0.216 | 0.129 | 0.079 | 2.68 | `GROUP BY UserID` top-10 |
| 16 | 0.892 | 0.309 | 1.113 | 0.232 | 0.186 | 2.89 | `GROUP BY UserID, SearchPhrase` top-10 |
| 17 | 0.659 | 0.067 | 0.010 | 0.021 | 0.003 | 9.84 | same, plain `LIMIT` |
| 18 | 1.650 | 0.547 | 1.917 | 0.413 | 0.696 | 3.02 | `GROUP BY UserID, minute(EventTime), SearchPhrase` |
| 19 | 0.049 | 0.002 | 0.002 | 0.003 | 0.001 | 24.50 | point lookup on `UserID` |
| 20 | 0.711 | 0.115 | 0.364 | 0.097 | 0.002 | 6.18 | `COUNT(*) WHERE URL LIKE '%google%'` |
| 21 | 0.769 | 0.058 | 0.101 | 0.068 | 0.005 | 13.26 | Q20 plus group-by and `MIN(URL)` |
| 22 | 1.169 | 0.067 | 0.553 | 0.110 | 0.010 | 17.45 | Q21 plus `Title LIKE` and distinct-count |
| 23 | 0.349 | 0.024 | 0.042 | 0.011 | 0.004 | 14.54 | `SELECT *` with `LIKE` filter, top-10 |
| 24 | 0.072 | 0.005 | 0.013 | 0.003 | 0.004 | 14.40 | project `SearchPhrase`, top-10 by `EventTime` |
| 25 | 0.166 | 0.009 | 0.200 | 0.013 | 0.009 | 18.44 | top-10 by `SearchPhrase` |
| 26 | 0.069 | 0.005 | 0.015 | 0.006 | 0.006 | 13.80 | top-10 by two keys |
| 27 | 0.645 | 0.042 | 0.163 | 0.027 | 0.029 | 15.36 | `AVG(STRLEN(URL))`, group-by and HAVING; no LIKE |
| 28 | 6.478 | 0.433 | 1.505 | 0.372 | 0.310 | 14.96 | `REGEXP_REPLACE` over `Referer` |
| 29 | 0.068 | 0.009 | 0.035 | 0.006 | 0.003 | 7.56 | 90 sums over `ResolutionWidth` |
| 30 | 0.407 | 0.071 | 0.245 | 0.091 | 0.081 | 5.73 | `GROUP BY SearchEngineID, ClientIP` |
| 31 | 0.611 | 0.099 | 0.345 | 0.124 | 0.058 | 6.17 | `GROUP BY WatchID, ClientIP` filtered |
| 32 | 2.035 | 0.709 | 2.318 | 0.908 | 0.204 | 2.87 | `GROUP BY WatchID, ClientIP` unfiltered |
| 33 | 2.054 | 0.678 | 1.817 | 0.204 | 0.120 | 3.03 | `GROUP BY URL` top-10 |
| 34 | 2.198 | 0.680 | 1.679 | 0.201 | 0.124 | 3.23 | `GROUP BY 1, URL` top-10 |
| 35 | 0.468 | 0.124 | 0.196 | 0.119 | 0.087 | 3.77 | `GROUP BY ClientIP` and three derived keys |
| 36 | 0.052 | 0.010 | 0.035 | 0.007 | 0.006 | 5.20 | date-ranged group-by on `URL` |
| 37 | 0.039 | 0.005 | 0.018 | 0.004 | 0.003 | 7.80 | date-ranged group-by on `Title` |
| 38 | 0.039 | 0.003 | 0.020 | 0.004 | 0.003 | 13.00 | date-ranged, `IsLink` filter |
| 39 | 0.086 | 0.021 | 0.074 | 0.016 | 0.015 | 4.10 | `CASE` expression group-by |
| 40 | 0.041 | 0.003 | 0.012 | 0.004 | 0.003 | 13.67 | `GROUP BY URLHash, EventDate` |
| 41 | 0.038 | 0.003 | 0.010 | 0.009 | 0.004 | 12.67 | window dimensions group-by |
| 42 | 0.039 | 0.004 | 0.008 | 0.004 | 0.004 | 9.75 | `DATE_TRUNC('minute', EventTime)` group-by |
| **Total** | **26.252** | **5.432** | **16.344** | **3.885** | **2.729** | **4.83** | ratio of totals |

The median per-query D/U ratio is 7.14; it is different from the ratio of totals. Both are descriptive comparisons across public submissions, not a same-day experiment.

### 3.3.1 Hot time by query class

The class boundaries follow rupg's `spec/03-baselines.md`, with every value recomputed from the current pinned submissions. All 43 queries occur exactly once. These are sums in seconds; rupg's project-specific performance budgets are not carried over.

| Class | Queries | Shape | DuckDB | ClickHouse | Umbra | elosdb | pgrust |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| C1 | Q0-Q6 | Scalar aggregates / distinct | 0.935 | 0.738 | 0.161 | 0.108 | 0.071 |
| C2 | Q7-Q14 | Grouped aggregates / distinct | 3.075 | 2.580 | 1.024 | 0.571 | 0.599 |
| C3 | Q15-Q18, Q30-Q35 | High-cardinality grouping | 11.363 | 9.856 | 3.429 | 2.442 | 1.638 |
| C4 | Q19 | Point lookup | 0.049 | 0.002 | 0.002 | 0.003 | 0.001 |
| C5 | Q20-Q23 | LIKE with filtering / grouping | 2.998 | 1.060 | 0.264 | 0.286 | 0.021 |
| C6 | Q24-Q26 | Ordered top-N | 0.307 | 0.228 | 0.019 | 0.022 | 0.019 |
| C7 | Q27-Q28 | String length / regexp | 7.123 | 1.668 | 0.475 | 0.399 | 0.339 |
| C8 | Q29 | Wide aggregate expression list | 0.068 | 0.035 | 0.009 | 0.006 | 0.003 |
| C9 | Q36-Q42 | Compound predicates / grouping | 0.334 | 0.177 | 0.049 | 0.048 | 0.038 |
| **Total** | **43 queries** | | **26.252** | **16.344** | **5.432** | **3.885** | **2.729** |

C3 takes 1.638 s, or 60.0%, of pgrust's 2.729 s hot total, and 2.442 s, or 62.9%, of elosdb's 3.885 s. C2 takes 0.599 s in pgrust and 0.571 s in elosdb: the overall leader does not win every class. C5's totals are 0.021 s for pgrust, 0.286 s for elosdb and 0.264 s for Umbra. These differences identify queries to profile; they do not reveal the implementation responsible for a win.

## 3.4 Where the time is, and what the table cannot explain

**Work is concentrated.** DuckDB's seven most expensive queries are Q28, Q34, Q33, Q32, Q18, Q22 and Q16. They account for 62.8% of its total; its top sixteen account for 84.6%. Q28 alone is 24.7% of the DuckDB total. End-to-end work on these queries can move the sum much more than shaving milliseconds from a metadata-only count.

**The old 3.2x reference is obsolete.** The ratio of DuckDB's total to Umbra's is now 4.83x, to elosdb's 6.76x, and to pgrust's 9.62x. These ratios update the external reference; they do not predict what brewdb will achieve, establish a universal state-of-the-art ceiling, or prove that another engine can obtain the same gain from one technique.

**The LIKE family deserves measurement, not an assumed explanation.** Q20-Q23 take 2.998 s in DuckDB and 0.264 s in Umbra. Q27 is a string-length aggregation with `URL <> ''`, not a LIKE query. The old document attributed these gaps directly to FSST without evidence about the compared execution paths. Timings alone cannot establish that cause. Profile dictionary reuse, decoding, filtering, grouping, payload fetch and output separately.

brewdb currently has both dictionary-level LIKE result reuse and a native-page FSST symbol-state-machine path for supported constant patterns such as `%abc%def%`. The latter needs an eligible pushed filter and a column used only for that filter; other patterns and cache states can use text-based paths. This is an implementation capability to measure, not proof that every LIKE runs without decoding or that it explains Umbra's figures.

**High-cardinality grouping remains important.** Q18, Q32, Q33 and Q34 are expensive across the reference engines. Their result size, distinct counts, state representation, partitioning, spill behavior and memory use all matter. An exact top-k shortcut needs a proof that unseen groups cannot win; sampling a heavy hitter does not by itself preserve SQL results. The table does not establish that every engine builds the same hash table or has the same bottleneck.

**Large relative gaps can have little aggregate value.** Q19, Q24, Q25 and Q26 together cost only 0.356 s in DuckDB, 1.36% of its total. They still matter for latency, but cannot account for most of an aggregate performance claim.

## 3.5 Storage: distinguish experiments from database files

The pinned submissions report DuckDB at 20.457 GB, Umbra at 6.708 GB and ClickHouse at 9.420 GB. The selected direct-Parquet rows report approximately 14.780 GB. These are source-specific file sizes, not an interchangeable baseline for every Parquet encoding, schema, row-group layout or compressor.

The [recorded querybrew experiment](../baselines/querybrew-2026-11-03.json) includes BrewDB load wall times of **119.431 s for ClickBench** and **26.383 s for TPC-H SF10**. These are single recorded loads, not load-time medians. The experiment does not retain a complete persistent-file byte inventory, per-query CPU totals or peak process RSS. Those quantities remain unmeasured in this snapshot, so it establishes no BrewDB compression ratio or memory advantage. Values from standalone encoders and other execution paths are not substituted for them.

Storage hypotheses need measurement. A column named `URLHash` is not evidence of an exact recomputable dependency on `URL`; a lossy or occasionally violated dependency cannot replace stored values without retaining corrections. Shared column vocabularies, functional dependencies and global dictionaries have to earn their space on the actual data. Declared SQL widths do not determine an achievable compressed size.

For a new storage baseline, ingest the **same complete dataset and schema** into each engine, checkpoint it, and measure the files that are required to reopen and answer queries. Account for dictionaries, catalog and directory data, statistics, indexes and required recovery files. Identify optional metadata and report size with and without it where relevant. Report load wall time, CPU time and peak RSS beside the resulting file size.

The current source declares native format 31. A storage report must record the exact engine revision, file-format version, load settings and source hashes, together with the required database and recovery files. Query runtimes alone do not establish this byte budget.

## 3.6 Querybrew measurements and suite coverage

### 3.6.1 Recorded local experiment

The [querybrew snapshot](../baselines/querybrew-2026-11-03.json) replaces historical runner reports as this document's source for BrewDB measurements. It retains the original CSV/configuration hashes, measured binary identities, selected engine configurations and every measured timing for the five engines shown below. The source run is `querybrew/results/six-systems-clickbench-tpch-sf10-20261103T092325Z`, started on 2026-11-03. Its querybrew base commit was `51d90795644651a36d463985aff84a2e02f3cac1` with local adapter changes; this is recorded rather than presented as a clean-checkout run.

**Protocol.** The host reported 40 logical CPUs and 202,533,830,656 bytes of memory. Each selected system was configured for 40 workers, with three warmups and ten measured repetitions per query, resident sessions and `fetch_result: false`. ClickBench used all 99,997,497 rows and all 43 queries. TPC-H used SF10 Parquet and all 22 queries; table row counts are retained in the snapshot. These are warm measurements, with no verified cold-cache pass. Loading, checkpointing, startup and warmup are outside the query totals.

**Metric.** The following totals sum each query's median `client_total`, converted from milliseconds to seconds. The ten raw readings and adapter-reported internal timers are retained separately. A sum of query medians is not a timed full-suite repetition, and the sum of individual IQRs is not an IQR for that total.

| Selected engine | ClickBench complete | ClickBench client total (s) | TPC-H SF10 complete | TPC-H client total (s) |
| --- | ---: | ---: | ---: | ---: |
| BrewDB | 43/43 | 2.8867 | 22/22 | 1.0644 |
| DuckDB | 43/43 | 7.7317 | 22/22 | 2.7456 |
| PivotLake | 43/43 | 7.4511 | 22/22 | 3.4215 |
| Umbra | 43/43 | 5.8543 | 22/22 | 0.8510 |
| elosdb | 43/43 | 3.3961 | 22/22 | 1.9252 |

These are results for the recorded configurations and binaries. BrewDB identified itself as `brew 0.10.16`, with executable SHA-256 `725f5b4774ae0d36c6b849e2518f7e935ad71481c76ae51416a83a8318448f79`. DuckDB was the development build `043e92ab94` with a snapshotted regexp extension and experimental settings; PivotLake was 0.1.1, elosdb was 0.1.12, and Umbra used the retained experimental image digest. The BrewDB binary hash, rather than the shared version string, identifies the measured build. No reading here is attributed to the later parser-renaming or benchmark-integration commit.

**Scope of the conclusion.** All selected executions report success, but this performance run did not compare query output rows across engines. DuckDB and Umbra had their configured TPC-H foreign-key setup, while BrewDB created graph links at checkpoint. TPC-H Q16 used CSV output to `/dev/null` for BrewDB, recorded as `csv_output_discarded: 1`. Other adapters retained their own output and timing boundaries. `fetch_result: false` does not make those boundaries identical. The table is an observation of this experiment, not a correctness-validated ranking, a controlled before/after improvement, or a comparison with the public c6a.4xlarge board.

Individual-query dispersion can be recomputed from the retained readings. Examples for the recorded BrewDB binary, in milliseconds, use inclusive quartiles:

| Suite | Query | Client median (ms) | Client IQR (ms) |
| --- | --- | ---: | ---: |
| ClickBench | 28.sql | 741.8815 | 15.2090 |
| ClickBench | 32.sql | 372.0675 | 14.8837 |
| TPC-H SF10 | 16.sql | 71.7645 | 1.1948 |

### 3.6.2 Other suite coverage

ClickBench measures a single wide table. It does not establish join-planning quality, concurrency capacity or behavior beyond memory. Keep separate reports for:

| Suite | Purpose | Required scope |
| --- | --- | --- |
| TPC-H | Joins, aggregates, planning and spill behavior | All 22 queries; name SF10/SF100/SF1000 separately |
| TPC-DS | More diverse SQL and optimizer behavior | All query templates and variants actually executed; list omissions |
| JOB / CEB | Join order, estimates and catastrophic plans | Full named corpus, maximum per-query regression, timeouts and errors |
| H2O.ai group-by / join | Additional aggregation and join shapes | Exact workload version and dataset sizes |
| Microbenchmarks | Diagnose codecs, kernels and individual operators | Keep separate from end-to-end speed claims |

Research-paper speedups describe their own specialized systems and experimental conditions. They motivate experiments here; they are not brewdb baseline measurements or a substitute for the suites above.

## 3.7 Requirements for the next brewdb baseline

A report should retain the following alongside every timing table:

1. Exact brewdb commit and dirty state, build command and features, compiler version, comparison-engine versions, CPU/threads, RAM, OS, storage and memory limit.
2. Dataset row counts, schema, source hashes, SQL corpus revision and query numbering. Identify native, Parquet-in-place and other access modes separately.
3. Explicit cache protocol: process lifetime, engine restart, page-cache treatment and whether a genuine cold run was possible. Name unflushed first runs accurately.
4. At least five measured repetitions for local comparisons, with per-query median and IQR; retain raw repetitions. If using ClickBench's best-hot convention, label it and keep the distribution too.
5. Every query's completion and answer-validation status. Do not claim a full-suite total when a query is missing or wrong. Distinguish valid tie/order differences from unresolved mismatches.
6. End-to-end wall time, user-plus-system CPU, peak process RSS, load cost and complete persistent size. Query timers and child-process wall timers are different metrics.
7. A same-machine comparison from the same experiment. Public rows in this document stay a separate reference table. Ratios of sums, geometric means and per-query ratios must be labelled separately.

The current convenience entry point is `cargo xtask bench <suite>`, which builds brew and delegates to querybrew. The runner is expected at `../querybrew` or `QUERYBREW_REPO`, with its uv-managed virtual environment prepared. Defaults come from querybrew's `conf/clickbench-local.json` and `conf/tpch-sf10.json` (TPC-H SF10), retaining the configured comparison systems and measurement settings. The current binary replaces only BrewDB entries; querybrew runs the configured benchmark through `default` so its scale is honored. A custom JSON/YAML configuration can be supplied with `--config`, using `${BREW_BINARY}` to mark the current-build slots. Each invocation records a fresh configuration, binary hash and results under `target/querybrew`. Querybrew owns execution and measurement policy. `cargo xtask bench` without arguments measures the frozen SQL front end. The wrapper does not itself certify that a run meets the reporting conditions above.

## 3.8 Recompute the public tables

The following standard-library Python program downloads the [complete generated result set](https://github.com/ClickHouse/ClickBench/blob/d7d6ddea8c6026f981f3c2bb4655697e888e655e/data.generated.js) at the pin, applies the declared selection and reproduces the official Combined algorithm, including missing-result penalties and inapplicable-metric weights. It prints the selected systems, both machine tables, valid QPS, raw hot leaders and the five-engine per-query timings. It downloads result metadata only. The website source at the same pin is the authority for the scoring rules; this calculation was cross-checked by running its original JavaScript functions.

```python
import json,math
import urllib.request

SHA = "d7d6ddea8c6026f981f3c2bb4655697e888e655e"
URL = f"https://raw.githubusercontent.com/ClickHouse/ClickBench/{SHA}/data.generated.js"
request = urllib.request.Request(URL, headers={"User-Agent": "brewdb-baselines"})
with urllib.request.urlopen(request, timeout=60) as response:
    source = response.read().decode().strip()
data = json.loads(source.removeprefix("const data = ").removesuffix(";"))

def selected(machine,tuned='no'):
    return [x for x in data if x['machine']==machine and str(x['cluster_size'])=='1' and x.get('hardware') in (None, '', 'cpu') and x.get('tuned')==tuned and x.get('proprietary') in ('no', 'yes') and x.get('tags') and x.get('storage') in (None, 'native', 'cloud', 'memory', 'parquet', 'datalake', 'web') and 'in-memory' not in x.get('tags',[])]

def run(t,metric):
    if t is None: return None
    if metric=='cold': return t[0]
    return min(t[1:]) if t[1] is not None and t[2] is not None else None

def excludes(x,metric):
    tags=x.get('tags',[])
    if metric=='cold': return 'in-memory' in tags or 'no-cold' in tags
    if metric=='load': return not isinstance(x.get('load_time'),(int,float)) or x['load_time']<5 or 'stateless' in tags or 'in-memory' in tags
    if metric=='size': return not isinstance(x.get('data_size'),(int,float)) or x['data_size']<1e9
    return False

def complete(x):
    return len(x['result'])==43 and all(len(t)==3 and all(isinstance(v,(int,float)) and math.isfinite(v) and v>=0 for v in t) for t in x['result'])

def scores(rows):
    best={m:[min(run(x['result'][q],m) for x in rows if not x.get('fake') and not excludes(x,m) and run(x['result'][q],m) is not None) for q in range(43)] for m in ['cold','hot']}
    minload=min(x['load_time'] for x in rows if not excludes(x,'load'))
    minsize=min(x['data_size'] for x in rows if not excludes(x,'size'))
    def relative(x,m):
        fallback=2*max(300,*(run(t,m) or 0 for t in x['result']))
        return math.exp(sum(math.log((.01+(run(t,m) if run(t,m) is not None else fallback))/(.01+b)) for t,b in zip(x['result'],best[m]))/43)
    result=[]
    for x in rows:
        el,es,ec=(excludes(x,m) for m in ['load','size','cold'])
        logscore=(.8 if ec else .6)*math.log(relative(x,'hot'))
        if not ec: logscore+=.2*math.log(relative(x,'cold'))
        if not el: logscore+=.1*math.log(x['load_time']/minload)
        if not es: logscore+=.1*math.log(x['data_size']/minsize)
        score=math.exp(logscore/(1-.1*el-.1*es))
        z=dict(x,combined=score,complete=complete(x))
        if complete(x):
            z['hot_total']=sum(min(t[1:]) for t in x['result'])
            z['first_total']=sum(t[0] for t in x['result'])
        else: z['hot_total']=z['first_total']=None
        z['valid_qps']=x.get('concurrent_qps') if x.get('concurrent_qps',0) and x.get('concurrent_error_ratio')==0 and complete(x) else None
        result.append(z)
    result.sort(key=lambda x:x['combined'])
    for i,z in enumerate(result,1): z['combined_rank']=i
    return result

REF = set("duckdb umbra clickhouse heavyai hyper arc ursa cedardb chdb pgrust duckdb-vortex databend starrocks polars datafusion doris velox datafusion-vortex firebolt".split())
for machine in ['c6a.4xlarge', 'c6a.metal']:
    ranked = scores(selected(machine))
    print(machine, 'eligible', len(ranked), 'complete', sum(x['complete'] for x in ranked))
    for x in ranked:
        directory = x['source'].split('/')[0]
        keep = x['combined_rank'] <= 10 or directory in (REF if machine == 'c6a.4xlarge' else {'clickhouse', 'duckdb'})
        if keep:
            hot = f"{x['hot_total']:.3f}" if x['complete'] else 'N/A'
            first = f"{x['first_total']:.3f}" if x['complete'] else 'N/A'
            print(x['combined_rank'], f"{x['combined']:.3f}", x['system'],
                  x['date'], hot, first, x['load_time'], f"{x['data_size']/1e9:.3f}",
                  'valid QPS:', x['valid_qps'], 'source:', x['source'])
    leaders = sorted((x for x in ranked if x['complete']), key=lambda x: x['hot_total'])[:10]
    print('Top ten by hot total:', [(x['system'], round(x['hot_total'], 3)) for x in leaders])
    if machine == 'c6a.4xlarge':
        lookup = {x['source'].split('/')[0]: x for x in ranked}
        for q in range(43):
            print('Q', q, *(f"{min(lookup[s]['result'][q][1:]):.3f}"
                  for s in ['duckdb', 'umbra', 'clickhouse', 'elosdb', 'pgrust']))
```

## 3.9 Recompute the querybrew snapshot

Run this from the brewdb repository root. It reads only the committed timing snapshot and checks completion and sample counts before recomputing the displayed totals. It does not run an engine or download a dataset. Fresh measurements use the querybrew entry points in section 3.7 and retain their own binary/configuration identities.

```python
import json
from pathlib import Path
from statistics import median, quantiles

snapshot = json.loads(Path("docs/specs/baselines/querybrew-2026-11-03.json").read_text())
for name, suite in snapshot["suites"].items():
    for engine in ("brewdb", "duckdb", "pivotlake", "umbra", "elosdb"):
        rows = [r for r in suite["measurements"] if r["engine"] == engine]
        assert len(rows) == suite["expected_queries"]
        assert len({r["query"] for r in rows}) == suite["expected_queries"]
        assert all(r["state"] == "success" and len(r["client_total_ms"]) == 10 for r in rows)
        total = sum(median(r["client_total_ms"]) for r in rows) / 1000
        print(name, engine, f"{total:.4f} s")
    for row in suite["measurements"]:
        if row["engine"] == "brewdb" and row["query"] in ({"28.sql", "32.sql"} if name == "clickbench" else {"16.sql"}):
            values = row["client_total_ms"]
            q1, _, q3 = quantiles(values, n=4, method="inclusive")
            print(name, row["query"], f"median={median(values):.4f} ms", f"IQR={q3-q1:.4f} ms")
```
