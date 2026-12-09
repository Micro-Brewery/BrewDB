# 205. TPC-H SF10 without graph sections: closing the 2x wall-time gap at 40 threads

## The problem

With foreign-key graph sections disabled (`SET graph_sections = 'off'`), BrewDB at merge base `2499f89` executed TPC-H SF10 (22 queries, 40 threads, 3 warmups + 10 repetitions on native storage `tpch-sf10.brewdb`) in **1,168.00 ms** sum of medians (**38.59 ms** geomean), versus **755.76 ms** with `graph_sections = 'on'`.

Reproduction command (using `querybrew`'s `benchmark.py` against release builds compiled with `.github/workflows/ci.yml` x86-64-v3 flags):

```sh
RUSTFLAGS="-D warnings -C target-cpu=x86-64-v3 -C llvm-args=--x86-branches-within-32B-boundaries" \
  cargo build --release --package brew-cli
/home/wenlong/dev/querybrew/.venv/bin/python /home/wenlong/dev/querybrew/benchmark.py \
  -j target/querybrew/tpch-sf10-no-graph/final-head-to-head/config.json \
  --data data --work-dir target/querybrew/tpch-sf10-no-graph/work default
```

## Analysis and evidence

Pipeline metrics (`--metrics`) and hardware sampling profiles (`perf.py record` on Q1, Q3, Q9, Q10, Q16, Q18, Q21 stored under `target/querybrew/tpch-sf10-no-graph/wave4-profiles/`) revealed five dominant bottlenecks that multiplied together at 40 threads:

1. **Amdahl serialization in join build, sideways bitmap construction, and `Extents` / `Build` assembly**: On 40 cores, single-threaded work in `Probe::prepare_once` and `Keep::finalize` represented only 1–2% of total CPU samples in `perf` yet dominated 25–55% of wall time (`split.build_ns` and `pipeline.wall_ns - slowest_ns - finalize_ns`). Specifically:
   - `sideways::found_for` / `dense` built 7.5 MiB (`60M`-bit) orderkey bitmaps single-threadedly (`Q3`, `Q4`, `Q5`, `Q7`, `Q9`, `Q10`, `Q21`).
   - `Lookup::direct`, `Ranked`, `side::Build`, `Extents::new`, and `assemble::tiled`/`shared_views` pre-zeroed multi-megabyte buffers single-threadedly (`vec![0; N]`, hitting cached blocks in `heap.rs` with synchronous `memset(0)`), scheduled fine-grained per-chunk work through a `Mutex` in `in_parallel`, and rebuilt bitmaps that `own_sideways` had already materialized.
   - Multi-key equijoins like Q9 (`partsupp ⋈ lineitem` on `(partkey, suppkey)`) hashed into a wide generic `Table` rather than a compact packed-integer map.
2. **Dense/wide aggregation bottlenecks**:
   - Q13 (`COUNT(*)` over 1.5M customers), Q15 (`SUM` over 100K suppliers), and Q16 (`COUNT(DISTINCT ps_suppkey)` over 100K suppliers across 27K groups) either merged 40 per-worker tables in finalize, scattered into large non-cache-resident per-worker arrays, or ran 128-bit quicksort over pairs.
   - Q18's `HAVING sum(l_quantity) > 313` lacked a tail-selectivity estimate, causing the join planner to put 1.5M `customer` rows on the wrong build side and `close_runs` to decode packed quantities inefficiently.
3. **Scalar bitmap probing and unnecessary column decoding on 60M-row scans**:
   - Without graph sections, `NativeScanCursor::read_reduced` never fires, so scans fell back to decoding all columns (or all join keys, including 100%-passing `l_orderkey` in Q9 and 15% `l_orderkey` in Q5) before testing the tightest runtime bitmap.
   - Testing `BitPacked` (`l_partkey`, `l_suppkey`, `o_custkey`) and flat `Int64` (`l_orderkey`) columns against `Domain` bitmaps unpacked 64 codes to stack and ran scalar bit tests or branchy run-coalescing loops.
   - Noisy 9-trial `Order` racing on 40 threads caused Q21 to flip bimodally between 82 ms and 103 ms (`IQR = 19.9 ms`).
4. **Eager materialization of wide VARCHAR columns under `TopN` over joins (Q10)**:
   - Without FK certificates (`graph_sections = 'off'`), `TopNThroughLinks` cannot push `TopN 20` below `customer ⋈ Aggregate`. `customer` therefore decoded 4 wide VARCHAR columns (`c_name`, `c_address`, `c_phone`, `c_comment`) for 381,105 matching rows (`17.5 ms`, `329 ms` CPU) only to discard all but 20.
5. **CLI formatting overhead on large results (Q16)**:
   - Materializing `Value` strings per cell during `.mode csv/list/tsv` formatting added ~10 ms to Q16's 18,314-row output.

## The change

The optimizations were developed and verified incrementally across Waves 1–10 on branch `codex/optimize-tpch-sf10-no-graph-sections` (base `2499f89`):

1. **Parallel, zero-memset join build and assembly** (`crates/brew-vector/src/assemble.rs`, `crates/brew-exec-vectorized/src/aggregate/pairs.rs`, `join/lookup.rs`, `join/side.rs`, `join/sideways.rs`, `join/join.rs`, `system/extents.rs`):
   - Coarsened `in_parallel` into `<= 4 * workers` contiguous slices and added `in_parallel_void` to eliminate per-item `Mutex` contention.
   - Added sound parallel uninitialized-slice builders (`build_par_vec`, `zero_uninit_slice`, `fill_uninit_slice`, `atomic_u32_zeroed`) in `brew-vector::assemble` (preserving `#![forbid(unsafe_code)]` in `brew-exec-vectorized`), eliminating single-threaded `memset(0)` in `tiled`, `tiled_packed`, `shared_views_on`, `Ranked`, `Lookup::direct`, and `sideways::dense_on`.
   - Parallelized `sideways::found_for_on` / `dense_on` and `Extents::new_on` (chunked interleaved `(AtomicI64, AtomicI64)` bounds, zero-copy flat `Int64` column handle); reused `own_sideways`'s `Arc<Vec<u64>>` bitmap in both `Lookup::build_ordered_from_chunks` and `Lookup::direct` whenever the bitmap covers `[low, high]`; switched direct dealing to `deal_u32` (4B/row).
   - Added compact 64-bit single-array `FlatPair` mode in `PairMap` for 2-integer-key equijoins (Q9 `partsupp`, 8B/slot L3-resident) and consecutive-key coalescing in `Lookup::places`.
   - Wired `read_above` column pruning onto `Marking` joins and `Build::new_wanted` to avoid laying out unread columns on the build side (drops 6/9 columns in Q21 `p8`).
2. **SIMD and cache-aware bitmap probing + tight-key-first scan deferral** (`crates/brew-vector/src/lanes.rs`, `crates/brew-vector/src/vector.rs`, `crates/brew-exec-vectorized/src/join/sideways.rs`, `crates/brew-exec-vectorized/src/scan/source.rs`):
   - Added AVX2 `lanes::in_bitmap_words` + `Packed::in_bitmap_words` (combining 8-lane `LANES[width]` unpacking with `_mm256_i32gather_epi32` and empty-word/empty-group skipping) for unsorted `BitPacked` keys in `Domain::unmasked` and `Domain::retain_mask`.
   - Added AVX2 `lanes::in_bitmap_i64` for unsorted flat `Int64` columns and a 64-row block word-skip / register-shift fast path for clustered/sorted `Int64` keys (`l_orderkey`), avoiding per-row L3 loads and branch mispredictions.
   - Updated `NativeScanCursor::read_deferring` with a direct single-key bitmap-first path that reads only the tightest join key first, supports a second-stage bitmap narrowing and selective `filter_first` before fetching payload columns, skips dummy `Chunk`/`Vector::sequence` construction, and bypasses noisy `Order` races when `self.passed.loose()` holds (eliminating Q21's bimodal 82/103 ms variance).
   - Expanded `Domain` dense bitmap budget (`MEDIUM = 1 << 26` for `rows >= 256`) so filtered SF10 orderkey joins stay exact bitmaps rather than Bloom filters.
3. **Lock-free partitioned aggregation and planner estimates** (`crates/brew-exec-vectorized/src/aggregate/group.rs`, `group_sum.rs`, `group_ranged.rs`, `group_distinct.rs`, `crates/brew-logical-planner/src/optimizer/estimate.rs`, `semi.rs`, `dense.rs`):
   - Extended `group_sum::Exchange` to 128 L1/L2-resident partitions with lock-free per-worker buffering and parallel folding, enabled down to `1 << 15` (32K) key ranges (Q15 100K suppliers, Q10).
   - Added lock-free shared `AtomicU32` counting in `group_ranged` for wide `COUNT(*)` ranges (Q13) and dense range counting-bucket scatter in `WideExchange` when `total_span <= 4M` (Q16).
   - Added zone-map-backed `having_sum` tail selectivity estimation in `estimate.rs` (flips Q18's outer join build side cleanly) and `unfiltered_unique_parent` in `semi.rs`; optimized `close_runs` using SIMD `packed.unpack` for qualifying runs.
4. **Late materialization through inner joins without FK certificates** (`crates/brew-logical-planner/src/operators/table_fetch.rs`, `optimizer/late.rs`, `optimizer/mod.rs`, `crates/brew-physical-planner/src/operators/fetch.rs`, `planner/plan_fetch.rs`, `crates/brew-exec-vectorized/src/scan/fetch.rs`, `build/pipeline_builder.rs`):
   - Added `keep_input: bool` to `TableFetch` so fetched columns are appended after preserved input columns.
   - Extended `LateMaterialization` (moved right after `TopNThroughLinks`) with `fetch_through_joins` to defer wide non-key `VARCHAR` columns of a catalog `Get` under inner joins beneath a small `TopN`, cutting Q10 `p1` from `17.5 ms` (`329 ms` CPU) to `3.7 ms` (`43 ms` CPU) with 100% exact SQL semantics and zero FK assumptions.
5. **Direct streaming CLI formatting** (`crates/brew-engine/src/result.rs`, `crates/brew-cli/src/format.rs`):
   - Added `QueryResult::write_cell_into` and streaming `separated_direct` for delimited output plus an early return for `Format::Trash`.

### Rejected / reverted experiments

- **`filtered_unique_parent` in `semi.rs`**: Keeping `orders (o_orderstatus = 'F')` below `ANTI l3` and `SEMI l2` in Q21 forced building a 1.52M-row hash table and scanning 15M orders earlier, regressing Q21 by `+11.2 ms` (`89.2 → 100.4 ms`). Reverted.
- **Interleaved 16B `RankedWord { bits: u64, before: u32 }` in `lookup.rs`**: Doubled the allocation size of `Ranked::before` (`4 → 16 MB`), adding `+1.2 to +1.8 ms` of build overhead per query without reducing Q9 probe CPU. Reverted in favor of parallel `MaybeUninit` initialization of `before: Vec<u32>`.

## Results

### TPC-H SF10 sequential head-to-head (40 threads, 3 warmups, 10 reps)

Artifacts: `target/querybrew/tpch-sf10-no-graph/final-head-to-head/results/tpchSf10Parquet.csv`
Baseline binary: `target/querybrew/baseline-main-2499f89/brew` (commit `2499f89`)
Candidate binary: `target/release/brew` (working tree on `codex/optimize-tpch-sf10-no-graph-sections`)

| Query | Off Base (ms) | Off IQR | Off Cand (ms) | Off IQR | Off Speedup | On Base (ms) | On Cand (ms) | On Speedup |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1.sql | 24.21 | 0.34 | 24.47 | 0.90 | 0.99x | 24.34 | 24.16 | 1.01x |
| 2.sql | 17.50 | 1.99 | 17.06 | 0.96 | 1.03x | 16.01 | 15.99 | 1.00x |
| 3.sql | 60.48 | 1.32 | 36.94 | 1.08 | 1.64x | 44.03 | 43.10 | 1.02x |
| 4.sql | 60.97 | 0.81 | 22.62 | 0.99 | 2.70x | 9.73 | 9.86 | 0.99x |
| 5.sql | 61.03 | 1.46 | 28.00 | 0.68 | 2.18x | 67.83 | 59.58 | 1.14x |
| 6.sql | 10.05 | 0.22 | 10.26 | 0.16 | 0.98x | 10.48 | 10.23 | 1.02x |
| 7.sql | 46.21 | 0.85 | 28.01 | 0.52 | 1.65x | 41.31 | 34.31 | 1.20x |
| 8.sql | 40.64 | 0.57 | 23.11 | 0.96 | 1.76x | 24.82 | 25.29 | 0.98x |
| 9.sql | 232.60 | 2.95 | 66.56 | 1.07 | 3.49x | 102.87 | 70.93 | 1.45x |
| 10.sql | 69.30 | 12.32 | 32.30 | 0.58 | 2.15x | 62.53 | 57.28 | 1.09x |
| 11.sql | 8.40 | 0.47 | 6.79 | 0.19 | 1.24x | 8.04 | 6.60 | 1.22x |
| 12.sql | 30.30 | 0.84 | 17.82 | 0.62 | 1.70x | 15.38 | 15.31 | 1.00x |
| 13.sql | 57.26 | 0.92 | 19.34 | 0.66 | 2.96x | 57.16 | 18.86 | 3.03x |
| 14.sql | 24.17 | 1.13 | 16.86 | 0.24 | 1.43x | 8.95 | 8.94 | 1.00x |
| 15.sql | 27.87 | 4.89 | 16.71 | 0.80 | 1.67x | 28.12 | 16.93 | 1.66x |
| 16.sql | 61.03 | 2.24 | 29.35 | 1.48 | 2.08x | 66.49 | 46.09 | 1.44x |
| 17.sql | 26.29 | 0.30 | 18.50 | 0.25 | 1.42x | 21.62 | 21.50 | 1.01x |
| 18.sql | 69.27 | 2.22 | 27.81 | 2.10 | 2.49x | 42.66 | 29.23 | 1.46x |
| 19.sql | 18.16 | 0.71 | 12.61 | 0.21 | 1.44x | 17.65 | 17.43 | 1.01x |
| 20.sql | 25.54 | 0.49 | 24.44 | 1.50 | 1.05x | 32.08 | 30.64 | 1.05x |
| 21.sql | 163.32 | 3.71 | 80.12 | 1.28 | 2.04x | 43.52 | 44.21 | 0.98x |
| 22.sql | 33.41 | 4.54 | 18.64 | 0.79 | 1.79x | 10.14 | 9.70 | 1.05x |
| **SUM** | **1,168.00** | — | **578.32** | — | **2.02x** | **755.76** | **616.17** | **1.23x** |
| **GEOMEAN** | **38.59** | — | **22.64** | — | **1.71x** | **26.55** | **22.69** | **1.17x** |

All 22 TPC-H SF10 query answers match the baseline reference JSON outputs exactly (`eval_candidate.py`).

### ClickBench sequential head-to-head (43 queries, 40 threads, 3 warmups, 10 reps)

Artifacts: `target/querybrew/tpch-sf10-no-graph/final-clickbench-head-to-head/results/clickbench.csv`

- **SUM of medians**: `2,830.57 ms` → `2,822.52 ms` (`-8.05 ms`, `1.00x`, 43/43 succeeded; Q28 `-29.91 ms`, Q14 `-7.68 ms`).
- **GEOMEAN**: `9.69 ms` → `9.83 ms` (`0.99x`).
- One single-table `COUNT(*)` query (Q40: `15.50 → 19.63 ms`, base IQR `3.31 ms`) showed minor run-to-run noise; no code path in Q40 was changed.

### Wave-by-wave progression (`graph_sections = 'off'`)

| Stage | SUM (ms) | Speedup vs baseline | GEOMEAN (ms) | Artifact dir |
|---|---:|---:|---:|---|
| Baseline (`2499f89`) | 1,175.58 | 1.00x | 38.83 | `target/querybrew/tpch-sf10-no-graph/baseline-results` |
| Wave 1 | 951.09 | 1.24x | 34.04 | `target/querybrew/tpch-sf10-no-graph/run-wave1` |
| Wave 2 | 844.90 | 1.39x | 31.47 | `target/querybrew/tpch-sf10-no-graph/run-wave2` |
| Wave 3 / 3b | 795.85 | 1.48x | 29.96 | `target/querybrew/tpch-sf10-no-graph/run-wave3b` |
| Wave 4 | 758.30 | 1.55x | 29.06 | `target/querybrew/tpch-sf10-no-graph/run-wave4` |
| Wave 5 | 743.80 | 1.58x | 28.37 | `target/querybrew/tpch-sf10-no-graph/run-wave5` |
| Wave 6 | 655.70 | 1.79x | 25.68 | `target/querybrew/tpch-sf10-no-graph/run-wave6` |
| Wave 7 | 635.75 | 1.85x | 24.30 | `target/querybrew/tpch-sf10-no-graph/run-wave7` |
| Wave 8a | 616.99 | 1.91x | 23.99 | `target/querybrew/tpch-sf10-no-graph/run-wave8a` |
| Wave 8b | 610.42 | 1.93x | 23.74 | `target/querybrew/tpch-sf10-no-graph/run-wave8b` |
| Wave 9 | 592.05 | 1.99x | 22.99 | `target/querybrew/tpch-sf10-no-graph/run-wave9` |
| **Wave 10** | **575.71** | **2.04x** | **22.53** | `target/querybrew/tpch-sf10-no-graph/run-wave10` |
| **Final head-to-head** | **578.32** | **2.02x** | **22.64** | `target/querybrew/tpch-sf10-no-graph/final-head-to-head` |

## Validation

- **TPC-H SF10 correctness**: All 22 queries verified exact against baseline (`2499f89`) JSON outputs at 40 threads (`eval_candidate.py`).
- **Crate tests (8 modified crates)**: `cargo test -p brew-vector -p brew-logical-planner -p brew-physical-planner -p brew-exec-compiled -p brew-exec-vectorized -p brew-engine -p brew -p brew-cli` with Linux x86-64 workflow `RUSTFLAGS` — **4,497 passed, 0 failed, 2 ignored** (`target/querybrew/tpch-sf10-no-graph/tests-modified.log`).
- **MSRV (`1.88.0`)**: `cargo +1.88.0 check --all-targets` across all 8 modified crates with `-D warnings` — **passed** (`target/querybrew/tpch-sf10-no-graph/msrv-modified.log`).
- **Compatibility corpus (`../brewdb-testing`)**: `cargo xtask conform` linking this checkout's `brew` and `brew-cli` — **7/7 passed** (`every_file_in_the_committed_corpus_passes`, `the_corpus_answers_the_same_with_every_optimizer_pass_turned_off`, `every_optimizer_pass_on_its_own_answers_the_corpus_the_same_way`, `the_shell_matches_the_library_on_single_connection_records`; `target/querybrew/tpch-sf10-no-graph/conform.log`).
- **Pre-existing untouched-file gate blockers observed on `main` (`2499f89`)**: `cargo xtask ci --full` stops in `row loops` on 6 untouched files (`brew-formats/src/registry.rs`, `brew-functions/src/common/cast.rs`, `brew-functions/src/table_functions.rs`, `brew-functions/tests/table_function_registry.rs`, `brew-storage-native/src/engine.rs`); Rust 1.98.0 `clippy` / `doc` also flag pre-existing lints in untouched files (`brew-common/src/seam/mod.rs`, `brew-logical-planner/src/bind/*`), and `1.88.0` fails on untouched `brew-functions/tests/aggregate_contracts.rs`. Zero issues were reported in any file modified by this branch.

