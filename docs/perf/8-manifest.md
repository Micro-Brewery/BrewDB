# 8. Columnar manifests, row manifests and batched AddFiles

For 8,192 files, restoring column batches took 1.37 ms versus 2.36 ms for the row manifest (42.1% less time). Peak incremental heap dropped 78.8% to 429,716 bytes and retained heap dropped 68.3% to 363,764 bytes. Both snapshots took 142,345 bytes, 8.5% more than AddFiles. A 64-file snapshot still took 4.7 times the space of its commit.

**Write cost.** Sealing columns during construction moved work out of the encoder. At 8,192 files the first encode took 41.6% less time, but construction took 50.8% longer. Together they took 12.3% longer than the row version. Combined time also rose 10.8% at 1,024 entries. The change at 65,536 was small (+0.7%). Cached encode medians increased at 64 and 1,024 entries, both by less than 0.1 µs.

**Read cost.** Exporting all owned files took 13–48% longer across all sizes. This forces column readers to recreate each object and its partition bytes. Summing sizes through borrowed file views took 40% longer at 8,192 and also regressed for smaller leaves. At 65,536 it took 40% less time. Partition export slowed at 64 and 1,024 entries and improved at 65,536. Its 8,192-entry quartile intervals overlap. These measurements use the public iterator, so they do not measure a dedicated vector aggregate.

## Measurement

Each run uses one table with 16 partitions. Sequential file numbers, a common generation, sequence bounds, schema, sort order and partition spec let the commit share layout metadata and the Vortex writer encode six numeric columns as constants. Other distributions may behave differently. Each manifest has one full leaf, no removals and no inline tail. These measurements cover in-memory calls on one core, excluding storage, checkpoint replay, SQL and concurrent readers.

- `base` wraps the entries in a single M2.2b AddFiles action. Its decoder returns a commit. Both manifest decoders restore a queryable root including validation, removal state and a reference to the original encoded leaf.
- `row` holds one shared file object per physical row. `col` retains column batches and borrows fields on demand. Changes to validation and file number deduplication also affect restoration time.
- Build consumes an already allocated input vector. First encode starts with a fresh object. Build + encode times a second, independent construction through first encoding. The output and its source both remain live. Cached encode reuses the original sealed leaf. Source input preparation, verification, and dropping returned objects are outside the timer.
- The warm reads sum live file sizes, return owned descriptions for partition 9, and export every owned description. Each result is compared with the source. Both manifest builds emit identical root and leaf bytes for each size.
- Tables show medians [Q1, Q3] with inclusive linear interpolation. Each version ran twice in forward then reverse order pinned to logical CPU 16, with four warmups followed by 15 samples per size per pass. An earlier run invalidated by a source edit remains under `prelim/`. No timed results from the final run were dropped. A separate System allocator probe records peak live requested bytes above the start of each operation and the net retained bytes after decode. It excludes already resident inputs, allocator overhead and RSS. Build + encode includes the effect of releasing the input vector. The reported heap sample follows four warmups.

## Writing and restoring in microseconds

| Entries | Version | Bytes | Build | First encode | Build + encode | Cached encode | Decode |
|---:|:---|---:|---:|---:|---:|---:|---:|
| 64 | base | 1,105 | 0.11 [0.06, 0.18] | 11.90 [6.74, 17.45] | 16.15 [6.45, 16.93] | – | 25.98 [12.28, 31.72] |
| 64 | row | 5,175 | 9.76 [9.62, 9.89] | 46.47 [44.57, 48.39] | 52.69 [52.00, 56.87] | 0.34 [0.33, 0.35] | 47.55 [46.80, 48.27] |
| 64 | col | 5,175 | 15.39 [15.06, 15.56] | 37.95 [37.01, 40.09] | 50.40 [49.64, 54.40] | 0.41 [0.39, 0.42] | 37.94 [37.47, 38.98] |
| 1,024 | base | 16,466 | 0.07 [0.06, 0.09] | 126.65 [120.59, 148.70] | 127.40 [124.64, 148.00] | – | 195.55 [191.12, 206.43] |
| 1,024 | row | 20,105 | 146.28 [139.64, 147.26] | 151.34 [144.63, 156.03] | 285.13 [278.42, 289.99] | 0.47 [0.44, 0.53] | 318.57 [311.47, 328.81] |
| 1,024 | col | 20,105 | 224.50 [214.68, 228.22] | 99.68 [96.03, 104.75] | 315.84 [307.33, 327.30] | 0.48 [0.46, 0.49] | 202.47 [194.05, 205.11] |
| 8,192 | base | 131,154 | 0.11 [0.10, 0.12] | 1033.50 [1028.79, 1046.26] | 1025.73 [1022.58, 1035.82] | – | 1569.56 [1561.33, 1589.05] |
| 8,192 | row | 142,345 | 1165.88 [1163.20, 1169.42] | 882.90 [878.01, 887.59] | 2030.44 [2026.85, 2040.53] | 0.81 [0.76, 0.89] | 2359.57 [2349.41, 2368.46] |
| 8,192 | col | 142,345 | 1758.06 [1753.23, 1774.57] | 515.67 [511.08, 523.47] | 2279.26 [2269.61, 2474.95] | 0.79 [0.74, 0.88] | 1367.02 [1357.32, 1378.33] |
| 65,536 | base | 1,048,659 | 0.12 [0.11, 0.14] | 9289.00 [9211.45, 9444.21] | 9591.16 [9475.95, 9842.34] | – | 15404.55 [15254.72, 15650.73] |
| 65,536 | row | 1,131,018 | 11140.90 [10856.14, 11738.56] | 7670.32 [7292.00, 7861.86] | 18831.44 [18489.07, 19545.40] | 3.11 [2.83, 3.64] | 22349.22 [21759.82, 23207.87] |
| 65,536 | col | 1,131,018 | 15027.75 [14985.06, 15244.48] | 4187.16 [4160.30, 4254.60] | 18959.75 [18892.74, 19107.60] | 1.96 [1.84, 2.12] | 10794.44 [10767.32, 10893.85] |

## Warm reads in microseconds

| Entries | Version | Sum sizes | Select partition | Export all |
|---:|:---|---:|---:|---:|
| 64 | row | 0.19 [0.18, 0.20] | 0.81 [0.76, 0.83] | 6.02 [5.50, 6.26] |
| 64 | col | 0.35 [0.34, 0.36] | 1.01 [0.99, 1.04] | 7.65 [7.49, 7.74] |
| 1,024 | row | 1.26 [1.09, 1.33] | 7.82 [7.58, 7.96] | 68.62 [62.48, 75.18] |
| 1,024 | col | 3.45 [3.32, 3.52] | 8.62 [8.43, 8.86] | 101.59 [90.00, 107.10] |
| 8,192 | row | 19.10 [18.88, 19.51] | 49.43 [44.81, 50.11] | 513.16 [460.20, 556.25] |
| 8,192 | col | 26.77 [25.07, 26.94] | 47.85 [47.55, 48.03] | 668.24 [663.50, 698.87] |
| 65,536 | row | 336.21 [317.33, 352.83] | 457.03 [438.32, 501.56] | 5004.66 [4201.17, 5289.38] |
| 65,536 | col | 201.56 [201.00, 208.39] | 369.56 [360.22, 376.81] | 5671.12 [5602.56, 5791.75] |

## Incremental heap in bytes

| Entries | Version | First encode peak | Build + encode peak | Decode peak | Decode retained | Export peak |
|---:|:---|---:|---:|---:|---:|---:|
| 64 | base | 2,048 | 2,096 | 13,216 | 12,080 | – |
| 64 | row | 15,072 | 16,936 | 16,672 | 9,288 | 7,424 |
| 64 | col | 15,072 | 14,032 | 9,896 | 6,132 | 7,424 |
| 1,024 | base | 32,768 | 32,816 | 212,744 | 192,560 | – |
| 1,024 | row | 94,333 | 134,872 | 254,600 | 143,688 | 118,784 |
| 1,024 | col | 43,056 | 89,416 | 56,980 | 48,372 | 118,784 |
| 8,192 | base | 262,144 | 262,192 | 1,700,824 | 1,540,144 | – |
| 8,192 | row | 681,549 | 1,078,184 | 2,029,400 | 1,147,208 | 950,272 |
| 8,192 | col | 423,576 | 695,832 | 429,716 | 363,764 | 950,272 |
| 65,536 | base | 2,097,152 | 2,097,200 | 13,606,464 | 12,320,816 | – |
| 65,536 | row | 3,379,248 | 8,625,680 | 16,228,800 | 9,175,368 | 7,602,176 |
| 65,536 | col | 3,379,248 | 5,510,352 | 3,430,752 | 2,906,048 | 7,602,176 |

## Build identities

The two baselines are `c93fa08c` (AddFiles) and `5fbf0379` (row). The column build uses `f94099bd`. SHA-256 digests identify the combined candidate source list and individual binaries.

```text
8c4e2f8ef3f4c907631374e003d00e02db7498bb279e1a0d0c76a9b554aa7122  input.hash
fa03be1a5fab9e276162f4ca564e1e5482fca7dd87a043e354031df6343e4723  base/time
b585f323df108ec5571d2feb76e04faee392be882c4a64e9508f37ab41a4de78  base/mem
1f0120ae1b59210169e0b4ac07dd73ccdf19703ad435e2302624cd58aa1ab500  row/time
e8c8706c1f03d0f9d7103809dc179fc87394e68d7c9874d12f3e6f6aa9ec15cf  row/mem
d6a79a2d60800858e906cf519ab6b259961331e9070d698162f348814a26b9f2  col/time
c932ab3d5b7a0f2efe041093dec4295df62022d64d3a3b571e8248a35b6243ea  col/mem
```

## Reproduction

Linux x86-64, Intel Xeon Platinum 8168, Rust 1.98.1. The measurements used optimized standalone builds of each revision's Cellar and Vortex libraries against shared release dependencies. Raw data and binaries are under `target/querybrew/manifest39/finalb/`. No hardware counters were collected. The following commands reproduce the comparison with Cargo release libraries. Save the Rust block as `bench.rs` under that directory. Set `COL` to the candidate revision containing this report.

```bash
set -eu
D=$PWD/target/querybrew/manifest39/finalb
for pair in base:c93fa08c row:5fbf0379 col:"$COL"; do
  v=${pair%:*}
  mkdir -p "$D/$v/src"
  git archive "${pair#*:}" | tar -xC "$D/$v/src"
  (
    cd "$D/$v/src"
    export CARGO_TARGET_DIR="$D/$v/target"
    cargo build --release --locked -p brew-cellar -p brew-common
    t=$CARGO_TARGET_DIR/release
    for k in mem time; do
      rustc -O --edition=2024 --cfg "$v" --cfg "$k" "$D/bench.rs" \
        -L dependency="$t/deps" --extern brew_cellar="$t/libbrew_cellar.rlib" \
        --extern brew_common="$t/libbrew_common.rlib" -o "$D/$v/$k"
    done
  )
  (cd "$D/$v" && DUMP=1 taskset -c 16 ./mem >memory.csv)
  : >"$D/$v/timing.csv"
done
cd "$D"
for f in row/*.{root,leaf}; do cmp "$f" "col/${f#row/}"; done
for v in base row col col row base; do
  taskset -c 16 "./$v/time" >>"$v/timing.csv"
done
```

CSV fields are entries, encoded bytes, build, first encode, combined write, cached encode, decode, net retained, sum, partition and export. Timing rows use nanoseconds and heap rows use bytes. Zero fills unavailable fields.

<details>
<summary>Benchmark driver</summary>

The imports below target the measured revisions. From M2.2e onward, also import `Column` and `ColumnId` from `brew_common`.

```rust
#![allow(unused)]
use brew_cellar::*;
use brew_common::{Field, LogicalType};
use std::{
    hint::black_box,
    num::{NonZeroU64, NonZeroUsize},
    time::Instant,
};
#[cfg(mem)]
mod meter {
    use std::{
        alloc::{GlobalAlloc, Layout, System},
        sync::atomic::{AtomicUsize, Ordering::Relaxed},
    };
    #[global_allocator]
    static A: Heap = Heap;
    struct Heap;
    pub static LIVE: AtomicUsize = AtomicUsize::new(0);
    static MAX: AtomicUsize = AtomicUsize::new(0);
    unsafe impl GlobalAlloc for Heap {
        unsafe fn alloc(&self, l: Layout) -> *mut u8 {
            let p = unsafe { System.alloc(l) };
            if !p.is_null() {
                MAX.fetch_max(LIVE.fetch_add(l.size(), Relaxed) + l.size(), Relaxed);
            }
            p
        }
        unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
            LIVE.fetch_sub(l.size(), Relaxed);
            unsafe { System.dealloc(p, l) }
        }
        unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
            let q = unsafe { System.realloc(p, l, n) };
            if !q.is_null() {
                LIVE.fetch_sub(l.size(), Relaxed);
                MAX.fetch_max(LIVE.fetch_add(n, Relaxed) + n, Relaxed);
            }
            q
        }
    }
    pub fn run<T>(f: impl FnOnce() -> T) -> (T, usize) {
        let before = LIVE.load(Relaxed);
        MAX.store(before, Relaxed);
        let result = f();
        (result, MAX.load(Relaxed) - before)
    }
}
#[cfg(time)]
fn run<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let t = Instant::now();
    let result = black_box(f());
    (result, t.elapsed().as_nanos() as usize)
}
#[cfg(mem)]
use meter::run;
fn main() {
    let table_id = TableId::from_u128(0x0123456789ab7cde8fab0123456789ab);
    let id = ColumnId::new(1);
    let md = TableMetadata::try_new(TableMetadataParts {
        table_id,
        format_version: 1,
        features: Default::default(),
        schemas: vec![TableSchema {
            id: 1,
            columns: vec![Column {
                id,
                field: Field::non_null("k", LogicalType::Int32),
            }],
        }],
        current_schema_id: 1,
        last_column_id: id,
        primary_key: vec![],
        partition_specs: vec![PartitionSpec {
            id: 1,
            fields: vec![PartitionField {
                source_id: id,
                transform: PartitionTransform::Identity,
            }],
        }],
        default_partition_spec_id: 1,
        sort_orders: vec![SortOrder {
            id: 1,
            fields: vec![],
        }],
        default_sort_order_id: 1,
        ttl: None,
        properties: Default::default(),
    })
    .unwrap();
    for n in [64usize, 1024, 8192, 65536] {
        let files: Vec<_> = (0..n)
            .map(|i| DataFile {
                file_seq: FileSeq(NonZeroU64::new(i as u64 + 1).unwrap()),
                generation_id: GenerationId(NonZeroU64::MIN),
                row_count: 1_000_000 + (i % 128) as u64,
                byte_size: 64_000_000 + ((i * 7919) % 1_000_000) as u64,
                min_seq: SequenceNumber::new(1),
                max_seq: SequenceNumber::new(7),
                schema_id: 1,
                partition_spec_id: 1,
                sort_order_id: 1,
                partition: vec![Some(((16 * i / n) as i32).to_be_bytes().to_vec())],
            })
            .collect();
        let tags = [Some(9i32.to_be_bytes().to_vec())];
        let expected = files
            .iter()
            .filter(|f| f.partition == tags)
            .cloned()
            .collect::<Vec<_>>();
        let sum: u128 = files.iter().map(|f| f.byte_size as u128).sum();
        #[cfg(base)]
        let build = |v| Commit {
            table_id,
            number: CommitNumber::new(4),
            txn_id: TxnId::from_u128(0xfedcba98765473218abc9876543210ff),
            seq_high_water: SequenceNumber::new(7),
            actions: vec![Action::AddFiles(v)],
        };
        #[cfg(not(base))]
        let build = |v| {
            ManifestRoot::new(table_id, NonZeroUsize::new(n).unwrap())
                .with_changes(&md, v, &[])
                .unwrap()
        };
        for j in 0..if cfg!(mem) { 5 } else { 19 } {
            let input = files.clone();
            let (src, b) = run(|| build(black_box(input)));
            let (wire, w) = run(|| black_box(&src).encode().unwrap());
            let input = files.clone();
            let ((fresh, other), both) = run(|| {
                let value = build(black_box(input));
                let image = value.encode().unwrap();
                (value, image)
            });
            #[cfg(mem)]
            let before = meter::LIVE.load(std::sync::atomic::Ordering::Relaxed);
            #[cfg(base)]
            let (dst, r) = run(|| Commit::decode(black_box(&wire)).unwrap());
            #[cfg(not(base))]
            let (dst, r) =
                run(|| ManifestRoot::decode(&md, black_box(&wire.root), &wire.leaves).unwrap());
            #[cfg(mem)]
            let held = meter::LIVE.load(std::sync::atomic::Ordering::Relaxed) - before;
            #[cfg(time)]
            let held = 0;
            #[cfg(base)]
            let (size, c, q, p, s) = {
                assert_eq!(dst, src);
                assert_eq!(wire, other);
                (wire.len(), 0, 0, 0, 0)
            };
            #[cfg(not(base))]
            let (size, c, q, p, s) = {
                assert_eq!(wire.leaves.len(), 1);
                assert_eq!(wire.root, other.root);
                assert_eq!(wire.leaves, other.leaves);
                if j == 0 && std::env::var_os("DUMP").is_some() {
                    std::fs::write(format!("{n}.root"), &wire.root).unwrap();
                    std::fs::write(format!("{n}.leaf"), &wire.leaves[0]).unwrap();
                }
                let (again, c) = run(|| black_box(&src).encode().unwrap());
                assert_eq!(again.root, wire.root);
                assert_eq!(again.leaves, wire.leaves);
                #[cfg(row)]
                let (total, q) = run(|| {
                    black_box(&dst)
                        .files()
                        .map(|f| f.byte_size as u128)
                        .sum::<u128>()
                });
                #[cfg(col)]
                let (total, q) = run(|| {
                    black_box(&dst)
                        .files()
                        .map(|f| f.byte_size() as u128)
                        .sum::<u128>()
                });
                let (part, p) = run(|| {
                    black_box(&dst)
                        .files_for_partition(1, black_box(&tags))
                        .map(|f| f.to_owned())
                        .collect::<Vec<DataFile>>()
                });
                let (all, s) = run(|| {
                    black_box(&dst)
                        .files()
                        .map(|f| f.to_owned())
                        .collect::<Vec<DataFile>>()
                });
                assert_eq!(total, sum);
                assert_eq!(part, expected);
                assert_eq!(all, files);
                (wire.root.len() + wire.leaves[0].len(), c, q, p, s)
            };
            if j >= 4 {
                println!("{n},{size},{b},{w},{both},{c},{r},{held},{q},{p},{s}");
            }
        }
    }
}
```

</details>
