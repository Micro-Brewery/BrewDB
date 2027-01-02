# 8. Manifest snapshots and batched AddFiles

At 8,192 files, a root and leaf took 142,345 bytes, 8.5% more than a batched AddFiles commit. First encoding took 14.1% less time, while full reconstruction took 54.2% more time. Peak incremental heap grew by 160% on write and 19% on read. Re-encoding a root with its unchanged leaf cached took 0.88 µs and allocated 272 peak bytes. The cached leaf itself still occupies memory.

Uniform numeric columns account for most of the initial space penalty. Encoding those columns as constants reduced the 8,192-file image from 437,177 to 142,345 bytes and cut first encode time by 46%. This data has six constant numeric columns. More heterogeneous data may benefit less. At 64 files the final snapshot still used 4.68 times the bytes and took 7.27 times the write time of the commit. Keep the compact append path for small changes. These measurements do not establish a crossover for inline manifest entries.

| Files | Codec | Bytes | Encode µs | Decode µs | Cached encode µs | Encode peak B | Decode peak B | Cached peak B |
|---:|:---|---:|---:|---:|---:|---:|---:|---:|
| 64 | AddFiles | 1105 | 6.71 [6.67, 6.80] | 12.19 [11.94, 12.41] | – | 2048 | 13216 | – |
| 64 | Before constants | 7391 | 51.78 [49.26, 54.18] | 49.97 [49.60, 51.63] | 0.32 [0.30, 0.33] | 20733 | 18649 | 272 |
| 64 | Root + leaf | 5175 | 48.76 [45.90, 51.77] | 46.01 [45.08, 46.80] | 0.31 [0.29, 0.33] | 15072 | 16672 | 272 |
| 1024 | AddFiles | 16466 | 126.61 [124.24, 130.36] | 192.74 [188.47, 200.52] | – | 32768 | 212744 | – |
| 1024 | Before constants | 56889 | 243.37 [231.47, 250.92] | 416.43 [401.87, 426.31] | 0.45 [0.42, 0.47] | 197358 | 254600 | 272 |
| 1024 | Root + leaf | 20105 | 155.92 [151.71, 161.60] | 341.78 [333.82, 345.44] | 0.45 [0.42, 0.49] | 94333 | 254600 | 272 |
| 8192 | AddFiles | 131154 | 1024.79 [1016.71, 1042.37] | 1533.16 [1521.91, 1569.92] | – | 262144 | 1700824 | – |
| 8192 | Before constants | 437177 | 1630.06 [1624.13, 1632.66] | 3041.76 [3031.21, 3051.63] | 0.83 [0.77, 0.90] | 1555182 | 2029400 | 272 |
| 8192 | Root + leaf | 142345 | 880.21 [874.20, 886.43] | 2364.55 [2358.80, 2378.15] | 0.88 [0.83, 1.05] | 681549 | 2029400 | 272 |
| 65536 | AddFiles | 1048659 | 9232.38 [9169.83, 9300.09] | 13904.96 [13790.00, 14077.92] | – | 2097152 | 13606464 | – |
| 65536 | Before constants | 3489899 | 13582.85 [13507.72, 13768.69] | 26562.83 [26370.39, 27169.35] | 2.72 [2.60, 2.92] | 8551248 | 16228800 | 272 |
| 65536 | Root + leaf | 1131018 | 7242.44 [7220.96, 7282.31] | 21212.29 [21165.64, 21400.37] | 2.78 [2.58, 3.07] | 3379248 | 16228800 | 272 |

## What each number includes

The base uses one M2.2b Commit with one AddFiles action. The candidate uses one full immutable Vortex leaf and its native directory with no removals or inline tail. Both start with the same ordered DataFile values. File numbers are sequential and entries share a generation, schema, partition spec, sort order and sequence range. There are 16 equal groups of four-byte partition tags. Row counts and byte sizes vary. This favors the compact delta and shared layout fields of AddFiles. The byte columns count the complete commit or the complete directory plus file.

A first encode starts with a newly constructed input. The cached encode runs again on the original root with its encoded leaf already present. Measurements exclude source construction, equality checks and dropping the returned value. The commit reader reconstructs an action. The manifest reader restores a queryable root, including metadata validation. No commit replay, pruning, point lookup, storage access or SQL runs in these timings. Every iteration compares all decoded entries with the input and checks cached output bytes.

Timing uses two sequential runs per codec in A–B–C–C–B–A order pinned to logical CPU 16. Each size has four warmups and 15 measured operations per run. Cells show median [Q1, Q3] of the 30 single-operation wall times with inclusive linear interpolation. All 960 measurements including cache hits are retained. The separate heap pass uses the same inputs, four warmups and one measured operation per size. A counting wrapper around Rust System records the peak increase in live requested allocation bytes relative to operation entry. Reallocations replace the previous size on success. This includes scratch buffers and returned allocations. Existing input buffers, prior cache contents and previously allocated shared bytes contribute no new bytes. The counts exclude allocator overhead, stack, transient internal realloc copies and RSS.

## Reproduction

The host was Linux x86-64 KVM, Intel Xeon Platinum 8168, rustc 1.98.1 (48a229cea), release libraries and an optimized standalone driver. No hardware counters were used. Two preliminary runs failed the source hash stability check during development and are preserved separately under `trial1` and `trial2`. The three-way comparison used stable inputs. Raw files are under `target/querybrew/manifest39/`. The base library was built at `c93fa08c6b22495cc0334d1dc0ff1fd3f846fc6b` and saved before editing. The table lists the base, intermediate and final builds in order. Intermediate source hashes that differ from the final files are shown first. The final build used the following source files at `f4ad86a790f41157603cfe9b343306c9f5787496`. Also listed are the timing and heap binary SHA-256 values in that order for each build.

```text
c18ab0f3e51c3361e76519c262c6b9549f8b9dbf35575b495da7401fcac68f5d  crates/brew-cellar/src/encoding/manifest_leaf.rs
4a56976504bbb074c71f1371b0a272f147d1f3c104208f291156583f0ee2ffcd  crates/brew-cellar/src/manifest.rs
8a6eb4b08e2605fc891ec837517c0ea315eda8b7f35d86d51fce5d6f692afacb  crates/brew-cellar/src/encoding/manifest.rs
2aefe279988486a6eea7ea5d108e2e7060b4e3d34d6537f58130d378f6455262  crates/brew-cellar/src/encoding/manifest_leaf.rs
3b7df3bbdcdfe1f85d16366e3c5d09760759752d85b978ea5cb5b1f5f73006fa  crates/brew-cellar/src/encoding/binary.rs
a82c6123ad78fbfd5602865171f74528a783af18ab0490521a8320d81d1929cf  crates/brew-cellar/src/encoding/commit.rs
974f2e3e325458f7b3f19d4c9f64b379aa6f85d18cc7f53a3e604945453954ba  crates/brew-cellar/src/encoding/mod.rs
6291cee79d121dd1fb98a8f4917e9b31dd1589400c14711af8a350e6e0b6688a  crates/brew-cellar/src/lib.rs
5b7533ccc1f6185d451c4d32305202166cd86954a1f8146dd81ede04c34ca8df  crates/brew-vortex/src/reader.rs
f7d137653a8f4b8ee5dac860caf8da5ea598d971d1eb409b7cb0ace1bab9a173  target/querybrew/manifest39/base-time
92a709020d24344a7066f56e561c66c7ae0e4c5eb5476158c863195255aa5a10  target/querybrew/manifest39/base-mem
b839e84e5464503bb39e6da27bf4659dc31c441a3d22c27e284e4e1f8821c134  plain-time
3e96b27a1b4d3022beec8392eeb8c86977e2c64cdf12de473933791290de1f03  plain-mem
d56fb5b681aa7d9f392d332d6ed8190beab58462a95eb3d363ad21fc2fee8a15  target/querybrew/manifest39/leaf-time
f67351f03335db8bbe0a3e9a8adbca29c291924557b515e17ccf6fbd53fea43e  target/querybrew/manifest39/leaf-mem
```

In a disposable checkout save the next two blocks to `target/querybrew/manifest39/build` and `target/querybrew/manifest39/bench.rs`. Run `bash target/querybrew/manifest39/build base` on the base revision. Keep the outputs and switch to the candidate for `bash target/querybrew/manifest39/build leaf`. To reproduce the intermediate variant, in the candidate replace the numeric column macro body in `manifest_leaf.rs` with `Vector::from_flat(Ty::$ty, Validity::all_valid(), Data::$ty(Buffer::from_vec(files.iter().map($value).collect())))?` so every numeric column starts flat. Run `bash target/querybrew/manifest39/build leaf` with this change before building the final variant and rename `leaf-time` and `leaf-mem` to `plain-time` and `plain-mem` respectively. Restore the source and build the final variant. Run the last shell block from the repository root. Each CSV row gives file count, encoded bytes, first encode, full decode and cached encode. Time files use nanoseconds and memory files use bytes. Zero marks an inapplicable cached operation.

```sh
set -eu
D=target/querybrew/manifest39
T=${CARGO_TARGET_DIR:-target}/release
cargo build --release --locked --offline -p brew-common -p brew-cellar
for k in time mem; do
  rustc --edition=2024 -O --cfg "$1" --cfg "$k" "$D/bench.rs" -L dependency="$T/deps" --extern brew_cellar="$T/libbrew_cellar.rlib" --extern brew_common="$T/libbrew_common.rlib" -o "$D/$1-$k"
  sha256sum "$D/$1-$k"
done
```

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
    static LIVE: AtomicUsize = AtomicUsize::new(0);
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
        for j in 0..if cfg!(mem) { 5 } else { 19 } {
            #[cfg(base)]
            let src = Commit {
                table_id,
                number: CommitNumber::new(4),
                txn_id: TxnId::from_u128(0xfedcba98765473218abc9876543210ff),
                seq_high_water: SequenceNumber::new(7),
                actions: vec![Action::AddFiles(files.clone())],
            };
            #[cfg(leaf)]
            let src = ManifestRoot::new(table_id, NonZeroUsize::new(n).unwrap())
                .with_changes(&md, files.clone(), &[])
                .unwrap();
            let (wire, w) = run(|| black_box(&src).encode().unwrap());
            #[cfg(base)]
            let (size, r, c) = {
                let (dst, r) = run(|| Commit::decode(black_box(&wire)).unwrap());
                assert_eq!(dst, src);
                (wire.len(), r, 0)
            };
            #[cfg(leaf)]
            let (size, r, c) = {
                assert_eq!(wire.leaves.len(), 1);
                let (dst, r) =
                    run(|| ManifestRoot::decode(&md, black_box(&wire.root), &wire.leaves).unwrap());
                assert!(dst.files().eq(files.iter()));
                let (again, c) = run(|| black_box(&src).encode().unwrap());
                assert_eq!(again.root, wire.root);
                assert_eq!(again.leaves, wire.leaves);
                (wire.root.len() + wire.leaves[0].len(), r, c)
            };
            if j >= 4 {
                println!("{n},{size},{w},{r},{c}");
            }
        }
    }
}
```

```sh
set -eu
cd target/querybrew/manifest39
for v in base plain leaf; do
  taskset -c 16 "./$v-mem" >"$v.mem"
  : >"$v.time"
done
for v in base plain leaf leaf plain base; do taskset -c 16 "./$v-time" >>"$v.time"; done
```
