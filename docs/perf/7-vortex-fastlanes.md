# 7. FastLanes in-memory Vortex read and write costs

Across two paired runs, replacing the scalar packing loop and simplifying the integer adapter reduced median time for 8,192-row writes by 77–79% and reads by 97–99%. All six output files matched byte for byte across both runs. These single-column measurements cover the complete adapter change, including removal of intermediate integer conversions. They do not isolate SIMD speedups or predict query, storage or multi-threaded performance.

## Results

Times are microseconds per operation, shown as median [Q1, Q3] of 60 batch averages per implementation. Negative change means less elapsed time. The 8,192-row case uses eight complete 7-bit blocks with base zero. The 1,025-row case uses 12-bit FOR with base 10,000 and one live value in the padded final block. At 64 rows, padding costs more than plain integer storage and the writer falls back to Primitive.

| Operation | Rows | Scalar | FastLanes 0.8.3 | Median change |
|---|---:|---:|---:|---:|
| u32-write | 8192 | 90.048 [85.295, 92.054] | 19.243 [18.666, 20.814] | -78.6% |
| u32-read | 8192 | 180.146 [168.012, 181.080] | 2.359 [2.213, 2.373] | -98.7% |
| u32-write | 1025 | 17.111 [15.791, 17.175] | 7.360 [7.173, 7.544] | -57.0% |
| u32-read | 1025 | 23.718 [22.236, 23.773] | 1.330 [1.285, 1.347] | -94.4% |
| u32-write | 64 | 3.738 [3.570, 3.806] | 3.652 [3.631, 3.834] | -2.3% |
| u32-read | 64 | 0.921 [0.890, 0.950] | 0.404 [0.401, 0.672] | -56.2% |
| u64-write | 8192 | 85.527 [83.361, 86.134] | 19.305 [18.816, 22.040] | -77.4% |
| u64-read | 8192 | 169.542 [159.345, 170.157] | 4.284 [4.202, 4.697] | -97.5% |
| u64-write | 1025 | 15.273 [14.275, 15.568] | 6.986 [6.552, 7.002] | -54.3% |
| u64-read | 1025 | 22.174 [20.699, 22.210] | 1.953 [1.844, 1.991] | -91.2% |
| u64-write | 64 | 3.764 [3.576, 3.772] | 3.685 [3.563, 3.697] | -2.1% |
| u64-read | 64 | 0.796 [0.791, 0.797] | 0.398 [0.376, 0.410] | -49.9% |

Small write differences are inconclusive. The 64-row UInt32 write moved from −4.3% in the first run to +4.9% in the second. The pooled quartile intervals overlap for both fallback writes. The 8,192-row UInt64 write also varied, with median changes of −77.5% and −71.6%. No samples were dropped. The fallback reader uses typed little-endian slices, so its improvement comes from the plain path.

## Method

Linux x86-64 KVM guest, Xeon Platinum 8168, logical CPU 24, Rust 1.98.1, Cargo release defaults and no custom RUSTFLAGS. A read reuses an open reader and materializes one full column. A write includes schema cloning, writer construction, chunk encoding and file finalization. Both include dropping the result. Generating inputs, opening the reader, verifying every decoded value and saving files occur outside the timed interval.

The scalar source was `1bd986ba393b32debf8622a9e04b7f72fe92f75c`. The candidate overlaid only the four files identified below from `4b90a56c` on that revision, excluding the simultaneous binding-generation work. Two serial ABBA passes ran the same driver and pinned CPU. Each process used three warmup rounds and 15 timed rounds per case with floor(524288 / rows) operations per round. The candidate was rebuilt after adding a unit test between passes. Both binary hashes remained identical, allowing pooling of all 1,440 timing samples.

Local logs and raw CSV files are under `target/querybrew/vortex38/` in the measurement checkout. The first pass is under `initial/`. Each pass contains `{base,candidate}{1,2}/samples.csv` and matching output manifests.

SHA-256 identities for candidate sources, executables, driver and output files follow.

```text
a8bbaf27565cd771ddc5863a78b3dae4b15b37b9dfe78da4b4a279f3073226b1  Cargo.lock
f0f2af5a5fa1b2837c9c649a9bf9c618d70c7295c0a49239b92bbb686a905a98  Cargo.toml
2c64b0db07a7d6791fab447a8dbaa21388072856c497477fd7ed0074b9ba2822  crates/brew-vortex/Cargo.toml
b0e6d93e93bdcc5109f85f41fb7efa3f41565e6d037c2d8c00fa085c4e88a0ab  crates/brew-vortex/src/encoding/integer.rs
da20940b6183d32259890a116205302cf9bb044769fb789d6e3f8b0bd6e2c1f9  base-bin
a36722a6c9deb315f5797c6699bdbcfd66498e841645de81ae3d169ddee4a08d  candidate-bin
36bbb8513f02c3fc6867f038ce42745a4cfd01b19d1c9a1fd1b27d896baea75d  driver.rs
20758bc9b0f1cc72ec0a02e3cdda80be710d533c1ee31dde7f3d61f9bc4bfe7b  u32-1025.vortex
336c90930411d58e987e3daf49cca52a81b95d95c40d3b14b093f0d38c7428fe  u32-64.vortex
af07ea9da76dfa2d14ea163dbc3bea215583ad40c4bf5a87461c23d625cd0395  u32-8192.vortex
d544bd1594df8925f74c106cff61cf89ce040163a0691ca3283d3a89afdcfa87  u64-1025.vortex
6259b861bd82a887e2620b7576848b0008bccd81a89affd82531f9717709f998  u64-64.vortex
921ea72c293a077cd621f264fb8423e7c869fbe4c348e12d10c91d20db430aae  u64-8192.vortex
```

## Reproduction

Save these code blocks in an empty working directory as `driver.rs`, `run.sh` and `table.py`. Set REPO to the absolute path of a checkout containing this report and run `bash run.sh`. The commands read `4b90a56c` for the four candidate inputs. Compare their hashes above before interpreting results.

```rust
use brew_common::{Field, LogicalType as Ty, Schema};
use brew_vector::{Buffer, Chunk, Data, Form, Validity, Vector};
use brew_vortex::{VortexReader, VortexWriter};
use std::{hint::black_box, sync::Arc, time::Instant};

fn measure<T>(op: &str, n: usize, mut f: impl FnMut() -> T) {
    let loops = 524288 / n;
    for round in 0..18 {
        let start = Instant::now();
        for _ in 0..loops {
            black_box(f());
        }
        let us = start.elapsed().as_secs_f64() * 1e6 / loops as f64;
        if round >= 3 {
            println!("{op},{n},{},{us:.6}", round - 3);
        }
    }
}
fn main() {
    macro_rules! run {
        ($ty:ident,$t:ty,$rows:expr,$mask:expr,$base:expr,$packed:expr) => {{
            let n = $rows;
            let values: Vec<$t> = (0..n)
                .map(|i| ((i as $t).wrapping_mul(2654435761) & $mask) + $base)
                .collect();
            let schema = Schema::new(vec![Field::non_null("v", Ty::$ty)]);
            let v = Vector::from_flat(
                Ty::$ty,
                Validity::AllValid,
                Data::$ty(Buffer::from_slice(&values)),
            )
            .unwrap();
            let input = Chunk::new(n, vec![v]).unwrap();
            let write = || {
                let mut writer = VortexWriter::new(schema.clone()).unwrap();
                writer.write(black_box(&input)).unwrap();
                writer.finish().unwrap()
            };
            let bytes = write();
            assert_eq!(
                bytes.windows(19).any(|s| s == b"fastlanes.bitpacked"),
                $packed
            );
            std::fs::write(format!("{}-{n}.vortex", stringify!($t)), &bytes).unwrap();
            let reader = VortexReader::open(Arc::from(bytes)).unwrap();
            let read = || black_box(&reader).read(&[0], 0..n as u64).unwrap();
            let out = read();
            let Form::Flat(Data::$ty(buf)) = out.columns()[0].form() else {
                panic!()
            };
            assert_eq!(values, buf.as_slice());
            measure(concat!(stringify!($t), "-write"), n, write);
            measure(concat!(stringify!($t), "-read"), n, read);
        }};
    }
    macro_rules! cases {
        ($ty:ident,$t:ty) => {{
            run!($ty, $t, 8192, 127, 0, true);
            run!($ty, $t, 1025, 4095, 10000, true);
            run!($ty, $t, 64, 65535, 0, false);
        }};
    }
    cases!(UInt32, u32);
    cases!(UInt64, u64);
}
```

```bash
set -eu
mkdir base
git -C "$REPO" archive 1bd986ba | tar -x -C base
cp -a base candidate
for f in Cargo.lock Cargo.toml crates/brew-vortex/{Cargo.toml,src/encoding/integer.rs}; do
    git -C "$REPO" show 4b90a56c:"$f" >"candidate/$f"
    sha256sum "candidate/$f"
done
for v in base candidate; do
    (export CARGO_TARGET_DIR="$PWD/target-$v"; cd "$v"; cargo build --locked --release -p brew-vortex)
    d="$PWD/target-$v/release/deps"
    rustc --edition=2024 -O driver.rs -L dependency="$d" \
        --extern brew_common=$(ls "$d"/libbrew_common-*.rlib) \
        --extern brew_vector=$(ls "$d"/libbrew_vector-*.rlib) \
        --extern brew_vortex=$(ls "$d"/libbrew_vortex-*.rlib) -o "$v-bin"
done
for p in base1 candidate1 candidate2 base2 base3 candidate3 candidate4 base4; do
    mkdir "$p"
    (cd "$p"; taskset -c 24 "../${p%?}-bin" >samples.csv; sha256sum *.vortex >files.sha)
    cmp base1/files.sha "$p/files.sha"
done
python3 table.py
```

```python
import csv, statistics as s
data={}
for version in ['base','candidate']:
 for n in [1,2,3,4]:
  for op,rows,i,t in csv.reader(open(f'{version}{n}/samples.csv')):
   data.setdefault((op,rows),dict(base=[],candidate=[]))[version].append(float(t))
for (op,rows),d in data.items():
 a,b=[s.quantiles(v,n=4,method='inclusive') for v in d.values()]
 print(f'| {op} | {rows} | '+ ' | '.join(f'{y:.3f} [{x:.3f}, {z:.3f}]' for x,y,z in [a,b])+f' | {100*(b[1]/a[1]-1):+.1f}% |')
```
