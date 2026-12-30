# Managed allocation and the standalone process heap

**Use the hybrid policy in `brewdb` and preserve the embedding application's allocator choice.** The Linux hybrid completed 1 MiB batch allocations in 103.35 µs per block and remote frees in 1.33 µs per handoff. System took 671.61 and 2.60 µs, respectively. System remains useful for growth-heavy work and as a fallback without a mapping cache. The plain mimalloc adapter was slightly faster for remote frees (1.31 µs). The hybrid retained a 34.57 MiB median high-water mark in the large case versus 36.64 MiB for plain mimalloc, but reached 8.89 MiB for remote frees versus 3.69 MiB with System. Idle mappings may stay resident after managed counters fall. These microbenchmarks leave server workload selection open.

## What changed

- The Engine now uses the same tracker as every descendant. Against the previous PR head with the original heap held fixed, a round trip between operator trackers took 188.13 ns (-19.4%). Slab-backed reservations took 98.89 ns (+1.7%), direct reservations 832.77 ns (-0.1%). On the new default, a 64-byte managed block took 189.17 ns versus 16.19 ns for a raw vector. Adding an operator cost 32.99 ns. A reused arena range took 6.92 ns, with no guarantee of clearing after reset.
- Managed growth formerly admitted and zeroed a complete second block before copying. Same-alignment `realloc` now admits only growth, clears the tail and accounts for shrinkage after success. The 64 KiB to 1 MiB sequence fell from 1088.33 to 40.60 µs on System and from 99.18 to 45.22 µs with the original heap. The new hybrid took 45.96 µs. Managed capacity excludes allocator slack and temporary residency inside a moving `realloc`. Explicit replacement still requires admission for both blocks at once.
- **Remote-free regression.** System changed from 1.90 to 2.60 µs (+37.0%). In a separate 20-pair alternating check of the same System binaries it rose from 1.648 µs (IQR 0.143) to 2.532 µs (IQR 0.587). During investigation, the intermediate revision `55d56b07` took 2.578 µs against 1.688 µs in another 20 pairs. Skipping a redundant manager upgrade for a nonmatching slab did not resolve the regression. Producer and consumer share a bounded channel, allocator and tree counters. The test includes scheduling and queue backpressure. Attribution to a particular instruction remains open.
- For the new runtime, the original and ported heaps took 103.22 and 103.35 µs for large allocations, 1.35 and 1.33 µs for remote frees. Differences on this host include code generation and run variance. The port uses libc bindings, applies kernel page granularity on Linux AArch64 and omits the CLI exit hook. Both use the same 256 KiB mapping cutoff, alignment cutoff of 4 KiB, 256 MiB and 256-range cache bounds and power-of-two bins for 1,025 through 131,072 bytes. No AArch64 runs were available.

## Method

- Previous PR head `59172c09aa1ed4f81e9c6629fff611a4d0ab9307` and candidate code `e14b8d4536bb08185e98433ee44c5281077eb557`, both based on `bc22368b`. The merge base lacks these APIs. Earlier results at `0020be0d` are historical and excluded. Cargo release defaults with rustc 1.98.1, Ubuntu 24.04.4, glibc 2.39, Linux 6.8.0-147-generic, KVM x86-64 Xeon Platinum 8168, CPUs 10 and 11. Runtime defaults include 4 GiB Engine and 512 MiB query caps, a 512 KiB slab and 75/85/92% thresholds. The candidate passes `usize::MAX` as available bytes to retain the same ceiling.
- `system` uses the Linux Rust default. `mi` calls aligned mimalloc 2.3.2 APIs through libmimalloc-sys 0.1.49 with v2 and no_thp. `je` preloads Ubuntu jemalloc 5.3.0 process-wide into the System binary, affecting native libraries too. `original` compiles the unmodified `63db6a1a` CLI heap without calling its separate exit hook. `hybrid` copies the actual standalone server module and installs it as the experiment's global allocator. The harness is outside the workspace. The driver does not run a database server.
- Eight sequential rounds rotate policy order. Each sample uses a fresh process with one warmup at one eighth count. All 352 previous and 440 final measurements completed. Tables give median wall time divided by operations, inclusive interquartile range, reciprocal median in millions of operations per second and median Linux `VmHWM` including startup and warmup. No tail latencies, long-term cache fragmentation, many-core scaling, SQL or querybrew workloads were measured. Hardware counters were unavailable (`perf stat -e cycles true`, exit 255, paranoid level 4).
- `raw`, `reserve`, `managed`, `operator` and `arena` each run 1,048,576 operations of 64 bytes. The first uses a zeroed Vec, the second acquires only credit, the next two use query and operator trackers. The last resets a 64 KiB block every 1,024 slices. `direct` reserves and releases 512 KiB and `transfer` moves a 64-byte block to a different query's operator and back, each for 1,048,576 iterations. `large` holds batches of 32 managed 1 MiB blocks at 4 KiB alignment for 1,024 operations. `grow` and `resize` time 512 entire doubling sequences using Vec and managed allocation respectively. `remote` sends 65,536 managed 16 KiB blocks from one producer to a dropping consumer. Payloads are touched at 4 KiB intervals.

## Candidate

| Case | Host | ns/op | IQR ns | Mops/s | Peak MiB |
| --- | --- | ---: | ---: | ---: | ---: |
| raw | system | 29.52 | 1.72 | 33.8756 | 2.39 |
| raw | mi | 15.72 | 3.01 | 63.6153 | 2.54 |
| raw | je | 16.75 | 2.21 | 59.7024 | 5.04 |
| raw | hybrid | 16.19 | 1.16 | 61.7486 | 2.55 |
| raw | original | 15.58 | 2.28 | 64.1980 | 2.56 |
| reserve | system | 99.79 | 1.32 | 10.0209 | 2.37 |
| reserve | mi | 101.48 | 1.48 | 9.8545 | 2.53 |
| reserve | je | 99.29 | 2.10 | 10.0717 | 5.03 |
| reserve | hybrid | 98.91 | 1.71 | 10.1105 | 2.54 |
| reserve | original | 98.89 | 0.90 | 10.1121 | 2.56 |
| managed | system | 193.75 | 1.37 | 5.1612 | 2.39 |
| managed | mi | 186.61 | 5.24 | 5.3589 | 2.54 |
| managed | je | 191.47 | 2.94 | 5.2226 | 5.03 |
| managed | hybrid | 189.17 | 1.81 | 5.2861 | 2.58 |
| managed | original | 188.21 | 5.20 | 5.3131 | 2.55 |
| operator | system | 231.02 | 3.15 | 4.3287 | 2.37 |
| operator | mi | 225.96 | 9.97 | 4.4256 | 2.55 |
| operator | je | 224.67 | 1.58 | 4.4509 | 5.05 |
| operator | hybrid | 222.16 | 7.21 | 4.5013 | 2.55 |
| operator | original | 221.63 | 1.66 | 4.5121 | 2.56 |
| arena | system | 10.99 | 3.57 | 90.9563 | 2.44 |
| arena | mi | 11.77 | 2.39 | 84.9482 | 2.62 |
| arena | je | 8.68 | 1.25 | 115.1536 | 5.08 |
| arena | hybrid | 6.92 | 2.74 | 144.5590 | 2.61 |
| arena | original | 7.82 | 2.96 | 127.9321 | 2.62 |
| large | system | 671608.22 | 35326.90 | 0.0015 | 34.38 |
| large | mi | 128170.09 | 7999.36 | 0.0078 | 36.64 |
| large | je | 105672.37 | 8430.89 | 0.0095 | 37.13 |
| large | hybrid | 103347.44 | 5294.67 | 0.0097 | 34.57 |
| large | original | 103220.99 | 4198.66 | 0.0097 | 34.56 |
| grow | system | 39667.32 | 1397.71 | 0.0252 | 3.39 |
| grow | mi | 69598.56 | 646.23 | 0.0144 | 4.66 |
| grow | je | 63536.90 | 957.06 | 0.0157 | 6.03 |
| grow | hybrid | 44894.86 | 1292.31 | 0.0223 | 3.92 |
| grow | original | 44753.20 | 2321.24 | 0.0223 | 3.94 |
| resize | system | 40603.93 | 1985.72 | 0.0246 | 3.39 |
| resize | mi | 72765.95 | 2163.53 | 0.0137 | 4.66 |
| resize | je | 65816.01 | 1399.69 | 0.0152 | 6.04 |
| resize | hybrid | 45961.83 | 1088.99 | 0.0218 | 3.94 |
| resize | original | 45218.46 | 773.69 | 0.0221 | 3.95 |
| remote | system | 2595.92 | 203.09 | 0.3852 | 3.69 |
| remote | mi | 1308.19 | 42.42 | 0.7644 | 8.91 |
| remote | je | 17616.37 | 471.23 | 0.0568 | 5.73 |
| remote | hybrid | 1332.25 | 41.52 | 0.7506 | 8.89 |
| remote | original | 1353.05 | 56.24 | 0.7391 | 8.85 |
| direct | system | 828.26 | 4.81 | 1.2073 | 2.37 |
| direct | mi | 834.87 | 8.08 | 1.1978 | 2.55 |
| direct | je | 828.88 | 3.11 | 1.2064 | 5.03 |
| direct | hybrid | 832.42 | 5.81 | 1.2013 | 2.55 |
| direct | original | 832.77 | 6.57 | 1.2008 | 2.55 |
| transfer | system | 185.94 | 3.14 | 5.3779 | 2.39 |
| transfer | mi | 188.56 | 1.45 | 5.3033 | 2.54 |
| transfer | je | 183.21 | 2.04 | 5.4582 | 5.02 |
| transfer | hybrid | 187.25 | 2.25 | 5.3404 | 2.55 |
| transfer | original | 188.13 | 3.69 | 5.3154 | 2.56 |

## Previous PR head

The earlier driver labeled the original CLI policy `hybrid`. This label corresponds to `original` above.

| Case | Host | ns/op | IQR ns | Mops/s | Peak MiB |
| --- | --- | ---: | ---: | ---: | ---: |
| raw | system | 28.96 | 0.76 | 34.5276 | 2.38 |
| raw | mi | 15.37 | 2.68 | 65.0493 | 2.54 |
| raw | je | 16.32 | 1.43 | 61.2632 | 5.02 |
| raw | hybrid | 16.97 | 1.55 | 58.9370 | 2.57 |
| reserve | system | 97.72 | 2.19 | 10.2338 | 2.38 |
| reserve | mi | 96.62 | 1.49 | 10.3497 | 2.54 |
| reserve | je | 96.23 | 0.88 | 10.3917 | 5.03 |
| reserve | hybrid | 97.25 | 0.68 | 10.2829 | 2.57 |
| managed | system | 197.69 | 3.47 | 5.0585 | 2.39 |
| managed | mi | 191.10 | 3.04 | 5.2328 | 2.56 |
| managed | je | 193.73 | 2.53 | 5.1617 | 5.04 |
| managed | hybrid | 193.74 | 2.87 | 5.1615 | 2.55 |
| operator | system | 230.49 | 6.17 | 4.3386 | 2.39 |
| operator | mi | 223.67 | 3.31 | 4.4709 | 2.54 |
| operator | je | 229.87 | 1.53 | 4.3502 | 5.03 |
| operator | hybrid | 228.44 | 1.68 | 4.3775 | 2.56 |
| arena | system | 10.74 | 4.38 | 93.1270 | 2.45 |
| arena | mi | 10.35 | 1.40 | 96.6548 | 2.62 |
| arena | je | 10.50 | 2.11 | 95.2330 | 5.10 |
| arena | hybrid | 10.74 | 1.80 | 93.0735 | 2.62 |
| large | system | 674018.42 | 9355.29 | 0.0015 | 34.38 |
| large | mi | 126877.56 | 1660.29 | 0.0079 | 36.64 |
| large | je | 104311.49 | 676.78 | 0.0096 | 37.14 |
| large | hybrid | 103196.73 | 3136.75 | 0.0097 | 34.55 |
| grow | system | 40851.28 | 1930.42 | 0.0245 | 3.39 |
| grow | mi | 70926.16 | 1413.03 | 0.0141 | 4.66 |
| grow | je | 64990.19 | 2141.74 | 0.0154 | 6.03 |
| grow | hybrid | 45965.82 | 1837.17 | 0.0218 | 3.93 |
| resize | system | 1088326.21 | 13371.30 | 0.0009 | 4.26 |
| resize | mi | 99386.45 | 1967.77 | 0.0101 | 4.69 |
| resize | je | 1148567.00 | 11143.78 | 0.0009 | 6.99 |
| resize | hybrid | 99178.06 | 1635.15 | 0.0101 | 5.44 |
| remote | system | 1895.42 | 793.04 | 0.5276 | 6.35 |
| remote | mi | 1325.51 | 21.81 | 0.7544 | 8.94 |
| remote | je | 17420.34 | 116.32 | 0.0574 | 5.71 |
| remote | hybrid | 1338.52 | 20.73 | 0.7471 | 8.91 |
| direct | system | 834.44 | 13.20 | 1.1984 | 2.38 |
| direct | mi | 836.35 | 10.21 | 1.1957 | 2.55 |
| direct | je | 832.04 | 2.26 | 1.2019 | 5.04 |
| direct | hybrid | 833.55 | 1.35 | 1.1997 | 2.54 |
| transfer | system | 236.07 | 4.54 | 4.2360 | 2.40 |
| transfer | mi | 232.93 | 5.30 | 4.2932 | 2.55 |
| transfer | je | 233.64 | 2.09 | 4.2801 | 5.02 |
| transfer | hybrid | 233.48 | 5.10 | 4.2831 | 2.55 |

## Reproduction

Run the following Bash block as `target/final.sh` from the candidate workspace root. The repository must contain the original `63db6a1a` object. Use the given Ubuntu package or an extracted copy with the listed checksum. Keep the same compiler, dependencies, kernel, CPU placement and data sizes. The run resolved libc 0.2.192, io-uring 0.7.17, bitflags 2.13.3, cfg-if 1.0.5, cc 1.10.0, find-msvc-tools 0.1.15 and shlex 2.0.1. The raw files are `target/querybrew/allocator-{before,final}/samples.csv` and `target/querybrew/paired2.csv`.

```bash
set -eu
unset LD_PRELOAD MALLOC_CONF MIMALLOC_PURGE_DELAY
base=63db6a1a4abbc82761c027b7b2a83cf74bb54aef
dir="$PWD/target/querybrew/allocator-final"
mkdir -p "$dir/src"
git show "$base:crates/brew-cli/src/heap.rs" >"$dir/src/original.rs"
cp bins/brewdb/src/heap.rs "$dir/src/heap.rs"
cd "$dir"
if ! test -e je/usr/lib/x86_64-linux-gnu/libjemalloc.so.2; then
  apt download libjemalloc2=5.3.0-2build1
  dpkg-deb -x libjemalloc2_5.3.0-2build1_amd64.deb je
fi
cat >Cargo.toml <<'TOML'
[workspace]
[package]
name = "allocbench"
version = "0.1.0"
edition = "2021"
[dependencies]
brew-runtime = { path = "../../../crates/brew-runtime" }
brew-common = { path = "../../../crates/brew-common" }
libc = "0.2"
libmimalloc-sys = { default-features = false, version = "=0.1.49", features = ["v2","no_thp"], optional = true }
[features]
mi = ["dep:libmimalloc-sys"]
hybrid = ["dep:libmimalloc-sys"]
original = ["dep:libmimalloc-sys"]
TOML
cat >src/main.rs <<'RS'
use brew_runtime::{Allocator, Arena, MemoryManager};
use std::{alloc::Layout, hint::black_box, time::Instant};
#[cfg(feature="hybrid")]
#[allow(dead_code)]
mod heap;
#[cfg(feature="original")]
#[allow(dead_code)]
#[path="original.rs"]
mod heap;
#[cfg(any(feature="hybrid",feature="original"))]
#[global_allocator]
static HOST: heap::MiMalloc = heap::MiMalloc;

#[cfg(feature="mi")]
mod mi {
    use std::alloc::{GlobalAlloc, Layout};
    use libmimalloc_sys::*;
    struct Mi;
    #[global_allocator]
    static HOST: Mi = Mi;
    // Pass each layout to the corresponding aligned mimalloc API.
    unsafe impl GlobalAlloc for Mi {
        unsafe fn alloc(&self,l: Layout)->*mut u8 {
            mi_malloc_aligned(l.size(),l.align()).cast()
        }
        unsafe fn alloc_zeroed(&self,l: Layout)->*mut u8 {
            mi_zalloc_aligned(l.size(),l.align()).cast()
        }
        unsafe fn dealloc(&self,p:*mut u8,_:Layout) { mi_free(p.cast()) }
        unsafe fn realloc(&self,p:*mut u8,l:Layout,n:usize)->*mut u8 {
            mi_realloc_aligned(p.cast(),n,l.align()).cast()
        }
    }
}

fn touch(b: &mut [u8]) {
    for v in b.iter_mut().step_by(4096) { *v = 42; }
    black_box(b);
}
fn main() {
    let case = std::env::args().nth(1).unwrap();
    let mm = MemoryManager::new(Default::default(),usize::MAX).unwrap();
    let q = mm.create_query_tracker(brew_common::QueryId::new_v7(),None).unwrap();
    let a = Allocator::new(q.clone());
    let op = a.for_operator();
    let peer = mm.create_query_tracker(brew_common::QueryId::new_v7(),None).unwrap().operator_tracker();
    let mut arena = Arena::new(a.clone(),65536).unwrap();
    let n = match case.as_str() {
        "large"=>1024, "grow"|"resize"=>512, "remote"=>65536, _=>1048576
    };
    for pass in [n/8,n] {
        let start=Instant::now();
        match case.as_str() {
            "raw"=>for _ in 0..pass { touch(&mut vec![0u8;64]); },
            "reserve"=>for _ in 0..pass { black_box(q.reserve(64).unwrap()); },
            "transfer"=>{
                let mut block = op.allocate(Layout::new::<[u8;64]>()).unwrap();
                for _ in 0..pass {
                    block.transfer_to(&peer).unwrap();
                    block.transfer_to(op.tracker()).unwrap();
                }
            }
            "direct"=>for _ in 0..pass {
                black_box(q.reserve(524288).unwrap());
            },
            "managed"|"operator"=>{
                let owner=if case=="managed" {&a} else {&op};
                for _ in 0..pass { touch(owner.allocate(Layout::new::<[u8;64]>()).unwrap().as_mut_slice()); }
            }
            "arena"=>for _ in 0..pass/1024 {
                for _ in 0..1024 { touch(arena.allocate(64,1).unwrap()); }
                arena.reset();
            }
            "large"=>for _ in 0..pass/32 {
                let mut batch=Vec::with_capacity(32);
                for _ in 0..32 {
                    let mut b=a.allocate(Layout::from_size_align(1048576,4096).unwrap()).unwrap();
                    touch(b.as_mut_slice());
                    batch.push(b);
                }
                black_box(batch);
            }
            "grow"=>for _ in 0..pass {
                let mut v=vec![0u8;65536];
                touch(&mut v);
                for i in 17..=20 { v.resize(1<<i,0); touch(&mut v); }
            }
            "resize"=>for _ in 0..pass {
                let mut b=a.allocate(Layout::new::<[u8;65536]>()).unwrap();
                touch(b.as_mut_slice());
                for i in 17..=20 { b.resize(1<<i).unwrap(); touch(b.as_mut_slice()); }
            }
            "remote"=>std::thread::scope(|s| {
                let (tx,rx)=std::sync::mpsc::sync_channel(256);
                s.spawn(move || for b in rx { drop(black_box(b)); });
                for _ in 0..pass {
                    let mut b=a.allocate(Layout::from_size_align(16384,16).unwrap()).unwrap();
                    touch(b.as_mut_slice());
                    tx.send(b).unwrap();
                }
            }),
            _=>panic!()
        }
        let elapsed=start.elapsed().as_nanos();
        if pass==n {
            let status=std::fs::read_to_string("/proc/self/status").unwrap();
            let rss=status.lines().find(|l| l.starts_with("VmHWM:")).unwrap()
                .split_whitespace().nth(1).unwrap();
            println!("{case},{n},{elapsed},{rss}");
        }
    }
    arena.clear();
    brew_runtime::flush_current_thread_slab();
    assert_eq!(mm.root_tracker().reserved_bytes(),0);
    assert_eq!(mm.root_tracker().allocation_stats().live_bytes,0);
}
RS
for mode in '' mi hybrid original; do
  cargo build --release --features "$mode"
  cp target/release/allocbench "./${mode:-system}"
done
sha256sum src/heap.rs src/original.rs Cargo.lock system mi hybrid original je/usr/lib/*/libjemalloc.so.2
python3 - <<'PY'
import os, statistics as st, subprocess
names = ['system','mi','je','hybrid','original']
cases = 'raw reserve managed operator arena large grow resize remote direct transfer'.split()
data = {}
with open('samples.csv','w') as out:
    for r in range(8):
        for case in cases:
            k = r%len(names)
            for name in names[k:]+names[:k]:
                env = os.environ.copy()
                if name=='je':
                    env['LD_PRELOAD']=os.path.abspath('je/usr/lib/x86_64-linux-gnu/libjemalloc.so.2')
                exe = 'system' if name=='je' else name
                row = subprocess.check_output(['taskset','-c','10,11','./'+exe,case],
                                              env=env,text=True).strip()
                print(r,name,row,sep=',',file=out,flush=True)
                _,n,t,rss = row.split(',')
                data.setdefault((case,name),[]).append((int(t)/int(n),int(rss)/1024))
for case in cases:
    for name in names:
        samples,rss = zip(*data[case,name])
        lo,m,hi = st.quantiles(samples,method='inclusive')
        print(f'| {case} | {name} | {m:.2f} | {hi-lo:.2f} | {1000/m:.4f} | {st.median(rss):.2f} |')
PY
```

To recreate the previous driver, run this Python block in the same workspace. Execute the resulting `target/before.sh` with the root of a separate `59172c09` checkout as the working directory. The script uses the prior report's original API calls and adds the identical direct and transfer cases. Run baseline first for the same sequence.

```python
from pathlib import Path
import subprocess
old=subprocess.check_output(['git','show','59172c09:docs/perf/1-managed-allocation.md'],text=True)
s=old.split('```bash\n')[1].split('```')[0].replace('querybrew/allocator"', 'querybrew/allocator-before"')
q=next(line for line in s.splitlines() if 'let q = mm.' in line)
op='    let op = a.for_operator();'
s=s.replace(op,op+'\n'+q.replace('let q =','let peer =')[:-1]+'.operator_tracker();')
source=Path('target/final.sh').read_text()
extra=source[source.index('            "transfer"=>'):source.index('            "managed"|"operator"=>')]
s=s.replace('            "managed"|"operator"=>', extra+'            "managed"|"operator"=>')
s=s.replace('resize remote','resize remote direct transfer')
Path('target/before.sh').write_text(s)
```

For the independent System comparison, place the two output directories under one `target/querybrew`, run `taskset -c 10,11 allocator-before/system remote` and `taskset -c 10,11 allocator-final/system remote` from that directory with the same environment, alternate which runs first for 20 pairs, and summarize as above. Each printed row is case, count, elapsed nanoseconds, peak KiB.

Build and inspect both real server modes. On this machine only the default binary and the hybrid harness referenced `mi_malloc` and `mremap`.

```bash
cargo build --release -p brewdb
cp target/release/brewdb target/brewdb-default
cargo build --release -p brewdb --no-default-features
cp target/release/brewdb target/brewdb-system
for bin in target/brewdb-default target/brewdb-system target/querybrew/allocator-final/hybrid; do
  nm -C "$bin" | grep -E 'mi_malloc$|mremap' || true
done
```

SHA-256 identities from the measured builds, which include local path and build inputs.

```text
Candidate
b9dda9660a9661c0c4827cfe01d86872fa07e92bd57f6e5a59e5ab2cee1fea53  src/heap.rs
570417880e11771831e6cbcd5e55a1ee916d721f3db3483b2014e6b2c6fb6340  src/original.rs
27ea402bd392168b83aa43a7e91bdfae2f179b09284d7d5aebee46791dad4d66  Cargo.lock
6fbff85af0c528edb2bee13654c766bd7a99112ca6562e9c2fa3fc30f475703c  system
6d5a9ae2c219e3930c165cfa1fbe81e00dba65c87c6c162be04377c23e47b28a  mi
dcd9a29278d70a188261c856f7ecb28bc85faf00aca46b676de8745acd39285e  hybrid
d5fe0e6ffdae57e977c1b25403bab42f5c9e082f1cd5203adbba05d71145adb2  original
567efa52ecf445d5966025e1dcfd6b927a986472d272be3742f74a4a373baf12  je/usr/lib/x86_64-linux-gnu/libjemalloc.so.2

Previous PR head
570417880e11771831e6cbcd5e55a1ee916d721f3db3483b2014e6b2c6fb6340  src/heap.rs
d0658de6e51ed56cabba43888a84858cda637b4aeff6e43e89907baa4110747d  Cargo.lock
118b52226df4df68cd6ecaf013280d62849eef0dbcefec2b9d6a8eb47caf88d8  system
6c3c0c84d3ffc92e801c466eb98bad70d2961793767a0e90c452db785c4fe67b  mi
519b7c752017655d1d3ec0f957f53694ca7f71b01e958dc240df1e57743d374f  hybrid
567efa52ecf445d5966025e1dcfd6b927a986472d272be3742f74a4a373baf12  je/usr/lib/x86_64-linux-gnu/libjemalloc.so.2
```
