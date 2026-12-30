# Managed allocation and host allocator choice

**Keep the host default.** Evaluate mimalloc 2 first for a future server trial. It delivered the best median remote-free throughput and came close to the hybrid policy on managed resize. The hybrid's 1 MiB batches were faster and used slightly less peak RSS. That benefit needs validation on longer traces before adopting a Linux mapping cache with up to 256 MiB of retained mappings. System led on ordinary growing vectors. No policy won across the workload mix.

## What costs time

A 64-byte managed allocation took 198 ns with System versus 28 ns for a zeroed vector. A reservation alone took 98 ns. Instrumenting an operator added 35 ns per managed operation. These deltas include different APIs, lifetimes and generated code. They do not isolate individual atomic instructions. The reserve loop includes slab and pressure checks. Each managed block also updates live and cumulative counters along the tracker path.

For short-lived data, allocating 1,024 aligned ranges per arena block reduced System time to 10.45 ns per range. Reset reuses initialized storage without clearing it. Callers requiring fresh zeroes must budget for that separately. Host changes alone brought managed 64-byte latency down only to 192 ns.

For growth from 64 KiB to 1 MiB, System took 39.8 µs for a vector and 1,087 µs for managed resize. Each managed step admits, zero-allocates and copies a full replacement while the original remains live. It therefore cannot exploit in-place realloc or the hybrid's remap path. With mimalloc 2 the corresponding figures were 70.1 and 98.6 µs. The jemalloc preload had a particularly slow remote case, about 17.2 µs per handoff, but its median peak RSS there was lowest. These observations include channel and scheduling overhead. Hardware counter profiling was unavailable (`perf stat -e cycles true` denied, paranoid level 4). No allocator-internal cause was established.

## Setup

- Runtime revision `0020be0d0f85cad02a9f25df54cc542bdf07a701` on `bc22368b`. Only the standalone experiment below was generated outside Git. Cargo release defaults, rustc 1.98.1, Ubuntu 24.04.4, glibc 2.39, kernel 6.8.0-147-generic, x86-64 KVM Xeon Platinum 8168, process affinity CPUs 10 and 11.
- `system` uses Rust's Linux default. `mi` calls mimalloc 2.3.2 aligned APIs through libmimalloc-sys 0.1.49 with v2 and no_thp. `je` runs the System executable with Ubuntu jemalloc 5.3.0 preloaded process-wide, affecting native libraries too. `hybrid` builds the original brew-cli heap.rs verbatim with the same mimalloc build, including size binning and the Linux mmap cache from 256 KiB for alignments up to a page. The CLI's separate exit-time option call is outside the experiment.
- Sequential fresh processes, eight rounds rotating the four policies, one warmup of 1/8 the measured operations per process. All 288 measurements completed. Each sample divides timed wall duration by count. The table gives the median, inclusive interquartile range, reciprocal median in millions of operations per second and median process high-water RSS (Linux VmHWM including startup and warmup). These are amortized times. Individual tail latencies, long-term fragmentation, high-core scaling, SQL and production workloads remain unmeasured.
- `raw`, `reserve`, `managed`, `operator` and `arena` each run 1,048,576 operations of 64 bytes. The first uses Vec, the second acquires only credit, the next two use query and operator trackers. The last resets a 64 KiB block every 1,024 slices. `large` holds batches of 32 managed 1 MiB blocks at 4 KiB alignment for 1,024 operations. `grow` and `resize` each time 512 whole doubling sequences. `remote` sends 65,536 managed 16 KiB blocks from one producer to a dropping consumer through a bounded channel. Each payload is touched at 4 KiB intervals.

| Case | Host | ns/op | IQR ns | Mops/s | Peak MiB |
| --- | --- | ---: | ---: | ---: | ---: |
| raw | system | 28.49 | 0.51 | 35.1032 | 2.38 |
| raw | mi | 13.84 | 1.23 | 72.2345 | 2.54 |
| raw | je | 17.96 | 2.31 | 55.6919 | 5.03 |
| raw | hybrid | 15.85 | 1.43 | 63.1047 | 2.55 |
| reserve | system | 98.41 | 1.06 | 10.1618 | 2.38 |
| reserve | mi | 99.61 | 1.26 | 10.0395 | 2.54 |
| reserve | je | 98.43 | 0.39 | 10.1596 | 5.04 |
| reserve | hybrid | 96.89 | 0.96 | 10.3210 | 2.55 |
| managed | system | 198.37 | 1.53 | 5.0411 | 2.39 |
| managed | mi | 192.57 | 5.21 | 5.1928 | 2.55 |
| managed | je | 195.37 | 0.39 | 5.1184 | 5.02 |
| managed | hybrid | 192.02 | 1.42 | 5.2079 | 2.55 |
| operator | system | 233.69 | 5.25 | 4.2793 | 2.39 |
| operator | mi | 227.80 | 4.39 | 4.3899 | 2.54 |
| operator | je | 230.58 | 3.00 | 4.3369 | 5.01 |
| operator | hybrid | 224.91 | 3.66 | 4.4462 | 2.56 |
| arena | system | 10.45 | 2.41 | 95.6707 | 2.45 |
| arena | mi | 10.54 | 3.07 | 94.8495 | 2.61 |
| arena | je | 10.17 | 1.18 | 98.2950 | 5.11 |
| arena | hybrid | 9.49 | 2.38 | 105.4057 | 2.63 |
| large | system | 671607.97 | 17336.21 | 0.0015 | 34.22 |
| large | mi | 125965.16 | 2271.04 | 0.0079 | 36.63 |
| large | je | 103138.02 | 3512.58 | 0.0097 | 37.12 |
| large | hybrid | 101015.95 | 3084.35 | 0.0099 | 34.55 |
| grow | system | 39777.44 | 2485.88 | 0.0251 | 3.39 |
| grow | mi | 70070.67 | 1960.61 | 0.0143 | 4.66 |
| grow | je | 64643.90 | 1521.26 | 0.0155 | 6.02 |
| grow | hybrid | 45358.58 | 1885.90 | 0.0220 | 3.93 |
| resize | system | 1086820.79 | 4482.90 | 0.0009 | 4.25 |
| resize | mi | 98634.98 | 4440.09 | 0.0101 | 4.68 |
| resize | je | 1142573.34 | 9776.20 | 0.0009 | 7.00 |
| resize | hybrid | 97949.86 | 2067.54 | 0.0102 | 5.18 |
| remote | system | 1831.30 | 446.83 | 0.5461 | 6.28 |
| remote | mi | 1295.83 | 54.51 | 0.7717 | 8.91 |
| remote | je | 17239.62 | 148.92 | 0.0580 | 5.78 |
| remote | hybrid | 1319.27 | 22.76 | 0.7580 | 8.90 |

## Reproduction

Run the Bash block from the repository root on Ubuntu amd64 with the original main commit available locally, the indicated CPUs available and Cargo dependencies cached or reachable. The run used offline Cargo with cc 1.10.0, find-msvc-tools 0.1.15, shlex 2.0.1, libc 0.2.192, io-uring 0.7.17, bitflags 2.13.3 and cfg-if 1.0.5. All generated inputs, executables and raw samples stay in `target/querybrew/allocator/`. The CSV columns are round, policy, case, operations, elapsed nanoseconds and peak KiB. The isolated workspace leaves production dependencies unchanged.

Recorded SHA-256 identities follow.

```text
570417880e11771831e6cbcd5e55a1ee916d721f3db3483b2014e6b2c6fb6340  src/heap.rs
d0658de6e51ed56cabba43888a84858cda637b4aeff6e43e89907baa4110747d  Cargo.lock
e3bd675e0b23f87c4e2ad37defabaf57bebc9a6ad5993a181fd491a1fda8021e  system
ab2afdf168f87c472f9ce9a9767d5218d0f3c6d4a27b80a03beb56331dc0f940  mi
125f7c2e3cc470ea6d12c333064aa8692b2f2a357aec2d17cb05d4d635e78b67  hybrid
567efa52ecf445d5966025e1dcfd6b927a986472d272be3742f74a4a373baf12  je/usr/lib/x86_64-linux-gnu/libjemalloc.so.2
```

```bash
set -eu
unset LD_PRELOAD MALLOC_CONF MIMALLOC_PURGE_DELAY
base=63db6a1a4abbc82761c027b7b2a83cf74bb54aef
dir="$PWD/target/querybrew/allocator"
mkdir -p "$dir/src"
git show "$base:crates/brew-cli/src/heap.rs" >"$dir/src/heap.rs"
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
libmimalloc-sys = { version = "=0.1.49", features = ["v2","no_thp"], optional = true }
[features]
mi = ["dep:libmimalloc-sys"]
hybrid = ["dep:libmimalloc-sys"]
TOML
cat >src/main.rs <<'RS'
use brew_runtime::{Allocator, Arena, MemoryManager};
use std::{alloc::Layout, hint::black_box, time::Instant};
#[cfg(feature="hybrid")]
#[allow(dead_code)]
mod heap;
#[cfg(feature="hybrid")]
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
    let mm = MemoryManager::new(Default::default()).unwrap();
    let q = mm.create_query_budget(brew_common::QueryId::new_v7(),None).unwrap();
    let a = Allocator::new(q.clone());
    let op = a.for_operator();
    let mut arena = Arena::new(a.clone(),65536).unwrap();
    let n = match case.as_str() {
        "large"=>1024, "grow"|"resize"=>512, "remote"=>65536, _=>1048576
    };
    for pass in [n/8,n] {
        let start=Instant::now();
        match case.as_str() {
            "raw"=>for _ in 0..pass { touch(&mut vec![0u8;64]); },
            "reserve"=>for _ in 0..pass { black_box(q.reserve(64).unwrap()); },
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
    MemoryManager::flush_current_thread_slab();
    assert_eq!(mm.used_bytes(),0);
    assert_eq!(mm.allocation_stats().live_bytes,0);
}
RS
for mode in '' mi hybrid; do
  cargo build --release --features "$mode"
  cp target/release/allocbench "./${mode:-system}"
done
sha256sum src/heap.rs Cargo.lock system mi hybrid je/usr/lib/*/libjemalloc.so.2
python3 - <<'PY'
import os, statistics as st, subprocess
names = ['system','mi','je','hybrid']
cases = 'raw reserve managed operator arena large grow resize remote'.split()
data = {}
with open('samples.csv','w') as out:
    for r in range(8):
        for case in cases:
            k = r%4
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
