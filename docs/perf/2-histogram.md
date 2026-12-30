# Shared HDR histogram under concurrent recording

**The shared atomic path supports live collection but scales poorly for concurrent writers.** With eight writers hitting one value it recorded 9.55 million observations per second, down from 57.00 million with one writer. The eight-writer mutex control reached 7.40 million per second. Sampled p99 write time at eight writers was 2.06 µs for atomic and 20.57 µs for mutex. At one writer the mutex was slightly faster on both distributions. With spread values and eight writers, atomic reached 10.01 million per second against 4.96 million for mutex.

Worker-local recording reached 1,226.72 million per second on the eight-writer hot case. Its post-join merge cost 28.40 µs and it exposes no live view. The initial implementation keeps one shared atomic distribution per series. The tests do not justify extrapolating this difference to actual query latency, I/O latency or system throughput.

## Experiment

- The production library was built at `a5efe8b2c6d0039a99f6678c62a051a3089a4550` on the rewrite base `c6489ba6`. That base had no corresponding histogram. The control is the original `brew-common/src/metrics/histogram.rs` at `63db6a1a4abbc82761c027b7b2a83cf74bb54aef`. Only the standalone experiment includes the control. Later registry bindings and component registrations do not participate in the measured loop.
- Linux 6.8.0-147-generic x86-64, KVM, Xeon Platinum 8168 at 2.70 GHz, 40 visible vCPUs on one NUMA node. Rust 1.98.1 (48a229cea, LLVM 22.1.8), Cargo release defaults. Writers pinned individually to CPUs 10 through 17 in ascending order, controller and optional reader on 19. Cases run sequentially. Guest affinity does not ensure dedicated physical cores. A `perf stat -e cycles,instructions,cache-misses -- true` probe exited 255 with `perf_event_paranoid=4`. No hardware attribution is claimed.
- All builds use two significant digits, an inclusive maximum of 100,000,000,000 and 3,968 slots. `atomic` updates the actual shared `brew_common::metrics::Histogram`. `mutex` locks one original histogram per record. `local` gives each worker an original histogram and merges only after joins. Workers replay identical precomputed inputs for all modes. Hot writes 1,000,000 every time. Spread varies both the mantissa and exponent deterministically and includes a clipped sample every 997 records. Writers start at a barrier and can drift out of phase. Spread still shares the sum word, and coincident updates can contend for the same bucket.
- Each case has a warmup of 65,536 writes per worker and seven measured rounds of 262,144 per worker with rotating mode order. New histograms are created for each pass. The timed interval runs from the earliest writer start to the last finish, excluding setup, thread joins, validation and final capture or merge. Throughput includes sampling overhead. Each block of 64 writes times one rotating position with `Instant`. The write p99 is the median of seven per-round nearest-rank p99s pooled across workers, including clock overhead and lock wait. It measures sampled record calls without an arrival-rate model.
- `_read` takes live snapshots repeatedly, sleeping 200 µs **after** each capture. The atomic path copies buckets, derives count and samples separate metadata with relaxed loads. Sum words, extrema, counts and clipping can reflect different instants during recording. Mutex clones a consistent copy with cached count under the writer lock. Live times include destroying that copy. The schedule is open to OS delays and the write durations differ, so scrape counts also differ. There is no concurrent reader for the local implementation. The final column measures a separate **post-join** capture, or construction and merge of all local arrays, excluding validation and destruction. It is the median of each round's median over eleven calls.
- All 280 measured cases completed. Every final result was checked against an independently accumulated original histogram with the same inputs and multiplicity. The atomic path checks total, minimum, maximum, mean, clipping, p0/p50/p99/p100 and every occupied interval and count. For the final slot, the original upper edge is capped to the configured maximum before comparison. Local and mutex results use exact structural equality. Concurrent weak snapshots are timed separately from these equality checks.

## Results

Throughput and its inclusive IQR are in millions of records per second. Write time is in nanoseconds. Reader and final times are in microseconds. Blank reader data denotes a write-only interval. The small hot two-writer mutex result and its improvement under sampling are particularly sensitive to scheduling. Eight-writer local results have wide interquartile ranges. The shared atomic bottleneck appears with and without concurrent reads. That pattern is consistent with contention on shared writes but does not isolate any cache line.

| Input | Writers | Mode | M/s | IQR | Write p99 ns | Live reads | Live µs | Final µs |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| spread | 1 | atomic | 55.12 | 2.34 | 49 | — | — | 2.95 |
| spread | 1 | atomic_read | 53.50 | 1.36 | 87 | 19 | 4.61 | 3.61 |
| spread | 1 | local | 226.65 | 15.66 | 30 | — | — | 2.06 |
| spread | 1 | mutex | 59.39 | 2.64 | 44 | — | — | 0.90 |
| spread | 1 | mutex_read | 53.73 | 1.44 | 84 | 19 | 8.09 | 0.87 |
| spread | 2 | atomic | 13.72 | 1.00 | 321 | — | — | 7.84 |
| spread | 2 | atomic_read | 13.61 | 0.42 | 333 | 140 | 6.68 | 7.88 |
| spread | 2 | local | 437.69 | 8.62 | 30 | — | — | 7.91 |
| spread | 2 | mutex | 9.78 | 0.41 | 3353 | — | — | 1.95 |
| spread | 2 | mutex_read | 9.48 | 0.69 | 3393 | 196 | 11.44 | 1.98 |
| spread | 4 | atomic | 10.85 | 0.31 | 851 | — | — | 7.86 |
| spread | 4 | atomic_read | 10.60 | 0.36 | 872 | 350 | 8.61 | 7.86 |
| spread | 4 | local | 637.54 | 25.97 | 42 | — | — | 14.75 |
| spread | 4 | mutex | 6.21 | 0.14 | 11000 | — | — | 1.97 |
| spread | 4 | mutex_read | 6.40 | 0.10 | 11496 | 569 | 11.86 | 1.96 |
| spread | 8 | atomic | 10.01 | 0.16 | 2264 | — | — | 7.85 |
| spread | 8 | atomic_read | 10.00 | 0.10 | 2276 | 742 | 8.92 | 7.93 |
| spread | 8 | local | 1025.26 | 175.61 | 59 | — | — | 16.26 |
| spread | 8 | mutex | 4.96 | 0.02 | 21725 | — | — | 1.95 |
| spread | 8 | mutex_read | 4.92 | 0.04 | 23197 | 1455 | 12.61 | 1.92 |
| hot | 1 | atomic | 57.00 | 3.14 | 44 | — | — | 4.30 |
| hot | 1 | atomic_read | 54.52 | 12.22 | 50 | 18 | 4.18 | 3.81 |
| hot | 1 | local | 227.37 | 10.72 | 30 | — | — | 2.98 |
| hot | 1 | mutex | 57.60 | 3.14 | 44 | — | — | 1.52 |
| hot | 1 | mutex_read | 52.85 | 7.66 | 51 | 19 | 6.15 | 1.25 |
| hot | 2 | atomic | 10.00 | 0.12 | 421 | — | — | 7.79 |
| hot | 2 | atomic_read | 9.76 | 0.29 | 436 | 192 | 7.61 | 7.83 |
| hot | 2 | local | 442.93 | 69.49 | 30 | — | — | 7.89 |
| hot | 2 | mutex | 2.18 | 0.31 | 3126 | — | — | 2.28 |
| hot | 2 | mutex_read | 3.47 | 0.23 | 3053 | 530 | 10.70 | 2.12 |
| hot | 4 | atomic | 9.18 | 0.20 | 861 | — | — | 7.83 |
| hot | 4 | atomic_read | 9.04 | 0.17 | 894 | 408 | 8.34 | 7.83 |
| hot | 4 | local | 644.49 | 195.97 | 41 | — | — | 14.76 |
| hot | 4 | mutex | 8.37 | 0.84 | 10157 | — | — | 2.29 |
| hot | 4 | mutex_read | 9.38 | 0.39 | 10212 | 391 | 10.96 | 2.26 |
| hot | 8 | atomic | 9.55 | 0.09 | 2056 | — | — | 7.81 |
| hot | 8 | atomic_read | 9.51 | 0.11 | 2117 | 782 | 8.56 | 7.84 |
| hot | 8 | local | 1226.72 | 583.64 | 43 | — | — | 28.40 |
| hot | 8 | mutex | 7.40 | 0.13 | 20571 | — | — | 2.29 |
| hot | 8 | mutex_read | 7.46 | 0.09 | 21894 | 965 | 11.96 | 2.04 |

## Memory cost

A separate counting allocator delegated to System and counted requested allocation bytes. These are instrument payloads on this target, excluding allocator bookkeeping, thread stacks, inputs, sample vectors and the test harness. They do not measure RSS. All modes have a 31,744-byte bucket array per histogram. The isolated atomic write probe observed zero allocation bytes over 100,000 calls each to `record` and `record_n`.

| Object | Inline bytes | Requested heap bytes | Total bytes |
| --- | ---: | ---: | ---: |
| Shared atomic, one handle including shared storage | 8 | 31,832 | 31,840 |
| Additional cloned atomic handle | 8 | 0 | 8 |
| Detached atomic snapshot | 80 | 31,744 | 31,824 |
| Mutex with original histogram | 80 | 31,744 | 31,824 |
| Original per worker or one merged result or mutex copy | 64 | 31,744 | 31,808 |

Eight private histograms therefore need 254,464 bytes before allocating a merged output. The timed harness creates controls outside the timed interval even when unused. Those allocations are excluded from this per-object comparison.

## Reproduction

Run the following from the workspace root in Bash with both revisions available. For the recorded binary use a checkout of `a5efe8b2`. Adjust CPU indices only if necessary and record the change. No additional Cargo dependencies are required. Raw samples are local in `target/querybrew/histogram/samples.csv`. Columns are round, writers, hot flag, mode, writes, wall ns, write p99 ns, live read count, median live ns and median final ns. Local logs are `target/hdr.log`, `target/hdr-memory.log` and `target/querybrew/histogram/perf-probe.log`.

```text
03a8ba6033d12eb9d94d29210cfcfaaa16a1f30570d4d66ac9654e1df16b29b7  src/main.rs
8f4fa3f355fec9828799e49071866dcc3d2a27565444e399134f3919a2f594bb  src/local.rs
9118d6662488211c9ebb5031cc4551f30bb2ef30b9a70c6a3044b0e120c8c026  target/release/hdrbench
da1d6343abc6e6702bc3cf0f165660c4d6dba13cf399be8d7981ba3e91452b69  crates/brew-common/src/metrics/histogram.rs
```

<details>
<summary>Timing driver and aggregation</summary>

```bash
set -eu
unset LD_PRELOAD RUSTFLAGS
dir="$PWD/target/querybrew/histogram"
mkdir -p "$dir/src"
git show 63db6a1a:crates/brew-common/src/metrics/histogram.rs >"$dir/src/local.rs"
cd "$dir"
cat >Cargo.toml <<'TOML'
[workspace]
[package]
name="hdrbench"
version="0.1.0"
edition="2024"
[dependencies]
brew-common={path="../../../crates/brew-common"}
TOML
cat >src/main.rs <<'RS'
#[allow(dead_code)]
mod local;
use brew_common::metrics::Histogram;
use local::{Histogram as Local,HIGHEST};
use std::{hint::black_box,sync::{Barrier,Mutex},thread,time::{Duration,Instant}};
const N:usize=262144;
fn pin(cpu:usize){
    unsafe extern "C" {fn sched_setaffinity(pid:i32,size:usize,mask:*const u64)->i32;}
    let mask=1u64<<cpu;
    assert_eq!(unsafe{sched_setaffinity(0,8,&mask)},0);
}
fn input(i:usize,hot:bool)->u64{
    if hot {return 1_000_000}
    let x=(i as u64).wrapping_mul(0x9e3779b97f4a7c15);
    if i%997==0 {HIGHEST+1} else {(128+(x>>57)) << ((x>>32)%29)}
}
fn check(h:&Local,expected:&Local){
    assert_eq!(h,expected);
}
fn writes(v:&[u64],mut record:impl FnMut(u64),lat:&mut Vec<u128>){
    for (i,&x) in v.iter().enumerate(){
        if (i.wrapping_mul(157)+i/64)%64==0 {
            let start=Instant::now();
            record(x);
            lat.push(start.elapsed().as_nanos());
        }else{record(x)}
    }
}
fn run(w:usize,hot:bool,mode:&str,round:usize,n:usize){
    let atomic=Histogram::new(HIGHEST);
    let locked=Mutex::new(Local::new());
    let gate=Barrier::new(w+1);
    let mut times=vec![];
    let mut latency=vec![];
    let mut ready=vec![];
    let mut end=vec![];
    let mut locals=vec![];
    let mut expected=Local::new();
    let values:Vec<_>=(0..n).map(|i|input(i,hot)).collect();
    for &v in &values{expected.record_n(v,w as u64)}
    thread::scope(|s|{
        let mut threads=vec![];
        for worker in 0..w{
            let (values,gate,atomic,locked)=(&values,&gate,&atomic,&locked);
            threads.push(s.spawn(move||{
                pin(10+worker);
                let mut local=Local::new();
                let mut lat=Vec::with_capacity(n/64+1);
                gate.wait();
                let start=Instant::now();
                match mode{
                  "atomic"|"atomic_read"=>writes(values,|v|atomic.record(v),&mut lat),
                  "mutex"|"mutex_read"=>writes(values,|v|locked.lock().unwrap().record(v),&mut lat),
                  "local"=>writes(values,|v|local.record(v),&mut lat),
                  _=>unreachable!()
                }
                (start,Instant::now(),lat,local)
            }));
        }
        gate.wait();
        if mode.ends_with("_read"){
            while threads.iter().any(|t|!t.is_finished()){
                let start=Instant::now();
                if mode=="atomic_read"{black_box(atomic.snapshot());}
                else{black_box(locked.lock().unwrap().clone());}
                times.push(start.elapsed().as_nanos());
                thread::sleep(Duration::from_micros(200));
            }
        }
        for t in threads{
            let (start,finish,l,local)=t.join().unwrap();
            ready.push(start);end.push(finish);latency.extend(l);locals.push(local);
        }
    });
    let duration=(*end.iter().max().unwrap()-*ready.iter().min().unwrap()).as_nanos();
    latency.sort_unstable();
    let p99=latency[(latency.len()*99).div_ceil(100)-1];
    let mut final_time=vec![];
    for _ in 0..11{
        let start=Instant::now();
        if mode=="local"{
            let mut merged=Local::new();
            for h in &locals{merged.merge(h)}
            black_box(&merged);
            final_time.push(start.elapsed().as_nanos());
            check(&merged,&expected);
        } else if mode.starts_with("atomic"){
            let h=black_box(atomic.snapshot());
            final_time.push(start.elapsed().as_nanos());
            assert_eq!((h.count(),h.min(),h.max(),h.clamped()),(expected.count(),expected.min(),expected.max(),expected.clamped()));
            assert_eq!(h.mean(),expected.mean());
            assert!(!h.overflowed());
            for q in [0.0,0.5,0.99,1.0]{assert_eq!(h.quantile(q),expected.quantile(q))}
            assert!(h.buckets().eq(expected.buckets().map(|(a,b,n)|(a,b.min(HIGHEST),n))));
        } else {
            let h=black_box(locked.lock().unwrap().clone());
            final_time.push(start.elapsed().as_nanos());
            check(&h,&expected);
        }
    }
    final_time.sort_unstable();
    times.sort_unstable();
    if round>0{
        println!("{round},{w},{hot},{mode},{},{duration},{p99},{},{},{}",n*w,times.len(),times.get(times.len()/2).unwrap_or(&0),final_time[5]);
    }
}
fn main(){
    pin(19);
    let modes=["atomic","mutex","local","atomic_read","mutex_read"];
    for r in 0..=7 {
        for w in [1,2,4,8]{
            for hot in [true,false]{
                for i in 0..5{run(w,hot,modes[(i+r)%5],r,if r==0 {N/4} else {N})}
            }
        }
    }
}
RS
cargo build --release --offline --bin hdrbench
sha256sum src/main.rs src/local.rs target/release/hdrbench
target/release/hdrbench >samples.csv
wc -l samples.csv
python3 - <<'PY'
import csv,statistics as st
from collections import defaultdict
data=defaultdict(list)
for row in csv.reader(open('samples.csv')):
 r,w,hot,mode,n,duration,p99,k,read,finish=row
 assert int(n)==262144*int(w)
 assert (int(k)>0)==mode.endswith('_read')
 data[(hot,int(w),mode)].append((int(n)*1000/int(duration),int(p99),int(k),int(read)/1000,int(finish)/1000))
assert len(data)==40 and all(len(v)==7 for v in data.values())
for (hot,w,mode),v in sorted(data.items(), reverse=False):
 med,p99,k,read,finish=map(st.median,zip(*v))
 a,b,c=st.quantiles([x[0] for x in v],method='inclusive')
 print('| %s | %s | %s | %.2f | %.2f | %d | %s | %s | %.2f |'%('hot' if hot=='true' else 'spread',w,mode,med,c-a,p99,k or '—',('%.2f'%read) if k else '—',finish))
PY
```

</details>

<details>
<summary>Memory probe, run from the repository root after the timing driver</summary>

```bash
set -eu
cd target/querybrew/histogram
mkdir -p src/bin
cat >src/bin/memory.rs <<'RS'
#[allow(dead_code)]
#[path="../local.rs"] mod local;
use brew_common::metrics::Histogram;
use std::{alloc::{GlobalAlloc,Layout,System},sync::{Mutex,atomic::{AtomicUsize, Ordering::Relaxed}}};
struct Probe;
#[global_allocator]
static HEAP:Probe=Probe;
static BYTES:AtomicUsize=AtomicUsize::new(0);
// SAFETY: count requested bytes and delegate all layouts unchanged.
unsafe impl GlobalAlloc for Probe {
 unsafe fn alloc(&self,l:Layout)->*mut u8{
   BYTES.fetch_add(l.size(),Relaxed);
   unsafe{System.alloc(l)}
 }
 unsafe fn dealloc(&self,p:*mut u8,l:Layout){unsafe{System.dealloc(p,l)}}
}
fn measure<T>(make:impl FnOnce()->T)->T {
 let start=BYTES.load(Relaxed);
 let val=std::hint::black_box(make());
 let heap=BYTES.load(Relaxed)-start;
 println!("inline {} requested {}",size_of::<T>(),heap);
 val
}
fn main(){
 let h=measure(||Histogram::new(local::HIGHEST));
 measure(||for i in 0..100000{h.record(i);h.record_n(i,3)});
 measure(||h.snapshot());
 let m=measure(||Mutex::new(local::Histogram::new()));
 measure(||m.lock().unwrap().clone());
 measure(local::Histogram::new);
}
RS
cargo run --release --offline --bin memory
```

</details>
