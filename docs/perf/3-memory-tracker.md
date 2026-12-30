# Managed allocation accounting across threads

With eight writers sharing one query, the median elapsed time per 64-byte allocation and drop decreased from 676.6 to 473.8 ns (30.0%). With separate queries the decrease was 23.7%. The trade-off is root snapshot time, up from 7.2 to 84.9 ns. A single writer on 64 KiB blocks in the shared case regressed 3.3% with overlapping quartile ranges. Even the two single-writer setups show substantial variation. Treat these measurements as microbenchmarks only.

## Accounting and cost

The old path performed two atomic updates per ancestor on allocation and two on free, plus a peak check. The candidate writes one cumulative counter per ancestor per event. It retains the reservation peak and removes the separate managed capacity peak. Thread-local indices select cache-line-aligned stripes. The query path still crosses three levels and still pays for reservation, zeroing and release. The comparison includes all these changes together.

Each stripe occupies 64 bytes on this build. The root and each pool have 4 KiB of counter storage (24 KiB for the six trackers together), each query 1 KiB and each operator 64 bytes, plus a boxed slice handle and allocation overhead. The previous counters occupied 48 inline bytes per tracker. Readers scan all stripes. Reads during writes are approximate. After writers stop, each run checks zero live bytes and equal allocated and freed bytes. Separate integration tests cover remote drops, resizing, transfer and admission. The stripe counts are bounded defaults. This experiment does not tune them.

## Results

Linux x86-64 guest, Xeon Platinum 8168, 40 visible CPUs, affinity mask 0–15, Rust 1.98.1, Cargo release defaults, host allocator, default MemoryManager configuration, no Keg. Cases run sequentially in base, before, after order. Discard round zero then report seven medians with inclusive [Q1, Q3] in ns per operation. Delta compares after to before. The shared flag selects a single query versus one query per writer. Each thread warms up for one quarter of the measured iterations and waits at a barrier. Time from first start to last finish is divided by total operations across threads. This measures aggregate throughput cost. Thread placement within the mask, frequency and other VM activity are uncontrolled. Root measures a separate loop of 100,000 quiescent root allocation snapshots. Hardware events were unavailable under the guest perf policy. No SQL or end-to-end latency claim.

| Writers | Shared | Bytes | Base | Before | After | Delta |
|---:|:---|---:|---:|---:|---:|---:|
| 1 | true | 64 | 315.1 [250.8, 316.2] | 232.8 [232.3, 233.4] | 203.4 [203.2, 203.9] | -12.6% |
| 1 | true | 65536 | 2951.2 [2906.4, 3063.2] | 2570.4 [2560.1, 2887.8] | 2654.5 [2591.6, 2666.1] | +3.3% |
| 1 | false | 64 | 439.7 [353.1, 445.3] | 316.3 [278.2, 316.9] | 204.9 [204.2, 251.3] | -35.2% |
| 1 | false | 65536 | 3225.9 [3040.1, 3578.2] | 3036.0 [2998.3, 3060.0] | 2944.6 [2667.8, 2988.4] | -3.0% |
| 2 | true | 64 | 724.1 [689.2, 734.3] | 690.2 [669.2, 732.7] | 476.6 [461.8, 499.3] | -30.9% |
| 2 | true | 65536 | 2756.2 [2720.8, 2794.3] | 2557.6 [2290.0, 2709.9] | 1982.5 [1890.1, 2051.9] | -22.5% |
| 2 | false | 64 | 692.5 [678.1, 702.2] | 676.0 [661.8, 703.7] | 540.4 [503.2, 563.3] | -20.1% |
| 2 | false | 65536 | 2689.8 [2324.4, 2787.9] | 2689.2 [2109.0, 2706.8] | 2231.4 [1801.0, 2501.2] | -17.0% |
| 4 | true | 64 | 713.7 [679.3, 743.7] | 735.6 [698.3, 750.4] | 470.9 [468.5, 474.8] | -36.0% |
| 4 | true | 65536 | 1721.7 [1630.6, 1737.2] | 1723.4 [1644.1, 1779.0] | 1447.6 [1430.8, 1474.5] | -16.0% |
| 4 | false | 64 | 603.9 [598.1, 606.6] | 616.5 [606.4, 626.9] | 439.8 [419.1, 449.2] | -28.7% |
| 4 | false | 65536 | 1591.8 [1565.9, 1636.5] | 1586.8 [1566.9, 1620.1] | 1387.6 [1377.7, 1397.8] | -12.6% |
| 8 | true | 64 | 710.2 [703.6, 720.2] | 676.6 [658.5, 678.3] | 473.8 [473.4, 481.1] | -30.0% |
| 8 | true | 65536 | 1224.9 [1204.3, 1241.4] | 1227.3 [1201.2, 1233.5] | 854.1 [848.5, 871.7] | -30.4% |
| 8 | false | 64 | 565.7 [558.1, 568.1] | 567.4 [566.8, 574.2] | 432.7 [431.1, 440.2] | -23.7% |
| 8 | false | 65536 | 1089.4 [1070.8, 1109.3] | 1090.0 [1087.3, 1126.3] | 861.2 [844.6, 872.9] | -21.0% |
| 16 | true | 64 | 640.4 [635.6, 649.1] | 643.4 [636.8, 656.1] | 496.0 [478.9, 503.4] | -22.9% |
| 16 | true | 65536 | 678.5 [674.9, 700.6] | 687.9 [679.5, 694.2] | 511.6 [502.8, 528.7] | -25.6% |
| 16 | false | 64 | 555.5 [554.6, 559.5] | 558.0 [549.6, 567.3] | 454.4 [451.7, 456.8] | -18.6% |
| 16 | false | 65536 | 611.7 [608.4, 617.9] | 611.0 [608.2, 617.7] | 474.1 [472.1, 478.3] | -22.4% |
| 1 | root | 0 | 7.2 [7.1, 7.4] | 7.2 [7.1, 7.3] | 84.9 [84.2, 85.3] | +1079.9% |

## Reproduction

The merge base is `c6489ba6`, the initial metrics PR is `e3f9e810`, and the sharded runtime is `552db6d5`. The following SHA-256 values identify the local probe binaries in that order.

```text
0ac2f11426f3961e81b6c394d74c8f615b27af1f2699fb9149bd6a3247cd07fc  base
4af175411968dfae704da0a997c9928b1e4ac2bc624643bcd9579557d6aea01a  before
811053a8267ebe62b3562d9883a51c8a39fb8a240e17bb78c168fb372c364136  after
```

Save this driver as `target/querybrew/tracker/probe.rs`. The shell fragment below runs from the repository root with the dependencies cached. CSV columns are writer count, shared flag, bytes and ns per operation.

```rust
use brew_runtime::{MemoryManager,Allocator};
use std::{alloc::Layout,hint::black_box,sync::Barrier,thread,time::Instant};
fn main(){
 let m=MemoryManager::new(Default::default(),usize::MAX).unwrap();
 let root=m.root_tracker();
 for w in [1,2,4,8,16] {
 for shared in [true,false] {
 let q=||m.create_query_tracker(brew_common::QueryId::new_v7(),None).unwrap();
 let first=q();
 let owners:Vec<_>=(0..w).map(|_|Allocator::new(if shared{first.clone()}else{q()})).collect();
 for (size,n) in [(64,12000),(65536,512)] {
 let layout=Layout::from_size_align(size,8).unwrap();
 let gate=Barrier::new(w);
 let elapsed=thread::scope(|s|{
 let handles:Vec<_>=owners.iter().map(|a|s.spawn(||{
 for _ in 0..n/4{drop(black_box(a.allocate(layout).unwrap()));}
 gate.wait();
 let start=Instant::now();
 for _ in 0..n{drop(black_box(a.allocate(layout).unwrap()));}
 (start,Instant::now())
 })).collect();
 let r:Vec<_>=handles.into_iter().map(|h|h.join().unwrap()).collect();
 r.iter().map(|p|p.1).max().unwrap()-r.iter().map(|p|p.0).min().unwrap()
 });
 let t=root.allocation_stats();
 assert_eq!(t.live_bytes,0);assert_eq!(t.allocated_bytes,t.freed_bytes);
 println!("{w},{shared},{size},{}",elapsed.as_nanos() as f64/(w*n) as f64);
 }
 }
 }
 let start=Instant::now();
 for _ in 0..100000{black_box(root.allocation_stats());}
 println!("1,root,0,{}",start.elapsed().as_nanos() as f64/100000.);
}

```

```sh
build() {
set -eu
d=$PWD/target/querybrew/tracker
mkdir -p "$d/$1-src"
git archive "$2" |tar -xf - -C "$d/$1-src"
  cd "$d/$1-src"
mkdir -p crates/brew-runtime/examples
cp ../probe.rs crates/brew-runtime/examples/probe.rs
cargo build --offline --release -p brew-runtime --example probe
cp target/release/examples/probe "../$1"
}
(build base c6489ba6)
(build before e3f9e810)
(build after 552db6d5)
set -e
cd target/querybrew/tracker
sha256sum base before after >hashes
for i in {0..7}; do
 for mode in base before after; do
 taskset -c 0-15 ./$mode >$mode-$i.csv
 done
done
```
