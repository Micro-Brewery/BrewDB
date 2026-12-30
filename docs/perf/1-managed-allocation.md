# Managed allocation, KegAllocator and the process heap

**Keg remains a candidate for workloads with large blocks and remote frees.** The current `brewdb` entry point leaves the process heap untouched and does not enable `brew-runtime/keg`. Allocator selection through startup configuration is deferred. Throughout this report, `server` denotes the experimental pairing of global and directly managed Keg used by the historical builds. No timing here measures a running database server.

Direct managed calls isolate the physical policy from the host. The timings show no consistent advantage from skipping the process entry point. The earlier tables below use `hybrid` as the historical driver label. They predate `KegAllocator` and retain their original meanings.

## Cache cleanup under pressure

Compared `cf53ca2d161ed1627ef14fe71e6068ffeb5124c7` with the pre-cleanup binaries from `8831fd8c`. All 528 process runs used the same six modes, rotation, workloads, CPU mask and warmups as the entry point comparison below. Here `prior-system` and `prior-server` refer to the **pre-cleanup** System and Keg binaries. Neither of these controls has the new cache counters. The normal-pressure runs measure the cost of shipping the feature. A separate loop exercises cleanup.

On the server build, median 64-byte allocation moved from 189.06 to 187.20 ns. Large blocks went from 104.84 to 105.83 µs and managed resize from 46.17 to 46.60 µs. Remote handoff fell from 1.359 to 1.321 µs while transfer round trips rose from 183.48 to 188.15 ns. The raw and arena medians dropped by 11% and 20% respectively. Neither tiny operation directly consults the mapping cache. Build layout and timing variability limit attribution. On this run System still had faster managed growth (41.74 µs) and lower remote peak RSS (6.32 versus 8.88 MiB), with slower and more variable remote handoff (2.279 µs, IQR 1.004 µs).

### Sustained pressure

Each process holds a fixed reservation against a 100 MiB root with a one-byte slab. It repeatedly allocates and drops a 256 KiB managed zeroed block at 4 KiB alignment, writing its first byte. Both builds use the Keg server configuration. One CPU (10), 1,024 warmups, 8,192 measured iterations and eight alternating process pairs per pressure level. Peak RSS is the process high water mark. New counters are sampled outside the loop.

| Held MiB | Build | ns/op | IQR ns | Mops/s | Peak MiB | Median hits | Median misses | Median trimmed MiB |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 50 | old | 9536.64 | 566.37 | 0.1049 | 2.67 | — | — | — |
| 50 | new | 9609.05 | 172.74 | 0.1041 | 2.69 | 8192 | 0 | 0 |
| 75 | old | 9669.03 | 411.39 | 0.1034 | 2.67 | — | — | — |
| 75 | new | 9947.47 | 89.19 | 0.1005 | 2.69 | 8184 | 8 | 2 |
| 85 | old | 9672.10 | 158.55 | 0.1034 | 2.68 | — | — | — |
| 85 | new | 9825.10 | 595.98 | 0.1018 | 2.70 | 8184 | 8 | 2 |

Across 48 successful runs, Reclaim and Spill increased medians by 2.9% and 1.6% respectively. Both had eight median misses per 8,192 operations. The measured 2 MiB is cumulative unmapped space across successive buffer lifetimes. Peak RSS changed little. An initial trial with `getrusage` gave a constant 12.5 MiB median across modes, possibly inherited from the launcher, so the table uses a complete rerun reading `VmHWM` from `/proc/self/status` as in the main experiment.

One engine coalesces physical cleanup within 10 ms at the same or lower pressure, except for net cache growth during callbacks. The cache can refill on the next drop. Other engines can initiate independent cleanup. This loop has one reusable block, no registered spill handles and no logical bytes reclaimed. It cannot predict the cost of unmapping 256 fragmented ranges, multiple competing engines or production fault rates. A failed unmap counts as a failure and may leave an unreachable mapping. No mapping trim earns admission credit.

### Attribution limits

Keg exposes process totals without sampled allocation stacks. The host counting probe below was also run offline with `valgrind --tool=massif --pages-as-heap=yes --time-unit=B --detailed-freq=1 --massif-out-file=target/querybrew/massif/keg.out target/querybrew/keg-probe/target/release/hostcheck` after its Keg build. Create the output directory first. `ms_print` showed a stack through `Allocator::allocate_reserved` including a 1 GiB mimalloc virtual mapping for a 151,337-byte request. This can locate mapping sites. A live-object flame graph or resident-byte profile needs different evidence. No stack capture was installed in the allocator.

<details>
<summary>Normal pressure, eight observations per cell</summary>

| Case | Build | ns/op | IQR ns | Mops/s | Peak MiB |
| --- | --- | ---: | ---: | ---: | ---: |
| raw | prior-system | 29.75 | 0.82 | 33.6107 | 2.38 |
| raw | system | 29.88 | 1.28 | 33.4696 | 2.39 |
| raw | prior-server | 19.49 | 2.83 | 51.3176 | 2.56 |
| raw | global | 17.31 | 2.51 | 57.7782 | 2.55 |
| raw | direct | 28.70 | 1.22 | 34.8413 | 2.51 |
| raw | server | 17.29 | 1.70 | 57.8320 | 2.54 |
| reserve | prior-system | 99.54 | 0.87 | 10.0465 | 2.38 |
| reserve | system | 99.13 | 1.05 | 10.0874 | 2.38 |
| reserve | prior-server | 99.27 | 1.54 | 10.0734 | 2.56 |
| reserve | global | 100.39 | 1.09 | 9.9614 | 2.55 |
| reserve | direct | 100.41 | 1.20 | 9.9591 | 2.50 |
| reserve | server | 99.59 | 0.57 | 10.0411 | 2.54 |
| managed | prior-system | 195.83 | 1.45 | 5.1064 | 2.39 |
| managed | system | 194.68 | 2.05 | 5.1366 | 2.39 |
| managed | prior-server | 189.06 | 5.32 | 5.2893 | 2.58 |
| managed | global | 187.14 | 1.78 | 5.3437 | 2.54 |
| managed | direct | 188.61 | 5.20 | 5.3019 | 2.56 |
| managed | server | 187.20 | 2.82 | 5.3419 | 2.55 |
| operator | prior-system | 231.90 | 6.94 | 4.3122 | 2.38 |
| operator | system | 232.20 | 2.62 | 4.3067 | 2.38 |
| operator | prior-server | 225.14 | 5.69 | 4.4417 | 2.55 |
| operator | global | 223.18 | 6.48 | 4.4807 | 2.55 |
| operator | direct | 223.58 | 3.65 | 4.4727 | 2.57 |
| operator | server | 223.90 | 2.61 | 4.4662 | 2.56 |
| arena | prior-system | 10.42 | 3.26 | 95.9392 | 2.44 |
| arena | system | 11.21 | 2.11 | 89.2290 | 2.44 |
| arena | prior-server | 11.27 | 1.05 | 88.7005 | 2.62 |
| arena | global | 8.21 | 3.55 | 121.8727 | 2.64 |
| arena | direct | 8.25 | 2.50 | 121.1418 | 2.58 |
| arena | server | 8.98 | 3.11 | 111.3417 | 2.64 |
| large | prior-system | 676716.11 | 14315.82 | 0.0015 | 34.38 |
| large | system | 674619.30 | 15301.18 | 0.0015 | 34.38 |
| large | prior-server | 104839.23 | 1565.22 | 0.0095 | 34.57 |
| large | global | 105588.62 | 2158.93 | 0.0095 | 34.56 |
| large | direct | 104726.74 | 2368.36 | 0.0095 | 34.50 |
| large | server | 105828.75 | 2824.75 | 0.0094 | 34.55 |
| grow | prior-system | 38833.41 | 271.04 | 0.0258 | 3.40 |
| grow | system | 39199.81 | 2180.46 | 0.0255 | 3.38 |
| grow | prior-server | 46287.96 | 3354.24 | 0.0216 | 3.93 |
| grow | global | 45730.25 | 2692.07 | 0.0219 | 3.94 |
| grow | direct | 40553.58 | 2525.73 | 0.0247 | 3.50 |
| grow | server | 44246.76 | 3384.61 | 0.0226 | 3.95 |
| resize | prior-system | 40750.75 | 1632.05 | 0.0245 | 3.39 |
| resize | system | 41739.45 | 2245.69 | 0.0240 | 3.38 |
| resize | prior-server | 46168.28 | 3920.75 | 0.0217 | 3.94 |
| resize | global | 45198.54 | 678.44 | 0.0221 | 3.91 |
| resize | direct | 48010.33 | 2476.36 | 0.0208 | 3.89 |
| resize | server | 46597.99 | 2185.23 | 0.0215 | 3.93 |
| remote | prior-system | 2494.61 | 692.22 | 0.4009 | 5.28 |
| remote | system | 2278.76 | 1003.74 | 0.4388 | 6.32 |
| remote | prior-server | 1358.71 | 26.80 | 0.7360 | 8.85 |
| remote | global | 1347.30 | 52.05 | 0.7422 | 8.88 |
| remote | direct | 1365.83 | 29.82 | 0.7322 | 8.75 |
| remote | server | 1321.24 | 54.08 | 0.7569 | 8.88 |
| direct | prior-system | 842.77 | 13.84 | 1.1866 | 2.39 |
| direct | system | 843.87 | 14.04 | 1.1850 | 2.38 |
| direct | prior-server | 837.93 | 4.92 | 1.1934 | 2.55 |
| direct | global | 833.76 | 3.15 | 1.1994 | 2.55 |
| direct | direct | 837.48 | 5.82 | 1.1941 | 2.50 |
| direct | server | 833.51 | 8.42 | 1.1997 | 2.54 |
| transfer | prior-system | 186.08 | 3.98 | 5.3740 | 2.38 |
| transfer | system | 184.50 | 3.71 | 5.4202 | 2.38 |
| transfer | prior-server | 183.48 | 2.09 | 5.4502 | 2.56 |
| transfer | global | 184.35 | 1.47 | 5.4246 | 2.58 |
| transfer | direct | 185.40 | 3.98 | 5.3937 | 2.55 |
| transfer | server | 188.15 | 6.68 | 5.3149 | 2.55 |

</details>

<details>
<summary>Reproduce both pressure runs</summary>

Retain the generated `allocator-final` and `keg` directories from the previous steps. At `cf53ca2d` rerun the first Bash block under “Reproduce the Keg runs” with `dir="$PWD/target/querybrew/keg-pressure"`. Replace its three lines from `cp ../allocator-final/{Cargo.lock,system,hybrid} .` through `mv hybrid prior-server` with these lines. Add `#[allow(dead_code)]` immediately before `mod keg;` in the driver. The CSV is `target/querybrew/keg-pressure/samples.csv`.

```bash
cp ../keg/Cargo.lock .
cp ../keg/server prior-server
cp ../keg/system prior-system
```

```text
9333b203bcb452a7135b3e29c138ff10d9dfa15cb72b4b1949169402bf14d94e  src/keg.rs
9bf94cdabd3673ba7dc66ed4748026d1908f0935e1bcb1bcccbc97578f444fe1  Cargo.lock
2762a53649f87217cf8b568a29bb2cd1f05e7ebbb1ded7f5da9056566fbf4599  system
c22397f31df428c605c2a088a67f5b5dc80b456cf6e76c48bdcc6aa22c6a8d57  global
e8f97c400663bda0fb966250a22e9e61c60a207176296225aad9dedff5a1b72d  direct
fcc5243c8fcb83aecb6684305b60feb55c93bcf068b1602fc5d2df0dbb813d5c  server
07f662c4653ff4ab76a43cc75b068cda95f1122bd839753610922448b42953de  prior-system
834dc0933b254c7dcbc92d272f94c0e982e2c6cb20a3e048b926a9c96e192667  prior-server
```

From the repository root, run this additional Bash block for the sustained pressure comparison. The CSV in `target/querybrew/cacheloop/runs.csv` records round, build, held MiB, total ns, hits, misses, trimmed bytes and peak KiB. The older build emits placeholders of zero for unavailable counters.

```bash
set -eu
unset LD_PRELOAD MALLOC_CONF MIMALLOC_PURGE_DELAY MALLOC_TRIM_THRESHOLD_
root="$PWD"
dir="$root/target/querybrew/cacheloop"
mkdir -p "$dir/src" "$dir-old"
git archive 8831fd8c | tar -x -C "$dir-old"
cd "$dir"
cp ../keg/Cargo.lock .
cat >src/main.rs <<'RS'
use brew_runtime::{Allocator, KegAllocator, MemoryManager, MemoryManagerConfig};
use brew_common::ByteSize;
use std::{alloc::Layout, hint::black_box, time::Instant};
#[global_allocator]
static HEAP: KegAllocator = KegAllocator;
fn main(){
    const MIB:usize=1<<20;
    let mb: usize=std::env::args().nth(1).unwrap().parse().unwrap();
    let mm=MemoryManager::new(MemoryManagerConfig{limit_bytes:ByteSize::from_bytes(100*MIB as u64),thread_slab_bytes:ByteSize::from_bytes(1),..Default::default()},usize::MAX).unwrap();
    let _credit=mm.root_tracker().reserve(mb*MIB).unwrap();
    let alloc=Allocator::new(mm.root_tracker().clone());
    let layout=Layout::from_size_align(MIB/4,4096).unwrap();
    let run=|| {let mut b=alloc.allocate(layout).unwrap(); b.as_mut_slice()[0]=1; black_box(b);};
    for _ in 0..1024 {run()}
    #[cfg(feature="counts")]
    let before=KegAllocator::snapshot();
    let start=Instant::now();
    for _ in 0..8192 {run()}
    let elapsed=start.elapsed().as_nanos();
    #[cfg(feature="counts")]
    let counts={let s=KegAllocator::snapshot(); (s.hits_total-before.hits_total,s.misses_total-before.misses_total,s.trimmed_bytes_total-before.trimmed_bytes_total)};
    #[cfg(not(feature="counts"))]
    let counts=(0,0,0);
    assert_eq!(mm.root_tracker().reserved_bytes(),mb*MIB);
    let status=std::fs::read_to_string("/proc/self/status").unwrap();
    let rss=status.lines().find(|l|l.starts_with("VmHWM:")).unwrap().split_whitespace().nth(1).unwrap();
    println!("{mb},{elapsed},{},{},{},{rss}",counts.0,counts.1,counts.2);
}
RS
for mode in old new; do
  path="$root"
  features=counts
  if [ "$mode" = old ]; then path="$dir-old"; features=""; fi
  sed '/^\[features\]/,$d' ../keg/Cargo.toml | sed "s|../../../crates/|$path/crates/|g" > Cargo.toml
  printf '[features]\ndefault=["brew-runtime/keg"]\ncounts=[]\n' >>Cargo.toml
  cargo build --release --features "$features"
  cp target/release/allocbench "$mode-bin"
done
sha256sum old-bin new-bin src/main.rs
python3 - <<'PY'
import statistics as st,subprocess
data={}
with open("runs.csv","w") as csv:
 for r in range(8):
    for mb in [50,75,85]:
        for mode in ['old','new'][::(-1)**r]:
            row=subprocess.check_output(['taskset','-c','10','./'+mode+'-bin',str(mb)],text=True).strip()
            print(r,mode,row,file=csv,sep=',',flush=True)
            _,elapsed,hits,misses,trimmed,rss=map(int,row.split(','))
            data.setdefault((mb,mode),[]).append([elapsed/8192,hits,misses,trimmed/262144,rss/1024])
for k,v in data.items():
 t,h,m,b,rss=zip(*v)
 q1,median,q3=st.quantiles(t,method='inclusive')
 print(k,round(median,2),round(q3-q1,2),round(1000/median,4),st.median(h),st.median(m),st.median(b),round(st.median(rss),2))
PY
```

```text
e7832ff38e18d9935c92c05da8d7ac3439c8e15ef55c5e8cac4facecfd7d341b  old-bin
24bf12290845b6f7b7a46ecfb84781a18fc1737f15854142b0127d0b96ab7505  new-bin
15b5fe2b11c905af6e7841e7c5f565a8a2c07d6b2c87d87bc64efdce4ec0bf71  src/main.rs
```

</details>

## Keg entry point comparison

Code `8831fd8c8d13220ffbdf1206530b792626bdc3ac` versus `06fe960e436c6c7dc3e17a0bcd63cf3864e266cc`. Same host, release profile, compiler, cases, 10–11 CPU mask and eight rotating rounds as the historical method below. All 528 fresh processes completed. The controls use the same timed workload source and the same Keg implementation. The standalone service has no SQL execution at this milestone. `server` reproduces the allocator configuration of that revision in the harness.

| Build | Process allocator | Managed path |
| --- | --- | --- |
| `prior-system` | System | 06fe960e via host |
| `prior-server` | Original standalone hybrid policy at 06fe960e | 06fe960e via host |
| `system` | System | Runtime without `keg`, via host |
| `global` | Keg compiled only into the driver | Runtime without `keg`, via host |
| `direct` | System | Direct `brew-runtime/keg`, no global Keg registration |
| `server` | Keg registered by the executable | Direct `brew-runtime/keg`, same type and mapping cache |

- **Same physical policy, different dispatch.** With Keg as the process allocator, going from `global` to `server` changed 64-byte managed time from 188.05 to 188.94 ns, managed growth from 46.74 to 45.91 µs and remote handoff from 1.324 to 1.309 µs. These differences are small next to the observed IQRs. Generated code and allocator placement also vary across builds. The new server arena median was 11.04 ns per slice, up from 9.06 ns on the previous server build. Its `global` control took 10.96 ns.
- **Same host, different physical policy.** Keeping System for ordinary collections, `system` versus `direct` changed large blocks from 674.85 to 104.42 µs, managed growth from 39.85 to 47.26 µs and remote handoff from 2.516 to 1.340 µs. Median peak RSS in that remote case rose from 6.32 to 8.73 MiB. Ordinary Vec growth stayed close (40.99 and 40.51 µs). System handoff remained variable with an IQR of 982 ns. The diagnostic below explains why a single run gives limited evidence on this case.
- **Provenance.** An independent counting process allocator delegated to System. For a 4 KiB-aligned 151,337-byte allocation, tracker transfer, remote growth to 312,779 and final drop it observed one matching zeroed allocation, realloc and free in the host build and zero of each in the Keg build. Both retained the original prefix, cleared growth and finished with no reserved bytes. `nm -C` found exactly one `::KEPT` mapping cache in each Keg executable and none in the System build. No architecture beyond Linux x86-64 was executed.

<details>
<summary>All six modes, medians, inclusive IQRs, throughput and peak process RSS</summary>

| Case | Build | ns/op | IQR ns | Mops/s | Peak MiB |
| --- | --- | ---: | ---: | ---: | ---: |
| raw | prior-system | 30.06 | 1.66 | 33.2629 | 2.39 |
| raw | system | 29.59 | 1.16 | 33.7990 | 2.39 |
| raw | prior-server | 16.72 | 1.84 | 59.8242 | 2.57 |
| raw | global | 16.77 | 1.20 | 59.6232 | 2.56 |
| raw | direct | 29.61 | 0.75 | 33.7674 | 2.53 |
| raw | server | 19.80 | 0.92 | 50.5123 | 2.55 |
| reserve | prior-system | 99.64 | 0.37 | 10.0360 | 2.38 |
| reserve | system | 99.44 | 0.36 | 10.0560 | 2.39 |
| reserve | prior-server | 99.60 | 1.55 | 10.0399 | 2.57 |
| reserve | global | 99.36 | 0.38 | 10.0646 | 2.55 |
| reserve | direct | 101.28 | 1.47 | 9.8741 | 2.50 |
| reserve | server | 99.59 | 0.62 | 10.0409 | 2.54 |
| managed | prior-system | 196.05 | 2.75 | 5.1008 | 2.38 |
| managed | system | 196.22 | 1.11 | 5.0963 | 2.39 |
| managed | prior-server | 188.31 | 2.34 | 5.3103 | 2.57 |
| managed | global | 188.05 | 1.65 | 5.3178 | 2.54 |
| managed | direct | 186.42 | 3.49 | 5.3641 | 2.57 |
| managed | server | 188.94 | 3.68 | 5.2927 | 2.55 |
| operator | prior-system | 229.44 | 6.61 | 4.3584 | 2.39 |
| operator | system | 233.66 | 5.83 | 4.2798 | 2.40 |
| operator | prior-server | 223.79 | 5.44 | 4.4685 | 2.57 |
| operator | global | 226.57 | 10.87 | 4.4137 | 2.55 |
| operator | direct | 224.35 | 2.82 | 4.4573 | 2.55 |
| operator | server | 225.24 | 6.88 | 4.4397 | 2.55 |
| arena | prior-system | 10.56 | 3.02 | 94.7221 | 2.44 |
| arena | system | 9.63 | 2.42 | 103.8202 | 2.45 |
| arena | prior-server | 9.06 | 1.61 | 110.4159 | 2.65 |
| arena | global | 10.96 | 3.29 | 91.2671 | 2.62 |
| arena | direct | 10.27 | 3.18 | 97.3402 | 2.58 |
| arena | server | 11.04 | 1.58 | 90.5632 | 2.61 |
| large | prior-system | 676174.09 | 14094.04 | 0.0015 | 34.38 |
| large | system | 674849.23 | 14025.29 | 0.0015 | 34.38 |
| large | prior-server | 104018.14 | 3909.64 | 0.0096 | 34.58 |
| large | global | 103071.19 | 1447.54 | 0.0097 | 34.55 |
| large | direct | 104418.63 | 2010.45 | 0.0096 | 34.50 |
| large | server | 103800.67 | 4321.20 | 0.0096 | 34.56 |
| grow | prior-system | 41220.39 | 2363.68 | 0.0243 | 3.39 |
| grow | system | 40993.36 | 2707.72 | 0.0244 | 3.39 |
| grow | prior-server | 45093.09 | 2027.83 | 0.0222 | 3.95 |
| grow | global | 45614.71 | 1802.97 | 0.0219 | 3.92 |
| grow | direct | 40506.32 | 1660.23 | 0.0247 | 3.50 |
| grow | server | 45255.70 | 1360.92 | 0.0221 | 3.93 |
| resize | prior-system | 40713.71 | 1646.04 | 0.0246 | 3.39 |
| resize | system | 39851.82 | 1043.57 | 0.0251 | 3.38 |
| resize | prior-server | 44980.13 | 2390.22 | 0.0222 | 3.93 |
| resize | global | 46742.78 | 2900.80 | 0.0214 | 3.94 |
| resize | direct | 47259.33 | 2021.18 | 0.0212 | 3.88 |
| resize | server | 45913.41 | 2859.56 | 0.0218 | 3.92 |
| remote | prior-system | 2500.18 | 484.33 | 0.4000 | 5.63 |
| remote | system | 2516.19 | 981.87 | 0.3974 | 6.32 |
| remote | prior-server | 1318.13 | 27.24 | 0.7587 | 8.85 |
| remote | global | 1323.88 | 55.65 | 0.7554 | 8.89 |
| remote | direct | 1340.22 | 35.77 | 0.7461 | 8.73 |
| remote | server | 1309.41 | 56.61 | 0.7637 | 8.94 |
| direct | prior-system | 828.48 | 7.13 | 1.2070 | 2.38 |
| direct | system | 831.48 | 12.60 | 1.2027 | 2.39 |
| direct | prior-server | 842.45 | 22.10 | 1.1870 | 2.54 |
| direct | global | 835.35 | 6.59 | 1.1971 | 2.54 |
| direct | direct | 837.36 | 5.63 | 1.1942 | 2.52 |
| direct | server | 836.35 | 21.84 | 1.1957 | 2.53 |
| transfer | prior-system | 184.70 | 2.02 | 5.4141 | 2.35 |
| transfer | system | 183.61 | 2.57 | 5.4463 | 2.39 |
| transfer | prior-server | 189.14 | 3.35 | 5.2871 | 2.56 |
| transfer | global | 188.19 | 3.37 | 5.3139 | 2.55 |
| transfer | direct | 189.28 | 4.53 | 5.2833 | 2.51 |
| transfer | server | 183.24 | 3.13 | 5.4574 | 2.55 |

</details>

<details>
<summary>Reproduce the Keg runs and verify dispatch</summary>

Prepare `target/querybrew/allocator-final` using the historical reproduction at `06fe960e` below. Keep the original executables and generated source in that directory. From the `8831fd8c` checkout run this block with Bash. The `global` control compiles the physical module only in the driver, while the direct builds enable only the runtime copy. The raw CSV is `target/querybrew/keg/samples.csv`. Each row contains round, mode, case, iterations, total nanoseconds and peak KiB.

```bash
set -eu
unset LD_PRELOAD MALLOC_CONF MIMALLOC_PURGE_DELAY MALLOC_TRIM_THRESHOLD_
dir="$PWD/target/querybrew/keg"
mkdir -p "$dir/src"
cp crates/brew-runtime/src/allocator/keg.rs "$dir/src/keg.rs"
cd "$dir"
cp ../allocator-final/{Cargo.lock,system,hybrid} .
mv system prior-system
mv hybrid prior-server
sed '/^\[features\]/,$d' ../allocator-final/Cargo.toml >Cargo.toml
cat >>Cargo.toml <<'TOML'
[features]
global = ["dep:libmimalloc-sys"]
direct = ["brew-runtime/keg"]
server = ["brew-runtime/keg"]
TOML
cat >src/main.rs <<'RS'
use brew_runtime::{Allocator, Arena, MemoryManager};
use std::{alloc::Layout, hint::black_box, time::Instant};
#[cfg(feature="global")]
mod keg;
#[cfg(feature="global")]
#[global_allocator]
static HEAP: keg::KegAllocator = keg::KegAllocator;
#[cfg(feature="server")]
#[global_allocator]
static HEAP: brew_runtime::KegAllocator = brew_runtime::KegAllocator;
RS
sed -n '/^fn touch/,$p' ../allocator-final/src/main.rs >>src/main.rs
for mode in '' global direct server; do
  cargo build --release --features "$mode"
  cp target/release/allocbench "./${mode:-system}"
done
sha256sum src/keg.rs Cargo.lock system global direct server prior-system prior-server
python3 - <<'PY'
import csv,statistics as st,subprocess
names='prior-system system prior-server global direct server'.split()
cases='raw reserve managed operator arena large grow resize remote direct transfer'.split()
data={}
with open('samples.csv','w') as out:
    for r in range(8):
        for case in cases:
            k=r%len(names)
            for name in names[k:]+names[:k]:
                row=subprocess.check_output(['taskset','-c','10,11','./'+name,case],text=True).strip()
                print(r,name,row,sep=',',file=out,flush=True)
                _,n,t,rss=row.split(',')
                data.setdefault((case,name),[]).append((int(t)/int(n),int(rss)/1024))
for case in cases:
    for name in names:
        samples,rss=zip(*data[case,name])
        lo,m,hi=st.quantiles(samples,method='inclusive')
        print(f'| {case} | {name} | {m:.2f} | {hi-lo:.2f} | {1000/m:.4f} | {st.median(rss):.2f} |')
PY
for mode in system global direct server; do
  nm -C "$mode" | grep -E '::KEPT$| mi_malloc$| mremap' || true
done
```

SHA-256 identities for this run follow.

```text
f94e411dd5311a06685a546f33267636815f7d450832f4b5acd6a970ab6eec65  src/keg.rs
9bf94cdabd3673ba7dc66ed4748026d1908f0935e1bcb1bcccbc97578f444fe1  Cargo.lock
07f662c4653ff4ab76a43cc75b068cda95f1122bd839753610922448b42953de  system
a1c5eb028d0599d35bfe1153b91553cb2093fcc45214226d3d534fcad67934c0  global
be8a505d1d20dacca37bbc0d187ab391748f131827f158ca4bee16424b6c00a3  direct
834dc0933b254c7dcbc92d272f94c0e982e2c6cb20a3e048b926a9c96e192667  server
6fbff85af0c528edb2bee13654c766bd7a99112ca6562e9c2fa3fc30f475703c  prior-system
dcd9a29278d70a188261c856f7ecb28bc85faf00aca46b676de8745acd39285e  prior-server
```

Run the separate host probe from the checkout root. It counts only its distinctive layouts, outside the timed loops.

```bash
mkdir -p target/querybrew/keg-probe/src
cd target/querybrew/keg-probe
cat >Cargo.toml <<'TOML'
[workspace]
[package]
name="hostcheck"
version="0.1.0"
edition="2024"
[dependencies]
brew-runtime = { path = "../../../crates/brew-runtime" }
[features]
keg = ["brew-runtime/keg"]
TOML
cat >src/main.rs <<'RS'
use std::{alloc::{System,GlobalAlloc,Layout},sync::atomic::{AtomicUsize,Ordering::Relaxed}};
use brew_runtime::{MemoryManager,Allocator,MemoryPool};
struct Probe;
#[global_allocator] static HEAP:Probe=Probe;
static ZERO:AtomicUsize=AtomicUsize::new(0);
static GROW:AtomicUsize=AtomicUsize::new(0);
static DROP:AtomicUsize=AtomicUsize::new(0);
const A:usize=151337; const B:usize=312779;
// SAFETY: only counts selected calls before delegating unchanged to System.
unsafe impl GlobalAlloc for Probe {
 unsafe fn alloc(&self,l:Layout)->*mut u8{unsafe{System.alloc(l)}}
 unsafe fn alloc_zeroed(&self,l:Layout)->*mut u8{if l.size()==A{ZERO.fetch_add(1,Relaxed);}unsafe{System.alloc_zeroed(l)}}
 unsafe fn realloc(&self,p:*mut u8,l:Layout,n:usize)->*mut u8{if l.size()==A && n==B{GROW.fetch_add(1,Relaxed);}unsafe{System.realloc(p,l,n)}}
 unsafe fn dealloc(&self,p:*mut u8,l:Layout){if l.size()==B{DROP.fetch_add(1,Relaxed);}unsafe{System.dealloc(p,l)}}
}
fn main(){
 let m=MemoryManager::new(Default::default(),usize::MAX).unwrap();
 let mut block=Allocator::new(m.root_tracker().clone()).allocate(Layout::from_size_align(A,4096).unwrap()).unwrap();
 assert!(block.as_slice().iter().all(|&b|b==0));
 block.as_mut_slice()[A-1]=11;
 block.transfer_to(&m.pool_tracker(MemoryPool::IoBuffer)).unwrap();
 std::thread::spawn(move||{
   block.resize(B).unwrap();assert_eq!(block.as_slice()[A-1],11);assert_eq!(block.as_slice()[B-1],0);drop(block);
 }).join().unwrap();
 brew_runtime::flush_current_thread_slab();
 assert_eq!(m.root_tracker().reserved_bytes(),0);
 let observed=[ZERO.load(Relaxed),GROW.load(Relaxed),DROP.load(Relaxed)];
 println!("keg={} observed={observed:?}",cfg!(feature="keg"));
 assert_eq!(observed,[usize::from(!cfg!(feature="keg"));3]);
}
RS
cargo run --release
cargo run --release --features keg
```

</details>

## Historical timing at 06fe960e and 59172c09

**The historical recommendation at `06fe960e` favored the hybrid policy.** The Linux hybrid completed 1 MiB batch allocations in 103.35 µs per block and remote frees in 1.33 µs per handoff. System took 671.61 and 2.60 µs, respectively. System remains useful for growth-heavy work and as a fallback without a mapping cache. The plain mimalloc adapter was slightly faster for remote frees (1.31 µs). The hybrid retained a 34.57 MiB median high-water mark in the large case versus 36.64 MiB for plain mimalloc, but reached 8.89 MiB for remote frees versus 3.69 MiB with System. Idle mappings may stay resident after managed counters fall. These microbenchmarks leave server workload selection open.

### What changed at 06fe960e

- The Engine now uses the same tracker as every descendant. Against the previous PR head with the original heap held fixed, a round trip between operator trackers took 188.13 ns (-19.4%). Slab-backed reservations took 98.89 ns (+1.7%), direct reservations 832.77 ns (-0.1%). On the new default, a 64-byte managed block took 189.17 ns versus 16.19 ns for a raw vector. Adding an operator cost 32.99 ns. A reused arena range took 6.92 ns, with no guarantee of clearing after reset.
- Managed growth formerly admitted and zeroed a complete second block before copying. Same-alignment `realloc` now admits only growth, clears the tail and accounts for shrinkage after success. The 64 KiB to 1 MiB sequence fell from 1088.33 to 40.60 µs on System and from 99.18 to 45.22 µs with the original heap. The new hybrid took 45.96 µs. Managed capacity excludes allocator slack and temporary residency inside a moving `realloc`. Explicit replacement still requires admission for both blocks at once.
- **Remote-free regression.** System changed from 1.90 to 2.60 µs (+37.0%). In a separate 20-pair alternating check of the same System binaries it rose from 1.648 µs (IQR 0.143) to 2.532 µs (IQR 0.587). During investigation, the intermediate revision `55d56b07` took 2.578 µs against 1.688 µs in another 20 pairs. Skipping a redundant manager upgrade for a nonmatching slab did not resolve the regression. Producer and consumer share a bounded channel, allocator and tree counters. The test includes scheduling and queue backpressure. Attribution to a particular instruction remains open.
- For the new runtime, the original and ported heaps took 103.22 and 103.35 µs for large allocations, 1.35 and 1.33 µs for remote frees. Differences on this host include code generation and run variance. The port uses libc bindings, applies kernel page granularity on Linux AArch64 and omits the CLI exit hook. Both use the same 256 KiB mapping cutoff, alignment cutoff of 4 KiB, 256 MiB and 256-range cache bounds and power-of-two bins for 1,025 through 131,072 bytes. No AArch64 runs were available.

### Historical method

- Previous PR head `59172c09aa1ed4f81e9c6629fff611a4d0ab9307` and candidate code `e14b8d4536bb08185e98433ee44c5281077eb557`, both based on `bc22368b`. The merge base lacks these APIs. Earlier results at `0020be0d` are historical and excluded. Cargo release defaults with rustc 1.98.1, Ubuntu 24.04.4, glibc 2.39, Linux 6.8.0-147-generic, KVM x86-64 Xeon Platinum 8168, CPUs 10 and 11. Runtime defaults include 4 GiB Engine and 512 MiB query caps, a 512 KiB slab and 75/85/92% thresholds. The candidate passes `usize::MAX` as available bytes to retain the same ceiling.
- `system` uses the Linux Rust default. `mi` calls aligned mimalloc 2.3.2 APIs through libmimalloc-sys 0.1.49 with v2 and no_thp. `je` preloads Ubuntu jemalloc 5.3.0 process-wide into the System binary, affecting native libraries too. `original` compiles the unmodified `63db6a1a` CLI heap without calling its separate exit hook. `hybrid` copies the actual standalone server module and installs it as the experiment's global allocator. The harness is outside the workspace. The driver does not run a database server.
- Eight sequential rounds rotate policy order. Each sample uses a fresh process with one warmup at one eighth count. All 352 previous and 440 final measurements completed. Tables give median wall time divided by operations, inclusive interquartile range, reciprocal median in millions of operations per second and median Linux `VmHWM` including startup and warmup. No tail latencies, long-term cache fragmentation, many-core scaling, SQL or querybrew workloads were measured. Hardware counters were unavailable (`perf stat -e cycles true`, exit 255, paranoid level 4).
- `raw`, `reserve`, `managed`, `operator` and `arena` each run 1,048,576 operations of 64 bytes. The first uses a zeroed Vec, the second acquires only credit, the next two use query and operator trackers. The last resets a 64 KiB block every 1,024 slices. `direct` reserves and releases 512 KiB and `transfer` moves a 64-byte block to a different query's operator and back, each for 1,048,576 iterations. `large` holds batches of 32 managed 1 MiB blocks at 4 KiB alignment for 1,024 operations. `grow` and `resize` time 512 entire doubling sequences using Vec and managed allocation respectively. `remote` sends 65,536 managed 16 KiB blocks from one producer to a dropping consumer. Payloads are touched at 4 KiB intervals.

### Candidate at 06fe960e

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

### Previous PR head at 59172c09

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

## Historical reproduction

Run the following Bash block as `target/final.sh` from the 06fe960e workspace root. The repository must contain the original `63db6a1a` object. Use the given Ubuntu package or an extracted copy with the listed checksum. Keep the same compiler, dependencies, kernel, CPU placement and data sizes. The run resolved libc 0.2.192, io-uring 0.7.17, bitflags 2.13.3, cfg-if 1.0.5, cc 1.10.0, find-msvc-tools 0.1.15 and shlex 2.0.1. The raw files are `target/querybrew/allocator-{before,final}/samples.csv` and `target/querybrew/paired2.csv`.

```bash
set -eu
unset LD_PRELOAD MALLOC_CONF MIMALLOC_PURGE_DELAY
base=63db6a1a4abbc82761c027b7b2a83cf74bb54aef
dir="$PWD/target/querybrew/allocator-final"
mkdir -p "$dir/src"
git show "$base:crates/brew-cli/src/heap.rs" >"$dir/src/original.rs"
git show 06fe960e:bins/brewdb/src/heap.rs >"$dir/src/heap.rs"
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

Build and inspect both historical server modes at `06fe960e`. On this machine only the default binary and the hybrid harness referenced `mi_malloc` and `mremap`.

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

## Follow-up on System cross-thread free at 06fe960e

**Keep the release and synchronization code unchanged.** The slowdown depends on placement and how fast the producer and consumer overtake each other. Neither isolated reservation traffic nor a single additional wake explains the earlier 37% result. Twelve new rotating rounds using the original System executables and shared 10–11 affinity yielded 1,705 ns (IQR 59) before and 1,701 ns (IQR 229) after. The corresponding hybrid pair took 1,344 and 1,315 ns. This does not invalidate the earlier paired slowdown. With producer on 10 and consumer on 12 the System gap reappeared, from 1,617 to 2,191 ns, alongside a rise from 273 to 7,186 producer minor faults per measured pass. Hybrid took 1,319 and 1,316 ns. With both threads on 10, System took 1,794 and 1,742 ns. These placement controls used four rounds and depth 256.

The table uses the same standalone server heap from `06fe960e` for both hybrid builds, CPUs 10 and 11 pinned separately, 8,192 warmups and 65,536 timed operations per process. Each cell gives median ns/op (inclusive IQR) over six rounds. `chan` moves only 48 bytes of inline data. `raw` uses a 16 KiB zeroed 16-byte aligned Box touched every 4 KiB. `token` only reserves and returns the same capacity. `both` ships the raw block and token together, dropping storage first. `managed` also updates allocation counters. All five payloads have equal size. Local loops omit the channel. Cross-thread timings include consumer completion and thread join. These overlapping costs cannot be subtracted as independent stages.

| Depth | Payload | System 59172c09 | System 06fe960e | Hybrid 59172c09 | Hybrid 06fe960e |
| --- | --- | ---: | ---: | ---: | ---: |
| local | chan | 2 (0) | 2 (0) | 2 (0) | 2 (1) |
| local | raw | 122 (3) | 121 (4) | 356 (17) | 352 (6) |
| local | token | 134 (53) | 113 (2) | 114 (1) | 124 (29) |
| local | both | 228 (3) | 224 (13) | 463 (5) | 467 (10) |
| local | managed | 305 (7) | 309 (5) | 552 (19) | 548 (28) |
| 1 | chan | 18,974 (546) | 18,725 (775) | 18,597 (656) | 18,739 (393) |
| 1 | raw | 18,651 (847) | 18,790 (379) | 18,713 (562) | 18,959 (223) |
| 1 | token | 18,559 (354) | 18,646 (736) | 18,125 (210) | 18,565 (229) |
| 1 | both | 18,704 (276) | 18,911 (267) | 18,483 (621) | 18,502 (415) |
| 1 | managed | 18,369 (532) | 18,559 (677) | 18,293 (591) | 18,365 (728) |
| 16 | chan | 1,098 (215) | 1,162 (81) | 1,049 (271) | 1,000 (217) |
| 16 | raw | 2,130 (230) | 2,097 (295) | 1,148 (21) | 1,121 (45) |
| 16 | token | 1,566 (50) | 1,490 (58) | 1,566 (61) | 1,468 (64) |
| 16 | both | 1,747 (59) | 1,634 (81) | 1,349 (110) | 1,287 (28) |
| 16 | managed | 1,812 (157) | 1,871 (114) | 1,469 (78) | 1,541 (68) |
| 256 | chan | 105 (78) | 55 (24) | 71 (9) | 96 (72) |
| 256 | raw | 2,041 (292) | 2,193 (293) | 1,151 (24) | 1,152 (69) |
| 256 | token | 1,525 (79) | 1,476 (46) | 1,530 (27) | 1,439 (55) |
| 256 | both | 1,697 (63) | 1,601 (110) | 1,202 (21) | 1,132 (36) |
| 256 | managed | 1,752 (59) | 1,821 (338) | 1,448 (38) | 1,398 (116) |

- At depth one the channel dominates. A separate depth-256 probe counts failed `try_send` and `try_recv` before blocking. On System at 06fe960e the token producer found a full queue 28.5% of the time, while the raw consumer found an empty queue 14.2% of the time. For managed blocks the corresponding values were 16.5% and below 0.1%. Probing changes timing and those runs are excluded from the table.
- On CPUs 14 and 15, `strace -f -e trace=futex` found exactly 73,728 broadcasts returning zero at a single address for each version in both token and managed runs. Two barrier wakes were separate. A scratch variant counted registered reclaim waiters under the existing mutex and skipped empty broadcasts. Over ten rotating rounds at depth 256 this reduced System token time from 1,516 to 453 ns, yet managed time rose from 1,708 to 1,824 ns and median consumer voluntary context switches rose from 318.5 to 6,021 per pass.
- A separate `#[repr(align(64))]` experiment on `AllocationCounters` reduced pinned System managed time to 1,650 ns and hybrid from 1,385 to 1,274 ns. In the original shared-affinity driver a fresh unmodified System rebuild took 1,659 ns, padding took 2,293 ns and suppressing wakes took 2,509 ns. Padding also changes object size and placement. No hardware counter evidence identifies false sharing.
- With `MALLOC_TRIM_THRESHOLD_=-1` only in diagnostic subprocesses on 14 and 15, System raw time at 06fe960e fell from 2,307 to 1,377 ns and median producer minor faults from 9,414 to four. Managed time fell from 1,708 to 1,627 ns, with faults falling from 1,245.5 to zero. This implicates heap page recycling and scheduling in the variability without isolating a single cause. These are virtual CPUs, and the 14–15 diagnostic runs overlapped some 10–11 samples. No allocator environment or cache-line overrides ship.

<details>
<summary>Reproduce the pinned decomposition</summary>

Use the previous two standalone drivers at their recorded revisions. Collect both output directories in the same `target/querybrew`, create `diagnose` beneath it, and run the following from that directory. The archives contain unmodified sources. Each CSV row records probe flag, consumer CPU, round, queue depth, payload, heap, revision, count, elapsed ns, full and empty observations, then CPU µs, voluntary and involuntary switches and minor faults for producer and consumer. `initial.csv`, `isolated.csv`, `trial.csv`, `replay.csv`, traces and hashes in `build.log` are local artifacts. For the placement controls use the same driver with CPUs 14 and 15, rotating variant order and reversing every other round. For shared affinity use the earlier `remote` command with `taskset -c 10,11`.

```bash
cat >main.rs <<'RS'
use brew_runtime::{Allocation,Allocator,MemoryManager};
use std::{alloc::Layout,hint::black_box,sync::{Barrier,mpsc::sync_channel},time::Instant};
#[cfg(feature="hybrid")] mod heap;
#[cfg(feature="hybrid")] #[global_allocator] static GLOBAL:heap::MiMalloc=heap::MiMalloc;
const N:usize=65536;
const SIZE:usize=16384;
fn touch(s:&mut [u8]) {for v in s.iter_mut().step_by(4096) {*v=42;} black_box(s);}
fn raw()->Box<[u128;1024]> {
    // SAFETY: all-zero u128 is valid, and the unique slice has SIZE bytes.
    let mut b=unsafe {Box::<[u128;1024]>::new_zeroed().assume_init()};
    touch(unsafe{std::slice::from_raw_parts_mut(b.as_mut_ptr().cast(),SIZE)});
    b
}
fn pin(cpu:usize) {
    // SAFETY: initialized CPU set and valid Linux thread ID (self).
    unsafe {
        let mut set:libc::cpu_set_t=std::mem::zeroed();
        libc::CPU_SET(cpu,&mut set);
        assert_eq!(libc::sched_setaffinity(0,size_of_val(&set),&set),0);
        assert_eq!(libc::sched_getcpu(),cpu as i32);
    }
}
fn usage()->[i64;4] {
    // SAFETY: getrusage writes the supplied record before any fields are read.
    unsafe {
        let mut r:libc::rusage=std::mem::zeroed();
        assert_eq!(libc::getrusage(libc::RUSAGE_THREAD,&mut r),0);
        let us=|t:libc::timeval|t.tv_sec*1_000_000+t.tv_usec;
        [us(r.ru_utime)+us(r.ru_stime),r.ru_nvcsw,r.ru_nivcsw,r.ru_minflt]
    }
}
fn delta(from:[i64;4])->[i64;4] {let end=usage();std::array::from_fn(|i|end[i]-from[i])}
fn bench<T:Send>(depth:usize,consumer:usize,make:impl Fn()->T) {
    assert_eq!(size_of::<T>(),size_of::<Allocation>());
    for n in [N/8,N] {
        let mut full=0usize;
        let mut empty=0usize;
        let mut cons=[0;4];
        let probe=std::env::var_os("PROBE").is_some();
        let mut elapsed=0;
        let mut prod=[0;4];
        if depth==0 {
            let start=Instant::now();
            let p=usage();
            for _ in 0..n { drop(black_box(make())); }
            prod=delta(p);
            elapsed=start.elapsed().as_nanos();
        } else {
            let barrier=Barrier::new(2);
            let (tx,rx)=sync_channel::<T>(depth);
            std::thread::scope(|s| {
                let barrier_ref=&barrier; let e=&mut empty; let consumer=s.spawn(move || {
                    pin(consumer);
                    let c=usage();
                    barrier_ref.wait();
                    for _ in 0..n {
                        let item=if probe {rx.try_recv().unwrap_or_else(|_|{*e+=1;rx.recv().unwrap()})}
                            else {rx.recv().unwrap()};
                        drop(black_box(item));
                    }
                    delta(c)
                });
                let p=usage();
                barrier.wait();
                let start=Instant::now();
                for _ in 0..n {
                    let item=make();
                    if probe {
                        if let Err(std::sync::mpsc::TrySendError::Full(x))=tx.try_send(item){
                            full+=1;
                            tx.send(x).unwrap();
                        }
                    }else{tx.send(item).unwrap();}
                }
                prod=delta(p);
                cons=consumer.join().unwrap();
                elapsed=start.elapsed().as_nanos();
            });
        }
        if n==N {
            print!("{n},{elapsed},{full},{empty}");
            for v in prod.into_iter().chain(cons){print!(",{v}");}
            println!();
        }
    }
}
fn main() {
    let args:Vec<_>=std::env::args().collect();
    let d=args[2].parse().unwrap();
    let c=args[4].parse().unwrap();
    pin(args[3].parse().unwrap());
    let mm=MemoryManager::new(Default::default(),usize::MAX).unwrap();
    let q=mm.create_query_tracker(brew_common::QueryId::new_v7(),None).unwrap();
    let a=Allocator::new(q.clone());
    match args[1].as_str() {
        "chan"=>bench(d,c,||black_box([0usize;6])),
        "raw"=>bench(d,c,||(raw(),[0usize;5])),
        "token"=>bench(d,c,||(q.reserve(SIZE).unwrap(),[0usize;3])),
        "both"=>bench(d,c,||{
            let r=q.reserve(SIZE).unwrap();
            (raw(),r,[0usize;2])
        }),
        "managed"=>bench(d,c,||{
            let mut b=a.allocate(Layout::from_size_align(SIZE,16).unwrap()).unwrap();
            touch(b.as_mut_slice());
            b
        }),
        _=>panic!()
    }
    brew_runtime::flush_current_thread_slab();
    assert_eq!(mm.root_tracker().reserved_bytes(),0);
    assert_eq!(mm.root_tracker().allocation_stats().live_bytes,0);
}
RS
set -eu
for sha in 59172c09 06fe960e; do
 mkdir -p "$sha/harness/src"
 git -C ../../.. archive "$sha" | tar -x -C "$sha"
 sed -e 's@../../../crates@../crates@g' ../allocator-final/Cargo.toml >"$sha/harness/Cargo.toml"
 cp ../allocator-final/Cargo.lock "$sha/harness"
 git show 06fe960e:bins/brewdb/src/heap.rs >"$sha/harness/src/heap.rs"
 cp main.rs "$sha/harness/src/main.rs"
 if test "$sha" = 59172c09; then
  python3 - "$sha/harness/src/main.rs" <<'PYOLD'
import sys
from pathlib import Path
p=Path(sys.argv[1])
s=p.read_text()
old=Path('../allocator-before/src/main.rs').read_text().splitlines()
for word in ['let mm','let q','flush_current_thread_slab','reserved_bytes','allocation_stats']:
 line=next(l for l in s.splitlines() if word in l)
 old_word='used_bytes' if word=='reserved_bytes' else word
 original=next(l for l in old if old_word in l)
 s=s.replace(line,original.replace(' = ','='))
p.write_text(s)
PYOLD
 fi
 (cd "$sha/harness"
 for mode in '' hybrid; do
  cargo build --release --offline --locked --features "$mode"
  cp target/release/allocbench "../../$sha-${mode:-system}"
 done)
done
sha256sum *-system *-hybrid main.rs
python3 - <<'PYRUN'
import csv,os,sys,subprocess
for k in ['MALLOC_CONF','LD_PRELOAD','MALLOC_ARENA_MAX','MIMALLOC_PURGE_DELAY','PROBE']:
 os.environ.pop(k,None)
name,old,new='initial','59172c09','06fe960e'
rows=0
with open(name+'.csv','w') as f:
 for probe,cpu,depths,cases,n in [
  (0,11,[0,256,16,1],['chan','token','raw','both','managed'],6),
  (1,11,[256],['chan','token','raw','both','managed'],6),
  (0,10,[256],['token','managed'],4),
  (0,12,[256],['token','managed'],4)]:
  for r in range(n):
   for depth in depths:
    for case in cases:
     for heap in ['system','hybrid'][::(-1)**r]:
      for rev in [old,new][::(-1)**r]:
       cmd=['./'+rev+'-'+heap,case,str(depth),'10',str(cpu)]
       env=os.environ.copy()
       if probe:env['PROBE']='1'
       result=subprocess.check_output(cmd,text=True,env=env).strip()
       print(probe,cpu,r,depth,case,heap,rev,result,sep=',',file=f,flush=True)
       rows+=1
   print(probe,cpu,r,rows,flush=True)
PYRUN
```

</details>
