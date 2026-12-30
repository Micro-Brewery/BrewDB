# 4. Process logging and CurrentThread

## Runtime backend and common macros

The comparison for [PR #12](https://github.com/Micro-Brewery/BrewDB/pull/12) uses the prior inlined head `11b0d1d3` and the Runtime backend at `c64ece62`. Later changes cover tests and documentation. **Repeated module rejection fell from 5.27 to 0.55 ns.** A fieldless literal INFO now allocates zero times. The shortest silent slice stayed within run-to-run variation. **Paced p99 rose 5.48%** despite zero drops. The historical 4.18% increase below predates the [lease optimization](5-worker-lease-inlining.md).

### Main comparison

On 2026-12-30 the guest had 40 vCPUs, Xeon Platinum 8168 under KVM, Linux 6.8.0-147-generic x86-64, Rust 1.98.1 and LLVM 22.1.8. All revisions used clean archives, locked dependencies, default release features and the same optimized driver. The order was base, old, clean, cold, then reverse, repeated twice in total. Each process ran ten batches per workload. We discarded the first and report median (inclusive Q1–Q3) over 36 batches. Each percentage compares medians before rounding. The allocation probe counts System calls across the process and perturbs contention. Timed processes ran sequentially on CPUs 8–9 or 8–12 for concurrent producers. Threads shared each mask.

The following times are ns per operation. Before installation a single worker requeues a minimal task 500,000 times per batch. All processes completed five million slices without panic. The merge base without logging took 106.67 (105.86–108.06) ns, so the new build still costs 2.01% more than the base. All three saw 2–3 allocation calls per batch including the harness. The base has no event API.

| Work | Prior PR | Runtime backend | Median change |
| --- | ---: | ---: | ---: |
| Silent slice | 109.09 (108.42–109.93) | 108.81 (108.51–110.22) | -0.25% |
| Global empty | 0.274 (0.273–0.276) | 0.275 (0.274–0.295) | +0.44% |
| Global rejection | 1.643 (1.641–1.661) | 0.550 (0.547–0.568) | -66.51% |
| Global paired difference | 1.368 (1.366–1.382) | 0.274 (0.271–0.278) | -80.00% |
| Module empty | 0.273 (0.273–0.275) | 0.277 (0.274–0.297) | +1.21% |
| Module rejection | 5.274 (5.240–5.311) | 0.554 (0.547–0.583) | -89.49% |
| Module paired difference | 4.990 (4.967–5.028) | 0.274 (0.272–0.300) | -94.50% |
| Formatted INFO | 1159.898 (1066.495–1167.392) | 993.050 (897.883–1024.623) | -14.38% |
| Literal INFO | 525.156 (522.601–559.360) | 379.745 (370.441–387.521) | -27.69% |

- One worker runs five million DEBUG calls inside one slice after startup. The global case uses INFO without overrides. The module case sets `other=trace,io::quiet=off` to force `io::quiet::read` past the global ceiling. Each batch first times an empty loop with the same black box. Subtraction gives a paired estimate. Sub-nanosecond numbers describe a hot repeated branch, excluding initial lookup and cold caches. Every disabled batch measured zero allocations. Separate tests verify no argument evaluation or status reads at both initial and cached rejections.
- The same worker sends 4,000 INFO events per batch with a formatted integer, a boolean, a numeric field and event code, then separately a fieldless literal. The timer stops after submission. A 25 ms pause precedes the counter check. Both versions use JSON, `io::sink()`, a dedicated writer, 4,096 queue slots and the module filter. Each process wrote all 80,000 events with no drops or errors and zero final depth. Formatted batches still allocated 8,000 times, for the message and fields. Literal batches fell from 4,000 to zero by borrowing static messages. Formatted medians varied across the four processes from 1,155 to 1,193 ns before and 948 to 1,129 ns after.

### Contention and overload

Four OS threads without a task each send 10,000 formatted INFO events to one writer with default INFO and empty overrides. All other output settings match the single worker. The burst runs unrestricted. The paced case spins to a 10 µs schedule per producer and can catch up after delays. Latencies include dropped calls and use nearest ranks across 40,000 calls per batch. Attempt rate uses barrier wall time. The write rate includes receiving timing vectors and checking final counters every 100 µs before sorting. Each batch reconciled writes plus drops with attempts and drained to zero without write errors. Process allocation counts include synchronization. Saturated producers still pay construction costs on a drop.

| Work | Prior PR | Runtime backend | Median change |
| --- | ---: | ---: | ---: |
| Burst attempts/s, millions | 3.0160 (2.6319–3.2300) | 3.1450 (2.8819–3.2652) | +4.28% |
| Burst writes/s including drain, millions | 1.4700 (1.2902–1.5460) | 1.6071 (1.5132–1.6620) | +9.33% |
| Burst p50, µs | 1.141 (1.054–1.292) | 1.136 (1.085–1.230) | -0.44% |
| Burst p99, µs | 2.934 (2.708–3.296) | 2.747 (2.611–2.991) | -6.37% |
| Burst drops, % | 44.75 (43.61–46.47) | 41.58 (39.61–43.25) | -7.08% |
| Burst allocations per batch | 80001.0 (80001.0–80001.0) | 80001.0 (80001.0–80001.0) | +0.00% |
| Paced attempts/s, millions | 0.3998 (0.3998–0.3999) | 0.3998 (0.3997–0.3998) | -0.01% |
| Paced writes/s including drain, millions | 0.3996 (0.3996–0.3997) | 0.3996 (0.3995–0.3996) | -0.01% |
| Paced p50, µs | 0.704 (0.674–0.722) | 0.673 (0.652–0.706) | -4.34% |
| Paced p99, µs | 46.645 (45.976–47.380) | 49.200 (48.447–51.197) | +5.48% |
| Paced drops, % | 0 | 0 | unchanged |
| Paced allocations per batch | 80001.0 (80001.0–80001.0) | 80001.0 (80000.8–80001.0) | +0.00% |

The saturated drop rate fell 3.17 percentage points. Burst p99 ranges overlap. At 400,000 offered events/s, all four process medians for paced p99 worsened. The change appears with the string optimizations in the intermediate sweep, before outlining panic handling. A four-round follow-up sampled scheduling with `perf stat`. At the original rate, median context switches per process went from 47,421 to 48,937 and kernel cycles from 898M to 930M. Batch p99 changed from 55.64 (37.23–59.78) to 56.64 (41.00–60.73) µs. At 800,000/s it went from 55.12 (48.57–57.23) to 55.79 (54.65–57.82) µs with 24,263 versus 25,436 switches. Both runs had zero retained drops. More wakeups would be consistent with a faster writer emptying the queue, but process-wide counters cannot prove the cause. The paced tail remains a limitation. These runs do not measure disk or terminal latency, SQL, ClickBench or TPC-H.

### Optimization decisions

An independent four-round sweep used the same driver in the order base, old, simple, cached, strings, final, plain and the reverse order alternately. The label `final` here identifies the **discarded** early queue check. The shipped code is `cold`.

| Label | Module rejection, ns | Formatted INFO, ns | Literal INFO, ns | Burst writes/s, M | Burst drops, % |
| --- | ---: | ---: | ---: | ---: | ---: |
| old | 5.26 (5.24–5.29) | 1129 (916–1193) | 537 (523–557) | 1.47 (1.30–1.55) | 44.8 (43.0–45.9) |
| simple | 7.46 (7.40–7.53) | 1177 (1004–1242) | 596 (543–602) | 1.44 (1.33–1.54) | 45.9 (45.0–46.9) |
| cached | 0.82 (0.82–0.85) | 1252 (1217–1272) | 596 (588–609) | 1.54 (1.39–1.58) | 45.9 (45.1–46.8) |
| strings | 0.84 (0.82–0.88) | 919 (826–965) | 618 (538–627) | 1.61 (1.45–1.70) | 43.9 (43.2–45.3) |
| final | 0.55 (0.55–0.60) | 959 (871–1007) | 384 (379–389) | 1.31 (1.19–1.60) | 57.1 (52.9–66.2) |
| plain | 0.55 (0.55–0.57) | 1024 (933–1062) | 381 (378–384) | 1.52 (1.38–1.66) | 43.5 (42.6–44.6) |

1. The initial split (`simple`) regressed module rejection. The common macro now caches only immutable negative decisions at each static site (`cached`). An accepted event borrows the selected logger for one enabled check and one log call without a second global lookup, filter or Arc clone. A rejected warm site checks a relaxed bit. WARN and ERROR remain eligible for emergency output.
2. A burst sampled every 70,009 user cycles attributed 8.62% to sensitive-key scans and 4.31% to quoting in `cached`. Matching by the initial byte at each offset and copying printable safe ASCII directly (`strings`) preserved escaping and redaction. In `cold` the samples were 1.31% and 2.94%, while RuntimeLogger log accounted for 30.17% including inlined work. Sampling percentages are approximate. Both profiles reported zero lost samples.
3. Borrowing literal messages removed an allocation. Checking for saturation before construction also cut median burst allocations to 52,103 per batch, but reduced completed throughput and increased drops. We removed that check (`plain`) and isolated the macro static from caller expressions (`clean`).
4. After the split, even a silent slice was sensitive to panic code layout. Moving panic logging to a cold helper reduced the worker loop symbol from 6,251 to 5,482 bytes. In the main comparison the median fell from 110.30 (109.08–111.27) ns for `clean` to 108.81 ns for `cold`. The scope still covers caught task and continuation failures and ends before final drop.

An independent six-round sweep alternated old, clean, cold and reverse under user-mode counters. Median ns over 54 retained batches were 109.64 (108.96–110.28), 111.08 (110.06–112.63) and 109.93 (109.23–110.78). Whole-process median cycles per slice were 394.65, 398.89 and 394.97, instructions 402.45, 398.45 and 398.45, branches 76.66 for all three, and misses 0.125, 0.154 and 0.155. Counts include startup and shutdown divided by five million. A separate three-run merge-base control measured 371.45 instructions per slice. The gain from outlining reproduced without an instruction count change. The exact microarchitectural cause remains uncertain.

### Reproducing the Runtime comparison

| Label | Revision | Driver SHA-256 |
| --- | --- | --- |
| base | `931db0bacbd7955ad43649b845b8c9bba170ca76` | `4b1a01ae3310576b2ec12b3a8d090c90295c99e0efc7e8fd8d5b88d7b55d3d6f` |
| old | `11b0d1d3cae72436f536bc192c8a01925f346b5e` | `0e7d9dc1f7a01a22e4b8957039e34f1dd83eba6b11c4624880ac5604078cb480` |
| simple | `9ca11ec1b2d95dca4169f954b3c44ef6507deb47` | `54c1a811d389f0ac202320aa39ed547c396e5ee76da06b49f65d19cce6ac675f` |
| cached | `d8529fae2db46ecbc92549794c4656d839231c43` | `63d91b55faf97ae9bb5a769e8616daa68a413c66aab19a416317705c4a55c640` |
| strings | `819f0cee68cce4c7ced8aa153a81db17fff83089` | `6b5b3ccb5a8b5d677225fb19dc36e9293ac6698db32cd1f06889f4b922956236` |
| final | `285a34b3a67dd600115bf5e744777ef6947813e7` | `43f5a992e44c3f7ef00ac1130268a1205d56d9363534b1ee814b6b962f5c6596` |
| plain | `ac4c06fe2fceba030995eeed05f092872f381a98` | `d8ab4af3ab84f71a49518cbc6f2713a9fd87502f644f66f27420dc4c336e2729` |
| clean | `093caa0b042795ecb957bd51763c3524181039b1` | `d762fae422625ea99ed9bb199233ee32e2318f27894a8890acfba4c2e173e7cc` |
| cold | `c64ece62f36d567dd4c8295b4ae355ae08148ebb` | `440cbbe9828d34ea4f5db650afac345ecdec4ce121cd7177a3cf1cec76941792` |

The doubled-rate drivers had SHA-256 `85abad50e809863cd74aa52cc9389b0fe7134e2e1dd29fc1b1961d8e802066bb` (old) and `56d18c115df318614d1f8ca08de56257a6c7f16a05193bf1c6d8d0b0eb11ee30` (cold). The following Bash commands extract the embedded files into a fresh ignored directory from the repository root. Keep raw timings, summaries, counters and profiles under `target/logging/split-final/`. The historical driver follows this section. Use a clean output directory for new builds. The runner reuses existing binaries by label. The optional perf commands require permission for hardware counters and run the driver as the invoking user.

```bash
set -eu
d=target/logging/split-final
mkdir -p "$d"/{control,pmu}
for f in bench.rs run.sh stats.py profile.sh pace.sh; do
  awk -v name="$f" '$0=="#### " name {getline; writing=1; next} writing && /^\x60\x60\x60/ {exit} writing' docs/perf/4-logging.md >"$d/$f"
done
bash "$d/run.sh" 4 base old simple cached strings final plain >"$d/control/recheck.log" 2>&1
python3 "$d/stats.py" 4 base old simple cached strings final plain >"$d/control/all-results"
cp "$d"/*.txt "$d/control/"
bash "$d/run.sh" 0 clean cold
bash "$d/run.sh" 4 base old clean cold >"$d/main.log" 2>&1
python3 "$d/stats.py" 4 base old clean cold >"$d/main-results"
bash "$d/profile.sh" old cached cold
bash "$d/pace.sh"
for i in {1..6}; do
  order="old clean cold"
  if ((i%2==0));then order="cold clean old";fi
  if ((i<=3));then order="base $order";fi
  for x in $order; do
    sudo -n perf stat -x, -e cycles:u,instructions:u,branches:u,branch-misses:u -- \
      /usr/bin/setpriv --reuid="$(id -u)" --regid="$(id -g)" --clear-groups \
      /usr/bin/taskset -c 8,9 "$d/$x-bin" >"$d/pmu/$x-$i-slice.txt" 2>"$d/pmu/$x-$i.stat"
  done
done
nm -CS "$d/clean-bin" "$d/cold-bin" | grep '::worker_loop$'
```

#### bench.rs
```rust
use brew_common::QueryId;
#[cfg(candidate)]
use brew_common::{debug, info};
use brew_runtime::{RunnableTask, TaskPriority, WorkerLease, WorkerPool, WorkerPoolConfig};
use std::sync::{
    Arc, Weak,
    atomic::{AtomicUsize, Ordering::Relaxed},
    mpsc,
};
use std::time::Instant;

struct Chain {
    this: Weak<Self>,
    id: QueryId,
    left: AtomicUsize,
    done: mpsc::Sender<()>,
}
impl RunnableTask for Chain {
    fn priority(&self) -> TaskPriority {
        TaskPriority::Analytical
    }
    fn query_id(&self) -> QueryId {
        self.id
    }
    fn run_slice(&self, lease: &WorkerLease) {
        if self.left.fetch_sub(1, Relaxed) > 1 {
            lease.spawn_local(self.this.upgrade().unwrap()).unwrap();
        } else {
            self.done.send(()).unwrap();
        }
    }
}
fn main() {
    #[cfg(candidate)]
    if let Some(mode) = std::env::args().nth(1) {
        match mode.as_str() {
            "global" => logs(false),
            "module" => logs(true),
            "burst" => burst(false),
            "paced" => burst(true),
            _ => panic!(),
        }
        return;
    }
    let pool = WorkerPool::new(WorkerPoolConfig {
        threads: 1,
        ..Default::default()
    })
    .unwrap();
    let mut expected = 0;
    for _ in 0..10 {
        let (done, rx) = mpsc::channel();
        let task = Arc::new_cyclic(|this| Chain {
            this: this.clone(),
            id: QueryId::new_v7(),
            left: AtomicUsize::new(500000),
            done,
        });
        let before = ALLOCS.load(Relaxed);
        let t = Instant::now();
        pool.submit(task).unwrap();
        rx.recv().unwrap();
        let elapsed = t.elapsed();
        expected += 500000;
        println!(
            "slice {} allocs {}",
            elapsed.as_nanos() as f64 / 500000.,
            ALLOCS.load(Relaxed) - before
        );
    }
    pool.shutdown_graceful();
    assert_eq!(pool.metrics_snapshot().completed_total, expected);
    assert_eq!(pool.metrics_snapshot().panics_total, 0);
    println!("completed {expected}");
}

#[cfg(all(candidate, not(split)))]
use brew_common::logging::{LogConfig, Logger};
#[cfg(candidate)]
use brew_common::{
    ConfigOptions,
    MetricValue::{Counter, Gauge},
    MetricsRegistry,
};
#[cfg(split)]
use brew_runtime::logging::{LogConfig, RuntimeLogger as Logger};
#[cfg(candidate)]
fn logs(modules: bool) {
    let mut opts = ConfigOptions::new();
    LogConfig::register(&mut opts).unwrap();
    if modules {
        opts.set("log.filter", "other=trace,io::quiet=off").unwrap();
    }
    let mut reg = MetricsRegistry::new();
    let logger = Logger::start(&opts, &mut reg, std::io::sink()).unwrap();
    let pool = WorkerPool::new(WorkerPoolConfig {
        threads: 1,
        ..Default::default()
    })
    .unwrap();
    let reg = Arc::new(reg);
    let check = reg.clone();
    pool.submit_fn(QueryId::new_v7(), TaskPriority::Analytical, move |_| {
        std::thread::sleep(std::time::Duration::from_millis(50));
        for _ in 0..10 {
            let t = Instant::now();
            for n in 0..5000000 {
                std::hint::black_box(n);
            }
            let empty = t.elapsed().as_nanos();
            let before = ALLOCS.load(Relaxed);
            let t = Instant::now();
            for n in 0..5000000 {
                std::hint::black_box(n);
                debug!(target:"io::quiet::read", { n:n }, "value {n}");
            }
            let ns = t.elapsed().as_nanos();
            let allocations = ALLOCS.load(Relaxed) - before;
            assert_eq!(allocations, 0);
            println!("empty {}", empty as f64 / 5000000.);
            println!("disabled {} allocs {}", ns as f64 / 5000000., allocations);
            println!("net {}", (ns as f64 - empty as f64) / 5000000.);
        }
        if !modules {
            return;
        }
        for batch in 1..=20 {
            let before = ALLOCS.load(Relaxed);
            let t = Instant::now();
            for n in 0..4000 {
                if batch <= 10 {
                    info!(event_code:"READ", { n:n, cached:true }, "value {n}");
                } else {
                    info!("ready");
                }
            }
            let sent = t.elapsed();
            std::thread::sleep(std::time::Duration::from_millis(25));
            let allocs = ALLOCS.load(Relaxed) - before;
            let written = check.collect().unwrap().samples[0].value.clone();
            assert_eq!(written, brew_common::MetricValue::Counter(batch * 4000));
            println!(
                "{} {} allocs {} written {:?}",
                if batch <= 10 { "enabled" } else { "literal" },
                sent.as_nanos() as f64 / 4000.,
                allocs,
                written
            );
        }
    })
    .unwrap();
    pool.shutdown_graceful();
    assert_eq!(pool.metrics_snapshot().panics_total, 0);
    logger.shutdown().unwrap();

    assert_eq!(
        reg.collect()
            .unwrap()
            .samples
            .into_iter()
            .map(|s| s.value)
            .collect::<Vec<_>>(),
        [
            Counter(if modules { 80000 } else { 0 }),
            Counter(0),
            Counter(0),
            Gauge(0),
            Gauge(4096)
        ]
    );
    for s in reg.collect().unwrap().samples {
        println!("{} {:?}", s.descriptor.name, s.value);
    }
}

use std::alloc::{GlobalAlloc, Layout, System};
static ALLOCS: AtomicUsize = AtomicUsize::new(0);
struct Count;
#[global_allocator]
static ALLOCATOR: Count = Count;
unsafe impl GlobalAlloc for Count {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        ALLOCS.fetch_add(1, Relaxed);
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
}

#[cfg(candidate)]
fn burst(paced: bool) {
    use std::{sync::Barrier, thread, time::Duration};
    const N: usize = 10_000;
    const P: usize = 4;
    let mut opts = ConfigOptions::new();
    LogConfig::register(&mut opts).unwrap();
    let mut reg = MetricsRegistry::new();
    let logger = Logger::start(&opts, &mut reg, std::io::sink()).unwrap();
    let barrier = Barrier::new(P + 1);
    let (tx, rx) = mpsc::channel();
    thread::scope(|scope| {
        for _ in 0..P {
            let (gate, tx) = (&barrier, tx.clone());
            scope.spawn(move || {
                for _ in 0..10 {
                    let mut latencies = Vec::with_capacity(N);
                    gate.wait();
                    gate.wait();
                    let start = Instant::now();
                    for n in 0..N {
                        if paced {
                            let due = Duration::from_micros(n as u64 * 10);
                            while start.elapsed() < due {
                                std::hint::spin_loop();
                            }
                        }
                        let t = Instant::now();
                        info!(event_code:"READ",{n:n,cached:true},"value {n}");
                        latencies.push(t.elapsed().as_nanos() as u64);
                    }
                    gate.wait();
                    tx.send(latencies).unwrap();
                }
            });
        }
        let (mut w, mut d) = (0, 0);
        for _ in 0..10 {
            let mut all = Vec::with_capacity(N * P);
            barrier.wait();
            let a = ALLOCS.load(Relaxed);
            let t = Instant::now();
            barrier.wait();
            barrier.wait();
            let elapsed = t.elapsed().as_secs_f64();
            let allocs = ALLOCS.load(Relaxed) - a;
            for _ in 0..P {
                all.extend(rx.recv().unwrap());
            }

            let until = Instant::now() + Duration::from_secs(5);
            loop {
                let v = reg
                    .collect()
                    .unwrap()
                    .samples
                    .into_iter()
                    .map(|s| s.value)
                    .collect::<Vec<_>>();
                let [
                    Counter(ww),
                    Counter(dd),
                    Counter(0),
                    Gauge(depth),
                    Gauge(4096),
                ] = v[..]
                else {
                    panic!("{v:?}")
                };
                if ww + dd == w + d + (N * P) as u64 && depth == 0 {
                    let drained = t.elapsed().as_secs_f64();
                    all.sort_unstable();
                    println!(
                        "burst {} p99 {} written {} dropped {} allocs {} drained {} p50 {}",
                        (N * P) as f64 / elapsed,
                        all[N * P * 99 / 100 - 1],
                        ww - w,
                        dd - d,
                        allocs,
                        (ww - w) as f64 / drained,
                        all[N * P / 2 - 1]
                    );
                    (w, d) = (ww, dd);
                    break;
                }
                assert!(Instant::now() < until);
                thread::sleep(Duration::from_micros(100));
            }
        }
    });
    logger.shutdown().unwrap();
}
```

#### run.sh
```bash
set -eu
d=target/logging/split-final
echo $$ > "$d/$1.pid"
trap 'echo $? > "$d/$1.status"' EXIT
for x in "${@:2}";do
 flags="--cfg candidate --cfg split"
 case $x in
  base) rev=931db0ba;flags="";;
  old) rev=11b0d1d3;flags="--cfg candidate";;
  simple) rev=9ca11ec1;;
  cached) rev=d8529fae;;
  strings) rev=819f0cee;;
  final) rev=285a34b3;;
  plain) rev=ac4c06fe;;
  clean) rev=093caa0b;;
  cold) rev=c64ece62;;
  *) exit 2;;
 esac
 if ! test -e "$d/$x-bin"; then
   git rev-parse "$rev"
   mkdir -p "$d/$x"
   git archive "$rev" |tar -xf - -C "$d/$x"
   (cd "$d/$x" && cargo build --locked --release -p brew-runtime)
   out="$d/$x/target/release"
   rustc -O --edition 2024 $flags "$d/bench.rs" -L "dependency=$out/deps" --extern "brew_common=$(find "$out/deps" -name 'libbrew_common-*.rlib'|head -1)" --extern "brew_runtime=$out/libbrew_runtime.rlib" -o "$d/$x-bin"
 fi
 sha256sum "$d/$x-bin"
done
for i in $(seq 1 "$1");do
 order="${*:2}"
 if (( i%2==0 ));then order=$(printf '%s\n' "${@:2}"|tac);fi
 for x in $order;do
   echo "$i $x"
   taskset -c 8,9 "$d/$x-bin" > "$d/$x-$i-slice.txt"
   if [[ $x != base ]];then
     for mode in global module burst paced;do
       cpus=8,9
       if [[ $mode == burst || $mode == paced ]];then cpus=8-12;fi
       taskset -c "$cpus" "$d/$x-bin" "$mode" > "$d/$x-$i-$mode.txt"
     done
   fi
 done
done
```

#### stats.py
```python
from statistics import median,quantiles
from pathlib import Path
import sys
d=Path('target/logging/split-final')
for label in sys.argv[2:]:
 for mode in ['slice','global','module','burst','paced']:
  if mode!='slice' and label=='base':continue
  files=[(d/f"{label}-{i}-{mode}.txt").read_text().splitlines() for i in range(1,int(sys.argv[1])+1)]
  for f in files:
   if mode=='slice':assert f[-1]=='completed 5000000'
   if mode in ['global','module']:assert f[-5:]==[f"log.written_total Counter({80000 if mode=='module' else 0})",'log.dropped_total Counter(0)','log.write_errors_total Counter(0)','log.queue.depth Gauge(0)','log.queue.capacity Gauge(4096)']
   if mode in ['burst','paced']: assert all(int(l.split()[5])+int(l.split()[7])==40000 for l in f)
  for k in ['slice','empty','disabled','net','enabled','literal','burst']:
   batches=[[l.split() for l in f if l.startswith(k+' ')][1:] for f in files]
   if not batches[0]: continue
   for idx in ([1,3,5,7,9,11,13] if k=='burst' else [1]):
    data=[[float(l[idx]) for l in v] for v in batches]
    assert all(len(v)==9 for v in data)
    print(label,mode,batches[0][0][idx-1],*[round(v,4) for v in quantiles(sum(data,[]),method='inclusive')], 'medians',*[round(median(a),3) for a in data], 'allocs',sorted({l[3] for batch in batches for l in batch if len(l)>=4 and l[2]=='allocs'}))
```

#### profile.sh
```bash
set -eu
d=target/logging/split-final
for x in "$@"; do
 sudo -n perf record -o - -e cycles:u -c 70009 -- /usr/bin/setpriv --reuid="$(id -u)" --regid="$(id -g)" --clear-groups /bin/sh -c 'exec /usr/bin/taskset -c 8-12 "$1" burst >/dev/null' perf "$d/$x-bin" > "$d/$x.data" 2>"$d/$x-record.log"
 perf report -i "$d/$x.data" --stdio --no-children --percent-limit 0.5 >"$d/$x-report.txt" 2>&1
done
```

#### pace.sh
```bash
set -eu
d=target/logging/split-final
echo $$ >"$d/pace.pid"
trap 'echo $? > "$d/pace.status"' EXIT
sed 's/n as u64 \* 10/n as u64 * 5/' "$d/bench.rs" > "$d/rate.rs"
for x in old cold;do
  flags="--cfg candidate"
  if [[ $x = cold ]];then flags="$flags --cfg split";fi
  out="$d/$x/target/release"
  rustc -O --edition 2024 $flags "$d/rate.rs" -L "dependency=$out/deps" --extern "brew_common=$(find "$out/deps" -name 'libbrew_common-*.rlib'|head -1)" --extern "brew_runtime=$out/libbrew_runtime.rlib" -o "$d/$x-rate"
  sha256sum "$d/$x-rate"
done
for i in 1 2 3 4;do
 order="old cold"
 if ((i%2==0));then order="cold old";fi
 for x in $order;do
  for t in bin rate;do
   sudo -n perf stat -x, -e context-switches,cpu-migrations,cycles:u,cycles:k -- /usr/bin/setpriv --reuid="$(id -u)" --regid="$(id -g)" --clear-groups /usr/bin/taskset -c 8-12 "$d/$x-$t" paced >"$d/$x-$t-$i.pace" 2>"$d/$x-$t-$i.sched"
  done
 done
done
```

## Historical CurrentThread comparison

Binding [CurrentThread](../en/design/current-thread.md) once per dispatch adds **4.53 ns (+4.18%)** to the median shortest slice compared with the task reader at `362f6249`. The increase recurs in all three process orders, even before Logger startup. A disabled DEBUG costs 4.97 ns after subtracting a paired empty loop, with zero event allocations. The enabled INFO timings overlap substantially. They give no reliable evidence of a speedup.

[Report 5](5-worker-lease-inlining.md) measures the subsequent lease release optimization and includes hardware counters. The measurements below describe the original CurrentThread implementation.

## Controls

The [earlier investigation](https://github.com/Micro-Brewery/BrewDB/blob/362f624972cb24fab87ee71a5c2a3e013a538c1e/docs/perf/4-logging.md) used an earlier callback build and did not subtract loop cost. These are fresh measurements on 2026-12-30. Each build used a separate clean Git archive, release defaults, locked dependencies, Rust 1.98.1 (LLVM 22.1.8) and Linux 6.8.0-147-generic x86-64 on a 40-vCPU Xeon Platinum 8168 KVM guest. All timed processes shared CPUs 8 and 9 without individual thread pinning. One worker used the default pool settings except for the thread count. A counting System allocator was present only in the driver.

| Build | Commit | Timed executable SHA-256 |
| --- | --- | --- |
| Original base | `1e6d746fc7cd3d3404f8d7f2f333c17013d0b117` | `31838c9793fc4c59b38eb4e8188f788015894040f3f9a1ad44000ce180ea05a5` |
| Merge base | `931db0bacbd7955ad43649b845b8c9bba170ca76` | `31838c9793fc4c59b38eb4e8188f788015894040f3f9a1ad44000ce180ea05a5` |
| Callback | `362f624972cb24fab87ee71a5c2a3e013a538c1e` | `8d028492afcfe731551f8f6c97d8e9ff310b535131b84db1123907726ecc9e3d` |
| CurrentThread | `94abeeb180cd00882fafa78dee0c13e9a576e291` | `60f419c196c837bc8608c9b8f0271cf8f0e75a6d2f0a847454ee3a32ee6e3573` |

Run in table order, reverse order and table order again, one process at a time. Discard the first of ten batches per workload per process. Each cell reports median ns per operation with inclusive Q1–Q3 over 27 retained batches. The last column compares the two logging builds. Both bases lack logging.

| Work per batch | Original base | Merge base | Callback | CurrentThread | Change |
| --- | ---: | ---: | ---: | ---: | ---: |
| 500,000 local slices | 106.35 (105.33–107.91) | 107.93 (106.23–111.18) | 108.26 (107.23–109.67) | 112.78 (112.42–113.46) | +4.18% |
| 5,000,000 empty iterations | n/a | n/a | 0.274 (0.273–0.277) | 0.274 (0.274–0.275) | +0.07% |
| 5,000,000 disabled DEBUG | n/a | n/a | 5.218 (5.202–5.284) | 5.255 (5.218–5.320) | +0.70% |
| DEBUG minus paired empty loop | n/a | n/a | 4.945 (4.928–5.005) | 4.970 (4.941–5.039) | +0.51% |
| 4,000 enabled INFO | n/a | n/a | 1,108.25 (1,008.53–1,162.25) | 1,098.88 (1,036.27–1,173.93) | −0.85% |

### Silent dispatch regression

A local analytical continuation upgrades a weak reference, enqueues itself on the worker and signals completion on the last iteration. Timing includes the initial submit and final notification. Each process checked 5,000,000 completions and zero task panics. The allocator observed two or three allocations per retained batch across all versions, including communication with the driver. The three callback medians were 108.46, 109.09 and 107.22 ns. The scoped medians were 112.48, 113.45 and 113.02 ns. The pooled difference is +4.49% against the merge base and +6.05% against the original base. The identical base binaries illustrate host variability.

Separate Callgrind 3.22 runs used 20,000 slices and no logging workloads. Counts include process startup and shutdown. Hardware counters were unavailable. `perf stat -e cycles,instructions true` exited 255 with `perf_event_paranoid=4`.

| Instruction references | Original base | Merge base | Callback | CurrentThread |
| --- | ---: | ---: | ---: | ---: |
| Process | 7,833,040 | 7,832,987 | 8,287,161 | 8,854,029 |
| Worker loop, exclusive | 1,973,614 | 1,973,614 | 2,473,629 | 2,933,622 |
| Query and task accessors | 0 | 0 | 0 | 100,000 |

The scoped build executes 6.84% more instructions than the callback build. About 23 additional instructions per slice are in the dispatch loop and five in the two dynamic accessors. Disassembly shows the accessor calls, nil check, TLS save, installation and restoration around borrowed callbacks. The loop also isolates final drop after restoration. The comparison includes all those changes. The controlled silent workload rules out event formatting and writer contention.

An exploratory run with `LocalKey::replace` at `c0d1ef0b` used 9,014,001 instructions, including 3,093,622 in the loop. Wrapping the whole callback in `LocalKey::with` increased the total to 9,733,998. Reading and then setting the cell before calling user code saved about eight instructions per dispatch relative to `replace` in this build. It preserves nested restoration and avoids a task reference in TLS. The residual cost buys a general execution identity for every slice. Its effect on actual query throughput remains unmeasured.

### Event costs

The logger uses the default INFO threshold, JSON, 4,096 records and `other=trace,io::quiet=off`. Both loops run inside one worker slice with a valid query and no task number, after a 50 ms startup pause. DEBUG targets `io::quiet::read`. Its paired control runs the same `black_box` loop. Raw and paired interquartile ranges overlap across builds and the direction varies by process. Disabled batches allocated zero times including warmups. Separate unit probes count zero status reads for disabled calls and silent scopes and one per enabled INFO. Runtime probes verify argument suppression and at most one lookup of each task ID per dispatch.

INFO measures producer time through admission of a formatted message, integer and boolean field. The writer emits JSON to `io::sink()`. Every retained batch made 8,000 process allocations, including the writer during a 25 ms post-batch drain window outside producer timing. Each process verified every cumulative write count, 40,000 successful writes, zero drops, zero output errors and final depth zero. The scoped producer avoids per-event task calls, checks the writer thread ID and captures an extra worker number. Callback medians ranged from 1,052 to 1,180 ns and scoped medians from 1,055 to 1,209 ns. Scheduling and queue contention limit interpretation. The sink omits device latency. Fault and saturation tests are separate. No SQL, ClickBench or TPC-H workload is available at this milestone.

## Reproduction

From the checkout root, save the Rust block as `target/logging/status/bench.rs` in a fresh directory and run the Bash block. Keep stdout and stderr in `run.log`. The local run also retained `host.log`, `results`, raw batch files, binaries, `*.cg`, annotated profiles, PID and exit status in that directory. Exploratory traces are under `target/logging/pilot-status/`. All four builds and twelve timed processes completed successfully. Only the hardware counter probe failed.

```bash
set -eu
d=target/logging/status
echo $$ > "$d/pid"
trap 'echo $? > "$d/status"' EXIT
sed -e 's/500000/20000/g' -e 's/0\.\.10/0..1/g' "$d/bench.rs" > "$d/profile.rs"
for label in base merge previous candidate
do
  case "$label" in
    base) rev=1e6d746f; flags="" ;;
    merge) rev=931db0ba; flags="" ;;
    previous) rev=362f6249; flags=--cfg=candidate ;;
    candidate) rev=94abeeb1; flags=--cfg=candidate ;;
  esac
  git rev-parse "$rev"
  mkdir -p "$d/$label"
  git archive "$rev" | tar -xf - -C "$d/$label"
  (cd "$d/$label" && cargo build --release -p brew-runtime --locked)
  out="$d/$label/target/release"
  libs=(-L "dependency=$out/deps" --extern "brew_common=$(find "$out/deps" -name 'libbrew_common-*.rlib' | head -1)" --extern "brew_runtime=$out/libbrew_runtime.rlib")
  rustc --edition 2024 -O $flags "$d/bench.rs" "${libs[@]}" -o "$d/$label-bench"
  sha256sum "$d/$label-bench"
  taskset -c 8,9 "$d/$label-bench" > "$d/$label.txt"
  rustc --edition 2024 -O "$d/profile.rs" "${libs[@]}" -o "$d/$label-profile"
  valgrind --tool=callgrind --callgrind-out-file="$d/$label.cg" "$d/$label-profile"
  callgrind_annotate --auto=no "$d/$label.cg" > "$d/$label-profile.txt"
done
for label in candidate previous merge base base merge previous candidate
do
  k=2
  if [ -e "$d/$label-2.txt" ]; then k=3; fi
  taskset -c 8,9 "$d/$label-bench" > "$d/$label-$k.txt"
done
```

```rust
use brew_common::QueryId;
#[cfg(candidate)]
use brew_common::{debug, info};
use brew_runtime::{RunnableTask, TaskPriority, WorkerLease, WorkerPool, WorkerPoolConfig};
use std::sync::{
    Arc, Weak,
    atomic::{AtomicUsize, Ordering::Relaxed},
    mpsc,
};
use std::time::Instant;

struct Chain {
    this: Weak<Self>,
    id: QueryId,
    left: AtomicUsize,
    done: mpsc::Sender<()>,
}
impl RunnableTask for Chain {
    fn priority(&self) -> TaskPriority {
        TaskPriority::Analytical
    }
    fn query_id(&self) -> QueryId {
        self.id
    }
    fn run_slice(&self, lease: &WorkerLease) {
        if self.left.fetch_sub(1, Relaxed) > 1 {
            lease.spawn_local(self.this.upgrade().unwrap()).unwrap();
        } else {
            self.done.send(()).unwrap();
        }
    }
}
fn main() {
    let pool = WorkerPool::new(WorkerPoolConfig {
        threads: 1,
        ..Default::default()
    })
    .unwrap();
    let mut expected = 0;
    for _ in 0..10 {
        let (done, rx) = mpsc::channel();
        let task = Arc::new_cyclic(|this| Chain {
            this: this.clone(),
            id: QueryId::new_v7(),
            left: AtomicUsize::new(500000),
            done,
        });
        let before = ALLOCS.load(Relaxed);
        let t = Instant::now();
        pool.submit(task).unwrap();
        rx.recv().unwrap();
        let elapsed = t.elapsed();
        expected += 500000;
        println!(
            "slice {} allocs {}",
            elapsed.as_nanos() as f64 / 500000.,
            ALLOCS.load(Relaxed) - before
        );
    }
    pool.shutdown_graceful();
    assert_eq!(pool.metrics_snapshot().completed_total, expected);
    assert_eq!(pool.metrics_snapshot().panics_total, 0);
    println!("completed {expected}");
    #[cfg(candidate)]
    logs();
}

#[cfg(candidate)]
fn logs() {
    use brew_common::{
        ConfigOptions, MetricsRegistry,
        logging::{LogConfig, Logger},
    };
    let mut opts = ConfigOptions::new();
    LogConfig::register(&mut opts).unwrap();
    opts.set("log.filter", "other=trace,io::quiet=off").unwrap();
    let mut reg = MetricsRegistry::new();
    let logger = Logger::start(&opts, &mut reg, std::io::sink()).unwrap();
    let pool = WorkerPool::new(WorkerPoolConfig {
        threads: 1,
        ..Default::default()
    })
    .unwrap();
    let reg = Arc::new(reg);
    let check = reg.clone();
    pool.submit_fn(QueryId::new_v7(), TaskPriority::Analytical, move |_| {
        std::thread::sleep(std::time::Duration::from_millis(50));
        for _ in 0..10 {
            let t = Instant::now();
            for n in 0..5000000 {
                std::hint::black_box(n);
            }
            let empty = t.elapsed().as_nanos();
            let before = ALLOCS.load(Relaxed);
            let t = Instant::now();
            for n in 0..5000000 {
                std::hint::black_box(n);
                debug!(target:"io::quiet::read", { n:n }, "value {n}");
            }
            let ns = t.elapsed().as_nanos();
            let allocations = ALLOCS.load(Relaxed) - before;
            assert_eq!(allocations, 0);
            println!("empty {}", empty as f64 / 5000000.);
            println!("disabled {} allocs {}", ns as f64 / 5000000., allocations);
            println!("net {}", (ns as f64 - empty as f64) / 5000000.);
        }
        for batch in 1..=10 {
            let before = ALLOCS.load(Relaxed);
            let t = Instant::now();
            for n in 0..4000 {
                info!(event_code:"READ", { n:n, cached:true }, "value {n}");
            }
            let sent = t.elapsed();
            std::thread::sleep(std::time::Duration::from_millis(25));
            let allocs = ALLOCS.load(Relaxed) - before;
            let written = check.collect().unwrap().samples[0].value.clone();
            assert_eq!(written, brew_common::MetricValue::Counter(batch * 4000));
            println!(
                "enabled {} allocs {} written {:?}",
                sent.as_nanos() as f64 / 4000.,
                allocs,
                written
            );
        }
    })
    .unwrap();
    pool.shutdown_graceful();
    assert_eq!(pool.metrics_snapshot().panics_total, 0);
    logger.shutdown().unwrap();
    use brew_common::MetricValue::{Counter, Gauge};
    assert_eq!(
        reg.collect()
            .unwrap()
            .samples
            .into_iter()
            .map(|s| s.value)
            .collect::<Vec<_>>(),
        [
            Counter(40000),
            Counter(0),
            Counter(0),
            Gauge(0),
            Gauge(4096)
        ]
    );
    for s in reg.collect().unwrap().samples {
        println!("{} {:?}", s.descriptor.name, s.value);
    }
}

use std::alloc::{GlobalAlloc, Layout, System};
static ALLOCS: AtomicUsize = AtomicUsize::new(0);
struct Count;
#[global_allocator]
static ALLOCATOR: Count = Count;
unsafe impl GlobalAlloc for Count {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        ALLOCS.fetch_add(1, Relaxed);
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
}
```
