# 4. Process logging and CurrentThread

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
