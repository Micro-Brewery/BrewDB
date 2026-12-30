# 4. Process logging and task attribution

Binding context raised the median cost of a minimal self-rescheduling slice by 13.87 ns (13.0%). Filtering a disabled call took 7.22 ns and made zero measured allocations. Avoid logging on successful task, allocation and I/O hot paths.

## Measurements

On a 40-vCPU Xeon Platinum 8168 KVM guest, Rust 1.98.1 x86-64 Linux, release builds with default features, run base `1e6d746f` then candidate `b99b13df` on CPUs 8–9 without individual thread pinning. Each row discards one warmup and reports the median and inclusive quartiles of nine batch means. Both builds used the counting system allocator below. Candidate-only paths have no equivalent on the base.

| Workload | Calls per batch | Median ns/call | Q1–Q3 ns/call |
| --- | ---: | ---: | ---: |
| Base, one worker, local continuation | 500,000 | 106.84 | 105.14–106.95 |
| Candidate, same worker workload | 500,000 | 120.71 | 120.59–121.10 |
| Candidate, DEBUG disabled by module rule | 5,000,000 | 7.22 | 7.17–7.27 |
| Candidate, INFO message with two fields, JSON writer to `io::sink()` | 4,000 | 1,287.56 | 1,179.37–1,290.41 |

The chain runs before logger startup. Each task submits itself locally and the last signals the driver. This stresses context binding even with no messages. In an independent 20,000-slice Callgrind 3.22 pass, instruction references increased from 7,889,219 to 9,531,318. Context retrieval accounted for 100,000 and restoration for 200,000. The scope function includes work in its closure, so its 1,300,000 references cannot all be attributed to TLS. Adding `#[inline]` to scope and guard drop reduced total references to 9,352,357 but yielded 120.99 ns per slice against a fresh 106.03 ns base. We omitted the hints. Hardware counters were unavailable (`perf stat` exited 255 with `perf_event_paranoid=4`).

In an earlier pilot the process allocator observed three allocations during the first disabled batch as the writer started. With 50 ms for startup it observed zero in all ten batches. The filter matches the first of two preordered rules. This measures one prefix distribution. The integration test independently detects argument evaluation. Enabled time includes field capture, message formatting, admission and contention with the writer. It excludes sleep, final drain and physical file latency. The 4096-slot queue admitted all 40,000 records including warmup, with zero drops, write errors and residual depth. Separately, [the blocked writer test](../../crates/brew-common/tests/logging.rs) held one record in flight, admitted two of 4,000 arrivals and counted exactly 3,998 drops. Capacity bounds record count, not payload bytes. No SQL engine or querybrew corpus is available at this milestone.

## Reproduction

Run from the candidate checkout with fresh release directories. Save the Rust block below as `target/logging/bench.rs`. Raw timings and profiles were kept under `target/logging/`, with the inlining trial in `inline/`. Driver SHA-256 values were `aa2792e6dfc85aa846de96812f29a85a353427b2ac470933a27915004359e210` (base) and `45f4d44c5fa4c0309ee24c68fe7aa7230948747604b82a94ec9c4bc410d07352` (candidate).

```bash
set -eu
d=target/logging
mkdir -p "$d/base"
git archive 1e6d746f | tar -xf - -C "$d/base"
(cd "$d/base" && cargo build --release -p brew-runtime --locked)
sed -e 's/500000/20000/g' -e 's/0\.\.10/0..1/g' "$d/bench.rs" > "$d/profile.rs"
for label in base candidate
do
  flags=""
  out="$d/base/target/release"
  if [ "$label" = candidate ]; then
    cargo build --release -p brew-runtime --locked
    flags=--cfg=candidate
    out=target/release
  fi
  libs=(-L "dependency=$out/deps" --extern "brew_common=$(find "$out/deps" -name 'libbrew_common-*.rlib' | head -1)" --extern "brew_runtime=$out/libbrew_runtime.rlib")
  rustc --edition 2024 -O $flags "$d/bench.rs" "${libs[@]}" -o "$d/$label-bench"
  taskset -c 8,9 "$d/$label-bench" > "$d/$label.txt"
  rustc --edition 2024 -O "$d/profile.rs" "${libs[@]}" -o "$d/$label-profile"
  valgrind --tool=callgrind --callgrind-out-file="$d/$label.cg" "$d/$label-profile"
  callgrind_annotate --auto=no "$d/$label.cg" > "$d/$label-profile.txt"
done
```

```rust
use brew_common::QueryId;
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
    for _ in 0..10 {
        let (done, rx) = mpsc::channel();
        let task = Arc::new_cyclic(|this| Chain {
            this: this.clone(),
            id: QueryId::new_v7(),
            left: AtomicUsize::new(500000),
            done,
        });
        let t = Instant::now();
        pool.submit(task).unwrap();
        rx.recv().unwrap();
        println!("slice {}", t.elapsed().as_nanos() as f64 / 500000.);
    }
    pool.shutdown_graceful();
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
    std::thread::sleep(std::time::Duration::from_millis(50));
    for _ in 0..10 {
        let before = ALLOCS.load(Relaxed);
        let t = Instant::now();
        for n in 0..5000000 {
            brew_common::debug!(target:"io::quiet::read", { n:n }, "value {n}");
        }
        let ns = t.elapsed().as_nanos();
        println!(
            "disabled {} allocs {}",
            ns as f64 / 5000000.,
            ALLOCS.load(Relaxed) - before
        );
    }
    for _ in 0..10 {
        let t = Instant::now();
        for n in 0..4000 {
            brew_common::info!(event_code:"READ", { n:n, cached:true }, "value {n}");
        }
        let sent = t.elapsed();
        std::thread::sleep(std::time::Duration::from_millis(25));
        println!("enabled {}", sent.as_nanos() as f64 / 4000.);
    }
    logger.shutdown().unwrap();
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
