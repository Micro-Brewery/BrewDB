# 4. Process logging and task attribution

Reading IDs only for enabled events reduced the median cost of a self-rescheduling slice from 124.78 to 108.82 ns (−12.8%). The result was 2.44 ns (+2.3%) above the merge base. A disabled DEBUG call took 4.68 ns with zero observed allocations. Enabled producers took 18.5% longer in this comparison.

## Method and results

Run release builds with default features on a 40-vCPU Xeon Platinum 8168 KVM guest, x86-64 Linux, Rust 1.98.1. All processes share CPUs 8–9 without individual thread pinning. Build from separate clean archives and run sequentially in the order base, previous, candidate. Repeat in reverse order, then in the original order. Each process runs ten batches per workload. Discard the first warmup per workload per process and pool the remaining 27 batch means. Entries show median ns/call and inclusive quartiles. The counting system allocator below is identical across versions.

| Workload | Calls per batch | Base `1e6d746f` | Previous PR `04ba1153` | Candidate `b3dd7fe3` |
| --- | ---: | ---: | ---: | ---: |
| One worker, local continuation | 500,000 | 106.38 (105.55–107.65) | 124.78 (119.84–126.31) | 108.82 (107.99–110.57) |
| DEBUG disabled by module rule | 5,000,000 | unavailable | 7.72 (7.70–7.80) | 4.68 (4.66–4.75) |
| INFO with two fields and JSON to `io::sink()` | 4,000 | unavailable | 909.30 (762.21–942.37) | 1,077.36 (817.13–1,115.13) |

The first workload runs before logger startup. A task submits itself locally and the last slice signals the driver. Previously the worker fetched identity and installed a copy even for silent tasks. Now the worker owns the current task and both callbacks borrow it. Only an enabled event copies the IDs through a function pointer installed once per worker. [Runtime tests](../../crates/brew-runtime/tests/logging.rs) count four identity reads for four enabled events over two executions, including a worker change. Neither submission nor disabled calls add a read.

A separate Callgrind 3.22 pass runs one chain of 20,000 slices without the message workloads. Instruction references were 7,889,237 on the base, 9,531,202 previously and 8,285,497 in the candidate. The previous identity accessor and restoration alone accounted for 100,000 and 200,000 references. The candidate worker loop still handles task ownership and destructor panic isolation. The VM denied hardware counters (`perf stat` exited 255 with `perf_event_paranoid=4`).

Both message workloads run inside a worker task with a real query ID. A 50 ms pause separates startup allocations from the measured loops. The process allocator observed zero allocations across all disabled batches. Before inlining the module filter, an exploratory comparison at `903c0064` measured 6.96 ns for disabled calls against 5.93 ns for a separate build of the previous PR. The final driver uses the first matching rule of two preordered rules. Binary layout and scheduling vary between builds, so these results cover only this target and host.

The enabled path now performs identity lookup and panic isolation for each event. Its timing also includes field capture, message formatting, admission and contention with the writer. The quartiles overlap and the earlier exploratory comparison measured 1,000.74 ns against 1,017.23 ns. The final regression warrants caution for verbose workloads. This test cannot isolate the lookup cost or predict disk latency. The 4096-slot queue admitted all 40,000 records per process including warmup with zero drops, write errors and residual depth. The [blocked writer test](../../crates/brew-common/tests/logging.rs) separately held one record in flight, admitted two of 4,000 arrivals and counted 3,998 drops. Capacity bounds record count. Payload sizes vary. SQL and the querybrew runner are unavailable at this milestone.

## Reproduction

From the checkout root, save the Rust block below as `target/logging/attribution/bench.rs` in a fresh directory and run the Bash block. Raw timings, logs and profiles are under that directory. The exploratory run used `target/logging/revision/`. The three driver SHA-256 values were as follows.

| Revision | SHA-256 |
| --- | --- |
| Base | `5fcc945ab5a2b21c48f55d2bfc20907e01fc5f8a6f0b7a85b8ed8b61faf51d90` |
| Previous | `6da23cd70aed5043eaebe79f5c8f3cc0c18fe1c6ca73d73053b27db7709deb67` |
| Candidate | `fa46ef77cf220853f22df666f94ce7685ff2ba5f84075452987ee725cb17f415` |

```bash
set -eu
d=target/logging/attribution
echo $$ > "$d/pid"
trap 'echo $? > "$d/status"' EXIT
sed -e 's/500000/20000/g' -e 's/0\.\.10/0..1/g' "$d/bench.rs" > "$d/profile.rs"
for label in base previous candidate
do
  case "$label" in
    base) rev=1e6d746f; flags="" ;;
    previous) rev=04ba1153; flags=--cfg=candidate ;;
    candidate) rev=b3dd7fe3; flags=--cfg=candidate ;;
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
for label in candidate previous base base previous candidate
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
    let pool = WorkerPool::new(WorkerPoolConfig {
        threads: 1,
        ..Default::default()
    })
    .unwrap();
    pool.submit_fn(QueryId::new_v7(), TaskPriority::Analytical, |_| {
        std::thread::sleep(std::time::Duration::from_millis(50));
        for _ in 0..10 {
            let before = ALLOCS.load(Relaxed);
            let t = Instant::now();
            for n in 0..5000000 {
                debug!(target:"io::quiet::read", { n:n }, "value {n}");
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
                info!(event_code:"READ", { n:n, cached:true }, "value {n}");
            }
            let sent = t.elapsed();
            std::thread::sleep(std::time::Duration::from_millis(25));
            println!("enabled {}", sent.as_nanos() as f64 / 4000.);
        }
    })
    .unwrap();
    pool.shutdown_graceful();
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
