# 5. Inlining WorkerLease release

Adding `#[inline(always)]` to [WorkerLease::release](../../crates/brew-runtime/src/worker_pool.rs) reduced the median shortest silent slice from **112.86 to 108.25 ns** (−4.08%). A separate alternating run measured 112.77 to 108.84 ns (−3.48%). The optimization preserves [CurrentThread](../en/design/current-thread.md) binding, unwind handling, slot return and foreground and background counters. Its benefit applies to the scheduler in general. The cost of reading and restoring identity remains.

## Controlled comparison

On 2026-12-30, use the [report 4 driver and workload definitions](4-logging.md#reproduction) unchanged with five clean release builds, default features and locked dependencies. The host was a 40-vCPU Xeon Platinum 8168 KVM guest running Linux 6.8.0-147-generic x86-64, Rust 1.98.1 and LLVM 22.1.8. The processes shared CPUs 8 and 9. Run each build sequentially in the following order, then reverse and forward. Discard the first of ten batches per process. The table gives median ns per operation with inclusive Q1–Q3 over 27 retained batches.

| Revision | 500,000 local continuations | 5M disabled DEBUG | DEBUG minus paired loop | 4,000 enabled INFO |
| --- | ---: | ---: | ---: | ---: |
| Original base `1e6d746f` | 106.37 (105.89–107.61) | n/a | n/a | n/a |
| Merge base `931db0ba` | 108.37 (107.03–110.50) | n/a | n/a | n/a |
| Callback `362f6249` | 107.70 (106.96–108.26) | 5.27 (5.21–6.07) | 5.00 (4.94–5.74) | 1,046 (974–1,124) |
| CurrentThread `5822a064` | 112.86 (112.52–114.03) | 5.23 (5.21–5.26) | 4.96 (4.94–4.99) | 1,110 (1,030–1,151) |
| Inlined `1cace328` | 108.25 (107.71–110.34) | 4.12 (4.11–4.14) | 3.85 (3.83–3.87) | 1,164 (1,040–1,184) |

The three silent process medians changed from 112.70, 112.50 and 113.56 ns to 108.28, 107.88 and 108.79 ns. The candidate is 0.51% above the unmodified callback and 0.11% below the merge base. Both differences are small relative to host variation. The two bases produced identical binaries. Each process verified five million completions and zero task panics. Retained batches included two or three process allocations across all builds.

## Why release matters

Separate user-mode measurements used perf 6.8.12 and four alternating runs on the same CPU set with the event loops compiled out. These are medians of full process counts divided by five million slices, including startup, teardown and warmup. All events ran 100% of the measurement interval. The benchmark ran as the invoking user, with elevated privileges only for perf. The system counter policy remained unchanged.

| Revision | Cycles | Instructions | Branches | Branch misses |
| --- | ---: | ---: | ---: | ---: |
| Callback | 394.63 | 394.45 | 80.66 | 0.073 |
| CurrentThread | 406.29 | 422.45 | 81.66 | 0.075 |
| Inlined | 395.99 | 402.45 | 76.66 | 0.133 |

The separate release symbol accounted for 12.35% of user cycle samples before inlining. It disappeared from the linked silent executable. The worker loop then contained the release code. Callgrind 3.22 counted 8,854,049 and 8,449,530 instruction references for 20,000 slices before and after. The approximate saving of 20 instructions per slice agrees with perf. There were also five fewer branches per slice, though branch misses rose. GNU size reported a 492-byte increase in text for this executable. The trade-off depends on compiler and target.

## Event costs and limitations

The unchanged logger used INFO, JSON, a 4,096-record queue and `other=trace,io::quiet=off`. Disabled calls allocated zero times. The paired empty loop cost 0.274 ns in both CurrentThread builds. Enabled batches allocated twice per event after warmup. All 40,000 events per logging process reached the sink without drops or errors and depth returned to zero.

**Enabled INFO slowed in the two-CPU measurements.** The initial median rose 4.83%. Six further before/after pairs alternating order on CPUs 8–9 gave 1,029 (910–1,125) and 1,107 (987–1,186) ns, up 7.54%. The quartiles overlap. With both threads restricted to CPU 8 the medians were 1,533 and 1,549 ns. A third test paused the writer at a barrier on a marker before each 4,000-record batch and released it after timing. Over six pairs on CPUs 8–9 this yielded 789 (775–793) and 794 (686–799) ns, up 0.75%. The marker occupied the writer outside the queue. Each process drained 40,010 records including markers.

The producer loop finishes timing before lease release. Its disassembly was identical after normalizing addresses and PC-relative operands, although code addresses changed. The disabled change also recurred. Code placement, scheduling and queue contention may contribute. The experiments do not establish a cause for the event timing shifts. Retain the INFO regression as a limitation. No SQL, device latency or multi-worker throughput was measured.

## Reproduction

Use a fresh `target/logging/inline-final/` and save the Rust block from report 4 as `bench.rs` there. The local directory holds the Bash driver, PID, exit status, raw outputs, binary hashes, `perf stat` CSV, cycle samples, symbol lists, Callgrind profiles and recheck logs. The supplemental runs alternate the two CurrentThread binaries for six pairs, first on CPUs 8–9 and then on CPU 8 alone.

| Build | Full driver SHA-256 | Silent driver SHA-256 |
| --- | --- | --- |
| base | `ba3ac52dff73b6b7d0f7cf4deaa919051958b5668c815f95efaf50c05d494e4e` | `ba3ac52dff73b6b7d0f7cf4deaa919051958b5668c815f95efaf50c05d494e4e` |
| merge | `ba3ac52dff73b6b7d0f7cf4deaa919051958b5668c815f95efaf50c05d494e4e` | `ba3ac52dff73b6b7d0f7cf4deaa919051958b5668c815f95efaf50c05d494e4e` |
| previous | `9e7b47d27ced2377444018a1cf1e28f99e681df8b28ee41856cc7d782f6d9f04` | `5f8ee39c4dccd1d369eacd8491d271ec94d62c323dae430d9a84ed4fb6a21c09` |
| before | `10edd516d91f499a3e954ec7b0407e48f408bcd566ba2f1a7b407a929f8e983a` | `03cb753b0511e9d89435c294d41c1e7adcf0707a4711fa884b3379b2ae4fd50c` |
| candidate | `20a931311ec63f507d329ba806ef07bed90ff6ff70518730e68f6ff7bbe619f0` | `d1a90131759c2c9a1f88fd9465d2a27121769c98a834b532945471285ce2d35e` |

```bash
set -eu
d=target/logging/inline-final
echo $$ > "$d/pid"
trap 'echo $? > "$d/status"' EXIT
sed -e 's/500000/20000/g' -e 's/0\.\.10/0..1/g' "$d/bench.rs" > "$d/profile.rs"
for label in base merge previous before candidate
do
  case "$label" in
    base) rev=1e6d746f; flags="" ;;
    merge) rev=931db0ba; flags="" ;;
    previous) rev=362f6249; flags=--cfg=candidate ;;
    before) rev=5822a064; flags=--cfg=candidate ;;
    candidate) rev=1cace328; flags=--cfg=candidate ;;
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
  rustc --edition 2024 -O "$d/bench.rs" "${libs[@]}" -o "$d/$label-silent"
  sha256sum "$d/$label-silent"
  rustc --edition 2024 -O "$d/profile.rs" "${libs[@]}" -o "$d/$label-profile"
  valgrind --tool=callgrind --callgrind-out-file="$d/$label.cg" "$d/$label-profile"
  callgrind_annotate --auto=no "$d/$label.cg" > "$d/$label-profile.txt"
done
for label in candidate before previous merge base base merge previous before candidate
do
  k=2
  if [ -e "$d/$label-2.txt" ]; then k=3; fi
  taskset -c 8,9 "$d/$label-bench" > "$d/$label-$k.txt"
done

for round in 1 2 3 4; do
  if (( round % 2 )); then order="previous before candidate"; else order="candidate before previous"; fi
  for x in $order; do
    sudo -n perf stat -x, -e cycles:u,instructions:u,branches:u,branch-misses:u -- /usr/bin/setpriv --reuid="$(id -u)" --regid="$(id -g)" --clear-groups /usr/bin/taskset -c 8,9 "$d/$x-silent" >"$d/$x-$round.pmu" 2>"$d/$x-$round.stat"
  done
done
for x in before candidate; do
  sudo -n perf record -o - -e cycles:u -c 150007 -- /usr/bin/setpriv --reuid="$(id -u)" --regid="$(id -g)" --clear-groups /bin/sh -c 'exec /usr/bin/taskset -c 8,9 "$1" >/dev/null' perf "$d/$x-silent" >"$d/$x.data" 2>"$d/$x-record.log"
  perf report -i "$d/$x.data" --stdio --no-children --percent-limit 1 > "$d/$x-report.txt"
  nm -C "$d/$x-silent" > "$d/$x.nm"
done
```
