//! Contract and concurrency stress tests for `WorkerPool` (`docs/zh/design/runtime.md` §2 & §8 #8).

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use brew_common::{ErrorKind, QueryId, Ratio};
use brew_runtime::{RunnableTask, TaskPriority, WorkerLease, WorkerPool, WorkerPoolConfig};

fn update_max(target: &AtomicUsize, val: usize) {
    let mut prev = target.load(Ordering::Relaxed);
    while val > prev {
        match target.compare_exchange_weak(prev, val, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(observed) => prev = observed,
        }
    }
}

#[test]
fn thread_naming_panic_isolation_and_graceful_shutdown() {
    let pool = WorkerPool::with_thread_name_prefix(
        WorkerPoolConfig {
            threads: 4,
            ..WorkerPoolConfig::default()
        },
        "brew-test-worker",
    )
    .unwrap();
    assert_eq!(pool.worker_count(), 4);
    assert_eq!(pool.background_quota(), 1);

    let names = Arc::new(Mutex::new(Vec::new()));
    let barrier = Arc::new(Barrier::new(4));
    for _ in 0..4 {
        let names_ref = Arc::clone(&names);
        let b = Arc::clone(&barrier);
        pool.submit_fn(QueryId::new_v7(), TaskPriority::Interactive, move |_| {
            let name = thread::current().name().unwrap_or("").to_owned();
            names_ref.lock().unwrap().push(name);
            b.wait();
        })
        .unwrap();
    }

    // Also submit a panicking task to verify WorkerLease still drops and pool stays healthy.
    pool.submit_fn(QueryId::new_v7(), TaskPriority::Analytical, |_| {
        panic!("intentional task panic to verify lease cleanup");
    })
    .unwrap();

    let after_panic = Arc::new(AtomicBool::new(false));
    let after_panic_ref = Arc::clone(&after_panic);
    pool.submit_fn(QueryId::new_v7(), TaskPriority::Analytical, move |_| {
        after_panic_ref.store(true, Ordering::Release);
    })
    .unwrap();

    pool.shutdown();

    let mut seen_names = names.lock().unwrap().clone();
    seen_names.sort();
    assert_eq!(
        seen_names,
        vec![
            "brew-test-worker-0",
            "brew-test-worker-1",
            "brew-test-worker-2",
            "brew-test-worker-3",
        ]
    );
    assert!(after_panic.load(Ordering::Acquire));

    let snap = pool.metrics_snapshot();
    assert!(snap.is_shutdown);
    assert_eq!(snap.active_workers, 0);
    assert_eq!(snap.active_fg_workers, 0);
    assert_eq!(snap.active_bg_workers, 0);
    assert_eq!(snap.panics_total, 1);
    assert_eq!(snap.completed_total, 6);

    // Submissions after shutdown must be rejected deterministically.
    let err = pool
        .submit_fn(QueryId::new_v7(), TaskPriority::Interactive, |_| {})
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Cancelled);

    // Idempotent second shutdown returns immediately.
    pool.shutdown_graceful();
}

#[test]
fn three_level_priority_scheduling_order() {
    // Use a single worker thread so dequeue order is 100% deterministic once the gate opens.
    let pool = WorkerPool::new(WorkerPoolConfig {
        threads: 1,
        ..WorkerPoolConfig::default()
    })
    .unwrap();

    let started = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let s = Arc::clone(&started);
    let r = Arc::clone(&release);
    pool.submit_fn(QueryId::new_v7(), TaskPriority::Interactive, move |_| {
        s.wait();
        r.wait();
    })
    .unwrap();
    // Wait until the single worker is busy inside the blocker task.
    started.wait();

    let order = Arc::new(Mutex::new(Vec::new()));
    // Enqueue in REVERSE priority order: Background -> Analytical -> Interactive.
    for (priority, tag) in [
        (TaskPriority::Background, "bg-1"),
        (TaskPriority::Background, "bg-2"),
        (TaskPriority::Analytical, "an-1"),
        (TaskPriority::Analytical, "an-2"),
        (TaskPriority::Interactive, "int-1"),
        (TaskPriority::Interactive, "int-2"),
    ] {
        let log = Arc::clone(&order);
        pool.submit_fn(QueryId::new_v7(), priority, move |_| {
            log.lock().unwrap().push(tag);
        })
        .unwrap();
    }

    // Release the blocker and wait for all 6 tasks to drain via graceful shutdown.
    release.wait();
    pool.shutdown();

    let executed = order.lock().unwrap().clone();
    assert_eq!(executed.len(), 6);
    // All Interactive tasks must execute before Analytical, and Analytical before Background.
    assert!(executed[0].starts_with("int-"), "order={executed:?}");
    assert!(executed[1].starts_with("int-"), "order={executed:?}");
    assert!(executed[2].starts_with("an-"), "order={executed:?}");
    assert!(executed[3].starts_with("an-"), "order={executed:?}");
    assert!(executed[4].starts_with("bg-"), "order={executed:?}");
    assert!(executed[5].starts_with("bg-"), "order={executed:?}");
}

#[test]
fn chase_lev_local_spawn_and_work_stealing_across_workers() {
    let pool = WorkerPool::new(WorkerPoolConfig {
        threads: 4,
        ..WorkerPoolConfig::default()
    })
    .unwrap();

    let completed = Arc::new(AtomicUsize::new(0));
    let worker_hits: Arc<[AtomicUsize; 4]> = Arc::new(std::array::from_fn(|_| AtomicUsize::new(0)));

    struct ChildTask {
        query: QueryId,
        completed: Arc<AtomicUsize>,
        worker_hits: Arc<[AtomicUsize; 4]>,
    }

    impl RunnableTask for ChildTask {
        fn query_id(&self) -> QueryId {
            self.query
        }

        fn priority(&self) -> TaskPriority {
            TaskPriority::Analytical
        }

        fn run_slice(&self, lease: &WorkerLease) {
            self.worker_hits[lease.worker_id()].fetch_add(1, Ordering::Relaxed);
            // Small amount of work so peer workers have time to steal from our Chase-Lev deque.
            thread::sleep(Duration::from_micros(200));
            self.completed.fetch_add(1, Ordering::Release);
        }
    }

    let c = Arc::clone(&completed);
    let hits = Arc::clone(&worker_hits);
    let spawned = Arc::new(Barrier::new(2));
    let spawned_ref = Arc::clone(&spawned);
    pool.submit_fn(QueryId::new_v7(), TaskPriority::Analytical, move |lease| {
        for _ in 0..160 {
            lease
                .spawn_local(Arc::new(ChildTask {
                    query: QueryId::new_v7(),
                    completed: Arc::clone(&c),
                    worker_hits: Arc::clone(&hits),
                }))
                .expect("spawn_local before shutdown must succeed");
        }
        spawned_ref.wait();
    })
    .unwrap();

    // Wait until all 160 child tasks have been pushed onto the worker's local Chase-Lev deque,
    // then gracefully shut down to drain every accepted child task.
    spawned.wait();
    pool.shutdown();
    assert_eq!(completed.load(Ordering::Acquire), 160);

    let active_workers_used = worker_hits
        .iter()
        .filter(|h| h.load(Ordering::Relaxed) > 0)
        .count();
    assert!(
        active_workers_used >= 2,
        "Chase-Lev work-stealing should distribute local-spawned tasks across >= 2 workers"
    );
    assert!(
        pool.metrics_snapshot().steals_total > 0,
        "expected non-zero Chase-Lev steal count"
    );
}

#[test]
fn background_quota_hard_capped_at_25_percent_under_foreground_load() {
    // 8 workers => 25% background quota = 2 slots.
    let pool = WorkerPool::new(WorkerPoolConfig {
        threads: 8,
        background_max_workers_ratio: Ratio::new(0.25).unwrap(),
        allow_background_elastic_borrow: true,
        ..WorkerPoolConfig::default()
    })
    .unwrap();
    assert_eq!(pool.background_quota(), 2);

    // Hold foreground active using 4 long-lived Analytical tasks.
    let fg_started = Arc::new(Barrier::new(5));
    let stop_fg = Arc::new(AtomicBool::new(false));
    for _ in 0..4 {
        let b = Arc::clone(&fg_started);
        let stop = Arc::clone(&stop_fg);
        pool.submit_fn(QueryId::new_v7(), TaskPriority::Analytical, move |_| {
            b.wait();
            while !stop.load(Ordering::Acquire) {
                thread::sleep(Duration::from_millis(2));
            }
        })
        .unwrap();
    }
    fg_started.wait();

    // Flood 24 Background tasks while foreground is active and record peak concurrent BG workers.
    let active_bg = Arc::new(AtomicUsize::new(0));
    let max_bg = Arc::new(AtomicUsize::new(0));
    let done_bg = Arc::new(AtomicUsize::new(0));
    for _ in 0..24 {
        let cur = Arc::clone(&active_bg);
        let max = Arc::clone(&max_bg);
        let done = Arc::clone(&done_bg);
        pool.submit_fn(QueryId::new_v7(), TaskPriority::Background, move |lease| {
            assert!(
                !lease.is_borrowed_for_background(),
                "background must NOT elastically borrow while foreground is active"
            );
            let now = cur.fetch_add(1, Ordering::AcqRel) + 1;
            update_max(&max, now);
            thread::sleep(Duration::from_millis(5));
            cur.fetch_sub(1, Ordering::AcqRel);
            done.fetch_add(1, Ordering::Release);
        })
        .unwrap();
    }

    let wait_deadline = Instant::now() + Duration::from_secs(5);
    while done_bg.load(Ordering::Acquire) < 24 {
        assert!(Instant::now() < wait_deadline, "background tasks stalled");
        thread::sleep(Duration::from_millis(2));
    }

    stop_fg.store(true, Ordering::Release);
    pool.shutdown();

    let observed_max = max_bg.load(Ordering::Acquire);
    assert!(
        observed_max <= 2,
        "background concurrency exceeded 25% quota (2) under foreground load: observed {observed_max}"
    );
    assert!(
        observed_max >= 1,
        "background tasks must still make progress using their 25% quota"
    );
}

#[test]
fn background_elastic_borrow_when_foreground_idle_and_disabled_mode() {
    // 1. Elastic borrow enabled: 4-worker pool (bg_quota = 1) runs all 4 Background tasks concurrently!
    let pool = WorkerPool::new(WorkerPoolConfig {
        threads: 4,
        background_max_workers_ratio: Ratio::new(0.25).unwrap(),
        allow_background_elastic_borrow: true,
        ..WorkerPoolConfig::default()
    })
    .unwrap();
    assert_eq!(pool.background_quota(), 1);

    let all_four = Arc::new(Barrier::new(4));
    let borrowed_count = Arc::new(AtomicUsize::new(0));
    for _ in 0..4 {
        let b = Arc::clone(&all_four);
        let bc = Arc::clone(&borrowed_count);
        pool.submit_fn(QueryId::new_v7(), TaskPriority::Background, move |lease| {
            if lease.is_borrowed_for_background() {
                bc.fetch_add(1, Ordering::Relaxed);
            }
            // Passing this 4-party barrier proves 100% core elastic borrowing when foreground is idle.
            b.wait();
        })
        .unwrap();
    }
    pool.shutdown();
    assert_eq!(
        borrowed_count.load(Ordering::Acquire),
        3,
        "expected 1 static quota slot + 3 elastically borrowed cores"
    );

    // 2. Elastic borrow disabled: even when foreground is idle, concurrency stays <= 1 (25% of 4).
    let strict_pool = WorkerPool::new(WorkerPoolConfig {
        threads: 4,
        background_max_workers_ratio: Ratio::new(0.25).unwrap(),
        allow_background_elastic_borrow: false,
        ..WorkerPoolConfig::default()
    })
    .unwrap();
    let cur = Arc::new(AtomicUsize::new(0));
    let max = Arc::new(AtomicUsize::new(0));
    for _ in 0..8 {
        let c = Arc::clone(&cur);
        let m = Arc::clone(&max);
        strict_pool
            .submit_fn(QueryId::new_v7(), TaskPriority::Background, move |lease| {
                assert!(!lease.is_borrowed_for_background());
                let now = c.fetch_add(1, Ordering::AcqRel) + 1;
                update_max(&m, now);
                thread::sleep(Duration::from_millis(5));
                c.fetch_sub(1, Ordering::AcqRel);
            })
            .unwrap();
    }
    strict_pool.shutdown();
    assert_eq!(max.load(Ordering::Acquire), 1);
}

#[test]
fn background_fast_yield_at_chunk_boundary_on_interactive_burst() {
    // Directly validates `docs/zh/design/runtime.md` §8 #8:
    // 8 workers (bg_quota = 2): saturate 100% of cores via Background elastic borrowing,
    // then burst-inject Interactive queries and verify fast yield at chunk boundary & drop to <= 25%.
    let pool = Arc::new(
        WorkerPool::new(WorkerPoolConfig {
            threads: 8,
            background_max_workers_ratio: Ratio::new(0.25).unwrap(),
            allow_background_elastic_borrow: true,
            ..WorkerPoolConfig::default()
        })
        .unwrap(),
    );
    assert_eq!(pool.background_quota(), 2);

    let saturated = Arc::new(Barrier::new(9)); // 8 bg workers + main test thread
    let stop_bg = Arc::new(AtomicBool::new(false));
    let bg_active_during_interactive = Arc::new(AtomicUsize::new(usize::MAX));

    struct YieldingBgTask {
        query: QueryId,
        pool: Arc<WorkerPool>,
        saturated: Arc<Barrier>,
        first_round: AtomicBool,
        stop: Arc<AtomicBool>,
    }

    impl RunnableTask for YieldingBgTask {
        fn query_id(&self) -> QueryId {
            self.query
        }

        fn priority(&self) -> TaskPriority {
            TaskPriority::Background
        }

        fn run_slice(&self, lease: &WorkerLease) {
            if self
                .first_round
                .compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                self.saturated.wait();
            }

            // Simulate Chunk-by-Chunk processing with cooperative `should_yield()` checks.
            for _chunk in 0..200 {
                if self.stop.load(Ordering::Acquire) {
                    return;
                }
                if lease.should_yield() {
                    // Yield immediately at Chunk boundary and re-enqueue self for later resumption.
                    let _ = self.pool.submit(Arc::new(YieldingBgTask {
                        query: self.query,
                        pool: Arc::clone(&self.pool),
                        saturated: Arc::clone(&self.saturated),
                        first_round: AtomicBool::new(false),
                        stop: Arc::clone(&self.stop),
                    }));
                    return;
                }
                thread::sleep(Duration::from_micros(500));
            }
        }
    }

    for _ in 0..8 {
        pool.submit(Arc::new(YieldingBgTask {
            query: QueryId::new_v7(),
            pool: Arc::clone(&pool),
            saturated: Arc::clone(&saturated),
            first_round: AtomicBool::new(true),
            stop: Arc::clone(&stop_bg),
        }))
        .unwrap();
    }

    // Confirm all 8 cores are saturated by elastically-borrowed Background tasks.
    saturated.wait();
    assert_eq!(pool.metrics_snapshot().active_bg_workers, 8);

    // Burst-inject 6 Interactive tasks (leaving 2 cores = 25% quota for Background).
    let burst_start = Instant::now();
    let interactive_barrier = Arc::new(Barrier::new(6));
    let interactive_latencies = Arc::new(Mutex::new(Vec::new()));
    let interactive_done = Arc::new(AtomicUsize::new(0));

    for _ in 0..6 {
        let ib = Arc::clone(&interactive_barrier);
        let lats = Arc::clone(&interactive_latencies);
        let done = Arc::clone(&interactive_done);
        let pool_ref = Arc::clone(&pool);
        let bg_obs = Arc::clone(&bg_active_during_interactive);
        pool.submit_fn(QueryId::new_v7(), TaskPriority::Interactive, move |_| {
            lats.lock().unwrap().push(burst_start.elapsed());
            // All 6 interactive tasks must reach this barrier simultaneously, proving
            // borrowed background workers yielded at least 6 cores immediately!
            ib.wait();
            let current_bg = pool_ref.metrics_snapshot().active_bg_workers;
            bg_obs.fetch_min(current_bg, Ordering::AcqRel);
            done.fetch_add(1, Ordering::Release);
        })
        .unwrap();
    }

    let deadline = Instant::now() + Duration::from_secs(5);
    while interactive_done.load(Ordering::Acquire) < 6 {
        assert!(
            Instant::now() < deadline,
            "Interactive burst starved behind Background tasks"
        );
        thread::sleep(Duration::from_millis(2));
    }

    stop_bg.store(true, Ordering::Release);
    let bg_seen = bg_active_during_interactive.load(Ordering::Acquire);
    assert!(
        bg_seen <= 2,
        "Background active workers must drop to <= 25% quota (2) during interactive burst, observed {bg_seen}"
    );
    let max_latency = interactive_latencies
        .lock()
        .unwrap()
        .iter()
        .copied()
        .max()
        .unwrap();
    assert!(
        max_latency < Duration::from_secs(1),
        "Interactive scheduling latency too high: {max_latency:?}"
    );

    // Also verify dynamic ratio update works cleanly.
    pool.set_background_max_workers_ratio(Ratio::new(0.5).unwrap())
        .unwrap();
    assert_eq!(pool.background_quota(), 4);

    let snap = pool.metrics_snapshot();
    assert!(
        snap.bg_yields_total > 0,
        "expected cooperative bg_yields_total > 0"
    );

    pool.shutdown();
    assert_eq!(pool.metrics_snapshot().active_workers, 0);
}
